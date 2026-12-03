//! Membership changes while traffic flows: whole clusters (nodes, coordinator, routers) in one test process, on random ports, over real TCP.

mod common;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use common::{Client, bulk, int, ok, start_node, start_server};
use micro_redis_cluster::{coordinator, ring::Ring, router};
use resp_rs::resp2::Frame;
use tokio::net::TcpListener;

struct Cluster {
    coordinator: SocketAddr,
    routers: Vec<SocketAddr>,
}

impl Cluster {
    async fn start(node_count: usize, router_count: usize) -> (Self, Vec<SocketAddr>) {
        let mut nodes = Vec::new();
        for _ in 0..node_count {
            nodes.push(start_node().await);
        }
        let ring = Ring::new(1, nodes.iter().map(|a| a.to_string()).collect(), 50).unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let coordinator = listener.local_addr().unwrap();
        tokio::spawn(coordinator::serve(listener, ring));

        let mut routers = Vec::new();
        for _ in 0..router_count {
            routers.push(start_router(coordinator).await);
        }
        (
            Self {
                coordinator,
                routers,
            },
            nodes,
        )
    }

    async fn ctl(&self, args: &[&str]) -> Frame {
        Client::connect(self.coordinator).await.cmd(args).await
    }

    async fn add(&self, node: SocketAddr) {
        let reply = self.ctl(&["ADDNODE", &node.to_string()]).await;
        assert!(
            matches!(reply, Frame::SimpleString(_)),
            "add-node failed: {reply:?}"
        );
    }

    async fn remove(&self, node: SocketAddr) {
        let reply = self.ctl(&["REMOVENODE", &node.to_string()]).await;
        assert!(
            matches!(reply, Frame::SimpleString(_)),
            "remove-node failed: {reply:?}"
        );
    }

    async fn ring(&self) -> Ring {
        router::fetch_ring(&self.coordinator.to_string())
            .await
            .unwrap()
    }
}

async fn start_router(coordinator: SocketAddr) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let ring = router::fetch_ring(&coordinator.to_string()).await.unwrap();
    tokio::spawn(async move { router::serve(listener, &coordinator.to_string(), ring).await });
    addr
}

fn is_refusal(frame: &Frame) -> bool {
    matches!(frame, Frame::Error(e) if e.starts_with(b"NOTOWNER"))
}

fn items(frame: Frame) -> Vec<String> {
    match frame {
        Frame::Array(Some(items)) => items
            .into_iter()
            .map(|i| match i {
                Frame::BulkString(Some(b)) => String::from_utf8(b.to_vec()).unwrap(),
                other => panic!("not a bulk string: {other:?}"),
            })
            .collect(),
        other => panic!("not an array: {other:?}"),
    }
}

async fn dbsize(node: SocketAddr) -> i64 {
    match Client::connect(node).await.cmd(&["DBSIZE"]).await {
        Frame::Integer(n) => n,
        other => panic!("DBSIZE: {other:?}"),
    }
}

/// Every key is readable through a router, lives on its owner under the
/// coordinator's ring, and every other node refuses it.
async fn check_placement(
    cluster: &Cluster,
    nodes: &[SocketAddr],
    expected: &HashMap<String, String>,
) {
    let ring = cluster.ring().await;
    let mut via_router = Client::connect(cluster.routers[0]).await;
    let mut direct: Vec<Client> = Vec::new();
    for n in nodes {
        direct.push(Client::connect(*n).await);
    }
    for (key, value) in expected {
        assert_eq!(
            via_router.cmd(&["GET", key]).await,
            bulk(value),
            "{key} through a router"
        );
        let owner = ring.owner(key.as_bytes());
        for (node, client) in nodes.iter().zip(direct.iter_mut()) {
            let reply = client.cmd(&["GET", key]).await;
            if node.to_string() == owner {
                assert_eq!(reply, bulk(value), "{key} on its owner {node}");
            } else {
                assert!(is_refusal(&reply), "{key} on non-owner {node}: {reply:?}");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn add_node_moves_its_keys_onto_it() {
    let (cluster, mut nodes) = Cluster::start(3, 1).await;
    let mut c = Client::connect(cluster.routers[0]).await;
    let mut expected = HashMap::new();
    for i in 0..400 {
        let (key, value) = (format!("k{i}"), format!("v{i}"));
        assert_eq!(c.cmd(&["SET", &key, &value]).await, ok());
        expected.insert(key, value);
    }

    let new = start_node().await;
    cluster.add(new).await;
    nodes.push(new);

    assert_eq!(cluster.ring().await.epoch(), 2);
    let on_new = dbsize(new).await;
    assert!(
        (50..200).contains(&on_new),
        "the new node took about 1/4: {on_new}"
    );
    let mut total = 0;
    for n in &nodes {
        total += dbsize(*n).await;
    }
    assert_eq!(total, 400, "every key exactly once");
    check_placement(&cluster, &nodes, &expected).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remove_node_drains_it() {
    let (cluster, nodes) = Cluster::start(4, 1).await;
    let mut c = Client::connect(cluster.routers[0]).await;
    let mut expected = HashMap::new();
    for i in 0..400 {
        let (key, value) = (format!("k{i}"), format!("v{i}"));
        c.cmd(&["SET", &key, &value]).await;
        expected.insert(key, value);
    }
    let removed = nodes[1];
    cluster.remove(removed).await;

    assert_eq!(dbsize(removed).await, 0, "a removed node keeps nothing");
    assert!(is_refusal(
        &Client::connect(removed).await.cmd(&["GET", "k1"]).await
    ));
    let remaining: Vec<SocketAddr> = nodes.iter().copied().filter(|n| *n != removed).collect();
    check_placement(&cluster, &remaining, &expected).await;
}

/// The core guarantee: writes keep flowing through two routers while nodes
/// are added and removed; every acknowledged push is in its list, in order,
/// exactly once, and every acknowledged SET's last value survives.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn no_acknowledged_write_is_lost_during_changes() {
    let (cluster, nodes) = Cluster::start(3, 2).await;
    let stop = Arc::new(AtomicBool::new(false));

    let writers: Vec<_> = (0..16)
        .map(|w| {
            let router = cluster.routers[w % 2];
            let stop = stop.clone();
            tokio::spawn(async move {
                let mut c = Client::connect(router).await;
                let mut pushed: HashMap<String, Vec<String>> = HashMap::new();
                let mut last_set: HashMap<String, String> = HashMap::new();
                let mut i = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    // 8 lists and 8 string keys per writer, shared by nobody
                    let list = format!("list:{w}:{}", i % 8);
                    let item = format!("{w}-{i}");
                    match c.cmd(&["RPUSH", &list, &item]).await {
                        Frame::Integer(_) => pushed.entry(list).or_default().push(item.clone()),
                        other => panic!("RPUSH failed: {other:?}"),
                    }
                    let key = format!("str:{w}:{}", i % 8);
                    match c.cmd(&["SET", &key, &item]).await {
                        f if f == ok() => {
                            last_set.insert(key, item);
                        }
                        other => panic!("SET failed: {other:?}"),
                    }
                    i += 1;
                }
                (pushed, last_set)
            })
        })
        .collect();

    tokio::time::sleep(Duration::from_millis(200)).await;
    let added = start_node().await;
    cluster.add(added).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    cluster.remove(nodes[0]).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let added_again = start_node().await;
    cluster.add(added_again).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    stop.store(true, Ordering::Relaxed);

    let mut c = Client::connect(cluster.routers[1]).await;
    let mut lists_checked = 0;
    for writer in writers {
        let (pushed, last_set) = writer.await.unwrap();
        for (list, acked) in pushed {
            let stored = items(c.cmd(&["LRANGE", &list, "0", "-1"]).await);
            assert_eq!(
                stored, acked,
                "{list}: stored items must be exactly the acknowledged ones"
            );
            lists_checked += 1;
        }
        for (key, value) in last_set {
            assert_eq!(c.cmd(&["GET", &key]).await, bulk(&value), "{key}");
        }
    }
    assert_eq!(lists_checked, 16 * 8);
    assert_eq!(dbsize(nodes[0]).await, 0);
}

/// A router that slept through a change still gets correct answers: its
/// first command to a moved key is refused, it catches up, and retries.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_router_catches_up() {
    let (cluster, _nodes) = Cluster::start(2, 2).await;
    let (active, stale) = (cluster.routers[0], cluster.routers[1]);

    let mut a = Client::connect(active).await;
    for i in 0..200 {
        a.cmd(&["SET", &format!("k{i}"), "before"]).await;
    }
    // the stale router answers once, so it has a ring, then sits idle
    let mut s = Client::connect(stale).await;
    assert_eq!(s.cmd(&["GET", "k0"]).await, bulk("before"));

    let new = start_node().await;
    cluster.add(new).await;
    let ring = cluster.ring().await;
    let moved: Vec<String> = (0..200)
        .map(|i| format!("k{i}"))
        .filter(|k| ring.owner(k.as_bytes()) == new.to_string())
        .collect();
    assert!(!moved.is_empty());

    // the stale router still has epoch 1, so it sends these to their old owners
    for key in &moved {
        assert_eq!(s.cmd(&["GET", key]).await, bulk("before"), "{key}");
        assert_eq!(s.cmd(&["SET", key, "after"]).await, ok());
    }
    let mut on_new = Client::connect(new).await;
    for key in &moved {
        assert_eq!(
            on_new.cmd(&["GET", key]).await,
            bulk("after"),
            "{key} written to its new owner"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invalid_changes_are_rejected_and_change_nothing() {
    let (cluster, nodes) = Cluster::start(2, 1).await;
    let is_error = |f: &Frame| matches!(f, Frame::Error(_));

    assert!(
        is_error(&cluster.ctl(&["ADDNODE", &nodes[0].to_string()]).await),
        "already a member"
    );
    assert!(
        is_error(&cluster.ctl(&["REMOVENODE", "127.0.0.1:1"]).await),
        "not a member"
    );
    assert!(
        is_error(&cluster.ctl(&["ADDNODE", "127.0.0.1:1"]).await),
        "nothing listening"
    );

    // a node that already holds data can't join: its stale keys would resurface
    let full = start_server().await;
    Client::connect(full)
        .await
        .cmd(&["SET", "stale", "x"])
        .await;
    let reply = cluster.ctl(&["ADDNODE", &full.to_string()]).await;
    assert!(is_error(&reply), "non-empty node: {reply:?}");

    cluster.remove(nodes[1]).await;
    let reply = cluster.ctl(&["REMOVENODE", &nodes[0].to_string()]).await;
    assert!(is_error(&reply), "never the last node: {reply:?}");

    assert_eq!(
        cluster.ring().await.epoch(),
        2,
        "only the one valid change happened"
    );
    let mut c = Client::connect(cluster.routers[0]).await;
    assert_eq!(c.cmd(&["SET", "still", "works"]).await, ok());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn one_change_at_a_time_and_status_shows_progress() {
    let (cluster, _nodes) = Cluster::start(3, 1).await;
    // Enough data that a change takes a little while
    let loaders: Vec<_> = (0..8)
        .map(|t| {
            let router = cluster.routers[0];
            tokio::spawn(async move {
                let mut c = Client::connect(router).await;
                for i in 0..2500 {
                    c.cmd(&["SET", &format!("bulk:{t}:{i}"), "xxxxxxxxxxxxxxxxxxxx"])
                        .await;
                }
            })
        })
        .collect();
    for l in loaders {
        l.await.unwrap();
    }

    let first = start_node().await;
    let coordinator = cluster.coordinator;
    let adding = tokio::spawn(async move {
        Client::connect(coordinator)
            .await
            .cmd(&["ADDNODE", &first.to_string()])
            .await
    });

    // Watch STATUS until the change shows up in it
    let mut saw_progress = false;
    for _ in 0..2000 {
        if let Frame::Array(Some(status)) = cluster.ctl(&["STATUS"]).await
            && let Frame::BulkString(Some(change)) = &status[2]
            && change.as_ref() != b"none"
        {
            saw_progress = true;
            let second = start_node().await;
            let reply = cluster.ctl(&["ADDNODE", &second.to_string()]).await;
            assert!(
                matches!(&reply, Frame::Error(e) if e.starts_with(b"ERR another")),
                "a second change must be rejected: {reply:?}"
            );
            break;
        }
        if adding.is_finished() {
            break;
        }
    }
    let reply = adding.await.unwrap();
    assert!(matches!(reply, Frame::SimpleString(_)), "{reply:?}");
    assert!(saw_progress, "STATUS should show the change while it runs");

    // and afterwards STATUS says none again
    let Frame::Array(Some(status)) = cluster.ctl(&["STATUS"]).await else {
        panic!()
    };
    assert_eq!(status[2], bulk("none"));
    assert_eq!(status[0], int(2));
}

/// mrc-check shuts a node down as soon as remove-node returns. A router that
/// hasn't heard about the removal then can't even connect to it, so there's
/// no NOTOWNER to learn from. It must still catch up and retry, because a
/// node that can't be reached and is no longer a member can't have run
/// anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_router_survives_a_removed_node_being_shut_down() {
    // Build the cluster by hand so we can stop one node's server
    let mut nodes = Vec::new();
    let mut servers = Vec::new();
    for _ in 0..3 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        nodes.push(listener.local_addr().unwrap());
        servers.push(tokio::spawn(micro_redis_cluster::server::serve_node(
            listener,
        )));
    }
    let ring = Ring::new(1, nodes.iter().map(|a| a.to_string()).collect(), 50).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let coordinator = listener.local_addr().unwrap();
    tokio::spawn(coordinator::serve(listener, ring));
    let cluster = Cluster {
        coordinator,
        routers: vec![start_router(coordinator).await],
    };
    // Started now, used only after the removal: it still has epoch 1
    let stale = start_router(coordinator).await;

    let mut c = Client::connect(cluster.routers[0]).await;
    for i in 0..300 {
        c.cmd(&["SET", &format!("k{i}"), &format!("v{i}")]).await;
    }
    let removed = nodes[0];
    cluster.remove(removed).await;
    servers[0].abort(); // "stop-node": connections to it are now refused
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut s = Client::connect(stale).await;
    let old_ring = Ring::new(1, nodes.iter().map(|a| a.to_string()).collect(), 50).unwrap();
    let mut were_on_removed = 0;
    for i in 0..300 {
        let key = format!("k{i}");
        if old_ring.owner(key.as_bytes()) == removed.to_string() {
            were_on_removed += 1;
        }
        assert_eq!(s.cmd(&["GET", &key]).await, bulk(&format!("v{i}")), "{key}");
    }
    assert!(
        were_on_removed > 0,
        "some reads went to the removed node first"
    );
    assert_eq!(s.cmd(&["SET", "k0", "new"]).await, ok());
    assert_eq!(c.cmd(&["GET", "k0"]).await, bulk("new"));
}
