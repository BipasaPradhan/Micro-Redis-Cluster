//! A whole static cluster in one test process: 3 storage nodes, a coordinator and 2 routers, each on its own random port, talking over real TCP.

mod common;

use std::net::SocketAddr;

use bytes::Bytes;
use common::{Client, bulk, int, ok, start_node};
use micro_redis_cluster::{coordinator, ring::Ring, router};
use resp_rs::resp2::Frame;
use tokio::net::TcpListener;

struct Cluster {
    nodes: Vec<SocketAddr>,
    coordinator: SocketAddr,
    routers: Vec<SocketAddr>,
    ring: Ring,
}

async fn start_cluster() -> Cluster {
    let mut nodes = Vec::new();
    for _ in 0..3 {
        nodes.push(start_node().await);
    }
    let ring = Ring::new(1, nodes.iter().map(|a| a.to_string()).collect(), 50).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let coordinator = listener.local_addr().unwrap();
    tokio::spawn(coordinator::serve(listener, ring.clone()));

    let mut routers = Vec::new();
    for _ in 0..2 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        routers.push(listener.local_addr().unwrap());
        let ring = router::fetch_ring(&coordinator.to_string()).await.unwrap();
        let coordinator = coordinator.to_string();
        tokio::spawn(async move { router::serve(listener, &coordinator, ring).await });
    }

    Cluster {
        nodes,
        coordinator,
        routers,
        ring,
    }
}

fn items(values: &[&str]) -> Frame {
    Frame::Array(Some(values.iter().map(|v| bulk(v)).collect()))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn routers_get_the_coordinators_ring() {
    let cluster = start_cluster().await;
    let fetched = router::fetch_ring(&cluster.coordinator.to_string())
        .await
        .unwrap();
    assert_eq!(fetched, cluster.ring);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_key_is_stored_on_its_owner_and_nowhere_else() {
    let cluster = start_cluster().await;
    let mut via_router = Client::connect(cluster.routers[0]).await;
    for i in 0..300 {
        let key = format!("key:{i}");
        assert_eq!(via_router.cmd(&["SET", &key, &i.to_string()]).await, ok());
    }

    let mut direct: Vec<Client> = Vec::new();
    for addr in &cluster.nodes {
        direct.push(Client::connect(*addr).await);
    }
    let mut per_node = [0; 3];
    for i in 0..300 {
        let key = format!("key:{i}");
        let owner = cluster.ring.owner(key.as_bytes());
        for (n, node) in direct.iter_mut().enumerate() {
            let reply = node.cmd(&["GET", &key]).await;
            if cluster.nodes[n].to_string() == owner {
                per_node[n] += 1;
                assert_eq!(reply, bulk(&i.to_string()), "{key} on its owner");
            } else {
                // every other node refuses it outright
                assert!(
                    format!("{reply:?}").contains("NOTOWNER"),
                    "{key} on node {n}: {reply:?}"
                );
            }
        }
    }
    assert!(
        per_node.iter().all(|&n| n > 0),
        "every node holds some keys: {per_node:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_routers_see_the_same_data() {
    let cluster = start_cluster().await;
    let mut a = Client::connect(cluster.routers[0]).await;
    let mut b = Client::connect(cluster.routers[1]).await;

    assert_eq!(a.cmd(&["SET", "greeting", "hello"]).await, ok());
    assert_eq!(b.cmd(&["GET", "greeting"]).await, bulk("hello"));

    assert_eq!(a.cmd(&["RPUSH", "list", "x", "y"]).await, int(2));
    assert_eq!(b.cmd(&["RPUSH", "list", "z"]).await, int(3));
    assert_eq!(
        a.cmd(&["LRANGE", "list", "0", "-1"]).await,
        items(&["x", "y", "z"])
    );
    assert_eq!(b.cmd(&["LLEN", "list"]).await, int(3));
    assert_eq!(a.cmd(&["LPUSH", "list", "w"]).await, int(4));
    assert_eq!(b.cmd(&["LRANGE", "list", "0", "0"]).await, items(&["w"]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exists_adds_up_counts_from_every_owner() {
    let cluster = start_cluster().await;
    let mut c = Client::connect(cluster.routers[0]).await;
    for i in 0..30 {
        c.cmd(&["SET", &format!("e:{i}"), "v"]).await;
    }
    let owners: std::collections::HashSet<&str> = (0..30)
        .map(|i| cluster.ring.owner(format!("e:{i}").as_bytes()))
        .collect();
    assert!(owners.len() > 1, "the test keys should span several nodes");

    let mut args = vec!["EXISTS".to_string()];
    args.extend((0..30).map(|i| format!("e:{i}")));
    args.push("e:0".into()); // named twice: counted twice
    args.push("missing".into());
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    assert_eq!(c.cmd(&args).await, int(31));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_router_answers_ping_select_and_errors_itself() {
    let cluster = start_cluster().await;
    let mut c = Client::connect(cluster.routers[0]).await;
    assert_eq!(
        c.cmd(&["PING"]).await,
        Frame::SimpleString(Bytes::from("PONG"))
    );
    assert_eq!(c.cmd(&["PING", "hi"]).await, bulk("hi"));
    assert_eq!(c.cmd(&["SELECT", "0"]).await, ok());
    assert!(c.cmd(&["SELECT", "1"]).await.is_error());
    assert!(c.cmd(&["GET"]).await.is_error()); // no key to route by
    assert!(c.cmd(&["EXISTS"]).await.is_error());
    assert!(c.cmd(&["DBSIZE"]).await.is_error()); // node-internal, not routed
    assert!(c.cmd(&["BLPOP", "l", "0"]).await.is_error());
    // errors from the owning node come back unchanged
    c.cmd(&["SET", "s", "v"]).await;
    assert!(c.cmd(&["RPUSH", "s", "x"]).await.is_error());
    assert!(c.cmd(&["SET", "only-key"]).await.is_error());
    // and the connection still works
    assert_eq!(c.cmd(&["GET", "s"]).await, bulk("v"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn coordinator_status_counts_keys_on_each_node() {
    let cluster = start_cluster().await;
    let mut c = Client::connect(cluster.routers[0]).await;
    for i in 0..100 {
        c.cmd(&["SET", &format!("s:{i}"), "v"]).await;
    }
    let mut coordinator = Client::connect(cluster.coordinator).await;
    let Frame::Array(Some(status)) = coordinator.cmd(&["STATUS"]).await else {
        panic!("STATUS should be an array");
    };
    assert_eq!(status[0], int(1)); // epoch
    let Frame::Array(Some(nodes)) = &status[3] else {
        panic!()
    };
    let total: i64 = nodes
        .iter()
        .map(|pair| match pair {
            Frame::Array(Some(pair)) => match pair[1] {
                Frame::Integer(n) => n,
                _ => panic!("key count should be an integer"),
            },
            _ => panic!(),
        })
        .sum();
    assert_eq!(total, 100);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_clients_through_two_routers_lose_nothing() {
    let cluster = start_cluster().await;
    let tasks: Vec<_> = (0..40)
        .map(|t| {
            let router = cluster.routers[t % 2];
            tokio::spawn(async move {
                let mut c = Client::connect(router).await;
                for i in 0..25 {
                    c.cmd(&["SET", &format!("c{t}:{i}"), "v"]).await;
                    c.cmd(&["RPUSH", "shared", &format!("{t}:{i}")]).await;
                }
            })
        })
        .collect();
    for t in tasks {
        t.await.unwrap();
    }
    let mut c = Client::connect(cluster.routers[1]).await;
    assert_eq!(c.cmd(&["LLEN", "shared"]).await, int(1000));
}
