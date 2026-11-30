//! Integration tests for BLPOP and BRPOP

mod common;

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use common::{Client, int, null_array, ok, pair, start_server, wrongtype};
use resp_rs::resp2::Frame;
use tokio::task::JoinHandle;

async fn settle() {
    tokio::time::sleep(Duration::from_millis(50)).await;
}

fn in_background(addr: SocketAddr, args: &'static [&'static str]) -> JoinHandle<Frame> {
    tokio::spawn(async move {
        let mut c = Client::connect(addr).await;
        c.cmd(args).await
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pops_immediately_when_data_is_there() {
    let mut c = Client::connect(start_server().await).await;
    c.cmd(&["RPUSH", "l", "a", "b", "c"]).await;
    assert_eq!(c.cmd(&["BLPOP", "l", "0"]).await, pair("l", "a"));
    assert_eq!(c.cmd(&["BRPOP", "l", "0"]).await, pair("l", "c"));
    assert_eq!(c.cmd(&["BLPOP", "l", "0"]).await, pair("l", "b"));
    assert_eq!(c.cmd(&["EXISTS", "l"]).await, int(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pops_from_the_first_non_empty_key() {
    let mut c = Client::connect(start_server().await).await;
    c.cmd(&["RPUSH", "k2", "x"]).await;
    c.cmd(&["RPUSH", "k3", "y"]).await;
    assert_eq!(
        c.cmd(&["BLPOP", "k1", "k2", "k3", "0"]).await,
        pair("k2", "x")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn times_out_with_a_null_array() {
    let mut c = Client::connect(start_server().await).await;
    let start = Instant::now();
    assert_eq!(c.cmd(&["BLPOP", "empty", "0.2"]).await, null_array());
    assert!(start.elapsed() >= Duration::from_millis(200));
    // The connection is still usable afterwards.
    assert_eq!(c.cmd(&["RPUSH", "empty", "x"]).await, int(1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blocks_until_a_push() {
    let addr = start_server().await;
    let waiter = in_background(addr, &["BLPOP", "l", "0"]);
    settle().await;
    let mut pusher = Client::connect(addr).await;
    assert_eq!(pusher.cmd(&["RPUSH", "l", "hello"]).await, int(1));
    assert_eq!(waiter.await.unwrap(), pair("l", "hello"));
    assert_eq!(pusher.cmd(&["EXISTS", "l"]).await, int(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiters_are_served_in_the_order_they_blocked() {
    let addr = start_server().await;
    let first = in_background(addr, &["BLPOP", "l", "0"]);
    settle().await;
    let second = in_background(addr, &["BLPOP", "l", "0"]);
    settle().await;
    let third = in_background(addr, &["BLPOP", "l", "0"]);
    settle().await;
    let mut pusher = Client::connect(addr).await;
    assert_eq!(pusher.cmd(&["RPUSH", "l", "a", "b", "c"]).await, int(3));
    assert_eq!(first.await.unwrap(), pair("l", "a"));
    assert_eq!(second.await.unwrap(), pair("l", "b"));
    assert_eq!(third.await.unwrap(), pair("l", "c"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_waiter_gets_the_head_after_the_whole_push() {
    let addr = start_server().await;
    let waiter = in_background(addr, &["BLPOP", "l", "0"]);
    settle().await;
    let mut pusher = Client::connect(addr).await;
    assert_eq!(pusher.cmd(&["LPUSH", "l", "a", "b", "c"]).await, int(3));
    assert_eq!(waiter.await.unwrap(), pair("l", "c"));
    assert_eq!(pusher.cmd(&["RPUSH", "l", "z"]).await, int(3));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_waiter_on_several_keys_is_served_once() {
    let addr = start_server().await;
    let waiter = in_background(addr, &["BRPOP", "a", "b", "0"]);
    settle().await;
    let mut pusher = Client::connect(addr).await;
    pusher.cmd(&["RPUSH", "b", "from-b"]).await;
    assert_eq!(waiter.await.unwrap(), pair("b", "from-b"));
    assert_eq!(pusher.cmd(&["RPUSH", "a", "from-a"]).await, int(1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blocking_is_per_database() {
    let addr = start_server().await;
    let waiter = tokio::spawn(async move {
        let mut c = Client::connect(addr).await;
        assert_eq!(c.cmd(&["SELECT", "1"]).await, ok());
        c.cmd(&["BLPOP", "l", "0.3"]).await
    });
    settle().await;
    let mut db0 = Client::connect(addr).await;
    db0.cmd(&["RPUSH", "l", "x"]).await;
    assert_eq!(waiter.await.unwrap(), null_array());
    assert_eq!(db0.cmd(&["EXISTS", "l"]).await, int(1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn errors() {
    let mut c = Client::connect(start_server().await).await;
    c.cmd(&["SET", "s", "v"]).await;
    assert_eq!(c.cmd(&["BLPOP", "s", "0"]).await, wrongtype());
    assert!(c.cmd(&["BLPOP", "l"]).await.is_error());
    assert!(
        c.cmd(&["BLPOP", "a", "b", "c", "d", "e", "f", "0"])
            .await
            .is_error()
    );
    assert!(c.cmd(&["BLPOP", "l", "-1"]).await.is_error());
    assert!(c.cmd(&["BLPOP", "l", "soon"]).await.is_error());

    assert_eq!(
        c.cmd(&["BLPOP", "a", "b", "c", "d", "e", "0.01"]).await,
        null_array()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn set_wakes_a_waiter_with_wrongtype() {
    let addr = start_server().await;
    let waiter = in_background(addr, &["BLPOP", "k", "0"]);
    settle().await;
    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["SET", "k", "v"]).await, ok());
    let reply = tokio::time::timeout(Duration::from_secs(2), waiter).await;
    assert_eq!(
        reply.expect("the waiter should wake up").unwrap(),
        wrongtype()
    );
    assert_eq!(c.cmd(&["GET", "k"]).await, common::bulk("v"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_disconnected_waiter_does_not_take_items() {
    let addr = start_server().await;
    let mut leaver = Client::connect(addr).await;
    let blocked = tokio::spawn(async move {
        let _ =
            tokio::time::timeout(Duration::from_millis(50), leaver.cmd(&["BLPOP", "l", "0"])).await;
    });
    blocked.await.unwrap();
    settle().await;

    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["RPUSH", "l", "precious"]).await, int(1));

    assert_eq!(c.cmd(&["BLPOP", "l", "1"]).await, pair("l", "precious"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timeout_racing_a_push_never_loses_the_item() {
    let addr = start_server().await;
    let mut pusher = Client::connect(addr).await;
    for round in 0..40 {
        let key = format!("race{round}");
        let waiter_key = key.clone();
        let waiter = tokio::spawn(async move {
            let mut c = Client::connect(addr).await;
            c.cmd(&["BLPOP", &waiter_key, "0.05"]).await
        });
        // Vary the push time around the timeout (between 30ms and 70ms).
        tokio::time::sleep(Duration::from_millis(30 + (round % 5) * 10)).await;
        pusher.cmd(&["RPUSH", &key, "item"]).await;
        let got = waiter.await.unwrap();
        let left = pusher.cmd(&["EXISTS", &key]).await;
        if got == null_array() {
            assert_eq!(
                left,
                int(1),
                "round {round}: timed out, so the item must remain"
            );
        } else {
            assert_eq!(got, pair(&key, "item"));
            assert_eq!(
                left,
                int(0),
                "round {round}: delivered, so the list must be empty"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_pushes_reach_each_waiter_exactly_once() {
    let addr = start_server().await;
    let waiters: Vec<_> = (0..30)
        .map(|_| in_background(addr, &["BLPOP", "l", "0"]))
        .collect();
    settle().await;
    let pushers: Vec<_> = (0..30)
        .map(|i| {
            tokio::spawn(async move {
                let mut c = Client::connect(addr).await;
                c.cmd(&["RPUSH", "l", &format!("item{i}")]).await;
            })
        })
        .collect();
    for p in pushers {
        p.await.unwrap();
    }
    let mut items = Vec::new();
    for w in waiters {
        match w.await.unwrap() {
            Frame::Array(Some(parts)) => items.push(parts[1].clone()),
            other => panic!("unexpected reply {other:?}"),
        }
    }
    items.sort_by_key(|f| format!("{f:?}"));
    items.dedup();
    assert_eq!(items.len(), 30);
    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["EXISTS", "l"]).await, int(0));
}
