//! Integration tests for LPUSH and RPUSH over real TCP connections.

mod common;

use common::{Client, bulk, int, ok, start_server, wrongtype};
use resp_rs::resp2::Frame;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pushes_reply_with_the_new_length() {
    let mut c = Client::connect(start_server().await).await;
    assert_eq!(c.cmd(&["LPUSH", "l", "a", "b"]).await, int(2));
    assert_eq!(c.cmd(&["RPUSH", "l", "c"]).await, int(3));
    assert_eq!(c.cmd(&["LPUSH", "l", "d", "e", "f"]).await, int(6));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn type_errors() {
    let mut c = Client::connect(start_server().await).await;
    c.cmd(&["SET", "s", "v"]).await;
    c.cmd(&["RPUSH", "l", "x"]).await;
    assert_eq!(c.cmd(&["LPUSH", "s", "x"]).await, wrongtype());
    assert_eq!(c.cmd(&["GET", "l"]).await, wrongtype());
    assert_eq!(c.cmd(&["GET", "s"]).await, bulk("v"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn set_replaces_a_list_and_exists_counts_lists() {
    let mut c = Client::connect(start_server().await).await;
    c.cmd(&["RPUSH", "l", "x"]).await;
    assert_eq!(c.cmd(&["EXISTS", "l"]).await, int(1));
    assert_eq!(c.cmd(&["SET", "l", "now a string"]).await, ok());
    assert_eq!(c.cmd(&["GET", "l"]).await, bulk("now a string"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn push_needs_a_value() {
    let mut c = Client::connect(start_server().await).await;
    assert!(c.cmd(&["LPUSH", "l"]).await.is_error());
    assert_eq!(c.cmd(&["EXISTS", "l"]).await, int(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_pushes_lose_nothing() {
    let addr = start_server().await;
    let tasks: Vec<_> = (0..50)
        .map(|i| {
            tokio::spawn(async move {
                let mut c = Client::connect(addr).await;
                for j in 0..10 {
                    let value = format!("{i}:{j}");
                    let reply = c.cmd(&["RPUSH", "l", &value]).await;
                    assert!(matches!(reply, Frame::Integer(_)));
                }
            })
        })
        .collect();
    for t in tasks {
        t.await.unwrap();
    }
    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["RPUSH", "l", "last"]).await, int(501));
}

fn items(values: &[&str]) -> Frame {
    Frame::Array(Some(values.iter().map(|v| bulk(v)).collect()))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lrange_and_llen_read_lists() {
    let mut c = Client::connect(start_server().await).await;
    assert_eq!(c.cmd(&["RPUSH", "l", "a", "b", "c", "d"]).await, int(4));
    assert_eq!(c.cmd(&["LLEN", "l"]).await, int(4));
    assert_eq!(
        c.cmd(&["LRANGE", "l", "0", "-1"]).await,
        items(&["a", "b", "c", "d"])
    );
    assert_eq!(c.cmd(&["LRANGE", "l", "1", "2"]).await, items(&["b", "c"]));
    assert_eq!(
        c.cmd(&["LRANGE", "l", "-2", "-1"]).await,
        items(&["c", "d"])
    );
    assert_eq!(
        c.cmd(&["LRANGE", "l", "-100", "100"]).await,
        items(&["a", "b", "c", "d"])
    );
    assert_eq!(c.cmd(&["LRANGE", "l", "3", "1"]).await, items(&[]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lrange_and_llen_on_missing_and_wrong_type_keys() {
    let mut c = Client::connect(start_server().await).await;
    assert_eq!(c.cmd(&["LRANGE", "nope", "0", "-1"]).await, items(&[]));
    assert_eq!(c.cmd(&["LLEN", "nope"]).await, int(0));
    c.cmd(&["SET", "s", "v"]).await;
    assert_eq!(c.cmd(&["LRANGE", "s", "0", "-1"]).await, wrongtype());
    assert_eq!(c.cmd(&["LLEN", "s"]).await, wrongtype());
    assert!(c.cmd(&["LRANGE", "l", "a", "b"]).await.is_error());
}
