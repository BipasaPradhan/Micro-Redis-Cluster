//! Integration tests for SELECT and the 16 independent databases

mod common;

use common::{Client, bulk, ok, start_server};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn all_clients_share_one_database() {
    let addr = start_server().await;
    let mut a = Client::connect(addr).await;
    let mut b = Client::connect(addr).await;
    assert_eq!(a.cmd(&["SET", "k", "v"]).await, ok());
    assert_eq!(b.cmd(&["GET", "k"]).await, bulk("v"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn select_zero_succeeds_at_any_time() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["SELECT", "0"]).await, ok());
    assert_eq!(c.cmd(&["SET", "k", "v"]).await, ok());
    assert_eq!(c.cmd(&["SELECT", "0"]).await, ok());
    assert_eq!(c.cmd(&["GET", "k"]).await, bulk("v"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn select_rejects_every_other_index() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    for bad in ["1", "15", "16", "-1", "abc"] {
        assert!(
            c.cmd(&["SELECT", bad]).await.is_error(),
            "{bad} should fail"
        );
    }
    // a failed SELECT doesn't break the connection
    assert_eq!(c.cmd(&["SET", "k", "v"]).await, ok());
}
