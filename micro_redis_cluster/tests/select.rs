//! Integration tests for SELECT and the 16 independent databases

mod common;

use common::{Client, bulk, null, ok, start_server};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn databases_are_independent() {
    let addr = start_server().await;

    let mut in_db1 = Client::connect(addr).await;
    assert_eq!(in_db1.cmd(&["SELECT", "1"]).await, ok());
    assert_eq!(in_db1.cmd(&["SET", "k", "one"]).await, ok());

    let mut in_db0 = Client::connect(addr).await;
    assert_eq!(in_db0.cmd(&["GET", "k"]).await, null());

    let mut also_db1 = Client::connect(addr).await;
    assert_eq!(also_db1.cmd(&["SELECT", "1"]).await, ok());
    assert_eq!(also_db1.cmd(&["GET", "k"]).await, bulk("one"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn default_database_is_shared() {
    let addr = start_server().await;
    let mut a = Client::connect(addr).await;
    let mut b = Client::connect(addr).await;
    assert_eq!(a.cmd(&["SET", "k", "v"]).await, ok());
    assert_eq!(b.cmd(&["GET", "k"]).await, bulk("v"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn select_must_be_the_first_command() {
    let addr = start_server().await;
    let mut c = Client::connect(addr).await;
    c.cmd(&["PING"]).await;
    assert!(c.cmd(&["SELECT", "1"]).await.is_error());
    assert_eq!(c.cmd(&["SET", "k", "v"]).await, ok());

    let mut in_db0 = Client::connect(addr).await;
    assert_eq!(in_db0.cmd(&["GET", "k"]).await, bulk("v"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn select_rejects_bad_indexes() {
    let addr = start_server().await;
    for bad in ["16", "-1", "abc"] {
        let mut c = Client::connect(addr).await;
        assert!(
            c.cmd(&["SELECT", bad]).await.is_error(),
            "{bad} should fail"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_clients_in_all_databases() {
    let addr = start_server().await;
    let tasks: Vec<_> = (0..16)
        .map(|i| {
            tokio::spawn(async move {
                let index = i.to_string();
                let value = format!("db{i}");
                let mut c = Client::connect(addr).await;
                assert_eq!(c.cmd(&["SELECT", &index]).await, ok());
                assert_eq!(c.cmd(&["SET", "shared", &value]).await, ok());
            })
        })
        .collect();
    for t in tasks {
        t.await.unwrap();
    }

    for i in 0..16 {
        let mut c = Client::connect(addr).await;
        assert_eq!(c.cmd(&["SELECT", &i.to_string()]).await, ok());
        assert_eq!(c.cmd(&["GET", "shared"]).await, bulk(&format!("db{i}")));
    }
}
