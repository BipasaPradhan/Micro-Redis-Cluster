//! Integration tests for SET, GET and EXISTS
mod common;

use common::{Client, bulk, int, null, ok, start_server};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn set_then_get() {
    let mut c = Client::connect(start_server().await).await;
    assert_eq!(c.cmd(&["SET", "k", "v"]).await, ok());
    assert_eq!(c.cmd(&["GET", "k"]).await, bulk("v"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn get_missing_key_is_null() {
    let mut c = Client::connect(start_server().await).await;
    assert_eq!(c.cmd(&["GET", "nope"]).await, null());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn exists_counts_keys() {
    let mut c = Client::connect(start_server().await).await;
    c.cmd(&["SET", "a", "1"]).await;
    assert_eq!(c.cmd(&["EXISTS", "a", "b", "a"]).await, int(2));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn completed_write_is_visible_to_other_clients() {
    let addr = start_server().await;
    let mut writer = Client::connect(addr).await;
    let mut reader = Client::connect(addr).await;
    assert_eq!(writer.cmd(&["SET", "k", "v1"]).await, ok());
    assert_eq!(reader.cmd(&["GET", "k"]).await, bulk("v1"));
    assert_eq!(writer.cmd(&["SET", "k", "v2"]).await, ok());
    assert_eq!(reader.cmd(&["GET", "k"]).await, bulk("v2"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_clients_lose_no_writes() {
    let addr = start_server().await;
    let tasks: Vec<_> = (0..50)
        .map(|i| {
            tokio::spawn(async move {
                let mut c = Client::connect(addr).await;
                let (key, val) = (format!("key{i}"), format!("val{i}"));
                assert_eq!(c.cmd(&["SET", &key, &val]).await, ok());
                assert_eq!(c.cmd(&["GET", &key]).await, bulk(&val));
            })
        })
        .collect();
    for t in tasks {
        t.await.unwrap();
    }

    let mut c = Client::connect(addr).await;
    let keys: Vec<String> = (0..50).map(|i| format!("key{i}")).collect();
    let mut args = vec!["EXISTS"];
    args.extend(keys.iter().map(String::as_str));
    assert_eq!(c.cmd(&args).await, int(50));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_overwrites_leave_one_whole_value() {
    let addr = start_server().await;
    let values: Vec<String> = (0..50)
        .map(|i| format!("value-{i}-{}", "x".repeat(i)))
        .collect();
    let tasks: Vec<_> = values
        .iter()
        .cloned()
        .map(|v| {
            tokio::spawn(async move {
                let mut c = Client::connect(addr).await;
                assert_eq!(c.cmd(&["SET", "shared", &v]).await, ok());
            })
        })
        .collect();
    for t in tasks {
        t.await.unwrap();
    }

    let mut c = Client::connect(addr).await;
    let final_value = c.cmd(&["GET", "shared"]).await;
    assert!(values.iter().any(|v| final_value == bulk(v)));
}
