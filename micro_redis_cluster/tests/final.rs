mod common;

use std::time::{Duration, Instant};

use common::{Client, bulk, int, ok, start_server};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blocked_clients_do_not_slow_down_others() {
    let addr = start_server().await;
    let mut blocked = Vec::new();
    for i in 0..100 {
        blocked.push(tokio::spawn(async move {
            let mut c = Client::connect(addr).await;
            c.cmd(&["BLPOP", &format!("never{i}"), "0"]).await
        }));
    }
    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut c = Client::connect(addr).await;
    let start = Instant::now();
    for i in 0..100 {
        let key = format!("k{i}");
        assert_eq!(c.cmd(&["SET", &key, "v"]).await, ok());
        assert_eq!(c.cmd(&["GET", &key]).await, bulk("v"));
    }
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "took {:?}",
        start.elapsed()
    );

    for b in &blocked {
        assert!(!b.is_finished()); // still blocked, as they should be
    }
    for b in blocked {
        b.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bad_client_does_not_affect_others() {
    let addr = start_server().await;
    let mut good = Client::connect(addr).await;
    assert_eq!(good.cmd(&["SET", "k", "v"]).await, ok());

    let mut bad = TcpStream::connect(addr).await.unwrap();
    bad.write_all(b"this is not RESP\r\n").await.unwrap();
    let mut rest = Vec::new();
    let read = tokio::time::timeout(Duration::from_secs(2), bad.read_to_end(&mut rest)).await;
    assert!(read.is_ok(), "the server should close the bad connection");

    assert_eq!(good.cmd(&["GET", "k"]).await, bulk("v"));
    let mut newcomer = Client::connect(addr).await;
    assert_eq!(newcomer.cmd(&["EXISTS", "k"]).await, int(1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hundreds_of_clients_at_once() {
    let addr = start_server().await;
    let tasks: Vec<_> = (0..300)
        .map(|i| {
            tokio::spawn(async move {
                let mut c = Client::connect(addr).await;
                let key = format!("key{i}");
                assert_eq!(c.cmd(&["SET", &key, &i.to_string()]).await, ok());
                assert!(!c.cmd(&["RPUSH", "shared", &key]).await.is_error());
                assert_eq!(c.cmd(&["GET", &key]).await, bulk(&i.to_string()));
            })
        })
        .collect();
    for t in tasks {
        t.await.unwrap();
    }
    let mut c = Client::connect(addr).await;
    assert_eq!(c.cmd(&["RPUSH", "shared", "last"]).await, int(301));
}
