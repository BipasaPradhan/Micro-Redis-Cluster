//! Helpers shared by tests

#![allow(dead_code)]
use std::net::SocketAddr;

use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use resp_rs::resp2::{Codec, Frame};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::codec::Framed;

pub async fn start_node() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(micro_redis_cluster::server::serve_node(listener));
    addr
}

pub async fn start_server() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(micro_redis_cluster::server::serve(listener));
    addr
}

/// Test client
pub struct Client {
    framed: Framed<TcpStream, Codec>,
}

impl Client {
    pub async fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).await.unwrap();
        Self {
            framed: Framed::new(stream, Codec::new()),
        }
    }

    pub async fn cmd(&mut self, args: &[&str]) -> Frame {
        let frame = Frame::Array(Some(
            args.iter()
                .map(|a| Frame::BulkString(Some(Bytes::copy_from_slice(a.as_bytes()))))
                .collect(),
        ));
        self.framed.send(frame).await.unwrap();
        self.framed.next().await.unwrap().unwrap()
    }
}

pub fn ok() -> Frame {
    Frame::SimpleString(Bytes::from("OK"))
}
pub fn bulk(s: &str) -> Frame {
    Frame::BulkString(Some(Bytes::copy_from_slice(s.as_bytes())))
}
pub fn null() -> Frame {
    Frame::BulkString(None)
}
pub fn int(n: i64) -> Frame {
    Frame::Integer(n)
}

pub fn null_array() -> Frame {
    Frame::Array(None)
}

pub fn pair(key: &str, value: &str) -> Frame {
    Frame::Array(Some(vec![bulk(key), bulk(value)]))
}
pub fn wrongtype() -> Frame {
    Frame::Error(Bytes::from(
        "WRONGTYPE Operation against a key holding the wrong kind of value",
    ))
}
