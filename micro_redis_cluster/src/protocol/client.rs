//! The client side of RESP2: send a command, wait for its reply.
use std::io;

use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use resp_rs::resp2::{Codec, Frame};
use tokio::net::TcpStream;
use tokio_util::codec::Framed;

use super::connection::into_io_error;

/// One TCP connection to a RESP server (a storage node or the coordinator)
pub struct Client {
    addr: String,
    framed: Framed<TcpStream, Codec>,
    unfinished: bool,
}

impl Client {
    /// Open a connection to `addr` ("host:port")
    pub async fn connect(addr: &str) -> io::Result<Self> {
        let stream = TcpStream::connect(addr).await?;
        stream.set_nodelay(true)?;

        Ok(Self {
            addr: addr.to_string(),
            framed: Framed::new(stream, Codec::new()),
            unfinished: false,
        })
    }

    /// The address this client is connected to
    pub fn addr(&self) -> &str {
        &self.addr
    }

    pub async fn call<A: AsRef<[u8]>>(&mut self, args: &[A]) -> io::Result<Frame> {
        if self.unfinished {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                format!(
                    "connection to {} is unusable: an earlier call was cancelled or failed",
                    self.addr
                ),
            ));
        }

        self.unfinished = true;

        let command = Frame::Array(Some(
            args.iter()
                .map(|arg| Frame::BulkString(Some(Bytes::copy_from_slice(arg.as_ref()))))
                .collect(),
        ));
        self.framed.send(command).await.map_err(into_io_error)?;

        match self.framed.next().await {
            Some(Ok(reply)) => {
                self.unfinished = false;
                Ok(reply)
            }

            Some(Err(e)) => Err(into_io_error(e)),

            None => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!("{} closed the connection", self.addr),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    async fn server() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(crate::server::serve(listener));
        addr
    }

    fn bulk(s: &str) -> Frame {
        Frame::BulkString(Some(Bytes::copy_from_slice(s.as_bytes())))
    }

    #[tokio::test]
    async fn sends_commands_and_reads_each_kind_of_reply() {
        let mut c = Client::connect(&server().await).await.unwrap();
        assert_eq!(
            c.call(&["SET", "k", "v"]).await.unwrap(),
            Frame::SimpleString(Bytes::from("OK"))
        );
        assert_eq!(c.call(&["GET", "k"]).await.unwrap(), bulk("v"));
        assert_eq!(
            c.call(&["GET", "nope"]).await.unwrap(),
            Frame::BulkString(None)
        );
        assert_eq!(
            c.call(&["RPUSH", "l", "a", "b"]).await.unwrap(),
            Frame::Integer(2)
        );
        assert_eq!(
            c.call(&["LRANGE", "l", "0", "-1"]).await.unwrap(),
            Frame::Array(Some(vec![bulk("a"), bulk("b")]))
        );
    }

    #[tokio::test]
    async fn an_error_reply_is_ok_not_err() {
        let mut c = Client::connect(&server().await).await.unwrap();
        let reply = c.call(&["GET"]).await.unwrap();
        assert!(matches!(reply, Frame::Error(_)));
        assert_eq!(
            c.call(&["PING"]).await.unwrap(),
            Frame::SimpleString(Bytes::from("PONG"))
        );
    }

    #[tokio::test]
    async fn arguments_can_be_any_bytes() {
        let mut c = Client::connect(&server().await).await.unwrap();
        let args: Vec<Vec<u8>> = vec![b"SET".to_vec(), b"k\r\n".to_vec(), vec![0, 255, 13, 10]];
        c.call(&args).await.unwrap();
        assert_eq!(
            c.call(&[b"GET".as_slice(), b"k\r\n"]).await.unwrap(),
            Frame::BulkString(Some(Bytes::from(vec![0, 255, 13, 10])))
        );
    }

    #[tokio::test]
    async fn connecting_to_nothing_is_an_error() {
        let addr = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap();
        assert!(Client::connect(&addr.to_string()).await.is_err());
    }

    #[tokio::test]
    async fn a_server_hanging_up_is_an_error() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 64];
            let _ = socket.read(&mut buf).await;
            socket.shutdown().await.unwrap();
        });
        let mut c = Client::connect(&addr).await.unwrap();
        let err = c.call(&["PING"]).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);

        // After a failure, the client refuses to be reused
        let err = c.call(&["PING"]).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotConnected);
    }

    #[tokio::test]
    async fn a_cancelled_call_makes_the_client_refuse_further_calls() {
        // A server that answers PING only after a delay, like a slow node
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 64];
            loop {
                if socket.read(&mut buf).await.unwrap_or(0) == 0 {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                let _ = socket.write_all(b"+PONG\r\n").await;
            }
        });

        let mut c = Client::connect(&addr).await.unwrap();

        let timed_out =
            tokio::time::timeout(std::time::Duration::from_millis(20), c.call(&["PING"])).await;
        assert!(timed_out.is_err(), "the call should have been cancelled");

        let err = c.call(&["GET", "k"]).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotConnected);
    }

    #[tokio::test]
    async fn many_calls_in_a_row_each_get_their_own_reply() {
        let mut c = Client::connect(&server().await).await.unwrap();
        for i in 0..200 {
            let value = i.to_string();
            c.call(&["SET", "k", &value]).await.unwrap();
            assert_eq!(c.call(&["GET", "k"]).await.unwrap(), bulk(&value));
        }
    }
}
