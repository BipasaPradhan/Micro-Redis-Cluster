//! A client connection that reads commands and writes replies -> built on top of resp crate

use std::io;

use futures::{SinkExt, StreamExt};
use resp_rs::codec::CodecError;
use resp_rs::resp2::{Codec, Frame};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_util::codec::Framed;

use super::Reply;

/// Turns incoming and outgoing frames into bytes
pub struct Connection<T> {
    framed: Framed<T, Codec>,
    pending: Option<Frame>,
}

impl<T> Connection<T>
where
    T: AsyncRead + AsyncWrite + Unpin,
{
    /// Wrap a byte stream in a RESP2 connection
    pub fn new(stream: T) -> Self {
        Self {
            framed: Framed::new(stream, Codec::new()),
            pending: None,
        }
    }

    /// Read the next command as a list of arguments
    pub async fn read_command(&mut self) -> io::Result<Option<Vec<Vec<u8>>>> {
        if let Some(frame) = self.pending.take() {
            return frame_to_args(frame).map(Some);
        }

        match self.framed.next().await {
            None => Ok(None),
            Some(Err(e)) => Err(into_io_error(e)),
            Some(Ok(frame)) => frame_to_args(frame).map(Some),
        }
    }

    pub async fn closed(&mut self) {
        if self.pending.is_none() {
            match self.framed.next().await {
                None | Some(Err(_)) => return,
                Some(Ok(frame)) => self.pending = Some(frame),
            }
        }
        std::future::pending::<()>().await
    }

    /// Send a reply to the client
    pub async fn write_reply(&mut self, reply: Reply) -> io::Result<()> {
        self.framed
            .send(reply.into_resp_frame())
            .await
            .map_err(into_io_error)
    }

    /// Send an already-encoded RESP frame
    pub async fn write_frame(&mut self, frame: Frame) -> io::Result<()> {
        self.framed.send(frame).await.map_err(into_io_error)
    }
}

/// Turn a parsed frame into command arguments -> clients send as array of bulk strings
fn frame_to_args(frame: Frame) -> io::Result<Vec<Vec<u8>>> {
    let Frame::Array(Some(items)) = frame else {
        return Err(protocol_error(
            "Expected a command as an array of bulk strings",
        ));
    };
    items
        .into_iter()
        .map(|item| match item {
            Frame::BulkString(Some(data)) => Ok(data.to_vec()),
            _ => Err(protocol_error("Commands must be bulk strings")),
        })
        .collect()
}

/// Convert resp-rs's error type into an io::Error -> close connection
pub(super) fn into_io_error(e: CodecError) -> io::Error {
    match e {
        CodecError::Io(e) => e,
        other => io::Error::new(io::ErrorKind::InvalidData, other),
    }
}

/// An error for input that isn't a valid command -> close connection
fn protocol_error(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn pipe() -> (Connection<tokio::io::DuplexStream>, tokio::io::DuplexStream) {
        let (server, client) = tokio::io::duplex(1024);
        (Connection::new(server), client)
    }

    #[tokio::test]
    async fn reads_a_command() {
        let (mut conn, mut client) = pipe();
        client
            .write_all(b"*2\r\n$4\r\nPING\r\n$5\r\nhello\r\n")
            .await
            .unwrap();
        let args = conn.read_command().await.unwrap();
        assert_eq!(args, Some(vec![b"PING".to_vec(), b"hello".to_vec()]));
    }

    #[tokio::test]
    async fn values_may_contain_crlf() {
        let (mut conn, mut client) = pipe();
        client.write_all(b"*1\r\n$4\r\na\r\nb\r\n").await.unwrap();
        let args = conn.read_command().await.unwrap();
        assert_eq!(args, Some(vec![b"a\r\nb".to_vec()]));
    }

    #[tokio::test]
    async fn command_split_across_writes() {
        let (mut conn, mut client) = pipe();
        let reader = tokio::spawn(async move { conn.read_command().await });
        client.write_all(b"*1\r\n$4\r\nPI").await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        client.write_all(b"NG\r\n").await.unwrap();
        let args = reader.await.unwrap().unwrap();
        assert_eq!(args, Some(vec![b"PING".to_vec()]));
    }

    #[tokio::test]
    async fn clean_disconnect() {
        let (mut conn, client) = pipe();
        drop(client);
        assert_eq!(conn.read_command().await.unwrap(), None);
    }

    #[tokio::test]
    async fn disconnect_mid_command_is_an_error() {
        let (mut conn, mut client) = pipe();
        client.write_all(b"*2\r\n$4\r\nPING\r\n").await.unwrap();
        drop(client);
        assert!(conn.read_command().await.is_err());
    }

    #[tokio::test]
    async fn rejects_non_array_command() {
        let (mut conn, mut client) = pipe();
        client.write_all(b"+PING\r\n").await.unwrap();
        assert!(conn.read_command().await.is_err());
    }

    #[tokio::test]
    async fn rejects_garbage() {
        let (mut conn, mut client) = pipe();
        client.write_all(b"hello\r\n").await.unwrap();
        assert!(conn.read_command().await.is_err());
    }

    #[tokio::test]
    async fn writes_a_reply() {
        let (mut conn, mut client) = pipe();
        conn.write_reply(Reply::Simple("PONG".into()))
            .await
            .unwrap();
        let mut buf = [0u8; 7];
        client.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"+PONG\r\n");
    }

    #[tokio::test]
    async fn closed_resolves_when_the_client_disconnects() {
        let (mut conn, client) = pipe();
        drop(client);
        conn.closed().await;
    }

    #[tokio::test]
    async fn a_command_sent_while_watching_is_kept() {
        let (mut conn, mut client) = pipe();
        client.write_all(b"*1\r\n$4\r\nPING\r\n").await.unwrap();
        // closed() reads the command, keeps it, and keeps waiting.
        let watch = tokio::time::timeout(std::time::Duration::from_millis(50), conn.closed()).await;
        assert!(
            watch.is_err(),
            "closed() should not finish while the client is connected"
        );
        assert_eq!(
            conn.read_command().await.unwrap(),
            Some(vec![b"PING".to_vec()])
        );
    }
}
