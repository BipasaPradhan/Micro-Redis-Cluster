//! Replies sent back to clients.

use bytes::Bytes;
use resp_rs::resp2::Frame;

/// A reply to a command. Converts it into a RESP2 frame
#[derive(Debug, PartialEq)]
pub enum Reply {
    /// A short status string
    Simple(String),

    /// An error
    Error(String),

    /// Binary-safe data
    Bulk(Vec<u8>),

    /// The null bulk string -> no value
    Null,

    /// An integer
    Integer(i64),

    /// Array of replies
    Array(Vec<Reply>),

    /// No result
    NullArray,
}

impl Reply {
    pub fn ok() -> Self {
        Reply::Simple("OK".into())
    }

    pub fn error(msg: impl Into<String>) -> Self {
        let msg: String = msg.into();
        Reply::Error(msg.replace(['\r', '\n'], " "))
    }

    /// Convert to the resp-rs frame
    pub fn into_resp_frame(self) -> Frame {
        match self {
            Reply::Simple(s) => Frame::SimpleString(Bytes::from(s)),

            Reply::Error(msg) => Frame::Error(Bytes::from(msg)),

            Reply::Bulk(data) => Frame::BulkString(Some(Bytes::from(data))),

            Reply::Null => Frame::BulkString(None),

            Reply::Integer(n) => Frame::Integer(n),

            Reply::Array(items) => Frame::Array(Some(
                items.into_iter().map(Reply::into_resp_frame).collect(),
            )),

            Reply::NullArray => Frame::Array(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use resp_rs::resp2::frame_to_bytes;

    fn encode(reply: Reply) -> Vec<u8> {
        frame_to_bytes(&reply.into_resp_frame()).to_vec()
    }

    #[test]
    fn encodes_each_reply_type() {
        assert_eq!(encode(Reply::Simple("PONG".into())), b"+PONG\r\n");
        assert_eq!(encode(Reply::ok()), b"+OK\r\n");
        assert_eq!(encode(Reply::error("ERR bad")), b"-ERR bad\r\n");
        assert_eq!(encode(Reply::Bulk(b"hello".to_vec())), b"$5\r\nhello\r\n");
        assert_eq!(encode(Reply::Bulk(Vec::new())), b"$0\r\n\r\n");
        assert_eq!(encode(Reply::Null), b"$-1\r\n");
        assert_eq!(encode(Reply::Integer(2)), b":2\r\n");
        assert_eq!(
            encode(Reply::Array(vec![
                Reply::Bulk(b"k".to_vec()),
                Reply::Bulk(b"v".to_vec())
            ])),
            b"*2\r\n$1\r\nk\r\n$1\r\nv\r\n"
        );
        assert_eq!(encode(Reply::NullArray), b"*-1\r\n");
    }

    #[test]
    fn error_messages_cannot_contain_newlines() {
        assert_eq!(
            Reply::error("ERR unknown command 'a\r\nb'"),
            Reply::Error("ERR unknown command 'a  b'".into())
        );
    }
}
