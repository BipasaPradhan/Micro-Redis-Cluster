//! The cluster's internal messages

use bytes::Bytes;

use crate::protocol::{Frame, Reply};
use crate::ring::Ring;
use crate::storage::Value;

/// Error to refuse key it does not own
pub const NOT_OWNER: &str = "NOTOWNER";

pub fn not_owner_reply(epoch: u64) -> Reply {
    Reply::error(format!("{NOT_OWNER} {epoch}"))
}

pub fn refused_epoch(frame: &Frame) -> Option<u64> {
    let Frame::Error(message) = frame else {
        return None;
    };
    std::str::from_utf8(message)
        .ok()?
        .strip_prefix(NOT_OWNER)?
        .strip_prefix(' ')?
        .parse()
        .ok()
}

const DBSIZE: &str = "DBSIZE";
const BEGIN: &str = "MIG.BEGIN";
const DUMP: &str = "MIG.DUMP";
const LOAD: &str = "MIG.LOAD";
const COMMIT: &str = "MIG.COMMIT";

/// Everything the coordinator can ask a storage node to do
#[derive(Debug, Clone, PartialEq)]
pub enum NodeRequest {
    /// Ask how many keys the node stores
    KeyCount,

    /// Migration starts
    Begin { current: Ring, next: Ring },

    /// Hand over keys
    Dump { max: usize },

    /// Store the handed keys
    Load { entries: Vec<(Vec<u8>, Value)> },

    /// `ring` updated
    Commit { ring: Ring },
}

impl NodeRequest {
    // Is it an internal node-node command
    pub fn is_internal(name: &[u8]) -> bool {
        [DBSIZE, BEGIN, DUMP, LOAD, COMMIT]
            .iter()
            .any(|n| n.as_bytes() == name)
    }

    /// Encode as RESP
    pub fn to_args(&self) -> Vec<Vec<u8>> {
        let mut args = Vec::new();
        match self {
            NodeRequest::KeyCount => args.push(DBSIZE.into()),

            NodeRequest::Begin { current, next } => {
                args.push(BEGIN.into());
                push_ring(&mut args, current);
                push_ring(&mut args, next);
            }

            NodeRequest::Dump { max } => {
                args.push(DUMP.into());
                args.push(max.to_string().into_bytes());
            }

            NodeRequest::Load { entries } => {
                args.push(LOAD.into());
                args.extend(encode_entries(entries));
            }

            NodeRequest::Commit { ring } => {
                args.push(COMMIT.into());
                push_ring(&mut args, ring);
            }
        }
        args
    }

    /// Decode RESP command
    pub fn parse(args: &[Vec<u8>]) -> Result<Self, String> {
        let Some((name, rest)) = args.split_first() else {
            return Err("empty command".into());
        };

        let name = String::from_utf8_lossy(name).to_ascii_uppercase();
        let mut rest = rest.iter();

        let request = match name.as_str() {
            DBSIZE => NodeRequest::KeyCount,

            BEGIN => NodeRequest::Begin {
                current: take_ring(&mut rest)?,
                next: take_ring(&mut rest)?,
            },

            DUMP => NodeRequest::Dump {
                max: take_number(&mut rest, "max")?,
            },

            LOAD => {
                let remaining: Vec<Vec<u8>> = rest.by_ref().cloned().collect();
                NodeRequest::Load {
                    entries: decode_entries(&remaining)?,
                }
            }

            COMMIT => NodeRequest::Commit {
                ring: take_ring(&mut rest)?,
            },

            other => return Err(format!("unknown internal command '{other}'")),
        };

        if rest.next().is_some() {
            return Err(format!("too many arguments for '{name}'"));
        }

        Ok(request)
    }
}

fn push_ring(args: &mut Vec<Vec<u8>>, ring: &Ring) {
    args.push(ring.epoch().to_string().into_bytes());

    args.push(ring.vnodes().to_string().into_bytes());

    args.push(ring.nodes().len().to_string().into_bytes());

    args.extend(ring.nodes().iter().map(|n| n.as_bytes().to_vec()));
}

fn take_ring<'a>(args: &mut impl Iterator<Item = &'a Vec<u8>>) -> Result<Ring, String> {
    let epoch = take_number(args, "epoch")?;
    let vnodes = take_number(args, "vnodes")?;
    let count: usize = take_number(args, "node count")?;
    let mut nodes = Vec::with_capacity(count);
    for _ in 0..count {
        let addr = args.next().ok_or("missing node address")?;
        nodes.push(String::from_utf8(addr.clone()).map_err(|_| "node address is not UTF-8")?);
    }
    Ring::new(epoch, nodes, vnodes).map_err(|e| e.to_string())
}

fn take_number<'a, N: std::str::FromStr>(
    args: &mut impl Iterator<Item = &'a Vec<u8>>,
    what: &str,
) -> Result<N, String> {
    let arg = args.next().ok_or_else(|| format!("missing {what}"))?;

    std::str::from_utf8(arg)
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| format!("{what} is not a number"))
}

pub fn encode_entries(entries: &[(Vec<u8>, Value)]) -> Vec<Vec<u8>> {
    let mut out = Vec::new();

    for (key, value) in entries {
        out.push(key.clone());
        match value {
            Value::String(data) => {
                out.push(b"string".to_vec());
                out.push(data.clone());
            }

            Value::List(items) => {
                out.push(b"list".to_vec());
                out.push(items.len().to_string().into_bytes());
                out.extend(items.iter().cloned());
            }
        }
    }
    out
}

pub fn decode_entries(flat: &[Vec<u8>]) -> Result<Vec<(Vec<u8>, Value)>, String> {
    let mut entries = Vec::new();
    let mut parts = flat.iter();

    while let Some(key) = parts.next() {
        let kind = parts.next().ok_or("entry without a type")?;
        let value = match kind.as_slice() {
            b"string" => Value::String(parts.next().ok_or("string without a value")?.clone()),

            b"list" => {
                let count: usize = take_number(&mut parts, "list length")?;
                let mut items = std::collections::VecDeque::with_capacity(count);
                for _ in 0..count {
                    items.push_back(parts.next().ok_or("list shorter than its length")?.clone());
                }
                Value::List(items)
            }
            other => return Err(format!("unknown type {:?}", String::from_utf8_lossy(other))),
        };
        entries.push((key.clone(), value));
    }
    Ok(entries)
}

pub fn entries_reply(entries: &[(Vec<u8>, Value)]) -> Reply {
    Reply::Array(
        encode_entries(entries)
            .into_iter()
            .map(Reply::Bulk)
            .collect(),
    )
}

pub fn entries_from_frame(frame: &Frame) -> Result<Vec<(Vec<u8>, Value)>, String> {
    let Frame::Array(Some(items)) = frame else {
        return Err(format!("expected an array, got {frame:?}"));
    };
    let flat = items
        .iter()
        .map(|item| match item {
            Frame::BulkString(Some(bytes)) => Ok(bytes.to_vec()),
            other => Err(format!("expected a bulk string, got {other:?}")),
        })
        .collect::<Result<Vec<_>, _>>()?;

    decode_entries(&flat)
}

pub fn expect_integer(frame: &Frame) -> Result<i64, String> {
    match frame {
        Frame::Integer(n) => Ok(*n),
        Frame::Error(e) => Err(String::from_utf8_lossy(e).into_owned()),
        other => Err(format!("expected an integer, got {other:?}")),
    }
}

/// Used by tests in other modules to fake a node's refusal
pub fn not_owner_frame(epoch: u64) -> Frame {
    Frame::Error(Bytes::from(format!("{NOT_OWNER} {epoch}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;

    fn ring(epoch: u64, nodes: &[&str]) -> Ring {
        Ring::new(epoch, nodes.iter().map(|n| n.to_string()).collect(), 20).unwrap()
    }

    fn sample_entries() -> Vec<(Vec<u8>, Value)> {
        vec![
            (b"s".to_vec(), Value::String(b"hello\r\nworld".to_vec())),
            (b"empty".to_vec(), Value::String(vec![])),
            (
                b"l".to_vec(),
                Value::List(VecDeque::from(vec![
                    b"a".to_vec(),
                    b"".to_vec(),
                    b"list".to_vec(),
                ])),
            ),
            (b"list".to_vec(), Value::String(b"string".to_vec())),
        ]
    }

    #[test]
    fn every_request_survives_a_round_trip() {
        let requests = [
            NodeRequest::KeyCount,
            NodeRequest::Begin {
                current: ring(1, &["a:1", "b:2"]),
                next: ring(2, &["a:1", "b:2", "c:3"]),
            },
            NodeRequest::Dump { max: 500 },
            NodeRequest::Load {
                entries: sample_entries(),
            },
            NodeRequest::Load { entries: vec![] },
            NodeRequest::Commit {
                ring: ring(7, &["x:9"]),
            },
        ];
        for request in requests {
            assert_eq!(NodeRequest::parse(&request.to_args()), Ok(request.clone()));
        }
    }

    #[test]
    fn internal_names_are_recognised() {
        for name in ["DBSIZE", "MIG.BEGIN", "MIG.DUMP", "MIG.LOAD", "MIG.COMMIT"] {
            assert!(NodeRequest::is_internal(name.as_bytes()));
        }
        assert!(!NodeRequest::is_internal(b"GET"));
    }

    #[test]
    fn malformed_requests_are_errors_not_panics() {
        let bad: &[&[&str]] = &[
            &[],
            &["MIG.NOPE"],
            &["MIG.DUMP"],
            &["MIG.DUMP", "lots"],
            &["MIG.DUMP", "5", "extra"],
            &["MIG.BEGIN", "1", "20", "2", "a:1"],
            &["MIG.COMMIT", "1", "20", "0"],
            &["MIG.LOAD", "k"],
            &["MIG.LOAD", "k", "list", "3", "a"],
            &["MIG.LOAD", "k", "set", "x"],
        ];
        for args in bad {
            let args: Vec<Vec<u8>> = args.iter().map(|a| a.as_bytes().to_vec()).collect();
            assert!(
                NodeRequest::parse(&args).is_err(),
                "{args:?} should be rejected"
            );
        }
    }

    #[test]
    fn dump_replies_survive_a_round_trip() {
        let entries = sample_entries();
        let frame = entries_reply(&entries).into_resp_frame();
        assert_eq!(entries_from_frame(&frame), Ok(entries));
    }

    #[test]
    fn refusals_are_recognised() {
        assert_eq!(
            refused_epoch(&not_owner_reply(7).into_resp_frame()),
            Some(7)
        );
        assert_eq!(refused_epoch(&not_owner_frame(0)), Some(0));
        assert_eq!(refused_epoch(&Frame::Error(Bytes::from("ERR nope"))), None);
        assert_eq!(
            refused_epoch(&Frame::Error(Bytes::from("NOTOWNERX 3"))),
            None
        );
        assert_eq!(refused_epoch(&Frame::Integer(3)), None);
    }
}
