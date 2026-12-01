//! The consistent-hashing ring: which storage node owns which key.

// Key and virtual node get a position on a circle of 2^64 -> points belong to first virtual node at or after its position (clockwise)

use std::fmt;

use bytes::Bytes;
use resp_rs::resp2::Frame;
use xxhash_rust::xxh3::xxh3_64;

use crate::protocol::Reply;

/// Errors
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RingError {
    /// A ring needs at least one storage node
    NoNodes,

    /// Each node needs at least one virtual node
    NoVnodes,

    /// The same address appears twice
    DuplicateNode(String),

    /// Adding a node that is already a member
    AlreadyMember(String),

    /// Removing a node that is not a member
    NotMember(String),

    /// A RING reply that doesn't have the expected shape
    Malformed(&'static str),
}

impl fmt::Display for RingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RingError::NoNodes => write!(f, "a ring needs at least one node"),

            RingError::NoVnodes => write!(f, "vnodes must be at least 1"),

            RingError::DuplicateNode(a) => write!(f, "node {a} is listed twice"),

            RingError::AlreadyMember(a) => write!(f, "node {a} is already a member"),

            RingError::NotMember(a) => write!(f, "node {a} is not a member"),

            RingError::Malformed(why) => write!(f, "malformed ring: {why}"),
        }
    }
}
impl std::error::Error for RingError {}

/// The ring: who the storage nodes are, and where their virtual nodes sit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ring {
    /// Version number -> every membership change makes the number go higher
    epoch: u64,

    /// Num of virtual nodes per storage node
    vnodes: usize,

    /// Storage node addresses, sorted
    nodes: Vec<String>,

    /// One vnode spot on the ring ->(position, index of which node owns it (as per the nodes list))
    tokens: Vec<(u64, usize)>,
}

/// A key's position on the ring: hash of raw bytes
pub fn key_position(key: &[u8]) -> u64 {
    xxh3_64(key)
}

/// The position of virtual node number `i` of the node at `addr` -> pos = hash "addr#i"
pub fn vnode_position(addr: &str, i: usize) -> u64 {
    xxh3_64(format!("{addr}#{i}").as_bytes())
}

impl Ring {
    /// Build the ring for `nodes`, each with `vnodes` virtual nodes
    pub fn new(epoch: u64, nodes: Vec<String>, vnodes: usize) -> Result<Self, RingError> {
        if nodes.is_empty() {
            return Err(RingError::NoNodes);
        }

        if vnodes == 0 {
            return Err(RingError::NoVnodes);
        }

        let mut nodes = nodes;
        nodes.sort();

        if let Some(pair) = nodes.windows(2).find(|pair| pair[0] == pair[1]) {
            return Err(RingError::DuplicateNode(pair[0].clone()));
        }

        let mut tokens: Vec<(u64, usize)> = nodes
            .iter()
            .enumerate()
            .flat_map(|(index, addr)| (0..vnodes).map(move |i| (vnode_position(addr, i), index)))
            .collect();
        tokens.sort_unstable();

        Ok(Self {
            epoch,
            vnodes,
            nodes,
            tokens,
        })
    }

    /// The node that owns `key`
    pub fn owner(&self, key: &[u8]) -> &str {
        self.owner_of_position(key_position(key))
    }

    /// The node that owns the ring position `position`: the first virtual node at or after it
    pub fn owner_of_position(&self, position: u64) -> &str {
        let i = self.tokens.partition_point(|&(token, _)| token < position);

        let (_, node) = self.tokens.get(i).unwrap_or(&self.tokens[0]);
        &self.nodes[*node]
    }

    /// The same nodes plus `addr`, at the next epoch
    pub fn with_node(&self, addr: &str) -> Result<Self, RingError> {
        if self.contains(addr) {
            return Err(RingError::AlreadyMember(addr.to_string()));
        }

        let mut nodes = self.nodes.clone();
        nodes.push(addr.to_string());
        Ring::new(self.epoch + 1, nodes, self.vnodes)
    }

    /// The same nodes minus `addr`, at the next epoch
    pub fn without_node(&self, addr: &str) -> Result<Self, RingError> {
        if !self.contains(addr) {
            return Err(RingError::NotMember(addr.to_string()));
        }

        let nodes = self.nodes.iter().filter(|n| *n != addr).cloned().collect();
        Ring::new(self.epoch + 1, nodes, self.vnodes)
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn vnodes(&self) -> usize {
        self.vnodes
    }

    /// Member addresses, sorted
    pub fn nodes(&self) -> &[String] {
        &self.nodes
    }

    pub fn contains(&self, addr: &str) -> bool {
        self.nodes.iter().any(|n| n == addr)
    }

    /// Encode as the coordinator's RING reply: [epoch, vnodes, addr, ...]
    pub fn to_reply(&self) -> Reply {
        let mut items = vec![
            Reply::Integer(self.epoch as i64),
            Reply::Integer(self.vnodes as i64),
        ];

        items.extend(
            self.nodes
                .iter()
                .map(|n| Reply::Bulk(n.as_bytes().to_vec())),
        );
        Reply::Array(items)
    }

    /// Decode a RING reply received from the coordinator
    pub fn from_frame(frame: &Frame) -> Result<Self, RingError> {
        let Frame::Array(Some(items)) = frame else {
            return Err(RingError::Malformed("expected an array"));
        };

        let [Frame::Integer(epoch), Frame::Integer(vnodes), addrs @ ..] = items.as_slice() else {
            return Err(RingError::Malformed("expected [epoch, vnodes, addr...]"));
        };

        let epoch = u64::try_from(*epoch).map_err(|_| RingError::Malformed("negative epoch"))?;

        let vnodes =
            usize::try_from(*vnodes).map_err(|_| RingError::Malformed("negative vnodes"))?;

        let nodes = addrs
            .iter()
            .map(|item| match item {
                Frame::BulkString(Some(bytes)) => bulk_to_string(bytes),
                _ => Err(RingError::Malformed("node address must be a bulk string")),
            })
            .collect::<Result<Vec<_>, _>>()?;

        Ring::new(epoch, nodes, vnodes)
    }
}

fn bulk_to_string(bytes: &Bytes) -> Result<String, RingError> {
    String::from_utf8(bytes.to_vec()).map_err(|_| RingError::Malformed("node address is not UTF-8"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addrs(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    fn three() -> Ring {
        Ring::new(1, addrs(&["n1:1", "n2:2", "n3:3"]), 100).unwrap()
    }

    fn keys(n: usize) -> impl Iterator<Item = Vec<u8>> {
        (0..n).map(|i| format!("key:{i}").into_bytes())
    }

    fn from_tokens(nodes: &[&str], tokens: Vec<(u64, usize)>) -> Ring {
        Ring {
            epoch: 0,
            vnodes: 1,
            nodes: addrs(nodes),
            tokens,
        }
    }

    #[test]
    fn key_position_is_xxh3_with_seed_0() {
        assert_eq!(
            key_position(b"hello"),
            xxhash_rust::xxh3::xxh3_64_with_seed(b"hello", 0)
        );
    }

    #[test]
    fn a_key_belongs_to_the_first_token_at_or_after_it() {
        let ring = from_tokens(&["a", "b", "c"], vec![(100, 0), (200, 1), (300, 2)]);
        assert_eq!(ring.owner_of_position(0), "a");
        assert_eq!(ring.owner_of_position(100), "a");
        assert_eq!(ring.owner_of_position(101), "b");
        assert_eq!(ring.owner_of_position(200), "b");
        assert_eq!(ring.owner_of_position(250), "c");
        assert_eq!(ring.owner_of_position(300), "c");
    }

    #[test]
    fn positions_after_the_last_token_wrap_around_to_the_first() {
        let ring = from_tokens(&["a", "b", "c"], vec![(100, 0), (200, 1), (300, 2)]);
        assert_eq!(ring.owner_of_position(301), "a");
        assert_eq!(ring.owner_of_position(u64::MAX), "a");
    }

    #[test]
    fn a_single_node_owns_everything() {
        let ring = Ring::new(1, addrs(&["only:1"]), 10).unwrap();
        assert!(keys(1000).all(|k| ring.owner(&k) == "only:1"));
    }

    #[test]
    fn every_node_gets_vnodes_tokens() {
        let ring = three();
        assert_eq!(ring.tokens.len(), 300);
        for node in 0..3 {
            assert_eq!(ring.tokens.iter().filter(|(_, n)| *n == node).count(), 100);
        }
        assert!(ring.tokens.is_sorted());
    }

    #[test]
    fn the_same_inputs_give_the_same_ring_in_any_order() {
        let a = Ring::new(1, addrs(&["n1:1", "n2:2", "n3:3"]), 100).unwrap();
        let b = Ring::new(1, addrs(&["n3:3", "n1:1", "n2:2"]), 100).unwrap();
        assert_eq!(a, b);
        assert!(keys(1000).all(|k| a.owner(&k) == b.owner(&k)));
    }

    #[test]
    fn every_node_owns_a_fair_share_with_many_vnodes() {
        let ring = three();
        let mut counts = std::collections::HashMap::new();
        for k in keys(30_000) {
            *counts.entry(ring.owner(&k).to_string()).or_insert(0) += 1;
        }
        assert_eq!(counts.len(), 3);
        let max = *counts.values().max().unwrap() as f64;
        assert!(max / 10_000.0 < 1.3, "too unbalanced: {counts:?}");
    }

    #[test]
    fn adding_a_node_only_moves_keys_to_that_node() {
        let before = three();
        let after = before.with_node("n4:4").unwrap();
        assert_eq!(after.epoch(), before.epoch() + 1);

        let mut moved = 0;
        for k in keys(20_000) {
            let (old, new) = (before.owner(&k), after.owner(&k));
            if old != new {
                assert_eq!(new, "n4:4", "a key moved between two old nodes");
                moved += 1;
            }
        }
        let fraction = moved as f64 / 20_000.0;
        assert!((0.15..0.35).contains(&fraction), "moved {fraction}");
    }

    #[test]
    fn removing_a_node_only_moves_that_nodes_keys() {
        let before = three();
        let after = before.without_node("n2:2").unwrap();
        for k in keys(20_000) {
            let (old, new) = (before.owner(&k), after.owner(&k));
            if old != new {
                assert_eq!(old, "n2:2", "a key moved off a node that stayed");
            }
            assert_ne!(new, "n2:2");
        }
    }

    #[test]
    fn invalid_rings_are_rejected() {
        assert_eq!(Ring::new(0, vec![], 10), Err(RingError::NoNodes));
        assert_eq!(Ring::new(0, addrs(&["a"]), 0), Err(RingError::NoVnodes));
        assert_eq!(
            Ring::new(0, addrs(&["a", "b", "a"]), 10),
            Err(RingError::DuplicateNode("a".into()))
        );
        let ring = three();
        assert_eq!(
            ring.with_node("n1:1"),
            Err(RingError::AlreadyMember("n1:1".into()))
        );
        assert_eq!(
            ring.without_node("zz:9"),
            Err(RingError::NotMember("zz:9".into()))
        );
        let single = Ring::new(0, addrs(&["a"]), 10).unwrap();
        assert_eq!(single.without_node("a"), Err(RingError::NoNodes));
    }

    #[test]
    fn a_ring_survives_the_trip_through_a_reply() {
        let ring = three();
        let frame = ring.to_reply().into_resp_frame();
        assert_eq!(Ring::from_frame(&frame), Ok(ring));
    }

    #[test]
    fn malformed_ring_replies_are_rejected() {
        let bad = [
            Frame::Integer(3),
            Frame::Array(Some(vec![Frame::Integer(1)])),
            Frame::Array(Some(vec![Frame::Integer(-1), Frame::Integer(10)])),
            Frame::Array(Some(vec![
                Frame::Integer(1),
                Frame::Integer(10),
                Frame::Integer(5),
            ])),
            Frame::Array(Some(vec![Frame::Integer(1), Frame::Integer(10)])), // no nodes
        ];
        for frame in bad {
            assert!(
                Ring::from_frame(&frame).is_err(),
                "{frame:?} should be rejected"
            );
        }
    }
}
