//! The values stored under keys
use std::collections::VecDeque;

/// A value stored in the database
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// A Redis string: binary-safe bytes
    String(Vec<u8>),

    /// List for LPUSH and RPUSH
    List(VecDeque<Vec<u8>>),
}

/// Which end of a list to work on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum End {
    Left,
    Right,
}

impl End {
    // Add item to list
    pub(super) fn push(self, list: &mut VecDeque<Vec<u8>>, item: Vec<u8>) {
        match self {
            End::Left => list.push_front(item),
            End::Right => list.push_back(item),
        }
    }

    // Remove and return the item from list
    pub(super) fn pop(self, list: &mut VecDeque<Vec<u8>>) -> Option<Vec<u8>> {
        match self {
            End::Left => list.pop_front(),
            End::Right => list.pop_back(),
        }
    }
}
