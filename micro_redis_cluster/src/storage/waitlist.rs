//! The clients blocked in BLPOP/BRPOP on one database

use std::collections::{HashMap, VecDeque};

use tokio::sync::oneshot;

use super::Popped;
use super::error::WrongType;
use super::value::End;

pub(super) type Delivery = Result<Popped, WrongType>;

/// One blocked client
struct Blocked {
    // The keys it waits on
    keys: Vec<Vec<u8>>,

    // Which end of a list it pops from
    end: End,

    // Where to deliver the popped items
    sender: oneshot::Sender<Delivery>,
}

#[derive(Default)]
pub(super) struct WaitList {
    next_id: u64,
    blocked: HashMap<u64, Blocked>,
    queues: HashMap<Vec<u8>, VecDeque<u64>>,
}

impl WaitList {
    /// Add a blocked client waiting on `keys` at the back of each key's queue
    pub fn register(
        &mut self,
        keys: &[Vec<u8>],
        end: End,
        sender: oneshot::Sender<Delivery>,
    ) -> u64 {
        let id = self.next_id;
        self.next_id += 1;

        // Queue client only once
        let mut unique: Vec<Vec<u8>> = Vec::with_capacity(keys.len());
        for key in keys {
            if !unique.contains(key) {
                unique.push(key.clone());
            }
        }
        for key in &unique {
            self.queues.entry(key.clone()).or_default().push_back(id);
        }
        self.blocked.insert(
            id,
            Blocked {
                keys: unique,
                end,
                sender,
            },
        );
        id
    }

    /// Remove a client from every queue it's in.
    pub fn remove(&mut self, id: u64) -> Option<(End, oneshot::Sender<Delivery>)> {
        let blocked = self.blocked.remove(&id)?;
        for key in &blocked.keys {
            if let Some(queue) = self.queues.get_mut(key) {
                queue.retain(|&queued| queued != id);
                if queue.is_empty() {
                    self.queues.remove(key);
                }
            }
        }
        Some((blocked.end, blocked.sender))
    }

    /// The client that has waited longest on `key`
    pub fn first_waiting_on(&self, key: &[u8]) -> Option<u64> {
        self.queues.get(key)?.front().copied()
    }

    // For tests.
    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.blocked.is_empty() && self.queues.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys(names: &[&str]) -> Vec<Vec<u8>> {
        names.iter().map(|n| n.as_bytes().to_vec()).collect()
    }

    fn sender() -> oneshot::Sender<Delivery> {
        oneshot::channel().0
    }

    #[test]
    fn queues_are_first_come_first_served() {
        let mut list = WaitList::default();
        let first = list.register(&keys(&["k"]), End::Left, sender());
        let second = list.register(&keys(&["k"]), End::Left, sender());
        assert_eq!(list.first_waiting_on(b"k"), Some(first));
        list.remove(first);
        assert_eq!(list.first_waiting_on(b"k"), Some(second));
    }

    #[test]
    fn removal_clears_every_key_and_empty_queues() {
        let mut list = WaitList::default();
        let id = list.register(&keys(&["a", "b"]), End::Right, sender());
        assert_eq!(list.first_waiting_on(b"a"), Some(id));
        assert_eq!(list.first_waiting_on(b"b"), Some(id));
        assert!(matches!(list.remove(id), Some((End::Right, _))));
        assert_eq!(list.first_waiting_on(b"a"), None);
        assert!(list.is_empty());
    }

    #[test]
    fn removing_twice_is_harmless() {
        let mut list = WaitList::default();
        let id = list.register(&keys(&["k"]), End::Left, sender());
        assert!(list.remove(id).is_some());
        assert!(list.remove(id).is_none());
    }

    #[test]
    fn duplicate_keys_are_queued_once() {
        let mut list = WaitList::default();
        let id = list.register(&keys(&["k", "k"]), End::Left, sender());
        assert_eq!(list.queues[b"k".as_slice()].len(), 1);
        list.remove(id);
        assert!(list.is_empty());
    }
}
