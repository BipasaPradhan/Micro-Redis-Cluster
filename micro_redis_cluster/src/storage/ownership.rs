//! Which keys this node may serve at the moment

use crate::ring::Ring;

/// What to do with a command on some key(s)
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    /// Node owns keys -> command can be done
    Accept,

    /// Not this node's key + epoch to know if it is behind
    Refuse { epoch: u64 },

    /// The key is arriving (migrating)
    Hold,
}

/// This node's view of the ring
#[derive(Debug)]
pub struct Ownership {
    // Node's address
    me: String,

    // If it is 1 node or in a ring
    standalone: bool,

    // The ring currently
    current: Option<Ring>,

    // The ring it is being moved it
    next: Option<Ring>,
}

impl Ownership {
    pub fn new(me: String, standalone: bool) -> Self {
        Self {
            me,
            standalone,
            current: None,
            next: None,
        }
    }

    pub fn me(&self) -> &str {
        &self.me
    }

    pub fn current(&self) -> Option<&Ring> {
        self.current.as_ref()
    }

    pub fn next(&self) -> Option<&Ring> {
        self.next.as_ref()
    }

    /// The newest epoch this node knows about (0 if it has no ring)
    pub fn epoch(&self) -> u64 {
        self.next
            .as_ref()
            .or(self.current.as_ref())
            .map_or(0, Ring::epoch)
    }

    pub(super) fn set(&mut self, current: Option<Ring>, next: Option<Ring>) {
        self.current = current;
        self.next = next;
    }

    /// The rule for one key
    pub fn decide(&self, key: &[u8]) -> Decision {
        let Some(current) = &self.current else {
            return if self.standalone {
                Decision::Accept
            } else {
                Decision::Refuse { epoch: 0 }
            };
        };
        let mine_now = current.owner(key) == self.me;

        let Some(next) = &self.next else {
            return if mine_now {
                Decision::Accept
            } else {
                Decision::Refuse {
                    epoch: current.epoch(),
                }
            };
        };
        let mine_next = next.owner(key) == self.me;

        match (mine_now, mine_next) {
            // staying here
            (true, true) => Decision::Accept,

            // leaving
            (true, false) => Decision::Refuse {
                epoch: next.epoch(),
            },

            // arriving: wait for the data
            (false, true) => Decision::Hold,

            // not the node's
            (false, false) => Decision::Refuse {
                epoch: next.epoch(),
            },
        }
    }

    /// For EXISTS (multiple nodes)
    pub fn decide_all<K: AsRef<[u8]>>(&self, keys: &[K]) -> Decision {
        let mut decision = Decision::Accept;

        for key in keys {
            match self.decide(key.as_ref()) {
                Decision::Accept => {}

                refuse @ Decision::Refuse { .. } => return refuse,

                Decision::Hold => decision = Decision::Hold,
            }
        }
        decision
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ring(epoch: u64, nodes: &[&str]) -> Ring {
        Ring::new(epoch, nodes.iter().map(|n| n.to_string()).collect(), 50).unwrap()
    }

    fn key_owned_by(ring: &Ring, owner: &str) -> Vec<u8> {
        (0..)
            .map(|i| format!("k{i}").into_bytes())
            .find(|k| ring.owner(k) == owner)
            .unwrap()
    }

    fn key_moving(r1: &Ring, before: &str, r2: &Ring, after: &str) -> Vec<u8> {
        (0..)
            .map(|i| format!("k{i}").into_bytes())
            .find(|k| r1.owner(k) == before && r2.owner(k) == after)
            .unwrap()
    }

    #[test]
    fn without_a_ring_a_standalone_node_accepts_and_a_cluster_node_refuses() {
        assert_eq!(
            Ownership::new("a".into(), true).decide(b"k"),
            Decision::Accept
        );
        assert_eq!(
            Ownership::new("a".into(), false).decide(b"k"),
            Decision::Refuse { epoch: 0 }
        );
    }

    #[test]
    fn with_one_ring_a_node_accepts_exactly_its_own_keys() {
        let r = ring(3, &["a", "b"]);
        let mut o = Ownership::new("a".into(), false);
        o.set(Some(r.clone()), None);
        assert_eq!(o.decide(&key_owned_by(&r, "a")), Decision::Accept);
        assert_eq!(
            o.decide(&key_owned_by(&r, "b")),
            Decision::Refuse { epoch: 3 }
        );
    }

    #[test]
    fn during_a_change_every_case_follows_the_table() {
        let r1 = ring(1, &["a", "b"]);
        let r2 = ring(2, &["a", "b", "c"]); // c joins

        // a source ("a") keeps staying keys, refuses leaving ones
        let mut a = Ownership::new("a".into(), false);
        a.set(Some(r1.clone()), Some(r2.clone()));
        assert_eq!(a.decide(&key_moving(&r1, "a", &r2, "a")), Decision::Accept);
        assert_eq!(
            a.decide(&key_moving(&r1, "a", &r2, "c")),
            Decision::Refuse { epoch: 2 }
        );
        assert_eq!(
            a.decide(&key_moving(&r1, "b", &r2, "b")),
            Decision::Refuse { epoch: 2 }
        );

        // the destination ("c") holds arriving keys, refuses the rest
        let mut c = Ownership::new("c".into(), false);
        c.set(Some(r1.clone()), Some(r2.clone()));
        assert_eq!(c.decide(&key_moving(&r1, "a", &r2, "c")), Decision::Hold);
        assert_eq!(c.decide(&key_moving(&r1, "b", &r2, "c")), Decision::Hold);
        assert_eq!(
            c.decide(&key_moving(&r1, "a", &r2, "a")),
            Decision::Refuse { epoch: 2 }
        );
    }

    #[test]
    fn at_any_moment_at_most_one_node_accepts_a_key() {
        let r1 = ring(1, &["a", "b"]);
        let r2 = ring(2, &["a", "b", "c"]);
        // Every combination of "has this node begun the change yet?"
        for begun in 0..8u8 {
            let views: Vec<Ownership> = ["a", "b", "c"]
                .iter()
                .enumerate()
                .map(|(i, name)| {
                    let mut o = Ownership::new(name.to_string(), false);
                    if begun & (1 << i) != 0 {
                        o.set(Some(r1.clone()), Some(r2.clone()));
                    } else if *name != "c" {
                        o.set(Some(r1.clone()), None); // c has no ring before it begins
                    }
                    o
                })
                .collect();
            for i in 0..500 {
                let key = format!("key{i}").into_bytes();
                let accepting = views
                    .iter()
                    .filter(|o| o.decide(&key) == Decision::Accept)
                    .count();
                assert!(accepting <= 1, "two nodes accept {i} (begun = {begun:03b})");
            }
        }
    }

    #[test]
    fn decide_all_prefers_refuse_then_hold() {
        let r1 = ring(1, &["a", "b"]);
        let r2 = ring(2, &["a", "b", "c"]);
        let mut c = Ownership::new("c".into(), false);
        c.set(Some(r1.clone()), Some(r2.clone()));
        let arriving = key_moving(&r1, "a", &r2, "c");
        let not_ours = key_moving(&r1, "a", &r2, "a");
        assert_eq!(
            c.decide_all(std::slice::from_ref(&arriving)),
            Decision::Hold
        );
        assert_eq!(
            c.decide_all(&[arriving, not_ours]),
            Decision::Refuse { epoch: 2 }
        );
    }

    #[test]
    fn epoch_is_the_newest_one_known() {
        let mut o = Ownership::new("a".into(), false);
        assert_eq!(o.epoch(), 0);
        o.set(Some(ring(4, &["a"])), None);
        assert_eq!(o.epoch(), 4);
        o.set(Some(ring(4, &["a"])), Some(ring(5, &["a", "b"])));
        assert_eq!(o.epoch(), 5);
    }
}
