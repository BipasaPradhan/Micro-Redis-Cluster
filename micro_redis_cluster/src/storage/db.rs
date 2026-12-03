//! One storage node database:  the data, the node's view of the ring, and the lock

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::sync::watch;

use super::entries::Entries;
use super::ownership::{Decision, Ownership};
use super::value::Value;
use crate::ring::Ring;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NotOwner {
    pub epoch: u64,
}

struct State {
    entries: Entries,
    ownership: Ownership,
    export: VecDeque<Vec<u8>>,
}

struct Inner {
    state: Mutex<State>,
    changes: watch::Sender<u64>,
}

#[derive(Clone)]
pub struct Db {
    inner: Arc<Inner>,
}

impl Default for Db {
    fn default() -> Self {
        Self::standalone()
    }
}

impl Db {
    /// A Db for lone node
    pub fn standalone() -> Self {
        Self::with_ownership(Ownership::new(String::new(), true))
    }

    pub fn new() -> Self {
        Self::standalone()
    }

    /// The cluster node itself until a ring is installed
    pub fn node(me: String) -> Self {
        Self::with_ownership(Ownership::new(me, false))
    }

    fn with_ownership(ownership: Ownership) -> Self {
        let (changes, _) = watch::channel(0);

        Self {
            inner: Arc::new(Inner {
                state: Mutex::new(State {
                    entries: Entries::default(),
                    ownership,
                    export: VecDeque::new(),
                }),
                changes,
            }),
        }
    }

    /// Run `operation` on the data if this node may serve all keys
    pub async fn run<K, T>(
        &self,
        keys: &[K],
        op: impl FnOnce(&mut Entries) -> T,
    ) -> Result<T, NotOwner>
    where
        K: AsRef<[u8]>,
    {
        let mut op = Some(op);

        loop {
            let mut changed = self.inner.changes.subscribe();
            {
                let mut state = self.lock();

                match state.ownership.decide_all(keys) {
                    Decision::Accept => {
                        let op = op.take().expect("op runs at most once");
                        return Ok(op(&mut state.entries));
                    }

                    Decision::Refuse { epoch } => return Err(NotOwner { epoch }),

                    Decision::Hold => {}
                }
            }
            let _ = changed.changed().await;
        }
    }

    /// DBSIZE: how many keys this node stores
    pub fn key_count(&self) -> usize {
        self.lock().entries.len()
    }

    /// The newest epoch this node knows (0 if it has no ring)
    pub fn epoch(&self) -> u64 {
        self.lock().ownership.epoch()
    }

    /// MIG.BEGIN: start moving from `current` to `next`.
    pub fn begin(&self, current: Ring, next: Ring) -> Result<usize, String> {
        if next.epoch() != current.epoch() + 1 {
            return Err(format!(
                "next epoch {} must follow current epoch {}",
                next.epoch(),
                current.epoch()
            ));
        }

        let leaving = {
            let mut guard = self.lock();
            let state = &mut *guard;

            if let Some(pending) = state.ownership.next() {
                return if *pending == next {
                    Ok(state.export.len()) // the same BEGIN again
                } else {
                    Err(format!("already changing to epoch {}", pending.epoch()))
                };
            }
            if let Some(mine) = state.ownership.current()
                && mine.epoch() > current.epoch()
            {
                return Err(format!(
                    "this node is at epoch {}, newer than {}",
                    mine.epoch(),
                    current.epoch()
                ));
            }

            let me = state.ownership.me();
            let export: VecDeque<Vec<u8>> = state
                .entries
                .keys()
                .filter(|key| current.owner(key) == me && next.owner(key) != me)
                .cloned()
                .collect();
            let leaving = export.len();

            state.export = export;
            state.ownership.set(Some(current), Some(next));
            leaving
        };
        self.announce_change();
        Ok(leaving)
    }

    /// MIG.DUMP: up to `max` leaving keys with their values
    pub fn dump(&self, max: usize) -> Result<Vec<(Vec<u8>, Value)>, String> {
        let mut guard = self.lock();
        let state = &mut *guard;

        if state.ownership.next().is_none() {
            return Err("no membership change in progress".into());
        }

        let mut batch = Vec::new();

        while batch.len() < max {
            let Some(key) = state.export.pop_front() else {
                break;
            };

            if let Some(value) = state.entries.get(&key) {
                let value = value.clone();
                batch.push((key, value));
            }
        }
        Ok(batch)
    }

    /// MIG.LOAD: store keys copied from their previous owner
    pub fn load(&self, entries: Vec<(Vec<u8>, Value)>) -> Result<usize, String> {
        let mut guard = self.lock();
        let state = &mut *guard;

        let (Some(current), Some(next)) = (state.ownership.current(), state.ownership.next())
        else {
            return Err("no membership change in progress".into());
        };

        let me = state.ownership.me();

        if let Some((key, _)) = entries
            .iter()
            .find(|(key, _)| current.owner(key) == me || next.owner(key) != me)
        {
            return Err(format!(
                "key {:?} is not arriving at {me}",
                String::from_utf8_lossy(key)
            ));
        }
        let count = entries.len();

        for (key, value) in entries {
            state.entries.insert(key, value);
        }
        Ok(count)
    }

    /// MIG.COMMIT: `ring` is now the updated ring
    pub fn commit(&self, ring: Ring) -> Result<usize, String> {
        let deleted = {
            let mut guard = self.lock();
            let state = &mut *guard;

            if let Some(pending) = state.ownership.next() {
                if *pending != ring {
                    return Err(format!(
                        "committing epoch {} but the change in progress is to epoch {}",
                        ring.epoch(),
                        pending.epoch()
                    ));
                }
            } else if let Some(mine) = state.ownership.current()
                && mine.epoch() > ring.epoch()
            {
                return Err(format!(
                    "this node is at epoch {}, newer than {}",
                    mine.epoch(),
                    ring.epoch()
                ));
            }
            let me = state.ownership.me().to_string();
            let deleted = state.entries.retain_keys(|key| ring.owner(key) == me);

            state.export.clear();
            state.ownership.set(Some(ring), None);
            deleted
        };
        self.announce_change();
        Ok(deleted)
    }

    fn announce_change(&self) {
        self.inner.changes.send_modify(|version| *version += 1);
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.inner.state.lock().expect("database lock poisoned")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::End;
    use std::time::Duration;

    fn ring(epoch: u64, nodes: &[&str]) -> Ring {
        Ring::new(epoch, nodes.iter().map(|n| n.to_string()).collect(), 50).unwrap()
    }

    fn keys_moving(r1: &Ring, before: &str, r2: &Ring, after: &str, n: usize) -> Vec<Vec<u8>> {
        (0..)
            .map(|i| format!("k{i}").into_bytes())
            .filter(|k| r1.owner(k) == before && r2.owner(k) == after)
            .take(n)
            .collect()
    }

    async fn set(db: &Db, key: &[u8], value: &str) -> Result<(), NotOwner> {
        db.run(&[key], |e| {
            e.set_string(key.to_vec(), value.as_bytes().to_vec())
        })
        .await
    }

    async fn get(db: &Db, key: &[u8]) -> Result<Option<Vec<u8>>, NotOwner> {
        db.run(&[key], |e| e.get_string(key).unwrap()).await
    }

    #[tokio::test]
    async fn a_standalone_db_serves_everything() {
        let db = Db::standalone();
        set(&db, b"k", "v").await.unwrap();
        assert_eq!(get(&db, b"k").await, Ok(Some(b"v".to_vec())));
    }

    #[tokio::test]
    async fn a_cluster_node_without_a_ring_refuses_everything() {
        let db = Db::node("a".into());
        assert_eq!(set(&db, b"k", "v").await, Err(NotOwner { epoch: 0 }));
        assert_eq!(db.key_count(), 0);
    }

    #[tokio::test]
    async fn a_refused_command_does_not_run() {
        let r = ring(1, &["a", "b"]);
        let db = Db::node("a".into());
        db.commit(r.clone()).unwrap();
        let theirs = keys_moving(&r, "b", &r, "b", 1).remove(0);
        let mut ran = false;
        let result = db.run(&[&theirs], |_| ran = true).await;
        assert_eq!(result, Err(NotOwner { epoch: 1 }));
        assert!(!ran);
    }

    #[tokio::test]
    async fn a_full_move_from_source_to_destination() {
        let r1 = ring(1, &["a"]);
        let r2 = ring(2, &["a", "b"]);
        let a = Db::node("a".into());
        let b = Db::node("b".into());
        a.commit(r1.clone()).unwrap();

        let moving = keys_moving(&r1, "a", &r2, "b", 20);
        let staying = keys_moving(&r1, "a", &r2, "a", 20);
        for k in moving.iter().chain(&staying) {
            set(&a, k, "v1").await.unwrap();
        }

        // BEGIN on both
        assert_eq!(a.begin(r1.clone(), r2.clone()), Ok(20));
        assert_eq!(b.begin(r1.clone(), r2.clone()), Ok(0));

        assert_eq!(set(&a, &moving[0], "v2").await, Err(NotOwner { epoch: 2 }));
        assert_eq!(set(&a, &staying[0], "v2").await, Ok(()));

        let mut copied = 0;
        loop {
            let batch = a.dump(7).unwrap();
            if batch.is_empty() {
                break;
            }
            copied += b.load(batch).unwrap();
        }
        assert_eq!(copied, 20);

        // COMMIT: the source deletes what it handed over
        assert_eq!(b.commit(r2.clone()), Ok(0));
        assert_eq!(a.commit(r2.clone()), Ok(20));
        assert_eq!(a.key_count(), 20);
        assert_eq!(b.key_count(), 20);
        for k in &moving {
            assert_eq!(get(&b, k).await, Ok(Some(b"v1".to_vec())));
            assert_eq!(get(&a, k).await, Err(NotOwner { epoch: 2 }));
        }
    }

    #[tokio::test]
    async fn an_arriving_key_is_held_until_commit_and_then_sees_the_copied_value() {
        let r1 = ring(1, &["a"]);
        let r2 = ring(2, &["a", "b"]);
        let a = Db::node("a".into());
        let b = Db::node("b".into());
        a.commit(r1.clone()).unwrap();
        let key = keys_moving(&r1, "a", &r2, "b", 1).remove(0);
        db_push(&a, &key, "old").await;

        a.begin(r1.clone(), r2.clone()).unwrap();
        b.begin(r1.clone(), r2.clone()).unwrap();

        let held = {
            let (b, key) = (b.clone(), key.clone());
            tokio::spawn(async move { db_push(&b, &key, "new").await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!held.is_finished(), "the push must wait for the data");

        b.load(a.dump(100).unwrap()).unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!held.is_finished(), "loading alone doesn't release it");

        b.commit(r2.clone()).unwrap();
        assert_eq!(held.await.unwrap(), 2); // applied after the copied item

        let list = b
            .run(&[&key], |e| e.list_range(&key, 0, -1).unwrap())
            .await
            .unwrap();
        assert_eq!(list, vec![b"old".to_vec(), b"new".to_vec()]);
    }

    async fn db_push(db: &Db, key: &[u8], item: &str) -> usize {
        db.run(&[key], |e| {
            e.push(key.to_vec(), vec![item.as_bytes().to_vec()], End::Right)
                .unwrap()
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn load_rejects_keys_that_are_not_arriving() {
        let r1 = ring(1, &["a"]);
        let r2 = ring(2, &["a", "b"]);
        let b = Db::node("b".into());
        assert!(b.load(vec![]).is_err(), "no change in progress");
        b.begin(r1.clone(), r2.clone()).unwrap();
        let not_arriving = keys_moving(&r1, "a", &r2, "a", 1).remove(0);
        assert!(
            b.load(vec![(not_arriving, Value::String(b"x".to_vec()))])
                .is_err()
        );
        assert_eq!(b.key_count(), 0);
    }

    #[tokio::test]
    async fn begin_and_commit_reject_stale_or_conflicting_rings() {
        let r1 = ring(1, &["a"]);
        let r2 = ring(2, &["a", "b"]);
        let r3 = ring(3, &["a", "b", "c"]);
        let a = Db::node("a".into());
        a.commit(r2.clone()).unwrap();
        assert!(
            a.begin(r1.clone(), r2.clone()).is_err(),
            "older than what a has"
        );
        assert!(
            a.begin(r1.clone(), r3.clone()).is_err(),
            "epochs must be consecutive"
        );
        assert_eq!(a.begin(r2.clone(), r3.clone()), Ok(0));
        assert_eq!(
            a.begin(r2.clone(), r3.clone()),
            Ok(0),
            "the same BEGIN again is fine"
        );
        let other = ring(3, &["a", "d"]);
        assert!(
            a.begin(r2.clone(), other.clone()).is_err(),
            "a different change is not"
        );
        assert!(a.commit(other).is_err());
        assert!(a.commit(r3).is_ok());
        assert!(a.commit(r1).is_err(), "can't go back");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_writers_lose_nothing() {
        let db = Db::standalone();
        let tasks: Vec<_> = (0..8)
            .map(|t| {
                let db = db.clone();
                tokio::spawn(async move {
                    for i in 0..500 {
                        let key = format!("{t}:{i}").into_bytes();
                        db.run(&[&key], |e| e.set_string(key.clone(), b"x".to_vec()))
                            .await
                            .unwrap();
                    }
                })
            })
            .collect();
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(db.key_count(), 4000);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_pushes_keep_each_writers_order() {
        let db = Db::standalone();
        let tasks: Vec<_> = (0..8)
            .map(|t| {
                let db = db.clone();
                tokio::spawn(async move {
                    for i in 0..300 {
                        db_push(&db, b"l", &format!("{t}:{i}")).await;
                    }
                })
            })
            .collect();
        for t in tasks {
            t.await.unwrap();
        }
        let list = db
            .run(&[b"l"], |e| e.list_range(b"l", 0, -1).unwrap())
            .await
            .unwrap();
        assert_eq!(list.len(), 2400);
        for t in 0..8 {
            let prefix = format!("{t}:");
            let mine: Vec<usize> = list
                .iter()
                .filter_map(|item| {
                    String::from_utf8(item.clone())
                        .unwrap()
                        .strip_prefix(&prefix)
                        .map(|i| i.parse().unwrap())
                })
                .collect();
            assert_eq!(mine, (0..300).collect::<Vec<_>>());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn every_write_acknowledged_before_begin_is_in_the_dump() {
        for _round in 0..200 {
            let r1 = ring(1, &["a"]);
            let r2 = ring(2, &["a", "b"]);
            let a = Db::node("a".into());
            a.commit(r1.clone()).unwrap();
            let keys = keys_moving(&r1, "a", &r2, "b", 1);
            let key = keys[0].clone();

            let writer = {
                let a = a.clone();
                let key = key.clone();
                tokio::spawn(async move {
                    let mut acked = Vec::new();
                    for i in 0..2000 {
                        let item = format!("{i}");
                        let ok = a
                            .run(&[&key], |e| {
                                e.push(key.clone(), vec![item.clone().into_bytes()], End::Right)
                                    .unwrap()
                            })
                            .await;
                        match ok {
                            Ok(_) => acked.push(item),
                            Err(_) => break, // refused: not applied
                        }
                    }
                    acked
                })
            };
            tokio::time::sleep(Duration::from_micros(200)).await;
            a.begin(r1.clone(), r2.clone()).unwrap();
            let dumped = a.dump(10).unwrap();
            let acked = writer.await.unwrap();

            let copied: Vec<String> = match dumped.first() {
                Some((_, Value::List(items))) => items
                    .iter()
                    .map(|i| String::from_utf8(i.clone()).unwrap())
                    .collect(),
                None => vec![],
                other => panic!("unexpected {other:?}"),
            };
            let lost: Vec<&String> = acked.iter().filter(|item| !copied.contains(item)).collect();
            assert!(
                lost.is_empty(),
                "acknowledged but never copied (lost): {lost:?}"
            );
            assert_eq!(
                copied, acked,
                "the dump holds exactly the acknowledged pushes, in order"
            );
        }
    }
}
