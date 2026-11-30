//! One Redis database: a map from keys to values, shared by all clients

use super::error::WrongType;
use super::waiter::Waiter;
use super::waitlist::WaitList;

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tokio::sync::oneshot;

use super::Popped;
use super::value::{End, Value};

#[derive(Default)]
struct State {
    entries: HashMap<Vec<u8>, Value>,
    waiters: WaitList,
}

/// Handle that can be cloned
#[derive(Clone, Default)]
pub struct Db {
    state: Arc<Mutex<State>>,
}

pub enum PopOrWait {
    Popped(Popped),
    Wait(Waiter),
}

impl State {
    /// Pop from the first of the `keys` that holds a list.
    fn pop_first(&mut self, keys: &[Vec<u8>], end: End) -> Result<Option<Popped>, WrongType> {
        for key in keys {
            match self.entries.get_mut(key) {
                None => continue,
                Some(Value::String(_)) => return Err(WrongType),
                Some(Value::List(list)) => {
                    let item = end.pop(list).expect("stored lists should not be empty");

                    if list.is_empty() {
                        self.entries.remove(key);
                    }

                    return Ok(Some((key.clone(), item)));
                }
            }
        }
        Ok(None)
    }

    /// Hand items from the list at `key` to the clients
    fn serve_waiters(&mut self, key: &[u8]) {
        while let Some(id) = self.waiters.first_waiting_on(key) {
            let Some(Value::List(list)) = self.entries.get_mut(key) else {
                return;
            };
            let (end, sender) = self
                .waiters
                .remove(id)
                .expect("every queued waiter is registered");

            let item = end.pop(list).expect("stored lists are never empty");

            if let Err(Ok((_, item))) = sender.send(Ok((key.to_vec(), item))) {
                end.push(list, item);
            }
            if list.is_empty() {
                self.entries.remove(key);
            }
        }
    }

    /// Wake every client waiting on `key` with WrongType, because `key` is being overwritten with a string.
    fn wake_with_wrong_type(&mut self, key: &[u8]) {
        while let Some(id) = self.waiters.first_waiting_on(key) {
            let (_end, sender) = self
                .waiters
                .remove(id)
                .expect("every queued waiter is registered");

            let _ = sender.send(Err(WrongType));
        }
    }
}

impl Db {
    // New empty Db
    pub fn new() -> Self {
        Self::default()
    }

    /// GET: the string stored at key, None if the key doesn't exist.
    pub fn get_string(&self, key: &[u8]) -> Result<Option<Vec<u8>>, WrongType> {
        let state = self.lock();

        match state.entries.get(key) {
            None => Ok(None),
            Some(Value::String(data)) => Ok(Some(data.clone())),
            Some(Value::List(_)) => Err(WrongType),
        }
    }

    /// SET: store `value` at `key`
    pub fn set_string(&self, key: Vec<u8>, value: Vec<u8>) {
        let mut guard = self.lock();

        let state = &mut *guard;

        state.wake_with_wrong_type(&key);
        state.entries.insert(key, Value::String(value));
    }

    /// EXISTS: how many of `keys` exist. A key named twice counts twice
    pub fn count_existing(&self, keys: &[Vec<u8>]) -> usize {
        let state = self.lock();
        keys.iter()
            .filter(|key| state.entries.contains_key(*key))
            .count()
    }

    /// LPUSH / RPUSH: push `values` one by one onto the `end` of the list
    pub fn push(&self, key: Vec<u8>, values: Vec<Vec<u8>>, end: End) -> Result<usize, WrongType> {
        debug_assert!(!values.is_empty(), "push needs at least one value");

        let mut guard = self.lock();
        let state = &mut *guard;

        let value = state
            .entries
            .entry(key.clone())
            .or_insert_with(|| Value::List(VecDeque::new()));

        let Value::List(list) = value else {
            return Err(WrongType);
        };

        for item in values {
            end.push(list, item);
        }

        let length = list.len();
        state.serve_waiters(&key);

        Ok(length)
    }

    /// BLPOP/BRPOP: Blocking pop to remove items from the left/right ends
    pub fn pop_or_wait(
        &self,
        keys: &[Vec<u8>],
        end: End,
        timeout: Option<Duration>,
    ) -> Result<PopOrWait, WrongType> {
        let mut state = self.lock();

        if let Some(popped) = state.pop_first(keys, end)? {
            return Ok(PopOrWait::Popped(popped));
        }

        let (sender, receiver) = oneshot::channel();
        let id = state.waiters.register(keys, end, sender);

        drop(state);
        Ok(PopOrWait::Wait(Waiter::new(
            self.clone(),
            id,
            timeout,
            receiver,
        )))
    }

    pub(super) fn cancel_wait(&self, id: u64) {
        self.lock().waiters.remove(id);
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("database lock poisoned")
    }

    // Listing for testing only
    #[cfg(test)]
    pub(crate) fn list_contents(&self, key: &[u8]) -> Option<Vec<Vec<u8>>> {
        match self.lock().entries.get(key) {
            Some(Value::List(list)) => Some(list.iter().cloned().collect()),
            _ => None,
        }
    }

    #[cfg(test)]
    pub(crate) fn no_waiters(&self) -> bool {
        self.lock().waiters.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn set_then_get() {
        let db = Db::new();
        db.set_string(b"k".to_vec(), b"v".to_vec());
        assert_eq!(db.get_string(b"k"), Ok(Some(b"v".to_vec())));
    }

    #[test]
    fn get_missing_key() {
        assert_eq!(Db::new().get_string(b"nope"), Ok(None));
    }

    #[test]
    fn set_overwrites() {
        let db = Db::new();
        db.set_string(b"k".to_vec(), b"one".to_vec());
        db.set_string(b"k".to_vec(), b"two".to_vec());
        assert_eq!(db.get_string(b"k"), Ok(Some(b"two".to_vec())));
    }

    #[test]
    fn count_existing_counts_duplicates() {
        let db = Db::new();
        db.set_string(b"a".to_vec(), b"1".to_vec());
        let keys = [b"a".to_vec(), b"a".to_vec(), b"missing".to_vec()];
        assert_eq!(db.count_existing(&keys), 2);
    }

    #[test]
    fn clones_share_the_same_data() {
        let db = Db::new();
        let other = db.clone();
        db.set_string(b"k".to_vec(), b"v".to_vec());
        assert_eq!(other.get_string(b"k"), Ok(Some(b"v".to_vec())));
    }

    #[test]
    fn concurrent_writers_lose_nothing() {
        let db = Db::new();
        let handles: Vec<_> = (0..8)
            .map(|t| {
                let db = db.clone();
                thread::spawn(move || {
                    for i in 0..1000 {
                        db.set_string(format!("{t}:{i}").into_bytes(), b"x".to_vec());
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        let keys: Vec<Vec<u8>> = (0..8)
            .flat_map(|t| (0..1000).map(move |i| format!("{t}:{i}").into_bytes()))
            .collect();
        assert_eq!(db.count_existing(&keys), 8000);
    }

    fn bytes(items: &[&str]) -> Vec<Vec<u8>> {
        items.iter().map(|i| i.as_bytes().to_vec()).collect()
    }

    #[test]
    fn lpush_puts_each_value_at_the_front() {
        let db = Db::new();
        assert_eq!(
            db.push(b"l".to_vec(), bytes(&["a", "b", "c"]), End::Left),
            Ok(3)
        );
        assert_eq!(db.list_contents(b"l"), Some(bytes(&["c", "b", "a"])));
    }

    #[test]
    fn rpush_puts_each_value_at_the_back() {
        let db = Db::new();
        assert_eq!(
            db.push(b"l".to_vec(), bytes(&["a", "b", "c"]), End::Right),
            Ok(3)
        );
        assert_eq!(db.list_contents(b"l"), Some(bytes(&["a", "b", "c"])));
    }

    #[test]
    fn pushes_add_to_an_existing_list() {
        let db = Db::new();
        db.push(b"l".to_vec(), bytes(&["b"]), End::Right).unwrap();
        db.push(b"l".to_vec(), bytes(&["c"]), End::Right).unwrap();
        assert_eq!(db.push(b"l".to_vec(), bytes(&["a"]), End::Left), Ok(3));
        assert_eq!(db.list_contents(b"l"), Some(bytes(&["a", "b", "c"])));
    }

    #[test]
    fn push_onto_a_string_is_wrongtype_and_changes_nothing() {
        let db = Db::new();
        db.set_string(b"k".to_vec(), b"v".to_vec());
        assert_eq!(
            db.push(b"k".to_vec(), bytes(&["x"]), End::Left),
            Err(WrongType)
        );
        assert_eq!(db.get_string(b"k"), Ok(Some(b"v".to_vec())));
    }

    #[test]
    fn get_string_on_a_list_is_wrongtype() {
        let db = Db::new();
        db.push(b"l".to_vec(), bytes(&["x"]), End::Left).unwrap();
        assert_eq!(db.get_string(b"l"), Err(WrongType));
    }

    #[test]
    fn set_replaces_a_list() {
        let db = Db::new();
        db.push(b"k".to_vec(), bytes(&["x"]), End::Left).unwrap();
        db.set_string(b"k".to_vec(), b"v".to_vec());
        assert_eq!(db.get_string(b"k"), Ok(Some(b"v".to_vec())));
    }

    #[test]
    fn exists_counts_lists() {
        let db = Db::new();
        db.push(b"l".to_vec(), bytes(&["x"]), End::Left).unwrap();
        assert_eq!(db.count_existing(&bytes(&["l"])), 1);
    }

    #[test]
    fn a_multi_value_push_is_never_interleaved() {
        for _ in 0..50 {
            let db = Db::new();
            let handles: Vec<_> = ["a", "b"]
                .into_iter()
                .map(|name| {
                    let db = db.clone();
                    thread::spawn(move || {
                        let batch = (0..100)
                            .map(|i| format!("{name}{i}").into_bytes())
                            .collect();
                        db.push(b"l".to_vec(), batch, End::Right).unwrap();
                    })
                })
                .collect();
            for h in handles {
                h.join().unwrap();
            }
            let list = db.list_contents(b"l").unwrap();
            assert_eq!(list.len(), 200);
            // The first 100 items all come from one batch, the last 100 from the other.
            let first = list[0][0];
            assert!(list[..100].iter().all(|item| item[0] == first));
            assert!(list[100..].iter().all(|item| item[0] != first));
        }
    }

    #[test]
    fn concurrent_pushes_lose_nothing_and_keep_each_clients_order() {
        let db = Db::new();
        let handles: Vec<_> = (0..8)
            .map(|t| {
                let db = db.clone();
                thread::spawn(move || {
                    for i in 0..500 {
                        db.push(
                            b"l".to_vec(),
                            vec![format!("{t}:{i}").into_bytes()],
                            End::Right,
                        )
                        .unwrap();
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        let list = db.list_contents(b"l").unwrap();
        assert_eq!(list.len(), 8 * 500);
        for t in 0..8 {
            let prefix = format!("{t}:");
            let mine: Vec<usize> = list
                .iter()
                .map(|item| String::from_utf8(item.clone()).unwrap())
                .filter_map(|s| s.strip_prefix(&prefix).map(|i| i.parse().unwrap()))
                .collect();
            assert_eq!(mine, (0..500).collect::<Vec<_>>());
        }
    }

    fn popped(key: &str, value: &str) -> Popped {
        (key.as_bytes().to_vec(), value.as_bytes().to_vec())
    }

    fn pop_now(db: &Db, keys: &[&str], end: End) -> Result<Popped, WrongType> {
        match db.pop_or_wait(&bytes(keys), end, None)? {
            PopOrWait::Popped(p) => Ok(p),
            PopOrWait::Wait(_) => panic!("expected an immediate pop"),
        }
    }

    fn block(db: &Db, keys: &[&str], end: End) -> Waiter {
        match db.pop_or_wait(&bytes(keys), end, None).unwrap() {
            PopOrWait::Wait(w) => w,
            PopOrWait::Popped(_) => panic!("expected to block"),
        }
    }

    #[test]
    fn pops_from_the_requested_end() {
        let db = Db::new();
        db.push(b"l".to_vec(), bytes(&["a", "b", "c"]), End::Right)
            .unwrap();
        assert_eq!(pop_now(&db, &["l"], End::Left), Ok(popped("l", "a")));
        assert_eq!(pop_now(&db, &["l"], End::Right), Ok(popped("l", "c")));
        assert_eq!(db.list_contents(b"l"), Some(bytes(&["b"])));
    }

    #[test]
    fn pops_from_the_first_non_empty_key() {
        let db = Db::new();
        db.push(b"second".to_vec(), bytes(&["x"]), End::Right)
            .unwrap();
        db.push(b"third".to_vec(), bytes(&["y"]), End::Right)
            .unwrap();
        assert_eq!(
            pop_now(&db, &["first", "second", "third"], End::Left),
            Ok(popped("second", "x"))
        );
    }

    #[test]
    fn popping_the_last_item_removes_the_key() {
        let db = Db::new();
        db.push(b"l".to_vec(), bytes(&["only"]), End::Right)
            .unwrap();
        pop_now(&db, &["l"], End::Left).unwrap();
        assert_eq!(db.count_existing(&bytes(&["l"])), 0);
    }

    #[test]
    fn wrongtype_only_if_reached_before_a_list() {
        let db = Db::new();
        db.set_string(b"s".to_vec(), b"v".to_vec());
        db.push(b"l".to_vec(), bytes(&["x"]), End::Right).unwrap();
        assert_eq!(pop_now(&db, &["l", "s"], End::Left), Ok(popped("l", "x")));
        assert!(matches!(
            db.pop_or_wait(&bytes(&["s", "l"]), End::Left, None),
            Err(WrongType)
        ));
    }

    #[tokio::test]
    async fn waiters_are_served_first_come_first_served() {
        let db = Db::new();
        let first = tokio::spawn(block(&db, &["l"], End::Left).wait());
        let second = tokio::spawn(block(&db, &["l"], End::Left).wait());
        assert_eq!(
            db.push(b"l".to_vec(), bytes(&["a", "b", "c"]), End::Right),
            Ok(3)
        );
        assert_eq!(first.await.unwrap(), Ok(Some(popped("l", "a"))));
        assert_eq!(second.await.unwrap(), Ok(Some(popped("l", "b"))));
        assert_eq!(db.list_contents(b"l"), Some(bytes(&["c"])));
        assert!(db.no_waiters());
    }

    #[tokio::test]
    async fn a_waiter_gets_the_head_after_the_whole_push() {
        let db = Db::new();
        let waiter = tokio::spawn(block(&db, &["l"], End::Left).wait());
        db.push(b"l".to_vec(), bytes(&["a", "b", "c"]), End::Left)
            .unwrap(); // list: c b a
        assert_eq!(waiter.await.unwrap(), Ok(Some(popped("l", "c"))));
    }

    #[tokio::test]
    async fn the_last_item_handed_out_removes_the_key() {
        let db = Db::new();
        let waiter = tokio::spawn(block(&db, &["l"], End::Left).wait());
        assert_eq!(db.push(b"l".to_vec(), bytes(&["x"]), End::Right), Ok(1));
        assert_eq!(waiter.await.unwrap(), Ok(Some(popped("l", "x"))));
        assert_eq!(db.count_existing(&bytes(&["l"])), 0);
    }

    #[tokio::test]
    async fn a_waiter_on_several_keys_is_served_once() {
        let db = Db::new();
        let waiter = tokio::spawn(block(&db, &["a", "b"], End::Left).wait());
        db.push(b"b".to_vec(), bytes(&["from b"]), End::Right)
            .unwrap();
        assert_eq!(waiter.await.unwrap(), Ok(Some(popped("b", "from b"))));
        assert!(db.no_waiters());
        db.push(b"a".to_vec(), bytes(&["from a"]), End::Right)
            .unwrap();
        assert_eq!(db.list_contents(b"a"), Some(bytes(&["from a"])));
    }

    #[tokio::test]
    async fn brpop_waiters_take_from_the_right() {
        let db = Db::new();
        let waiter = tokio::spawn(block(&db, &["l"], End::Right).wait());
        db.push(b"l".to_vec(), bytes(&["a", "b"]), End::Right)
            .unwrap();
        assert_eq!(waiter.await.unwrap(), Ok(Some(popped("l", "b"))));
    }

    #[tokio::test]
    async fn set_wakes_waiters_with_wrongtype() {
        let db = Db::new();
        let first = tokio::spawn(block(&db, &["k"], End::Left).wait());
        let second = tokio::spawn(block(&db, &["other", "k"], End::Right).wait());
        db.set_string(b"k".to_vec(), b"v".to_vec());
        assert_eq!(first.await.unwrap(), Err(WrongType));
        assert_eq!(second.await.unwrap(), Err(WrongType));
        assert!(db.no_waiters()); // removed from every key, including "other"
        assert_eq!(db.get_string(b"k"), Ok(Some(b"v".to_vec())));
    }

    #[tokio::test]
    async fn set_on_another_key_does_not_wake_anyone() {
        let db = Db::new();
        let waiter = tokio::spawn(block(&db, &["k"], End::Left).wait());
        db.set_string(b"unrelated".to_vec(), b"v".to_vec());
        db.push(b"k".to_vec(), bytes(&["x"]), End::Right).unwrap(); // still served normally
        assert_eq!(waiter.await.unwrap(), Ok(Some(popped("k", "x"))));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn every_item_reaches_exactly_one_waiter() {
        let db = Db::new();
        let waiters: Vec<_> = (0..200)
            .map(|_| tokio::spawn(block(&db, &["l"], End::Left).wait()))
            .collect();
        let pushers: Vec<_> = (0..8)
            .map(|t| {
                let db = db.clone();
                thread::spawn(move || {
                    for i in 0..25 {
                        db.push(
                            b"l".to_vec(),
                            vec![format!("{t}:{i}").into_bytes()],
                            End::Right,
                        )
                        .unwrap();
                    }
                })
            })
            .collect();
        for p in pushers {
            p.join().unwrap();
        }
        let mut received: Vec<Vec<u8>> = Vec::new();
        for w in waiters {
            received.push(w.await.unwrap().unwrap().expect("every waiter is served").1);
        }
        received.sort();
        received.dedup();
        assert_eq!(received.len(), 200);
        assert_eq!(db.count_existing(&bytes(&["l"])), 0);
        assert!(db.no_waiters());
    }
}
