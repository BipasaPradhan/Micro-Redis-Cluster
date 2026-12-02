//! One Redis database: a map from keys to values, shared by all clients

use super::error::WrongType;

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};

use super::value::{End, Value};

#[derive(Default)]
struct State {
    entries: HashMap<Vec<u8>, Value>,
}

/// Handle that can be cloned
#[derive(Clone, Default)]
pub struct Db {
    state: Arc<Mutex<State>>,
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
        self.lock().entries.insert(key, Value::String(value));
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

        let mut state = self.lock();
        let value = state
            .entries
            .entry(key)
            .or_insert_with(|| Value::List(VecDeque::new()));

        let Value::List(list) = value else {
            return Err(WrongType);
        };

        for item in values {
            end.push(list, item);
        }
        Ok(list.len())
    }

    /// LRANGE: items from the given list key from index `start` to `stop` -> inclusive, with negative indices starting from the back, missing keys are 0
    pub fn list_range(&self, key: &[u8], start: i64, stop: i64) -> Result<Vec<Vec<u8>>, WrongType> {
        let state = self.lock();

        match state.entries.get(key) {
            None => Ok(Vec::new()),

            Some(Value::String(_)) => Err(WrongType),

            Some(Value::List(list)) => match resolve_range(list.len(), start, stop) {
                None => Ok(Vec::new()),
                Some((from, to)) => Ok(list.range(from..=to).cloned().collect()),
            },
        }
    }

    /// LLEN: the length of the list at `key` -> missing key is 0
    pub fn list_len(&self, key: &[u8]) -> Result<usize, WrongType> {
        let state = self.lock();

        match state.entries.get(key) {
            None => Ok(0),

            Some(Value::String(_)) => Err(WrongType),

            Some(Value::List(list)) => Ok(list.len()),
        }
    }

    /// DBSIZE: how many keys exist
    pub fn key_count(&self) -> usize {
        self.lock().entries.len()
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
}

// To turn indices into list slices
fn resolve_range(len: usize, start: i64, stop: i64) -> Option<(usize, usize)> {
    let len = len as i64;

    let start = if start < 0 { len + start } else { start };
    let stop = if stop < 0 { len + stop } else { stop };

    let start = start.max(0);
    if start >= len || start > stop {
        return None;
    }

    let stop = stop.min(len - 1);

    Some((start as usize, stop as usize))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    fn bytes(items: &[&str]) -> Vec<Vec<u8>> {
        items.iter().map(|i| i.as_bytes().to_vec()).collect()
    }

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

    fn abcde() -> Db {
        let db = Db::new();
        db.push(b"l".to_vec(), bytes(&["a", "b", "c", "d", "e"]), End::Right)
            .unwrap();
        db
    }

    #[test]
    fn resolve_range_follows_redis_rules() {
        // len 5: indexes 0..=4, or -5..=-1
        assert_eq!(resolve_range(5, 0, -1), Some((0, 4))); // whole list
        assert_eq!(resolve_range(5, 1, 3), Some((1, 3)));
        assert_eq!(resolve_range(5, -2, -1), Some((3, 4))); // last two
        assert_eq!(resolve_range(5, -100, 1), Some((0, 1))); // start clamped to 0
        assert_eq!(resolve_range(5, 2, 100), Some((2, 4))); // stop clamped to end
        assert_eq!(resolve_range(5, 3, 1), None); // start > stop
        assert_eq!(resolve_range(5, 5, 10), None); // start past the end
        assert_eq!(resolve_range(5, 0, -6), None); // stop before the beginning
        assert_eq!(resolve_range(5, -1, -1), Some((4, 4)));
        assert_eq!(resolve_range(5, i64::MIN, i64::MAX), Some((0, 4))); // no overflow
        assert_eq!(resolve_range(0, 0, -1), None); // empty list
    }

    #[test]
    fn list_range_returns_the_items() {
        let db = abcde();
        assert_eq!(
            db.list_range(b"l", 0, -1),
            Ok(bytes(&["a", "b", "c", "d", "e"]))
        );
        assert_eq!(db.list_range(b"l", 1, 2), Ok(bytes(&["b", "c"])));
        assert_eq!(db.list_range(b"l", -2, -1), Ok(bytes(&["d", "e"])));
        assert_eq!(db.list_range(b"l", 3, 1), Ok(vec![]));
    }

    #[test]
    fn list_range_of_a_missing_key_is_empty() {
        assert_eq!(Db::new().list_range(b"nope", 0, -1), Ok(vec![]));
    }

    #[test]
    fn list_range_and_len_on_a_string_are_wrongtype() {
        let db = Db::new();
        db.set_string(b"s".to_vec(), b"v".to_vec());
        assert_eq!(db.list_range(b"s", 0, -1), Err(WrongType));
        assert_eq!(db.list_len(b"s"), Err(WrongType));
    }

    #[test]
    fn list_len_counts_items() {
        assert_eq!(abcde().list_len(b"l"), Ok(5));
        assert_eq!(Db::new().list_len(b"nope"), Ok(0));
    }

    #[test]
    fn list_range_does_not_change_the_list() {
        let db = abcde();
        db.list_range(b"l", 1, 2).unwrap();
        assert_eq!(db.list_len(b"l"), Ok(5));
    }
}
