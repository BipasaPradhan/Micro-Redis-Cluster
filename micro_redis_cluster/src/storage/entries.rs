//! The key-value map

use std::collections::{HashMap, VecDeque};

use super::error::WrongType;
use super::value::{End, Value};

/// Every key this node stores, with its value
#[derive(Debug, Default)]
pub struct Entries {
    map: HashMap<Vec<u8>, Value>,
}

impl Entries {
    /// GET: the string stored at key, None if the key doesn't exist.
    pub fn get_string(&self, key: &[u8]) -> Result<Option<Vec<u8>>, WrongType> {
        match self.map.get(key) {
            None => Ok(None),
            Some(Value::String(data)) => Ok(Some(data.clone())),
            Some(Value::List(_)) => Err(WrongType),
        }
    }

    /// SET: store `value` at `key`, replacing whatever was there
    pub fn set_string(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.map.insert(key, Value::String(value));
    }

    /// EXISTS: how many of `keys` exists -> key named twice counts twice
    pub fn count_existing(&self, keys: &[Vec<u8>]) -> usize {
        keys.iter()
            .filter(|key| self.map.contains_key(*key))
            .count()
    }

    /// LPUSH / RPUSH: push `values` one by one onto the `end` of the list
    pub fn push(
        &mut self,
        key: Vec<u8>,
        values: Vec<Vec<u8>>,
        end: End,
    ) -> Result<usize, WrongType> {
        debug_assert!(!values.is_empty(), "push needs at least one value");

        let value = self
            .map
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
        match self.map.get(key) {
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
        match self.map.get(key) {
            None => Ok(0),
            Some(Value::String(_)) => Err(WrongType),
            Some(Value::List(list)) => Ok(list.len()),
        }
    }

    /// DBSIZE: how many keys exist
    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    // ---- used by migration (inside `Db`) ----

    pub(super) fn get(&self, key: &[u8]) -> Option<&Value> {
        self.map.get(key)
    }

    pub(super) fn insert(&mut self, key: Vec<u8>, value: Value) {
        self.map.insert(key, value);
    }

    pub(super) fn keys(&self) -> impl Iterator<Item = &Vec<u8>> {
        self.map.keys()
    }

    /// Keep only the keys for which `keep` returns true
    pub(super) fn retain_keys(&mut self, mut keep: impl FnMut(&[u8]) -> bool) -> usize {
        let before = self.map.len();
        self.map.retain(|key, _| keep(key));
        before - self.map.len()
    }

    // Listing for testing only
    #[cfg(test)]
    pub(crate) fn list_contents(&self, key: &[u8]) -> Option<Vec<Vec<u8>>> {
        match self.map.get(key) {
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

    fn bytes(items: &[&str]) -> Vec<Vec<u8>> {
        items.iter().map(|i| i.as_bytes().to_vec()).collect()
    }

    #[test]
    fn set_then_get() {
        let mut e = Entries::default();
        e.set_string(b"k".to_vec(), b"v".to_vec());
        assert_eq!(e.get_string(b"k"), Ok(Some(b"v".to_vec())));
    }

    #[test]
    fn get_missing_key() {
        assert_eq!(Entries::default().get_string(b"nope"), Ok(None));
    }

    #[test]
    fn set_overwrites() {
        let mut e = Entries::default();
        e.set_string(b"k".to_vec(), b"one".to_vec());
        e.set_string(b"k".to_vec(), b"two".to_vec());
        assert_eq!(e.get_string(b"k"), Ok(Some(b"two".to_vec())));
    }

    #[test]
    fn count_existing_counts_duplicates() {
        let mut e = Entries::default();
        e.set_string(b"a".to_vec(), b"1".to_vec());
        let keys = [b"a".to_vec(), b"a".to_vec(), b"missing".to_vec()];
        assert_eq!(e.count_existing(&keys), 2);
    }

    #[test]
    fn lpush_puts_each_value_at_the_front() {
        let mut e = Entries::default();
        assert_eq!(
            e.push(b"l".to_vec(), bytes(&["a", "b", "c"]), End::Left),
            Ok(3)
        );
        assert_eq!(e.list_contents(b"l"), Some(bytes(&["c", "b", "a"])));
    }

    #[test]
    fn rpush_puts_each_value_at_the_back() {
        let mut e = Entries::default();
        assert_eq!(
            e.push(b"l".to_vec(), bytes(&["a", "b", "c"]), End::Right),
            Ok(3)
        );
        assert_eq!(e.list_contents(b"l"), Some(bytes(&["a", "b", "c"])));
    }

    #[test]
    fn pushes_add_to_an_existing_list() {
        let mut e = Entries::default();
        e.push(b"l".to_vec(), bytes(&["b"]), End::Right).unwrap();
        e.push(b"l".to_vec(), bytes(&["c"]), End::Right).unwrap();
        assert_eq!(e.push(b"l".to_vec(), bytes(&["a"]), End::Left), Ok(3));
        assert_eq!(e.list_contents(b"l"), Some(bytes(&["a", "b", "c"])));
    }

    #[test]
    fn push_onto_a_string_is_wrongtype_and_changes_nothing() {
        let mut e = Entries::default();
        e.set_string(b"k".to_vec(), b"v".to_vec());
        assert_eq!(
            e.push(b"k".to_vec(), bytes(&["x"]), End::Left),
            Err(WrongType)
        );
        assert_eq!(e.get_string(b"k"), Ok(Some(b"v".to_vec())));
    }

    #[test]
    fn get_string_on_a_list_is_wrongtype() {
        let mut e = Entries::default();
        e.push(b"l".to_vec(), bytes(&["x"]), End::Left).unwrap();
        assert_eq!(e.get_string(b"l"), Err(WrongType));
    }

    #[test]
    fn set_replaces_a_list() {
        let mut e = Entries::default();
        e.push(b"k".to_vec(), bytes(&["x"]), End::Left).unwrap();
        e.set_string(b"k".to_vec(), b"v".to_vec());
        assert_eq!(e.get_string(b"k"), Ok(Some(b"v".to_vec())));
    }

    #[test]
    fn exists_counts_lists() {
        let mut e = Entries::default();
        e.push(b"l".to_vec(), bytes(&["x"]), End::Left).unwrap();
        assert_eq!(e.count_existing(&bytes(&["l"])), 1);
    }

    fn abcde() -> Entries {
        let mut e = Entries::default();
        e.push(b"l".to_vec(), bytes(&["a", "b", "c", "d", "e"]), End::Right)
            .unwrap();
        e
    }

    #[test]
    fn resolve_range_follows_redis_rules() {
        assert_eq!(resolve_range(5, 0, -1), Some((0, 4)));
        assert_eq!(resolve_range(5, 1, 3), Some((1, 3)));
        assert_eq!(resolve_range(5, -2, -1), Some((3, 4)));
        assert_eq!(resolve_range(5, -100, 1), Some((0, 1)));
        assert_eq!(resolve_range(5, 2, 100), Some((2, 4)));
        assert_eq!(resolve_range(5, 3, 1), None);
        assert_eq!(resolve_range(5, 5, 10), None);
        assert_eq!(resolve_range(5, 0, -6), None);
        assert_eq!(resolve_range(5, -1, -1), Some((4, 4)));
        assert_eq!(resolve_range(5, i64::MIN, i64::MAX), Some((0, 4)));
        assert_eq!(resolve_range(0, 0, -1), None);
    }

    #[test]
    fn list_range_returns_the_items() {
        let e = abcde();
        assert_eq!(
            e.list_range(b"l", 0, -1),
            Ok(bytes(&["a", "b", "c", "d", "e"]))
        );
        assert_eq!(e.list_range(b"l", 1, 2), Ok(bytes(&["b", "c"])));
        assert_eq!(e.list_range(b"l", -2, -1), Ok(bytes(&["d", "e"])));
        assert_eq!(e.list_range(b"l", 3, 1), Ok(vec![]));
        assert_eq!(e.list_range(b"nope", 0, -1), Ok(vec![]));
    }

    #[test]
    fn list_range_and_len_on_a_string_are_wrongtype() {
        let mut e = Entries::default();
        e.set_string(b"s".to_vec(), b"v".to_vec());
        assert_eq!(e.list_range(b"s", 0, -1), Err(WrongType));
        assert_eq!(e.list_len(b"s"), Err(WrongType));
    }

    #[test]
    fn list_len_counts_items() {
        assert_eq!(abcde().list_len(b"l"), Ok(5));
        assert_eq!(Entries::default().list_len(b"nope"), Ok(0));
    }

    #[test]
    fn retain_keys_reports_how_many_were_removed() {
        let mut e = Entries::default();
        for k in ["a", "b", "c"] {
            e.set_string(k.as_bytes().to_vec(), b"v".to_vec());
        }
        assert_eq!(e.retain_keys(|k| k != b"b"), 1);
        assert_eq!(e.len(), 2);
        assert_eq!(e.get_string(b"b"), Ok(None));
    }
}
