//! SET key value

use super::wrong_arity;
use crate::protocol::Reply;
use crate::storage::Db;

/// Store `value` at `key`, replacing any existing value, and reply OK
pub fn set(db: &Db, args: &[Vec<u8>]) -> Reply {
    match args {
        [key, value] => {
            db.set_string(key.clone(), value.clone());
            Reply::ok()
        }
        // more options are real in redis, but not supported here
        [_, _, ..] => Reply::error("ERR syntax error"),
        _ => wrong_arity("set"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn set_stores_and_replies_ok() {
        let db = Db::new();
        assert_eq!(set(&db, &[b"k".to_vec(), b"v".to_vec()]), Reply::ok());
        assert_eq!(db.get_string(b"k"), Ok(Some(b"v".to_vec()))); // changed
    }

    #[test]
    fn set_rejects_options() {
        let db = Db::new();
        let args = [b"k".to_vec(), b"v".to_vec(), b"EX".to_vec(), b"10".to_vec()];
        assert_eq!(set(&db, &args), Reply::error("ERR syntax error"));
        assert_eq!(db.get_string(b"k"), Ok(None)); // changed: nothing was stored
    }

    #[test]
    fn set_needs_key_and_value() {
        let db = Db::new();
        assert!(matches!(set(&db, &[b"k".to_vec()]), Reply::Error(_)));
    }
}
