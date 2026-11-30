//! GET key

use super::{wrong_arity, wrong_type};
use crate::protocol::Reply;
use crate::storage::Db;

/// Reply with the value at `key`, or null if the key doesn't exist
pub fn get(db: &Db, args: &[Vec<u8>]) -> Reply {
    let [key] = args else {
        return wrong_arity("get");
    };
    match db.get_string(key) {
        Ok(Some(value)) => Reply::Bulk(value),
        Ok(None) => Reply::Null,
        Err(_wrong_type) => wrong_type(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn get_existing_and_missing() {
        let db = Db::new();
        db.set_string(b"k".to_vec(), b"v".to_vec());
        assert_eq!(get(&db, &[b"k".to_vec()]), Reply::Bulk(b"v".to_vec()));
        assert_eq!(get(&db, &[b"nope".to_vec()]), Reply::Null);
    }

    #[test]
    fn get_needs_exactly_one_key() {
        let db = Db::new();
        assert!(matches!(get(&db, &[]), Reply::Error(_)));
        assert!(matches!(
            get(&db, &[b"a".to_vec(), b"b".to_vec()]),
            Reply::Error(_)
        ));
    }
}
