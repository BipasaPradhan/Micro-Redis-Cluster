//! EXISTS key [key ...]

use super::wrong_arity;
use crate::protocol::Reply;
use crate::storage::Db;

/// Reply with how many of the given keys exist (duplicates count each time)
pub fn exists(db: &Db, args: &[Vec<u8>]) -> Reply {
    if args.is_empty() {
        return wrong_arity("exists");
    }
    Reply::Integer(db.count_existing(args) as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_existing_keys() {
        let db = Db::new();
        db.set_string(b"a".to_vec(), b"1".to_vec());
        db.set_string(b"b".to_vec(), b"2".to_vec());
        let args = [b"a".to_vec(), b"b".to_vec(), b"c".to_vec(), b"a".to_vec()];
        assert_eq!(exists(&db, &args), Reply::Integer(3));
    }

    #[test]
    fn exists_needs_a_key() {
        assert!(matches!(exists(&Db::new(), &[]), Reply::Error(_)));
    }
}
