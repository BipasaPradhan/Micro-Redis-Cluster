//! LRANGE key start stop, LLEN key

use super::{not_an_integer, parse_integer, wrong_arity, wrong_type};
use crate::protocol::Reply;
use crate::storage::Db;

/// Reply with the items of the list at `key` from `start` to `stop` (inclusive)
pub fn lrange(db: &Db, args: &[Vec<u8>]) -> Reply {
    let [key, start, stop] = args else {
        return wrong_arity("lrange");
    };

    let (Some(start), Some(stop)) = (parse_integer(start), parse_integer(stop)) else {
        return not_an_integer();
    };

    match db.list_range(key, start, stop) {
        Ok(items) => Reply::Array(items.into_iter().map(Reply::Bulk).collect()),
        Err(_wrong_type) => wrong_type(),
    }
}

/// Reply with the length of the list at `key` (0 if it doesn't exist)
pub fn llen(db: &Db, args: &[Vec<u8>]) -> Reply {
    let [key] = args else {
        return wrong_arity("llen");
    };

    match db.list_len(key) {
        Ok(len) => Reply::Integer(len as i64),
        Err(_wrong_type) => wrong_type(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::End;

    fn args(parts: &[&str]) -> Vec<Vec<u8>> {
        parts.iter().map(|p| p.as_bytes().to_vec()).collect()
    }

    fn bulks(items: &[&str]) -> Reply {
        Reply::Array(
            items
                .iter()
                .map(|i| Reply::Bulk(i.as_bytes().to_vec()))
                .collect(),
        )
    }

    fn abc() -> Db {
        let db = Db::new();
        db.push(b"l".to_vec(), args(&["a", "b", "c"]), End::Right)
            .unwrap();
        db
    }

    #[test]
    fn lrange_replies_with_an_array_of_bulk_strings() {
        let db = abc();
        assert_eq!(
            lrange(&db, &args(&["l", "0", "-1"])),
            bulks(&["a", "b", "c"])
        );
        assert_eq!(lrange(&db, &args(&["l", "-2", "100"])), bulks(&["b", "c"]));
    }

    #[test]
    fn lrange_of_a_missing_key_is_an_empty_array_not_null() {
        assert_eq!(
            lrange(&Db::new(), &args(&["nope", "0", "-1"])),
            Reply::Array(vec![])
        );
    }

    #[test]
    fn lrange_rejects_non_integer_indexes() {
        let db = abc();
        assert_eq!(lrange(&db, &args(&["l", "zero", "-1"])), not_an_integer());
        assert_eq!(lrange(&db, &args(&["l", "0", "1.5"])), not_an_integer());
    }

    #[test]
    fn lrange_needs_exactly_three_arguments() {
        let db = abc();
        assert_eq!(
            lrange(&db, &args(&["l", "0"])),
            Reply::error("ERR wrong number of arguments for 'lrange' command")
        );
    }

    #[test]
    fn llen_replies_with_the_length() {
        assert_eq!(llen(&abc(), &args(&["l"])), Reply::Integer(3));
        assert_eq!(llen(&Db::new(), &args(&["nope"])), Reply::Integer(0));
    }

    #[test]
    fn llen_needs_exactly_one_key() {
        assert!(matches!(llen(&abc(), &args(&[])), Reply::Error(_)));
        assert!(matches!(llen(&abc(), &args(&["a", "b"])), Reply::Error(_)));
    }

    #[test]
    fn both_are_wrongtype_on_a_string() {
        let db = Db::new();
        db.set_string(b"s".to_vec(), b"v".to_vec());
        assert_eq!(lrange(&db, &args(&["s", "0", "-1"])), wrong_type());
        assert_eq!(llen(&db, &args(&["s"])), wrong_type());
    }
}
