//! LRANGE key start stop, LLEN key

use super::{not_an_integer, not_owner, parse_integer, wrong_arity, wrong_type};
use crate::protocol::Reply;
use crate::storage::Db;

/// Reply with the items of the list at `key` from `start` to `stop` (inclusive)
pub async fn lrange(db: &Db, args: &[Vec<u8>]) -> Reply {
    let [key, start, stop] = args else {
        return wrong_arity("lrange");
    };

    let (Some(start), Some(stop)) = (parse_integer(start), parse_integer(stop)) else {
        return not_an_integer();
    };

    match db.run(&[key], |e| e.list_range(key, start, stop)).await {
        Ok(Ok(items)) => Reply::Array(items.into_iter().map(Reply::Bulk).collect()),
        Ok(Err(_wrong_type)) => wrong_type(),
        Err(refused) => not_owner(refused),
    }
}

/// Reply with the length of the list at `key` (0 if it doesn't exist)
pub async fn llen(db: &Db, args: &[Vec<u8>]) -> Reply {
    let [key] = args else {
        return wrong_arity("llen");
    };

    match db.run(&[key], |e| e.list_len(key)).await {
        Ok(Ok(len)) => Reply::Integer(len as i64),
        Ok(Err(_wrong_type)) => wrong_type(),
        Err(refused) => not_owner(refused),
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

    async fn abc() -> Db {
        let db = Db::new();
        crate::commands::push::push(&db, &args(&["l", "a", "b", "c"]), End::Right, "rpush").await;
        db
    }

    #[tokio::test]
    async fn lrange_replies_with_an_array_of_bulk_strings() {
        let db = abc().await;
        assert_eq!(
            lrange(&db, &args(&["l", "0", "-1"])).await,
            bulks(&["a", "b", "c"])
        );
        assert_eq!(
            lrange(&db, &args(&["l", "-2", "100"])).await,
            bulks(&["b", "c"])
        );
    }

    #[tokio::test]
    async fn lrange_of_a_missing_key_is_an_empty_array_not_null() {
        assert_eq!(
            lrange(&Db::new(), &args(&["nope", "0", "-1"])).await,
            Reply::Array(vec![])
        );
    }

    #[tokio::test]
    async fn lrange_rejects_non_integer_indexes() {
        let db = abc().await;
        assert_eq!(
            lrange(&db, &args(&["l", "zero", "-1"])).await,
            not_an_integer()
        );
        assert_eq!(
            lrange(&db, &args(&["l", "0", "1.5"])).await,
            not_an_integer()
        );
    }

    #[tokio::test]
    async fn lrange_needs_exactly_three_arguments() {
        let db = abc().await;
        assert_eq!(
            lrange(&db, &args(&["l", "0"])).await,
            Reply::error("ERR wrong number of arguments for 'lrange' command")
        );
    }

    #[tokio::test]
    async fn llen_replies_with_the_length() {
        assert_eq!(llen(&abc().await, &args(&["l"])).await, Reply::Integer(3));
        assert_eq!(llen(&Db::new(), &args(&["nope"])).await, Reply::Integer(0));
    }

    #[tokio::test]
    async fn llen_needs_exactly_one_key() {
        assert!(matches!(
            llen(&abc().await, &args(&[])).await,
            Reply::Error(_)
        ));
        assert!(matches!(
            llen(&abc().await, &args(&["a", "b"])).await,
            Reply::Error(_)
        ));
    }

    #[tokio::test]
    async fn both_are_wrongtype_on_a_string() {
        let db = Db::new();
        crate::commands::set::set(&db, &args(&["s", "v"])).await;
        assert_eq!(lrange(&db, &args(&["s", "0", "-1"])).await, wrong_type());
        assert_eq!(llen(&db, &args(&["s"])).await, wrong_type());
    }
}
