//! EXISTS key [key ...]

use super::{not_owner, wrong_arity};
use crate::protocol::Reply;
use crate::storage::Db;

/// Reply with how many of the given keys exist (duplicates count each time)
pub async fn exists(db: &Db, args: &[Vec<u8>]) -> Reply {
    if args.is_empty() {
        return wrong_arity("exists");
    }

    match db.run(args, |e| e.count_existing(args)).await {
        Ok(count) => Reply::Integer(count as i64),
        Err(refused) => not_owner(refused),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::set::set;

    #[tokio::test]
    async fn counts_existing_keys() {
        let db = Db::new();
        set(&db, &[b"a".to_vec(), b"1".to_vec()]).await;
        set(&db, &[b"b".to_vec(), b"2".to_vec()]).await;
        let args = [b"a".to_vec(), b"b".to_vec(), b"c".to_vec(), b"a".to_vec()];
        assert_eq!(exists(&db, &args).await, Reply::Integer(3));
    }

    #[tokio::test]
    async fn exists_needs_a_key() {
        assert!(matches!(exists(&Db::new(), &[]).await, Reply::Error(_)));
    }
}
