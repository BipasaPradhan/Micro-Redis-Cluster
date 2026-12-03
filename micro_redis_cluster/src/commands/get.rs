//! GET key

use super::{not_owner, wrong_arity, wrong_type};
use crate::protocol::Reply;
use crate::storage::Db;

/// Reply with the value at `key`, or null if the key doesn't exist
pub async fn get(db: &Db, args: &[Vec<u8>]) -> Reply {
    let [key] = args else {
        return wrong_arity("get");
    };
    match db.run(&[key], |e| e.get_string(key)).await {
        Ok(Ok(Some(value))) => Reply::Bulk(value),
        Ok(Ok(None)) => Reply::Null,
        Ok(Err(_wrong_type)) => wrong_type(),
        Err(refused) => not_owner(refused),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::set::set;

    #[tokio::test]
    async fn get_existing_and_missing() {
        let db = Db::new();
        set(&db, &[b"k".to_vec(), b"v".to_vec()]).await;
        assert_eq!(get(&db, &[b"k".to_vec()]).await, Reply::Bulk(b"v".to_vec()));
        assert_eq!(get(&db, &[b"nope".to_vec()]).await, Reply::Null);
    }

    #[tokio::test]
    async fn get_needs_exactly_one_key() {
        let db = Db::new();
        assert!(matches!(get(&db, &[]).await, Reply::Error(_)));
        assert!(matches!(
            get(&db, &[b"a".to_vec(), b"b".to_vec()]).await,
            Reply::Error(_)
        ));
    }

    #[tokio::test]
    async fn a_node_without_a_ring_refuses() {
        let db = Db::node("me:1".into());
        assert_eq!(get(&db, &[b"k".to_vec()]).await, Reply::error("NOTOWNER 0"));
    }
}
