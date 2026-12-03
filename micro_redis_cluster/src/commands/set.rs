//! SET key value

use super::{not_owner, wrong_arity};
use crate::protocol::Reply;
use crate::storage::Db;

/// Store `value` at `key`, replacing any existing value, and reply OK
pub async fn set(db: &Db, args: &[Vec<u8>]) -> Reply {
    match args {
        [key, value] => match db
            .run(&[key], |e| e.set_string(key.clone(), value.clone()))
            .await
        {
            Ok(()) => Reply::ok(),
            Err(refused) => not_owner(refused),
        },

        [_, _, ..] => Reply::error("ERR syntax error"),
        _ => wrong_arity("set"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::get::get;

    #[tokio::test]
    async fn set_stores_and_replies_ok() {
        let db = Db::new();
        assert_eq!(set(&db, &[b"k".to_vec(), b"v".to_vec()]).await, Reply::ok());
        assert_eq!(get(&db, &[b"k".to_vec()]).await, Reply::Bulk(b"v".to_vec()));
    }

    #[tokio::test]
    async fn set_rejects_options() {
        let db = Db::new();
        let args = [b"k".to_vec(), b"v".to_vec(), b"EX".to_vec(), b"10".to_vec()];
        assert_eq!(set(&db, &args).await, Reply::error("ERR syntax error"));
        assert_eq!(db.key_count(), 0); // nothing was stored
    }

    #[tokio::test]
    async fn set_needs_key_and_value() {
        assert!(matches!(
            set(&Db::new(), &[b"k".to_vec()]).await,
            Reply::Error(_)
        ));
    }
}
