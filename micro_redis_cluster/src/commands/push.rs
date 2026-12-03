//! LPUSH / RPUSH key value [value ...]

use super::{not_owner, wrong_arity, wrong_type};
use crate::protocol::Reply;
use crate::storage::{Db, End};

/// Push the values onto the given `end` of the list
pub async fn push(db: &Db, args: &[Vec<u8>], end: End, name: &str) -> Reply {
    let [key, values @ ..] = args else {
        return wrong_arity(name);
    };

    if values.is_empty() {
        return wrong_arity(name);
    }

    match db
        .run(&[key], |e| e.push(key.clone(), values.to_vec(), end))
        .await
    {
        Ok(Ok(length)) => Reply::Integer(length as i64),
        Ok(Err(_wrong_type)) => wrong_type(),
        Err(refused) => not_owner(refused),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::set::set;

    fn args(parts: &[&str]) -> Vec<Vec<u8>> {
        parts.iter().map(|p| p.as_bytes().to_vec()).collect()
    }

    #[tokio::test]
    async fn replies_with_the_new_length() {
        let db = Db::new();
        assert_eq!(
            push(&db, &args(&["l", "a", "b"]), End::Left, "lpush").await,
            Reply::Integer(2)
        );
        assert_eq!(
            push(&db, &args(&["l", "c"]), End::Right, "rpush").await,
            Reply::Integer(3)
        );
    }

    #[tokio::test]
    async fn needs_a_key_and_at_least_one_value() {
        let db = Db::new();
        assert_eq!(
            push(&db, &args(&[]), End::Left, "lpush").await,
            Reply::error("ERR wrong number of arguments for 'lpush' command")
        );
        assert_eq!(
            push(&db, &args(&["l"]), End::Right, "rpush").await,
            Reply::error("ERR wrong number of arguments for 'rpush' command")
        );
        assert_eq!(db.key_count(), 0); // no empty list was created
    }

    #[tokio::test]
    async fn push_onto_a_string_is_wrongtype() {
        let db = Db::new();
        set(&db, &args(&["k", "v"])).await;
        assert_eq!(
            push(&db, &args(&["k", "x"]), End::Left, "lpush").await,
            wrong_type()
        );
    }
}
