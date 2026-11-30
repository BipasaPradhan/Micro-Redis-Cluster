use super::{wrong_arity, wrong_type};
use crate::protocol::Reply;
use crate::storage::{Db, End};

/// Push the values onto the given `end` of the list
pub fn push(db: &Db, args: &[Vec<u8>], end: End, name: &str) -> Reply {
    let [key, values @ ..] = args else {
        return wrong_arity(name);
    };

    if values.is_empty() {
        return wrong_arity(name);
    }

    match db.push(key.clone(), values.to_vec(), end) {
        Ok(length) => Reply::Integer(length as i64),
        Err(_wrong_type) => wrong_type(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(parts: &[&str]) -> Vec<Vec<u8>> {
        parts.iter().map(|p| p.as_bytes().to_vec()).collect()
    }

    #[test]
    fn replies_with_the_new_length() {
        let db = Db::new();
        assert_eq!(
            push(&db, &args(&["l", "a", "b"]), End::Left, "lpush"),
            Reply::Integer(2)
        );
        assert_eq!(
            push(&db, &args(&["l", "c"]), End::Right, "rpush"),
            Reply::Integer(3)
        );
    }

    #[test]
    fn needs_a_key_and_at_least_one_value() {
        let db = Db::new();
        assert_eq!(
            push(&db, &args(&[]), End::Left, "lpush"),
            Reply::error("ERR wrong number of arguments for 'lpush' command")
        );
        assert_eq!(
            push(&db, &args(&["l"]), End::Right, "rpush"),
            Reply::error("ERR wrong number of arguments for 'rpush' command")
        );
        assert_eq!(db.count_existing(&args(&["l"])), 0); // no empty list was created
    }

    #[test]
    fn push_onto_a_string_is_wrongtype() {
        let db = Db::new();
        db.set_string(b"k".to_vec(), b"v".to_vec());
        assert_eq!(
            push(&db, &args(&["k", "x"]), End::Left, "lpush"),
            wrong_type()
        );
    }
}
