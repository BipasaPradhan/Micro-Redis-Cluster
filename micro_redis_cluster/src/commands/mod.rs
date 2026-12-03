mod exists;
mod get;
mod internal;
mod list;
mod ping;
mod push;
mod select;
mod set;

use crate::messages::{self, NodeRequest};
use crate::protocol::Reply;
use crate::storage::{Db, End, NotOwner};

pub use ping::ping;
pub use select::select;

/// Run one command
pub async fn execute(db: &Db, args: &[Vec<u8>]) -> Reply {
    let Some((name, rest)) = args.split_first() else {
        return Reply::error("ERR empty command");
    };
    let upper = name.to_ascii_uppercase();

    if NodeRequest::is_internal(&upper) {
        return internal::execute(db, args);
    }

    match upper.as_slice() {
        b"PING" => ping::ping(rest),

        b"SELECT" => select::select(rest),

        b"GET" => get::get(db, rest).await,

        b"SET" => set::set(db, rest).await,

        b"EXISTS" => exists::exists(db, rest).await,

        b"LPUSH" => push::push(db, rest, End::Left, "lpush").await,

        b"RPUSH" => push::push(db, rest, End::Right, "rpush").await,

        b"LRANGE" => list::lrange(db, rest).await,

        b"LLEN" => list::llen(db, rest).await,

        _ => unknown_command(name),
    }
}

/// `-NOTOWNER <epoch>`: this node didn't run the command
fn not_owner(refused: NotOwner) -> Reply {
    messages::not_owner_reply(refused.epoch)
}

/// The error for a command nobody implements
pub fn unknown_command(name: &[u8]) -> Reply {
    Reply::error(format!(
        "ERR unknown command '{}'",
        String::from_utf8_lossy(name)
    ))
}

/// The standard error for a command called with the wrong number of arguments
pub fn wrong_arity(command: &str) -> Reply {
    Reply::error(format!(
        "ERR wrong number of arguments for '{command}' command"
    ))
}

fn wrong_type() -> Reply {
    Reply::error("WRONGTYPE Operation against a key holding the wrong kind of value")
}

/// The error Redis gives when an argument should be an integer but isn't
fn not_an_integer() -> Reply {
    Reply::error("ERR value is not an integer or out of range")
}

fn parse_integer(bytes: &[u8]) -> Option<i64> {
    let digits = bytes.strip_prefix(b"-").unwrap_or(bytes);
    let canonical = match digits {
        [b'0'] => digits.len() == bytes.len(),
        [b'1'..=b'9', rest @ ..] => rest.iter().all(u8::is_ascii_digit),
        _ => false,
    };
    if !canonical {
        return None;
    }
    std::str::from_utf8(bytes).ok()?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(parts: &[&str]) -> Vec<Vec<u8>> {
        parts.iter().map(|p| p.as_bytes().to_vec()).collect()
    }

    async fn run(db: &Db, parts: &[&str]) -> Reply {
        execute(db, &args(parts)).await
    }

    #[tokio::test]
    async fn command_names_are_case_insensitive() {
        let db = Db::new();
        assert_eq!(run(&db, &["ping"]).await, Reply::Simple("PONG".into()));
        assert_eq!(run(&db, &["get", "k"]).await, Reply::Null);
        assert_eq!(run(&db, &["llen", "k"]).await, Reply::Integer(0));
    }

    #[test]
    fn integers_are_parsed_as_strictly_as_redis() {
        for (input, expected) in [
            ("0", Some(0)),
            ("42", Some(42)),
            ("-7", Some(-7)),
            ("-9223372036854775808", Some(i64::MIN)),
            ("9223372036854775807", Some(i64::MAX)),
            ("9223372036854775808", None), // overflow
            ("+1", None),
            ("01", None),
            ("-0", None),
            ("-", None),
            ("", None),
            (" 1", None),
            ("1.5", None),
            ("abc", None),
        ] {
            assert_eq!(parse_integer(input.as_bytes()), expected, "input {input:?}");
        }
    }

    #[tokio::test]
    async fn unknown_command_is_an_error() {
        assert!(matches!(run(&Db::new(), &["FOO"]).await, Reply::Error(_)));
    }

    #[tokio::test]
    async fn dbsize_counts_keys_of_both_types() {
        let db = Db::new();
        assert_eq!(run(&db, &["DBSIZE"]).await, Reply::Integer(0));
        run(&db, &["SET", "a", "1"]).await;
        run(&db, &["RPUSH", "l", "x"]).await;
        run(&db, &["SET", "a", "2"]).await;
        assert_eq!(run(&db, &["dbsize"]).await, Reply::Integer(2));
        assert!(matches!(run(&db, &["DBSIZE", "x"]).await, Reply::Error(_)));
    }

    #[tokio::test]
    async fn blocking_pops_are_gone() {
        assert!(matches!(
            run(&Db::new(), &["BLPOP", "l", "0"]).await,
            Reply::Error(_)
        ));
    }

    #[tokio::test]
    async fn list_commands_are_dispatched() {
        let db = Db::new();
        assert_eq!(run(&db, &["rpush", "l", "a", "b"]).await, Reply::Integer(2));
        assert_eq!(run(&db, &["LPUSH", "l", "c"]).await, Reply::Integer(3));
        assert_eq!(run(&db, &["LLEN", "l"]).await, Reply::Integer(3));
        assert_eq!(
            run(&db, &["lrange", "l", "0", "-1"]).await,
            Reply::Array(vec![
                Reply::Bulk(b"c".to_vec()),
                Reply::Bulk(b"a".to_vec()),
                Reply::Bulk(b"b".to_vec()),
            ])
        );
        assert_eq!(run(&db, &["GET", "l"]).await, wrong_type());
    }
}
