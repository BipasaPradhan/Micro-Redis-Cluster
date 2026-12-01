mod exists;
mod get;
mod list;
mod ping;
mod push;
mod select;
mod set;

use crate::protocol::Reply;
use crate::storage::{Db, End};

/// Run one command
pub fn execute(db: &Db, args: &[Vec<u8>]) -> Reply {
    let Some((name, rest)) = args.split_first() else {
        return Reply::error("ERR empty command").into();
    };

    match name.to_ascii_uppercase().as_slice() {
        b"PING" => ping::ping(rest),

        b"SELECT" => select::select(rest),

        b"GET" => get::get(db, rest),

        b"SET" => set::set(db, rest),

        b"EXISTS" => exists::exists(db, rest),

        b"LPUSH" => push::push(db, rest, End::Left, "lpush"),

        b"RPUSH" => push::push(db, rest, End::Right, "rpush"),

        b"LRANGE" => list::lrange(db, rest),

        b"LLEN" => list::llen(db, rest),

        _ => Reply::error(format!(
            "ERR unknown command '{}'",
            String::from_utf8_lossy(name)
        )),
    }
}

/// The standard error for a command called with the wrong number of arguments
fn wrong_arity(command: &str) -> Reply {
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
        [b'0'] => digits.len() == bytes.len(), // "0" yes, "-0" no
        [b'1'..=b'9', rest @ ..] => rest.iter().all(u8::is_ascii_digit),
        _ => false,
    };
    if !canonical {
        return None;
    }
    std::str::from_utf8(bytes).ok()?.parse().ok() // still fails on overflow
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(parts: &[&str]) -> Vec<Vec<u8>> {
        parts.iter().map(|p| p.as_bytes().to_vec()).collect()
    }

    fn run(db: &Db, parts: &[&str]) -> Reply {
        execute(db, &args(parts))
    }

    #[test]
    fn command_names_are_case_insensitive() {
        let db = Db::new();
        assert_eq!(run(&db, &["ping"]), Reply::Simple("PONG".into()));
        assert_eq!(run(&db, &["get", "k"]), Reply::Null);
    }

    #[test]
    fn unknown_command_is_an_error() {
        assert!(matches!(run(&Db::new(), &["FOO"]), Reply::Error(_)));
    }

    #[test]
    fn blocking_pops_are_gone() {
        assert!(matches!(
            run(&Db::new(), &["BLPOP", "l", "0"]),
            Reply::Error(_)
        ));
    }

    #[test]
    fn only_database_zero_can_be_selected() {
        let db = Db::new();
        assert_eq!(run(&db, &["SELECT", "0"]), Reply::ok());
        assert_eq!(run(&db, &["SELECT", "0"]), Reply::ok()); // any time, not just first
        assert!(matches!(run(&db, &["SELECT", "1"]), Reply::Error(_)));
        assert!(matches!(run(&db, &["SELECT", "abc"]), Reply::Error(_)));
    }

    // #[test]
    // fn list_commands_are_dispatched() {
    //     let db = Db::new();
    //     assert_eq!(run(&db, &["rpush", "l", "a", "b"]), Reply::Integer(2));
    //     assert_eq!(run(&db, &["LPUSH", "l", "c"]), Reply::Integer(3));
    //     assert_eq!(run(&db, &["LLEN", "l"]), Reply::Integer(3));
    //     assert_eq!(run(&db, &["GET", "l"]), wrong_type());
    // }
}
