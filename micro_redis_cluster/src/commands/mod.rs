mod blockingpop;
mod exists;
mod get;
mod ping;
mod push;
mod select;
mod set;

use crate::protocol::Reply;
use crate::session::Session;
use crate::storage::{Databases, End};
pub use blockingpop::BlockedPop;

/// What running a command produces
pub enum Outcome {
    /// The reply
    Reply(Reply),
    Block(BlockedPop),
}

impl From<Reply> for Outcome {
    fn from(reply: Reply) -> Self {
        Outcome::Reply(reply)
    }
}

/// Run one command
pub fn execute(session: &mut Session, databases: &Databases, args: &[Vec<u8>]) -> Outcome {
    // all commands, even invalid ones
    let is_first = session.begin_command();

    let Some((name, rest)) = args.split_first() else {
        return Reply::error("ERR empty command").into();
    };

    match name.to_ascii_uppercase().as_slice() {
        b"SELECT" => select::select(session, databases, rest, is_first).into(),

        b"PING" => ping::ping(rest).into(), // match directly against raw bytes

        b"GET" => get::get(session.db(), rest).into(),

        b"SET" => set::set(session.db(), rest).into(),

        b"EXISTS" => exists::exists(session.db(), rest).into(),

        b"LPUSH" => push::push(session.db(), rest, End::Left, "lpush").into(),

        b"RPUSH" => push::push(session.db(), rest, End::Right, "rpush").into(),

        b"BLPOP" => blockingpop::blocking_pop(session.db(), rest, End::Left, "blpop"),

        b"BRPOP" => blockingpop::blocking_pop(session.db(), rest, End::Right, "brpop"),

        _ => Reply::error(format!(
            "ERR unknown command '{}'",
            String::from_utf8_lossy(name)
        ))
        .into(),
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

#[cfg(test)]
mod tests {
    use super::*;

    fn setup() -> (Session, Databases) {
        let dbs = Databases::new();
        (Session::new(&dbs), dbs)
    }

    fn args(parts: &[&str]) -> Vec<Vec<u8>> {
        parts.iter().map(|p| p.as_bytes().to_vec()).collect()
    }

    fn run(session: &mut Session, dbs: &Databases, args: &[Vec<u8>]) -> Reply {
        match execute(session, dbs, args) {
            Outcome::Reply(reply) => reply,
            Outcome::Block(_) => panic!("command unexpectedly blocked"),
        }
    }

    #[test]
    fn command_names_are_case_insensitive() {
        let (mut session, dbs) = setup();
        assert_eq!(
            run(&mut session, &dbs, &args(&["ping"])),
            Reply::Simple("PONG".into())
        );
        assert_eq!(run(&mut session, &dbs, &args(&["get", "k"])), Reply::Null);
    }

    #[test]
    fn unknown_command_is_an_error() {
        let (mut session, dbs) = setup();
        assert!(matches!(
            run(&mut session, &dbs, &args(&["FOO"])),
            Reply::Error(_)
        ));
    }

    #[test]
    fn commands_after_select_use_the_selected_database() {
        let (mut session, dbs) = setup();
        assert_eq!(
            run(&mut session, &dbs, &args(&["SELECT", "7"])),
            Reply::ok()
        );
        assert_eq!(
            run(&mut session, &dbs, &args(&["SET", "k", "v"])),
            Reply::ok()
        );
        assert_eq!(
            dbs.get(7).unwrap().get_string(b"k"),
            Ok(Some(b"v".to_vec()))
        );
        assert_eq!(dbs.get(0).unwrap().get_string(b"k"), Ok(None));
    }

    #[test]
    fn list_commands_are_dispatched() {
        let (mut session, dbs) = setup();
        assert_eq!(
            run(&mut session, &dbs, &args(&["rpush", "l", "a", "b"])),
            Reply::Integer(2)
        );
        assert_eq!(
            run(&mut session, &dbs, &args(&["LPUSH", "l", "c"])),
            Reply::Integer(3)
        );
        assert_eq!(run(&mut session, &dbs, &args(&["GET", "l"])), wrong_type());
    }

    #[test]
    fn blocking_commands_are_dispatched() {
        let (mut session, dbs) = setup();
        run(&mut session, &dbs, &args(&["RPUSH", "l", "a", "b"]));
        let pair = |v: &str| {
            Reply::Array(vec![
                Reply::Bulk(b"l".to_vec()),
                Reply::Bulk(v.as_bytes().to_vec()),
            ])
        };
        assert_eq!(
            run(&mut session, &dbs, &args(&["blpop", "l", "0"])),
            pair("a")
        );
        assert_eq!(
            run(&mut session, &dbs, &args(&["BRPOP", "l", "0"])),
            pair("b")
        );
        assert!(matches!(
            execute(&mut session, &dbs, &args(&["BLPOP", "l", "0"])),
            Outcome::Block(_)
        ));
    }

    #[test]
    fn select_after_any_command_is_rejected() {
        let (mut session, dbs) = setup();
        run(&mut session, &dbs, &args(&["PING"]));
        let reply = run(&mut session, &dbs, &args(&["SELECT", "7"]));
        assert!(matches!(reply, Reply::Error(_)));
    }

    #[test]
    fn failed_select_still_counts_as_the_first_command() {
        let (mut session, dbs) = setup();
        assert!(matches!(
            run(&mut session, &dbs, &args(&["SELECT", "99"])),
            Reply::Error(_)
        ));
        assert!(matches!(
            run(&mut session, &dbs, &args(&["SELECT", "1"])),
            Reply::Error(_)
        ));
    }
}
