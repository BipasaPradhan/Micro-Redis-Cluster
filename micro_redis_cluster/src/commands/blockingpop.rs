//! BLPOP/BRPOP key [key ...] timeout

use std::time::Duration;

use super::{Outcome, wrong_arity, wrong_type};
use crate::protocol::Reply;
use crate::storage::{Db, End, PopOrWait, Popped, Waiter};

/// The most keys one BLPOP/BRPOP may wait on
pub const MAX_KEYS: usize = 5;

/// A BLPOP/BRPOP that is waiting.
pub struct BlockedPop {
    waiter: Waiter,
}

impl BlockedPop {
    pub async fn wait(self) -> Reply {
        match self.waiter.wait().await {
            Ok(Some(popped)) => popped_reply(popped),
            Ok(None) => Reply::NullArray,
            Err(_wrong_type) => wrong_type(),
        }
    }
}

pub fn blocking_pop(db: &Db, args: &[Vec<u8>], end: End, name: &str) -> Outcome {
    let [keys @ .., timeout] = args else {
        return wrong_arity(name).into();
    };

    if keys.is_empty() {
        return wrong_arity(name).into();
    }

    if keys.len() > MAX_KEYS {
        return Reply::error(format!(
            "ERR {} accepts at most {MAX_KEYS} keys",
            name.to_uppercase()
        ))
        .into();
    }

    let timeout = match parse_timeout(timeout) {
        Ok(timeout) => timeout,
        Err(reply) => return reply.into(),
    };

    match db.pop_or_wait(keys, end, timeout) {
        Ok(PopOrWait::Popped(popped)) => popped_reply(popped).into(),
        Ok(PopOrWait::Wait(waiter)) => Outcome::Block(BlockedPop { waiter }),
        Err(_wrong_type) => wrong_type().into(),
    }
}

/// The reply for a successful pop: [key, value].
fn popped_reply((key, value): Popped) -> Reply {
    Reply::Array(vec![Reply::Bulk(key), Reply::Bulk(value)])
}

fn parse_timeout(bytes: &[u8]) -> Result<Option<Duration>, Reply> {
    let not_a_float = || Reply::error("ERR timeout is not a float or out of range");

    let seconds: f64 = std::str::from_utf8(bytes)
        .ok()
        .and_then(|text| text.parse().ok())
        .ok_or_else(not_a_float)?;

    if !seconds.is_finite() {
        return Err(not_a_float());
    }

    if seconds < 0.0 {
        return Err(Reply::error("ERR timeout is negative"));
    }

    if seconds == 0.0 {
        return Ok(None);
    }

    Duration::try_from_secs_f64(seconds)
        .map(Some)
        .map_err(|_| Reply::error("ERR timeout is out of range"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(parts: &[&str]) -> Vec<Vec<u8>> {
        parts.iter().map(|p| p.as_bytes().to_vec()).collect()
    }

    fn reply(db: &Db, parts: &[&str], end: End) -> Reply {
        match blocking_pop(db, &args(parts), end, "blpop") {
            Outcome::Reply(reply) => reply,
            Outcome::Block(_) => panic!("expected an immediate reply"),
        }
    }

    #[test]
    fn pops_immediately_when_data_is_there() {
        let db = Db::new();
        db.push(b"l".to_vec(), args(&["a", "b"]), End::Right)
            .unwrap();
        assert_eq!(
            reply(&db, &["l", "0"], End::Left),
            popped_reply((b"l".to_vec(), b"a".to_vec()))
        );
        assert_eq!(
            reply(&db, &["l", "0"], End::Right),
            popped_reply((b"l".to_vec(), b"b".to_vec()))
        );
    }

    #[tokio::test]
    async fn blocks_when_empty_and_times_out_with_a_null_array() {
        let db = Db::new();
        let Outcome::Block(blocked) = blocking_pop(&db, &args(&["l", "0.05"]), End::Left, "blpop")
        else {
            panic!("expected to block");
        };
        assert_eq!(blocked.wait().await, Reply::NullArray);
    }

    #[test]
    fn argument_errors() {
        let db = Db::new();
        assert_eq!(reply(&db, &["l"], End::Left), wrong_arity("blpop"));
        assert_eq!(reply(&db, &[], End::Left), wrong_arity("blpop"));
        assert_eq!(
            reply(&db, &["a", "b", "c", "d", "e", "f", "0"], End::Left),
            Reply::error("ERR BLPOP accepts at most 5 keys")
        );
    }

    #[test]
    fn wrongtype_on_a_string() {
        let db = Db::new();
        db.set_string(b"s".to_vec(), b"v".to_vec());
        assert_eq!(reply(&db, &["s", "0"], End::Left), wrong_type());
    }

    #[test]
    fn timeout_parsing() {
        assert_eq!(parse_timeout(b"0"), Ok(None));
        assert_eq!(parse_timeout(b"0.0"), Ok(None));
        assert_eq!(parse_timeout(b"1.5"), Ok(Some(Duration::from_millis(1500))));
        assert_eq!(parse_timeout(b"2"), Ok(Some(Duration::from_secs(2))));
        assert_eq!(
            parse_timeout(b"-1"),
            Err(Reply::error("ERR timeout is negative"))
        );
        for bad in ["abc", "", "inf", "nan", "1s"] {
            assert_eq!(
                parse_timeout(bad.as_bytes()),
                Err(Reply::error("ERR timeout is not a float or out of range")),
                "{bad:?}"
            );
        }
        assert_eq!(
            parse_timeout(b"1e30"),
            Err(Reply::error("ERR timeout is out of range"))
        );
    }

    #[tokio::test]
    async fn a_set_while_blocked_gives_wrongtype() {
        let db = Db::new();
        let Outcome::Block(blocked) = blocking_pop(&db, &args(&["k", "0"]), End::Left, "blpop")
        else {
            panic!("expected to block");
        };
        let task = tokio::spawn(blocked.wait());
        tokio::task::yield_now().await;
        db.set_string(b"k".to_vec(), b"v".to_vec());
        assert_eq!(task.await.unwrap(), wrong_type());
    }
}
