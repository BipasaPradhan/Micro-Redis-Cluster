//! PING [message] command

use super::wrong_arity;
use crate::protocol::Reply;

/// With no argument -> reply PONG
/// With an argument -> echo it back
pub fn ping(args: &[Vec<u8>]) -> Reply {
    match args {
        [] => Reply::Simple("PONG".into()),
        [message] => Reply::Bulk(message.clone()),
        _ => wrong_arity("Ping"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ping_variants() {
        assert_eq!(ping(&[]), Reply::Simple("PONG".into()));
        assert_eq!(ping(&[b"hi".to_vec()]), Reply::Bulk(b"hi".to_vec()));
        assert!(matches!(
            ping(&[b"a".to_vec(), b"b".to_vec()]),
            Reply::Error(_)
        ));
    }
}
