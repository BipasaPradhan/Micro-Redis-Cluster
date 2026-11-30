//! SELECT index

use super::wrong_arity;
use crate::protocol::Reply;
use crate::session::Session;
use crate::storage::Databases;

/// Switch the session to database `index` (0-15) and reply OK
pub fn select(
    session: &mut Session,
    databases: &Databases,
    args: &[Vec<u8>],
    is_first: bool,
) -> Reply {
    let [index] = args else {
        return wrong_arity("select");
    };

    if !is_first {
        return Reply::error("ERR SELECT is only allowed as the first command of a connection");
    }

    let Some(index) = parse_integer(index) else {
        return Reply::error("ERR value is either not an integer or out of range");
    };

    let Some(db) = usize::try_from(index).ok().and_then(|i| databases.get(i)) else {
        return Reply::error("ERR DB index is out of range");
    };

    session.select(db.clone());
    Reply::ok()
}

fn parse_integer(bytes: &[u8]) -> Option<i64> {
    std::str::from_utf8(bytes).ok()?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn setup() -> (Session, Databases) {
        let dbs = Databases::new();
        (Session::new(&dbs), dbs)
    }

    #[test]
    fn first_select_switches_database() {
        let (mut session, dbs) = setup();
        assert_eq!(
            select(&mut session, &dbs, &[b"3".to_vec()], true),
            Reply::ok()
        );
        session.db().set_string(b"k".to_vec(), b"v".to_vec());
        assert_eq!(
            dbs.get(3).unwrap().get_string(b"k"),
            Ok(Some(b"v".to_vec()))
        ); // changed
    }

    #[test]
    fn later_select_is_rejected_and_changes_nothing() {
        let (mut session, dbs) = setup();
        let reply = select(&mut session, &dbs, &[b"3".to_vec()], false);
        assert!(matches!(reply, Reply::Error(_)));
        session.db().set_string(b"k".to_vec(), b"v".to_vec());
        assert_eq!(
            dbs.get(0).unwrap().get_string(b"k"),
            Ok(Some(b"v".to_vec()))
        ); // changed
    }

    #[test]
    fn rejects_bad_indexes() {
        for bad in ["16", "-1", "abc", "1.5", ""] {
            let (mut session, dbs) = setup();
            let reply = select(&mut session, &dbs, &[bad.as_bytes().to_vec()], true);
            assert!(
                matches!(reply, Reply::Error(_)),
                "index {bad:?} should fail"
            );
        }
    }

    #[test]
    fn out_of_range_and_non_integer_have_different_errors() {
        let (mut session, dbs) = setup();
        assert_eq!(
            select(&mut session, &dbs, &[b"16".to_vec()], true),
            Reply::error("ERR DB index is out of range")
        );
        assert_eq!(
            select(&mut session, &dbs, &[b"abc".to_vec()], true),
            Reply::error("ERR value is either not an integer or out of range")
        );
    }

    #[test]
    fn select_needs_exactly_one_argument() {
        let (mut session, dbs) = setup();
        assert!(matches!(
            select(&mut session, &dbs, &[], true),
            Reply::Error(_)
        ));
    }
}
