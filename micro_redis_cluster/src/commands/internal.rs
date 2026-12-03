//! The cluster's internal commands on a storage node (DBSIZE and MIG.*) -> from coordinator

use crate::messages::{self, NodeRequest};
use crate::protocol::Reply;
use crate::storage::Db;

pub fn execute(db: &Db, args: &[Vec<u8>]) -> Reply {
    let request = match NodeRequest::parse(args) {
        Ok(request) => request,
        Err(e) => return Reply::error(format!("ERR {e}")),
    };

    let result = match request {
        NodeRequest::KeyCount => Ok(Reply::Integer(db.key_count() as i64)),

        NodeRequest::Begin { current, next } => db
            .begin(current, next)
            .map(|leaving| Reply::Integer(leaving as i64)),

        NodeRequest::Dump { max } => db
            .dump(max)
            .map(|entries| messages::entries_reply(&entries)),

        NodeRequest::Load { entries } => db.load(entries).map(|n| Reply::Integer(n as i64)),

        NodeRequest::Commit { ring } => db
            .commit(ring)
            .map(|deleted| Reply::Integer(deleted as i64)),
    };

    result.unwrap_or_else(|e| Reply::error(format!("ERR {e}")))
}
