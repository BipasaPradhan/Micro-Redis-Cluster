//! Per-connection state -> 1 connection task

use crate::storage::{Databases, Db};

/// The state of one client connection.
pub struct Session {
    // The database this client's commands run against
    db: Db,

    // Whether this client has sent any command yet
    started: bool,
}

impl Session {
    pub fn new(databases: &Databases) -> Self {
        Self {
            db: databases.default_db().clone(),
            started: false,
        }
    }

    /// Record that a command has arrived
    pub fn begin_command(&mut self) -> bool {
        let is_first = !self.started;
        self.started = true;
        is_first
    }

    /// The database this session's commands use
    pub fn db(&self) -> &Db {
        &self.db
    }

    /// Switches the session to another database.
    pub fn select(&mut self, db: Db) {
        self.db = db;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_first_command_is_first() {
        let mut session = Session::new(&Databases::new());
        assert!(session.begin_command());
        assert!(!session.begin_command());
        assert!(!session.begin_command());
    }

    #[test]
    fn starts_in_database_zero() {
        let dbs = Databases::new();
        let session = Session::new(&dbs);
        session.db().set_string(b"k".to_vec(), b"v".to_vec());
        assert_eq!(
            dbs.get(0).unwrap().get_string(b"k"),
            Ok(Some(b"v".to_vec()))
        );
    }

    #[test]
    fn select_switches_database() {
        let dbs = Databases::new();
        let mut session = Session::new(&dbs);
        session.select(dbs.get(5).unwrap().clone());
        session.db().set_string(b"k".to_vec(), b"v".to_vec());
        assert_eq!(
            dbs.get(5).unwrap().get_string(b"k"),
            Ok(Some(b"v".to_vec()))
        );
        assert_eq!(dbs.get(0).unwrap().get_string(b"k"), Ok(None));
    }
}
