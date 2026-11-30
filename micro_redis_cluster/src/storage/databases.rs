//! The 16 independent databases a server holds

use super::Db;
use std::sync::Arc;

// Number of Dbs
pub const DATABASE_COUNT: usize = 16;

// Default DB index before client specifies
pub const DEFAULT_DATABASE: usize = 0;

#[derive(Clone, Default)]
pub struct Databases {
    dbs: Arc<[Db; DATABASE_COUNT]>,
}

impl Databases {
    pub fn new() -> Self {
        Self::default()
    }

    /// The database at `index`, or None if the index is out of range
    pub fn get(&self, index: usize) -> Option<&Db> {
        self.dbs.get(index)
    }

    /// The database every new connection starts in
    pub fn default_db(&self) -> &Db {
        &self.dbs[DEFAULT_DATABASE]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn has_sixteen_databases() {
        let dbs = Databases::new();
        assert!(dbs.get(0).is_some());
        assert!(dbs.get(15).is_some());
        assert!(dbs.get(16).is_none());
    }

    #[test]
    fn databases_are_independent() {
        let dbs = Databases::new();
        dbs.get(0)
            .unwrap()
            .set_string(b"k".to_vec(), b"zero".to_vec());
        dbs.get(1)
            .unwrap()
            .set_string(b"k".to_vec(), b"one".to_vec());
        assert_eq!(
            dbs.get(0).unwrap().get_string(b"k"),
            Ok(Some(b"zero".to_vec()))
        );
        assert_eq!(
            dbs.get(1).unwrap().get_string(b"k"),
            Ok(Some(b"one".to_vec()))
        );
        assert_eq!(dbs.get(2).unwrap().get_string(b"k"), Ok(None));
    }

    #[test]
    fn clones_share_the_same_databases() {
        let dbs = Databases::new();
        let other = dbs.clone();
        dbs.get(3).unwrap().set_string(b"k".to_vec(), b"v".to_vec());
        assert_eq!(
            other.get(3).unwrap().get_string(b"k"),
            Ok(Some(b"v".to_vec()))
        );
    }

    #[test]
    fn default_db_is_database_zero() {
        let dbs = Databases::new();
        dbs.default_db().set_string(b"k".to_vec(), b"v".to_vec());
        assert_eq!(
            dbs.get(0).unwrap().get_string(b"k"),
            Ok(Some(b"v".to_vec()))
        );
    }
}
