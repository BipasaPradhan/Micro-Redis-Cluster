mod db;
pub use db::{Db, PopOrWait};

mod value;
pub use value::End;

mod databases;
pub use databases::{DATABASE_COUNT, DEFAULT_DATABASE, Databases};

mod error;
pub use error::WrongType;

mod waiter;
pub use waiter::Waiter;

mod waitlist;

/// An item popped from a list, with the key
pub type Popped = (Vec<u8>, Vec<u8>);
