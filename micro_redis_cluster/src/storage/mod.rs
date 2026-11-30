mod db;
pub use db::Db;

mod value;
pub use value::End;

mod error;
pub use error::WrongType;

/// An item popped from a list, with the key
pub type Popped = (Vec<u8>, Vec<u8>);
