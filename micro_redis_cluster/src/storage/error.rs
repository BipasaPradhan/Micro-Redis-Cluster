//! Errors the storage layer can report.

/// Command is working on the wrong type of data
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WrongType;
