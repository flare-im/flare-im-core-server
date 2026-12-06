//! 领域层模块

pub mod aggregate;
pub mod ports;
pub mod read_repo;

pub use aggregate::*;
pub use read_repo::MessageStorage;
