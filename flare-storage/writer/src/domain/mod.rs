//! 领域层模块

pub mod aggregate;
pub mod events;
pub mod ports;
pub mod write_repo;

pub use aggregate::*;
pub use events::*;
pub use ports::*;
pub use write_repo::*;
