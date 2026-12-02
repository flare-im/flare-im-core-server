//! 命令侧：消息落库与操作事件应用

pub mod event_handlers;
pub mod message_operation;
pub mod message_persistence;
pub mod operation;
pub mod persistence;

pub use message_operation::EventApplicationService;
pub use message_persistence::MessagePersistenceDomainService;
pub use operation::MessageOperationCommandHandler;
pub use persistence::MessagePersistenceCommandHandler;
