//! 写仓储：
//! - [ArchiveStoreRepository]：归档存储（消息与操作持久化）
//! - [EventStreamRepository]：事件流（Sync 拉取）
//! - [MessageWriteLedgerRepository]：写入链路状态机（恢复、审计、管理查询）
//! - [PluginEntityBindingRepository]：插件卡片落库时登记实体绑定
//! - [IdempotencyLedgerRetention]：发送幂等账本的保留期清理

mod archive_store;
mod event_stream;
mod idempotency_ledger_retention;
mod message_write_ledger;
mod plugin_entity_binding;

pub use archive_store::{
    ArchiveOutcome, ArchiveStoreRepository, LedgerDuplicate, PluginStateWrite,
};
pub use event_stream::{EventStreamRepository, StoredEventMatch};
pub use idempotency_ledger_retention::IdempotencyLedgerRetention;
pub use message_write_ledger::{MessageWriteLedgerRepository, MessageWriteStage};
pub use plugin_entity_binding::PluginEntityBindingRepository;
