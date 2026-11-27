//! 应用层（CQRS）：查询编排初始化/离线/增量同步；命令更新持久化游标。
//!
//! - **统一入口**：`SyncOrchestrationHandler::execute_sync`（`SyncRequest` → `SyncReply`；客户端 Sync 协议的编解码在 interface）

pub mod commands;
pub mod error;
pub mod handlers;
pub mod queries;

pub use error::{discovery_unavailable, require_nonempty_conversation_id};
