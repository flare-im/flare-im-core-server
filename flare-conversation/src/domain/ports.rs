//! 会话服务调用外部的端口：在线状态（Redis）与消息源（Storage Reader）。

use std::collections::HashMap;

use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};
use flare_proto::common::Message;

use crate::domain::{ConflictResolutionPolicy, DevicePresence, DeviceState, MessageSyncResult};

#[derive(Clone, Debug)]
pub struct PresenceUpdate {
    pub user_id: String,
    pub device_id: String,
    pub device_platform: Option<String>,
    pub state: DeviceState,
    pub conflict_resolution: Option<ConflictResolutionPolicy>,
    pub notify_conflict: bool,
    pub conflict_reason: Option<String>,
}

/// Presence 仓储接口
/// 使用 Rust 2024 原生 async fn in traits
#[async_trait::async_trait]
pub trait PresenceRepository: Send + Sync {
    async fn list_devices(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        user_id: &str,
    ) -> Result<Vec<DevicePresence>>;
    async fn update_presence(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        update: PresenceUpdate,
    ) -> Result<()>;
}

/// Message Provider 仓储接口
/// 使用 Rust 2024 原生 async fn in traits
#[async_trait::async_trait]
pub trait MessageProvider: Send + Sync {
    async fn sync_messages(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        since_ts: i64,
        cursor: Option<&str>,
        limit: i32,
    ) -> Result<MessageSyncResult>;

    async fn recent_messages(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_ids: &[String],
        limit_per_session: i32,
        client_cursor: &HashMap<String, i64>,
    ) -> Result<Vec<Message>>;

    /// 基于 seq 的消息同步（可选，用于优化性能）
    ///
    /// # 参数
    /// * `ctx` - Context 上下文
    /// * `conversation_id` - 会话ID
    /// * `after_seq` - 起始 seq（不包含）
    /// * `before_seq` - 结束 seq（可选，不包含）
    /// * `limit` - 返回消息数量限制
    ///
    /// # 返回
    /// * `Ok(MessageSyncResult)` - 消息同步结果，包含消息列表和游标
    ///
    /// # 注意
    /// 如果实现不支持基于 seq 的同步，可以返回 `Err` 或降级到基于时间戳的同步
    async fn sync_messages_by_seq(
        &self,
        _ctx: &flare_im_server_runtime::context::Context,
        _conversation_id: &str,
        _after_seq: i64,
        _before_seq: Option<i64>,
        _limit: i32,
    ) -> Result<MessageSyncResult> {
        // 默认实现：返回错误，提示使用基于时间戳的同步
        Err(ErrorBuilder::new(
            ErrorCode::OperationNotSupported,
            "sync_messages_by_seq not implemented, use sync_messages instead",
        )
        .build_error())
    }
}
