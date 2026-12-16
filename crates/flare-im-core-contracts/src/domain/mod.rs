//! 跨服务领域契约（Gateway ↔ Orchestrator、Online、Route、Hook 等）
//!
//! **不要删除**：`MessageCommandHandler` / `SyncQueryHandler` 与 `ConnectionEvent` 等被多个 workspace crate 直接依赖；
//! 若迁入 `flare-im-server-runtime` 会把 IM 语义绑进通用库，反而污染分层。Orchestrator 内部另有应用层 `SendMessageCommand`，勿混淆。

use crate::Ctx;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[macro_use]
mod wire_enum;
pub mod app;
pub mod device_handoff;
pub mod push_policy;
pub mod push_task;
pub use app::{AppCoreQuota, AppQuota, AppRuntimeSnapshot, AppStatus, is_valid_app_id};

pub type ConversationId = String;
pub type UserId = String;
pub mod push_binding;
pub type MessageId = String;
pub type ClientMessageId = String;
pub type Seq = u64;
pub type DeviceId = String;
pub type ConnectionId = String;
pub type GatewayId = String;

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DevicePushToken {
    pub app_id: String,
    pub user_id: String,
    pub device_id: String,
    pub platform: String,
    pub provider: String,
    pub token: String,
    /// Conditional binding identity; only a matching generation can be invalidated.
    pub registration_id: String,
    pub registered_at_ms: i64,
    /// iOS 的 bundle id 或 Android 的 applicationId。APNs 用它作 topic。
    #[serde(default)]
    pub app_bundle: String,
    /// 只用于 APNs：`sandbox` 或 `production`，空按生产环境。
    #[serde(default)]
    pub environment: String,
    /// BCP 47 语言标签。
    #[serde(default)]
    pub locale: String,
    /// IANA 时区。
    #[serde(default)]
    pub time_zone: String,
    #[serde(default)]
    pub app_version: String,
    /// 已排序、去重。空表不写出：登记脚本经 cjson 重新编码记录，空数组会变成 `{}`，
    /// 读回时就不是数组了。
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub capabilities: Vec<String>,
    /// 设备最近一次核对这条绑定的时间（Redis 的毫秒时间）。0 表示登记之后还没核对过。
    #[serde(default)]
    pub last_seen_ms: i64,
    /// 登记时已验证的身份会话 ID（UUID）；身份会话被吊销时按它吊销。空表示登记时没有身份会话。
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub identity_session_id: String,
}

impl std::fmt::Debug for DevicePushToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DevicePushToken")
            .field("provider", &self.provider)
            .field("token", &"[REDACTED]")
            .finish_non_exhaustive()
    }
}

impl DevicePushToken {
    pub fn usable_for_provider(&self, provider: &str) -> bool {
        !self.token.trim().is_empty()
            && self.provider.trim().eq_ignore_ascii_case(provider)
            && !self.device_id.trim().is_empty()
            && !self.user_id.trim().is_empty()
            && !self.app_id.trim().is_empty()
            && !self.registration_id.is_empty()
            && self.registered_at_ms > 0
    }

    /// 最近一次活跃：设备最近核对绑定的时间，没核对过就是登记时间。
    pub fn last_active_ms(&self) -> i64 {
        push_binding::push_binding_last_active_ms(self.registered_at_ms, self.last_seen_ms)
    }
}

pub fn device_push_token_registry_key(prefix: &str, app_id: &str, user_id: &str) -> String {
    format!(
        "{}:tokens:{}",
        prefix.trim_end_matches(':'),
        push_binding::binding_hash(&[app_id, user_id])
    )
}

pub fn device_push_token_registry_field(provider: &str, device_id: &str) -> String {
    format!(
        "{}:{}",
        provider.trim().to_ascii_lowercase(),
        device_id.trim()
    )
}

/// 连接事件占位（signaling/online 等使用）
#[derive(Debug, Clone)]
pub struct ConnectionEvent {
    pub user_id: String,
    pub device_id: Option<String>,
    pub state: String,
}

/// 事件元数据占位（与 signaling/online 等使用处对齐）
#[derive(Debug, Clone, Default)]
pub struct EventMeta {
    pub request_id: Option<String>,
    pub trace_id: Option<String>,
    pub app_id: Option<String>,
    pub operator_id: Option<String>,
    pub occurred_at_ms: Option<i64>,
}

/// 发送消息命令（供 Gateway 长连接上行 → Orchestrator 的场景）
#[derive(Debug, Clone)]
pub struct SendMessageCommand {
    pub conversation_id: ConversationId,
    pub client_msg_id: ClientMessageId,
    pub sender_id: UserId,
    pub message_type: i32,
    pub content: Vec<u8>,
    pub receiver_id: Option<String>,
    pub extra: HashMap<String, String>,
}

/// 发送消息 ACK 结果
#[derive(Debug, Clone)]
pub struct SendAckResult {
    pub success: bool,
    pub server_msg_id: Option<String>,
    pub seq: Option<u64>,
    pub error_code: Option<i32>,
    pub error_message: Option<String>,
}

/// 删除类型
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeleteType {
    Soft,
    Hard,
}

/// 标记类型
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarkType {
    Important,
    Todo,
    Done,
    Custom,
}

/// Reaction 动作
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReactionAction {
    Add,
    Remove,
}

/// 消息命令（操作事件统一入口）
#[derive(Debug, Clone)]
pub enum MessageCommand {
    Send(SendMessageCommand),
    Recall {
        conversation_id: ConversationId,
        server_msg_id: MessageId,
        operator_id: UserId,
        reason: Option<String>,
        request_id: Option<String>,
    },
    Edit {
        conversation_id: ConversationId,
        server_msg_id: MessageId,
        operator_id: UserId,
        new_content: Vec<u8>,
        request_id: Option<String>,
    },
    Delete {
        conversation_id: ConversationId,
        server_msg_id: MessageId,
        operator_id: UserId,
        delete_type: DeleteType,
        request_id: Option<String>,
    },
    ReadReceipt {
        conversation_id: ConversationId,
        user_id: UserId,
        read_seq: Option<i64>,
        message_ids: Option<Vec<String>>,
        request_id: Option<String>,
    },
    Reaction {
        conversation_id: ConversationId,
        server_msg_id: MessageId,
        user_id: UserId,
        emoji: String,
        action: ReactionAction,
        request_id: Option<String>,
    },
    Pin {
        conversation_id: ConversationId,
        server_msg_id: MessageId,
        pinned_by: UserId,
        request_id: Option<String>,
    },
    Unpin {
        conversation_id: ConversationId,
        server_msg_id: MessageId,
        request_id: Option<String>,
    },
    Mark {
        conversation_id: ConversationId,
        server_msg_id: MessageId,
        user_id: UserId,
        mark_type: MarkType,
        request_id: Option<String>,
    },
    Unmark {
        conversation_id: ConversationId,
        server_msg_id: MessageId,
        user_id: UserId,
        mark_type: MarkType,
        request_id: Option<String>,
    },
}

/// 操作结果
#[derive(Debug, Clone)]
pub struct OperationResult {
    pub request_id: Option<String>,
    pub success: bool,
    pub error_code: Option<i32>,
    pub error_message: Option<String>,
}

/// 消息命令处理 trait（Gateway 通过此 trait 走本地编排器发消息/操作）
pub trait MessageCommandHandler: Send + Sync {
    async fn handle_send_message(
        &self,
        ctx: &Ctx,
        cmd: &SendMessageCommand,
    ) -> flare_im_server_runtime::base::error::Result<SendAckResult>;

    async fn handle_message_operation(
        &self,
        ctx: &Ctx,
        cmd: &MessageCommand,
    ) -> flare_im_server_runtime::base::error::Result<Option<OperationResult>>;
}

/// 同步查询结果
#[derive(Debug, Clone, Default)]
pub struct SyncResult {
    pub events: Vec<Vec<u8>>,
    pub max_seq: u64,
    pub has_more: bool,
    pub next_cursor: Option<String>,
    pub window_id: Option<String>,
}

/// 多设备同步结果中的单会话切片
#[derive(Debug, Clone, Default)]
pub struct ConversationSyncSlice {
    pub conversation_id: String,
    pub events: Vec<Vec<u8>>,
    pub max_seq: u64,
    pub next_cursor: Option<String>,
    pub has_more: bool,
}

/// 多设备同步结果
#[derive(Debug, Clone, Default)]
pub struct MultiDeviceSyncResult {
    pub slices: Vec<ConversationSyncSlice>,
    pub max_seq_per_conversation: HashMap<String, u64>,
    pub has_more: bool,
}

/// 同步查询处理 trait（Gateway 通过此 trait 走本地查询服务做会话同步）
pub trait SyncQueryHandler: Send + Sync {
    async fn handle_sync_conversation(
        &self,
        ctx: &Ctx,
        conversation_id: &ConversationId,
        last_seq: u64,
        cursor: Option<&str>,
        limit: i32,
        device_id: Option<&DeviceId>,
    ) -> flare_im_server_runtime::base::error::Result<SyncResult>;

    async fn handle_multi_device_sync(
        &self,
        ctx: &Ctx,
        user_id: &UserId,
        device_id: &DeviceId,
        conversation_ids: &[ConversationId],
        last_seq_per_conversation: &HashMap<String, u64>,
        limit: i32,
    ) -> flare_im_server_runtime::base::error::Result<MultiDeviceSyncResult>;
}
