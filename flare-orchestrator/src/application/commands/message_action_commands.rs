//! 消息操作命令：撤回、编辑、删除、已读、反应、置顶、标记及对应 App* DTO。
//!
//! Command 仅表达写路径；读模型由 Storage Reader 提供。

use chrono::{DateTime, Utc};
use flare_im_server_runtime::error::Result;
use serde::{Deserialize, Serialize};

pub const MESSAGE_PIN_SCOPE_CONVERSATION: i32 = 0;
pub const MESSAGE_PIN_SCOPE_SELF: i32 = 1;

pub(crate) fn normalize_message_pin_scope(scope: i32) -> i32 {
    if scope == MESSAGE_PIN_SCOPE_SELF {
        MESSAGE_PIN_SCOPE_SELF
    } else {
        MESSAGE_PIN_SCOPE_CONVERSATION
    }
}

/// 消息操作命令的租户只取调用上下文：缺租户即 `InvalidParameter`，不再按租户 "0" 构造命令
/// （W12-T）。之后的 `handle_event` 也拒绝缺租户的上下文，这里在入口就拒绝。显式的 "0" 照常。
pub(crate) fn tenant_from_ctx(ctx: &flare_im_server_runtime::context::Ctx) -> Result<String> {
    ctx.tenant_id()
        .filter(|tenant_id| !tenant_id.trim().is_empty())
        .map(str::to_string)
        .ok_or_else(|| {
            flare_im_server_runtime::flare_err!(
                flare_im_server_runtime::error::ErrorCode::InvalidParameter,
                "tenant required for a message action"
            )
        })
}

pub(crate) fn operator_id_from_ctx(ctx: &flare_im_server_runtime::context::Ctx) -> String {
    ctx.actor()
        .map(|a| a.actor_id().to_string())
        .or_else(|| ctx.user_id().map(|u| u.to_string()))
        .unwrap_or_default()
}

/// 消息操作命令基类
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MessageOperationCommand {
    /// 目标消息ID
    pub message_id: String,
    /// 操作者ID
    pub operator_id: String,
    /// 操作时间戳
    pub timestamp: DateTime<Utc>,
    /// 租户ID
    pub tenant_id: String,
    /// 会话ID
    pub conversation_id: String,
}

/// 撤回消息命令
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RecallMessageCommand {
    /// 基础命令字段
    #[serde(flatten)]
    pub base: MessageOperationCommand,
    /// 撤回原因（可选）
    pub reason: Option<String>,
    /// 撤回时间限制（秒，可选）
    pub time_limit_seconds: Option<i32>,
    /// 是否允许管理员权限覆盖发送者限制
    pub allow_admin_override: bool,
}

/// 编辑消息命令
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EditMessageCommand {
    /// 基础命令字段
    #[serde(flatten)]
    pub base: MessageOperationCommand,
    /// 编辑后的内容（二进制）
    pub new_content: Vec<u8>,
    /// 编辑原因（可选）
    pub reason: Option<String>,
    /// 是否允许管理员权限覆盖发送者限制
    pub allow_admin_override: bool,
}

/// 删除消息命令
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeleteMessageCommand {
    /// 基础命令字段
    #[serde(flatten)]
    pub base: MessageOperationCommand,
    /// 删除类型（软删除/硬删除）
    pub delete_type: DeleteType,
    /// 删除作用域（用户私有/会话全局）
    pub delete_scope: DeleteScope,
    /// 删除原因（可选）
    pub reason: Option<String>,

    /// 要删除的消息ID列表（批量删除）
    pub message_ids: Vec<String>,
    /// 是否通知其他用户
    pub notify_others: bool,
    /// 目标用户ID（用户私有删除时用于多端同步）
    pub target_user_id: Option<String>,
    /// 是否允许管理员权限覆盖发送者限制
    pub allow_admin_override: bool,
}

/// 删除类型
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DeleteType {
    /// 软删除（仅对当前用户隐藏）
    Soft,
    /// 硬删除（永久删除，仅管理员）
    Hard,
}

/// 删除作用域
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DeleteScope {
    /// 仅操作人账号多端生效
    UserPrivate,
    /// 会话全员生效
    ConversationGlobal,
}

impl DeleteScope {
    pub fn from_proto_value(v: i32) -> Option<Self> {
        match v {
            1 => Some(Self::UserPrivate),
            2 => Some(Self::ConversationGlobal),
            _ => None,
        }
    }

    pub fn to_proto_value(self) -> i32 {
        match self {
            Self::UserPrivate => 1,
            Self::ConversationGlobal => 2,
        }
    }

    pub fn default_for_type(delete_type: DeleteType) -> Self {
        match delete_type {
            DeleteType::Soft => Self::UserPrivate,
            DeleteType::Hard => Self::ConversationGlobal,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadBurnMessageCommand {
    pub tenant_id: String,
    pub conversation_id: String,
    pub message_id: String,
    pub reader_id: String,
    pub read_at: DateTime<Utc>,
    pub burn_after_read_seconds: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BurnDueMessagesCommand {
    pub tenant_id: String,
    pub now: i64,
    pub limit: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HardDeleteBurnedMessagesCommand {
    pub tenant_id: String,
    pub now: i64,
    pub limit: i64,
}

/// 添加反应命令
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AddReactionCommand {
    /// 基础命令字段
    #[serde(flatten)]
    pub base: MessageOperationCommand,
    /// 表情符号
    pub emoji: String,
}

/// 移除反应命令
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoveReactionCommand {
    /// 基础命令字段
    #[serde(flatten)]
    pub base: MessageOperationCommand,
    /// 表情符号
    pub emoji: String,
}

/// 置顶消息命令
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PinMessageCommand {
    /// 基础命令字段
    #[serde(flatten)]
    pub base: MessageOperationCommand,
    /// 置顶作用域
    pub scope: i32,
    /// 置顶原因（可选）
    pub reason: Option<String>,
    /// 置顶到期时间（可选）
    pub expire_at: Option<DateTime<Utc>>,
}

/// 取消置顶消息命令
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UnpinMessageCommand {
    /// 基础命令字段
    #[serde(flatten)]
    pub base: MessageOperationCommand,
    /// 取消置顶作用域
    pub scope: i32,
}

/// 标记消息命令
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarkMessageCommand {
    /// 基础命令字段
    #[serde(flatten)]
    pub base: MessageOperationCommand,
    /// 标记类型（0: Important, 1: Todo, 2: Done, 3: Custom）
    pub mark_type: i32,
}

/// 取消标记消息命令
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UnmarkMessageCommand {
    /// 基础命令字段
    #[serde(flatten)]
    pub base: MessageOperationCommand,
    /// 标记类型（可选，如果为 None 则取消所有标记）
    pub mark_type: Option<i32>,
    /// 用户ID（执行取消标记操作的用户）
    pub user_id: String,
}
