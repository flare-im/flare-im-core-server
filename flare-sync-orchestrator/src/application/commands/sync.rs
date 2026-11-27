//! 同步协议里的写命令：游标、会话个人设置、用户通知设置、显式建群。

use crate::domain::model::SyncCursor;

/// 上报本设备的同步游标；服务端按单调高水位合并。
#[derive(Debug, Clone, Default)]
pub struct UpdateSyncCursorCommand {
    pub cursor: Option<SyncCursor>,
}

/// 会话个人设置补丁：`None` 表示不修改。
#[derive(Debug, Clone, Default)]
pub struct ConversationUserSettingsPatch {
    pub conversation_id: String,
    pub is_pinned: Option<bool>,
    pub is_muted: Option<bool>,
    pub is_archived: Option<bool>,
    pub draft: Option<String>,
    pub base_settings_version: u64,
    pub clear_history_through_seq: Option<u64>,
    pub notify_all: Option<bool>,
}

/// 用户级通知设置补丁：编排层不解释内容，`encoded` 原样转给会话服务。
#[derive(Debug, Clone, Default)]
pub struct UserNotificationSettingsPatch {
    pub base_settings_version: u64,
    pub encoded: Vec<u8>,
}

/// 显式建群：成员表一次交给服务端（幂等）。
#[derive(Debug, Clone, Default)]
pub struct EnsureConversationCommand {
    pub conversation_id: String,
    /// `ConversationType` 的取值。
    pub conversation_type: i32,
    pub business_type: String,
    pub channel_id: String,
    pub member_ids: Vec<String>,
}
