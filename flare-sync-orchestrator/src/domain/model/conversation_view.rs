//! 会话服务读回的会话视图（经 `ConversationSyncPort`）：同步编排读到的字段，
//! 与会话服务的 wire 形状无关；转换在 infrastructure 适配器里。

use std::collections::HashMap;

/// 会话成员（成员预览与成员分页共用）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Participant {
    pub user_id: String,
    pub roles: Vec<String>,
    pub muted: bool,
    pub pinned: bool,
    pub attributes: HashMap<String, String>,
    /// 加入时间，毫秒。
    pub joined_at: i64,
    pub visible_from_seq: i64,
    pub mention_only: bool,
}

/// 会话成员的一页。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ParticipantPage {
    pub conversation_id: String,
    pub participants: Vec<Participant>,
    pub next_cursor: String,
    pub has_more: bool,
    pub participant_version: u64,
    pub member_count: i32,
}

/// 会话 bootstrap 里的一行会话摘要（同步编排用到的字段）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BootstrapConversation {
    pub conversation_id: String,
    /// 会话类型的规范名（`single`、`group`……）。
    pub conversation_type: String,
    pub channel_id: String,
    pub unread_count: u32,
    pub max_conversation_seq: u64,
    pub last_read_seq: u64,
    pub is_muted: bool,
    pub is_mention_only: Option<bool>,
    pub notify_all: Option<bool>,
    pub is_pinned: bool,
    pub is_archived: bool,
    pub user_settings_version: u64,
    pub draft: String,
    pub visible_after_conversation_seq: u64,
    /// 最后更新时间，毫秒。
    pub updated_at: i64,
    pub participant_version: u64,
    pub member_preview: Vec<Participant>,
    pub attributes: HashMap<String, String>,
}

/// 用户的会话 bootstrap：会话摘要与服务端各会话游标。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConversationBootstrap {
    pub conversations: Vec<BootstrapConversation>,
    pub server_cursor_map: HashMap<String, i64>,
}

/// 用户对单个会话的个人设置。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConversationUserSettings {
    pub is_pinned: bool,
    pub is_muted: bool,
    pub is_archived: bool,
    /// 免打扰截止时间，毫秒。
    pub mute_until: Option<i64>,
    pub draft: String,
    pub settings_version: u64,
    pub is_mention_only: bool,
    pub history_cleared_through_seq: Option<u64>,
    pub notify_all: bool,
}

/// 会话详情：同步编排只读会话 ID 做授权，其余原样下发给客户端（不透明载荷）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConversationDetailPayload {
    pub conversation_id: String,
    pub encoded: Vec<u8>,
}
