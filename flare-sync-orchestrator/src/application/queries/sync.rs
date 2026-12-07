//! 同步查询的参数与读模型。客户端 Sync 协议与它们的互转在 `interface/grpc/convert/sync.rs`。

use std::collections::HashMap;

use flare_im_core_protocol_grpc_types::Message;
use flare_im_core_protocol_grpc_types::common::Event;

use crate::domain::ports::ConversationVersionChange;
use crate::domain::{ConversationUserSettings, Participant, ParticipantPage, SyncCursor};

use crate::application::commands::sync::{
    ConversationUserSettingsPatch, EnsureConversationCommand, UpdateSyncCursorCommand,
    UserNotificationSettingsPatch,
};

/// 一次同步请求：客户端 Sync 协议里编排层处理的全部用例。
#[derive(Debug, Clone)]
pub enum SyncRequest {
    SingleConversation(SingleConversationQuery),
    MultiConversation(MultiConversationQuery),
    Conversations(ConversationListQuery),
    ConversationDetail(ConversationDetailQuery),
    QueryEvents(EventReplayQuery),
    GetSyncCursor(SyncCursorQuery),
    UpdateSyncCursor(UpdateSyncCursorCommand),
    ConversationUserSettings(ConversationUserSettingsPatch),
    EventStreamAck,
    SyncSnapshot(SnapshotQuery),
    ConversationParticipants(ParticipantsQuery),
    EnsureConversation(EnsureConversationCommand),
    UserNotificationSettings(UserNotificationSettingsPatch),
    GetUserNotificationSettings,
}

/// 与 [`SyncRequest`] 逐项对应的结果。
#[derive(Debug, Clone)]
pub enum SyncReply {
    SingleConversation(ConversationMessagesPage),
    MultiConversation(MultiConversationPage),
    Conversations(ConversationListPage),
    /// 会话详情的编码好的客户端记录；会话服务没给详情时为 `None`。
    ConversationDetail(Option<Vec<u8>>),
    QueryEvents(EventReplayResult),
    GetSyncCursor(SyncCursorResult),
    UpdateSyncCursor(SyncCursorResult),
    ConversationUserSettings(Option<ConversationUserSettings>),
    EventStreamAck,
    SyncSnapshot(SyncSnapshot),
    ConversationParticipants(ParticipantPage),
    EnsureConversation(EnsureConversationResult),
    /// 编码好的用户级通知设置记录（不透明载荷）。
    UserNotificationSettings(Option<Vec<u8>>),
    GetUserNotificationSettings(Option<Vec<u8>>),
}

#[derive(Debug, Clone, Default)]
pub struct SingleConversationQuery {
    pub conversation_id: String,
    pub after_conversation_seq: u64,
    /// 大于 0 时按 seq 向前回溯历史。
    pub before_conversation_seq: u64,
    pub limit: i32,
    pub cursor: String,
}

#[derive(Debug, Clone, Default)]
pub struct MultiConversationQuery {
    pub conversation_ids: Vec<String>,
    pub last_conversation_seq_per_conversation: HashMap<String, u64>,
    pub limit_per_conversation: i32,
}

#[derive(Debug, Clone, Default)]
pub struct ConversationListQuery {
    pub cursor: String,
    pub limit: i32,
    pub include_deleted: bool,
}

#[derive(Debug, Clone, Default)]
pub struct ConversationDetailQuery {
    pub conversation_id: String,
}

/// 事件回放预设。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum EventReplayPreset {
    #[default]
    Unspecified,
    CriticalOnly,
    IncludeAggregatable,
    AllPersisted,
}

#[derive(Debug, Clone, Default)]
pub struct EventReplayQuery {
    pub conversation_id: String,
    pub after_conversation_seq: u64,
    pub before_conversation_seq: u64,
    pub limit: i32,
    pub event_types: Vec<i32>,
    pub include_deleted: bool,
    pub replay_preset: EventReplayPreset,
}

#[derive(Debug, Clone, Default)]
pub struct SyncCursorQuery {
    pub device_id: String,
    pub conversation_id: String,
    /// 客户端已知的会话版本：(会话 ID, 版本)。
    pub known_conversation_versions: Vec<(String, u64)>,
}

#[derive(Debug, Clone, Default)]
pub struct SnapshotQuery {
    pub conversation_ids: Vec<String>,
    pub messages_per_conversation: i32,
    pub include_deleted: bool,
    pub include_conversations: bool,
    pub snapshot_cursor: String,
    pub newest_first: bool,
    pub conversation_page_limit: i32,
}

#[derive(Debug, Clone, Default)]
pub struct ParticipantsQuery {
    pub conversation_id: String,
    pub cursor: String,
    pub limit: i32,
    pub include_removed: bool,
    pub known_participant_version: u64,
}

/// 同步页里的一个 seq 位置。
#[derive(Debug, Clone, PartialEq)]
pub struct SyncItem {
    pub conversation_seq: u64,
    /// 毫秒。
    pub created_at: i64,
    pub payload: SyncItemPayload,
}

// Message is the common payload; boxing it would add an allocation per synced message.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq)]
pub enum SyncItemPayload {
    Message(Message),
    /// 该 seq 的消息对本用户不可见。
    Skip {
        reason: String,
    },
    /// 已提交的 seq 在存储里缺行：占位以保持游标连续。
    Tombstone {
        tombstone_id: String,
        reason: Option<String>,
    },
}

/// 单会话的一页同步条目。
#[derive(Debug, Clone, Default)]
pub struct ConversationMessagesPage {
    pub conversation_id: String,
    pub items: Vec<SyncItem>,
    pub max_conversation_seq: u64,
    pub next_cursor: String,
    pub has_more: bool,
}

#[derive(Debug, Clone, Default)]
pub struct MultiConversationPage {
    pub slices: Vec<ConversationMessagesPage>,
    pub max_conversation_seq_per_conversation: HashMap<String, u64>,
    pub has_more: bool,
}

/// 会话列表里最后一条消息的预览。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MessagePreview {
    pub message_id: String,
    pub sender_id: String,
    pub message_type: i32,
    pub text: String,
    /// 毫秒。
    pub created_at: i64,
}

/// 下发给客户端的会话摘要。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConversationSummaryView {
    pub conversation_id: String,
    /// 会话类型的规范名（`single`、`group`……）。
    pub conversation_type: String,
    pub display_name: String,
    pub avatar_url: String,
    pub last_message: Option<MessagePreview>,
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
    /// 毫秒。
    pub updated_at: i64,
    pub member_count: i32,
    pub channel_id: String,
    pub participant_version: u64,
    pub member_preview: Vec<Participant>,
    pub attributes: HashMap<String, String>,
}

#[derive(Debug, Clone, Default)]
pub struct ConversationListPage {
    pub conversations: Vec<ConversationSummaryView>,
    pub next_cursor: String,
    pub has_more: bool,
}

/// 快照里的一行会话：最新消息窗口与水位，`include_conversations` 时带摘要。
#[derive(Debug, Clone, Default)]
pub struct SnapshotConversationRow {
    pub conversation_id: String,
    pub messages: Vec<Message>,
    pub last_conversation_seq: u64,
    /// 毫秒。
    pub last_message_at: i64,
    pub unread_count: i32,
    pub last_read_seq: u64,
    pub summary: Option<ConversationSummaryView>,
}

#[derive(Debug, Clone, Default)]
pub struct SyncSnapshot {
    pub conversations: Vec<SnapshotConversationRow>,
    pub snapshot_version: u64,
    /// 毫秒。
    pub snapshot_at: i64,
    pub next_cursor: String,
    pub has_more: bool,
}

/// 客户端该怎么恢复同步。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RecoveryHint {
    #[default]
    None,
    RefetchSnapshot,
    ReplayEvents,
    ResyncConversation,
}

/// 随同步结果下发的会话提示。
#[derive(Debug, Clone, Default)]
pub struct SyncHints {
    pub recovery_hint: RecoveryHint,
    pub localization_key: String,
    pub localization_params: HashMap<String, String>,
    pub server_replay_max_conversation_seq: u64,
    /// 版本比客户端已知更新的会话。
    pub conversation_versions: Vec<ConversationVersionChange>,
}

/// 客户端游标落后于服务端可回放范围时的上下文。
#[derive(Debug, Clone, Default)]
pub struct StaleContext {
    pub conversation_id: String,
    pub client_reported_conversation_seq: u64,
    pub server_earliest_available_conversation_seq: u64,
    pub recommended_action: RecoveryHint,
}

/// 一次回放的事件窗口（内联下发）。
#[derive(Debug, Clone, Default)]
pub struct EventWindow {
    pub conversation_id: String,
    pub events: Vec<Event>,
    pub min_conversation_seq: u64,
    pub max_conversation_seq: u64,
    pub has_more: bool,
    pub next_cursor: String,
}

#[derive(Debug, Clone, Default)]
pub struct EventReplayResult {
    pub envelope: EventWindow,
    pub hints: Option<SyncHints>,
    pub stale: Option<StaleContext>,
}

#[derive(Debug, Clone, Default)]
pub struct SyncCursorResult {
    pub cursor: Option<SyncCursor>,
    pub hints: Option<SyncHints>,
}

#[derive(Debug, Clone, Default)]
pub struct EnsureConversationResult {
    pub conversation_id: String,
    pub ok: bool,
    pub error: String,
    pub member_count: u64,
}
