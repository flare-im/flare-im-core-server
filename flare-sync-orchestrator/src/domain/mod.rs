//! 同步编排领域层：同步意图、关键事件分级、游标单调性、序号水位与不丢同步约束。
//!
//! 不包含 gRPC 或下游 HTTP/RPC 细节；对外依赖通过 `domain::ports` 端口注入。
//! 本文件放会话视图、同步游标与同步意图；无 IO 的规则在 `aggregate`。

use std::collections::HashMap;

pub mod aggregate;
pub mod ports;

// 会话服务读回的会话视图（经 `ConversationSyncPort`）：同步编排读到的字段，
// 与会话服务的 wire 形状无关；转换在 infrastructure 适配器里。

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
    pub archived: bool,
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

// ---- 同步游标 ----

// 单设备在某会话上的同步游标（L1 游标缓存的领域形态）。

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SyncCursor {
    pub device_id: String,
    pub conversation_id: String,
    pub last_conversation_seq: u64,
    /// 最近一次同步时间，毫秒。
    pub last_sync_at: i64,
    pub last_read_seq: u64,
    pub last_message_seq: u64,
}

// ---- 同步意图 ----

/// 客户端同步意图（对应工业界「初始化 / 离线追赶 / 增量」三阶段，由调用方在元数据中声明或隐含在参数里）。
///
/// - **初始化**：`SYNC_KIND_SYNC_SNAPSHOT`（或会话列表类 kind）+ 可选分页 `snapshot_cursor`。
/// - **离线追赶**：`SYNC_KIND_QUERY_EVENTS` 在本地 `after_seq` 与服务器 `max_seq` 之间补齐关键事件。
/// - **增量**：长连接实时 + 周期性 `QUERY_EVENTS` / `CONVERSATION_MAX_SEQ` 校验水位。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncIntent {
    /// 冷启动或换设备：快照为主，事件为辅。
    InitialBootstrap,
    /// 断线重连、App 从后台恢复：事件回放补齐状态机。
    OfflineCatchUp,
    /// 已在线：小窗口校验或补偿。
    Incremental,
}

impl SyncIntent {
    /// 根据是否携带会话内事件游标推断意图（启发式，供日志与限流策略使用）。
    pub fn from_event_anchor(after_seq: i64, max_seq_hint: Option<i64>) -> Self {
        match (after_seq, max_seq_hint) {
            (0, _) => Self::InitialBootstrap,
            (n, Some(m)) if m > n + 1 => Self::OfflineCatchUp,
            _ => Self::Incremental,
        }
    }
}
