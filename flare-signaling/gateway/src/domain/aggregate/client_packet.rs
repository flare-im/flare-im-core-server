//! DATA 通道上行包与网关生成的轻量信令帧（领域形状）。
//!
//! 网关透传、不解释内容的部分在这里是不透明载荷（已编码的 `Vec<u8>`）；网关要看的部分
//! （同步种类、typing 的发送方与会话）拆成字段。上行 `DataPacket` → [`ClientPacket`] 在 interface，
//! 下行帧与下游请求的编解码在 infrastructure。

/// 上行 DATA 包。
#[derive(Debug, Clone)]
pub enum ClientPacket {
    /// 同步请求：网关只看种类（限流、日志、设置变更信号），请求本身原样转发。
    Sync(SyncRequest),
    /// 业务自定义数据：已编码的业务载荷，原样转给路由。
    UserCustom(Vec<u8>),
    /// 轻量信令（typing / presence / 自定义）。
    RealtimeControl(RealtimeControl),
    /// 能力声明：DATA 通道上不处理。
    Capability,
}

/// 同步请求：`body` 是已编码的同步请求，网关不解析。
#[derive(Debug, Clone)]
pub struct SyncRequest {
    pub kind: SyncKind,
    pub body: Vec<u8>,
}

/// 同步请求的种类。只有会触发多端设置收敛的写入带字段。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncKind {
    SingleConversation,
    MultiConversation,
    ConversationsIncremental,
    ConversationsAll,
    ConversationDetail,
    QueryEvents,
    GetSyncCursor,
    UpdateSyncCursor,
    EventStreamAck,
    SyncSnapshot,
    ConversationMaxSeq,
    Conversations,
    ConversationParticipants,
    /// 会话个人设置读写；`changes_notify_all` 表示这次写入改了 `notify_all`。
    ConversationUserSettings {
        conversation_id: String,
        changes_notify_all: bool,
    },
    EnsureConversation,
    UserNotificationSettings,
    GetUserNotificationSettings,
    /// 请求没带载荷：原样交给下游判定。
    Unspecified,
}

impl SyncKind {
    /// 日志用的种类名。
    pub fn name(&self) -> &'static str {
        match self {
            Self::SingleConversation => "single_conversation",
            Self::MultiConversation => "multi_conversation",
            Self::ConversationsIncremental => "conversations_incremental",
            Self::ConversationsAll => "conversations_all",
            Self::ConversationDetail => "conversation_detail",
            Self::QueryEvents => "query_events",
            Self::GetSyncCursor => "get_sync_cursor",
            Self::UpdateSyncCursor => "update_sync_cursor",
            Self::EventStreamAck => "event_stream_ack",
            Self::SyncSnapshot => "sync_snapshot",
            Self::ConversationMaxSeq => "conversation_max_seq",
            Self::Conversations => "conversations",
            Self::ConversationParticipants => "conversation_participants",
            Self::ConversationUserSettings { .. } => "conversation_user_settings",
            Self::EnsureConversation => "ensure_conversation",
            Self::UserNotificationSettings => "user_notification_settings",
            Self::GetUserNotificationSettings => "get_user_notification_settings",
            Self::Unspecified => "none",
        }
    }

    /// 计入拉取限流的种类（游标读写、事件流确认、确保会话不计）。
    pub fn is_pull(&self) -> bool {
        matches!(
            self,
            Self::SingleConversation
                | Self::MultiConversation
                | Self::ConversationsIncremental
                | Self::ConversationsAll
                | Self::ConversationDetail
                | Self::QueryEvents
                | Self::SyncSnapshot
                | Self::ConversationMaxSeq
                | Self::Conversations
                | Self::ConversationParticipants
                | Self::ConversationUserSettings { .. }
                | Self::UserNotificationSettings
                | Self::GetUserNotificationSettings
        )
    }

    /// 改了需要多端收敛的设置的写入：用户级通知设置，或改了 `notify_all` 的会话个人设置。
    /// 其余请求——包括只改置顶、草稿、归档的会话设置——不发信号。
    pub fn settings_scope(&self) -> Option<SettingsScope> {
        match self {
            Self::UserNotificationSettings => Some(SettingsScope::User),
            Self::ConversationUserSettings {
                conversation_id,
                changes_notify_all: true,
            } => Some(SettingsScope::Conversation(conversation_id.clone())),
            _ => None,
        }
    }
}

/// 设置变更的范围。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SettingsScope {
    User,
    Conversation(String),
}

/// 下游写入设置后的结果（由同步端口从应答里取出）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SettingsWritten {
    User { version: u64 },
    Conversation { version: u64, notify_all: bool },
}

/// 同步请求转发的结果。
#[derive(Debug, Clone)]
pub struct SyncForwarded {
    /// 回给发起连接的 DATA 载荷（已编码）。
    pub reply: Vec<u8>,
    /// 这次请求写成了设置时带回新版本。
    pub settings_written: Option<SettingsWritten>,
}

/// 告诉该用户其余在线连接去重读设置的信号。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettingsChanged {
    pub scope: SettingsScope,
    pub settings_version: u64,
    pub notify_all: bool,
}

impl SettingsChanged {
    /// 由写入结果组出信号：结果与请求范围不对应时不发。
    pub fn from_write(scope: SettingsScope, written: &SettingsWritten) -> Option<Self> {
        let (settings_version, notify_all) = match (&scope, written) {
            (SettingsScope::User, SettingsWritten::User { version }) => (*version, false),
            (
                SettingsScope::Conversation(_),
                SettingsWritten::Conversation {
                    version,
                    notify_all,
                },
            ) => (*version, *notify_all),
            _ => return None,
        };
        Some(Self {
            scope,
            settings_version,
            notify_all,
        })
    }
}

/// 上行轻量信令。`raw` 是整个上行 DATA 包的编码，原样直转时用它。
#[derive(Debug, Clone)]
pub struct RealtimeControl {
    pub conversation_id: Option<String>,
    pub kind: RealtimeKind,
    pub raw: Vec<u8>,
}

impl RealtimeControl {
    /// 会话 ID：优先包上的 `conversation_id`，回退 typing 内层的会话。
    pub fn conversation_id(&self) -> String {
        if let Some(conversation_id) = self
            .conversation_id
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty())
        {
            return conversation_id.to_string();
        }
        match &self.kind {
            RealtimeKind::Typing {
                conversation_id, ..
            } => conversation_id.trim().to_string(),
            _ => String::new(),
        }
    }
}

/// 轻量信令的种类：网关只解释 typing，其余原样直转。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RealtimeKind {
    Typing {
        conversation_id: String,
        user_id: String,
        typing: bool,
    },
    /// 聚合包只能由网关生成；客户端发上来的一律丢弃。
    TypingAggregate,
    /// presence / 自定义 / 空载荷：不解释，原样直转。
    Opaque,
}

/// 网关生成、要编码后下发的轻量信令帧。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RealtimeFrame {
    TypingAggregate(TypingAggregate),
    /// 用户收件箱上的设置变更信号。
    SettingsChanged {
        inbox: String,
        signal: SettingsChanged,
    },
}

/// 「N 人正在输入」聚合：采样的输入者与总数。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypingAggregate {
    pub conversation_id: String,
    pub typing_user_ids: Vec<String>,
    pub typing_count: u32,
    pub occurred_at_ms: i64,
}
