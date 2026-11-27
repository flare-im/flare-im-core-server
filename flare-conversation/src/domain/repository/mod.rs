use std::collections::HashMap;

use flare_proto::common::Message;

use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};

use crate::domain::model::{
    ConflictResolutionPolicy, Conversation, ConversationBootstrapResult, ConversationParticipant,
    ConversationParticipantsPage, ConversationSummary, ConversationUpdate, DevicePresence,
    DeviceState, MessageSyncResult,
};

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

/// 会话名单归属：会话的成员名单是否由外部名单提供方管理（只读）。
#[async_trait::async_trait]
pub trait ConversationRosterOwnerRepository: Send + Sync {
    /// 命中时返回 `(channel_id, 是否外部业务类型)`。
    async fn external_roster_channel(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        external_business_types: &[String],
        provider_configured: bool,
    ) -> Result<Option<(String, bool)>>;
}

/// Conversation 仓储接口
///
/// 用 `async_trait`：gRPC 处理器对实现泛型持有并跨线程执行，future 必须是 `Send`。
#[async_trait::async_trait]
pub trait ConversationRepository: Send + Sync {
    /// `updated_after_ms > 0` 时只返回 `effective_updated_at` 晚于该时刻的会话
    /// （存储层增量过滤，热启/重连列表同步 O(变化)）；`0` = 全量。
    async fn load_bootstrap(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        client_cursor: &HashMap<String, i64>,
        updated_after_ms: i64,
    ) -> Result<ConversationBootstrapResult>;

    async fn update_cursor(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        sync_seq: i64,
    ) -> Result<()>;

    async fn create_conversation(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation: &Conversation,
    ) -> Result<()>;
    async fn get_conversation(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
    ) -> Result<Option<Conversation>>;
    async fn update_conversation(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        update: &ConversationUpdate,
    ) -> Result<()>;
    async fn delete_conversation(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        hard_delete: bool,
    ) -> Result<()>;
    /// 物理删除会话里 `boundary` 之前的历史（消息、事件、置顶、标记），会话行、成员与
    /// 边界之后的消息原样保留。重复调用幂等。边界语义见 [`HistoryPurgeBoundary`]：
    /// 没有纪元围栏时按服务端时间严格早于 `before` 删除；有纪元围栏时带纪元的消息只看纪元。
    /// 删掉消息时同事务按剩余消息重算成员未读数，并失效这些消息的读侧热缓存。
    ///
    /// [`HistoryPurgeBoundary`]: crate::domain::model::HistoryPurgeBoundary
    async fn purge_history(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        boundary: &crate::domain::model::HistoryPurgeBoundary,
    ) -> Result<crate::domain::model::ConversationHistoryPurge>;
    /// Advance the conversation-wide participant visibility cutoff through `through_seq`, never past
    /// the persisted high-water mark and never backwards. Returns the cutoff now in effect.
    async fn clear_history_for_everyone(
        &self,
        _ctx: &flare_im_server_runtime::context::Context,
        _conversation_id: &str,
        _through_seq: i64,
    ) -> Result<u64> {
        Err(ErrorBuilder::new(
            ErrorCode::ServiceUnavailable,
            "conversation history clear storage is unavailable",
        )
        .build_error())
    }
    async fn manage_participants(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        to_add: &[ConversationParticipant],
        to_remove: &[String],
        role_updates: &[(String, Vec<String>)],
    ) -> Result<Vec<ConversationParticipant>>;

    /// 分页读成员。`scope` 决定读哪些行（见 [`crate::domain::model::ParticipantScope`]）；
    /// `include_removed` 时不按口径过滤。用户态调用者自己须是成员（未退出；隐藏了会话的也算）。
    #[allow(clippy::too_many_arguments)]
    async fn list_conversation_participants(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        cursor: Option<&str>,
        limit: i32,
        include_removed: bool,
        skip_metadata: bool,
        scope: crate::domain::model::ParticipantScope,
    ) -> Result<ConversationParticipantsPage>;

    /// 会话里 `user_ids` 中的成员：有参与者行且未退出。隐藏了会话（从列表删除）的成员也算：
    /// 隐藏只是列表展示，不改变成员关系。主键上的一次查找，不分页，与群规模无关。用户态调用者
    /// 自己须是这个口径下的成员，否则按会话不存在拒绝；受信内部调用不要求。按
    /// `(joined_at, user_id)` 排序，不是成员的 id 不出现。
    async fn find_conversation_members(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        user_ids: &[String],
    ) -> Result<Vec<ConversationParticipant>>;

    /// `user_id` 在席（未隐藏、未退出）的会话里，最后一条消息晚于 `since`、不是他自己发的、且他
    /// 仍有未读的那些，按最后一条消息的时间从新到旧，至多 `limit` 个。「最后一条消息」是他看得到
    /// 的、未撤回也未删除的最新一条；未读数口径与会话摘要（`load_bootstrap`）相同。
    ///
    /// 按用户读、不取调用上下文里的用户：调用方是 Cell 内服务，接口层已核对身份。租户仍只取上下文。
    async fn list_recent_unread_conversations(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        user_id: &str,
        since: chrono::DateTime<chrono::Utc>,
        limit: usize,
    ) -> Result<Vec<crate::domain::model::RecentUnreadConversation>>;

    /// 一条消息被撤回或对全会话删除后，重算还没读到它的成员的物化未读：按剩余的、未撤回未删除的
    /// 他人消息计数，只会变少，重复调用结果相同。超过精确未读阈值的会话本来就不物化未读，跳过。
    async fn retract_message_unread(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        server_msg_id: &str,
    ) -> Result<()>;

    /// 会话成员（未退出；隐藏了会话的也算）的已读水位与历史下限，按 `user_id` 升序，至多
    /// `limit` 行：按主键顺序读到 `limit` 行即停，与群规模无关。调用方传「上限 + 1」判断是否超限。
    /// 不做调用者鉴权，调用方先核对调用者是成员。
    async fn list_member_read_positions(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        limit: usize,
    ) -> Result<Vec<crate::domain::model::MemberReadPosition>>;

    /// 会话里 `server_msg_ids` 中存在的消息的 seq、发送者与状态（按服务端 ID 的索引查找，
    /// O(ids)）；不属于该会话的 ID 不出现。不做调用者鉴权。
    async fn find_receipt_messages(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        server_msg_ids: &[String],
    ) -> Result<Vec<crate::domain::model::ReceiptMessage>>;

    async fn search_conversations(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        filters: &[crate::domain::model::ConversationFilter],
        sort: &[crate::domain::model::ConversationSort],
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<ConversationSummary>, usize)>;

    async fn mark_as_read(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        seq: i64,
    ) -> Result<()>;

    async fn update_user_settings(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        patch: &crate::domain::model::UpdateConversationUserSettingsPatch,
    ) -> Result<crate::domain::model::ConversationUserSettings>;

    /// 应用新消息事件：推进会话最大 seq，并为非发送者增量维护 unread_count。
    async fn apply_message_event(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        sender_id: &str,
        seq: i64,
        status: i32,
    ) -> Result<()>;

    async fn get_unread_count(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
    ) -> Result<i32>;
}

/// 用户级通知设置与会话通知订阅者的存储。租户一律只取上下文；用户由调用方给出（用户态调用是
/// 调用者本人，服务态调用是请求里的用户，身份在接口层核对）。
#[async_trait::async_trait]
pub trait NotificationSettingsRepository: Send + Sync {
    /// 一个用户存过的设置；从没存过时 `None`。
    async fn get_user_notification_settings(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        user_id: &str,
    ) -> Result<Option<crate::domain::model::UserNotificationSettings>>;

    /// 一批用户里存过设置的那些（没存过的不返回，由调用方补默认值）。
    async fn batch_get_user_notification_settings(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        user_ids: &[String],
    ) -> Result<Vec<(String, crate::domain::model::UserNotificationSettings)>>;

    /// 按补丁写入，返回写入后的设置（版本加一）。从没存过的用户以默认值为底插入。
    /// `base_settings_version` 非 0 时必须等于当前版本（没存过的用户当前版本是 0），否则整次写入
    /// 不生效并返回冲突。
    async fn update_user_notification_settings(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        user_id: &str,
        patch: &crate::domain::model::UserNotificationSettingsPatch,
    ) -> Result<crate::domain::model::UserNotificationSettings>;

    /// 会话里开启了「全部消息通知」、仍在席（未退出、未删除会话）、没有设免打扰或仅 @我 的成员，
    /// 按 user_id 升序，只要严格大于 `after_user_id` 的，至多 `limit` 个。
    async fn list_notification_subscribers(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        after_user_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<String>>;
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

/// 管理员只读仓储：每个方法显式接收租户（来自已验证的 Staff 上下文），不读调用上下文，
/// 也不做成员资格校验。会话不属于该租户时与不存在同样处理（`None`）。
///
/// 用 `async_trait`：gRPC 处理器对实现泛型持有并跨线程执行，future 必须是 `Send`。
#[async_trait::async_trait]
pub trait ConversationAdminRepository: Send + Sync {
    /// 按 `(updated_at, conversation_id)` 倒序分页；`cursor` 为上一页返回的不透明游标。
    async fn admin_list_conversations(
        &self,
        tenant_id: &str,
        cursor: Option<&str>,
        limit: i64,
        include_deleted: bool,
    ) -> Result<crate::domain::model::AdminConversationPage>;

    async fn admin_get_conversation(
        &self,
        tenant_id: &str,
        conversation_id: &str,
    ) -> Result<Option<crate::domain::model::AdminConversation>>;

    /// 会话不属于该租户时返回 `None`。
    async fn admin_list_participants(
        &self,
        tenant_id: &str,
        conversation_id: &str,
        cursor: Option<&str>,
        limit: i32,
        include_removed: bool,
    ) -> Result<Option<ConversationParticipantsPage>>;
}
