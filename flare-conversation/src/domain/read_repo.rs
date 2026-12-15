//! 会话读仓储：查询侧只依赖这里的 trait。

use std::collections::HashMap;

use flare_im_server_runtime::error::Result;

use crate::domain::{
    Conversation, ConversationBootstrapResult, ConversationParticipant,
    ConversationParticipantsPage, ConversationSummary,
};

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

/// 会话读仓储
///
/// 用 `async_trait`：gRPC 处理器对实现泛型持有并跨线程执行，future 必须是 `Send`。
#[async_trait::async_trait]
pub trait ConversationReadRepository: Send + Sync {
    /// `updated_after_ms > 0` 时只返回 `effective_updated_at` 晚于该时刻的会话
    /// （存储层增量过滤，热启/重连列表同步 O(变化)）；`0` = 全量。
    async fn load_bootstrap(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        client_cursor: &HashMap<String, i64>,
        updated_after_ms: i64,
    ) -> Result<ConversationBootstrapResult>;

    async fn get_conversation(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
    ) -> Result<Option<Conversation>>;

    /// 分页读成员。`scope` 决定读哪些行（见 [`crate::domain::ParticipantScope`]）；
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
        scope: crate::domain::ParticipantScope,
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
    /// 按用户读、不取调用上下文里的用户：调用方是 Cell 内服务，接口层已核对身份。应用仍只取上下文。
    async fn list_recent_unread_conversations(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        user_id: &str,
        since: chrono::DateTime<chrono::Utc>,
        limit: usize,
    ) -> Result<Vec<crate::domain::RecentUnreadConversation>>;

    /// 会话成员（未退出；隐藏了会话的也算）的已读水位与历史下限，按 `user_id` 升序，至多
    /// `limit` 行：按主键顺序读到 `limit` 行即停，与群规模无关。调用方传「上限 + 1」判断是否超限。
    /// 不做调用者鉴权，调用方先核对调用者是成员。
    async fn list_member_read_positions(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        limit: usize,
    ) -> Result<Vec<crate::domain::MemberReadPosition>>;

    /// 会话里 `server_msg_ids` 中存在的消息的 seq、发送者与状态（按服务端 ID 的索引查找，
    /// O(ids)）；只返回当前用户历史范围内、未隐藏的消息。
    async fn find_receipt_messages(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        server_msg_ids: &[String],
    ) -> Result<Vec<crate::domain::ReceiptMessage>>;

    /// One statement for counts and a bounded keyset page. A zero limit requests
    /// counts only, without any identities or cursors.
    async fn reader_page(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        message: &crate::domain::ReceiptMessage,
        state: crate::domain::ReaderState,
        cursor: &str,
        limit: usize,
    ) -> Result<crate::domain::MessageReaderPage>;

    async fn search_conversations(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        filters: &[crate::domain::ConversationFilter],
        sort: &[crate::domain::ConversationSort],
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<ConversationSummary>, usize)>;

    async fn get_unread_count(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
    ) -> Result<i32>;
}

/// 用户级通知设置与会话通知订阅者的读取。应用一律只取上下文；用户由调用方给出（用户态调用是
/// 调用者本人，服务态调用是请求里的用户，身份在接口层核对）。
#[async_trait::async_trait]
pub trait NotificationSettingsReadRepository: Send + Sync {
    /// 一个用户存过的设置；从没存过时 `None`。
    async fn get_user_notification_settings(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        user_id: &str,
    ) -> Result<Option<crate::domain::UserNotificationSettings>>;

    /// 一批用户里存过设置的那些（没存过的不返回，由调用方补默认值）。
    async fn batch_get_user_notification_settings(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        user_ids: &[String],
    ) -> Result<Vec<(String, crate::domain::UserNotificationSettings)>>;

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

/// 管理员只读仓储：每个方法显式接收应用（来自已验证的 Staff 上下文），不读调用上下文，
/// 也不做成员资格校验。会话不属于该应用时与不存在同样处理（`None`）。
///
/// 用 `async_trait`：gRPC 处理器对实现泛型持有并跨线程执行，future 必须是 `Send`。
#[async_trait::async_trait]
pub trait ConversationAdminRepository: Send + Sync {
    /// 按 `(updated_at, conversation_id)` 倒序分页；`cursor` 为上一页返回的不透明游标。
    async fn admin_list_conversations(
        &self,
        app_id: &str,
        cursor: Option<&str>,
        limit: i64,
        include_deleted: bool,
    ) -> Result<crate::domain::AdminConversationPage>;

    async fn admin_get_conversation(
        &self,
        app_id: &str,
        conversation_id: &str,
    ) -> Result<Option<crate::domain::AdminConversation>>;

    /// 会话不属于该应用时返回 `None`。
    async fn admin_list_participants(
        &self,
        app_id: &str,
        conversation_id: &str,
        cursor: Option<&str>,
        limit: i32,
        include_removed: bool,
    ) -> Result<Option<ConversationParticipantsPage>>;
}
