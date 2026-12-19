//! 会话写仓储：命令侧写入与写后回读之外的状态变更。

use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};

use crate::domain::{Conversation, ConversationParticipant, ConversationUpdate};

/// 会话写仓储
///
/// 用 `async_trait`：gRPC 处理器对实现泛型持有并跨线程执行，future 必须是 `Send`。
#[async_trait::async_trait]
pub trait ConversationWriteRepository: Send + Sync {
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
    /// [`HistoryPurgeBoundary`]: crate::domain::HistoryPurgeBoundary
    async fn purge_history(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        boundary: &crate::domain::HistoryPurgeBoundary,
    ) -> Result<crate::domain::ConversationHistoryPurge>;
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

    /// 一条消息被撤回或对全会话删除后，重算还没读到它的成员的物化未读：按剩余的、未撤回未删除的
    /// 他人消息计数，只会变少，重复调用结果相同。超过精确未读阈值的会话本来就不物化未读，跳过。
    async fn retract_message_unread(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        server_msg_id: &str,
    ) -> Result<()>;

    async fn mark_as_read(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        seq: i64,
    ) -> Result<()>;

    async fn update_user_settings(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        patch: &crate::domain::UpdateConversationUserSettingsPatch,
    ) -> Result<crate::domain::ConversationUserSettings>;

    /// 首次应用服务端消息时，原子推进会话最大 seq 并维护未读。
    async fn apply_message_event(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        server_msg_id: &str,
        sender_id: &str,
        seq: i64,
        status: i32,
    ) -> Result<()>;
}

/// 用户级通知设置的写入。应用一律只取上下文；用户由调用方给出（用户态调用是调用者本人，服务态
/// 调用是请求里的用户，身份在接口层核对）。
#[async_trait::async_trait]
pub trait NotificationSettingsWriteRepository: Send + Sync {
    /// 按补丁写入，返回写入后的设置（版本加一）。从没存过的用户以默认值为底插入。
    /// `base_settings_version` 非 0 时必须等于当前版本（没存过的用户当前版本是 0），否则整次写入
    /// 不生效并返回冲突。
    async fn update_user_notification_settings(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        user_id: &str,
        patch: &crate::domain::UserNotificationSettingsPatch,
    ) -> Result<crate::domain::UserNotificationSettings>;
}
