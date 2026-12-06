use std::sync::Arc;

use flare_im_server_runtime::context::Context;

use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result, require_user_id};
use tracing::debug;

use crate::application::policy::settings_owner;
use crate::application::queries::ConversationBootstrapOutput;
use crate::application::queries::{
    ConversationBootstrapQuery, GetConversationDetailQuery, ListConversationsQuery,
    SearchConversationsQuery, SyncMessagesQuery,
};
use crate::domain::ConversationDomainConfig;
use crate::domain::ports::{MessageProvider, PresenceRepository, RosterPolicy};
use crate::domain::read_repo::{
    ConversationReadRepository, ConversationRosterOwnerRepository,
    NotificationSettingsReadRepository,
};

mod admin;
mod conversations;
mod members;
mod roster;

pub use admin::ConversationAdminQueryHandler;
/// 会话查询处理器：只持读仓储与只读用到的端口（在线设备列表、消息源）。
pub struct ConversationQueryHandler<CR, PR, MP> {
    conversation_repo: Arc<CR>,
    presence_repo: Arc<PR>,
    message_provider: Option<Arc<MP>>,
    config: ConversationDomainConfig,
    /// 名册策略服务；没有时名单受管的群一律不给名单（fail closed）。
    roster_policy: Option<Arc<dyn RosterPolicy>>,
    /// 名单由业务系统管理的会话 business_type（`FLARE_CORE_EXTERNAL_ROSTER_BUSINESS_TYPES`）。
    external_roster_business_types: Vec<String>,
}

impl<CR, PR, MP> ConversationQueryHandler<CR, PR, MP>
where
    CR: ConversationReadRepository
        + NotificationSettingsReadRepository
        + ConversationRosterOwnerRepository,
    PR: PresenceRepository,
    MP: MessageProvider,
{
    pub fn new(
        conversation_repo: Arc<CR>,
        presence_repo: Arc<PR>,
        message_provider: Option<Arc<MP>>,
        config: ConversationDomainConfig,
    ) -> Self {
        Self {
            conversation_repo,
            presence_repo,
            message_provider,
            config,
            roster_policy: None,
            external_roster_business_types: Vec::new(),
        }
    }

    /// 名册策略服务与名单由业务系统管理的会话 business_type。
    pub fn with_roster_policy(
        mut self,
        policy: Arc<dyn RosterPolicy>,
        external_business_types: Vec<String>,
    ) -> Self {
        self.roster_policy = Some(policy);
        self.external_roster_business_types = external_business_types;
        self
    }

    /// 处理列出会话查询
    pub async fn handle_list_conversations(
        &self,
        ctx: &Context,
        query: ListConversationsQuery,
    ) -> Result<(
        Vec<crate::domain::ConversationSummary>,
        Option<String>,
        bool,
    )> {
        let user_id = require_user_id(ctx)?;

        debug!(
            user_id = %user_id,
            cursor = ?query.cursor,
            limit = query.limit,
            "Handling list sessions query"
        );

        let limit = if query.limit > 0 { query.limit } else { 20 };
        let (mut summaries, next_cursor, has_more) = self
            .list_conversations(ctx, query.cursor.as_deref(), limit)
            .await?;
        self.protect_member_previews(ctx, &mut summaries).await;
        Ok((summaries, next_cursor, has_more))
    }

    /// 单会话详情：必须已认证，且当前用户须为参与者（非成员与不存在统一返回 NOT_FOUND 语义错误码由 gRPC 层映射）。
    pub async fn handle_get_conversation_detail(
        &self,
        ctx: &Context,
        query: GetConversationDetailQuery,
    ) -> Result<crate::domain::Conversation> {
        let user_id = require_user_id(ctx)?;
        if query.conversation_id.trim().is_empty() {
            return Err(ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                "conversation_id is required",
            )
            .build_error());
        }

        let Some(conv) = self
            .get_conversation(ctx, query.conversation_id.trim())
            .await?
        else {
            return Err(
                ErrorBuilder::new(ErrorCode::MessageNotFound, "conversation not found")
                    .build_error(),
            );
        };

        let member = conv.participants.iter().any(|p| p.user_id == user_id);
        if !member {
            return Err(
                ErrorBuilder::new(ErrorCode::MessageNotFound, "conversation not found")
                    .build_error(),
            );
        }

        Ok(conv)
    }

    pub async fn handle_list_conversation_participants(
        &self,
        ctx: &Context,
        query: crate::application::queries::ListConversationParticipantsQuery,
    ) -> Result<crate::domain::ConversationParticipantsPage> {
        if query.conversation_id.trim().is_empty() {
            return Err(ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                "conversation_id is required",
            )
            .build_error());
        }

        let conversation_id = query.conversation_id.trim();
        let limit = if query.limit > 0 { query.limit } else { 200 };
        let mut page = self
            .list_conversation_participants(
                ctx,
                conversation_id,
                query.cursor.as_deref(),
                limit,
                query.include_removed,
                query.skip_metadata,
                query.scope,
            )
            .await?;
        if !self.can_disclose_roster(ctx, &page.conversation_id).await? {
            page.participants.clear();
            page.next_cursor = None;
            page.has_more = false;
        }
        Ok(page)
    }

    /// 处理按 id 查成员（未退出；隐藏了会话的也算）：id 须非空、互不相同、不超过
    /// [`MAX_PARTICIPANT_LOOKUP_IDS`](crate::application::queries::MAX_PARTICIPANT_LOOKUP_IDS)。
    /// 上行事件的成员核对、插件资源桥的成员核对走这条。
    pub async fn handle_find_conversation_members(
        &self,
        ctx: &Context,
        query: crate::application::queries::FindConversationMembersQuery,
    ) -> Result<Vec<crate::domain::ConversationParticipant>> {
        let conversation_id = valid_lookup(&query)?;
        let mut members = self
            .find_conversation_members(ctx, conversation_id, &query.user_ids)
            .await?;
        if !self.can_disclose_roster(ctx, conversation_id).await? {
            members.clear();
        }
        Ok(members)
    }

    /// 处理「某用户有新未读消息的会话」查询：`user_id` 非空且不带首尾空白；`since_ms` 须是可
    /// 表示的时刻；`limit` 为 0 或超过上限时取
    /// [`MAX_RECENT_UNREAD_CONVERSATIONS`](crate::application::queries::MAX_RECENT_UNREAD_CONVERSATIONS)。
    /// 调用者的身份（只能是 Cell 内服务）由接口层核对，这里按请求里的用户读。
    pub async fn handle_list_recent_unread_conversations(
        &self,
        ctx: &Context,
        query: crate::application::queries::ListRecentUnreadConversationsQuery,
    ) -> Result<Vec<crate::domain::RecentUnreadConversation>> {
        let (user_id, since, limit) = valid_recent_unread_query(&query)?;
        self.list_recent_unread_conversations(ctx, user_id, since, limit)
            .await
    }

    /// 调用者本人的用户级通知设置；从没设置过时是默认值（版本 0）。
    pub async fn handle_get_user_notification_settings(
        &self,
        ctx: &Context,
    ) -> Result<crate::domain::UserNotificationSettings> {
        let user_id = settings_owner(ctx)?;
        self.get_user_notification_settings(ctx, user_id).await
    }

    /// 一批用户的用户级通知设置（服务身份按用户读，身份由接口层核对）：用户非空、不带首尾空白、
    /// 互不相同，1 到
    /// [`MAX_NOTIFICATION_SETTINGS_BATCH`](crate::domain::aggregate::notification_settings::MAX_NOTIFICATION_SETTINGS_BATCH)
    /// 个。结果与请求一一对应，没设置过的用户是默认值。
    pub async fn handle_batch_get_user_notification_settings(
        &self,
        ctx: &Context,
        query: crate::application::queries::BatchGetUserNotificationSettingsQuery,
    ) -> Result<Vec<(String, crate::domain::UserNotificationSettings)>> {
        valid_settings_batch(&query.user_ids)?;
        self.batch_get_user_notification_settings(ctx, &query.user_ids)
            .await
    }

    /// 会话里开启了「全部消息通知」的成员的一页（服务身份读，身份由接口层核对）：会话 ID 非空且
    /// 不带首尾空白；页令牌是上一页回的；页大小 0 或超过上限时取上限；整个列表封顶
    /// [`MAX_NOTIFICATION_SUBSCRIBERS`](crate::domain::aggregate::notification_settings::MAX_NOTIFICATION_SUBSCRIBERS)。
    pub async fn handle_list_notification_subscribers(
        &self,
        ctx: &Context,
        query: crate::application::queries::ListNotificationSubscribersQuery,
    ) -> Result<crate::domain::NotificationSubscriberPage> {
        let (cursor, page_size) = valid_subscriber_query(&query)?;
        self.list_notification_subscribers(ctx, &query.conversation_id, &cursor, page_size)
            .await
    }

    /// 处理已读摘要查询：会话 ID 非空；消息 ID 非空、互不相同、不超过
    /// [`MAX_READ_SUMMARY_MESSAGES`](crate::domain::aggregate::read_receipt::MAX_READ_SUMMARY_MESSAGES)。
    pub async fn handle_get_message_read_summaries(
        &self,
        ctx: &Context,
        query: crate::application::queries::GetMessageReadSummariesQuery,
    ) -> Result<crate::domain::MessageReadSummaries> {
        use crate::domain::aggregate::read_receipt::MAX_READ_SUMMARY_MESSAGES;
        let conversation_id = query.conversation_id.trim();
        let distinct = query
            .server_msg_ids
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len();
        if conversation_id.is_empty()
            || query.server_msg_ids.is_empty()
            || query.server_msg_ids.len() > MAX_READ_SUMMARY_MESSAGES
            || distinct != query.server_msg_ids.len()
            || query.server_msg_ids.iter().any(|id| id.trim().is_empty())
        {
            return Err(ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                "conversation_id and 1..=50 distinct server_msg_ids are required",
            )
            .build_error());
        }
        self.message_read_summaries(ctx, conversation_id, &query.server_msg_ids)
            .await
    }

    /// 处理已读名单查询：会话与消息 ID 非空，`limit` 在 `0..=MAX_READER_PAGE`（0 取默认）。
    pub async fn handle_list_message_readers(
        &self,
        ctx: &Context,
        query: crate::application::queries::ListMessageReadersQuery,
    ) -> Result<crate::domain::MessageReaderPage> {
        use crate::domain::aggregate::read_receipt::{DEFAULT_READER_PAGE, MAX_READER_PAGE};
        let conversation_id = query.conversation_id.trim();
        let server_msg_id = query.server_msg_id.trim();
        let limit = match usize::try_from(query.limit) {
            Ok(0) => Some(DEFAULT_READER_PAGE),
            Ok(limit) if limit <= MAX_READER_PAGE => Some(limit),
            _ => None,
        };
        let (Some(limit), false, false) =
            (limit, conversation_id.is_empty(), server_msg_id.is_empty())
        else {
            return Err(ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                "conversation_id, server_msg_id and a limit of 0..=200 are required",
            )
            .build_error());
        };
        let mut page = self
            .message_readers(
                ctx,
                conversation_id,
                server_msg_id,
                query.state,
                query.cursor.trim(),
                limit,
            )
            .await?;
        if !self.can_disclose_roster(ctx, conversation_id).await? {
            page.user_ids.clear();
            page.next_cursor.clear();
            page.has_more = false;
        }
        Ok(page)
    }

    /// 处理搜索会话查询
    pub async fn handle_search_conversations(
        &self,
        ctx: &Context,
        query: SearchConversationsQuery,
    ) -> Result<(Vec<crate::domain::ConversationSummary>, usize)> {
        debug!(
            filter_count = query.filters.len(),
            sort_count = query.sort.len(),
            limit = query.limit,
            "Handling search conversations query"
        );

        let (mut summaries, total) = self
            .search_conversations(ctx, query.filters, query.sort, query.limit, query.offset)
            .await?;
        self.protect_member_previews(ctx, &mut summaries).await;
        Ok((summaries, total))
    }

    /// 处理会话引导查询
    pub async fn handle_conversation_bootstrap(
        &self,
        ctx: &Context,
        query: ConversationBootstrapQuery,
    ) -> Result<ConversationBootstrapOutput> {
        let user_id = require_user_id(ctx)?;

        debug!(
            user_id = %user_id,
            include_recent = query.include_recent,
            "Handling session bootstrap query"
        );

        let mut result = self
            .bootstrap_conversation(
                ctx,
                query.client_cursor,
                query.include_recent,
                query.recent_limit,
                query.updated_after_ms,
                query.max_conversations,
            )
            .await?;
        self.protect_member_previews(ctx, &mut result.summaries)
            .await;
        Ok(result)
    }

    /// 处理同步消息查询
    pub async fn handle_sync_messages(
        &self,
        ctx: &Context,
        query: SyncMessagesQuery,
    ) -> Result<crate::domain::MessageSyncResult> {
        debug!(
            conversation_id = %query.conversation_id,
            since_ts = query.since_ts,
            cursor = ?query.cursor,
            limit = query.limit,
            "Handling sync messages query"
        );

        let result = self
            .sync_messages(
                ctx,
                &query.conversation_id,
                query.since_ts,
                query.cursor.as_deref(),
                query.limit,
            )
            .await?;

        Ok(result)
    }
}

/// 「某用户有新未读消息的会话」的请求：返回要读的用户、时间下界与条数上限。
fn valid_recent_unread_query(
    query: &crate::application::queries::ListRecentUnreadConversationsQuery,
) -> Result<(&str, chrono::DateTime<chrono::Utc>, usize)> {
    use crate::application::queries::MAX_RECENT_UNREAD_CONVERSATIONS;
    let user_id = query.user_id.as_str();
    if user_id.trim().is_empty() || user_id.trim() != user_id {
        return Err(
            ErrorBuilder::new(ErrorCode::InvalidParameter, "user_id is required").build_error(),
        );
    }
    let Some(since) = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(query.since_ms) else {
        return Err(ErrorBuilder::new(
            ErrorCode::InvalidParameter,
            "since must be a Unix epoch millisecond timestamp",
        )
        .build_error());
    };
    let limit = match usize::try_from(query.limit) {
        Ok(limit) if (1..=MAX_RECENT_UNREAD_CONVERSATIONS).contains(&limit) => limit,
        _ => MAX_RECENT_UNREAD_CONVERSATIONS,
    };
    Ok((user_id, since, limit))
}

/// 批量读用户级通知设置的用户列表：1 到上限个，非空、不带首尾空白、互不相同。
fn valid_settings_batch(user_ids: &[String]) -> Result<()> {
    use crate::domain::aggregate::notification_settings::MAX_NOTIFICATION_SETTINGS_BATCH;
    if user_ids.is_empty() || user_ids.len() > MAX_NOTIFICATION_SETTINGS_BATCH {
        return Err(ErrorBuilder::new(
            ErrorCode::InvalidParameter,
            "user_ids must hold 1 to 500 users",
        )
        .build_error());
    }
    let mut seen = std::collections::HashSet::with_capacity(user_ids.len());
    for user_id in user_ids {
        if user_id.trim().is_empty() || user_id.trim() != user_id {
            return Err(ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                "user_ids must not be blank or padded",
            )
            .build_error());
        }
        if !seen.insert(user_id.as_str()) {
            return Err(ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                "user_ids must be distinct",
            )
            .build_error());
        }
    }
    Ok(())
}

/// 订阅者分页请求：返回解析后的位置与页大小。
fn valid_subscriber_query(
    query: &crate::application::queries::ListNotificationSubscribersQuery,
) -> Result<(crate::domain::SubscriberCursor, usize)> {
    use crate::domain::aggregate::notification_settings::subscriber_page_size;
    let conversation_id = query.conversation_id.as_str();
    if conversation_id.trim().is_empty() || conversation_id.trim() != conversation_id {
        return Err(
            ErrorBuilder::new(ErrorCode::InvalidParameter, "conversation_id is required")
                .build_error(),
        );
    }
    let cursor = crate::domain::SubscriberCursor::parse(&query.page_token)?;
    Ok((cursor, subscriber_page_size(query.page_size)))
}

/// 按 id 查成员的请求：会话 ID 非空；id 非空、互不相同、不超过
/// [`MAX_PARTICIPANT_LOOKUP_IDS`](crate::application::queries::MAX_PARTICIPANT_LOOKUP_IDS)。
fn valid_lookup(query: &crate::application::queries::FindConversationMembersQuery) -> Result<&str> {
    use crate::application::queries::MAX_PARTICIPANT_LOOKUP_IDS;
    let conversation_id = query.conversation_id.trim();
    let distinct = query
        .user_ids
        .iter()
        .collect::<std::collections::BTreeSet<_>>()
        .len();
    if conversation_id.is_empty()
        || query.user_ids.is_empty()
        || query.user_ids.len() > MAX_PARTICIPANT_LOOKUP_IDS
        || distinct != query.user_ids.len()
        || query.user_ids.iter().any(|id| id.trim().is_empty())
    {
        return Err(ErrorBuilder::new(
            ErrorCode::InvalidParameter,
            "conversation_id and 1..=500 distinct user_ids are required",
        )
        .build_error());
    }
    Ok(conversation_id)
}

#[cfg(test)]
mod recent_unread_query_tests {
    use super::*;
    use crate::application::queries::{
        ListRecentUnreadConversationsQuery, MAX_RECENT_UNREAD_CONVERSATIONS,
    };

    fn query(user_id: &str, since_ms: i64, limit: i32) -> ListRecentUnreadConversationsQuery {
        ListRecentUnreadConversationsQuery {
            user_id: user_id.to_string(),
            since_ms,
            limit,
        }
    }

    /// 条数由服务端封顶：不传、传负数、传得比上限大，都按上限读。
    #[test]
    fn the_limit_is_capped_by_the_server() {
        for (asked, used) in [
            (0, MAX_RECENT_UNREAD_CONVERSATIONS),
            (-3, MAX_RECENT_UNREAD_CONVERSATIONS),
            (1, 1),
            (5, 5),
            (20, 20),
            (21, MAX_RECENT_UNREAD_CONVERSATIONS),
            (i32::MAX, MAX_RECENT_UNREAD_CONVERSATIONS),
        ] {
            let asked_query = query("alice", 1_760_000_000_000, asked);
            let (user_id, since, limit) = valid_recent_unread_query(&asked_query).unwrap();
            assert_eq!(user_id, "alice");
            assert_eq!(since.timestamp_millis(), 1_760_000_000_000);
            assert_eq!(limit, used, "limit {asked}");
        }
        assert_eq!(MAX_RECENT_UNREAD_CONVERSATIONS, 20);
    }

    /// 读谁必须说清楚：空的、带首尾空白的用户标识一律拒绝，不替调用方猜。
    #[test]
    fn a_blank_or_padded_user_is_rejected() {
        for user_id in ["", "  ", " alice", "alice "] {
            let error = valid_recent_unread_query(&query(user_id, 0, 5)).unwrap_err();
            assert_eq!(
                error.code(),
                Some(ErrorCode::InvalidParameter),
                "{user_id:?}"
            );
        }
    }

    /// since 为 0 表示不限下界；放不进时间类型的值是参数错误，不悄悄当成 0。
    #[test]
    fn since_must_be_a_representable_instant() {
        let epoch = query("alice", 0, 5);
        let (_, since, _) = valid_recent_unread_query(&epoch).unwrap();
        assert_eq!(since.timestamp_millis(), 0);
        for out_of_range in [i64::MAX, i64::MIN] {
            let error = valid_recent_unread_query(&query("alice", out_of_range, 5)).unwrap_err();
            assert_eq!(error.code(), Some(ErrorCode::InvalidParameter));
        }
    }
}

#[cfg(test)]
mod notification_settings_request_tests {
    use super::*;
    use crate::application::queries::ListNotificationSubscribersQuery;

    /// 用户级设置只读写调用者本人：没有用户、空白或带首尾空白的用户一律拒绝。
    #[test]
    fn the_settings_owner_is_the_authenticated_user() {
        let alice = Context::with_request_id("req").with_user_id("alice");
        assert_eq!(settings_owner(&alice).unwrap(), "alice");
        for ctx in [
            Context::with_request_id("req"),
            Context::with_request_id("req").with_user_id(""),
            Context::with_request_id("req").with_user_id(" alice"),
        ] {
            let error = settings_owner(&ctx).unwrap_err();
            assert_eq!(error.code(), Some(ErrorCode::AuthenticationRequired));
        }
    }

    #[test]
    fn a_settings_batch_is_one_to_five_hundred_distinct_users() {
        let users = |n: usize| (0..n).map(|i| format!("u{i}")).collect::<Vec<_>>();
        assert!(valid_settings_batch(&users(1)).is_ok());
        assert!(valid_settings_batch(&users(500)).is_ok());
        for bad in [
            users(0),
            users(501),
            vec!["a".to_string(), "a".to_string()],
            vec!["a".to_string(), " b".to_string()],
            vec!["".to_string()],
        ] {
            let error = valid_settings_batch(&bad).unwrap_err();
            assert_eq!(error.code(), Some(ErrorCode::InvalidParameter), "{bad:?}");
        }
    }

    fn subscribers(
        conversation_id: &str,
        page_token: &str,
        page_size: i32,
    ) -> ListNotificationSubscribersQuery {
        ListNotificationSubscribersQuery {
            conversation_id: conversation_id.to_string(),
            page_token: page_token.to_string(),
            page_size,
        }
    }

    #[test]
    fn a_subscriber_query_names_a_conversation_and_a_valid_page() {
        let (cursor, size) = valid_subscriber_query(&subscribers("2G1", "", 0)).unwrap();
        assert_eq!(cursor, crate::domain::SubscriberCursor::default());
        assert_eq!(size, 1000);
        let (cursor, size) = valid_subscriber_query(&subscribers("2G1", "1000:u9", 50)).unwrap();
        assert_eq!(cursor.served, 1000);
        assert_eq!(cursor.after_user_id.as_deref(), Some("u9"));
        assert_eq!(size, 50);
        for bad in [
            subscribers("", "", 0),
            subscribers(" 2G1", "", 0),
            subscribers("2G1", "garbage", 0),
        ] {
            let error = valid_subscriber_query(&bad).unwrap_err();
            assert_eq!(error.code(), Some(ErrorCode::InvalidParameter));
        }
    }
}
