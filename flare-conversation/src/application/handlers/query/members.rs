//! 成员、未读会话、已读回执与通知设置的读取。

use std::collections::HashMap;

use flare_im_server_runtime::context::Context;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};

use crate::application::policy;
use crate::domain::{
    ConversationParticipant, NotificationSubscriberPage, SubscriberCursor, UserNotificationSettings,
};

use super::ConversationQueryHandler;
use crate::domain::ports::{MessageProvider, PresenceRepository};
use crate::domain::read_repo::{ConversationReadRepository, NotificationSettingsReadRepository};

impl<CR, PR, MP> ConversationQueryHandler<CR, PR, MP>
where
    CR: ConversationReadRepository + NotificationSettingsReadRepository,
    PR: PresenceRepository,
    MP: MessageProvider,
{
    #[allow(clippy::too_many_arguments)]
    pub async fn list_conversation_participants(
        &self,
        ctx: &Context,
        conversation_id: &str,
        cursor: Option<&str>,
        limit: i32,
        include_removed: bool,
        skip_metadata: bool,
        scope: crate::domain::ParticipantScope,
    ) -> Result<crate::domain::ConversationParticipantsPage> {
        let mut page = self
            .conversation_repo
            .list_conversation_participants(
                ctx,
                conversation_id,
                cursor,
                limit,
                include_removed,
                skip_metadata,
                scope,
            )
            .await?;
        // 成员名单是给成员看的：别人的免打扰、置顶不在里面。在席口径是投递读取（离线推送要按
        // 每个人的免打扰判定），保持原样，只有内部服务这样读。
        if scope == crate::domain::ParticipantScope::Members {
            crate::domain::keep_personal_settings_of(
                &mut page.participants,
                policy::member_read_viewer(ctx),
            );
        }
        Ok(page)
    }

    /// 会话里 `user_ids` 中的成员（未退出；隐藏了会话的也算，一次主键查找）。内部服务的投递读取
    /// （`delivery`）保留每个人的个人设置，其余只留查看者本人的。
    pub async fn find_conversation_members(
        &self,
        ctx: &Context,
        conversation_id: &str,
        user_ids: &[String],
        delivery: bool,
    ) -> Result<Vec<ConversationParticipant>> {
        let mut members = self
            .conversation_repo
            .find_conversation_members(ctx, conversation_id, user_ids)
            .await?;
        if !(delivery && policy::internal_reader(ctx)) {
            crate::domain::keep_personal_settings_of(&mut members, policy::member_read_viewer(ctx));
        }
        Ok(members)
    }

    /// `user_id` 在 `since` 之后有新未读消息的在席会话，从新到旧，至多 `limit` 个。按用户读，
    /// 不看调用上下文里的用户：调用方是 Cell 内服务，身份在接口层核对。
    pub async fn list_recent_unread_conversations(
        &self,
        ctx: &Context,
        user_id: &str,
        since: chrono::DateTime<chrono::Utc>,
        limit: usize,
    ) -> Result<Vec<crate::domain::RecentUnreadConversation>> {
        self.conversation_repo
            .list_recent_unread_conversations(ctx, user_id, since, limit)
            .await
    }

    /// The read watermarks of a group's members other than `caller`, or `None` when receipts are
    /// unavailable: not a group, or more than [`READ_RECEIPT_MEMBER_LIMIT`] members (found
    /// by reading at most one row past the limit).
    ///
    /// [`READ_RECEIPT_MEMBER_LIMIT`]: crate::domain::aggregate::read_receipt::READ_RECEIPT_MEMBER_LIMIT
    async fn group_read_watermarks(
        &self,
        ctx: &Context,
        conversation_id: &str,
        caller: &str,
    ) -> Result<Option<crate::domain::aggregate::read_receipt::ReadWatermarks>> {
        use crate::domain::aggregate::read_receipt::{READ_RECEIPT_MEMBER_LIMIT, ReadWatermarks};
        if !flare_im_transport::conversation::is_group_chat_conversation(conversation_id) {
            return Ok(None);
        }
        let members = self
            .conversation_repo
            .list_member_read_positions(ctx, conversation_id, READ_RECEIPT_MEMBER_LIMIT + 1)
            .await?;
        if members.len() > READ_RECEIPT_MEMBER_LIMIT {
            return Ok(None);
        }
        Ok(Some(ReadWatermarks::without_sender(members, caller)))
    }

    /// Read summaries of the caller's own messages among `server_msg_ids` in a group (see
    /// [`crate::domain::aggregate::read_receipt`]). Messages the caller did not send, recalled or
    /// deleted ones and ids of other conversations are left out: a page mixes senders, and only a
    /// message's sender sees who read it.
    pub async fn message_read_summaries(
        &self,
        ctx: &Context,
        conversation_id: &str,
        server_msg_ids: &[String],
    ) -> Result<crate::domain::MessageReadSummaries> {
        use crate::domain::{MessageReadSummaries, MessageReadSummary};
        let caller =
            policy::require_member_caller(&*self.conversation_repo, ctx, conversation_id).await?;
        let Some(watermarks) = self
            .group_read_watermarks(ctx, conversation_id, &caller)
            .await?
        else {
            return Ok(MessageReadSummaries::default());
        };
        let messages = self
            .conversation_repo
            .find_receipt_messages(ctx, conversation_id, server_msg_ids)
            .await?;
        let mut summaries: Vec<MessageReadSummary> = messages
            .iter()
            .filter(|message| message.has_receipts_for(&caller))
            .map(|message| MessageReadSummary {
                server_msg_id: message.server_id.clone(),
                counts: watermarks.counts(message.seq),
            })
            .collect();
        // Request order, so a client can zip the answer with its page.
        summaries.sort_by_key(|summary| {
            server_msg_ids
                .iter()
                .position(|id| *id == summary.server_msg_id)
        });
        summaries.dedup_by(|a, b| a.server_msg_id == b.server_msg_id);
        Ok(MessageReadSummaries {
            available: true,
            summaries,
        })
    }

    /// The viewer and sender can differ only with a live, explicit unread grant.
    /// Answer a refusal exactly as a hidden, recalled, deleted or absent message.
    pub async fn message_readers(
        &self,
        ctx: &Context,
        conversation_id: &str,
        server_msg_id: &str,
        state: crate::domain::ReaderState,
        cursor: &str,
        limit: usize,
    ) -> Result<crate::domain::MessageReaderPage>
    where
        CR: crate::domain::read_repo::ConversationRosterOwnerRepository,
    {
        use crate::domain::{MessageReaderPage, ReaderState, ports::RosterDisclosure};
        let not_found =
            || ErrorBuilder::new(ErrorCode::MessageNotFound, "message not found").build_error();
        if policy::member_read_viewer(ctx).is_none() {
            return Err(not_found());
        }
        let caller =
            policy::require_member_caller(&*self.conversation_repo, ctx, conversation_id).await?;
        let message = self
            .conversation_repo
            .find_receipt_messages(ctx, conversation_id, &[server_msg_id.to_string()])
            .await?
            .into_iter()
            .find(|message| message.server_id == server_msg_id)
            .ok_or_else(not_found)?;
        let own = message.sender_id == caller;
        let other_unread = !own
            && state == ReaderState::Unread
            && self
                .can_disclose(ctx, conversation_id, RosterDisclosure::OtherUnread)
                .await?;
        if !message.can_list(&caller, state, other_unread) {
            return Err(not_found());
        }
        if !flare_im_transport::conversation::is_group_chat_conversation(conversation_id) {
            return Ok(MessageReaderPage::default());
        }
        let disclose = !own
            || self
                .can_disclose(ctx, conversation_id, RosterDisclosure::SenderReceipts)
                .await?;
        self.conversation_repo
            .reader_page(
                ctx,
                conversation_id,
                &message,
                state,
                cursor,
                if disclose { limit } else { 0 },
            )
            .await
    }

    /// `user_id` 的用户级通知设置；从没设置过时是默认值（版本 0）。
    pub async fn get_user_notification_settings(
        &self,
        ctx: &Context,
        user_id: &str,
    ) -> Result<UserNotificationSettings> {
        Ok(self
            .conversation_repo
            .get_user_notification_settings(ctx, user_id)
            .await?
            .unwrap_or_default())
    }

    /// 一批用户的用户级通知设置，按请求顺序一一对应；没设置过的用户是默认值。
    pub async fn batch_get_user_notification_settings(
        &self,
        ctx: &Context,
        user_ids: &[String],
    ) -> Result<Vec<(String, UserNotificationSettings)>> {
        let mut stored: HashMap<String, UserNotificationSettings> = self
            .conversation_repo
            .batch_get_user_notification_settings(ctx, user_ids)
            .await?
            .into_iter()
            .collect();
        Ok(user_ids
            .iter()
            .map(|user_id| {
                let settings = stored.remove(user_id).unwrap_or_default();
                (user_id.clone(), settings)
            })
            .collect())
    }

    /// 会话通知订阅者的一页：从 `cursor` 之后取，页大小与总上限取小，多取一行判断后面还有没有。
    pub async fn list_notification_subscribers(
        &self,
        ctx: &Context,
        conversation_id: &str,
        cursor: &SubscriberCursor,
        page_size: usize,
    ) -> Result<NotificationSubscriberPage> {
        let limit = cursor.page_limit(page_size);
        if limit == 0 {
            return Ok(NotificationSubscriberPage::default());
        }
        let fetched = self
            .conversation_repo
            .list_notification_subscribers(
                ctx,
                conversation_id,
                cursor.after_user_id.as_deref(),
                limit + 1,
            )
            .await?;
        Ok(NotificationSubscriberPage::from_fetched(
            cursor, limit, fetched,
        ))
    }
}
