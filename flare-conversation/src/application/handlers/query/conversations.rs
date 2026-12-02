//! 会话列表、引导、搜索、详情与消息同步。

use std::collections::HashMap;

use flare_im_server_runtime::context::Context;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result, require_user_id};
use tracing::warn;

use crate::application::policy;
use crate::application::queries::ConversationBootstrapOutput;
use crate::domain::aggregate::{apply_last_message, parse_cursor, valid_conversation_summary_id};
use crate::domain::{
    Conversation, ConversationFilter, ConversationSort, ConversationSummary, MessageSyncResult,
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
    /// 会话引导（业务逻辑）。`updated_after_ms > 0` = 存储层增量过滤（0=全量）；
    /// `max_conversations > 0` = 调用方声明的返回上限（受硬上限钳制，0=服务默认保守值）。
    pub async fn bootstrap_conversation(
        &self,
        ctx: &Context,
        client_cursor: HashMap<String, i64>,
        include_recent: bool,
        recent_limit: Option<i32>,
        updated_after_ms: i64,
        max_conversations: i32,
    ) -> Result<ConversationBootstrapOutput> {
        let bootstrap = self
            .conversation_repo
            .load_bootstrap(ctx, &client_cursor, updated_after_ms)
            .await?;

        let mut summaries = bootstrap.summaries;
        let before_filter = summaries.len();
        summaries.retain(|summary| valid_conversation_summary_id(&summary.conversation_id));
        if summaries.len() != before_filter {
            warn!(
                dropped = before_filter - summaries.len(),
                "Dropped invalid conversation summaries during bootstrap"
            );
        }

        // 优化：按优先级排序（未读会话优先，然后按更新时间降序）
        summaries.sort_by(|a, b| {
            // 优先级1：未读数（未读会话优先）
            let a_unread = a.unread_count;
            let b_unread = b.unread_count;
            if a_unread != b_unread {
                return b_unread.cmp(&a_unread); // 未读数多的优先
            }

            // 优先级2：更新时间（最新的优先）
            let a_ts = a.server_cursor_ts.unwrap_or(0);
            let b_ts = b.server_cursor_ts.unwrap_or(0);
            b_ts.cmp(&a_ts)
        });

        // 返回量上限：调用方声明的上限（受硬上限钳制）优先；否则服务默认保守值。
        // 编排层快照分页传高值 → >默认上限 的大账号冷启/列表分页可覆盖全量（旧行为：恒截 top-100，
        // 大账号的其余会话永远不经列表同步下发）。
        const BOOTSTRAP_HARD_MAX_CONVERSATIONS: usize = 5_000;
        let default_cap = self.config.max_bootstrap_conversations.unwrap_or(100);
        let effective_cap = if max_conversations > 0 {
            (max_conversations as usize).min(BOOTSTRAP_HARD_MAX_CONVERSATIONS)
        } else {
            default_cap
        };
        if summaries.len() > effective_cap {
            summaries.truncate(effective_cap);
        }

        // 仅在需要 recent 数据时补充最后一条消息，避免 bootstrap 首屏同步超时。
        if include_recent && let Some(provider) = &self.message_provider {
            // 为每个会话获取最后一条消息（如果有）
            for summary in &mut summaries {
                if summary.last_message_id.is_none() {
                    let visible_after_seq = summary.visible_after_seq.max(0);
                    let max_seq = summary.last_message_seq.unwrap_or_default().max(0);
                    if max_seq > 0 && visible_after_seq >= max_seq {
                        continue;
                    }

                    // 尝试获取最后一条消息信息
                    if let Ok(sync_result) = provider
                        .sync_messages(ctx, &summary.conversation_id, 0, None, 1)
                        .await
                        && let Some(last_msg) = sync_result.messages.first()
                    {
                        apply_last_message(summary, last_msg);
                    }

                    // 未读数已在 load_bootstrap 中从数据库读取（基于 seq）
                    // 这里不再需要重新计算
                }
            }
        }

        let mut recent_messages = Vec::new();
        if include_recent && let Some(provider) = &self.message_provider {
            let conversation_ids: Vec<String> = summaries
                .iter()
                .map(|s| s.conversation_id.clone())
                .collect();
            if !conversation_ids.is_empty() {
                recent_messages = provider
                    .recent_messages(
                        ctx,
                        &conversation_ids,
                        recent_limit.unwrap_or(self.config.recent_message_limit),
                        &bootstrap.cursor_map,
                    )
                    .await
                    .unwrap_or_default();
            }
        }

        let user_id = require_user_id(ctx)?;
        let devices = self
            .presence_repo
            .list_devices(ctx, &user_id)
            .await
            .unwrap_or_default();
        policy::keep_viewer_settings_in_previews(ctx, &mut summaries);

        Ok(ConversationBootstrapOutput {
            summaries,
            recent_messages,
            cursor_map: bootstrap.cursor_map,
            devices,
            policy: bootstrap.policy,
        })
    }

    /// 列出会话（业务逻辑）
    pub async fn list_conversations(
        &self,
        ctx: &Context,
        cursor: Option<&str>,
        limit: i32,
    ) -> Result<(Vec<ConversationSummary>, Option<String>, bool)> {
        let bootstrap = self
            .conversation_repo
            .load_bootstrap(ctx, &HashMap::new(), 0)
            .await?;

        let mut summaries = bootstrap.summaries;
        let before_filter = summaries.len();
        summaries.retain(|summary| valid_conversation_summary_id(&summary.conversation_id));
        if summaries.len() != before_filter {
            warn!(
                dropped = before_filter - summaries.len(),
                "Dropped invalid conversation summaries during list"
            );
        }
        let (pivot_ts, pivot_id) = parse_cursor(cursor);

        if let Some(ts) = pivot_ts {
            summaries.retain(|summary| match summary.server_cursor_ts {
                Some(summary_ts) if summary_ts < ts => true,
                Some(summary_ts) if summary_ts == ts => summary.conversation_id > pivot_id,
                Some(_) => false,
                None => false,
            });
        }

        let limit = limit.max(1) as usize;
        let has_more = summaries.len() > limit;
        summaries.truncate(limit);

        let next_cursor = summaries.last().and_then(|summary| {
            summary
                .server_cursor_ts
                .map(|ts| format!("{}:{}", ts, summary.conversation_id))
        });
        policy::keep_viewer_settings_in_previews(ctx, &mut summaries);

        Ok((summaries, next_cursor, has_more))
    }

    /// 同步消息（业务逻辑）
    pub async fn sync_messages(
        &self,
        ctx: &Context,
        conversation_id: &str,
        since_ts: i64,
        cursor: Option<&str>,
        limit: i32,
    ) -> Result<MessageSyncResult> {
        let provider = self.message_provider.as_ref().ok_or_else(|| {
            ErrorBuilder::new(
                ErrorCode::ConfigurationError,
                "message provider not configured",
            )
            .build_error()
        })?;
        provider
            .sync_messages(ctx, conversation_id, since_ts, cursor, limit)
            .await
    }

    /// 获取会话（业务逻辑）
    pub async fn get_conversation(
        &self,
        ctx: &Context,
        conversation_id: &str,
    ) -> Result<Option<Conversation>> {
        self.conversation_repo
            .get_conversation(ctx, conversation_id)
            .await
    }

    pub async fn get_unread_count(&self, ctx: &Context, conversation_id: &str) -> Result<i32> {
        self.conversation_repo
            .get_unread_count(ctx, conversation_id)
            .await
    }

    /// 搜索会话（业务逻辑）
    pub async fn search_conversations(
        &self,
        ctx: &Context,
        filters: Vec<ConversationFilter>,
        sort: Vec<ConversationSort>,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<ConversationSummary>, usize)> {
        let (mut summaries, total) = self
            .conversation_repo
            .search_conversations(ctx, &filters, &sort, limit, offset)
            .await?;
        let before_filter = summaries.len();
        summaries.retain(|summary| valid_conversation_summary_id(&summary.conversation_id));
        if summaries.len() != before_filter {
            warn!(
                dropped = before_filter - summaries.len(),
                "Dropped invalid conversation summaries during search"
            );
        }
        policy::keep_viewer_settings_in_previews(ctx, &mut summaries);
        Ok((summaries, total))
    }
}
