//! 查询处理器（查询侧）：只经领域读端口 [`MessageStorage`] 与只读端口 [`RosterPolicy`] 读取，
//! 不依赖基础设施实现；线上形状的转换在 interface 层。

mod group_history;
mod records;
mod retention;

use chrono::DateTime;
use flare_im_core_contracts::message::Message;
use flare_im_core_contracts::request_context::require_app_id_from_context;
use flare_im_server_runtime::error::{ErrorCode, Result, map_infra_error};
use std::sync::Arc;
use tracing::instrument;

use crate::application::queries::{
    ConversationEventsPage, GetMessageQuery, ListMessageTagsQuery, MessageWindow,
    QueryConversationEventsQuery, QueryMessagesBySeqQuery, QueryMessagesQuery, SearchMessagesQuery,
    SeqMessagesPage,
};
use crate::domain::aggregate::plugin_card::PluginCardCarrier;
use crate::domain::aggregate::{
    ConversationMessageHead, MessageWriteLedgerEntry, MessageWriteLedgerQuery,
};
use crate::domain::ports::{RetentionReadPort, RosterPolicy};
use crate::domain::read_repo::MessageStorage;

/// 存储失败的统一包装：存储层已分类的错误（带错误码：数据库或缓存连不上、超时、解码失败、不支持、
/// 参数错误、无权限等，见 `infrastructure::mapping::db_error`）原样上报，gRPC 层按错误码回对应
/// 状态；未分类的系统错误包成 `DatabaseError`。以前只有 `ServiceUnavailable` 原样上报，其余都被
/// 包成 `DatabaseError`，超时、解码失败与不支持一律成了 INTERNAL。
fn storage_error(
    err: flare_im_server_runtime::error::FlareError,
    message: &str,
) -> flare_im_server_runtime::error::FlareError {
    match err {
        flare_im_server_runtime::error::FlareError::Localized { .. } => err,
        unclassified => map_infra_error(unclassified, ErrorCode::DatabaseError, message),
    }
}

fn required_app_id(ctx: &flare_im_server_runtime::context::Ctx) -> Result<String> {
    require_app_id_from_context(ctx)
        .map_err(|msg| flare_im_server_runtime::flare_err!(ErrorCode::InvalidParameter, msg))
}

/// The page as the carriers of the plugin card copy mark.
fn carriers(messages: &mut [Message]) -> Vec<&mut dyn PluginCardCarrier> {
    messages
        .iter_mut()
        .map(|message| message as &mut dyn PluginCardCarrier)
        .collect()
}

/// 消息的会话序号；0 表示没有。
fn seq_of(message: &Message) -> Option<i64> {
    i64::try_from(message.conversation_seq)
        .ok()
        .filter(|seq| *seq != 0)
}

/// 查询结果结构
#[derive(Debug, Clone)]
pub struct QueryMessagesResult {
    pub messages: Vec<Message>,
    pub next_cursor: String,
    pub has_more: bool,
    pub total_size: i64,
}

/// 消息存储查询处理器（查询侧）
///
/// 直接基于仓储实现查询逻辑，无需领域服务
pub struct MessageStorageQueryHandler<M>
where
    M: MessageStorage + Send + Sync,
{
    storage: Arc<M>,
    retention: Option<Arc<dyn RetentionReadPort>>,
    /// 群通知身份的名册策略；没配时群通知一律按不许看身份裁剪（fail closed）。
    roster_policy: Option<Arc<dyn RosterPolicy>>,
}

impl<M> MessageStorageQueryHandler<M>
where
    M: MessageStorage + Send + Sync,
{
    pub fn new(storage: Arc<M>) -> Self {
        Self {
            storage,
            retention: None,
            roster_policy: None,
        }
    }

    pub fn with_retention(mut self, reader: Arc<dyn RetentionReadPort>) -> Self {
        self.retention = Some(reader);
        self
    }

    pub fn with_roster_policy(mut self, roster_policy: Arc<dyn RosterPolicy>) -> Self {
        self.roster_policy = Some(roster_policy);
        self
    }

    /// 查询消息列表（带分页结果）
    #[instrument(skip(self), fields(conversation_id = %query.conversation_id))]
    pub async fn handle_query_messages_with_pagination(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        query: QueryMessagesQuery,
    ) -> Result<QueryMessagesResult> {
        let _ = ctx; // 上下文用于日志追踪

        let start_time = if query.start_time == 0 {
            None
        } else {
            DateTime::from_timestamp(query.start_time, 0)
        };

        let end_time = if query.end_time == 0 {
            None
        } else {
            DateTime::from_timestamp(query.end_time, 0)
        };

        // 直接查询消息
        let mut messages = self
            .storage
            .query_messages(
                ctx,
                &query.conversation_id,
                query.user_id.as_deref(),
                start_time,
                end_time,
                query.limit,
                query.include_burned_placeholder,
            )
            .await
            .map_err(|e| storage_error(e, "Database query failed"))?;
        self.storage
            .mark_plugin_card_copies(ctx, &mut carriers(&mut messages))
            .await;
        self.project_retention(
            ctx,
            query.user_id.as_deref(),
            messages.iter_mut().filter_map(retention::message),
        )
        .await?;
        self.protect_group_history(ctx, messages.iter_mut().map(group_history::carrier))
            .await;

        // 构建简化的 QueryMessagesResult
        let message_count = messages.len() as i32;
        let next_cursor = messages
            .last()
            .and_then(|msg| {
                msg.timestamp
                    .as_ref()
                    .map(|ts| format!("{}:{}", ts.seconds, msg.server_id.clone()))
            })
            .unwrap_or_default();
        let has_more = message_count >= query.limit;

        Ok(QueryMessagesResult {
            messages,
            next_cursor,
            has_more,
            total_size: message_count as i64,
        })
    }

    /// 获取单条消息
    #[instrument(skip(self), fields(message_id = %query.message_id))]
    /// 获取消息
    #[instrument(skip(self, ctx), fields(message_id = %query.message_id))]
    pub async fn handle_get_message(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        query: GetMessageQuery,
    ) -> Result<Option<Message>> {
        let mut message = self
            .storage
            .get_message(ctx, &query.message_id)
            .await
            .map_err(|e| storage_error(e, "Failed to get message"))?;
        if let Some(found) = message.as_mut() {
            self.project_retention(ctx, ctx.user_id(), retention::message(found).into_iter())
                .await?;
            self.storage
                .mark_plugin_card_copies(ctx, &mut [found as &mut dyn PluginCardCarrier])
                .await;
        }
        Ok(message)
    }

    /// 搜索消息
    #[instrument(skip(self, ctx))]
    pub async fn handle_search_messages(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        query: SearchMessagesQuery,
    ) -> Result<Vec<Message>> {
        let _ = ctx; // 上下文用于日志追踪
        let start_time = if query.start_time == 0 {
            None
        } else {
            DateTime::from_timestamp(query.start_time, 0)
        };

        let end_time = if query.end_time == 0 {
            None
        } else {
            DateTime::from_timestamp(query.end_time, 0)
        };

        let mut messages = self
            .storage
            .search_messages(ctx, &query.filters, start_time, end_time, query.limit)
            .await
            .map_err(|e| storage_error(e, "Failed to search messages"))?;
        self.project_retention(
            ctx,
            ctx.user_id(),
            messages.iter_mut().filter_map(retention::message),
        )
        .await?;
        self.storage
            .mark_plugin_card_copies(ctx, &mut carriers(&mut messages))
            .await;
        Ok(messages)
    }

    /// 列出所有标签
    #[instrument(skip(self, ctx))]
    pub async fn handle_list_message_tags(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        _query: ListMessageTagsQuery,
    ) -> Result<Vec<String>> {
        let _ = ctx; // 上下文用于日志追踪
        self.storage
            .list_all_tags(ctx)
            .await
            .map_err(|e| storage_error(e, "Failed to list tags"))
    }

    /// 基于 seq 查询一页消息：多取 1 条判断 `has_more`；回溯尾页（见
    /// [`crate::domain::read_repo::is_backfill_tail_page`]）溢出从头部裁剪，其余从尾部裁剪。
    #[instrument(skip(self, ctx), fields(conversation_id = %query.conversation_id, after_seq = query.after_seq, before_seq = ?query.before_seq))]
    pub async fn handle_query_messages_by_seq(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        query: QueryMessagesBySeqQuery,
    ) -> Result<SeqMessagesPage> {
        let requested = query.limit.max(1);
        let backfill_tail =
            crate::domain::read_repo::is_backfill_tail_page(query.after_seq, query.before_seq);
        let mut messages = self
            .storage
            .query_messages_by_seq(
                ctx,
                &query.conversation_id,
                query.user_id.as_deref(),
                query.after_seq,
                query.before_seq,
                requested.saturating_add(1),
                query.include_burned_placeholder,
            )
            .await
            .map_err(|e| storage_error(e, "Database query failed"))?;
        self.storage
            .mark_plugin_card_copies(ctx, &mut carriers(&mut messages))
            .await;

        let read_last_seq = messages.last().and_then(seq_of);
        let requested = usize::try_from(requested).unwrap_or(usize::MAX);
        let has_more = messages.len() > requested;
        if has_more {
            if backfill_tail {
                let overflow = messages.len().saturating_sub(requested);
                messages.drain(0..overflow);
            } else {
                messages.truncate(requested);
            }
        }
        let last_seq = messages
            .last()
            .and_then(seq_of)
            .or(read_last_seq)
            .unwrap_or(0);
        self.project_retention(
            ctx,
            query.user_id.as_deref(),
            messages.iter_mut().filter_map(retention::message),
        )
        .await?;
        self.protect_group_history(ctx, messages.iter_mut().map(group_history::carrier))
            .await;
        let next_cursor = messages
            .last()
            .and_then(|message| {
                message
                    .extra
                    .get("seq")
                    .map(|seq| format!("seq:{}:{}", seq, message.server_id))
            })
            .unwrap_or_default();
        Ok(SeqMessagesPage {
            messages,
            has_more,
            last_seq,
            next_cursor,
        })
    }

    /// 批量窗口：N 个会话各取最新 limit 条（冷启 bundle 每页 1 RPC）。
    #[instrument(skip(self, ctx, targets), fields(conversations = targets.len(), limit = per_conversation_limit))]
    pub async fn handle_query_conversations_message_windows(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        targets: &[(String, i64)],
        user_id: Option<&str>,
        per_conversation_limit: i32,
        newest_window: bool,
        include_burned_placeholder: bool,
    ) -> Result<Vec<MessageWindow>> {
        let mut windows = self
            .storage
            .query_conversations_message_windows(
                ctx,
                targets,
                user_id,
                per_conversation_limit,
                newest_window,
                include_burned_placeholder,
            )
            .await
            .map_err(|e| storage_error(e, "Database query failed"))?;
        self.project_retention(
            ctx,
            user_id,
            windows
                .iter_mut()
                .flat_map(|(_, messages)| messages.iter_mut())
                .filter_map(retention::message),
        )
        .await?;
        // One mark for the whole batch: one bindings lookup across every window.
        let mut page: Vec<&mut dyn PluginCardCarrier> = windows
            .iter_mut()
            .flat_map(|(_, messages)| messages.iter_mut())
            .map(|message| message as &mut dyn PluginCardCarrier)
            .collect();
        self.storage.mark_plugin_card_copies(ctx, &mut page).await;
        self.protect_group_history(
            ctx,
            windows
                .iter_mut()
                .flat_map(|(_, messages)| messages.iter_mut().map(group_history::carrier)),
        )
        .await;
        Ok(windows
            .into_iter()
            .map(|(conversation_id, messages)| MessageWindow {
                last_seq: messages.last().and_then(seq_of).unwrap_or(0),
                conversation_id,
                messages,
            })
            .collect())
    }

    /// 查询消息写链路账本，供 admin/gRPC 运维面定位卡住或失败的写入。
    #[instrument(skip(self, ctx, query), fields(app_id = %query.app_id))]
    pub async fn handle_query_message_write_ledger(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        query: MessageWriteLedgerQuery,
    ) -> Result<(Vec<MessageWriteLedgerEntry>, bool)> {
        self.storage
            .query_message_write_ledger(ctx, query)
            .await
            .map_err(|e| storage_error(e, "Failed to query message write ledger"))
    }

    /// 会话事件分页（多取 1 条判断 `has_more`），供 gRPC `QueryConversationEvents` 使用
    #[instrument(skip(self, ctx, query), fields(
        conversation_id = %query.conversation_id,
        after_seq = query.after_seq,
        before_seq = query.before_seq,
        limit = query.limit,
    ))]
    pub async fn query_conversation_events_page(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        query: QueryConversationEventsQuery,
    ) -> Result<ConversationEventsPage> {
        let QueryConversationEventsQuery {
            conversation_id,
            after_seq,
            before_seq,
            limit,
            event_type_filter,
        } = query;
        let app_id = required_app_id(ctx)?;
        let want = limit.clamp(1, 500);
        let mut rows = self
            .storage
            .query_events(
                ctx,
                &app_id,
                &conversation_id,
                after_seq,
                before_seq,
                want + 1,
                event_type_filter,
            )
            .await
            .map_err(|e| storage_error(e, "Database query failed"))?;
        let has_more = rows.len() as i32 > want;
        if has_more {
            rows.truncate(want as usize);
        }
        let last_seq = rows.last().map(|e| e.seq as i64).unwrap_or(after_seq);
        let mut events: Vec<flare_im_core_protocol::common::Event> = rows
            .iter()
            .map(|event| event.wire_event_or_placeholder())
            .collect();
        self.project_retention(
            ctx,
            ctx.user_id(),
            events
                .iter_mut()
                .filter_map(|event| match event.payload.as_mut() {
                    Some(flare_im_core_protocol::common::event::Payload::Message(message)) => {
                        retention::event_message(message)
                    }
                    _ => None,
                }),
        )
        .await?;
        // Messages carried by message events are marked like any message page.
        let mut page: Vec<&mut dyn PluginCardCarrier> = events
            .iter_mut()
            .filter_map(|event| match event.payload.as_mut() {
                Some(flare_im_core_protocol::common::event::Payload::Message(message)) => {
                    Some(message as &mut dyn PluginCardCarrier)
                }
                _ => None,
            })
            .collect();
        self.storage.mark_plugin_card_copies(ctx, &mut page).await;
        self.protect_group_history(
            ctx,
            events
                .iter_mut()
                .filter_map(|event| match event.payload.as_mut() {
                    Some(flare_im_core_protocol::common::event::Payload::Message(message)) => {
                        Some(group_history::carrier(message))
                    }
                    _ => None,
                }),
        )
        .await;
        let next_cursor = events
            .last()
            .map(|e| format!("evt:{}", e.conversation_seq))
            .unwrap_or_default();
        Ok(ConversationEventsPage {
            events,
            last_seq,
            has_more,
            next_cursor,
        })
    }

    /// 会话最新消息水位，供 gRPC `GetConversationMessageHead`
    #[instrument(skip(self, ctx))]
    pub async fn get_conversation_message_head_grpc(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        conversation_id: &str,
    ) -> Result<Option<ConversationMessageHead>> {
        self.storage
            .get_conversation_message_head(ctx, conversation_id)
            .await
            .map_err(|e| storage_error(e, "Database query failed"))
    }
}

#[cfg(test)]
mod tests;
