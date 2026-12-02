//! 查询处理器（查询侧）：只经领域读端口 [`MessageStorage`] 读取，不依赖基础设施实现；
//! proto 转换由 interface 层提供。

use chrono::{DateTime, Utc};
use flare_im_core_contracts::message::{Message, message_to_proto};
use flare_im_core_contracts::request_context::require_tenant_id_from_context;
use flare_im_core_contracts::request_context::require_user_id_from_context;
use flare_im_core_contracts::seq::extract_seq_from_message;
use flare_im_server_runtime::error::{ErrorCode, Result, map_infra_error};
use std::sync::Arc;
use tracing::instrument;

use crate::application::queries::{
    GetMessageQuery, ListMessageTagsQuery, QueryConversationEventsQuery,
    QueryMessageOperationsQuery, QueryMessagesBySeqQuery, QueryMessagesQuery, SearchMessagesQuery,
};
use crate::domain::aggregate::plugin_card::PluginCardCarrier;
use crate::domain::aggregate::{
    ConversationMessageHead, Event, MessageWriteLedgerEntry, MessageWriteLedgerQuery,
};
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

fn required_tenant_id(ctx: &flare_im_server_runtime::context::Ctx) -> Result<String> {
    require_tenant_id_from_context(ctx)
        .map_err(|msg| flare_im_server_runtime::flare_err!(ErrorCode::InvalidParameter, msg))
}

/// The page as the carriers of the plugin card copy mark.
fn carriers(messages: &mut [Message]) -> Vec<&mut dyn PluginCardCarrier> {
    messages
        .iter_mut()
        .map(|message| message as &mut dyn PluginCardCarrier)
        .collect()
}

fn required_user_id(ctx: &flare_im_server_runtime::context::Ctx) -> Result<String> {
    require_user_id_from_context(ctx)
        .map_err(|msg| flare_im_server_runtime::flare_err!(ErrorCode::InvalidParameter, msg))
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
}

impl<M> MessageStorageQueryHandler<M>
where
    M: MessageStorage + Send + Sync,
{
    pub fn new(storage: Arc<M>) -> Self {
        Self { storage }
    }

    /// 暴露 storage 供 gRPC handler 直接调用仓储（如 query_message_events 等）
    pub fn storage(&self) -> &M {
        self.storage.as_ref()
    }

    /// 查询消息列表
    #[instrument(skip(self, ctx), fields(conversation_id = %query.conversation_id))]
    pub async fn handle_query_messages(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        query: QueryMessagesQuery,
    ) -> Result<Vec<Message>> {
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
            .query_messages(
                ctx,
                &query.conversation_id,
                None, // user_id
                start_time,
                end_time,
                query.limit,
                query.include_burned_placeholder,
            )
            .await
            .map_err(|e| storage_error(e, "Failed to query messages"))?;
        self.storage
            .mark_plugin_card_copies(ctx, &mut carriers(&mut messages))
            .await;
        Ok(messages)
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
                None, // user_id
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
            self.storage
                .mark_plugin_card_copies(ctx, &mut [found as &mut dyn PluginCardCarrier])
                .await;
        }
        Ok(message)
    }

    /// 获取消息的时间戳
    #[instrument(skip(self, ctx), fields(message_id = %message_id))]
    pub async fn handle_get_message_timestamp(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        message_id: &str,
    ) -> Result<Option<DateTime<Utc>>> {
        let _ = ctx; // 上下文用于日志追踪
        self.storage
            .get_message_timestamp(ctx, message_id)
            .await
            .map_err(|e| storage_error(e, "Failed to get message timestamp"))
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

    /// 基于 seq 查询消息列表
    #[instrument(skip(self, ctx), fields(conversation_id = %query.conversation_id, after_seq = query.after_seq, before_seq = ?query.before_seq))]
    pub async fn handle_query_messages_by_seq(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        query: QueryMessagesBySeqQuery,
    ) -> Result<(Vec<Message>, Option<i64>)> {
        let _ = ctx; // 上下文用于日志追踪

        // 直接使用存储层查询
        let mut messages = self
            .storage
            .query_messages_by_seq(
                ctx,
                &query.conversation_id,
                query.user_id.as_deref(),
                query.after_seq,
                query.before_seq,
                query.limit,
                query.include_burned_placeholder,
            )
            .await
            .map_err(|e| storage_error(e, "Database query failed"))?;
        self.storage
            .mark_plugin_card_copies(ctx, &mut carriers(&mut messages))
            .await;

        // 提取最后一条消息的 seq（使用工具函数）
        let last_seq = messages
            .last()
            .and_then(|msg| extract_seq_from_message(&message_to_proto(msg)));

        Ok((messages, last_seq))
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
    ) -> Result<Vec<(String, Vec<Message>)>> {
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
        // One mark for the whole batch: one bindings lookup across every window.
        let mut page: Vec<&mut dyn PluginCardCarrier> = windows
            .iter_mut()
            .flat_map(|(_, messages)| messages.iter_mut())
            .map(|message| message as &mut dyn PluginCardCarrier)
            .collect();
        self.storage.mark_plugin_card_copies(ctx, &mut page).await;
        Ok(windows)
    }

    /// 查询消息操作历史
    #[instrument(skip(self, ctx), fields(message_id = %query.message_id))]
    pub async fn handle_query_message_operations(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        query: QueryMessageOperationsQuery,
    ) -> Result<Vec<Event>> {
        let _ = ctx; // 上下文用于日志追踪
        self.storage
            .query_message_operations(ctx, &query.message_id)
            .await
            .map_err(|e| storage_error(e, "Failed to query message operations"))
    }

    /// 查询消息写链路账本，供 admin/gRPC 运维面定位卡住或失败的写入。
    #[instrument(skip(self, ctx, query), fields(tenant_id = %query.tenant_id))]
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

    /// 获取同步快照
    #[instrument(skip(self, ctx))]
    pub async fn get_sync_snapshot(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        conversation_ids: &[String],
        messages_per_conversation: i32,
    ) -> Result<Vec<(String, Vec<Message>, i64)>> {
        let tenant_id = required_tenant_id(ctx)?;
        let user_id = required_user_id(ctx)?;
        let mut snapshot = self
            .storage
            .get_sync_snapshot(
                ctx,
                &tenant_id,
                &user_id,
                conversation_ids,
                messages_per_conversation,
            )
            .await
            .map_err(|e| storage_error(e, "Failed to get sync snapshot"))?;
        let mut page: Vec<&mut dyn PluginCardCarrier> = snapshot
            .iter_mut()
            .flat_map(|(_, messages, _)| messages.iter_mut())
            .map(|message| message as &mut dyn PluginCardCarrier)
            .collect();
        self.storage.mark_plugin_card_copies(ctx, &mut page).await;
        Ok(snapshot)
    }

    /// 查询事件
    #[instrument(skip(self, ctx))]
    pub async fn query_events(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        conversation_id: &str,
        after_seq: i64,
        before_seq: i64,
        limit: i32,
    ) -> Result<Vec<Event>> {
        let tenant_id = required_tenant_id(ctx)?;
        self.storage
            .query_events(
                ctx,
                &tenant_id,
                conversation_id,
                after_seq,
                before_seq,
                limit,
                vec![],
            )
            .await
            .map_err(|e| storage_error(e, "Failed to query events"))
    }

    /// 会话事件分页（多取 1 条判断 `has_more`），供 gRPC `QueryConversationEvents` 使用
    #[instrument(skip(self, ctx, query, to_proto), fields(
        conversation_id = %query.conversation_id,
        after_seq = query.after_seq,
        before_seq = query.before_seq,
        limit = query.limit,
    ))]
    pub async fn query_conversation_events_page(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        query: QueryConversationEventsQuery,
        to_proto: impl Fn(&Event) -> flare_proto::common::Event,
    ) -> Result<(Vec<flare_proto::common::Event>, i64, bool, String)> {
        let QueryConversationEventsQuery {
            conversation_id,
            after_seq,
            before_seq,
            limit,
            event_type_filter,
        } = query;
        let tenant_id = required_tenant_id(ctx)?;
        let want = limit.clamp(1, 500);
        let mut rows = self
            .storage
            .query_events(
                ctx,
                &tenant_id,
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
        let mut events: Vec<flare_proto::common::Event> = rows.iter().map(to_proto).collect();
        // Messages carried by message events are marked like any message page.
        let mut page: Vec<&mut dyn PluginCardCarrier> = events
            .iter_mut()
            .filter_map(|event| match event.payload.as_mut() {
                Some(flare_proto::common::event::Payload::Message(message)) => {
                    Some(message as &mut dyn PluginCardCarrier)
                }
                _ => None,
            })
            .collect();
        self.storage.mark_plugin_card_copies(ctx, &mut page).await;
        let next_cursor = events
            .last()
            .map(|e| format!("evt:{}", e.conversation_seq))
            .unwrap_or_default();
        Ok((events, last_seq, has_more, next_cursor))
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

    /// 获取会话最大序号
    #[instrument(skip(self, ctx))]
    pub async fn get_conversation_max_seq(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        conversation_id: &str,
    ) -> Result<Option<i64>> {
        let tenant_id = required_tenant_id(ctx)?;
        self.storage
            .get_conversation_max_seq(ctx, &tenant_id, conversation_id)
            .await
            .map_err(|e| storage_error(e, "Failed to get conversation max seq"))
    }

    /// 获取同步游标
    #[instrument(skip(self, ctx))]
    pub async fn get_sync_cursor(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        user_id: &str,
        conversation_id: &str,
    ) -> Result<Option<crate::domain::aggregate::SyncCursor>> {
        let tenant_id = required_tenant_id(ctx)?;
        self.storage
            .get_sync_cursor(ctx, &tenant_id, user_id, conversation_id)
            .await
            .map_err(|e| storage_error(e, "Failed to get sync cursor"))
    }

    /// 更新同步游标
    #[instrument(skip(self, ctx))]
    pub async fn update_sync_cursor(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        user_id: &str,
        conversation_id: &str,
        last_synced_seq: i64,
        last_synced_ts: i64,
    ) -> Result<()> {
        let tenant_id = required_tenant_id(ctx)?;
        self.storage
            .update_sync_cursor(
                ctx,
                &tenant_id,
                user_id,
                conversation_id,
                last_synced_seq,
                last_synced_ts,
                None,
            )
            .await
            .map_err(|e| storage_error(e, "Failed to update sync cursor"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::aggregate::{
        ConversationMessageHead, EditHistoryEntry, EventType, FilterExpression, MessageUpdate,
        MessageWriteLedgerEntry, MessageWriteLedgerQuery, PinnedMessage, ReactionItem,
        ReadListEntry, SyncCursor, VisibilityStatus,
    };
    use async_trait::async_trait;
    use flare_im_server_runtime::context::Context;
    use flare_im_server_runtime::error::Result as AnyhowResult;
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    struct RecordingStorage {
        seen_tenant_id: Arc<Mutex<Option<String>>>,
    }

    #[async_trait]
    impl MessageStorage for RecordingStorage {
        async fn query_messages(
            &self,
            _ctx: &flare_im_core_contracts::Ctx,
            _conversation_id: &str,
            _user_id: Option<&str>,
            _start_time: Option<DateTime<Utc>>,
            _end_time: Option<DateTime<Utc>>,
            _limit: i32,
            _include_burned_placeholder: bool,
        ) -> AnyhowResult<Vec<Message>> {
            unimplemented!()
        }

        async fn query_messages_by_seq(
            &self,
            _ctx: &flare_im_core_contracts::Ctx,
            _conversation_id: &str,
            _user_id: Option<&str>,
            _after_seq: i64,
            _before_seq: Option<i64>,
            _limit: i32,
            _include_burned_placeholder: bool,
        ) -> AnyhowResult<Vec<Message>> {
            unimplemented!()
        }

        async fn query_conversations_message_windows(
            &self,
            _ctx: &flare_im_core_contracts::Ctx,
            _targets: &[(String, i64)],
            _user_id: Option<&str>,
            _per_conversation_limit: i32,
            _newest_window: bool,
            _include_burned_placeholder: bool,
        ) -> AnyhowResult<Vec<(String, Vec<Message>)>> {
            unimplemented!()
        }

        async fn count_messages(
            &self,
            _ctx: &flare_im_core_contracts::Ctx,
            _conversation_id: &str,
            _user_id: Option<&str>,
            _start_time: Option<DateTime<Utc>>,
            _end_time: Option<DateTime<Utc>>,
        ) -> AnyhowResult<i64> {
            unimplemented!()
        }

        async fn get_message(
            &self,
            _ctx: &flare_im_core_contracts::Ctx,
            _message_id: &str,
        ) -> AnyhowResult<Option<Message>> {
            unimplemented!()
        }

        async fn get_message_timestamp(
            &self,
            _ctx: &flare_im_core_contracts::Ctx,
            _message_id: &str,
        ) -> AnyhowResult<Option<DateTime<Utc>>> {
            unimplemented!()
        }

        async fn update_message(
            &self,
            _ctx: &flare_im_core_contracts::Ctx,
            _message_id: &str,
            _updates: MessageUpdate,
        ) -> AnyhowResult<()> {
            unimplemented!()
        }

        async fn batch_update_visibility(
            &self,
            _ctx: &flare_im_core_contracts::Ctx,
            _message_ids: &[String],
            _user_id: &str,
            _visibility: VisibilityStatus,
        ) -> AnyhowResult<usize> {
            unimplemented!()
        }

        async fn search_messages(
            &self,
            _ctx: &flare_im_core_contracts::Ctx,
            _filters: &[FilterExpression],
            _start_time: Option<DateTime<Utc>>,
            _end_time: Option<DateTime<Utc>>,
            _limit: i32,
        ) -> AnyhowResult<Vec<Message>> {
            unimplemented!()
        }

        async fn update_message_attributes(
            &self,
            _ctx: &flare_im_core_contracts::Ctx,
            _message_id: &str,
            _attributes: HashMap<String, String>,
            _tags: Vec<String>,
        ) -> AnyhowResult<()> {
            unimplemented!()
        }

        async fn list_all_tags(
            &self,
            _ctx: &flare_im_core_contracts::Ctx,
        ) -> AnyhowResult<Vec<String>> {
            unimplemented!()
        }

        async fn query_message_operations(
            &self,
            _ctx: &flare_im_core_contracts::Ctx,
            _message_id: &str,
        ) -> AnyhowResult<Vec<Event>> {
            unimplemented!()
        }

        async fn query_message_events(
            &self,
            _ctx: &flare_im_core_contracts::Ctx,
            _message_id: &str,
            _event_types: Option<&[EventType]>,
            _limit: i32,
            _offset: i64,
        ) -> AnyhowResult<(Vec<Event>, bool)> {
            unimplemented!()
        }

        async fn query_message_edit_history(
            &self,
            _ctx: &flare_im_core_contracts::Ctx,
            _message_id: &str,
        ) -> AnyhowResult<Vec<EditHistoryEntry>> {
            unimplemented!()
        }

        async fn query_message_read_records(
            &self,
            _ctx: &flare_im_core_contracts::Ctx,
            _message_id: &str,
        ) -> AnyhowResult<Vec<ReadListEntry>> {
            unimplemented!()
        }

        async fn query_message_visibility(
            &self,
            _ctx: &flare_im_core_contracts::Ctx,
            _message_id: &str,
            _user_id: &str,
        ) -> AnyhowResult<Option<VisibilityStatus>> {
            unimplemented!()
        }

        async fn query_message_reactions(
            &self,
            _ctx: &flare_im_core_contracts::Ctx,
            _message_id: &str,
        ) -> AnyhowResult<Vec<ReactionItem>> {
            unimplemented!()
        }

        async fn query_message_write_ledger(
            &self,
            _ctx: &flare_im_core_contracts::Ctx,
            _query: MessageWriteLedgerQuery,
        ) -> AnyhowResult<(Vec<MessageWriteLedgerEntry>, bool)> {
            unimplemented!()
        }

        async fn query_pinned_messages(
            &self,
            _ctx: &flare_im_core_contracts::Ctx,
            _conversation_id: &str,
        ) -> AnyhowResult<Vec<PinnedMessage>> {
            unimplemented!()
        }

        async fn query_events(
            &self,
            _ctx: &flare_im_core_contracts::Ctx,
            tenant_id: &str,
            _conversation_id: &str,
            _after_seq: i64,
            _before_seq: i64,
            _limit: i32,
            _event_type_filter: Vec<i32>,
        ) -> AnyhowResult<Vec<Event>> {
            *self.seen_tenant_id.lock().expect("tenant mutex poisoned") =
                Some(tenant_id.to_string());
            Ok(vec![])
        }

        async fn get_conversation_max_seq(
            &self,
            _ctx: &flare_im_core_contracts::Ctx,
            _tenant_id: &str,
            _conversation_id: &str,
        ) -> AnyhowResult<Option<i64>> {
            unimplemented!()
        }

        async fn get_conversation_message_head(
            &self,
            _ctx: &flare_im_core_contracts::Ctx,
            _conversation_id: &str,
        ) -> AnyhowResult<Option<ConversationMessageHead>> {
            unimplemented!()
        }

        async fn get_sync_cursor(
            &self,
            _ctx: &flare_im_core_contracts::Ctx,
            _tenant_id: &str,
            _user_id: &str,
            _conversation_id: &str,
        ) -> AnyhowResult<Option<SyncCursor>> {
            unimplemented!()
        }

        async fn get_sync_snapshot(
            &self,
            _ctx: &flare_im_core_contracts::Ctx,
            _tenant_id: &str,
            _user_id: &str,
            _conversation_ids: &[String],
            _messages_per_conversation: i32,
        ) -> AnyhowResult<Vec<(String, Vec<Message>, i64)>> {
            unimplemented!()
        }

        async fn update_sync_cursor(
            &self,
            _ctx: &flare_im_core_contracts::Ctx,
            _tenant_id: &str,
            _user_id: &str,
            _conversation_id: &str,
            _last_synced_seq: i64,
            _last_synced_ts: i64,
            _device_id: Option<&str>,
        ) -> AnyhowResult<()> {
            unimplemented!()
        }
    }

    /// 已分类的存储错误原样上报（gRPC 层按错误码回 DEADLINE_EXCEEDED、UNIMPLEMENTED 等），只有
    /// 未分类的系统错误包成数据库错误。修复前除「暂不可用」外都被包成数据库错误。
    #[test]
    fn classified_storage_errors_keep_their_code() {
        use flare_im_server_runtime::error::FlareError;
        use flare_im_server_runtime::flare_err;
        for code in [
            ErrorCode::ServiceUnavailable,
            ErrorCode::OperationTimeout,
            ErrorCode::DeserializationError,
            ErrorCode::OperationNotSupported,
            ErrorCode::InvalidParameter,
            ErrorCode::PermissionDenied,
            ErrorCode::DatabaseError,
        ] {
            let err = storage_error(flare_err!(code, "x"), "query");
            assert_eq!(err.code(), Some(code), "{err}");
        }
        let wrapped = storage_error(FlareError::system("pool exploded at 10.0.0.7"), "query");
        assert_eq!(wrapped.code(), Some(ErrorCode::DatabaseError), "{wrapped}");
    }

    /// 没有实现标记查询与导出任务的后端报「不支持」（gRPC UNIMPLEMENTED），不是未分类的系统错误
    /// （修复前 gRPC 层只能回 INTERNAL）。
    #[tokio::test]
    async fn default_storage_capabilities_are_reported_as_unsupported() {
        use crate::domain::aggregate::MessageExportTaskDraft;
        let storage = RecordingStorage::default();
        let ctx: flare_im_core_contracts::Ctx =
            Arc::new(Context::with_request_id("req-defaults").with_tenant_id("tenant-a"));
        let marks = storage.query_message_marks(&ctx, "m1").await.unwrap_err();
        assert_eq!(
            marks.code(),
            Some(ErrorCode::OperationNotSupported),
            "{marks}"
        );
        let export = storage
            .create_message_export_task(
                &ctx,
                MessageExportTaskDraft {
                    task_id: "t1".into(),
                    tenant_id: "tenant-a".into(),
                    conversation_id: "c1".into(),
                    start_time: 0,
                    end_time: 0,
                    filters: Vec::new(),
                    requested_by: None,
                    request_id: "req-defaults".into(),
                    trace_id: String::new(),
                },
            )
            .await
            .unwrap_err();
        assert_eq!(
            export.code(),
            Some(ErrorCode::OperationNotSupported),
            "{export}"
        );
    }

    #[tokio::test]
    async fn query_conversation_events_page_passes_context_tenant_to_storage() {
        let storage = Arc::new(RecordingStorage::default());
        let seen_tenant = storage.seen_tenant_id.clone();
        let handler = MessageStorageQueryHandler::new(storage);
        let ctx: flare_im_core_contracts::Ctx =
            Arc::new(Context::with_request_id("req-sync-events").with_tenant_id("tenant-a"));

        handler
            .query_conversation_events_page(
                &ctx,
                QueryConversationEventsQuery {
                    conversation_id: "conversation-a".to_string(),
                    after_seq: 0,
                    before_seq: 0,
                    limit: 10,
                    event_type_filter: vec![],
                },
                crate::infrastructure::mapping::proto::event_to_proto_or_default,
            )
            .await
            .expect("query should succeed");

        assert_eq!(
            seen_tenant
                .lock()
                .expect("tenant mutex poisoned")
                .as_deref(),
            Some("tenant-a")
        );
    }
}
