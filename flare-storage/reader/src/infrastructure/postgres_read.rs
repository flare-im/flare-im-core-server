//! 优化的 PostgreSQL 消息存储实现
//!
//! 提供高性能的查询、批处理和缓存功能

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use flare_im_server_runtime::error::Result;
use serde_json::Value;
use sqlx::Row;
use tokio::time::Instant;
use tracing::{instrument, warn};

use crate::domain::aggregate::{
    ConversationMessageHead, Event, EventType, FilterExpression, MarkEntry, Message,
    MessageExportTaskDraft, MessageUpdate, MessageWriteLedgerEntry, MessageWriteLedgerQuery,
    PinnedMessage, ReactionItem, ReadListEntry, VisibilityStatus,
};
use crate::domain::read_repo::MessageStorage;
use crate::infrastructure::adapters::message_cache_redis::RedisMessageCache;
use crate::infrastructure::mapping::DbResultExt;
use crate::infrastructure::mapping::event_stream_row::proto_event_from_events_row;
use crate::infrastructure::mapping::proto::{
    event_from_proto, message_from_proto, message_to_proto,
};
use crate::infrastructure::postgres_read::base::PostgresBaseStorage;
use crate::infrastructure::postgres_read::plugin_card_bindings::PostgresPluginCardBindings;
use flare_im_core_contracts::Ctx;
use flare_im_core_protocol::common::event::Payload as ProtoEventPayload;
use flare_im_core_protocol::common::{ContentVisibility, Event as ProtoEvent, MessageStatus};

// TODO: 暂时使用占位符类型，等 monitoring 模块实现后再替换
// use crate::infrastructure::monitoring::performance_metrics::PerformanceMetrics;
#[derive(Debug, Clone)]
pub struct PerformanceMetrics {}

impl PerformanceMetrics {
    pub fn record_cache_hit(&self, _cache_type: &str) {}
    pub fn record_cache_miss(&self, _cache_type: &str) {}
    pub fn record_query(&self, _query_type: &str, _duration_ms: u64) {}
}

/// 读路径的应用只取上下文（签名读由签名上下文带来）。缺应用即 `InvalidParameter`，在发出 SQL
/// 之前返回，不再按应用 "0" 去读应用 0 的数据（W12-T）；显式的 "0" 照常。
fn app_id_from_ctx(ctx: &Ctx) -> Result<&str> {
    ctx.app_id()
        .filter(|app_id| !app_id.trim().is_empty())
        .ok_or_else(|| {
            flare_im_server_runtime::flare_err!(
                flare_im_server_runtime::error::ErrorCode::InvalidParameter,
                "app required to read messages"
            )
        })
}

const MESSAGE_PIN_SCOPE_CONVERSATION: i32 = 0;
const MESSAGE_PIN_SCOPE_SELF: i32 = 1;
const CONVERSATION_EVENT_HIGH_WATER_SQL: &str =
    "SELECT MAX(seq) FROM events WHERE app_id = $1 AND conversation_id = $2";

fn user_id_from_ctx(ctx: &Ctx) -> &str {
    ctx.user_id().unwrap_or("")
}

fn redact_deleted_edit_events(events: &mut [ProtoEvent], hidden_message_ids: &HashSet<String>) {
    for event in events {
        if let Some(ProtoEventPayload::Edit(edit)) = event.payload.as_ref()
            && hidden_message_ids.contains(&edit.server_msg_id)
        {
            // Retain the event cursor while dropping both the edit body and reason.
            event.payload = None;
        }
    }
}

/// `message_operation_history.operation_type` → 领域事件类型。
///
/// Storage Writer 写的是 proto `flare.common.v1.EventType` 的取值名（`EVENT_MESSAGE_RECALL` 等，见
/// Writer `operation_store::operation_type_name`），按 proto 名解析再走与 `events.event_type` 相同的
/// proto → 领域映射。以前这里只认下面的旧名，Writer 写的 `EVENT_*` 全部读成 Custom。
/// `OPERATION_TYPE_*` 是 2026-03（`c1a0804`）之前的 Writer 写的串，小写名是更早的写法，存量行仍按原义读。
pub fn event_type_from_operation_type(operation_type: &str) -> EventType {
    if let Some(proto) = flare_im_core_protocol::common::EventType::from_str_name(operation_type) {
        return EventType::from_wire(proto as i32);
    }
    match operation_type {
        "OPERATION_TYPE_RECALL" | "recall" => EventType::MessageRecall,
        "OPERATION_TYPE_EDIT" | "edit" => EventType::MessageEdit,
        "OPERATION_TYPE_DELETE" | "delete" => EventType::MessageDelete,
        "OPERATION_TYPE_READ" | "read" => EventType::ReadReceipt,
        "OPERATION_TYPE_REACTION_ADD" | "OPERATION_TYPE_REACTION_REMOVE" | "reaction" => {
            EventType::Reaction
        }
        "OPERATION_TYPE_PIN" | "pin" => EventType::Pin,
        "OPERATION_TYPE_UNPIN" | "unpin" => EventType::Unpin,
        "OPERATION_TYPE_MARK" | "mark" => EventType::Mark,
        "OPERATION_TYPE_UNMARK" | "unmark" => EventType::Unmark,
        _ => EventType::Custom,
    }
}

fn domain_event_from_events_row(
    row: &sqlx::postgres::PgRow,
    conversation_id: &str,
) -> Result<Event> {
    let seq: i64 = row.try_get("seq").db_context("row seq")?;
    let event_type: i32 = row.try_get("event_type").db_context("row event_type")?;
    let created_at: DateTime<Utc> = row.try_get("created_at").db_context("row created_at")?;
    let operator_id: String = row
        .try_get::<Option<String>, _>("operator_id")
        .db_context("row operator_id")?
        .unwrap_or_default();
    let request_id: Option<String> = row.try_get("request_id").ok();
    let event_seq: Option<i64> = row.try_get("event_seq").ok();
    let payload: Vec<u8> = row
        .try_get::<Option<Vec<u8>>, _>("payload")
        .unwrap_or_default()
        .unwrap_or_default();

    let proto_ev = match proto_event_from_events_row(
        conversation_id,
        seq,
        event_type,
        created_at,
        operator_id,
        request_id.clone(),
        event_seq,
        &payload,
    ) {
        Ok(ev) => ev,
        Err(e) => {
            tracing::warn!(
                error = %e,
                conversation_id = %conversation_id,
                seq,
                "proto_event_from_events_row failed; returning shell Event"
            );
            flare_im_core_protocol::common::Event {
                conversation_id: conversation_id.to_string(),
                conversation_seq: seq as u64,
                r#type: event_type,
                created_at: created_at.timestamp_millis(),
                event_id: format!("{conversation_id}:{seq}"),
                request_id,
                ..Default::default()
            }
        }
    };
    Ok(event_from_proto(&proto_ev))
}

/// 优化的 PostgreSQL 消息存储实现
#[derive(Clone)]
pub struct PgMessageStorage {
    pub base: PostgresBaseStorage,
    pub cache: Option<Arc<RedisMessageCache>>,
    pub metrics: Option<Arc<PerformanceMetrics>>,
    /// Bindings and projection rules behind the plugin card copy mark.
    plugin_cards: Arc<PostgresPluginCardBindings>,
}

impl PgMessageStorage {
    pub fn new(
        base: PostgresBaseStorage,
        cache: Option<Arc<RedisMessageCache>>,
        metrics: Option<Arc<PerformanceMetrics>>,
    ) -> Self {
        let plugin_cards = Arc::new(PostgresPluginCardBindings::new(base.pool.clone()));
        Self {
            base,
            cache,
            metrics,
            plugin_cards,
        }
    }

    async fn apply_current_pin_state(
        &self,
        app_id: &str,
        conversation_id: &str,
        user_id: &str,
        messages: &mut [Message],
    ) -> Result<()> {
        self.apply_pin_flags(
            app_id,
            user_id,
            &[conversation_id.to_string()],
            messages.iter_mut().collect(),
        )
        .await
    }

    /// [`Self::apply_current_pin_state`] 的批量版：一次查询覆盖多个会话的窗口消息。
    async fn apply_current_pin_state_multi(
        &self,
        app_id: &str,
        user_id: &str,
        conversation_ids: &[String],
        grouped: &mut HashMap<String, Vec<Message>>,
    ) -> Result<()> {
        self.apply_pin_flags(
            app_id,
            user_id,
            conversation_ids,
            grouped.values_mut().flatten().collect(),
        )
        .await
    }

    /// pin 可见性规则（scope/owner/expire）唯一实现：单会话与批量窗口共用，防谓词漂移。
    async fn apply_pin_flags(
        &self,
        app_id: &str,
        user_id: &str,
        conversation_ids: &[String],
        messages: Vec<&mut Message>,
    ) -> Result<()> {
        let message_ids: Vec<String> = messages
            .iter()
            .filter_map(|message| {
                let message_id = message.server_id.trim();
                (!message_id.is_empty()).then(|| message_id.to_string())
            })
            .collect();
        if message_ids.is_empty() {
            return Ok(());
        }

        let rows = sqlx::query(
            r#"
            SELECT message_id
            FROM pinned_messages
            WHERE app_id = $1
              AND conversation_id = ANY($2)
              AND message_id = ANY($3)
              AND (scope = $4 OR (scope = $5 AND owner_user_id = $6))
              AND (expire_at IS NULL OR expire_at > CURRENT_TIMESTAMP)
            "#,
        )
        .bind(app_id)
        .bind(conversation_ids)
        .bind(&message_ids)
        .bind(MESSAGE_PIN_SCOPE_CONVERSATION)
        .bind(MESSAGE_PIN_SCOPE_SELF)
        .bind(user_id)
        .fetch_all(&self.base.pool)
        .await
        .db_context("query current pin state for messages")?;

        let pinned: HashSet<String> = rows
            .into_iter()
            .filter_map(|row| row.try_get::<String, _>("message_id").ok())
            .collect();
        for message in messages {
            if pinned.contains(&message.server_id) {
                message
                    .extra
                    .insert("pinned".to_string(), "true".to_string());
            } else {
                message.extra.remove("pinned");
            }
        }
        Ok(())
    }

    /// 取该成员的历史下限（`visible_from_seq`），无记录/无用户视角时为 0（不限）。
    ///
    /// 只给时间范围查询用：它的 Redis 缓存是按会话+时间窗缓存的、跨用户共享，
    /// 命中时走不到 SQL 谓词，所以必须先把下限取到 Rust 侧，两条路径共用同一个值。
    /// 基于 seq 的查询是同步热路径，那边用内联子查询避免这次额外往返。
    async fn participant_visible_from_seq(
        &self,
        app_id: &str,
        conversation_id: &str,
        user_id: &str,
    ) -> i64 {
        if user_id.is_empty() {
            return 0;
        }
        sqlx::query_scalar::<_, i64>(
            "SELECT GREATEST(cp.visible_from_seq, cp.history_cleared_through_seq, c.history_cleared_through_seq) \
             FROM conversation_participants cp JOIN conversations c USING (app_id, conversation_id) \
             WHERE cp.app_id = $1 AND cp.conversation_id = $2 AND cp.user_id = $3",
        )
        .bind(app_id)
        .bind(conversation_id)
        .bind(user_id)
        .fetch_optional(&self.base.pool)
        .await
        .unwrap_or_else(|err| {
            // 取不到下限时按「不限」放行会泄露历史，按「全挡」又会让查询整体不可用。
            // 这里选择保守挡住：读失败是基础设施异常，宁可这一页为空也不外泄。
            warn!(
                error = %err,
                conversation_id = %conversation_id,
                "query participant visible_from_seq failed; treating history as invisible"
            );
            Some(i64::MAX)
        })
        // 查不到参与者行 = 此刻不在这个会话里，挡住全部历史（同 `visible_from_seq_sql`）。
        .unwrap_or(i64::MAX)
    }
}

/// 消息行投影（m 别名 + 可见性遮蔽 + reactions/pins），`{uid}` 为可见性视角参数占位。
/// 单会话（$5）与批量窗口（$3）共享一份，防止三处漂移。
const MESSAGE_ROW_PROJECTION_WITH_VISIBILITY: &str = r#"                    m.app_id, m.server_id, m.conversation_id, GREATEST(COALESCE((m.extra->'serverEdit'->>'eventSeq')::bigint, 0), COALESCE((SELECT MAX(h.seq) FROM message_operation_history h WHERE h.app_id=m.app_id AND h.conversation_id=m.conversation_id AND h.message_id=m.server_id AND h.operation_type='EVENT_MESSAGE_EDIT'), 0)) AS last_edit_seq,
                    CASE WHEN EXISTS (
                        SELECT 1 FROM message_visibility mv
                        WHERE mv.app_id = m.app_id AND mv.message_id = m.server_id
                          AND mv.visibility_status IN (1, 2)
                          AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = {uid}))
                    ) THEN '' ELSE m.client_msg_id END AS client_msg_id,
                    CASE WHEN EXISTS (
                        SELECT 1 FROM message_visibility mv
                        WHERE mv.app_id = m.app_id AND mv.message_id = m.server_id
                          AND mv.visibility_status IN (1, 2)
                          AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = {uid}))
                    ) THEN '' ELSE m.sender_id END AS sender_id,
                    CASE WHEN EXISTS (
                        SELECT 1 FROM message_visibility mv
                        WHERE mv.app_id = m.app_id AND mv.message_id = m.server_id
                          AND mv.visibility_status IN (1, 2)
                          AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = {uid}))
                    ) THEN '' ELSE m.sender_name END AS sender_name,
                    CASE WHEN EXISTS (
                        SELECT 1 FROM message_visibility mv
                        WHERE mv.app_id = m.app_id AND mv.message_id = m.server_id
                          AND mv.visibility_status IN (1, 2)
                          AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = {uid}))
                    ) THEN '' ELSE m.sender_avatar END AS sender_avatar,
                    m.channel_id, m.source, m.seq, m.timestamp, m.conversation_type,
                    CASE WHEN EXISTS (
                        SELECT 1 FROM message_visibility mv
                        WHERE mv.app_id = m.app_id AND mv.message_id = m.server_id
                          AND mv.visibility_status IN (1, 2)
                          AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = {uid}))
                    ) THEN 0 ELSE m.message_type END AS message_type,
                    CASE WHEN EXISTS (
                        SELECT 1 FROM message_visibility mv
                        WHERE mv.app_id = m.app_id AND mv.message_id = m.server_id
                          AND mv.visibility_status IN (1, 2)
                          AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = {uid}))
                    ) THEN '\x'::bytea ELSE m.content END AS content,
                    m.status,
                    m.burn_enabled, m.burn_after_read_seconds, m.burn_status, m.first_read_at,
                    m.burn_at, m.burned_at,
                    CASE WHEN EXISTS (
                        SELECT 1 FROM message_visibility mv
                        WHERE mv.app_id = m.app_id AND mv.message_id = m.server_id
                          AND mv.visibility_status IN (1, 2)
                          AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = {uid}))
                    ) THEN NULL ELSE m.offline_push_info END AS offline_push_info,
                    CASE
                        WHEN EXISTS (
                            SELECT 1 FROM message_visibility mv
                            WHERE mv.app_id = m.app_id AND mv.message_id = m.server_id
                              AND mv.visibility_status IN (1, 2)
                              AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = {uid}))
                        )
                        THEN jsonb_build_object('__sync_skip', 'visibility_filtered')
                        ELSE m.extra
                    END AS extra,
                    CASE WHEN EXISTS (
                        SELECT 1 FROM message_visibility mv
                        WHERE mv.app_id = m.app_id AND mv.message_id = m.server_id
                          AND mv.visibility_status IN (1, 2)
                          AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = {uid}))
                    ) THEN NULL ELSE m.extensions END AS extensions,
                    m.created_at, m.persisted_at, m.delivered_at,
                    COALESCE((
                        SELECT jsonb_agg(
                            jsonb_build_object(
                                'emoji', mr.emoji,
                                'userIds', mr.user_ids,
                                'count', mr.count
                            )
                        )
                        FROM message_reactions mr
                        WHERE mr.app_id = m.app_id AND mr.message_id = m.server_id
                    ), '[]'::jsonb) AS reactions_json,
                    (
                        SELECT jsonb_build_object('version', ps.version, 'valuesJson', ps.values_json, 'entity', ps.entity)
                        FROM message_plugin_states ps
                        WHERE ps.app_id = m.app_id AND ps.server_msg_id = m.server_id
                    ) AS plugin_shared_state,
                    EXISTS (
                        SELECT 1 FROM pinned_messages pm
                        WHERE pm.app_id = m.app_id
                          AND pm.conversation_id = m.conversation_id
                          AND pm.message_id = m.server_id
                          AND (pm.expire_at IS NULL OR pm.expire_at > CURRENT_TIMESTAMP)
                    ) AS is_pinned
"#;

fn message_row_projection(uid_param: &str) -> String {
    MESSAGE_ROW_PROJECTION_WITH_VISIBILITY.replace("{uid}", uid_param)
}

/// 成员历史下限的 SQL 片段：取 `conversation_participants.visible_from_seq`。
///
/// 这是**机制**不是策略——存储层不判断「为什么」该成员有下限，只在读取时执行它。
/// 下限由业务层（如群历史可见性策略）在加人时写入。
///
/// 两种「没有下限记录」必须区别对待，否则下限形同虚设：
/// - `user_id` 为空串 = 服务端内部读取（扩散、归档、运维），没有用户视角 → 不设限。
/// - `user_id` 非空但**查不到参与者行** = 该用户此刻不在这个会话里 → 挡住全部历史。
///   曾经写成 `COALESCE(..., 0)`（查不到即不限），结果是：业务侧刚把人加进群、
///   IM 侧的参与者行还没落地的那段窗口里，新成员照样能把入群前的历史全拉走——
///   实测这个窗口有几十秒。按用户视角读历史本就该以「在场」为前提。
///
/// 写成内联标量子查询而不是先查后传，是为了不给同步热路径加一次数据库往返：
/// 命中的是主键 `(app_id, conversation_id, user_id)`，规划器走索引单行取值。
fn visible_from_seq_sql(app_param: &str, conversation_expr: &str, uid_param: &str) -> String {
    format!(
        "CASE WHEN {uid_param} = '' THEN 0 ELSE COALESCE(( \
           SELECT GREATEST(cp.visible_from_seq, cp.history_cleared_through_seq, c.history_cleared_through_seq) \
           FROM conversation_participants cp JOIN conversations c USING (app_id, conversation_id) \
           WHERE cp.app_id = {app_param} AND cp.conversation_id = {conversation_expr} \
             AND cp.user_id = {uid_param}), {blocked}) END",
        blocked = i64::MAX,
    )
}

fn apply_burn_query_visibility(message: &mut Message, include_placeholder: bool) -> bool {
    // This row carries only an unopened invitation or a tombstone. Dropping it from
    // default sync would make the new message (or its final state) disappear.
    if message
        .retention_policy
        .as_ref()
        .is_some_and(|policy| policy.visibility_after_expiration() == ContentVisibility::Purged)
    {
        message.content = None;
        message.offline_push_info = None;
        message.extensions.clear();
        return true;
    }
    match message.content_visibility() {
        ContentVisibility::Hidden | ContentVisibility::Redacted | ContentVisibility::Purged => {
            if !include_placeholder {
                return false;
            }
            message.content = None;
            message.offline_push_info = None;
            message.extensions.clear();
            message.extra.insert(
                "retention_placeholder".to_string(),
                "该消息已不可见".to_string(),
            );
            true
        }
        _ => true,
    }
}

#[async_trait]
impl MessageStorage for PgMessageStorage {
    #[instrument(skip(self, _message), fields(message_id = %_message.server_id))]
    async fn store_message(
        &self,
        ctx: &Ctx,
        _message: &Message,
        _conversation_id: &str,
    ) -> Result<()> {
        let _ = ctx; // 上下文用于日志追踪
        // 读侧存储通常不需要实现 store_message
        // 但为了兼容性，可以提供一个空实现或委托给 Writer
        tracing::warn!(
            message_id = %_message.server_id,
            "store_message called on read-only storage, this should be handled by Storage Writer"
        );
        Ok(())
    }

    #[instrument(skip(self), fields(conversation_id))]
    async fn query_messages(
        &self,
        ctx: &Ctx,
        conversation_id: &str,
        user_id: Option<&str>,
        start_time: Option<DateTime<Utc>>,
        end_time: Option<DateTime<Utc>>,
        limit: i32,
        include_burned_placeholder: bool,
    ) -> Result<Vec<Message>> {
        queries::query_messages(
            self,
            ctx,
            conversation_id,
            user_id,
            start_time,
            end_time,
            limit,
            include_burned_placeholder,
        )
        .await
    }

    #[instrument(skip(self), fields(conversation_id))]
    async fn query_messages_by_seq(
        &self,
        ctx: &Ctx,
        conversation_id: &str,
        user_id: Option<&str>,
        after_seq: i64,
        before_seq: Option<i64>,
        limit: i32,
        include_burned_placeholder: bool,
    ) -> Result<Vec<Message>> {
        queries::query_messages_by_seq(
            self,
            ctx,
            conversation_id,
            user_id,
            after_seq,
            before_seq,
            limit,
            include_burned_placeholder,
        )
        .await
    }

    /// 批量窗口：单条 SQL（unnest + LATERAL）取 N 个会话的消息窗口。
    /// 每会话经 `(app_id, conversation_id, seq)` 索引只读 limit 行，
    /// 昂贵投影只对返回行求值；投影与单会话查询共享
    /// [`MESSAGE_ROW_PROJECTION_WITH_VISIBILITY`]，可见性语义一致。
    #[instrument(skip(self, targets), fields(conversations = targets.len(), limit = per_conversation_limit, newest_window))]
    async fn query_conversations_message_windows(
        &self,
        ctx: &Ctx,
        targets: &[(String, i64)],
        user_id: Option<&str>,
        per_conversation_limit: i32,
        newest_window: bool,
        include_burned_placeholder: bool,
    ) -> Result<Vec<(String, Vec<Message>)>> {
        queries::query_conversations_message_windows(
            self,
            ctx,
            targets,
            user_id,
            per_conversation_limit,
            newest_window,
            include_burned_placeholder,
        )
        .await
    }

    async fn mark_plugin_card_copies(
        &self,
        ctx: &Ctx,
        messages: &mut [&mut dyn crate::domain::aggregate::plugin_card::PluginCardCarrier],
    ) {
        let Ok(app_id) = app_id_from_ctx(ctx) else {
            // No app: the read itself was refused before any message was loaded.
            for message in messages.iter_mut() {
                message
                    .attributes()
                    .remove(crate::domain::aggregate::plugin_card::PLUGIN_CARD_UNBOUND_KEY);
            }
            return;
        };
        crate::domain::aggregate::plugin_card::mark_plugin_card_copies(
            self.plugin_cards.as_ref(),
            app_id,
            messages,
            Utc::now().timestamp_millis(),
        )
        .await;
    }

    #[instrument(skip(self, server_msg_ids), fields(ids = server_msg_ids.len()))]
    async fn locate_messages(
        &self,
        ctx: &Ctx,
        server_msg_ids: &[String],
    ) -> Result<Vec<(String, String)>> {
        let app_id = app_id_from_ctx(ctx)?;
        if server_msg_ids.is_empty() {
            return Ok(Vec::new());
        }
        // idx_messages_app_server_id 上的一次 ANY 查找：O(ids)，只取两列。
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT server_id, conversation_id FROM messages \
             WHERE app_id = $1 AND server_id = ANY($2)",
        )
        .bind(app_id)
        .bind(server_msg_ids)
        .fetch_all(&self.base.pool)
        .await
        .db_context("Failed to locate messages")?;
        Ok(rows)
    }

    #[instrument(skip(self), fields(message_id))]
    async fn get_message(&self, ctx: &Ctx, message_id: &str) -> Result<Option<Message>> {
        queries::get_message(self, ctx, message_id).await
    }

    #[instrument(skip(self), fields(message_id))]
    async fn get_message_timestamp(
        &self,
        ctx: &Ctx,
        message_id: &str,
    ) -> Result<Option<DateTime<Utc>>> {
        let app_id = app_id_from_ctx(ctx)?;
        // 直接查询消息的时间戳，避免加载完整的消息内容
        let row = sqlx::query(
            r#"
	            SELECT timestamp
	            FROM messages
	            WHERE app_id = $1 AND server_id = $2
	            LIMIT 1
	            "#,
        )
        .bind(app_id)
        .bind(message_id)
        .fetch_optional(&self.base.pool)
        .await
        .db_context("Failed to get message timestamp")?;

        match row {
            Some(row) => {
                let timestamp: DateTime<Utc> = row.get("timestamp");
                Ok(Some(timestamp))
            }
            None => Ok(None),
        }
    }

    #[instrument(skip(self, updates), fields(message_id))]
    async fn update_message(
        &self,
        ctx: &Ctx,
        message_id: &str,
        updates: MessageUpdate,
    ) -> Result<()> {
        writes::update_message(self, ctx, message_id, updates).await
    }

    #[instrument(skip(self, message_ids), fields(user_id, visibility))]
    async fn batch_update_visibility(
        &self,
        ctx: &Ctx,
        message_ids: &[String],
        user_id: &str,
        visibility: VisibilityStatus,
    ) -> Result<usize> {
        writes::batch_update_visibility(self, ctx, message_ids, user_id, visibility).await
    }

    #[instrument(skip(self), fields(conversation_id))]
    async fn count_messages(
        &self,
        ctx: &Ctx,
        conversation_id: &str,
        user_id: Option<&str>,
        start_time: Option<DateTime<Utc>>,
        end_time: Option<DateTime<Utc>>,
    ) -> Result<i64> {
        queries::count_messages(self, ctx, conversation_id, user_id, start_time, end_time).await
    }

    #[instrument(skip(self, filters), fields(filter_count = filters.len()))]
    async fn search_messages(
        &self,
        ctx: &Ctx,
        filters: &[FilterExpression],
        start_time: Option<DateTime<Utc>>,
        end_time: Option<DateTime<Utc>>,
        limit: i32,
    ) -> Result<Vec<Message>> {
        search::search_messages(self, ctx, filters, start_time, end_time, limit).await
    }

    #[instrument(skip(self, attributes, tags), fields(message_id))]
    async fn update_message_attributes(
        &self,
        ctx: &Ctx,
        message_id: &str,
        attributes: HashMap<String, String>,
        tags: Vec<String>,
    ) -> Result<()> {
        writes::update_message_attributes(self, ctx, message_id, attributes, tags).await
    }

    #[instrument(skip(self))]
    async fn list_all_tags(&self, ctx: &Ctx) -> Result<Vec<String>> {
        let app_id = app_id_from_ctx(ctx)?;
        // 从 extra JSONB 中提取所有 tags
        let rows = sqlx::query(
            r#"
	            SELECT DISTINCT jsonb_array_elements_text(extra->'tags') as tag
	            FROM messages
	            WHERE app_id = $1 AND extra->'tags' IS NOT NULL
	            "#,
        )
        .bind(app_id)
        .fetch_all(&self.base.pool)
        .await
        .db_context("Failed to list tags")?;

        let mut tags = Vec::new();
        for row in rows {
            if let Ok(tag) = row.try_get::<String, _>("tag") {
                tags.push(tag);
            }
        }

        Ok(tags)
    }

    #[instrument(skip(self), fields(message_id))]
    async fn query_message_operations(
        &self,
        ctx: &Ctx,
        message_id: &str,
    ) -> Result<Vec<crate::domain::aggregate::Event>> {
        let app_id = app_id_from_ctx(ctx)?;
        let rows = sqlx::query(
            r#"
            SELECT id, app_id, operation_type, operator_id, target_user_id,
                   operation_data, timestamp, metadata
            FROM message_operation_history
            WHERE app_id = $1 AND message_id = $2
            ORDER BY timestamp ASC, id ASC
            "#,
        )
        .bind(app_id)
        .bind(message_id)
        .fetch_all(&self.base.pool)
        .await
        .db_context("query message operation history")?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let id: i64 = row.try_get("id").db_context("operation id")?;
            let app_id: String = row.try_get("app_id").db_context("operation app_id")?;
            let operation_type: String =
                row.try_get("operation_type").db_context("operation type")?;
            let operator_id: String = row
                .try_get::<Option<String>, _>("operator_id")
                .db_context("operation operator_id")?
                .unwrap_or_default();
            let timestamp: DateTime<Utc> =
                row.try_get("timestamp").db_context("operation timestamp")?;
            let operation_data: Option<Value> = row.try_get("operation_data").ok();
            let metadata: Option<Value> = row.try_get("metadata").ok();
            let payload = serde_json::json!({
                "operation_type": operation_type,
                "target_user_id": row.try_get::<Option<String>, _>("target_user_id").ok().flatten(),
                "operation_data": operation_data,
                "metadata": metadata,
            });
            out.push(Event {
                app_id,
                conversation_id: String::new(),
                seq: id.max(0) as u64,
                r#type: event_type_from_operation_type(&operation_type),
                created_at_ms: Some(timestamp.timestamp_millis()),
                operator_id,
                event_seq: None,
                request_id: None,
                payload_bytes: Some(serde_json::to_vec(&payload)?),
            });
        }
        Ok(out)
    }

    #[instrument(skip(self), fields(message_id))]
    async fn query_message_edit_history(
        &self,
        ctx: &Ctx,
        message_id: &str,
    ) -> Result<Vec<crate::domain::aggregate::EditHistoryEntry>> {
        let app_id = app_id_from_ctx(ctx)?;
        let rows = sqlx::query(
            r#"
            SELECT edit_version, content, editor_id, edited_at, reason, show_edited_mark
            FROM message_edit_history
            WHERE app_id = $1 AND message_id = $2
            ORDER BY edit_version ASC
            "#,
        )
        .bind(app_id)
        .bind(message_id)
        .fetch_all(&self.base.pool)
        .await
        .db_context("query message edit history")?;

        rows.into_iter()
            .map(|row| {
                Ok(crate::domain::aggregate::EditHistoryEntry {
                    edit_version: row.try_get("edit_version").db_context("edit_version")?,
                    content_bytes: row.try_get("content").db_context("edit content")?,
                    edited_at: row.try_get("edited_at").ok(),
                    editor_id: row.try_get("editor_id").db_context("editor_id")?,
                    reason: row.try_get("reason").ok(),
                    show_edited_mark: row.try_get("show_edited_mark").unwrap_or(true),
                })
            })
            .collect()
    }

    #[instrument(skip(self), fields(message_id))]
    async fn query_message_read_records(
        &self,
        ctx: &Ctx,
        message_id: &str,
    ) -> Result<Vec<crate::domain::aggregate::ReadListEntry>> {
        let app_id = app_id_from_ctx(ctx)?;
        let rows = sqlx::query(
            r#"
            SELECT user_id, read_at, burned_at
            FROM message_read_records
            WHERE app_id = $1 AND message_id = $2
            ORDER BY read_at ASC
            "#,
        )
        .bind(app_id)
        .bind(message_id)
        .fetch_all(&self.base.pool)
        .await
        .db_context("query message read records")?;

        rows.into_iter()
            .map(|row| {
                Ok(ReadListEntry {
                    user_id: row.try_get("user_id").db_context("read user_id")?,
                    read_at: row.try_get("read_at").ok(),
                    burned_at: row.try_get("burned_at").ok(),
                })
            })
            .collect()
    }

    #[instrument(skip(self), fields(message_id, user_id))]
    async fn query_message_visibility(
        &self,
        ctx: &Ctx,
        message_id: &str,
        user_id: &str,
    ) -> Result<Option<crate::domain::aggregate::VisibilityStatus>> {
        let app_id = app_id_from_ctx(ctx)?;
        let row = sqlx::query(
            r#"
            SELECT visibility_status
            FROM message_visibility
            WHERE app_id = $1
              AND message_id = $2
              AND (scope = 2 OR (scope = 1 AND user_id = $3))
            ORDER BY scope DESC, changed_at DESC
            LIMIT 1
            "#,
        )
        .bind(app_id)
        .bind(message_id)
        .bind(user_id)
        .fetch_optional(&self.base.pool)
        .await
        .db_context("query message visibility")?;

        Ok(row.and_then(
            |row| match row.try_get::<i32, _>("visibility_status").ok()? {
                0 => Some(VisibilityStatus::Visible),
                1 => Some(VisibilityStatus::Hidden),
                2 => Some(VisibilityStatus::Deleted),
                _ => None,
            },
        ))
    }

    #[instrument(skip(self), fields(message_id))]
    async fn query_message_reactions(
        &self,
        ctx: &Ctx,
        message_id: &str,
    ) -> Result<Vec<crate::domain::aggregate::ReactionItem>> {
        let app_id = app_id_from_ctx(ctx)?;
        let rows = sqlx::query(
            r#"
            SELECT emoji, user_ids, count, last_updated
            FROM message_reactions
            WHERE app_id = $1 AND message_id = $2
            ORDER BY last_updated DESC
            "#,
        )
        .bind(app_id)
        .bind(message_id)
        .fetch_all(&self.base.pool)
        .await
        .db_context("Failed to query message reactions")?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let emoji: String = row.try_get("emoji").db_context("reaction emoji")?;
            let user_ids: Vec<String> = row.try_get("user_ids").unwrap_or_default();
            let count: i32 = row.try_get("count").unwrap_or(0);
            let last_updated: Option<DateTime<Utc>> = row.try_get("last_updated").ok();
            out.push(ReactionItem {
                emoji,
                user_ids,
                count,
                last_updated,
            });
        }
        Ok(out)
    }

    #[instrument(skip(self), fields(message_id))]
    async fn query_message_marks(&self, ctx: &Ctx, message_id: &str) -> Result<Vec<MarkEntry>> {
        let app_id = app_id_from_ctx(ctx)?;
        let rows = sqlx::query(
            r#"
            SELECT user_id, mark_type, color, marked_at
            FROM marked_messages
            WHERE app_id = $1 AND message_id = $2
            ORDER BY marked_at DESC
            "#,
        )
        .bind(app_id)
        .bind(message_id)
        .fetch_all(&self.base.pool)
        .await
        .db_context("query message marks")?;

        rows.into_iter()
            .map(|row| {
                Ok(MarkEntry {
                    user_id: row.try_get("user_id").db_context("mark user_id")?,
                    mark_type: row.try_get("mark_type").db_context("mark_type")?,
                    color: row.try_get("color").ok(),
                    marked_at: row.try_get("marked_at").ok(),
                })
            })
            .collect()
    }

    #[instrument(skip(self, draft), fields(task_id = %draft.task_id, conversation_id = %draft.conversation_id))]
    async fn create_message_export_task(
        &self,
        ctx: &Ctx,
        draft: MessageExportTaskDraft,
    ) -> Result<String> {
        if app_id_from_ctx(ctx)? != draft.app_id {
            return Err(flare_im_server_runtime::error::FlareError::system(
                "export application mismatch",
            ));
        }
        let work = async {
        let mut tx = self.base.pool.begin().await?;
        sqlx::query("SET LOCAL lock_timeout='250ms'").execute(&mut *tx).await?;
        sqlx::query("SET LOCAL statement_timeout='2s'").execute(&mut *tx).await?;
        let inserted = sqlx::query(
            r#"
            INSERT INTO message_export_tasks (
                app_id, task_id, conversation_id, start_time, end_time, filters,
                requested_by, request_id, trace_id, status, created_at, updated_at
            )
            VALUES ($1, $2, $3, to_timestamp($4::double precision / 1000.0), to_timestamp($5::double precision / 1000.0), $6,
                    $7, $8, $9, 'pending', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            ON CONFLICT (app_id, task_id) DO NOTHING
            "#,
        )
        .bind(&draft.app_id)
        .bind(&draft.task_id)
        .bind(&draft.conversation_id)
        .bind(draft.start_time)
        .bind(draft.end_time)
        .bind(sqlx::types::Json(&draft.filters))
        .bind(&draft.requested_by)
        .bind(&draft.request_id)
        .bind(&draft.trace_id)
        .execute(&mut *tx)
        .await?;
        if inserted.rows_affected() > 0 {
            flare_im_core_service_kit::audit_effects::durable::record(&mut tx, &draft.app_id, "message_export", &draft.task_id, "enqueue").await?;
        } else {
            let same_request: bool = sqlx::query_scalar(
                "SELECT conversation_id = $3
                    AND start_time = to_timestamp($4::double precision / 1000.0)
                    AND end_time = to_timestamp($5::double precision / 1000.0)
                    AND filters = $6
                    AND requested_by IS NOT DISTINCT FROM $7
                   FROM message_export_tasks
                  WHERE app_id = $1 AND task_id = $2",
            )
            .bind(&draft.app_id)
            .bind(&draft.task_id)
            .bind(&draft.conversation_id)
            .bind(draft.start_time)
            .bind(draft.end_time)
            .bind(sqlx::types::Json(&draft.filters))
            .bind(&draft.requested_by)
            .fetch_one(&mut *tx)
            .await?;
            if !same_request {
                return Ok(false);
            }
        }
        tx.commit().await?;
        Ok::<_, sqlx::Error>(true)
        }.await;
        let accepted = work.map_err(|_| {
            flare_im_server_runtime::error::FlareError::system(
                "export source transaction unavailable",
            )
        })?;
        if !accepted {
            return Err(flare_im_server_runtime::error::ErrorBuilder::new(
                flare_im_server_runtime::error::ErrorCode::HttpConflict,
                "idempotency key reused with different export filters",
            )
            .build_error());
        }

        Ok(draft.task_id)
    }

    #[instrument(skip(self, ctx, query), fields(app_id = %query.app_id))]
    async fn query_message_write_ledger(
        &self,
        ctx: &Ctx,
        query: MessageWriteLedgerQuery,
    ) -> Result<(Vec<MessageWriteLedgerEntry>, bool)> {
        let _ = ctx;
        self.base.query_message_write_ledger(query).await
    }

    #[instrument(skip(self), fields(conversation_id))]
    async fn query_pinned_messages(
        &self,
        ctx: &Ctx,
        conversation_id: &str,
    ) -> Result<Vec<crate::domain::aggregate::PinnedMessage>> {
        let app_id = app_id_from_ctx(ctx)?;
        let user_id = user_id_from_ctx(ctx);
        let rows = sqlx::query(
            r#"
            SELECT message_id, pinned_by, scope, owner_user_id, pinned_at, expire_at, reason
            FROM pinned_messages
            WHERE app_id = $1
              AND conversation_id = $2
              AND (scope = $3 OR (scope = $4 AND owner_user_id = $5))
              AND (expire_at IS NULL OR expire_at > CURRENT_TIMESTAMP)
            ORDER BY pinned_at DESC
            "#,
        )
        .bind(app_id)
        .bind(conversation_id)
        .bind(MESSAGE_PIN_SCOPE_CONVERSATION)
        .bind(MESSAGE_PIN_SCOPE_SELF)
        .bind(user_id)
        .fetch_all(&self.base.pool)
        .await
        .db_context("query pinned messages")?;

        rows.into_iter()
            .map(|row| {
                Ok(PinnedMessage {
                    message_id: row.try_get("message_id").db_context("pinned message_id")?,
                    user_id: row.try_get("pinned_by").db_context("pinned_by")?,
                    scope: row.try_get("scope").db_context("pin scope")?,
                    owner_user_id: row
                        .try_get("owner_user_id")
                        .db_context("pin owner_user_id")?,
                    pinned_at: row.try_get("pinned_at").ok(),
                    expire_at: row.try_get("expire_at").ok(),
                    reason: row.try_get("reason").ok(),
                })
            })
            .collect()
    }

    #[instrument(skip(self, event_types), fields(message_id, limit))]
    async fn query_message_events(
        &self,
        ctx: &Ctx,
        message_id: &str,
        event_types: Option<&[EventType]>,
        limit: i32,
        offset: i64,
    ) -> Result<(Vec<Event>, bool)> {
        events::query_message_events(self, ctx, message_id, event_types, limit, offset).await
    }

    #[instrument(
        skip(self, event_type_filter),
        fields(app_id, conversation_id, after_seq, before_seq, limit)
    )]
    async fn query_events(
        &self,
        ctx: &Ctx,
        app_id: &str,
        conversation_id: &str,
        after_seq: i64,
        before_seq: i64,
        limit: i32,
        event_type_filter: Vec<i32>,
    ) -> Result<Vec<Event>> {
        events::query_events(
            self,
            ctx,
            app_id,
            conversation_id,
            after_seq,
            before_seq,
            limit,
            event_type_filter,
        )
        .await
    }

    #[instrument(skip(self), fields(app_id, conversation_id))]
    async fn get_conversation_max_seq(
        &self,
        ctx: &Ctx,
        app_id: &str,
        conversation_id: &str,
    ) -> Result<Option<i64>> {
        let _ = ctx;
        let row = sqlx::query_scalar::<_, Option<i64>>(CONVERSATION_EVENT_HIGH_WATER_SQL)
            .bind(app_id)
            .bind(conversation_id)
            .fetch_one(&self.base.pool)
            .await
            .db_context("get_conversation_max_seq")?;
        Ok(row)
    }

    #[instrument(skip(self), fields(conversation_id))]
    async fn get_conversation_message_head(
        &self,
        ctx: &Ctx,
        conversation_id: &str,
    ) -> Result<Option<ConversationMessageHead>> {
        snapshot::get_conversation_message_head(self, ctx, conversation_id).await
    }

    #[instrument(skip(self), fields(app_id, user_id, conversation_id))]
    async fn get_sync_cursor(
        &self,
        ctx: &Ctx,
        app_id: &str,
        user_id: &str,
        conversation_id: &str,
    ) -> Result<Option<crate::domain::aggregate::SyncCursor>> {
        snapshot::get_sync_cursor(self, ctx, app_id, user_id, conversation_id).await
    }

    #[instrument(skip(self), fields(app_id, user_id))]
    async fn get_sync_snapshot(
        &self,
        ctx: &Ctx,
        app_id: &str,
        _user_id: &str,
        conversation_ids: &[String],
        messages_per_conversation: i32,
    ) -> Result<Vec<(String, Vec<Message>, i64)>> {
        snapshot::get_sync_snapshot(
            self,
            ctx,
            app_id,
            _user_id,
            conversation_ids,
            messages_per_conversation,
        )
        .await
    }

    #[instrument(skip(self), fields(app_id, user_id, conversation_id))]
    async fn update_sync_cursor(
        &self,
        ctx: &Ctx,
        app_id: &str,
        user_id: &str,
        conversation_id: &str,
        last_synced_seq: i64,
        last_synced_ts: i64,
        device_id: Option<&str>,
    ) -> Result<()> {
        snapshot::update_sync_cursor(
            self,
            ctx,
            app_id,
            user_id,
            conversation_id,
            last_synced_seq,
            last_synced_ts,
            device_id,
        )
        .await
    }
}

pub mod base;
#[cfg(test)]
mod conversation_head_pg_tests;
mod events;
#[cfg(test)]
mod export_audit_pg_tests;
#[cfg(test)]
mod locate_messages_pg_tests;
pub mod plugin_card_bindings;
#[cfg(test)]
mod plugin_card_marks_pg_tests;
mod queries;
mod search;
#[cfg(test)]
mod seq_visibility_pg_tests;
mod snapshot;
#[cfg(test)]
mod tests;
mod writes;
