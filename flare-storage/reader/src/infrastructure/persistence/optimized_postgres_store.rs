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

use crate::domain::model::{
    ConversationMessageHead, Event, EventType, FilterExpression, MarkEntry, Message,
    MessageExportTaskDraft, MessageUpdate, MessageWriteLedgerEntry, MessageWriteLedgerQuery,
    PinnedMessageInfo, ReactionItem, ReadListEntry, VisibilityStatus,
};
use crate::domain::repository::message_storage::MessageStorage;
use crate::infrastructure::convert::{
    event_from_proto, event_type_to_proto_i32, message_from_proto, message_to_proto,
};
use crate::infrastructure::persistence::DbResultExt;
use crate::infrastructure::persistence::event_stream_row::proto_event_from_events_row;
use crate::infrastructure::persistence::plugin_card_bindings::PostgresPluginCardBindings;
use crate::infrastructure::persistence::postgres_base::PostgresBaseStorage;
use crate::infrastructure::persistence::redis_cache::RedisMessageCache;
use flare_im_core_contracts::Ctx;
use flare_proto::common::event::Payload as ProtoEventPayload;
use flare_proto::common::{ContentVisibility, Event as ProtoEvent, MessageStatus};

// TODO: 暂时使用占位符类型，等 monitoring 模块实现后再替换
// use crate::infrastructure::monitoring::performance_metrics::PerformanceMetrics;
#[derive(Debug, Clone)]
pub struct PerformanceMetrics {}

impl PerformanceMetrics {
    pub fn record_cache_hit(&self, _cache_type: &str) {}
    pub fn record_cache_miss(&self, _cache_type: &str) {}
    pub fn record_query(&self, _query_type: &str, _duration_ms: u64) {}
}

/// 读路径的租户只取上下文（签名读由签名上下文带来）。缺租户即 `InvalidParameter`，在发出 SQL
/// 之前返回，不再按租户 "0" 去读租户 0 的数据（W12-T）；显式的 "0" 照常。
fn tenant_id_from_ctx(ctx: &Ctx) -> Result<&str> {
    ctx.tenant_id()
        .filter(|tenant_id| !tenant_id.trim().is_empty())
        .ok_or_else(|| {
            flare_im_server_runtime::flare_err!(
                flare_im_server_runtime::error::ErrorCode::InvalidParameter,
                "tenant required to read messages"
            )
        })
}

const MESSAGE_PIN_SCOPE_CONVERSATION: i32 = 0;
const MESSAGE_PIN_SCOPE_SELF: i32 = 1;
const CONVERSATION_EVENT_HIGH_WATER_SQL: &str =
    "SELECT MAX(seq) FROM events WHERE tenant_id = $1 AND conversation_id = $2";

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

fn timestamp_from_datetime(dt: Option<DateTime<Utc>>) -> Option<prost_types::Timestamp> {
    dt.map(|dt| prost_types::Timestamp {
        seconds: dt.timestamp(),
        nanos: dt.timestamp_subsec_nanos() as i32,
    })
}

/// `message_operation_history.operation_type` → 领域事件类型。
///
/// Storage Writer 写的是 proto `flare.common.v1.EventType` 的取值名（`EVENT_MESSAGE_RECALL` 等，见
/// Writer `operation_store::operation_type_name`），按 proto 名解析再走与 `events.event_type` 相同的
/// proto → 领域映射。以前这里只认下面的旧名，Writer 写的 `EVENT_*` 全部读成 Custom。
/// `OPERATION_TYPE_*` 是 2026-03（`c1a0804`）之前的 Writer 写的串，小写名是更早的写法，存量行仍按原义读。
pub fn event_type_from_operation_type(operation_type: &str) -> EventType {
    if let Some(proto) = flare_proto::common::EventType::from_str_name(operation_type) {
        return crate::infrastructure::convert::event_type_from_proto_i32(proto as i32);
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
            flare_proto::common::Event {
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
pub struct OptimizedPostgresMessageStorageImpl {
    pub base: PostgresBaseStorage,
    pub cache: Option<Arc<RedisMessageCache>>,
    pub metrics: Option<Arc<PerformanceMetrics>>,
    /// Bindings and projection rules behind the plugin card copy mark.
    plugin_cards: Arc<PostgresPluginCardBindings>,
}

impl OptimizedPostgresMessageStorageImpl {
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
        tenant_id: &str,
        conversation_id: &str,
        user_id: &str,
        messages: &mut [Message],
    ) -> Result<()> {
        self.apply_pin_flags(
            tenant_id,
            user_id,
            &[conversation_id.to_string()],
            messages.iter_mut().collect(),
        )
        .await
    }

    /// [`Self::apply_current_pin_state`] 的批量版：一次查询覆盖多个会话的窗口消息。
    async fn apply_current_pin_state_multi(
        &self,
        tenant_id: &str,
        user_id: &str,
        conversation_ids: &[String],
        grouped: &mut HashMap<String, Vec<Message>>,
    ) -> Result<()> {
        self.apply_pin_flags(
            tenant_id,
            user_id,
            conversation_ids,
            grouped.values_mut().flatten().collect(),
        )
        .await
    }

    /// pin 可见性规则（scope/owner/expire）唯一实现：单会话与批量窗口共用，防谓词漂移。
    async fn apply_pin_flags(
        &self,
        tenant_id: &str,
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
            WHERE tenant_id = $1
              AND conversation_id = ANY($2)
              AND message_id = ANY($3)
              AND (scope = $4 OR (scope = $5 AND owner_user_id = $6))
              AND (expire_at IS NULL OR expire_at > CURRENT_TIMESTAMP)
            "#,
        )
        .bind(tenant_id)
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
        tenant_id: &str,
        conversation_id: &str,
        user_id: &str,
    ) -> i64 {
        if user_id.is_empty() {
            return 0;
        }
        sqlx::query_scalar::<_, i64>(
            "SELECT GREATEST(cp.visible_from_seq, cp.history_cleared_through_seq, c.history_cleared_through_seq) \
             FROM conversation_participants cp JOIN conversations c USING (tenant_id, conversation_id) \
             WHERE cp.tenant_id = $1 AND cp.conversation_id = $2 AND cp.user_id = $3",
        )
        .bind(tenant_id)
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
const MESSAGE_ROW_PROJECTION_WITH_VISIBILITY: &str = r#"                    m.tenant_id, m.server_id, m.conversation_id, GREATEST(COALESCE((m.extra->'serverEdit'->>'eventSeq')::bigint, 0), COALESCE((SELECT MAX(h.seq) FROM message_operation_history h WHERE h.tenant_id=m.tenant_id AND h.conversation_id=m.conversation_id AND h.message_id=m.server_id AND h.operation_type='EVENT_MESSAGE_EDIT'), 0)) AS last_edit_seq,
                    CASE WHEN EXISTS (
                        SELECT 1 FROM message_visibility mv
                        WHERE mv.tenant_id = m.tenant_id AND mv.message_id = m.server_id
                          AND mv.visibility_status IN (1, 2)
                          AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = {uid}))
                    ) THEN '' ELSE m.client_msg_id END AS client_msg_id,
                    CASE WHEN EXISTS (
                        SELECT 1 FROM message_visibility mv
                        WHERE mv.tenant_id = m.tenant_id AND mv.message_id = m.server_id
                          AND mv.visibility_status IN (1, 2)
                          AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = {uid}))
                    ) THEN '' ELSE m.sender_id END AS sender_id,
                    CASE WHEN EXISTS (
                        SELECT 1 FROM message_visibility mv
                        WHERE mv.tenant_id = m.tenant_id AND mv.message_id = m.server_id
                          AND mv.visibility_status IN (1, 2)
                          AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = {uid}))
                    ) THEN '' ELSE m.sender_name END AS sender_name,
                    CASE WHEN EXISTS (
                        SELECT 1 FROM message_visibility mv
                        WHERE mv.tenant_id = m.tenant_id AND mv.message_id = m.server_id
                          AND mv.visibility_status IN (1, 2)
                          AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = {uid}))
                    ) THEN '' ELSE m.sender_avatar END AS sender_avatar,
                    m.channel_id, m.source, m.seq, m.timestamp, m.conversation_type,
                    CASE WHEN EXISTS (
                        SELECT 1 FROM message_visibility mv
                        WHERE mv.tenant_id = m.tenant_id AND mv.message_id = m.server_id
                          AND mv.visibility_status IN (1, 2)
                          AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = {uid}))
                    ) THEN 0 ELSE m.message_type END AS message_type,
                    CASE WHEN EXISTS (
                        SELECT 1 FROM message_visibility mv
                        WHERE mv.tenant_id = m.tenant_id AND mv.message_id = m.server_id
                          AND mv.visibility_status IN (1, 2)
                          AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = {uid}))
                    ) THEN '\x'::bytea ELSE m.content END AS content,
                    m.status,
                    CASE WHEN EXISTS (
                        SELECT 1 FROM message_visibility mv
                        WHERE mv.tenant_id = m.tenant_id AND mv.message_id = m.server_id
                          AND mv.visibility_status IN (1, 2)
                          AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = {uid}))
                    ) THEN NULL ELSE m.offline_push_info END AS offline_push_info,
                    CASE
                        WHEN EXISTS (
                            SELECT 1 FROM message_visibility mv
                            WHERE mv.tenant_id = m.tenant_id AND mv.message_id = m.server_id
                              AND mv.visibility_status IN (1, 2)
                              AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = {uid}))
                        )
                        THEN jsonb_build_object('__sync_skip', 'visibility_filtered')
                        ELSE m.extra
                    END AS extra,
                    CASE WHEN EXISTS (
                        SELECT 1 FROM message_visibility mv
                        WHERE mv.tenant_id = m.tenant_id AND mv.message_id = m.server_id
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
                        WHERE mr.tenant_id = m.tenant_id AND mr.message_id = m.server_id
                    ), '[]'::jsonb) AS reactions_json,
                    (
                        SELECT jsonb_build_object('version', ps.version, 'valuesJson', ps.values_json, 'entity', ps.entity)
                        FROM message_plugin_states ps
                        WHERE ps.tenant_id = m.tenant_id AND ps.server_msg_id = m.server_id
                    ) AS plugin_shared_state,
                    EXISTS (
                        SELECT 1 FROM pinned_messages pm
                        WHERE pm.tenant_id = m.tenant_id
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
/// 命中的是主键 `(tenant_id, conversation_id, user_id)`，规划器走索引单行取值。
fn visible_from_seq_sql(tenant_param: &str, conversation_expr: &str, uid_param: &str) -> String {
    format!(
        "CASE WHEN {uid_param} = '' THEN 0 ELSE COALESCE(( \
           SELECT GREATEST(cp.visible_from_seq, cp.history_cleared_through_seq, c.history_cleared_through_seq) \
           FROM conversation_participants cp JOIN conversations c USING (tenant_id, conversation_id) \
           WHERE cp.tenant_id = {tenant_param} AND cp.conversation_id = {conversation_expr} \
             AND cp.user_id = {uid_param}), {blocked}) END",
        blocked = i64::MAX,
    )
}

fn apply_burn_query_visibility(message: &mut Message, include_placeholder: bool) -> bool {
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
impl MessageStorage for OptimizedPostgresMessageStorageImpl {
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
        let tenant_id = tenant_id_from_ctx(ctx)?.to_string();
        let start = Instant::now();
        let start_ts = start_time.unwrap_or_else(|| Utc::now() - chrono::Duration::days(7));
        let end_ts = end_time.unwrap_or(Utc::now());
        let limit = limit.clamp(1, 1000);
        let visible_from_seq = self
            .participant_visible_from_seq(&tenant_id, conversation_id, user_id.unwrap_or_default())
            .await;

        // A user view must check current message visibility. The shared Redis range cache has
        // no user dimension and may still contain a message hidden since the range was cached.
        if user_id.is_none()
            && let Some(cache) = &self.cache
            && let Ok(Some(cached_messages)) = cache
                .get_session_messages(&tenant_id, conversation_id, start_ts, end_ts, limit)
                .await
        {
            tracing::trace!(
                conversation_id = %conversation_id,
                cached_count = cached_messages.len(),
                "Cache hit: retrieved messages from Redis"
            );

            // 转换 proto 类型的消息为领域模型类型
            let mut domain_messages: Vec<Message> = cached_messages
                .into_iter()
                .map(|msg| message_from_proto(&msg))
                .collect();
            self.apply_current_pin_state(
                &tenant_id,
                conversation_id,
                user_id_from_ctx(ctx),
                &mut domain_messages,
            )
            .await?;

            tracing::trace!(
                conversation_id = %conversation_id,
                cached_count = domain_messages.len(),
                "Cache hit: retrieved messages from Redis"
            );

            // 记录缓存命中指标
            if let Some(ref metrics) = self.metrics {
                metrics.record_cache_hit("redis");
            }

            let mut visible = Vec::with_capacity(domain_messages.len());
            for mut message in domain_messages {
                // 缓存跨用户共享，成员历史下限只能在这里按视角过滤。
                if (message.conversation_seq as i64) <= visible_from_seq {
                    continue;
                }
                if apply_burn_query_visibility(&mut message, include_burned_placeholder) {
                    visible.push(message);
                }
            }
            return Ok(visible);
        }

        // 记录缓存未命中
        if let Some(ref metrics) = self.metrics {
            metrics.record_cache_miss("redis");
        }

        // init_v2: messages 列为 INT + channel_id, offline_push_info, extensions；visibility_status 为 INT（1=HIDDEN, 2=DELETED）
        let result = if let Some(uid) = user_id {
            sqlx::query(
                r#"
                SELECT
                    m.tenant_id, m.server_id, m.conversation_id, GREATEST(COALESCE((m.extra->'serverEdit'->>'eventSeq')::bigint, 0), COALESCE((SELECT MAX(h.seq) FROM message_operation_history h WHERE h.tenant_id=m.tenant_id AND h.conversation_id=m.conversation_id AND h.message_id=m.server_id AND h.operation_type='EVENT_MESSAGE_EDIT'), 0)) AS last_edit_seq,
                    CASE WHEN EXISTS (
                        SELECT 1 FROM message_visibility mv
                        WHERE mv.tenant_id = m.tenant_id AND mv.message_id = m.server_id
                          AND mv.visibility_status IN (1, 2)
                          AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = $5))
                    ) THEN '' ELSE m.client_msg_id END AS client_msg_id,
                    CASE WHEN EXISTS (
                        SELECT 1 FROM message_visibility mv
                        WHERE mv.tenant_id = m.tenant_id AND mv.message_id = m.server_id
                          AND mv.visibility_status IN (1, 2)
                          AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = $5))
                    ) THEN '' ELSE m.sender_id END AS sender_id,
                    CASE WHEN EXISTS (
                        SELECT 1 FROM message_visibility mv
                        WHERE mv.tenant_id = m.tenant_id AND mv.message_id = m.server_id
                          AND mv.visibility_status IN (1, 2)
                          AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = $5))
                    ) THEN '' ELSE m.sender_name END AS sender_name,
                    CASE WHEN EXISTS (
                        SELECT 1 FROM message_visibility mv
                        WHERE mv.tenant_id = m.tenant_id AND mv.message_id = m.server_id
                          AND mv.visibility_status IN (1, 2)
                          AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = $5))
                    ) THEN '' ELSE m.sender_avatar END AS sender_avatar,
                    m.channel_id, m.source, m.seq, m.timestamp, m.conversation_type,
                    CASE WHEN EXISTS (
                        SELECT 1 FROM message_visibility mv
                        WHERE mv.tenant_id = m.tenant_id AND mv.message_id = m.server_id
                          AND mv.visibility_status IN (1, 2)
                          AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = $5))
                    ) THEN 0 ELSE m.message_type END AS message_type,
                    CASE WHEN EXISTS (
                        SELECT 1 FROM message_visibility mv
                        WHERE mv.tenant_id = m.tenant_id AND mv.message_id = m.server_id
                          AND mv.visibility_status IN (1, 2)
                          AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = $5))
                    ) THEN '\x'::bytea ELSE m.content END AS content,
                    m.status,
                    CASE WHEN EXISTS (
                        SELECT 1 FROM message_visibility mv
                        WHERE mv.tenant_id = m.tenant_id AND mv.message_id = m.server_id
                          AND mv.visibility_status IN (1, 2)
                          AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = $5))
                    ) THEN NULL ELSE m.offline_push_info END AS offline_push_info,
                    CASE
                        WHEN EXISTS (
                            SELECT 1 FROM message_visibility mv
                            WHERE mv.tenant_id = m.tenant_id AND mv.message_id = m.server_id
                              AND mv.visibility_status IN (1, 2)
                              AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = $5))
                        )
                        THEN jsonb_build_object('__sync_skip', 'visibility_filtered')
                        ELSE m.extra
                    END AS extra,
                    CASE WHEN EXISTS (
                        SELECT 1 FROM message_visibility mv
                        WHERE mv.tenant_id = m.tenant_id AND mv.message_id = m.server_id
                          AND mv.visibility_status IN (1, 2)
                          AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = $5))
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
                        WHERE mr.tenant_id = m.tenant_id AND mr.message_id = m.server_id
                    ), '[]'::jsonb) AS reactions_json,
                    (
                        SELECT jsonb_build_object('version', ps.version, 'valuesJson', ps.values_json, 'entity', ps.entity)
                        FROM message_plugin_states ps
                        WHERE ps.tenant_id = m.tenant_id AND ps.server_msg_id = m.server_id
                    ) AS plugin_shared_state,
                    EXISTS (
                        SELECT 1 FROM pinned_messages pm
                        WHERE pm.tenant_id = m.tenant_id
                          AND pm.conversation_id = m.conversation_id
                          AND pm.message_id = m.server_id
                          AND (pm.expire_at IS NULL OR pm.expire_at > CURRENT_TIMESTAMP)
                    ) AS is_pinned
	                FROM messages m
	                WHERE m.tenant_id = $1 AND m.conversation_id = $2 AND m.timestamp >= $3 AND m.timestamp <= $4
	                  AND m.seq > $7
	                  AND NOT EXISTS (
	                      SELECT 1 FROM message_visibility mv
	                      WHERE mv.tenant_id = m.tenant_id AND mv.message_id = m.server_id
	                        AND mv.visibility_status IN (1, 2)
	                        AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = $5))
	                  )
	                ORDER BY m.timestamp DESC, m.seq DESC NULLS LAST
	                LIMIT $6
	                "#,
            )
            .bind(&tenant_id)
            .bind(conversation_id)
            .bind(start_ts)
            .bind(end_ts)
            .bind(uid)
            .bind(limit)
            .bind(visible_from_seq)
            .fetch_all(&self.base.pool)
            .await
        } else {
            sqlx::query(
                r#"
                SELECT
                    tenant_id, server_id, conversation_id, GREATEST(COALESCE((messages.extra->'serverEdit'->>'eventSeq')::bigint, 0), COALESCE((SELECT MAX(h.seq) FROM message_operation_history h WHERE h.tenant_id=messages.tenant_id AND h.conversation_id=messages.conversation_id AND h.message_id=messages.server_id AND h.operation_type='EVENT_MESSAGE_EDIT'), 0)) AS last_edit_seq, client_msg_id, sender_id, sender_name, sender_avatar,
                    channel_id, thread_id, source, seq, timestamp, conversation_type, message_type, content,
                    status, offline_push_info, extra, extensions, created_at, persisted_at, delivered_at,
                    COALESCE((
                        SELECT jsonb_agg(
                            jsonb_build_object(
                                'emoji', mr.emoji,
                                'userIds', mr.user_ids,
                                'count', mr.count
                            )
                        )
                        FROM message_reactions mr
                        WHERE mr.tenant_id = messages.tenant_id AND mr.message_id = messages.server_id
                    ), '[]'::jsonb) AS reactions_json,
                    (
                        SELECT jsonb_build_object('version', ps.version, 'valuesJson', ps.values_json, 'entity', ps.entity)
                        FROM message_plugin_states ps
                        WHERE ps.tenant_id = messages.tenant_id AND ps.server_msg_id = messages.server_id
                    ) AS plugin_shared_state,
                    EXISTS (
                        SELECT 1 FROM pinned_messages pm
                        WHERE pm.tenant_id = messages.tenant_id
                          AND pm.conversation_id = messages.conversation_id
                          AND pm.message_id = messages.server_id
                          AND (pm.expire_at IS NULL OR pm.expire_at > CURRENT_TIMESTAMP)
                    ) AS is_pinned
	                FROM messages
	                WHERE tenant_id = $1 AND conversation_id = $2 AND timestamp >= $3 AND timestamp <= $4
	                ORDER BY timestamp DESC, seq DESC NULLS LAST
	                LIMIT $5
	                "#,
            )
            .bind(&tenant_id)
            .bind(conversation_id)
            .bind(start_ts)
            .bind(end_ts)
            .bind(limit)
            .fetch_all(&self.base.pool)
            .await
        }
        .db_context("Failed to query messages");

        // 记录查询性能指标
        let duration = start.elapsed();
        if let Some(ref metrics) = self.metrics {
            metrics.record_query("query_messages", duration.as_millis() as u64);
        }

        let rows = result?;

        let mut messages = Vec::with_capacity(rows.len());
        for row in rows {
            let mut message = self.base.row_to_message(&row)?;
            if apply_burn_query_visibility(&mut message, include_burned_placeholder) {
                messages.push(message);
            }
        }
        self.apply_current_pin_state(
            &tenant_id,
            conversation_id,
            user_id_from_ctx(ctx),
            &mut messages,
        )
        .await?;

        // 反转顺序，使最旧的消息在前（符合历史消息查询习惯）
        messages.reverse();

        // 回填缓存（异步，不阻塞）
        if user_id.is_none()
            && let Some(cache) = &self.cache
        {
            let cache_clone = std::sync::Arc::clone(cache);
            let messages_clone = messages.clone();
            let tenant_id_clone = tenant_id.clone();
            let conversation_id_clone = conversation_id.to_string();
            tokio::spawn(async move {
                // 转换领域模型消息为 proto 类型
                let proto_messages: Vec<flare_proto::Message> =
                    messages_clone.iter().map(message_to_proto).collect();

                if let Err(e) = cache_clone
                    .cache_session_messages(
                        &tenant_id_clone,
                        &conversation_id_clone,
                        start_ts,
                        end_ts,
                        &proto_messages,
                    )
                    .await
                {
                    tracing::warn!(
                        error = %e,
                        "Failed to cache messages to Redis (non-blocking)"
                    );
                }
            });
        }

        Ok(messages)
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
        let tenant_id = tenant_id_from_ctx(ctx)?.to_string();
        let limit = limit.clamp(1, 1000);
        let backfill_tail_page =
            crate::domain::repository::is_backfill_tail_page(after_seq, before_seq);

        if user_id.is_none()
            && let Some(cache) = &self.cache
        {
            match cache
                .get_tail_messages_by_seq(&tenant_id, conversation_id, after_seq, before_seq, limit)
                .await
            {
                Ok(Some(cached_messages)) => {
                    if let Some(ref metrics) = self.metrics {
                        metrics.record_cache_hit("redis_tail");
                    }

                    let mut messages: Vec<Message> = cached_messages
                        .into_iter()
                        .map(|message| message_from_proto(&message))
                        .collect();
                    self.apply_current_pin_state(
                        &tenant_id,
                        conversation_id,
                        user_id_from_ctx(ctx),
                        &mut messages,
                    )
                    .await?;

                    let mut visible = Vec::with_capacity(messages.len());
                    for mut message in messages {
                        if apply_burn_query_visibility(&mut message, include_burned_placeholder) {
                            visible.push(message);
                        }
                    }
                    return Ok(visible);
                }
                Ok(None) => {
                    if let Some(ref metrics) = self.metrics {
                        metrics.record_cache_miss("redis_tail");
                    }
                }
                Err(err) => {
                    warn!(
                        error = %err,
                        conversation_id = %conversation_id,
                        "Redis tail cache query failed; falling back to PostgreSQL"
                    );
                    if let Some(ref metrics) = self.metrics {
                        metrics.record_cache_miss("redis_tail");
                    }
                }
            }
        }

        // 构建查询：基于 seq 查询（性能更好），支持多租户
        // 回溯页（after==0 且带 before）按 seq **降序**取"最近 limit 条"再在内存反转为升序——
        // 显式 ORDER BY 方向走 (tenant_id, conversation_id, seq) 索引；
        // 旧 `ORDER BY CASE WHEN ... THEN -seq ...` 使规划器无法用索引序，每页全范围排序。
        let seq_order = if backfill_tail_page { "DESC" } else { "ASC" };
        let rows = if let Some(uid) = user_id {
            let floor = visible_from_seq_sql("$1", "$2", "$5");
            let sql = format!(
                "SELECT\n{projection}\nFROM messages m\nWHERE m.tenant_id = $1 AND m.conversation_id = $2 AND m.seq > GREATEST($3, {floor}) AND ($4::BIGINT IS NULL OR m.seq < $4)\nORDER BY m.seq {seq_order}\nLIMIT $6",
                projection = message_row_projection("$5"),
                floor = floor,
                seq_order = seq_order,
            );
            sqlx::query(&sql)
                .bind(&tenant_id)
                .bind(conversation_id)
                .bind(after_seq)
                .bind(before_seq)
                .bind(uid)
                .bind(limit)
                .fetch_all(&self.base.pool)
                .await
        } else {
            let sql = format!(
                r#"
                SELECT tenant_id, server_id, conversation_id, GREATEST(COALESCE((messages.extra->'serverEdit'->>'eventSeq')::bigint, 0), COALESCE((SELECT MAX(h.seq) FROM message_operation_history h WHERE h.tenant_id=messages.tenant_id AND h.conversation_id=messages.conversation_id AND h.message_id=messages.server_id AND h.operation_type='EVENT_MESSAGE_EDIT'), 0)) AS last_edit_seq, client_msg_id, sender_id, sender_name, sender_avatar,
                    channel_id, thread_id, source, seq, timestamp, conversation_type, message_type, content,
                    status, offline_push_info, extra, extensions, created_at, persisted_at, delivered_at,
                    COALESCE((
                        SELECT jsonb_agg(
                            jsonb_build_object(
                                'emoji', mr.emoji,
                                'userIds', mr.user_ids,
                                'count', mr.count
                            )
                        )
                        FROM message_reactions mr
                        WHERE mr.tenant_id = messages.tenant_id AND mr.message_id = messages.server_id
                    ), '[]'::jsonb) AS reactions_json,
                    (
                        SELECT jsonb_build_object('version', ps.version, 'valuesJson', ps.values_json, 'entity', ps.entity)
                        FROM message_plugin_states ps
                        WHERE ps.tenant_id = messages.tenant_id AND ps.server_msg_id = messages.server_id
                    ) AS plugin_shared_state,
                    EXISTS (
                        SELECT 1 FROM pinned_messages pm
                        WHERE pm.tenant_id = messages.tenant_id
                          AND pm.conversation_id = messages.conversation_id
                          AND pm.message_id = messages.server_id
                          AND (pm.expire_at IS NULL OR pm.expire_at > CURRENT_TIMESTAMP)
                    ) AS is_pinned
	                FROM messages
	                WHERE tenant_id = $1 AND conversation_id = $2 AND seq > $3 AND ($4::BIGINT IS NULL OR seq < $4)
	                ORDER BY seq {seq_order}
	                LIMIT $5
	                "#
            );
            sqlx::query(&sql)
                .bind(&tenant_id)
                .bind(conversation_id)
                .bind(after_seq)
                .bind(before_seq)
                .bind(limit)
                .fetch_all(&self.base.pool)
                .await
        }
        .db_context("Failed to query messages by seq")?;

        let mut messages = Vec::with_capacity(rows.len());
        for row in rows {
            let mut message = self.base.row_to_message(&row)?;
            if apply_burn_query_visibility(&mut message, include_burned_placeholder) {
                messages.push(message);
            }
        }
        if backfill_tail_page {
            messages.reverse();
        }
        self.apply_current_pin_state(
            &tenant_id,
            conversation_id,
            user_id_from_ctx(ctx),
            &mut messages,
        )
        .await?;

        Ok(messages)
    }

    /// 批量窗口：单条 SQL（unnest + LATERAL）取 N 个会话的消息窗口。
    /// 每会话经 `(tenant_id, conversation_id, seq)` 索引只读 limit 行，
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
        const MAX_WINDOW_CONVERSATIONS: usize = 200;
        let tenant_id = tenant_id_from_ctx(ctx)?.to_string();
        let limit = per_conversation_limit.clamp(1, 500);
        let targets: Vec<(String, i64)> = targets
            .iter()
            .filter(|(id, _)| !id.trim().is_empty())
            .take(MAX_WINDOW_CONVERSATIONS)
            .cloned()
            .collect();
        if targets.is_empty() {
            return Ok(Vec::new());
        }
        let ids: Vec<String> = targets.iter().map(|(id, _)| id.clone()).collect();
        let after_seqs: Vec<i64> = targets.iter().map(|(_, after)| *after).collect();

        // LATERAL 内 ORDER BY 方向恒定 → 每会话走索引序只读 limit 行：
        // newest_window：seq DESC 截最新 limit 条（后统一反转为升序）；
        // 增量：seq > after_seq 升序前 limit 条（与 QueryMessagesBySeq 一致）。
        let projection = message_row_projection("$5");
        let floor = visible_from_seq_sql("$1", "t.cid", "$5");
        let sql = if newest_window {
            format!(
                "SELECT w.* FROM unnest($2::text[], $3::bigint[]) AS t(cid, after_seq)\nCROSS JOIN LATERAL (\nSELECT\n{projection}\nFROM messages m\nWHERE m.tenant_id = $1 AND m.conversation_id = t.cid AND m.seq > {floor}\nORDER BY m.seq DESC\nLIMIT $4\n) w",
            )
        } else {
            format!(
                "SELECT w.* FROM unnest($2::text[], $3::bigint[]) AS t(cid, after_seq)\nCROSS JOIN LATERAL (\nSELECT\n{projection}\nFROM messages m\nWHERE m.tenant_id = $1 AND m.conversation_id = t.cid AND m.seq > GREATEST(t.after_seq, {floor})\nORDER BY m.seq ASC\nLIMIT $4\n) w",
            )
        };
        let uid = user_id.unwrap_or_default();
        let rows = sqlx::query(&sql)
            .bind(&tenant_id)
            .bind(&ids)
            .bind(&after_seqs)
            .bind(limit as i64)
            .bind(uid)
            .fetch_all(&self.base.pool)
            .await
            .db_context("Failed to query conversations message windows")?;

        let mut grouped: HashMap<String, Vec<Message>> = HashMap::with_capacity(ids.len());
        for row in rows {
            let mut message = self.base.row_to_message(&row)?;
            if apply_burn_query_visibility(&mut message, include_burned_placeholder) {
                grouped
                    .entry(message.conversation_id.clone())
                    .or_default()
                    .push(message);
            }
        }
        if newest_window {
            // tail 形态返回 DESC，统一为 seq 升序。
            for messages in grouped.values_mut() {
                messages.reverse();
            }
        }
        self.apply_current_pin_state_multi(&tenant_id, user_id_from_ctx(ctx), &ids, &mut grouped)
            .await?;

        Ok(ids
            .into_iter()
            .map(|conversation_id| {
                let messages = grouped.remove(&conversation_id).unwrap_or_default();
                (conversation_id, messages)
            })
            .collect())
    }

    async fn mark_plugin_card_copies(
        &self,
        ctx: &Ctx,
        messages: &mut [&mut dyn crate::domain::model::plugin_card::PluginCardCarrier],
    ) {
        let Ok(tenant_id) = tenant_id_from_ctx(ctx) else {
            // No tenant: the read itself was refused before any message was loaded.
            for message in messages.iter_mut() {
                message
                    .attributes()
                    .remove(crate::domain::model::plugin_card::PLUGIN_CARD_UNBOUND_KEY);
            }
            return;
        };
        crate::domain::model::plugin_card::mark_plugin_card_copies(
            self.plugin_cards.as_ref(),
            tenant_id,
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
        let tenant_id = tenant_id_from_ctx(ctx)?;
        if server_msg_ids.is_empty() {
            return Ok(Vec::new());
        }
        // idx_messages_tenant_server_id 上的一次 ANY 查找：O(ids)，只取两列。
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT server_id, conversation_id FROM messages \
             WHERE tenant_id = $1 AND server_id = ANY($2)",
        )
        .bind(tenant_id)
        .bind(server_msg_ids)
        .fetch_all(&self.base.pool)
        .await
        .db_context("Failed to locate messages")?;
        Ok(rows)
    }

    #[instrument(skip(self), fields(message_id))]
    async fn get_message(&self, ctx: &Ctx, message_id: &str) -> Result<Option<Message>> {
        let tenant_id = tenant_id_from_ctx(ctx)?.to_string();
        // 1. Query Database
        // Support querying by server_id or client_msg_id
        let row = sqlx::query(
            r#"
            SELECT
                tenant_id, server_id, conversation_id, GREATEST(COALESCE((messages.extra->'serverEdit'->>'eventSeq')::bigint, 0), COALESCE((SELECT MAX(h.seq) FROM message_operation_history h WHERE h.tenant_id=messages.tenant_id AND h.conversation_id=messages.conversation_id AND h.message_id=messages.server_id AND h.operation_type='EVENT_MESSAGE_EDIT'), 0)) AS last_edit_seq, client_msg_id, sender_id, sender_name, sender_avatar,
                channel_id, thread_id, source, seq, timestamp, conversation_type, message_type, content,
                status, offline_push_info, extra, extensions, created_at, persisted_at, delivered_at,
                COALESCE((
                    SELECT jsonb_agg(
                        jsonb_build_object(
                            'emoji', mr.emoji,
                            'userIds', mr.user_ids,
                            'count', mr.count
                        )
                    )
                    FROM message_reactions mr
                    WHERE mr.tenant_id = messages.tenant_id AND mr.message_id = messages.server_id
                ), '[]'::jsonb) AS reactions_json,
                (
                    SELECT jsonb_build_object('version', ps.version, 'valuesJson', ps.values_json, 'entity', ps.entity)
                    FROM message_plugin_states ps
                    WHERE ps.tenant_id = messages.tenant_id AND ps.server_msg_id = messages.server_id
                ) AS plugin_shared_state,
                EXISTS (
                    SELECT 1 FROM pinned_messages pm
                    WHERE pm.tenant_id = messages.tenant_id
                      AND pm.conversation_id = messages.conversation_id
                      AND pm.message_id = messages.server_id
                      AND (pm.expire_at IS NULL OR pm.expire_at > CURRENT_TIMESTAMP)
                ) AS is_pinned
	            FROM messages
	            WHERE tenant_id = $1 AND (server_id = $2 OR client_msg_id = $2)
	            -- A server id match always wins: another sender's client_msg_id may equal it.
	            ORDER BY (server_id = $2) DESC
	            LIMIT 1
	            "#,
        )
        .bind(&tenant_id)
        .bind(message_id)
        .fetch_optional(&self.base.pool)
        .await
        .db_context("Failed to get message")?;

        match row {
            Some(row) => {
                let mut message = self.base.row_to_message(&row)?;
                let conversation_id = message.conversation_id.clone();
                self.apply_current_pin_state(
                    &tenant_id,
                    &conversation_id,
                    user_id_from_ctx(ctx),
                    std::slice::from_mut(&mut message),
                )
                .await?;

                // 回填缓存（异步，不阻塞）
                if let Some(cache) = &self.cache {
                    let cache_clone = std::sync::Arc::clone(cache);
                    let message_clone = message.clone();
                    let tenant_id_clone = tenant_id.clone();
                    tokio::spawn(async move {
                        // 转换领域模型消息为 proto 类型
                        let proto_msg = message_to_proto(&message_clone);

                        if let Err(e) = cache_clone
                            .cache_message(&tenant_id_clone, &proto_msg)
                            .await
                        {
                            tracing::warn!(
                                error = %e,
                                "Failed to cache message to Redis (non-blocking)"
                            );
                        }
                    });
                }

                Ok(Some(message))
            }
            None => Ok(None),
        }
    }

    #[instrument(skip(self), fields(message_id))]
    async fn get_message_timestamp(
        &self,
        ctx: &Ctx,
        message_id: &str,
    ) -> Result<Option<DateTime<Utc>>> {
        let tenant_id = tenant_id_from_ctx(ctx)?;
        // 直接查询消息的时间戳，避免加载完整的消息内容
        let row = sqlx::query(
            r#"
	            SELECT timestamp
	            FROM messages
	            WHERE tenant_id = $1 AND server_id = $2
	            LIMIT 1
	            "#,
        )
        .bind(tenant_id)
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
        let tenant_id = tenant_id_from_ctx(ctx)?;
        // 使用 QueryBuilder 构建动态 UPDATE 语句
        let mut query = sqlx::QueryBuilder::new("UPDATE messages SET ");
        let mut has_updates = false;

        // 使用 separated 来添加逗号分隔的 SET 子句
        let mut separated = query.separated(", ");

        if let Some(is_recalled) = updates.is_recalled
            && is_recalled
        {
            separated.push("status = ");
            separated.push_bind(MessageStatus::Recalled as i32);
            has_updates = true;
        }
        if updates.recalled_at.is_some() {
            // init_v2 messages 无 recalled_at 列，忽略
        }
        if let Some(_read_by) = updates.read_by {
            // read_by moved to message_read_records table
            // separated.push("read_by = ");
            // ...
            // has_updates = true;
        }
        if let Some(_operations) = updates.operations {
            // operations moved to message_operation_history table
            // separated.push("operations = ");
            // ...
            // has_updates = true;
        }
        if let Some(_visibility) = updates.visibility {
            // visibility moved to message_visibility table
            // separated.push(r#"visibility = COALESCE(visibility, '{}'::jsonb) || "#);
            // ...
            // has_updates = true;
        }
        if let Some(attributes) = updates.attributes {
            // 更新 extra 中的 attributes（需要合并到 extra JSONB）
            separated.push(r#"extra = COALESCE(extra, '{}'::jsonb) || "#);
            let attrs_json: HashMap<String, Value> = attributes
                .into_iter()
                .map(|(k, v)| (k, Value::String(v)))
                .collect();
            separated.push_bind(serde_json::to_value(&attrs_json)?);
            separated.push("::jsonb");
            has_updates = true;
        }
        if let Some(tags) = updates.tags {
            // 更新 extra 中的 tags
            separated
                .push(r#"extra = COALESCE(extra, '{}'::jsonb) || jsonb_build_object('tags', "#);
            separated.push_bind(serde_json::to_value(&tags)?);
            separated.push(")");
            has_updates = true;
        }
        if let Some(status) = updates.status {
            separated.push("status = ");
            separated.push_bind(status);
            has_updates = true;
        }
        if updates.reactions.is_some() {
            // init_v2: reactions 在 message_reactions 表，不更新 messages 列
        }

        if !has_updates {
            return Ok(());
        }

        // 添加 WHERE 子句
        query.push(" WHERE tenant_id = ");
        query.push_bind(tenant_id);
        query.push(" AND server_id = ");
        query.push_bind(message_id);

        query
            .build()
            .execute(&self.base.pool)
            .await
            .db_context("Failed to update message")?;

        // 更新后清除缓存
        // 注意：需要 conversation_id 才能清除缓存，但这里只有 message_id
        // 实际生产环境可以维护 message_id -> conversation_id 的映射，或通过查询获取
        // 这里暂时不实现缓存失效，因为需要额外的查询开销
        if self.cache.is_some() {
            tracing::trace!(
                message_id = %message_id,
                "Message updated, cache invalidation skipped (requires conversation_id query)"
            );
        }

        Ok(())
    }

    #[instrument(skip(self, message_ids), fields(user_id, visibility))]
    async fn batch_update_visibility(
        &self,
        ctx: &Ctx,
        message_ids: &[String],
        user_id: &str,
        visibility: VisibilityStatus,
    ) -> Result<usize> {
        let tenant_id = tenant_id_from_ctx(ctx)?;
        if message_ids.is_empty() {
            return Ok(0);
        }

        let vis_int = visibility as i32;

        let result = sqlx::query(
            r#"
	            INSERT INTO message_visibility (tenant_id, message_id, user_id, scope, visibility_status, changed_at)
	            SELECT m.tenant_id, m.server_id, $1, 1, $2, CURRENT_TIMESTAMP
	            FROM messages m
	            WHERE m.tenant_id = $3 AND m.server_id = ANY($4)
	            ON CONFLICT (tenant_id, message_id, user_id, scope)
	            DO UPDATE SET visibility_status = EXCLUDED.visibility_status, changed_at = CURRENT_TIMESTAMP
	            "#,
        )
        .bind(user_id)
        .bind(vis_int)
        .bind(tenant_id)
        .bind(message_ids)
        .execute(&self.base.pool)
        .await
        .db_context("Failed to batch update visibility")?;

        Ok(result.rows_affected() as usize)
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
        let tenant_id = tenant_id_from_ctx(ctx)?;
        let start_ts = start_time.unwrap_or_else(|| Utc::now() - chrono::Duration::days(7));
        let end_ts = end_time.unwrap_or(Utc::now());

        // 修复：使用独立的查询构建器，避免参数绑定冲突
        let query_builder =
            sqlx::QueryBuilder::new("SELECT COUNT(*) FROM messages WHERE tenant_id = ");
        let mut query = query_builder;
        query.push_bind(tenant_id);
        query.push(" AND conversation_id = ");
        query.push_bind(conversation_id);
        query.push(" AND timestamp >= ");
        query.push_bind(start_ts);
        query.push(" AND timestamp <= ");
        query.push_bind(end_ts);

        if let Some(uid) = user_id {
            // Filter out hidden/deleted messages for the user
            query.push(" AND NOT EXISTS (");
            query.push("SELECT 1 FROM message_visibility mv ");
            query.push("WHERE mv.tenant_id = messages.tenant_id ");
            query.push("AND mv.message_id = messages.server_id ");
            query.push("AND mv.visibility_status IN (1, 2) ");
            query.push("AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = ");
            query.push_bind(uid);
            query.push(")))");
        }

        let count: i64 = query
            .build()
            .fetch_one(&self.base.pool)
            .await
            .map(|row| row.get::<i64, _>(0))
            .db_context("Failed to count messages")?;

        Ok(count)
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
        let tenant_id = tenant_id_from_ctx(ctx)?;
        let start_ts = start_time.unwrap_or_else(|| Utc::now() - chrono::Duration::days(7));
        let end_ts = end_time.unwrap_or(Utc::now());
        let limit = limit.clamp(1, 1000);

        let mut query = sqlx::QueryBuilder::new(
            r#"
            SELECT
                tenant_id, server_id, conversation_id, GREATEST(COALESCE((messages.extra->'serverEdit'->>'eventSeq')::bigint, 0), COALESCE((SELECT MAX(h.seq) FROM message_operation_history h WHERE h.tenant_id=messages.tenant_id AND h.conversation_id=messages.conversation_id AND h.message_id=messages.server_id AND h.operation_type='EVENT_MESSAGE_EDIT'), 0)) AS last_edit_seq, client_msg_id, sender_id, sender_name, sender_avatar,
                channel_id, thread_id, source, seq, timestamp, conversation_type, message_type, content,
                status, offline_push_info, extra, extensions, created_at, persisted_at, delivered_at,
                COALESCE((
                    SELECT jsonb_agg(
                        jsonb_build_object(
                            'emoji', mr.emoji,
                            'userIds', mr.user_ids,
                            'count', mr.count
                        )
                        ORDER BY mr.last_updated ASC
                    )
                    FROM message_reactions mr
                    WHERE mr.tenant_id = messages.tenant_id
                      AND mr.message_id = messages.server_id
                ), '[]'::jsonb) AS reactions_json,
                (
                    SELECT jsonb_build_object('version', ps.version, 'valuesJson', ps.values_json, 'entity', ps.entity)
                    FROM message_plugin_states ps
                    WHERE ps.tenant_id = messages.tenant_id AND ps.server_msg_id = messages.server_id
                ) AS plugin_shared_state,
                EXISTS (
                    SELECT 1 FROM pinned_messages pm
                    WHERE pm.tenant_id = messages.tenant_id
                      AND pm.conversation_id = messages.conversation_id
                      AND pm.message_id = messages.server_id
                      AND (pm.expire_at IS NULL OR pm.expire_at > CURRENT_TIMESTAMP)
                ) AS is_pinned
            FROM messages
            WHERE tenant_id =
            "#,
        );
        query.push_bind(tenant_id);
        query.push(" AND timestamp >= ");
        query.push_bind(start_ts);
        query.push(" AND timestamp <= ");
        query.push_bind(end_ts);

        for filter in filters {
            let field = filter.field.trim();
            let value = filter.value.trim();
            if field.is_empty() || value.is_empty() {
                continue;
            }
            match field {
                "tenant_id" => {
                    if value != tenant_id {
                        query.push(" AND 1 = 0");
                    }
                }
                "conversation_id" => {
                    query.push(" AND conversation_id = ");
                    query.push_bind(value);
                }
                "sender_id" => {
                    query.push(" AND sender_id = ");
                    query.push_bind(value);
                }
                "channel_id" => {
                    query.push(" AND channel_id = ");
                    query.push_bind(value);
                }
                "client_msg_id" => {
                    query.push(" AND client_msg_id = ");
                    query.push_bind(value);
                }
                "server_id" | "message_id" => {
                    query.push(" AND server_id = ");
                    query.push_bind(value);
                }
                "message_type" => {
                    if let Ok(v) = value.parse::<i32>() {
                        query.push(" AND message_type = ");
                        query.push_bind(v);
                    }
                }
                "conversation_type" => {
                    if let Ok(v) = value.parse::<i32>() {
                        query.push(" AND conversation_type = ");
                        query.push_bind(v);
                    }
                }
                "source" => {
                    if let Ok(v) = value.parse::<i32>() {
                        query.push(" AND source = ");
                        query.push_bind(v);
                    }
                }
                "status" => {
                    if let Ok(v) = value.parse::<i32>() {
                        query.push(" AND status = ");
                        query.push_bind(v);
                    }
                }
                "is_recalled" => {
                    let val = matches!(
                        value.to_ascii_lowercase().as_str(),
                        "true" | "1" | "yes" | "y"
                    );
                    if val {
                        query.push(" AND status = ");
                        query.push_bind(MessageStatus::Recalled as i32);
                    } else {
                        query.push(" AND status != ");
                        query.push_bind(MessageStatus::Recalled as i32);
                    }
                }
                "seq_after" | "after_seq" | "conversation_seq_after" => {
                    if let Ok(v) = value.parse::<i64>() {
                        query.push(" AND seq > ");
                        query.push_bind(v);
                    }
                }
                "seq_from" | "seq_ge" | "conversation_seq_from" => {
                    if let Ok(v) = value.parse::<i64>() {
                        query.push(" AND seq >= ");
                        query.push_bind(v);
                    }
                }
                "seq_before" | "before_seq" | "conversation_seq_before" => {
                    if let Ok(v) = value.parse::<i64>() {
                        query.push(" AND seq < ");
                        query.push_bind(v);
                    }
                }
                "seq_to" | "seq_le" | "conversation_seq_to" => {
                    if let Ok(v) = value.parse::<i64>() {
                        query.push(" AND seq <= ");
                        query.push_bind(v);
                    }
                }
                _ => {
                    tracing::trace!(field, "忽略未支持的消息搜索过滤字段");
                }
            }
        }

        query.push(" ORDER BY timestamp DESC, seq DESC NULLS LAST LIMIT ");
        query.push_bind(limit);

        let rows = query
            .build()
            .fetch_all(&self.base.pool)
            .await
            .db_context("Failed to search messages")?;

        let mut messages = Vec::with_capacity(rows.len());
        for row in rows {
            messages.push(self.base.row_to_message(&row)?);
        }
        let mut indexes_by_conversation: HashMap<String, Vec<usize>> = HashMap::new();
        for (index, message) in messages.iter().enumerate() {
            indexes_by_conversation
                .entry(message.conversation_id.clone())
                .or_default()
                .push(index);
        }
        for (conversation_id, indexes) in indexes_by_conversation {
            let mut subset: Vec<Message> = indexes
                .iter()
                .map(|index| messages[*index].clone())
                .collect();
            self.apply_current_pin_state(
                tenant_id,
                &conversation_id,
                user_id_from_ctx(ctx),
                &mut subset,
            )
            .await?;
            for (index, message) in indexes.into_iter().zip(subset.into_iter()) {
                messages[index].extra = message.extra;
            }
        }

        Ok(messages)
    }

    #[instrument(skip(self, attributes, tags), fields(message_id))]
    async fn update_message_attributes(
        &self,
        ctx: &Ctx,
        message_id: &str,
        attributes: HashMap<String, String>,
        tags: Vec<String>,
    ) -> Result<()> {
        let tenant_id = tenant_id_from_ctx(ctx)?;
        // 更新 extra JSONB 中的 attributes 和 tags
        let mut extra_updates = serde_json::Map::new();

        // 添加 attributes
        for (k, v) in &attributes {
            extra_updates.insert(k.clone(), serde_json::Value::String(v.clone()));
        }

        // 添加 tags
        if !tags.is_empty() {
            extra_updates.insert(
                "tags".to_string(),
                serde_json::Value::Array(
                    tags.iter()
                        .map(|t| serde_json::Value::String(t.clone()))
                        .collect(),
                ),
            );
        }

        sqlx::query(
            r#"
	            UPDATE messages SET extra = COALESCE(extra, '{}'::jsonb) || $1::jsonb
	            WHERE tenant_id = $2 AND server_id = $3
	            "#,
        )
        .bind(serde_json::to_value(&extra_updates)?)
        .bind(tenant_id)
        .bind(message_id)
        .execute(&self.base.pool)
        .await
        .db_context("Failed to update message attributes")?;

        Ok(())
    }

    #[instrument(skip(self))]
    async fn list_all_tags(&self, ctx: &Ctx) -> Result<Vec<String>> {
        let tenant_id = tenant_id_from_ctx(ctx)?;
        // 从 extra JSONB 中提取所有 tags
        let rows = sqlx::query(
            r#"
	            SELECT DISTINCT jsonb_array_elements_text(extra->'tags') as tag
	            FROM messages
	            WHERE tenant_id = $1 AND extra->'tags' IS NOT NULL
	            "#,
        )
        .bind(tenant_id)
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
    ) -> Result<Vec<crate::domain::model::Event>> {
        let tenant_id = tenant_id_from_ctx(ctx)?;
        let rows = sqlx::query(
            r#"
            SELECT id, tenant_id, operation_type, operator_id, target_user_id,
                   operation_data, timestamp, metadata
            FROM message_operation_history
            WHERE tenant_id = $1 AND message_id = $2
            ORDER BY timestamp ASC, id ASC
            "#,
        )
        .bind(tenant_id)
        .bind(message_id)
        .fetch_all(&self.base.pool)
        .await
        .db_context("query message operation history")?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let id: i64 = row.try_get("id").db_context("operation id")?;
            let tenant_id: String = row.try_get("tenant_id").db_context("operation tenant_id")?;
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
                tenant_id,
                conversation_id: String::new(),
                seq: id.max(0) as u64,
                r#type: event_type_from_operation_type(&operation_type),
                created_at: timestamp_from_datetime(Some(timestamp)),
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
    ) -> Result<Vec<crate::domain::model::EditHistoryEntry>> {
        let tenant_id = tenant_id_from_ctx(ctx)?;
        let rows = sqlx::query(
            r#"
            SELECT edit_version, content, editor_id, edited_at, reason, show_edited_mark
            FROM message_edit_history
            WHERE tenant_id = $1 AND message_id = $2
            ORDER BY edit_version ASC
            "#,
        )
        .bind(tenant_id)
        .bind(message_id)
        .fetch_all(&self.base.pool)
        .await
        .db_context("query message edit history")?;

        rows.into_iter()
            .map(|row| {
                Ok(crate::domain::model::EditHistoryEntry {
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
    ) -> Result<Vec<crate::domain::model::ReadListEntry>> {
        let tenant_id = tenant_id_from_ctx(ctx)?;
        let rows = sqlx::query(
            r#"
            SELECT user_id, read_at, burned_at
            FROM message_read_records
            WHERE tenant_id = $1 AND message_id = $2
            ORDER BY read_at ASC
            "#,
        )
        .bind(tenant_id)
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
    ) -> Result<Option<crate::domain::model::VisibilityStatus>> {
        let tenant_id = tenant_id_from_ctx(ctx)?;
        let row = sqlx::query(
            r#"
            SELECT visibility_status
            FROM message_visibility
            WHERE tenant_id = $1
              AND message_id = $2
              AND (scope = 2 OR (scope = 1 AND user_id = $3))
            ORDER BY scope DESC, changed_at DESC
            LIMIT 1
            "#,
        )
        .bind(tenant_id)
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
    ) -> Result<Vec<crate::domain::model::ReactionItem>> {
        let tenant_id = tenant_id_from_ctx(ctx)?;
        let rows = sqlx::query(
            r#"
            SELECT emoji, user_ids, count, last_updated
            FROM message_reactions
            WHERE tenant_id = $1 AND message_id = $2
            ORDER BY last_updated DESC
            "#,
        )
        .bind(tenant_id)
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
        let tenant_id = tenant_id_from_ctx(ctx)?;
        let rows = sqlx::query(
            r#"
            SELECT user_id, mark_type, color, marked_at
            FROM marked_messages
            WHERE tenant_id = $1 AND message_id = $2
            ORDER BY marked_at DESC
            "#,
        )
        .bind(tenant_id)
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
        if tenant_id_from_ctx(ctx)? != draft.tenant_id {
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
                tenant_id, task_id, conversation_id, start_time, end_time, filters,
                requested_by, request_id, trace_id, status, created_at, updated_at
            )
            VALUES ($1, $2, $3, to_timestamp($4::double precision / 1000.0), to_timestamp($5::double precision / 1000.0), $6,
                    $7, $8, $9, 'pending', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            ON CONFLICT (tenant_id, task_id) DO NOTHING
            "#,
        )
        .bind(&draft.tenant_id)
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
            flare_im_core_service_kit::audit_effects::durable::record(&mut tx, &draft.tenant_id, "message_export", &draft.task_id, "enqueue").await?;
        }
        tx.commit().await?;
        Ok::<_, sqlx::Error>(())
        }.await;
        work.map_err(|_| {
            flare_im_server_runtime::error::FlareError::system(
                "export source transaction unavailable",
            )
        })?;

        Ok(draft.task_id)
    }

    #[instrument(skip(self, ctx, query), fields(tenant_id = %query.tenant_id))]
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
    ) -> Result<Vec<crate::domain::model::PinnedMessageInfo>> {
        let tenant_id = tenant_id_from_ctx(ctx)?;
        let user_id = user_id_from_ctx(ctx);
        let rows = sqlx::query(
            r#"
            SELECT message_id, pinned_by, scope, owner_user_id, pinned_at, expire_at, reason
            FROM pinned_messages
            WHERE tenant_id = $1
              AND conversation_id = $2
              AND (scope = $3 OR (scope = $4 AND owner_user_id = $5))
              AND (expire_at IS NULL OR expire_at > CURRENT_TIMESTAMP)
            ORDER BY pinned_at DESC
            "#,
        )
        .bind(tenant_id)
        .bind(conversation_id)
        .bind(MESSAGE_PIN_SCOPE_CONVERSATION)
        .bind(MESSAGE_PIN_SCOPE_SELF)
        .bind(user_id)
        .fetch_all(&self.base.pool)
        .await
        .db_context("query pinned messages")?;

        rows.into_iter()
            .map(|row| {
                Ok(PinnedMessageInfo {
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
        let tenant_id = tenant_id_from_ctx(ctx)?;
        let limit = limit.clamp(1, 500);
        let offset = offset.max(0);

        let message_row = sqlx::query(
            r#"
            SELECT tenant_id, conversation_id, seq
            FROM messages
            WHERE tenant_id = $1
              AND (server_id = $2 OR client_msg_id = $2)
            LIMIT 1
            "#,
        )
        .bind(tenant_id)
        .bind(message_id)
        .fetch_optional(&self.base.pool)
        .await
        .db_context("query message coordinate for event chain")?;

        let Some(message_row) = message_row else {
            return Ok((Vec::new(), false));
        };
        let message_tenant_id: String = message_row
            .try_get("tenant_id")
            .db_context("message tenant_id")?;
        let conversation_id: String = message_row
            .try_get("conversation_id")
            .db_context("message conversation_id")?;
        let message_seq: Option<i64> = message_row.try_get("seq").db_context("message seq")?;
        let Some(message_seq) = message_seq.filter(|seq| *seq > 0) else {
            return Ok((Vec::new(), false));
        };

        let event_type_filter: Vec<i32> = event_types
            .unwrap_or_default()
            .iter()
            .map(|event_type| event_type_to_proto_i32(*event_type))
            .filter(|event_type| *event_type != 0)
            .collect();
        if event_types.is_some() && event_type_filter.is_empty() {
            return Ok((Vec::new(), false));
        }

        let mut b = sqlx::QueryBuilder::new(
            "SELECT seq, event_type, created_at, operator_id, request_id, event_seq, payload FROM events WHERE tenant_id = ",
        );
        b.push_bind(&message_tenant_id);
        b.push(" AND conversation_id = ");
        b.push_bind(&conversation_id);
        b.push(" AND (seq = ");
        b.push_bind(message_seq);
        b.push(" OR event_seq = ");
        b.push_bind(message_seq);
        b.push(")");
        if !event_type_filter.is_empty() {
            b.push(" AND event_type = ANY(");
            b.push_bind(event_type_filter);
            b.push(")");
        }
        b.push(" ORDER BY seq ASC LIMIT ");
        b.push_bind(limit + 1);
        b.push(" OFFSET ");
        b.push_bind(offset);

        let rows = b
            .build()
            .fetch_all(&self.base.pool)
            .await
            .db_context("query message event chain")?;

        let has_more = rows.len() as i32 > limit;
        let mut events = Vec::with_capacity(rows.len().min(limit as usize));
        for row in rows.into_iter().take(limit as usize) {
            events.push(domain_event_from_events_row(&row, &conversation_id)?);
        }

        Ok((events, has_more))
    }

    #[instrument(
        skip(self, event_type_filter),
        fields(tenant_id, conversation_id, after_seq, before_seq, limit)
    )]
    async fn query_events(
        &self,
        ctx: &Ctx,
        tenant_id: &str,
        conversation_id: &str,
        after_seq: i64,
        before_seq: i64,
        limit: i32,
        event_type_filter: Vec<i32>,
    ) -> Result<Vec<Event>> {
        let limit = limit.clamp(1, 500);

        let mut b = sqlx::QueryBuilder::new(
            "SELECT seq, event_type, created_at, operator_id, request_id, event_seq, payload FROM events WHERE tenant_id = ",
        );
        b.push_bind(tenant_id);
        b.push(" AND conversation_id = ");
        b.push_bind(conversation_id);
        b.push(" AND seq > ");
        b.push_bind(after_seq);

        // events 行存的是整条消息 payload，客户端会据此materialize出消息——所以它和
        // 消息查询一样要守成员历史下限，否则时间线挡住了、事件回放又把同样的内容送了回去。
        // 用户身份取自 ctx（这里原先直接 `let _ = ctx;` 丢掉了它），因此不必改 proto。
        // 与消息查询一致地失败关闭：查不到参与者行 = 此刻不在这个会话里，一条都不给。
        let viewer_id = user_id_from_ctx(ctx);
        if !viewer_id.is_empty() {
            b.push(" AND seq > COALESCE((SELECT GREATEST(cp.visible_from_seq, cp.history_cleared_through_seq, c.history_cleared_through_seq) FROM conversation_participants cp JOIN conversations c USING (tenant_id, conversation_id) WHERE cp.tenant_id = ");
            b.push_bind(tenant_id);
            b.push(" AND cp.conversation_id = ");
            b.push_bind(conversation_id);
            b.push(" AND cp.user_id = ");
            b.push_bind(viewer_id.to_string());
            b.push("), ");
            b.push_bind(i64::MAX);
            b.push(")");
            // The archived send event still carries the original body. A user who explicitly
            // requests message events must not bypass a conversation-wide delete.
            b.push(" AND (event_type <> ");
            b.push_bind(flare_proto::common::EventType::EventMessage as i32);
            b.push(" OR NOT EXISTS (SELECT 1 FROM messages m JOIN message_visibility mv ON mv.tenant_id = m.tenant_id AND mv.message_id = m.server_id WHERE m.tenant_id = events.tenant_id AND m.conversation_id = events.conversation_id AND m.seq = events.seq AND mv.scope = 2 AND mv.visibility_status IN (1, 2)))");
        }
        if before_seq > 0 {
            b.push(" AND seq < ");
            b.push_bind(before_seq);
        }
        if !event_type_filter.is_empty() {
            b.push(" AND event_type = ANY(");
            b.push_bind(event_type_filter);
            b.push(")");
        }
        b.push(" ORDER BY seq ASC LIMIT ");
        b.push_bind(limit);

        let rows = b
            .build()
            .fetch_all(&self.base.pool)
            .await
            .db_context("query events by conversation seq")?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let seq: i64 = row.try_get("seq").db_context("row seq")?;
            let event_type: i32 = row.try_get("event_type").db_context("row event_type")?;
            let created_at: DateTime<Utc> =
                row.try_get("created_at").db_context("row created_at")?;
            let operator_id: String = row
                .try_get::<Option<String>, _>("operator_id")
                .db_context("row operator_id")?
                .unwrap_or_default();
            let request_id: Option<String> = row.try_get("request_id").ok();
            let event_seq: Option<i64> = row.try_get("event_seq").ok();
            let payload: Vec<u8> = row.try_get("payload").unwrap_or_default();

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
                    flare_proto::common::Event {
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
            out.push(proto_ev);
        }
        if !viewer_id.is_empty() {
            // The stored edit payload, rather than event_seq, carries its target message ID.
            let edit_targets: Vec<_> = out
                .iter()
                .filter_map(|event| match event.payload.as_ref() {
                    Some(ProtoEventPayload::Edit(edit)) => Some(edit.server_msg_id.clone()),
                    _ => None,
                })
                .collect();
            if !edit_targets.is_empty() {
                let hidden_message_ids = sqlx::query_scalar::<_, String>(
                    r#"
                    SELECT message_id FROM message_visibility
                    WHERE tenant_id = $1 AND message_id = ANY($2)
                      AND scope = 2 AND visibility_status IN (1, 2)
                    "#,
                )
                .bind(tenant_id)
                .bind(edit_targets)
                .fetch_all(&self.base.pool)
                .await
                .db_context("query visibility of replayed message edits")?
                .into_iter()
                .collect();
                redact_deleted_edit_events(&mut out, &hidden_message_ids);
            }
        }
        Ok(out.iter().map(event_from_proto).collect())
    }

    #[instrument(skip(self), fields(tenant_id, conversation_id))]
    async fn get_conversation_max_seq(
        &self,
        ctx: &Ctx,
        tenant_id: &str,
        conversation_id: &str,
    ) -> Result<Option<i64>> {
        let _ = ctx;
        let row = sqlx::query_scalar::<_, Option<i64>>(CONVERSATION_EVENT_HIGH_WATER_SQL)
            .bind(tenant_id)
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
        let tenant_id = tenant_id_from_ctx(ctx)?;
        // 消息与事件共用同一会话 seq 计数器，max_seq 必须取两表 GREATEST，
        // 否则事件占据高位时（如已读回执晚于最后一条消息）水位偏低撞号。
        let row = sqlx::query(
            r#"
            SELECT m.seq AS msg_seq, m.server_id, m.timestamp, e.ev_max
            FROM (
                SELECT MAX(seq) AS ev_max
                FROM events
                WHERE tenant_id = $1 AND conversation_id = $2
            ) e
            LEFT JOIN LATERAL (
                -- 按 created_at DESC(= 压缩 hypertable 的 orderby 列)取最新一条:
                -- 可走 chunk 时间排除 + 压缩段 min/max 元数据,O(1) 级;而 ORDER BY seq DESC
                -- 因 seq 不在压缩 orderby,压缩 chunk 需全解压再排序(十万群实测 76-510ms,
                -- 曾致 seq floor RPC 800ms 超时降级 plain INCR)。max_seq 仍取与 ev_max 的
                -- GREATEST:events 是持久事件流的权威高水位(含所有消息 seq + 事件 seq),
                -- 即便"最新 by 时间"与"最高 seq"因时钟偏斜偶有出入,ev_max 也兜住不会偏低。
                SELECT seq, server_id, timestamp
                FROM messages
                WHERE tenant_id = $1 AND conversation_id = $2
                ORDER BY created_at DESC NULLS LAST
                LIMIT 1
            ) m ON TRUE
            "#,
        )
        .bind(tenant_id)
        .bind(conversation_id)
        .fetch_one(&self.base.pool)
        .await
        .db_context("get_conversation_message_head")?;

        let msg_seq: Option<i64> = row.try_get("msg_seq").ok().flatten();
        let ev_max: Option<i64> = row.try_get("ev_max").ok().flatten();
        if msg_seq.is_none() && ev_max.is_none() {
            return Ok(None);
        }
        let last_message_id: String = row.try_get("server_id").unwrap_or_default();
        let last_at: Option<DateTime<Utc>> = row.try_get("timestamp").ok();
        Ok(Some(ConversationMessageHead {
            max_seq: msg_seq.unwrap_or(0).max(ev_max.unwrap_or(0)),
            last_message_id,
            last_at,
        }))
    }

    #[instrument(skip(self), fields(tenant_id, user_id, conversation_id))]
    async fn get_sync_cursor(
        &self,
        ctx: &Ctx,
        tenant_id: &str,
        user_id: &str,
        conversation_id: &str,
    ) -> Result<Option<crate::domain::model::SyncCursor>> {
        let _ = ctx;
        let row = sqlx::query(
            r#"
            SELECT user_id, conversation_id, last_synced_seq, last_synced_ts
            FROM user_sync_cursor
            WHERE tenant_id = $1 AND user_id = $2 AND conversation_id = $3
            "#,
        )
        .bind(tenant_id)
        .bind(user_id)
        .bind(conversation_id)
        .fetch_optional(&self.base.pool)
        .await
        .db_context("get sync cursor")?;

        Ok(row.map(|row| crate::domain::model::SyncCursor {
            user_id: row
                .try_get("user_id")
                .unwrap_or_else(|_| user_id.to_string()),
            conversation_id: row
                .try_get("conversation_id")
                .unwrap_or_else(|_| conversation_id.to_string()),
            last_seq: row.try_get("last_synced_seq").unwrap_or_default(),
            last_message_id: 0,
            last_timestamp: row.try_get("last_synced_ts").unwrap_or_default(),
        }))
    }

    #[instrument(skip(self), fields(tenant_id, user_id))]
    async fn get_sync_snapshot(
        &self,
        ctx: &Ctx,
        tenant_id: &str,
        _user_id: &str,
        conversation_ids: &[String],
        messages_per_conversation: i32,
    ) -> Result<Vec<(String, Vec<Message>, i64)>> {
        let _ = ctx; // 上下文用于日志追踪

        let limit = messages_per_conversation.clamp(1, 100); // 限制范围 1-100
        let mut results = Vec::new();

        // conversation_ids 为空时，按最近活跃会话回填快照（避免冷启动永远空列表）
        let target_conversation_ids: Vec<String> = if conversation_ids.is_empty() {
            let rows = sqlx::query(
                r#"
	                SELECT conversation_id
	                FROM messages
	                WHERE tenant_id = $1
	                GROUP BY conversation_id
	                ORDER BY MAX(seq) DESC
	                LIMIT $2
	                "#,
            )
            .bind(tenant_id)
            .bind(limit)
            .fetch_all(&self.base.pool)
            .await
            .db_context("Failed to query recent conversations for sync snapshot")?;

            rows.into_iter()
                .filter_map(|row| row.try_get::<String, _>("conversation_id").ok())
                .collect()
        } else {
            conversation_ids.to_vec()
        };

        // 对每个会话查询最新的消息
        for conversation_id in &target_conversation_ids {
            // 查询会话内最新的消息
            let rows = sqlx::query(
                r#"
                SELECT
                    tenant_id, server_id, conversation_id, GREATEST(COALESCE((messages.extra->'serverEdit'->>'eventSeq')::bigint, 0), COALESCE((SELECT MAX(h.seq) FROM message_operation_history h WHERE h.tenant_id=messages.tenant_id AND h.conversation_id=messages.conversation_id AND h.message_id=messages.server_id AND h.operation_type='EVENT_MESSAGE_EDIT'), 0)) AS last_edit_seq, client_msg_id, sender_id, sender_name, sender_avatar,
                    channel_id, thread_id, source, seq, timestamp, conversation_type, message_type, content,
                    status, offline_push_info, extra, extensions, created_at, persisted_at, delivered_at,
                    COALESCE((
                        SELECT jsonb_agg(
                            jsonb_build_object(
                                'emoji', mr.emoji,
                                'userIds', mr.user_ids,
                                'count', mr.count
                            )
                        )
                        FROM message_reactions mr
                        WHERE mr.tenant_id = messages.tenant_id AND mr.message_id = messages.server_id
                    ), '[]'::jsonb) AS reactions_json,
                    (
                        SELECT jsonb_build_object('version', ps.version, 'valuesJson', ps.values_json, 'entity', ps.entity)
                        FROM message_plugin_states ps
                        WHERE ps.tenant_id = messages.tenant_id AND ps.server_msg_id = messages.server_id
                    ) AS plugin_shared_state,
                    EXISTS (
                        SELECT 1 FROM pinned_messages pm
                        WHERE pm.tenant_id = messages.tenant_id
                          AND pm.conversation_id = messages.conversation_id
                          AND pm.message_id = messages.server_id
                          AND (pm.expire_at IS NULL OR pm.expire_at > CURRENT_TIMESTAMP)
                    ) AS is_pinned
	                FROM messages
	                WHERE tenant_id = $1 AND conversation_id = $2
	                ORDER BY seq DESC
	                LIMIT $3
	                "#,
            )
            .bind(tenant_id)
            .bind(conversation_id)
            .bind(limit)
            .fetch_all(&self.base.pool)
            .await
            .db_context("Failed to query sync snapshot messages")?;

            let mut messages = Vec::with_capacity(rows.len());
            let mut max_seq = 0;

            for row in rows {
                let mut message = self.base.row_to_message(&row)?;
                if !apply_burn_query_visibility(&mut message, false) {
                    continue;
                }
                let seq_i64 = message.conversation_seq as i64;
                max_seq = max_seq.max(seq_i64);
                messages.push(message);
            }
            self.apply_current_pin_state(
                tenant_id,
                conversation_id,
                user_id_from_ctx(ctx),
                &mut messages,
            )
            .await?;

            // 反转顺序，使最旧的消息在前
            messages.reverse();

            results.push((conversation_id.clone(), messages, max_seq));
        }

        Ok(results)
    }

    #[instrument(skip(self), fields(tenant_id, user_id, conversation_id))]
    async fn update_sync_cursor(
        &self,
        ctx: &Ctx,
        tenant_id: &str,
        user_id: &str,
        conversation_id: &str,
        last_synced_seq: i64,
        last_synced_ts: i64,
        device_id: Option<&str>,
    ) -> Result<()> {
        let _ = ctx;
        sqlx::query(
            r#"
            INSERT INTO user_sync_cursor (
                tenant_id, user_id, conversation_id, last_synced_seq,
                last_synced_ts, device_id, updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, CURRENT_TIMESTAMP)
            ON CONFLICT (tenant_id, user_id, conversation_id)
            DO UPDATE SET
                last_synced_seq = EXCLUDED.last_synced_seq,
                last_synced_ts = EXCLUDED.last_synced_ts,
                device_id = EXCLUDED.device_id,
                updated_at = CURRENT_TIMESTAMP
            "#,
        )
        .bind(tenant_id)
        .bind(user_id)
        .bind(conversation_id)
        .bind(last_synced_seq)
        .bind(last_synced_ts)
        .bind(device_id)
        .execute(&self.base.pool)
        .await
        .db_context("update sync cursor")?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::{CONVERSATION_EVENT_HIGH_WATER_SQL, OptimizedPostgresMessageStorageImpl};
    use crate::domain::repository::message_storage::MessageStorage;
    use crate::infrastructure::persistence::postgres_base::PostgresBaseStorage;
    use flare_im_core_contracts::Ctx;
    use flare_im_server_runtime::context::Context;
    use flare_im_server_runtime::error::{ErrorCode, FlareError, Result};

    #[test]
    fn conversation_high_water_uses_durable_event_stream() {
        assert!(CONVERSATION_EVENT_HIGH_WATER_SQL.contains("FROM events"));
        assert!(!CONVERSATION_EVENT_HIGH_WATER_SQL.contains("FROM messages"));
    }

    #[test]
    fn replay_masks_only_edits_of_globally_deleted_messages_and_keeps_their_seq() {
        use super::{ProtoEvent, ProtoEventPayload, redact_deleted_edit_events};
        use flare_proto::common::message_content::Content;
        use flare_proto::common::{
            EventType, MessageContent, MessageDeleteEvent, MessageEditEvent, ReactionEvent,
            TextContent,
        };
        use std::collections::HashSet;

        let edit = |seq, id: &str| ProtoEvent {
            conversation_seq: seq,
            r#type: EventType::EventMessageEdit as i32,
            payload: Some(ProtoEventPayload::Edit(MessageEditEvent {
                server_msg_id: id.into(),
                reason: "private edit reason".into(),
                new_content: Some(MessageContent {
                    content: Some(Content::Text(TextContent {
                        text: "edited body".into(),
                        ..Default::default()
                    })),
                }),
                ..Default::default()
            })),
            ..Default::default()
        };
        let mut events = [
            edit(21, "hidden"),
            edit(22, "visible"),
            ProtoEvent {
                payload: Some(ProtoEventPayload::Delete(MessageDeleteEvent {
                    server_msg_id: "hidden".into(),
                    ..Default::default()
                })),
                ..Default::default()
            },
            ProtoEvent {
                payload: Some(ProtoEventPayload::Reaction(ReactionEvent {
                    server_msg_id: "hidden".into(),
                    ..Default::default()
                })),
                ..Default::default()
            },
        ];
        redact_deleted_edit_events(&mut events, &HashSet::from(["hidden".into()]));
        assert_eq!(events[0].conversation_seq, 21);
        assert_eq!(events[0].r#type, EventType::EventMessageEdit as i32);
        assert!(events[0].payload.is_none());
        assert!(matches!(
            events[1].payload,
            Some(ProtoEventPayload::Edit(_))
        ));
        assert!(matches!(
            events[2].payload,
            Some(ProtoEventPayload::Delete(_))
        ));
        assert!(matches!(
            events[3].payload,
            Some(ProtoEventPayload::Reaction(_))
        ));
    }

    fn storage() -> OptimizedPostgresMessageStorageImpl {
        // 端口 1 不监听：真正发出的查询会是连接错误，不会是参数错误。
        let pool = sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(std::time::Duration::from_millis(200))
            .connect_lazy("postgres://flare@127.0.0.1:1/none")
            .expect("lazy pool");
        OptimizedPostgresMessageStorageImpl::new(
            PostgresBaseStorage { pool, cache: None },
            None,
            None,
        )
    }

    /// 读接口的几种代表：经 `tenant_id_from_ctx` 的、以及以前各自写 `unwrap_or("0")` 的三处。
    async fn reads(
        storage: &OptimizedPostgresMessageStorageImpl,
        ctx: &Ctx,
    ) -> Vec<(&'static str, Result<()>)> {
        vec![
            (
                "get_message",
                storage.get_message(ctx, "m1").await.map(drop),
            ),
            ("list_all_tags", storage.list_all_tags(ctx).await.map(drop)),
            (
                "count_messages",
                storage
                    .count_messages(ctx, "c1", None, None, None)
                    .await
                    .map(drop),
            ),
            (
                "search_messages",
                storage
                    .search_messages(ctx, &[], None, None, 10)
                    .await
                    .map(drop),
            ),
            (
                "query_message_events",
                storage
                    .query_message_events(ctx, "m1", None, 10, 0)
                    .await
                    .map(drop),
            ),
        ]
    }

    fn is_tenant_required(error: &FlareError) -> bool {
        error.code() == Some(ErrorCode::InvalidParameter)
            && error.reason().contains("tenant required")
    }

    /// 读路径缺租户（含空白）即 `InvalidParameter`，在发出 SQL 之前返回，不再按租户 "0" 去读
    /// （W12-T）；显式的租户（含 "0"）越过检查去查库，这里得到的是连接错误。
    #[tokio::test]
    async fn reads_require_a_context_tenant_instead_of_reading_tenant_zero() {
        let storage = storage();
        for ctx in [
            Context::with_request_id("req").with_user_id("alice"),
            Context::with_request_id("req")
                .with_user_id("alice")
                .with_tenant_id("  "),
        ] {
            let ctx: Ctx = Arc::new(ctx);
            for (read, result) in reads(&storage, &ctx).await {
                let error = result.expect_err(read);
                assert!(is_tenant_required(&error), "{read}: {error}");
            }
        }

        for tenant in ["0", "tenant-a"] {
            let ctx: Ctx = Arc::new(Context::with_request_id("req").with_tenant_id(tenant));
            for (read, result) in reads(&storage, &ctx).await {
                let error = result.expect_err("no database behind the lazy pool");
                assert!(!is_tenant_required(&error), "{tenant} {read}: {error}");
            }
        }
    }

    /// 操作历史的类型串按 Writer 写的 proto 取值名解析（W12-R）。修复前只认 `OPERATION_TYPE_*`
    /// 与小写名，Writer 写的 `EVENT_*` 全部读成 Custom。期望值照 `event.proto` 写死，不用同一张映射现算。
    #[test]
    fn operation_type_names_written_by_the_writer_map_to_their_event_types() {
        use super::event_type_from_operation_type;
        use crate::domain::model::EventType;

        let cases = [
            ("EVENT_TYPE_UNSPECIFIED", EventType::Unspecified),
            ("EVENT_MESSAGE", EventType::Message),
            ("EVENT_MESSAGE_RECALL", EventType::MessageRecall),
            ("EVENT_MESSAGE_EDIT", EventType::MessageEdit),
            ("EVENT_MESSAGE_DELETE", EventType::MessageDelete),
            ("EVENT_READ_RECEIPT", EventType::ReadReceipt),
            ("EVENT_CONVERSATION_UPDATE", EventType::ConversationUpdate),
            ("EVENT_CONVERSATION_DELETE", EventType::ConversationDelete),
            ("EVENT_REACTION", EventType::Reaction),
            ("EVENT_PIN", EventType::Pin),
            ("EVENT_UNPIN", EventType::Unpin),
            ("EVENT_MARK", EventType::Mark),
            ("EVENT_UNMARK", EventType::Unmark),
            (
                "EVENT_MESSAGE_RETENTION_SCHEDULED",
                EventType::MessageBurnScheduled,
            ),
            ("EVENT_MESSAGE_RETENTION_EXPIRED", EventType::MessageBurned),
            (
                "EVENT_MESSAGE_RETENTION_PURGED",
                EventType::MessageHardDeleted,
            ),
            ("EVENT_CUSTOM", EventType::Custom),
        ];
        for (name, expected) in cases {
            assert_eq!(event_type_from_operation_type(name), expected, "{name}");
        }

        // 2026-03 之前的 Writer 写的旧串照原义读；认不出的串仍归 Custom。
        for (name, expected) in [
            ("OPERATION_TYPE_RECALL", EventType::MessageRecall),
            ("OPERATION_TYPE_REACTION_REMOVE", EventType::Reaction),
            ("unpin", EventType::Unpin),
            ("EVENT_SOMETHING_NEW", EventType::Custom),
            ("", EventType::Custom),
        ] {
            assert_eq!(event_type_from_operation_type(name), expected, "{name}");
        }
    }
}
