//! 消息读取：按时间与按 seq 分页、多会话窗口、单条与计数。

use super::*;

#[allow(clippy::too_many_arguments)]
pub(super) async fn query_messages(
    store: &PgMessageStorage,
    ctx: &Ctx,
    conversation_id: &str,
    user_id: Option<&str>,
    start_time: Option<DateTime<Utc>>,
    end_time: Option<DateTime<Utc>>,
    limit: i32,
    include_burned_placeholder: bool,
) -> Result<Vec<Message>> {
    let app_id = app_id_from_ctx(ctx)?.to_string();
    let start = Instant::now();
    let start_ts = start_time.unwrap_or_else(|| Utc::now() - chrono::Duration::days(7));
    let end_ts = end_time.unwrap_or(Utc::now());
    let limit = limit.clamp(1, 1000);
    let visible_from_seq = store
        .participant_visible_from_seq(&app_id, conversation_id, user_id.unwrap_or_default())
        .await;

    // A user view must check current message visibility. The shared Redis range cache has
    // no user dimension and may still contain a message hidden since the range was cached.
    if user_id.is_none()
        && let Some(cache) = &store.cache
        && let Ok(Some(cached_messages)) = cache
            .get_session_messages(&app_id, conversation_id, start_ts, end_ts, limit)
            .await
    {
        tracing::trace!(
            conversation_id = %conversation_id,
            cached_count = cached_messages.len(),
            "Cache hit: retrieved messages from Redis"
        );

        return visible_cached_messages(
            store,
            ctx,
            &app_id,
            conversation_id,
            cached_messages,
            visible_from_seq,
            include_burned_placeholder,
        )
        .await;
    }

    // 记录缓存未命中
    if let Some(ref metrics) = store.metrics {
        metrics.record_cache_miss("redis");
    }

    // init_v2: messages 列为 INT + channel_id, offline_push_info, extensions；visibility_status 为 INT（1=HIDDEN, 2=DELETED）
    let result = if let Some(uid) = user_id {
        sqlx::query(USER_MESSAGES_BY_TIME_SQL)
            .bind(&app_id)
            .bind(conversation_id)
            .bind(start_ts)
            .bind(end_ts)
            .bind(uid)
            .bind(limit)
            .bind(visible_from_seq)
            .fetch_all(&store.base.pool)
            .await
    } else {
        sqlx::query(SHARED_MESSAGES_BY_TIME_SQL)
            .bind(&app_id)
            .bind(conversation_id)
            .bind(start_ts)
            .bind(end_ts)
            .bind(limit)
            .fetch_all(&store.base.pool)
            .await
    }
    .db_context("Failed to query messages");

    // 记录查询性能指标
    let duration = start.elapsed();
    if let Some(ref metrics) = store.metrics {
        metrics.record_query("query_messages", duration.as_millis() as u64);
    }

    let rows = result?;

    let mut messages = Vec::with_capacity(rows.len());
    for row in rows {
        let mut message = store.base.row_to_message(&row)?;
        if apply_burn_query_visibility(&mut message, include_burned_placeholder) {
            messages.push(message);
        }
    }
    store
        .apply_current_pin_state(
            &app_id,
            conversation_id,
            user_id_from_ctx(ctx),
            &mut messages,
        )
        .await?;

    // 反转顺序，使最旧的消息在前（符合历史消息查询习惯）
    messages.reverse();

    // 回填缓存（异步，不阻塞）
    if user_id.is_none()
        && let Some(cache) = &store.cache
    {
        spawn_range_cache_backfill(cache, &app_id, conversation_id, start_ts, end_ts, &messages);
    }

    Ok(messages)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn query_messages_by_seq(
    store: &PgMessageStorage,
    ctx: &Ctx,
    conversation_id: &str,
    user_id: Option<&str>,
    after_seq: i64,
    before_seq: Option<i64>,
    limit: i32,
    include_burned_placeholder: bool,
) -> Result<Vec<Message>> {
    let app_id = app_id_from_ctx(ctx)?.to_string();
    let limit = limit.clamp(1, 1000);
    let backfill_tail_page = crate::domain::read_repo::is_backfill_tail_page(after_seq, before_seq);

    if user_id.is_none()
        && let Some(cache) = &store.cache
    {
        match cache
            .get_tail_messages_by_seq(&app_id, conversation_id, after_seq, before_seq, limit)
            .await
        {
            Ok(Some(cached_messages)) => {
                if let Some(ref metrics) = store.metrics {
                    metrics.record_cache_hit("redis_tail");
                }

                let mut messages: Vec<Message> = cached_messages
                    .into_iter()
                    .map(|message| message_from_proto(&message))
                    .collect();
                store
                    .apply_current_pin_state(
                        &app_id,
                        conversation_id,
                        user_id_from_ctx(ctx),
                        &mut messages,
                    )
                    .await?;

                return Ok(retain_burn_visible(messages, include_burned_placeholder));
            }
            Ok(None) => {
                if let Some(ref metrics) = store.metrics {
                    metrics.record_cache_miss("redis_tail");
                }
            }
            Err(err) => {
                warn!(
                    error = %err,
                    conversation_id = %conversation_id,
                    "Redis tail cache query failed; falling back to PostgreSQL"
                );
                if let Some(ref metrics) = store.metrics {
                    metrics.record_cache_miss("redis_tail");
                }
            }
        }
    }

    // 构建查询：基于 seq 查询（性能更好），支持多应用
    // 回溯页（after==0 且带 before）按 seq **降序**取"最近 limit 条"再在内存反转为升序——
    // 显式 ORDER BY 方向走 (app_id, conversation_id, seq) 索引；
    // 旧 `ORDER BY CASE WHEN ... THEN -seq ...` 使规划器无法用索引序，每页全范围排序。
    let seq_order = if backfill_tail_page { "DESC" } else { "ASC" };
    let rows = if let Some(uid) = user_id {
        let floor = visible_from_seq_sql("$1", "$2", "$5");
        let sql = format!(
            "SELECT\n{projection}\nFROM messages m\nWHERE m.app_id = $1 AND m.conversation_id = $2 AND m.seq > GREATEST($3, {floor}) AND ($4::BIGINT IS NULL OR m.seq < $4)\nORDER BY m.seq {seq_order}\nLIMIT $6",
            projection = message_row_projection("$5"),
            floor = floor,
            seq_order = seq_order,
        );
        sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&app_id)
            .bind(conversation_id)
            .bind(after_seq)
            .bind(before_seq)
            .bind(uid)
            .bind(limit)
            .fetch_all(&store.base.pool)
            .await
    } else {
        let sql = shared_messages_by_seq_sql(seq_order);
        sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&app_id)
            .bind(conversation_id)
            .bind(after_seq)
            .bind(before_seq)
            .bind(limit)
            .fetch_all(&store.base.pool)
            .await
    }
    .db_context("Failed to query messages by seq")?;

    let mut messages = Vec::with_capacity(rows.len());
    for row in rows {
        let mut message = store.base.row_to_message(&row)?;
        if apply_burn_query_visibility(&mut message, include_burned_placeholder) {
            messages.push(message);
        }
    }
    if backfill_tail_page {
        messages.reverse();
    }
    store
        .apply_current_pin_state(
            &app_id,
            conversation_id,
            user_id_from_ctx(ctx),
            &mut messages,
        )
        .await?;

    Ok(messages)
}

pub(super) async fn query_conversations_message_windows(
    store: &PgMessageStorage,
    ctx: &Ctx,
    targets: &[(String, i64)],
    user_id: Option<&str>,
    per_conversation_limit: i32,
    newest_window: bool,
    include_burned_placeholder: bool,
) -> Result<Vec<(String, Vec<Message>)>> {
    const MAX_WINDOW_CONVERSATIONS: usize = 200;
    let app_id = app_id_from_ctx(ctx)?.to_string();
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
            "SELECT w.* FROM unnest($2::text[], $3::bigint[]) AS t(cid, after_seq)\nCROSS JOIN LATERAL (\nSELECT\n{projection}\nFROM messages m\nWHERE m.app_id = $1 AND m.conversation_id = t.cid AND m.seq > {floor}\nORDER BY m.seq DESC\nLIMIT $4\n) w",
        )
    } else {
        format!(
            "SELECT w.* FROM unnest($2::text[], $3::bigint[]) AS t(cid, after_seq)\nCROSS JOIN LATERAL (\nSELECT\n{projection}\nFROM messages m\nWHERE m.app_id = $1 AND m.conversation_id = t.cid AND m.seq > GREATEST(t.after_seq, {floor})\nORDER BY m.seq ASC\nLIMIT $4\n) w",
        )
    };
    let uid = user_id.unwrap_or_default();
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
        .bind(&app_id)
        .bind(&ids)
        .bind(&after_seqs)
        .bind(limit as i64)
        .bind(uid)
        .fetch_all(&store.base.pool)
        .await
        .db_context("Failed to query conversations message windows")?;

    let mut grouped: HashMap<String, Vec<Message>> = HashMap::with_capacity(ids.len());
    for row in rows {
        let mut message = store.base.row_to_message(&row)?;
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
    store
        .apply_current_pin_state_multi(&app_id, user_id_from_ctx(ctx), &ids, &mut grouped)
        .await?;

    Ok(ids
        .into_iter()
        .map(|conversation_id| {
            let messages = grouped.remove(&conversation_id).unwrap_or_default();
            (conversation_id, messages)
        })
        .collect())
}

pub(super) async fn get_message(
    store: &PgMessageStorage,
    ctx: &Ctx,
    message_id: &str,
) -> Result<Option<Message>> {
    let app_id = app_id_from_ctx(ctx)?.to_string();
    // 1. Query Database
    // Support querying by server_id or client_msg_id
    let row = sqlx::query(
        r#"
        SELECT
            app_id, server_id, conversation_id, GREATEST(COALESCE((messages.extra->'serverEdit'->>'eventSeq')::bigint, 0), COALESCE((SELECT MAX(h.seq) FROM message_operation_history h WHERE h.app_id=messages.app_id AND h.conversation_id=messages.conversation_id AND h.message_id=messages.server_id AND h.operation_type='EVENT_MESSAGE_EDIT'), 0)) AS last_edit_seq, client_msg_id, sender_id, sender_name, sender_avatar,
            channel_id, thread_id, source, seq, timestamp, conversation_type, message_type, content,
            status, burn_enabled, burn_after_read_seconds, burn_status, first_read_at, burn_at, burned_at,
            offline_push_info, extra, extensions, created_at, persisted_at, delivered_at,
            COALESCE((
                SELECT jsonb_agg(
                    jsonb_build_object(
                        'emoji', mr.emoji,
                        'userIds', mr.user_ids,
                        'count', mr.count
                    )
                )
                FROM message_reactions mr
                WHERE mr.app_id = messages.app_id AND mr.message_id = messages.server_id
            ), '[]'::jsonb) AS reactions_json,
            (
                SELECT jsonb_build_object('version', ps.version, 'valuesJson', ps.values_json, 'entity', ps.entity)
                FROM message_plugin_states ps
                WHERE ps.app_id = messages.app_id AND ps.server_msg_id = messages.server_id
            ) AS plugin_shared_state,
            EXISTS (
                SELECT 1 FROM pinned_messages pm
                WHERE pm.app_id = messages.app_id
                  AND pm.conversation_id = messages.conversation_id
                  AND pm.message_id = messages.server_id
                  AND (pm.expire_at IS NULL OR pm.expire_at > CURRENT_TIMESTAMP)
            ) AS is_pinned
	            FROM messages
	            WHERE app_id = $1 AND (server_id = $2 OR client_msg_id = $2)
	            -- A server id match always wins: another sender's client_msg_id may equal it.
	            ORDER BY (server_id = $2) DESC
	            LIMIT 1
	            "#,
    )
    .bind(&app_id)
    .bind(message_id)
    .fetch_optional(&store.base.pool)
    .await
    .db_context("Failed to get message")?;

    match row {
        Some(row) => {
            let mut message = store.base.row_to_message(&row)?;
            let conversation_id = message.conversation_id.clone();
            store
                .apply_current_pin_state(
                    &app_id,
                    &conversation_id,
                    user_id_from_ctx(ctx),
                    std::slice::from_mut(&mut message),
                )
                .await?;

            // 回填缓存（异步，不阻塞）
            if let Some(cache) = &store.cache {
                let cache_clone = std::sync::Arc::clone(cache);
                let message_clone = message.clone();
                let app_id_clone = app_id.clone();
                tokio::spawn(async move {
                    // 转换领域模型消息为 proto 类型
                    let proto_msg = message_to_proto(&message_clone);

                    if let Err(e) = cache_clone.cache_message(&app_id_clone, &proto_msg).await {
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

pub(super) async fn count_messages(
    store: &PgMessageStorage,
    ctx: &Ctx,
    conversation_id: &str,
    user_id: Option<&str>,
    start_time: Option<DateTime<Utc>>,
    end_time: Option<DateTime<Utc>>,
) -> Result<i64> {
    let app_id = app_id_from_ctx(ctx)?;
    let start_ts = start_time.unwrap_or_else(|| Utc::now() - chrono::Duration::days(7));
    let end_ts = end_time.unwrap_or(Utc::now());

    // 修复：使用独立的查询构建器，避免参数绑定冲突
    let query_builder = sqlx::QueryBuilder::new("SELECT COUNT(*) FROM messages WHERE app_id = ");
    let mut query = query_builder;
    query.push_bind(app_id);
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
        query.push("WHERE mv.app_id = messages.app_id ");
        query.push("AND mv.message_id = messages.server_id ");
        query.push("AND mv.visibility_status IN (1, 2) ");
        query.push("AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = ");
        query.push_bind(uid);
        query.push(")))");
    }

    let count: i64 = query
        .build()
        .fetch_one(&store.base.pool)
        .await
        .map(|row| row.get::<i64, _>(0))
        .db_context("Failed to count messages")?;

    Ok(count)
}

/// 共享范围缓存命中后的视角处理：回填置顶状态、按成员历史下限与阅后即焚可见性过滤。
async fn visible_cached_messages(
    store: &PgMessageStorage,
    ctx: &Ctx,
    app_id: &str,
    conversation_id: &str,
    cached_messages: Vec<flare_im_core_protocol::Message>,
    visible_from_seq: i64,
    include_burned_placeholder: bool,
) -> Result<Vec<Message>> {
    // 转换 proto 类型的消息为领域模型类型
    let mut domain_messages: Vec<Message> = cached_messages
        .into_iter()
        .map(|msg| message_from_proto(&msg))
        .collect();
    store
        .apply_current_pin_state(
            app_id,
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
    if let Some(ref metrics) = store.metrics {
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
    Ok(visible)
}

fn spawn_range_cache_backfill(
    cache: &std::sync::Arc<RedisMessageCache>,
    app_id: &str,
    conversation_id: &str,
    start_ts: DateTime<Utc>,
    end_ts: DateTime<Utc>,
    messages: &[Message],
) {
    let cache_clone = std::sync::Arc::clone(cache);
    let messages_clone = messages.to_vec();
    let app_id_clone = app_id.to_string();
    let conversation_id_clone = conversation_id.to_string();
    tokio::spawn(async move {
        // 转换领域模型消息为 proto 类型
        let proto_messages: Vec<flare_im_core_protocol::Message> =
            messages_clone.iter().map(message_to_proto).collect();

        if let Err(e) = cache_clone
            .cache_session_messages(
                &app_id_clone,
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

/// 按 seq 读会话消息（共享视角）；`seq_order` 是 `ASC` 或 `DESC`。
fn shared_messages_by_seq_sql(seq_order: &str) -> String {
    format!(
        r#"
            SELECT app_id, server_id, conversation_id, GREATEST(COALESCE((messages.extra->'serverEdit'->>'eventSeq')::bigint, 0), COALESCE((SELECT MAX(h.seq) FROM message_operation_history h WHERE h.app_id=messages.app_id AND h.conversation_id=messages.conversation_id AND h.message_id=messages.server_id AND h.operation_type='EVENT_MESSAGE_EDIT'), 0)) AS last_edit_seq, client_msg_id, sender_id, sender_name, sender_avatar,
                channel_id, thread_id, source, seq, timestamp, conversation_type, message_type, content,
                status, burn_enabled, burn_after_read_seconds, burn_status, first_read_at, burn_at, burned_at,
                offline_push_info, extra, extensions, created_at, persisted_at, delivered_at,
                COALESCE((
                    SELECT jsonb_agg(
                        jsonb_build_object(
                            'emoji', mr.emoji,
                            'userIds', mr.user_ids,
                            'count', mr.count
                        )
                    )
                    FROM message_reactions mr
                    WHERE mr.app_id = messages.app_id AND mr.message_id = messages.server_id
                ), '[]'::jsonb) AS reactions_json,
                (
                    SELECT jsonb_build_object('version', ps.version, 'valuesJson', ps.values_json, 'entity', ps.entity)
                    FROM message_plugin_states ps
                    WHERE ps.app_id = messages.app_id AND ps.server_msg_id = messages.server_id
                ) AS plugin_shared_state,
                EXISTS (
                    SELECT 1 FROM pinned_messages pm
                    WHERE pm.app_id = messages.app_id
                      AND pm.conversation_id = messages.conversation_id
                      AND pm.message_id = messages.server_id
                      AND (pm.expire_at IS NULL OR pm.expire_at > CURRENT_TIMESTAMP)
                ) AS is_pinned
	                FROM messages
	                WHERE app_id = $1 AND conversation_id = $2 AND seq > $3 AND ($4::BIGINT IS NULL OR seq < $4)
	                ORDER BY seq {seq_order}
	                LIMIT $5
	                "#
    )
}

/// 按阅后即焚的查询可见性过滤（并改写占位）。
fn retain_burn_visible(messages: Vec<Message>, include_burned_placeholder: bool) -> Vec<Message> {
    let mut visible = Vec::with_capacity(messages.len());
    for mut message in messages {
        if apply_burn_query_visibility(&mut message, include_burned_placeholder) {
            visible.push(message);
        }
    }
    visible
}

/// 按时间窗读一个用户可见的消息：被隐藏或删除的行不返回。
const USER_MESSAGES_BY_TIME_SQL: &str = r#"
            SELECT
                m.app_id, m.server_id, m.conversation_id, GREATEST(COALESCE((m.extra->'serverEdit'->>'eventSeq')::bigint, 0), COALESCE((SELECT MAX(h.seq) FROM message_operation_history h WHERE h.app_id=m.app_id AND h.conversation_id=m.conversation_id AND h.message_id=m.server_id AND h.operation_type='EVENT_MESSAGE_EDIT'), 0)) AS last_edit_seq,
                CASE WHEN EXISTS (
                    SELECT 1 FROM message_visibility mv
                    WHERE mv.app_id = m.app_id AND mv.message_id = m.server_id
                      AND mv.visibility_status IN (1, 2)
                      AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = $5))
                ) THEN '' ELSE m.client_msg_id END AS client_msg_id,
                CASE WHEN EXISTS (
                    SELECT 1 FROM message_visibility mv
                    WHERE mv.app_id = m.app_id AND mv.message_id = m.server_id
                      AND mv.visibility_status IN (1, 2)
                      AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = $5))
                ) THEN '' ELSE m.sender_id END AS sender_id,
                CASE WHEN EXISTS (
                    SELECT 1 FROM message_visibility mv
                    WHERE mv.app_id = m.app_id AND mv.message_id = m.server_id
                      AND mv.visibility_status IN (1, 2)
                      AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = $5))
                ) THEN '' ELSE m.sender_name END AS sender_name,
                CASE WHEN EXISTS (
                    SELECT 1 FROM message_visibility mv
                    WHERE mv.app_id = m.app_id AND mv.message_id = m.server_id
                      AND mv.visibility_status IN (1, 2)
                      AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = $5))
                ) THEN '' ELSE m.sender_avatar END AS sender_avatar,
                m.channel_id, m.source, m.seq, m.timestamp, m.conversation_type,
                CASE WHEN EXISTS (
                    SELECT 1 FROM message_visibility mv
                    WHERE mv.app_id = m.app_id AND mv.message_id = m.server_id
                      AND mv.visibility_status IN (1, 2)
                      AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = $5))
                ) THEN 0 ELSE m.message_type END AS message_type,
                CASE WHEN EXISTS (
                    SELECT 1 FROM message_visibility mv
                    WHERE mv.app_id = m.app_id AND mv.message_id = m.server_id
                      AND mv.visibility_status IN (1, 2)
                      AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = $5))
                ) THEN '\x'::bytea ELSE m.content END AS content,
                m.status,
                m.burn_enabled, m.burn_after_read_seconds, m.burn_status, m.first_read_at,
                m.burn_at, m.burned_at,
                CASE WHEN EXISTS (
                    SELECT 1 FROM message_visibility mv
                    WHERE mv.app_id = m.app_id AND mv.message_id = m.server_id
                      AND mv.visibility_status IN (1, 2)
                      AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = $5))
                ) THEN NULL ELSE m.offline_push_info END AS offline_push_info,
                CASE
                    WHEN EXISTS (
                        SELECT 1 FROM message_visibility mv
                        WHERE mv.app_id = m.app_id AND mv.message_id = m.server_id
                          AND mv.visibility_status IN (1, 2)
                          AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = $5))
                    )
                    THEN jsonb_build_object('__sync_skip', 'visibility_filtered')
                    ELSE m.extra
                END AS extra,
                CASE WHEN EXISTS (
                    SELECT 1 FROM message_visibility mv
                    WHERE mv.app_id = m.app_id AND mv.message_id = m.server_id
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
	                FROM messages m
	                WHERE m.app_id = $1 AND m.conversation_id = $2 AND m.timestamp >= $3 AND m.timestamp <= $4
	                  AND m.seq > $7
	                  AND NOT EXISTS (
	                      SELECT 1 FROM message_visibility mv
	                      WHERE mv.app_id = m.app_id AND mv.message_id = m.server_id
	                        AND mv.visibility_status IN (1, 2)
	                        AND (mv.scope = 2 OR (mv.scope = 1 AND mv.user_id = $5))
	                  )
	                ORDER BY m.timestamp DESC, m.seq DESC NULLS LAST
	                LIMIT $6
	                "#;

/// 按时间窗读会话消息（共享视角，不按用户过滤）。
const SHARED_MESSAGES_BY_TIME_SQL: &str = r#"
            SELECT
                app_id, server_id, conversation_id, GREATEST(COALESCE((messages.extra->'serverEdit'->>'eventSeq')::bigint, 0), COALESCE((SELECT MAX(h.seq) FROM message_operation_history h WHERE h.app_id=messages.app_id AND h.conversation_id=messages.conversation_id AND h.message_id=messages.server_id AND h.operation_type='EVENT_MESSAGE_EDIT'), 0)) AS last_edit_seq, client_msg_id, sender_id, sender_name, sender_avatar,
                channel_id, thread_id, source, seq, timestamp, conversation_type, message_type, content,
                status, burn_enabled, burn_after_read_seconds, burn_status, first_read_at, burn_at, burned_at,
                offline_push_info, extra, extensions, created_at, persisted_at, delivered_at,
                COALESCE((
                    SELECT jsonb_agg(
                        jsonb_build_object(
                            'emoji', mr.emoji,
                            'userIds', mr.user_ids,
                            'count', mr.count
                        )
                    )
                    FROM message_reactions mr
                    WHERE mr.app_id = messages.app_id AND mr.message_id = messages.server_id
                ), '[]'::jsonb) AS reactions_json,
                (
                    SELECT jsonb_build_object('version', ps.version, 'valuesJson', ps.values_json, 'entity', ps.entity)
                    FROM message_plugin_states ps
                    WHERE ps.app_id = messages.app_id AND ps.server_msg_id = messages.server_id
                ) AS plugin_shared_state,
                EXISTS (
                    SELECT 1 FROM pinned_messages pm
                    WHERE pm.app_id = messages.app_id
                      AND pm.conversation_id = messages.conversation_id
                      AND pm.message_id = messages.server_id
                      AND (pm.expire_at IS NULL OR pm.expire_at > CURRENT_TIMESTAMP)
                ) AS is_pinned
	                FROM messages
	                WHERE app_id = $1 AND conversation_id = $2 AND timestamp >= $3 AND timestamp <= $4
	                ORDER BY timestamp DESC, seq DESC NULLS LAST
	                LIMIT $5
	                "#;
