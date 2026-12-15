//! 会话头、同步游标与同步快照。

use super::*;

pub(super) async fn get_conversation_message_head(
    store: &PgMessageStorage,
    ctx: &Ctx,
    conversation_id: &str,
) -> Result<Option<ConversationMessageHead>> {
    let app_id = app_id_from_ctx(ctx)?;
    // 消息与事件共用同一会话 seq 计数器，max_seq 必须取两表 GREATEST，
    // 否则事件占据高位时（如已读回执晚于最后一条消息）水位偏低撞号。
    let row = sqlx::query(
        r#"
        SELECT m.seq AS msg_seq, m.server_id, m.timestamp, e.ev_max
        FROM (
            SELECT MAX(seq) AS ev_max
            FROM events
            WHERE app_id = $1 AND conversation_id = $2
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
            WHERE app_id = $1 AND conversation_id = $2
            ORDER BY created_at DESC NULLS LAST
            LIMIT 1
        ) m ON TRUE
        "#,
    )
    .bind(app_id)
    .bind(conversation_id)
    .fetch_one(&store.base.pool)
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

pub(super) async fn get_sync_cursor(
    store: &PgMessageStorage,
    ctx: &Ctx,
    app_id: &str,
    user_id: &str,
    conversation_id: &str,
) -> Result<Option<crate::domain::aggregate::SyncCursor>> {
    let _ = ctx;
    let row = sqlx::query(
        r#"
        SELECT user_id, conversation_id, last_synced_seq, last_synced_ts
        FROM user_sync_cursor
        WHERE app_id = $1 AND user_id = $2 AND conversation_id = $3
        "#,
    )
    .bind(app_id)
    .bind(user_id)
    .bind(conversation_id)
    .fetch_optional(&store.base.pool)
    .await
    .db_context("get sync cursor")?;

    Ok(row.map(|row| crate::domain::aggregate::SyncCursor {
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

pub(super) async fn get_sync_snapshot(
    store: &PgMessageStorage,
    ctx: &Ctx,
    app_id: &str,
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
	                WHERE app_id = $1
	                GROUP BY conversation_id
	                ORDER BY MAX(seq) DESC
	                LIMIT $2
	                "#,
        )
        .bind(app_id)
        .bind(limit)
        .fetch_all(&store.base.pool)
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
	                WHERE app_id = $1 AND conversation_id = $2
	                ORDER BY seq DESC
	                LIMIT $3
	                "#,
        )
        .bind(app_id)
        .bind(conversation_id)
        .bind(limit)
        .fetch_all(&store.base.pool)
        .await
        .db_context("Failed to query sync snapshot messages")?;

        let mut messages = Vec::with_capacity(rows.len());
        let mut max_seq = 0;

        for row in rows {
            let mut message = store.base.row_to_message(&row)?;
            if !apply_burn_query_visibility(&mut message, false) {
                continue;
            }
            let seq_i64 = message.conversation_seq as i64;
            max_seq = max_seq.max(seq_i64);
            messages.push(message);
        }
        store
            .apply_current_pin_state(
                app_id,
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

#[allow(clippy::too_many_arguments)]
pub(super) async fn update_sync_cursor(
    store: &PgMessageStorage,
    ctx: &Ctx,
    app_id: &str,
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
            app_id, user_id, conversation_id, last_synced_seq,
            last_synced_ts, device_id, updated_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, CURRENT_TIMESTAMP)
        ON CONFLICT (app_id, user_id, conversation_id)
        DO UPDATE SET
            last_synced_seq = EXCLUDED.last_synced_seq,
            last_synced_ts = EXCLUDED.last_synced_ts,
            device_id = EXCLUDED.device_id,
            updated_at = CURRENT_TIMESTAMP
        "#,
    )
    .bind(app_id)
    .bind(user_id)
    .bind(conversation_id)
    .bind(last_synced_seq)
    .bind(last_synced_ts)
    .bind(device_id)
    .execute(&store.base.pool)
    .await
    .db_context("update sync cursor")?;
    Ok(())
}
