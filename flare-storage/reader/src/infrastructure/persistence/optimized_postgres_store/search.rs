//! 消息搜索。

use super::*;

pub(super) async fn search_messages(
    store: &PgMessageStorage,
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
        .fetch_all(&store.base.pool)
        .await
        .db_context("Failed to search messages")?;

    let mut messages = Vec::with_capacity(rows.len());
    for row in rows {
        messages.push(store.base.row_to_message(&row)?);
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
        store
            .apply_current_pin_state(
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
