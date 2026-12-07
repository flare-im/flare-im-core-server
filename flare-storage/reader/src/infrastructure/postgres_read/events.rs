//! 事件流读取：单条消息的事件与会话事件回放。

use super::*;

pub(super) async fn query_message_events(
    store: &PgMessageStorage,
    ctx: &Ctx,
    message_id: &str,
    event_types: Option<&[EventType]>,
    limit: i32,
    offset: i64,
) -> Result<(Vec<Event>, bool)> {
    let app_id = app_id_from_ctx(ctx)?;
    let limit = limit.clamp(1, 500);
    let offset = offset.max(0);

    let message_row = sqlx::query(
        r#"
        SELECT app_id, conversation_id, seq
        FROM messages
        WHERE app_id = $1
          AND (server_id = $2 OR client_msg_id = $2)
        LIMIT 1
        "#,
    )
    .bind(app_id)
    .bind(message_id)
    .fetch_optional(&store.base.pool)
    .await
    .db_context("query message coordinate for event chain")?;

    let Some(message_row) = message_row else {
        return Ok((Vec::new(), false));
    };
    let message_app_id: String = message_row.try_get("app_id").db_context("message app_id")?;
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
        .map(|event_type| event_type.wire())
        .filter(|event_type| *event_type != 0)
        .collect();
    if event_types.is_some() && event_type_filter.is_empty() {
        return Ok((Vec::new(), false));
    }

    let mut b = sqlx::QueryBuilder::new(
        "SELECT seq, event_type, created_at, operator_id, request_id, event_seq, payload FROM events WHERE app_id = ",
    );
    b.push_bind(&message_app_id);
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
        .fetch_all(&store.base.pool)
        .await
        .db_context("query message event chain")?;

    let has_more = rows.len() as i32 > limit;
    let mut events = Vec::with_capacity(rows.len().min(limit as usize));
    for row in rows.into_iter().take(limit as usize) {
        events.push(domain_event_from_events_row(&row, &conversation_id)?);
    }

    Ok((events, has_more))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn query_events(
    store: &PgMessageStorage,
    ctx: &Ctx,
    app_id: &str,
    conversation_id: &str,
    after_seq: i64,
    before_seq: i64,
    limit: i32,
    event_type_filter: Vec<i32>,
) -> Result<Vec<Event>> {
    let limit = limit.clamp(1, 500);

    let mut b = sqlx::QueryBuilder::new(
        "SELECT seq, event_type, created_at, operator_id, request_id, event_seq, payload FROM events WHERE app_id = ",
    );
    b.push_bind(app_id);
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
        b.push(" AND seq > COALESCE((SELECT GREATEST(cp.visible_from_seq, cp.history_cleared_through_seq, c.history_cleared_through_seq) FROM conversation_participants cp JOIN conversations c USING (app_id, conversation_id) WHERE cp.app_id = ");
        b.push_bind(app_id);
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
        b.push_bind(flare_im_core_protocol_grpc_types::common::EventType::EventMessage as i32);
        b.push(" OR NOT EXISTS (SELECT 1 FROM messages m JOIN message_visibility mv ON mv.app_id = m.app_id AND mv.message_id = m.server_id WHERE m.app_id = events.app_id AND m.conversation_id = events.conversation_id AND m.seq = events.seq AND mv.scope = 2 AND mv.visibility_status IN (1, 2)))");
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
        .fetch_all(&store.base.pool)
        .await
        .db_context("query events by conversation seq")?;

    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        out.push(proto_event_from_row(&row, conversation_id)?);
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
                WHERE app_id = $1 AND message_id = ANY($2)
                  AND scope = 2 AND visibility_status IN (1, 2)
                "#,
            )
            .bind(app_id)
            .bind(edit_targets)
            .fetch_all(&store.base.pool)
            .await
            .db_context("query visibility of replayed message edits")?
            .into_iter()
            .collect();
            redact_deleted_edit_events(&mut out, &hidden_message_ids);
        }
    }
    Ok(out.iter().map(event_from_proto).collect())
}

/// 一行 events 转成 proto 事件；payload 解不开时回一个只带头信息的空壳事件。
fn proto_event_from_row(
    row: &sqlx::postgres::PgRow,
    conversation_id: &str,
) -> Result<flare_im_core_protocol_grpc_types::common::Event> {
    let seq: i64 = row.try_get("seq").db_context("row seq")?;
    let event_type: i32 = row.try_get("event_type").db_context("row event_type")?;
    let created_at: DateTime<Utc> = row.try_get("created_at").db_context("row created_at")?;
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
            flare_im_core_protocol_grpc_types::common::Event {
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
    Ok(proto_ev)
}
