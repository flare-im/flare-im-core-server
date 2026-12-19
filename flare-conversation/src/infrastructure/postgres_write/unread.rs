//! 未读、已读位置、回执与消息事件对会话行的影响。

use super::*;

pub(super) async fn retract_message_unread(
    repo: &PostgresConversationRepository,
    ctx: &flare_im_server_runtime::context::Context,
    conversation_id: &str,
    server_msg_id: &str,
) -> Result<()> {
    let app_id = required_app(ctx)?;
    if conversation_id.trim().is_empty() || server_msg_id.trim().is_empty() {
        return Ok(());
    }
    // 大群不物化未读（见 apply_message_event），没有可减的。
    if repo
        .above_precise_unread_threshold(app_id, conversation_id, &*repo.pool)
        .await?
    {
        return Ok(());
    }
    // 只动「还有未读、没读到这条、不是发送者」的成员；重算口径同会话列表的读时重算，另把这条
    // 消息本身排除在外——Writer 改状态与本消费者处理撤回事件谁先谁后不定。只写确实变少的
    // 行：重复投递的撤回事件不改任何行，也不推进 updated_at。
    sqlx::query(
        r#"
        WITH target AS (
            SELECT seq, sender_id
            FROM messages
            WHERE app_id = $1 AND conversation_id = $2 AND server_id = $3
            LIMIT 1
        ),
        recount AS (
            SELECT sp.user_id,
                   LEAST(
                       GREATEST(COALESCE(sp.unread_count, 0), 0),
                       (
                           SELECT COUNT(1)::INT
                           FROM (
                               SELECT 1
                               FROM messages m
                               WHERE m.app_id = sp.app_id
                                 AND m.conversation_id = sp.conversation_id
                                 AND m.seq > GREATEST(
                                     COALESCE(sp.last_read_seq, 0),
                                     COALESCE(sp.visible_from_seq, 0),
                                     COALESCE(sp.last_sync_seq, 0),
                                     sp.history_cleared_through_seq,
                                     c.history_cleared_through_seq
                                 )
                                 AND m.sender_id <> sp.user_id
                                 AND m.server_id <> $3
                                 AND NOT (COALESCE(m.status, 1) = ANY($4))
                               LIMIT GREATEST(COALESCE(sp.unread_count, 0), 0)
                           ) remaining
                       )
                   ) AS next_unread
            FROM conversation_participants sp
            JOIN conversations c ON c.app_id = sp.app_id
                AND c.conversation_id = sp.conversation_id
            CROSS JOIN target
            WHERE sp.app_id = $1
              AND sp.conversation_id = $2
              AND NOT COALESCE(sp.is_deleted, false)
              AND COALESCE(sp.unread_count, 0) > 0
              AND GREATEST(COALESCE(sp.last_read_seq, 0), COALESCE(sp.last_sync_seq, 0),
                  sp.history_cleared_through_seq, c.history_cleared_through_seq) < target.seq
              AND sp.user_id <> target.sender_id
        )
        UPDATE conversation_participants sp
        SET unread_count = recount.next_unread,
            updated_at = CURRENT_TIMESTAMP
        FROM recount
        WHERE sp.app_id = $1
          AND sp.conversation_id = $2
          AND sp.user_id = recount.user_id
          AND recount.next_unread < COALESCE(sp.unread_count, 0)
        "#,
    )
    .bind(app_id)
    .bind(conversation_id)
    .bind(server_msg_id)
    .bind(UNREAD_EXCLUDED_STATUSES.as_slice())
    .execute(&*repo.pool)
    .await
    .map_err(|e| {
        map_infra_error(
            e,
            ErrorCode::DatabaseError,
            "Failed to recompute unread after a retracted message",
        )
    })?;
    Ok(())
}

/// 推进本人已读位置并按推进区间扣减未读；返回推进前后的位置与未读供日志。
const MARK_AS_READ_SQL: &str = r#"
        WITH conv_state AS (
            SELECT
                COALESCE(sp.last_read_seq, 0) AS prev_read_seq,
                -- 隐藏会话时清掉的那段不在未读里，扣减不能再扣它。
                GREATEST(
                    COALESCE(sp.last_sync_seq, 0),
                    COALESCE(sp.visible_from_seq, 0),
                    sp.history_cleared_through_seq,
                    COALESCE(c.history_cleared_through_seq, 0)
                ) AS list_floor_seq,
                COALESCE(sp.unread_count, 0) AS prev_unread_count,
                GREATEST(
                    COALESCE(c.last_message_seq, 0),
                    COALESCE(mx.max_seq, 0),
                    $1
                ) AS max_seq
            FROM conversation_participants sp
            LEFT JOIN conversations c
                ON c.app_id = sp.app_id
               AND c.conversation_id = sp.conversation_id
            LEFT JOIN LATERAL (
                SELECT m.seq AS max_seq
                FROM messages m
                WHERE m.app_id = sp.app_id
                  AND m.conversation_id = sp.conversation_id
                ORDER BY m.seq DESC
                LIMIT 1
            ) mx ON TRUE
            WHERE sp.app_id = $2
              AND sp.conversation_id = $3
              AND sp.user_id = $4
        ),
        target AS (
            SELECT
                prev_read_seq,
                list_floor_seq,
                prev_unread_count,
                max_seq,
                LEAST(
                    GREATEST(
                        prev_read_seq,
                        $1
                    ),
                    max_seq
                ) AS next_read_seq
            FROM conv_state
        )
        UPDATE conversation_participants sp
        SET
            last_read_seq = target.next_read_seq,
            unread_count = CASE
                WHEN target.next_read_seq <= target.prev_read_seq THEN GREATEST(target.prev_unread_count, 0)
                WHEN target.next_read_seq >= target.max_seq THEN 0
                ELSE GREATEST(
                    target.prev_unread_count - COALESCE((
                        SELECT COUNT(1)::INT
                        FROM messages m
                        WHERE m.app_id = $2
                          AND m.conversation_id = $3
                          AND m.seq > GREATEST(target.prev_read_seq, target.list_floor_seq)
                          AND m.seq <= target.next_read_seq
                          AND m.sender_id <> $4
                          AND NOT (COALESCE(m.status, 1) = ANY($5))
                    ), 0),
                    0
                )
            END,
            updated_at = CURRENT_TIMESTAMP
        FROM target
        WHERE sp.app_id = $2
          AND sp.conversation_id = $3
          AND sp.user_id = $4
        RETURNING
            target.prev_read_seq AS prev_read_seq,
            target.next_read_seq AS next_read_seq,
            target.max_seq AS max_seq,
            target.prev_unread_count AS prev_unread_count,
            sp.unread_count AS next_unread_count
        "#;

pub(super) async fn mark_as_read(
    repo: &PostgresConversationRepository,
    ctx: &flare_im_server_runtime::context::Context,
    conversation_id: &str,
    seq: i64,
) -> Result<()> {
    let app_id = required_app(ctx)?;
    let user_id = require_user_id(ctx)?;
    // 更新 conversation_participants 的 last_read_seq 和 unread_count（init_v2 列名）
    let updated = sqlx::query(MARK_AS_READ_SQL)
        .bind(seq)
        .bind(app_id)
        .bind(conversation_id)
        .bind(&user_id)
        .bind(UNREAD_EXCLUDED_STATUSES.as_slice())
        .fetch_optional(&*repo.pool)
        .await
        .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "Failed to mark as read"))?;

    if let Some(row) = updated {
        let prev_read_seq = row.get::<i64, _>("prev_read_seq");
        let next_read_seq = row.get::<i64, _>("next_read_seq");
        let max_seq = row.get::<i64, _>("max_seq");
        let prev_unread_count = row.get::<i32, _>("prev_unread_count");
        let next_unread_count = row.get::<i32, _>("next_unread_count");
        debug!(
            user_id = %user_id,
            conversation_id = %conversation_id,
            seq,
            prev_read_seq,
            next_read_seq,
            max_seq,
            prev_unread_count,
            next_unread_count,
            "Marked messages as read"
        );
    } else {
        debug!(
            user_id = %user_id,
            conversation_id = %conversation_id,
            seq,
            "Marked messages as read skipped (participant not found)"
        );
    }

    Ok(())
}

pub(super) async fn apply_message_event(
    repo: &PostgresConversationRepository,
    ctx: &flare_im_server_runtime::context::Context,
    conversation_id: &str,
    server_msg_id: &str,
    sender_id: &str,
    seq: i64,
    status: i32,
) -> Result<()> {
    let app_id = required_app(ctx)?;
    if server_msg_id.trim().is_empty() {
        return Err(ErrorBuilder::new(
            ErrorCode::InvalidCommand,
            "Message projection requires a server message ID",
        )
        .build_error());
    }

    let mut tx = repo.pool.begin().await.map_err(|e| {
        map_infra_error(
            e,
            ErrorCode::DatabaseError,
            "Failed to begin message projection",
        )
    })?;
    let claimed = claim_message_projection(
        &mut tx,
        app_id,
        server_msg_id,
        conversation_id,
        sender_id,
        seq,
        status,
    )
    .await?;
    if claimed {
        materialize_message(
            repo,
            &mut tx,
            app_id,
            conversation_id,
            sender_id,
            seq,
            status,
        )
        .await?;
    }
    tx.commit().await.map_err(|e| {
        map_infra_error(
            e,
            ErrorCode::DatabaseError,
            "Failed to commit message projection",
        )
    })?;
    Ok(())
}

async fn claim_message_projection(
    tx: &mut sqlx::PgConnection,
    app_id: &str,
    server_msg_id: &str,
    conversation_id: &str,
    sender_id: &str,
    seq: i64,
    status: i32,
) -> Result<bool> {
    // The source can be replayed after broker retention, so this receipt does not expire.
    let claimed = sqlx::query(
        r#"
        INSERT INTO command_idempotency (
            app_id, actor_kind, actor_id, operation, request_key, fingerprint, outcome, expires_at
        )
        VALUES (
            $1, 'service', 'conversation', 'flare.conversation.apply_message_event', $2,
            sha256(convert_to(jsonb_build_array($3::text, $4::text, $5::bigint, $6::int)::text, 'UTF8')),
            ''::bytea, 'infinity'
        )
        ON CONFLICT (app_id, actor_kind, actor_id, operation, request_key) DO NOTHING
        "#,
    )
    .bind(app_id)
    .bind(server_msg_id)
    .bind(conversation_id)
    .bind(sender_id)
    .bind(seq)
    .bind(status)
    .execute(&mut *tx)
    .await
    .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "Failed to claim message projection"))?;
    if claimed.rows_affected() != 0 {
        return Ok(true);
    }

    let matches = sqlx::query_scalar::<_, bool>(
        r#"
        SELECT EXISTS (
            SELECT 1 FROM command_idempotency
            WHERE app_id = $1 AND actor_kind = 'service' AND actor_id = 'conversation'
              AND operation = 'flare.conversation.apply_message_event' AND request_key = $2
              AND fingerprint = sha256(convert_to(
                  jsonb_build_array($3::text, $4::text, $5::bigint, $6::int)::text, 'UTF8'
              ))
        )
        "#,
    )
    .bind(app_id)
    .bind(server_msg_id)
    .bind(conversation_id)
    .bind(sender_id)
    .bind(seq)
    .bind(status)
    .fetch_one(&mut *tx)
    .await
    .map_err(|e| {
        map_infra_error(
            e,
            ErrorCode::DatabaseError,
            "Failed to read message projection receipt",
        )
    })?;
    if !matches {
        return Err(ErrorBuilder::new(
            ErrorCode::InvalidCommand,
            "Message projection ID reused with different inputs",
        )
        .build_error());
    }
    Ok(false)
}

async fn materialize_message(
    repo: &PostgresConversationRepository,
    tx: &mut sqlx::PgConnection,
    app_id: &str,
    conversation_id: &str,
    sender_id: &str,
    seq: i64,
    status: i32,
) -> Result<()> {
    let conversation = sqlx::query(
        r#"
        UPDATE conversations
        SET last_message_seq = GREATEST(COALESCE(last_message_seq, 0), $1),
            updated_at = CURRENT_TIMESTAMP
        WHERE app_id = $2 AND conversation_id = $3
        "#,
    )
    .bind(seq)
    .bind(app_id)
    .bind(conversation_id)
    .execute(&mut *tx)
    .await
    .map_err(|e| {
        map_infra_error(
            e,
            ErrorCode::DatabaseError,
            "Failed to advance conversation seq",
        )
    })?;
    if conversation.rows_affected() == 0 {
        return Err(ErrorBuilder::new(
            ErrorCode::ServiceUnavailable,
            "Conversation not available for message projection",
        )
        .build_error());
    }

    // 超过阈值的会话在读时计算未读，仍提交消息回执与最高序号。
    if repo
        .above_precise_unread_threshold(app_id, conversation_id, &mut *tx)
        .await?
    {
        return Ok(());
    }

    // 逐成员物化，排除发送者、已撤回或已删除的消息、已读下限。
    sqlx::query(
        r#"
        UPDATE conversation_participants sp
        SET
            unread_count = CASE
                WHEN sp.user_id = $4 THEN COALESCE(sp.unread_count, 0)
                WHEN $5 = ANY($6) THEN COALESCE(sp.unread_count, 0)
                WHEN GREATEST(
                    COALESCE(sp.last_read_seq, 0),
                    COALESCE(sp.last_sync_seq, 0),
                    COALESCE(sp.visible_from_seq, 0),
                    sp.history_cleared_through_seq,
                    c.history_cleared_through_seq
                ) >= $1
                    THEN COALESCE(sp.unread_count, 0)
                ELSE COALESCE(sp.unread_count, 0) + 1
            END,
            updated_at = CURRENT_TIMESTAMP
        FROM conversations c
        WHERE sp.app_id = $2
          AND sp.conversation_id = $3
          AND c.app_id = sp.app_id
          AND c.conversation_id = sp.conversation_id
          AND NOT COALESCE(sp.is_deleted, false)
        "#,
    )
    .bind(seq)
    .bind(app_id)
    .bind(conversation_id)
    .bind(sender_id)
    .bind(status)
    .bind(UNREAD_EXCLUDED_STATUSES.as_slice())
    .execute(&mut *tx)
    .await
    .map_err(|e| {
        map_infra_error(
            e,
            ErrorCode::DatabaseError,
            "Failed to apply message event for unread update",
        )
    })?;

    Ok(())
}

impl PostgresConversationRepository {
    /// 会话成员是否超过精确未读阈值(`large_conversation_precise_unread_threshold`):有界计数,
    /// 最多读「阈值+1」行即停(LIMIT)。不对全群 COUNT(*)(O(成员) 扫描,实测 10 万群病态计划
    /// 钉核),也不依赖不可靠的 conversations.member_count(实测大群该列为 0)。超阈值的会话不物化
    /// 每个成员的未读。阈值为 0 时不分大小群。
    async fn above_precise_unread_threshold<'e>(
        &self,
        app_id: &str,
        conversation_id: &str,
        executor: impl sqlx::PgExecutor<'e>,
    ) -> Result<bool> {
        let precise_unread_threshold = self.settings.large_conversation_precise_unread_threshold;
        if precise_unread_threshold <= 0 {
            return Ok(false);
        }
        let capped: i64 = sqlx::query_scalar(
            r#"
            SELECT COUNT(*)::BIGINT
            FROM (
                SELECT 1
                FROM conversation_participants
                WHERE app_id = $1
                  AND conversation_id = $2
                  AND NOT COALESCE(is_deleted, false)
                LIMIT $3
            ) capped
            "#,
        )
        .bind(app_id)
        .bind(conversation_id)
        .bind(i64::from(precise_unread_threshold) + 1)
        .fetch_one(executor)
        .await
        .map_err(|e| {
            map_infra_error(
                e,
                ErrorCode::DatabaseError,
                "Failed to probe conversation size",
            )
        })?;
        Ok(capped > i64::from(precise_unread_threshold))
    }
}
