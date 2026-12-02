//! 会话历史：对所有人清空与按保留策略清除。

use super::*;

pub(super) async fn clear_history_for_everyone(
    repo: &PostgresConversationRepository,
    ctx: &flare_im_server_runtime::context::Context,
    conversation_id: &str,
    through_seq: i64,
) -> Result<u64> {
    let app_id = required_app(ctx)?;
    let mut tx = repo.pool.begin().await.map_err(|e| {
        map_infra_error(
            e,
            ErrorCode::DatabaseError,
            "begin conversation history clear",
        )
    })?;
    let cutoff: Option<i64> = sqlx::query_scalar(
        r#"
        UPDATE conversations c
        SET history_cleared_through_seq = GREATEST(
                c.history_cleared_through_seq,
                LEAST($3, GREATEST(
                    COALESCE(c.last_message_seq, 0),
                    COALESCE((SELECT MAX(m.seq) FROM messages m
                        WHERE m.app_id = c.app_id AND m.conversation_id = c.conversation_id), 0)
                ))
            ),
            updated_at = clock_timestamp()
        WHERE c.app_id = $1 AND c.conversation_id = $2
          AND c.lifecycle_state <> 'deleted'
        RETURNING c.history_cleared_through_seq
        "#,
    )
    .bind(app_id)
    .bind(conversation_id)
    .bind(through_seq)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|e| {
        map_infra_error(
            e,
            ErrorCode::DatabaseError,
            "advance conversation history cutoff",
        )
    })?;
    let cutoff = cutoff.ok_or_else(|| {
        ErrorBuilder::new(
            ErrorCode::ServiceUnavailable,
            "conversation is not available",
        )
        .build_error()
    })?;
    sqlx::query(
        r#"
        UPDATE conversation_participants p
        SET unread_count = LEAST(
            GREATEST(COALESCE(p.unread_count, 0), 0),
            (
                SELECT COUNT(*)::INT FROM (
                    SELECT 1 FROM messages m
                    WHERE m.app_id = p.app_id AND m.conversation_id = p.conversation_id
                      AND m.seq > GREATEST(
                          $3, p.history_cleared_through_seq, COALESCE(p.visible_from_seq, 0),
                          COALESCE(p.last_read_seq, 0), COALESCE(p.last_sync_seq, 0)
                      )
                      AND m.sender_id <> p.user_id
                      AND NOT (COALESCE(m.status, 1) = ANY($4))
                    LIMIT GREATEST(COALESCE(p.unread_count, 0), 0)
                ) remaining
            )
        )
        WHERE p.app_id = $1 AND p.conversation_id = $2 AND p.unread_count > 0
        "#,
    )
    .bind(app_id)
    .bind(conversation_id)
    .bind(cutoff)
    .bind(UNREAD_EXCLUDED_STATUSES.as_slice())
    .execute(&mut *tx)
    .await
    .map_err(|e| {
        map_infra_error(
            e,
            ErrorCode::DatabaseError,
            "recompute unread after history clear",
        )
    })?;
    tx.commit().await.map_err(|e| {
        map_infra_error(
            e,
            ErrorCode::DatabaseError,
            "commit conversation history clear",
        )
    })?;
    Ok(cutoff.max(0) as u64)
}

pub(super) async fn purge_history(
    repo: &PostgresConversationRepository,
    ctx: &flare_im_server_runtime::context::Context,
    conversation_id: &str,
    boundary: &HistoryPurgeBoundary,
) -> Result<ConversationHistoryPurge> {
    let app_id = required_app(ctx)?;
    if conversation_id.trim().is_empty() {
        return Err(
            ErrorBuilder::new(ErrorCode::InvalidParameter, "conversation_id is required")
                .build_error(),
        );
    }
    if boundary.epoch_fence.is_none() && boundary.before.is_none() {
        return Err(ErrorBuilder::new(
            ErrorCode::InvalidParameter,
            "a history purge needs a time boundary or an epoch fence",
        )
        .build_error());
    }
    // 与整会话硬删同一组表，只是按边界截断，边界之后写入的消息与事件一条都不碰。
    let mut tx = repo.pool.begin().await.map_err(|e| {
        map_infra_error(
            e,
            ErrorCode::DatabaseError,
            "begin conversation history purge",
        )
    })?;
    let purged = delete_purged_messages(&mut tx, app_id, conversation_id, boundary).await?;
    let purged_ids: Vec<String> = purged.iter().map(|(id, _, _)| id.clone()).collect();
    if !purged_ids.is_empty() {
        delete_purged_pins_and_marks(&mut tx, app_id, conversation_id, &purged_ids).await?;
    }
    delete_purged_events(&mut tx, app_id, conversation_id, boundary, &purged).await?;
    if !purged_ids.is_empty() {
        recompute_unread_after_purge(&mut tx, app_id, conversation_id).await?;
    }
    // 热缓存失效放在提交之前：失败就回滚，调用方重试时这批消息还在库里，
    // RETURNING 能再次拿到同一组 ID；若先提交再失效，失败后重试已无从得知删了哪些。
    if let Some(cache) = &repo.message_cache
        && !purged_ids.is_empty()
    {
        cache
            .invalidate_messages(app_id, conversation_id, &purged_ids)
            .await?;
    }
    tx.commit().await.map_err(|e| {
        map_infra_error(
            e,
            ErrorCode::DatabaseError,
            "commit conversation history purge",
        )
    })?;
    // 提交前到提交这段时间里，reader 仍可能从库里读到这些行并回填缓存；提交后再失效一次。
    // 这一次失败不影响已提交的清除，只记日志。
    if let Some(cache) = &repo.message_cache
        && !purged_ids.is_empty()
        && let Err(error) = cache
            .invalidate_messages(app_id, conversation_id, &purged_ids)
            .await
    {
        tracing::warn!(
            conversation_id = %conversation_id,
            purged_messages = purged_ids.len(),
            error = %error,
            "post-commit storage cache invalidation failed after history purge"
        );
    }
    let outcome = ConversationHistoryPurge {
        purged_messages: purged.len() as u64,
        max_purged_seq: purged
            .iter()
            .map(|(_, seq, _)| (*seq).max(0) as u64)
            .max()
            .unwrap_or(0),
    };
    // 纪元围栏下有多少条是按时间回落删掉的（没有纪元属性的老消息或绕过 PreSend 的
    // 系统消息）：持续不为 0 说明 PreSend 没有给消息打上纪元。清除少见且不可逆，用 info
    // 级：部署默认只输出 info，debug 级时这两个计数在栈上看不到。
    let fenced_messages = purged.iter().filter(|(_, _, fenced)| *fenced).count();
    tracing::info!(
        app_id = %app_id,
        conversation_id = %conversation_id,
        purged_messages = outcome.purged_messages,
        max_purged_seq = outcome.max_purged_seq,
        before_epoch = boundary.epoch_fence.as_ref().map(|fence| fence.before_epoch),
        time_boundary_ms = boundary.before.map(|before| before.timestamp_millis()),
        fenced_messages,
        time_fallback_messages = purged.len() - fenced_messages,
        "Conversation history purged before boundary"
    );
    Ok(outcome)
}

/// 按边界删消息，返回 (server_id, seq, 是否按纪元判定)。
async fn delete_purged_messages(
    tx: &mut sqlx::PgConnection,
    app_id: &str,
    conversation_id: &str,
    boundary: &HistoryPurgeBoundary,
) -> Result<Vec<(String, i64, bool)>> {
    // (server_id, seq, 是否按纪元判定)
    let purged = match &boundary.epoch_fence {
        // 时间边界：messages.created_at 是 ingest 盖的服务端时间。
        None => sqlx::query_as(
            "DELETE FROM messages WHERE app_id = $1 AND conversation_id = $2 AND created_at < $3 \
             RETURNING server_id, seq, FALSE",
        )
        .bind(app_id)
        .bind(conversation_id)
        .bind(boundary.before)
        .fetch_all(&mut *tx)
        .await,
        // 纪元围栏：纪元由业务方在 PreSend 放行时写进消息 attributes（落在 extra），
        // 值是非负整数的消息只看纪元、不看时间，任何一台主机的时钟偏差都影响不到它。
        // 没有纪元（或值不合法：客户端可以自带任意 attributes）的回落到时间边界，
        // 没给时间边界就不删。正则先挡住非数字与超出 BIGINT 的值，CASE 保证只有
        // 通过校验的值才会被转成 BIGINT。
        Some(fence) => {
            sqlx::query_as(
                r#"
            DELETE FROM messages
            WHERE app_id = $1
              AND conversation_id = $2
              AND CASE
                    WHEN COALESCE(extra ->> $3::TEXT, '') ~ '^[0-9]{1,18}$'
                        THEN (extra ->> $3::TEXT)::BIGINT < $4
                    ELSE $5::TIMESTAMPTZ IS NOT NULL AND created_at < $5::TIMESTAMPTZ
                  END
            RETURNING server_id, seq, COALESCE(extra ->> $3::TEXT, '') ~ '^[0-9]{1,18}$'
            "#,
            )
            .bind(app_id)
            .bind(conversation_id)
            .bind(&fence.attribute)
            .bind(fence.before_epoch)
            .bind(boundary.before)
            .fetch_all(&mut *tx)
            .await
        }
    }
    .map_err(|e| {
        map_infra_error(
            e,
            ErrorCode::DatabaseError,
            "Failed to purge conversation messages before boundary",
        )
    })?;
    Ok(purged)
}

async fn delete_purged_pins_and_marks(
    tx: &mut sqlx::PgConnection,
    app_id: &str,
    conversation_id: &str,
    purged_ids: &[String],
) -> Result<()> {
    for stmt in [
        "DELETE FROM pinned_messages WHERE app_id = $1 AND conversation_id = $2 AND message_id = ANY($3)",
        "DELETE FROM marked_messages WHERE app_id = $1 AND conversation_id = $2 AND message_id = ANY($3)",
    ] {
        sqlx::query(stmt)
            .bind(app_id)
            .bind(conversation_id)
            .bind(purged_ids)
            .execute(&mut *tx)
            .await
            .map_err(|e| {
                map_infra_error(
                    e,
                    ErrorCode::DatabaseError,
                    "Failed to purge pins/marks of purged messages",
                )
            })?;
    }
    Ok(())
}

async fn delete_purged_events(
    tx: &mut sqlx::PgConnection,
    app_id: &str,
    conversation_id: &str,
    boundary: &HistoryPurgeBoundary,
    purged: &[(String, i64, bool)],
) -> Result<()> {
    match &boundary.epoch_fence {
        None => {
            sqlx::query(
                "DELETE FROM events WHERE app_id = $1 AND conversation_id = $2 AND created_at < $3",
            )
            .bind(app_id)
            .bind(conversation_id)
            .bind(boundary.before)
            .execute(&mut *tx)
            .await
        }
        // 纪元围栏下事件也不看时间（EVENT_MESSAGE 行的 created_at 还是 storage-writer
        // 的时钟）。事件与消息共用会话 seq：被删消息所在 seq 上的事件随消息一起删；
        // 其余非消息事件（已读、撤回、编辑、反应……）只要 seq 小于剩余最早的消息，
        // 就产生于留下来的第一条消息之前，只可能指向被清除的旧历史，一并删掉；会话里
        // 不剩消息时全部非消息事件都属于旧历史。剩余最早 seq 在删消息之后的新语句里读，
        // 能看到这期间刚提交的新消息。
        Some(_) => {
            let purged_seqs: Vec<i64> = purged.iter().map(|(_, seq, _)| *seq).collect();
            sqlx::query(
                r#"
                DELETE FROM events
                WHERE app_id = $1
                  AND conversation_id = $2
                  AND (
                    seq = ANY($3::BIGINT[])
                    OR (
                      event_type <> 1
                      AND seq < COALESCE(
                        (SELECT MIN(m.seq) FROM messages m
                          WHERE m.app_id = $1 AND m.conversation_id = $2),
                        9223372036854775807
                      )
                    )
                  )
                "#,
            )
            .bind(app_id)
            .bind(conversation_id)
            .bind(&purged_seqs)
            .execute(&mut *tx)
            .await
        }
    }
    .map_err(|e| {
        map_infra_error(
            e,
            ErrorCode::DatabaseError,
            "Failed to purge conversation events before boundary",
        )
    })?;
    Ok(())
}

// 物化的未读数只随新消息 +1、随已读 -N，从不因删消息而减少：不重算的话，
// 旧关系里没读的消息删掉之后红点还一直挂着。按与会话列表读时重算相同的口径
// （已读/可见下限之后、非本人发送、未撤回未删除）数剩下的消息；删消息只会让
// 未读变少，所以取与原值的较小者，并以原值为 LIMIT 封顶，不对长会话整段计数。
async fn recompute_unread_after_purge(
    tx: &mut sqlx::PgConnection,
    app_id: &str,
    conversation_id: &str,
) -> Result<()> {
    sqlx::query(
        r#"
        UPDATE conversation_participants sp
        SET unread_count = LEAST(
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
                              COALESCE(sp.last_sync_seq, 0)
                          )
                          AND m.sender_id <> sp.user_id
                          AND NOT (COALESCE(m.status, 1) = ANY($3))
                        LIMIT GREATEST(COALESCE(sp.unread_count, 0), 0)
                    ) remaining
                )
            ),
            updated_at = CURRENT_TIMESTAMP
        WHERE sp.app_id = $1
          AND sp.conversation_id = $2
          AND NOT COALESCE(sp.is_deleted, false)
        "#,
    )
    .bind(app_id)
    .bind(conversation_id)
    .bind(UNREAD_EXCLUDED_STATUSES.as_slice())
    .execute(&mut *tx)
    .await
    .map_err(|e| {
        map_infra_error(
            e,
            ErrorCode::DatabaseError,
            "Failed to recompute unread counts after history purge",
        )
    })?;
    Ok(())
}
