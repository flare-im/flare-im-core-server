//! 未读、已读位置、回执与消息事件对会话行的影响。

use super::*;

/// 一条语句，每一步都落在已有索引上：
/// - 参与者行走 idx_conversation_participants_tenant_user（tenant_id, user_id 前缀）。
/// - 窗口探针（EXISTS）走 idx_messages_conversation_ts。它只引用参与者行，规划器可以把它
///   下推到两个 LATERAL 之前：窗口内没有新消息的会话在这一步就被裁掉，成本是 O(有变化的会话)，
///   不是 O(这个用户的全部会话)。
/// - 最后一条消息与未读重算走 idx_messages_tenant_conv_seq：前者倒序取一行，后者封顶。
///
/// 未读的两段——unread_tail 与外层的 CASE——与 load_bootstrap 逐字相同，参数位置也相同
/// （$2 用户、$4 重算上限、$5 不计未读的状态）：这是同一个「未读」，不能各写各的，
/// 测试 recent_unread_uses_the_conversation_list_unread_definition 钉住这一点。超大群
/// 没有物化未读（见 above_precise_unread_threshold）时 sp.unread_count 是 0，
/// 未读就是重算值，与会话列表一致。
const RECENT_UNREAD_CONVERSATIONS_SQL: &str = r#"
        SELECT recent.conversation_id,
               recent.last_message_seq,
               recent.last_message_id,
               recent.last_sender_id,
               recent.last_message_at,
               recent.unread_count
        FROM (
            SELECT
                sp.conversation_id,
                message_tail.max_seq AS last_message_seq,
                message_tail.last_message_id AS last_message_id,
                message_tail.last_sender_id AS last_sender_id,
                message_tail.last_message_at AS last_message_at,
                CASE WHEN GREATEST(sp.history_cleared_through_seq, s.history_cleared_through_seq) > 0
                     THEN COALESCE(unread_tail.unread_count, 0)
                     ELSE GREATEST(COALESCE(sp.unread_count, 0), COALESCE(unread_tail.unread_count, 0))
                END AS unread_count
            FROM conversation_participants sp
            INNER JOIN conversations s
                ON s.tenant_id = sp.tenant_id AND s.conversation_id = sp.conversation_id
            INNER JOIN LATERAL (
                -- 这个用户看得到的、未撤回也未删除的最新一条。历史下限与全会话删除的过滤同
                -- 会话摘要的预览；另外跳过已撤回、已删除的消息：摘要要把「撤回了一条消息」
                -- 显示出来，而这里回答的是有没有值得提示的新消息。
                SELECT m.seq AS max_seq, m.timestamp AS last_message_at,
                       m.server_id AS last_message_id, m.sender_id AS last_sender_id
                FROM messages m
                WHERE m.tenant_id = s.tenant_id
                  AND m.conversation_id = s.conversation_id
                  AND m.seq > GREATEST(sp.visible_from_seq, sp.history_cleared_through_seq, s.history_cleared_through_seq)
                  AND NOT (COALESCE(m.status, 1) = ANY($5))
                  AND NOT EXISTS (
                      SELECT 1 FROM message_visibility mv
                      WHERE mv.tenant_id = m.tenant_id AND mv.message_id = m.server_id
                        AND mv.scope = 2 AND mv.visibility_status IN (1, 2)
                  )
                ORDER BY m.seq DESC
                LIMIT 1
            ) message_tail ON TRUE
            LEFT JOIN LATERAL (
                SELECT COUNT(1)::INT AS unread_count
                FROM (
                    SELECT 1
                    FROM messages m
                    WHERE m.tenant_id = s.tenant_id
                      AND m.conversation_id = s.conversation_id
                      AND m.seq > GREATEST(
                          COALESCE(sp.last_read_seq, 0),
                          COALESCE(sp.visible_from_seq, 0),
                          sp.history_cleared_through_seq,
                          s.history_cleared_through_seq,
                          COALESCE(sp.last_sync_seq, 0)
                      )
                      AND m.sender_id <> $2
                      AND NOT (COALESCE(m.status, 1) = ANY($5))
                      AND NOT EXISTS (
                          SELECT 1 FROM message_visibility mv
                          WHERE mv.tenant_id = m.tenant_id AND mv.message_id = m.server_id
                            AND mv.scope = 2 AND mv.visibility_status IN (1, 2)
                      )
                    LIMIT $4
                ) capped
            ) unread_tail ON TRUE
            WHERE sp.tenant_id = $1
              AND sp.user_id = $2
              AND s.lifecycle_state != 'deleted'
              -- 在席：未隐藏、未退出。隐藏了会话的人不再收到这个会话的推送。
              AND NOT COALESCE(sp.is_deleted, false)
              AND sp.quit_at IS NULL
              AND EXISTS (
                  SELECT 1 FROM messages mx
                  WHERE mx.tenant_id = sp.tenant_id
                    AND mx.conversation_id = sp.conversation_id
                    AND mx.timestamp > $3
              )
              AND message_tail.last_message_at > $3
              AND message_tail.last_sender_id <> $2
        ) recent
        WHERE recent.unread_count > 0
        ORDER BY recent.last_message_at DESC, recent.conversation_id ASC
        LIMIT $6
        "#;

pub(super) async fn list_recent_unread_conversations(
    repo: &PostgresConversationRepository,
    ctx: &flare_im_server_runtime::context::Context,
    user_id: &str,
    since: DateTime<Utc>,
    limit: usize,
) -> Result<Vec<crate::domain::model::RecentUnreadConversation>> {
    let tenant_id = required_tenant(ctx)?;
    let user_id = user_id.trim();
    if user_id.is_empty() || limit == 0 {
        return Ok(Vec::new());
    }
    let rows = sqlx::query(RECENT_UNREAD_CONVERSATIONS_SQL)
        .bind(tenant_id)
        .bind(user_id)
        .bind(since)
        .bind(MAX_RECOMPUTED_UNREAD)
        .bind(UNREAD_EXCLUDED_STATUSES.as_slice())
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&*repo.pool)
        .await
        .map_err(|e| {
            map_infra_error(
                e,
                ErrorCode::DatabaseError,
                "list recent unread conversations",
            )
        })?;
    Ok(rows
        .iter()
        .map(|row| crate::domain::model::RecentUnreadConversation {
            conversation_id: row.get("conversation_id"),
            last_message_seq: row.get("last_message_seq"),
            last_message_id: row.get("last_message_id"),
            last_sender_id: row.get("last_sender_id"),
            last_message_time: row.get("last_message_at"),
            unread_count: row.get("unread_count"),
        })
        .collect())
}

pub(super) async fn retract_message_unread(
    repo: &PostgresConversationRepository,
    ctx: &flare_im_server_runtime::context::Context,
    conversation_id: &str,
    server_msg_id: &str,
) -> Result<()> {
    let tenant_id = required_tenant(ctx)?;
    if conversation_id.trim().is_empty() || server_msg_id.trim().is_empty() {
        return Ok(());
    }
    // 大群不物化未读（见 apply_message_event），没有可减的。
    if repo
        .above_precise_unread_threshold(tenant_id, conversation_id)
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
            WHERE tenant_id = $1 AND conversation_id = $2 AND server_id = $3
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
                               WHERE m.tenant_id = sp.tenant_id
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
            JOIN conversations c ON c.tenant_id = sp.tenant_id
                AND c.conversation_id = sp.conversation_id
            CROSS JOIN target
            WHERE sp.tenant_id = $1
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
        WHERE sp.tenant_id = $1
          AND sp.conversation_id = $2
          AND sp.user_id = recount.user_id
          AND recount.next_unread < COALESCE(sp.unread_count, 0)
        "#,
    )
    .bind(tenant_id)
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
                ON c.tenant_id = sp.tenant_id
               AND c.conversation_id = sp.conversation_id
            LEFT JOIN LATERAL (
                SELECT m.seq AS max_seq
                FROM messages m
                WHERE m.tenant_id = sp.tenant_id
                  AND m.conversation_id = sp.conversation_id
                ORDER BY m.seq DESC
                LIMIT 1
            ) mx ON TRUE
            WHERE sp.tenant_id = $2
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
                        WHERE m.tenant_id = $2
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
        WHERE sp.tenant_id = $2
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
    let tenant_id = required_tenant(ctx)?;
    let user_id = require_user_id(ctx)?;
    // 更新 conversation_participants 的 last_read_seq 和 unread_count（init_v2 列名）
    let updated = sqlx::query(MARK_AS_READ_SQL)
        .bind(seq)
        .bind(tenant_id)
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
    sender_id: &str,
    seq: i64,
    status: i32,
) -> Result<()> {
    let tenant_id = required_tenant(ctx)?;

    // 步骤 1：推进会话 last_message_seq(PK 定位,O(1)),始终执行。
    // 未读是派生量,不与 seq 推进强绑事务;seq 推进是消息顺序的关键,单独保证。
    sqlx::query(
        r#"
        UPDATE conversations
        SET last_message_seq = GREATEST(COALESCE(last_message_seq, 0), $1),
            updated_at = CURRENT_TIMESTAMP
        WHERE tenant_id = $2 AND conversation_id = $3
        "#,
    )
    .bind(seq)
    .bind(tenant_id)
    .bind(conversation_id)
    .execute(&*repo.pool)
    .await
    .map_err(|e| {
        map_infra_error(
            e,
            ErrorCode::DatabaseError,
            "Failed to advance conversation seq",
        )
    })?;

    // 步骤 2：大群短路判定(见 above_precise_unread_threshold):发送热路径不物化
    // per-member 未读,交由读时计算(见 get_unread_count / 客户端会话列表)。
    if repo
        .above_precise_unread_threshold(tenant_id, conversation_id)
        .await?
    {
        return Ok(());
    }

    // 步骤 3：小群/单聊——精确物化每个成员未读(排除发送者、已撤回或已删除的消息、已读下限)。
    // 成员数已 ≤ 阈值,这条 UPDATE 的行数有上界,不随大群规模膨胀。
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
        WHERE sp.tenant_id = $2
          AND sp.conversation_id = $3
          AND c.tenant_id = sp.tenant_id
          AND c.conversation_id = sp.conversation_id
          AND NOT COALESCE(sp.is_deleted, false)
        "#,
    )
    .bind(seq)
    .bind(tenant_id)
    .bind(conversation_id)
    .bind(sender_id)
    .bind(status)
    .bind(UNREAD_EXCLUDED_STATUSES.as_slice())
    .execute(&*repo.pool)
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

pub(super) async fn get_unread_count(
    repo: &PostgresConversationRepository,
    ctx: &flare_im_server_runtime::context::Context,
    conversation_id: &str,
) -> Result<i32> {
    let tenant_id = required_tenant(ctx)?;
    let user_id = require_user_id(ctx)?;
    // 从 conversation_participants 表读取未读数
    let row = sqlx::query(
        r#"
        SELECT COALESCE(sp.unread_count, 0) as unread_count
        FROM conversation_participants sp
        WHERE sp.tenant_id = $1 AND sp.conversation_id = $2 AND sp.user_id = $3
        "#,
    )
    .bind(tenant_id)
    .bind(conversation_id)
    .bind(user_id)
    .fetch_optional(&*repo.pool)
    .await
    .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "Failed to get unread count"))?;

    let unread_count = if let Some(row) = row {
        row.get("unread_count")
    } else {
        0
    };

    Ok(unread_count)
}
