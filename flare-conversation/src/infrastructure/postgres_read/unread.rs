//! 未读会话与未读数的读取。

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
) -> Result<Vec<crate::domain::RecentUnreadConversation>> {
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
        .map(|row| crate::domain::RecentUnreadConversation {
            conversation_id: row.get("conversation_id"),
            last_message_seq: row.get("last_message_seq"),
            last_message_id: row.get("last_message_id"),
            last_sender_id: row.get("last_sender_id"),
            last_message_time: row.get("last_message_at"),
            unread_count: row.get("unread_count"),
        })
        .collect())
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
