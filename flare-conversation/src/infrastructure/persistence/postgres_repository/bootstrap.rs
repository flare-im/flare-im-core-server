//! 会话引导页：一次读出会话行、成员预览与未读。

use super::*;

/// 按会话的同步游标；`__conversations__` 行取列表时间游标。
const LOAD_USER_CURSORS_SQL: &str = r#"
        SELECT
            conversation_id,
            CASE
                WHEN conversation_id = '__conversations__'
                THEN COALESCE(last_synced_ts, 0)
                ELSE GREATEST(
                    COALESCE(last_synced_seq, 0),
                    CASE
                        WHEN COALESCE(last_synced_ts, 0) < 1000000000000
                        THEN COALESCE(last_synced_ts, 0)
                        ELSE 0
                    END
                )
            END AS sync_cursor
        FROM user_sync_cursor
        WHERE tenant_id = $1 AND user_id = $2
        "#;

/// 用户参与的会话行，带最后一条消息、对端已读与封顶未读。
const LOAD_USER_CONVERSATIONS_SQL: &str = r#"
        r#"
        SELECT DISTINCT
            s.conversation_id,
            s.conversation_type,
            s.business_type,
            s.display_name,
            s.attributes,
            s.visibility,
            s.lifecycle_state,
            GREATEST(
                s.updated_at,
                sp.joined_at,
                sp.updated_at,
                COALESCE(message_tail.last_message_at, s.updated_at)
            ) AS effective_updated_at,
            GREATEST(
                COALESCE(s.last_message_seq, 0),
                COALESCE(message_tail.max_seq, 0)
            ) AS last_message_seq,
            COALESCE(s.channel_id, '') as channel_id,
            -- 本人列表的已读位置：真实已读与隐藏会话时清到的位置（last_sync_seq）取大者。
            -- 只给本人看；别人看到的已读（peer_read_seq、群已读）只取 last_read_seq。
            GREATEST(COALESCE(sp.last_read_seq, 0), COALESCE(sp.last_sync_seq, 0)) as last_read_seq,
            CASE WHEN GREATEST(sp.history_cleared_through_seq, s.history_cleared_through_seq) > 0
                 THEN COALESCE(unread_tail.unread_count, 0)
                 ELSE GREATEST(COALESCE(sp.unread_count, 0), COALESCE(unread_tail.unread_count, 0))
            END AS unread_count,
            COALESCE(sp.muted, false) as muted,
            COALESCE(sp.mention_only, false) AS mention_only,
            COALESCE(sp.notify_all, false) AS notify_all,
            COALESCE(sp.pinned, false) as pinned,
            (s.lifecycle_state = 'archived' OR COALESCE(sp.is_archived, false)) as is_archived,
            COALESCE(sp.settings_version, 0) as settings_version,
            sp.draft as draft,
            -- Broadcast only the persisted clear boundary. Membership visibility is also
            -- enforced by the read-side floor, independently of the client cursor.
            GREATEST(sp.history_cleared_through_seq, s.history_cleared_through_seq)
                AS visible_after_seq,
            CASE
                WHEN COALESCE(peer.max_peer_read_seq, 0) <= GREATEST(
                    COALESCE(s.last_message_seq, 0),
                    COALESCE(message_tail.max_seq, 0),
                    0
                )
                THEN COALESCE(peer.max_peer_read_seq, 0)
                ELSE 0
            END AS peer_read_seq,
            message_tail.last_message_id AS last_message_id,
            message_tail.last_sender_id AS last_sender_id,
            message_tail.last_message_type AS last_message_type,
            message_tail.last_message_at AS last_message_at,
            message_tail.last_content AS last_content
        FROM conversations s
        INNER JOIN conversation_participants sp ON s.tenant_id = sp.tenant_id AND s.conversation_id = sp.conversation_id
        LEFT JOIN LATERAL (
            -- 对端的真实已读位置：对端隐藏了会话也照算（隐藏只影响对端自己的列表），
            -- 只排除已退出的。
            SELECT MAX(COALESCE(sp2.last_read_seq, 0)) AS max_peer_read_seq
            FROM conversation_participants sp2
            WHERE sp2.tenant_id = s.tenant_id
              AND sp2.conversation_id = s.conversation_id
              AND sp2.user_id <> $2
              AND sp2.quit_at IS NULL
        ) peer ON TRUE
        LEFT JOIN LATERAL (
            -- 取会话最后一条消息行(seq 最大)。seq 单调即为最新,兼作 max_seq/last_message_at,
            -- 并带出发送者/类型/content 供读时补全会话摘要预览。
            SELECT m.seq AS max_seq, m.timestamp AS last_message_at,
                   m.server_id AS last_message_id, m.sender_id AS last_sender_id,
                   m.message_type AS last_message_type, m.content AS last_content
            FROM messages m
            WHERE m.tenant_id = s.tenant_id
              AND m.conversation_id = s.conversation_id
              -- 预览也要守住历史下限：否则会话列表里照样显示一条入群前消息的内容，
              -- 时间线挡住了、摘要却漏出去，等于没挡。
              AND m.seq > GREATEST(sp.visible_from_seq, sp.history_cleared_through_seq, s.history_cleared_through_seq)
              AND NOT EXISTS (
                  SELECT 1 FROM message_visibility mv
                  WHERE mv.tenant_id = m.tenant_id AND mv.message_id = m.server_id
                    AND mv.scope = 2 AND mv.visibility_status IN (1, 2)
              )
            ORDER BY m.seq DESC
            LIMIT 1
        ) message_tail ON TRUE
        LEFT JOIN LATERAL (
            -- 未读数**封顶**再计数：不封顶就是对整条时间线做 COUNT。
            -- 线上实测：webtest2 有个会话未读 845,203 条，单次 COUNT 304ms，
            -- 而 bootstrap 每次都要重算，是首屏 1.25s 里最大的一块
            -- （封顶 1000 后同一查询 5.07ms，60 倍）。
            --
            -- 语义变化：重算出的未读数在上限处饱和。IM 前端本来就显示 "99+"，
            -- 且外层 GREATEST 里已持久化的 sp.unread_count 不受影响、仍作下限，
            -- 所以真实计数没有丢失，只是这条兜底重算不再为精确性扫全表。
            SELECT COUNT(1)::INT AS unread_count
            FROM (
                SELECT 1
                FROM messages m
                WHERE m.tenant_id = s.tenant_id
                  AND m.conversation_id = s.conversation_id
                  -- 看不到的消息不该计入未读，否则新成员一进群就顶着一堆读不到的红点；
                  -- 隐藏会话时已清掉的那段（last_sync_seq 之前）也不再算。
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
        WHERE s.tenant_id = $1
          AND sp.tenant_id = $1
          AND sp.user_id = $2
          AND s.lifecycle_state != 'deleted'
          AND NOT COALESCE(sp.is_deleted, false)
          -- 增量过滤：任一构成 effective_updated_at 的来源晚于边界即命中；
          -- EXISTS 探针不引用 LATERAL 输出，可被规划器下推在 LATERAL 之前裁剪行。
          AND (
              $3::timestamptz IS NULL
              OR s.updated_at > $3
              OR sp.joined_at > $3
              OR sp.updated_at > $3
              OR EXISTS (
                  SELECT 1 FROM messages mx
                  WHERE mx.tenant_id = s.tenant_id
                    AND mx.conversation_id = s.conversation_id
                    AND mx.timestamp > $3
              )
          )
        ORDER BY effective_updated_at DESC
        "#;

pub(super) async fn load_bootstrap(
    repo: &PostgresConversationRepository,
    ctx: &flare_im_server_runtime::context::Context,
    client_cursor: &HashMap<String, i64>,
    updated_after_ms: i64,
) -> Result<ConversationBootstrapResult> {
    let tenant_id = required_tenant(ctx)?;
    let user_id = require_user_id(ctx)?;
    // 增量过滤边界（None=全量）。EXISTS 探针走 idx_messages_conversation_ts，
    // 使热启/重连列表同步的存储成本从 O(全账号会话×LATERAL) 降到 O(变化)。
    let updated_after: Option<chrono::DateTime<chrono::Utc>> = (updated_after_ms > 0)
        .then(|| chrono::DateTime::<chrono::Utc>::from_timestamp_millis(updated_after_ms))
        .flatten();
    // 1. 从 user_sync_cursor 表加载按会话消息 seq 游标。
    // last_synced_ts 只服务于 __conversations__ 这种列表时间游标，不能参与单会话消息游标。
    let cursor_rows = sqlx::query(LOAD_USER_CURSORS_SQL)
        .bind(tenant_id)
        .bind(&user_id)
        .fetch_all(&*repo.pool)
        .await
        .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "Failed to load user cursors"))?;

    let mut server_cursor: HashMap<String, i64> = cursor_rows
        .into_iter()
        .map(|row| {
            let conversation_id: String = row.get("conversation_id");
            let cursor: i64 = row.get("sync_cursor");
            (conversation_id, cursor)
        })
        .collect();

    // merge client cursor hints to ensure we cover requested conversations
    for (conversation_id, ts) in client_cursor {
        server_cursor.entry(conversation_id.clone()).or_insert(*ts);
    }

    // 2. 从conversations和conversation_participants表查询用户参与的会话（包含未读数信息）
    let session_rows = sqlx::query(LOAD_USER_CONVERSATIONS_SQL)
        .bind(tenant_id)
        .bind(&user_id)
        .bind(updated_after)
        .bind(MAX_RECOMPUTED_UNREAD)
        .bind(UNREAD_EXCLUDED_STATUSES.as_slice())
        .fetch_all(&*repo.pool)
        .await
        .map_err(|e| {
            map_infra_error(
                e,
                ErrorCode::DatabaseError,
                "Failed to load user conversations",
            )
        })?;

    let mut summaries: Vec<ConversationSummary> =
        session_rows.iter().map(summary_from_row).collect();

    PostgresConversationRepository::fill_single_chat_channel_ids(
        &repo.pool,
        tenant_id,
        &user_id,
        &mut summaries,
    )
    .await?;
    PostgresConversationRepository::fill_member_preview(&repo.pool, tenant_id, &mut summaries)
        .await?;

    // 按server_cursor_ts降序排序
    summaries.sort_by(|a, b| {
        let at = a.server_cursor_ts.unwrap_or_default();
        let bt = b.server_cursor_ts.unwrap_or_default();
        bt.cmp(&at)
    });

    Ok(ConversationBootstrapResult {
        summaries,
        recent_messages: Vec::new(),
        cursor_map: server_cursor,
        policy: repo.settings.default_policy.clone(),
    })
}

/// 会话行 → 列表摘要（成员预览与单聊频道稍后批量补全）。
fn summary_from_row(row: &sqlx::postgres::PgRow) -> ConversationSummary {
    let conversation_id: String = row.get("conversation_id");
    let conversation_type: Option<i32> = row.get("conversation_type");
    let business_type: Option<String> = row.get("business_type");
    let display_name: Option<String> = row.get("display_name");
    let attributes: Option<serde_json::Value> = row.get("attributes");
    let effective_updated_at: DateTime<Utc> = row.get("effective_updated_at");

    // 从数据库读取未读数相关字段
    let last_message_seq: Option<i64> = row.get("last_message_seq");
    let channel_id: String = row.get("channel_id");
    let last_read_seq: i64 = row.get("last_read_seq");
    let unread_count: i32 = row.get("unread_count");
    let is_muted: bool = row.get("muted");
    let is_mention_only: bool = row.get("mention_only");
    let notify_all: bool = row.get("notify_all");
    let is_pinned: bool = row.get("pinned");
    let is_archived: bool = row.get("is_archived");
    let settings_version: i64 = row.get("settings_version");
    let draft: Option<String> = row.get("draft");
    let visible_after_seq: i64 = row.get("visible_after_seq");
    let peer_read_seq: i64 = row.get("peer_read_seq");

    // 读时补全会话最后一条消息(替代注释中未落地的 ApplicationService/MessageProvider)。
    let last_message_id: Option<String> = row.get("last_message_id");
    let last_sender_id: Option<String> = row.get("last_sender_id");
    let last_message_type: Option<i32> = row.get("last_message_type");
    let last_message_time: Option<DateTime<Utc>> = row.get("last_message_at");
    let last_content: Option<Vec<u8>> = row.get("last_content");
    let (last_message_preview, last_content_type) =
        last_message_preview_from_content(last_content.as_deref());

    let attributes: HashMap<String, String> = attributes
        .and_then(|v| serde_json::from_value(v).ok())
        .unwrap_or_default();
    let mut attributes = attributes;
    attributes.insert(
        "peer_read_seq".to_string(),
        peer_read_seq.max(0).to_string(),
    );
    attributes.insert("is_muted".to_string(), is_muted.to_string());
    attributes.insert("is_pinned".to_string(), is_pinned.to_string());
    attributes.insert("is_archived".to_string(), is_archived.to_string());
    attributes.insert(
        "user_settings_version".to_string(),
        settings_version.max(0).to_string(),
    );
    if let Some(d) = draft.as_ref().filter(|v| !v.is_empty()) {
        attributes.insert("draft".to_string(), d.clone());
    }

    // 注释：最后一条消息信息将在ApplicationService层通过MessageProvider补充
    // server_cursor_ts 必须表达「会话列表行更新时间」，供 sync snapshot 做增量过滤。
    // user_sync_cursor 同时存放单会话消息 seq，不能覆盖这里，否则会把 seq(如 884)
    // 当作毫秒时间游标，导致客户端误判“没有会话数据”。
    let server_cursor_ts = Some(effective_updated_at.timestamp_millis());

    ConversationSummary {
        conversation_id,
        conversation_type: conversation_type
            .map(ConversationType::from_int)
            .unwrap_or(ConversationType::Unspecified),
        business_type,
        last_message_id,
        last_message_time,
        last_sender_id,
        last_message_type,
        last_content_type,
        last_message_preview,
        unread_count,
        last_read_seq,
        metadata: attributes,
        server_cursor_ts,
        display_name,
        last_message_seq,
        channel_id,
        participant_version: 0,
        member_preview: Vec::new(),
        is_muted,
        is_mention_only,
        notify_all,
        is_pinned,
        is_archived,
        settings_version: settings_version.max(0) as u64,
        draft,
        visible_after_seq: visible_after_seq.max(0),
    }
}
