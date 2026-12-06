//! 成员列表的分页读取。

use super::*;

#[allow(clippy::too_many_arguments)]
pub(super) async fn list_conversation_participants(
    repo: &PostgresConversationRepository,
    ctx: &flare_im_server_runtime::context::Context,
    conversation_id: &str,
    cursor: Option<&str>,
    limit: i32,
    include_removed: bool,
    skip_metadata: bool,
    scope: crate::domain::ParticipantScope,
) -> Result<ConversationParticipantsPage> {
    use crate::domain::ParticipantScope;
    let app_id = required_app(ctx)?;
    let is_internal = is_internal_actor(ctx);
    let conversation_id = conversation_id.trim();
    if conversation_id.is_empty() {
        return Err(flare_im_server_runtime::error::ErrorBuilder::new(
            ErrorCode::InvalidParameter,
            "conversation_id is required",
        )
        .build_error());
    }
    let page_cursor = parse_participant_cursor(cursor);
    let limit = clamp_participant_page_limit(limit);

    if !is_internal {
        repo.ensure_caller_participant(ctx, app_id, conversation_id)
            .await?;
    }

    // 在席：未隐藏、未退出（投递读取）；成员：未退出，隐藏了会话的也算（名单读取）。
    let active_filter = match (include_removed, scope) {
        (true, _) => "",
        (false, ParticipantScope::InSeat) => {
            "AND NOT COALESCE(is_deleted, false) AND quit_at IS NULL"
        }
        (false, ParticipantScope::Members) => "AND quit_at IS NULL",
    };
    // total 与 version 只在**首页**算，之后随游标带走。
    // 这两个查询各自要聚合整张成员表（实测 41.6ms + 34.8ms），
    // 原本每页都跑一遍——十万人群 20 页就白花约 1.5 秒。
    let (total, participant_version) = match page_cursor.carried {
        Some(carried) => carried,
        // 扇出/推送/同步/网关订阅等内部调用(Service/System actor)只取 user_id、
        // 不看 total/version → 跳过两次 O(成员) 聚合(COUNT(*) + MAX(updated_at) 各聚合整张
        // 成员表,十万群实测各约 16-42ms/次,每条群消息一遍;pg_stat_statements 实测二者
        // 合计约占 DB 总耗时 30%)。skip_metadata 是调用方显式opt-in;is_internal 兜底所有
        // 内部调用方——它们一律忽略 total/version,只有真实用户态分页才需要。
        None if skip_metadata || is_internal => (0, 0),
        None => {
            count_participants_and_version(repo, app_id, conversation_id, active_filter).await?
        }
    };

    // 多取一行用来判断还有没有下一页，这样 has_more 不依赖 total
    // （total 现在可能是上一页带过来的旧值）。
    let fetch_limit = limit as i64 + 1;

    let mut rows = fetch_participant_rows(
        repo,
        app_id,
        conversation_id,
        active_filter,
        &page_cursor,
        fetch_limit,
    )
    .await?;

    let has_more = rows.len() as i64 > limit as i64;
    if has_more {
        rows.truncate(limit as usize);
    }
    let next_cursor = if has_more {
        rows.last().map(|row| {
            encode_participant_cursor(
                row.get::<DateTime<Utc>, _>("joined_at"),
                row.get::<String, _>("user_id").as_str(),
                total,
                participant_version,
            )
        })
    } else {
        None
    };

    let participants = rows.iter().map(participant_from_row).collect::<Vec<_>>();
    Ok(ConversationParticipantsPage {
        conversation_id: conversation_id.to_string(),
        participants,
        next_cursor,
        has_more,
        participant_version: participant_version.max(0) as u64,
        member_count: total.max(0) as i32,
    })
}

/// 成员总数与名单版本（成员行最大 updated_at 毫秒）。
async fn count_participants_and_version(
    repo: &PostgresConversationRepository,
    app_id: &str,
    conversation_id: &str,
    active_filter: &'static str,
) -> Result<(i64, i64)> {
    let count_sql = format!(
        r#"
        SELECT COUNT(*)::BIGINT
        FROM conversation_participants
        WHERE app_id = $1
          AND conversation_id = $2
          {active_filter}
        "#
    );
    let total: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(count_sql.as_str()))
        .bind(app_id)
        .bind(conversation_id)
        .fetch_one(&*repo.pool)
        .await
        .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "count participants"))?;

    let version_sql = r#"
        SELECT COALESCE(EXTRACT(EPOCH FROM MAX(updated_at)) * 1000, 0)::BIGINT
        FROM conversation_participants
        WHERE app_id = $1
          AND conversation_id = $2
    "#;
    let participant_version: i64 = sqlx::query_scalar(version_sql)
        .bind(app_id)
        .bind(conversation_id)
        .fetch_one(&*repo.pool)
        .await
        .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "participant version"))?;
    Ok((total, participant_version))
}

async fn fetch_participant_rows(
    repo: &PostgresConversationRepository,
    app_id: &str,
    conversation_id: &str,
    active_filter: &'static str,
    page_cursor: &ParticipantPageCursor,
    fetch_limit: i64,
) -> Result<Vec<sqlx::postgres::PgRow>> {
    let rows = match &page_cursor.keyset {
        // keyset 分页：按 (joined_at, user_id) 的行值比较定位，每页恒为 O(limit)。
        // 原来的 OFFSET 分页是 O(offset)：实测 OFFSET 95000 比首页多花约 100ms，
        // 十万人群 20 页累计浪费约 1.2 秒。
        Some((joined_at, last_user_id)) => {
            let sql = format!(
                r#"
        SELECT {PARTICIPANT_COLUMNS}
        FROM conversation_participants
        WHERE app_id = $1
          AND conversation_id = $2
          {active_filter}
          AND (joined_at, user_id) > ($4::timestamptz, $5)
        ORDER BY joined_at ASC, user_id ASC
        LIMIT $3
        "#
            );
            sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(app_id)
                .bind(conversation_id)
                .bind(fetch_limit)
                .bind(*joined_at)
                .bind(last_user_id)
                .fetch_all(&*repo.pool)
                .await
        }
        // 首页，或调用方仍在用旧的纯数字 OFFSET 游标（保持兼容）。
        None => {
            let sql = format!(
                r#"
        SELECT {PARTICIPANT_COLUMNS}
        FROM conversation_participants
        WHERE app_id = $1
          AND conversation_id = $2
          {active_filter}
        ORDER BY joined_at ASC, user_id ASC
        LIMIT $3 OFFSET $4
        "#
            );
            sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(app_id)
                .bind(conversation_id)
                .bind(fetch_limit)
                .bind(page_cursor.legacy_offset)
                .fetch_all(&*repo.pool)
                .await
        }
    }
    .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "list participants"))?;
    Ok(rows)
}
