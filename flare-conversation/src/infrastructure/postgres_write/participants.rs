//! 成员管理与成员列表。

use super::*;

/// 加人：新行插入，已有成员只更新成员身份；`$8 < 0` 解析为当前会话 seq。
const UPSERT_PARTICIPANT_SQL: &str = r#"
            INSERT INTO conversation_participants (
                tenant_id, conversation_id, user_id, roles, muted, pinned, attributes, visible_from_seq, created_at, updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7,
                -- $8 < 0 是「从加入时刻起可见」的哨兵：由核心在写入时解析成当前会话 seq。
                -- 让业务层自己先查 seq 再传会多一次往返，且查与写之间新到的消息会漏进可见范围。
                --
                -- 取的是 messages 的实际最大 seq，不是 conversations.last_message_seq——
                -- 后者当前没有任何写入方维护（恒为 NULL），拿它解析会静默退化成 0（不限）。
                -- 走 idx_messages_tenant_conv_seq 的索引末端，不是全表扫。
                CASE WHEN $8 < 0 THEN COALESCE(
                    (SELECT MAX(m.seq) FROM messages m
                      WHERE m.tenant_id = $1 AND m.conversation_id = $2), 0)
                ELSE $8 END,
                CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            ON CONFLICT (tenant_id, conversation_id, user_id)
            DO UPDATE SET
                -- 已有成员只更新成员身份（角色、属性、历史下限、回到列表）。免打扰、置顶、
                -- 只接收提到我是本人的设置，只经本人的设置接口改；请求里的 muted、pinned
                -- 由加人的一方给出，只在新插入的行生效（重复加人、补成员都不改写它们）。
                roles = $4,
                attributes = $7,
                -- 历史下限只升不降：重复加人（旧客户端不带该字段即 0）绝不能把
                -- 已经设好的下限抹平、把入群前的历史泄露出去。要放开历史需走显式接口。
                visible_from_seq = GREATEST(
                    conversation_participants.visible_from_seq,
                    EXCLUDED.visible_from_seq
                ),
                is_deleted = FALSE,
                quit_at = NULL,
                updated_at = CURRENT_TIMESTAMP
            "#;

pub(super) async fn manage_participants(
    repo: &PostgresConversationRepository,
    ctx: &flare_im_server_runtime::context::Context,
    conversation_id: &str,
    to_add: &[ConversationParticipant],
    to_remove: &[String],
    role_updates: &[(String, Vec<String>)],
) -> Result<Vec<ConversationParticipant>> {
    let tenant_id = required_tenant(ctx)?;
    let mut tx = repo
        .pool
        .begin()
        .await
        .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "begin transaction"))?;

    // 添加参与者
    for participant in to_add {
        sqlx::query(UPSERT_PARTICIPANT_SQL)
            .bind(tenant_id)
            .bind(conversation_id)
            .bind(&participant.user_id)
            .bind(&participant.roles)
            .bind(participant.muted)
            .bind(participant.pinned)
            .bind(serde_json::to_value(&participant.attributes).map_err(|e| {
                map_infra_error(
                    e,
                    ErrorCode::SerializationError,
                    "serialize participant attributes",
                )
            })?)
            .bind(participant.visible_from_seq)
            .execute(&mut *tx)
            .await
            .map_err(|e| {
                map_infra_error(e, ErrorCode::DatabaseError, "Failed to add participant")
            })?;
    }

    // 删除参与者
    for user_id in to_remove {
        sqlx::query("DELETE FROM conversation_participants WHERE tenant_id = $1 AND conversation_id = $2 AND user_id = $3")
            .bind(tenant_id)
            .bind(conversation_id)
            .bind(user_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "Failed to remove participant"))?;
    }

    // 更新角色
    for (user_id, roles) in role_updates {
        sqlx::query(
            r#"
            UPDATE conversation_participants
            SET roles = $1, updated_at = CURRENT_TIMESTAMP
            WHERE tenant_id = $2 AND conversation_id = $3 AND user_id = $4
            "#,
        )
        .bind(roles)
        .bind(tenant_id)
        .bind(conversation_id)
        .bind(user_id)
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            map_infra_error(
                e,
                ErrorCode::DatabaseError,
                "Failed to update participant roles",
            )
        })?;
    }

    tx.commit()
        .await
        .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "commit transaction"))?;

    // 返回更新后的参与者列表
    let participant_rows = sqlx::query(
        r#"
        SELECT user_id, roles, muted, pinned, attributes,
               COALESCE(visible_from_seq, 0) AS visible_from_seq,
               COALESCE(mention_only, false) AS mention_only
        FROM conversation_participants
        WHERE tenant_id = $1 AND conversation_id = $2
        "#,
    )
    .bind(tenant_id)
    .bind(conversation_id)
    .fetch_all(&*repo.pool)
    .await
    .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "Failed to get participants"))?;

    Ok(participant_rows
        .iter()
        .map(managed_participant_from_row)
        .collect())
}

fn managed_participant_from_row(p_row: &sqlx::postgres::PgRow) -> ConversationParticipant {
    let user_id: String = p_row.get("user_id");
    let roles: Vec<String> = p_row.get("roles");
    let muted: bool = p_row.get("muted");
    let pinned: bool = p_row.get("pinned");
    let attributes: Option<serde_json::Value> = p_row.get("attributes");
    let attributes: HashMap<String, String> = attributes
        .and_then(|v| serde_json::from_value(v).ok())
        .unwrap_or_default();

    ConversationParticipant {
        user_id,
        roles,
        muted,
        pinned,
        attributes,
        visible_from_seq: p_row.get("visible_from_seq"),
        mention_only: p_row.get("mention_only"),
    }
}

pub(super) async fn list_conversation_participants(
    repo: &PostgresConversationRepository,
    ctx: &flare_im_server_runtime::context::Context,
    conversation_id: &str,
    cursor: Option<&str>,
    limit: i32,
    include_removed: bool,
    skip_metadata: bool,
    scope: crate::domain::model::ParticipantScope,
) -> Result<ConversationParticipantsPage> {
    use crate::domain::model::ParticipantScope;
    let tenant_id = required_tenant(ctx)?;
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
        repo.ensure_caller_participant(ctx, tenant_id, conversation_id)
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
            count_participants_and_version(repo, tenant_id, conversation_id, active_filter).await?
        }
    };

    // 多取一行用来判断还有没有下一页，这样 has_more 不依赖 total
    // （total 现在可能是上一页带过来的旧值）。
    let fetch_limit = limit as i64 + 1;

    let mut rows = fetch_participant_rows(
        repo,
        tenant_id,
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
    tenant_id: &str,
    conversation_id: &str,
    active_filter: &str,
) -> Result<(i64, i64)> {
    let count_sql = format!(
        r#"
        SELECT COUNT(*)::BIGINT
        FROM conversation_participants
        WHERE tenant_id = $1
          AND conversation_id = $2
          {active_filter}
        "#
    );
    let total: i64 = sqlx::query_scalar(&count_sql)
        .bind(tenant_id)
        .bind(conversation_id)
        .fetch_one(&*repo.pool)
        .await
        .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "count participants"))?;

    let version_sql = r#"
        SELECT COALESCE(EXTRACT(EPOCH FROM MAX(updated_at)) * 1000, 0)::BIGINT
        FROM conversation_participants
        WHERE tenant_id = $1
          AND conversation_id = $2
    "#;
    let participant_version: i64 = sqlx::query_scalar(version_sql)
        .bind(tenant_id)
        .bind(conversation_id)
        .fetch_one(&*repo.pool)
        .await
        .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "participant version"))?;
    Ok((total, participant_version))
}

async fn fetch_participant_rows(
    repo: &PostgresConversationRepository,
    tenant_id: &str,
    conversation_id: &str,
    active_filter: &str,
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
        WHERE tenant_id = $1
          AND conversation_id = $2
          {active_filter}
          AND (joined_at, user_id) > ($4::timestamptz, $5)
        ORDER BY joined_at ASC, user_id ASC
        LIMIT $3
        "#
            );
            sqlx::query(&sql)
                .bind(tenant_id)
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
        WHERE tenant_id = $1
          AND conversation_id = $2
          {active_filter}
        ORDER BY joined_at ASC, user_id ASC
        LIMIT $3 OFFSET $4
        "#
            );
            sqlx::query(&sql)
                .bind(tenant_id)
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
