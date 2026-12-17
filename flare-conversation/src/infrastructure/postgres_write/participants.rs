//! 成员管理。

use super::*;

/// 加人：新行插入，已有成员只更新成员身份；`$8 < 0` 解析为当前会话 seq。
const UPSERT_PARTICIPANT_SQL: &str = r#"
            INSERT INTO conversation_participants (
                app_id, conversation_id, user_id, roles, muted, pinned, attributes, visible_from_seq, created_at, updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7,
                -- $8 < 0 是「从加入时刻起可见」的哨兵：由核心在写入时解析成当前会话 seq。
                -- 让业务层自己先查 seq 再传会多一次往返，且查与写之间新到的消息会漏进可见范围。
                --
                -- 取的是 messages 的实际最大 seq，不是 conversations.last_message_seq——
                -- 后者当前没有任何写入方维护（恒为 NULL），拿它解析会静默退化成 0（不限）。
                -- 走 idx_messages_app_conv_seq 的索引末端，不是全表扫。
                CASE WHEN $8 < 0 THEN COALESCE(
                    (SELECT MAX(m.seq) FROM messages m
                      WHERE m.app_id = $1 AND m.conversation_id = $2), 0)
                ELSE $8 END,
                CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            ON CONFLICT (app_id, conversation_id, user_id)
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
    let app_id = required_app(ctx)?;
    let mut tx = repo
        .pool
        .begin()
        .await
        .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "begin transaction"))?;

    // 添加参与者
    for participant in to_add {
        sqlx::query(UPSERT_PARTICIPANT_SQL)
            .bind(app_id)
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
        sqlx::query("DELETE FROM conversation_participants WHERE app_id = $1 AND conversation_id = $2 AND user_id = $3")
            .bind(app_id)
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
            WHERE app_id = $2 AND conversation_id = $3 AND user_id = $4
            "#,
        )
        .bind(roles)
        .bind(app_id)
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
               COALESCE(mention_only, false) AS mention_only,
               COALESCE(is_archived, false) AS archived
        FROM conversation_participants
        WHERE app_id = $1 AND conversation_id = $2
        "#,
    )
    .bind(app_id)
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
        archived: p_row.get("archived"),
    }
}
