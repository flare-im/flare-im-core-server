//! 会话的创建、读取、更新与删除。

use super::*;

pub(super) async fn create_conversation(
    repo: &PostgresConversationRepository,
    ctx: &flare_im_server_runtime::context::Context,
    session: &Conversation,
) -> Result<()> {
    let tenant_id = required_tenant(ctx)?;
    if session.conversation_id.trim().is_empty() {
        return Err(
            ErrorBuilder::new(ErrorCode::InvalidParameter, "conversation_id is required")
                .build_error(),
        );
    }
    let mut tx = repo
        .pool
        .begin()
        .await
        .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "begin transaction"))?;

    // 插入会话记录（幂等：ON CONFLICT DO NOTHING，支持异步 conversation.ensure 事件并发消费）
    let result = sqlx::query(
        r#"
        INSERT INTO conversations (
            tenant_id, conversation_id, conversation_type, business_type, display_name,
            attributes, visibility, lifecycle_state, channel_id, created_at, updated_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
        ON CONFLICT (tenant_id, conversation_id) DO NOTHING
        "#,
    )
    .bind(tenant_id)
    .bind(&session.conversation_id)
    .bind(session.conversation_type.as_int())
    .bind(&session.business_type)
    .bind(&session.display_name)
    .bind(serde_json::to_value(&session.attributes).map_err(|e| {
        map_infra_error(
            e,
            ErrorCode::SerializationError,
            "serialize session attributes",
        )
    })?)
    .bind(session.visibility.code())
    .bind(session.lifecycle_state.as_str())
    .bind(&session.channel_id)
    .execute(&mut *tx)
    .await
    .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "Failed to create conversation"))?;
    if result.rows_affected() > 0 {
        debug!(conversation_id = %session.conversation_id, "Conversation row inserted");
    }

    // 批量插入参与者（多行 VALUES 分块 + ON CONFLICT 幂等）。
    // 逐行 INSERT 在万级/十万级群是建群的致命瓶颈：N 次网络往返 + 长事务。改为分块多行插入,
    // 每块 ≤PARTICIPANT_INSERT_CHUNK 行 × 7 参数 < PG 65535 参数上限,把往返从 O(成员) 降到 O(成员/块)。
    if !session.participants.is_empty() {
        use sqlx::QueryBuilder;
        const PARTICIPANT_INSERT_CHUNK: usize = 5000;
        for chunk in session.participants.chunks(PARTICIPANT_INSERT_CHUNK) {
            let mut qb = QueryBuilder::new(
                "INSERT INTO conversation_participants \
                 (tenant_id, conversation_id, user_id, roles, muted, pinned, attributes, visible_from_seq, created_at, updated_at) ",
            );
            qb.push_values(chunk, |mut b, participant| {
                let attrs = serde_json::to_value(&participant.attributes)
                    .unwrap_or_else(|_| serde_json::json!({}));
                b.push_bind(tenant_id)
                    .push_bind(&session.conversation_id)
                    .push_bind(&participant.user_id)
                    .push_bind(&participant.roles)
                    .push_bind(participant.muted)
                    .push_bind(participant.pinned)
                    .push_bind(attrs)
                    // 建会话的初始成员本来就在场，没有「入群前」可言：
                    // 负哨兵（从加入时刻起）在这里等价于 0（不限）。
                    .push_bind(participant.visible_from_seq.max(0))
                    .push("CURRENT_TIMESTAMP")
                    .push("CURRENT_TIMESTAMP");
            });
            // 已有成员行（并发的 ensure）只更新成员身份，本人的免打扰、置顶不随请求改写，
            // 与 manage_participants 一致。
            qb.push(
                " ON CONFLICT (tenant_id, conversation_id, user_id) DO UPDATE SET \
                 roles = EXCLUDED.roles, \
                 attributes = EXCLUDED.attributes, is_deleted = FALSE, \
                 visible_from_seq = GREATEST(conversation_participants.visible_from_seq, EXCLUDED.visible_from_seq), \
                 updated_at = CURRENT_TIMESTAMP",
            );
            qb.build().execute(&mut *tx).await.map_err(|e| {
                map_infra_error(
                    e,
                    ErrorCode::DatabaseError,
                    "Failed to batch insert participants",
                )
            })?;
        }
    }

    tx.commit()
        .await
        .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "commit transaction"))?;
    debug!(conversation_id = %session.conversation_id, "Conversation created");
    Ok(())
}

pub(super) async fn get_conversation(
    repo: &PostgresConversationRepository,
    ctx: &flare_im_server_runtime::context::Context,
    conversation_id: &str,
) -> Result<Option<Conversation>> {
    let tenant_id = required_tenant(ctx)?;
    let row = sqlx::query(
        r#"
        SELECT conversation_id, conversation_type, business_type, display_name,
               attributes, visibility, lifecycle_state, channel_id,
               created_at, updated_at
        FROM conversations
        WHERE tenant_id = $1 AND conversation_id = $2
        "#,
    )
    .bind(tenant_id)
    .bind(conversation_id)
    .fetch_optional(&*repo.pool)
    .await
    .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "Failed to get conversation"))?;

    let Some(row) = row else {
        return Ok(None);
    };

    let conversation_id: String = row.get("conversation_id");
    let conversation_type_raw: i32 = row.get("conversation_type");
    let conversation_type = ConversationType::from_int(conversation_type_raw);
    let business_type: String = row.get("business_type");
    let channel_id: String = row.get("channel_id");
    let display_name: Option<String> = row.get("display_name");
    let attributes: Option<serde_json::Value> = row.get("attributes");
    let visibility_int: i32 = row.get("visibility");
    let lifecycle_state: String = row.get("lifecycle_state");
    let created_at: DateTime<Utc> = row.get("created_at");
    let updated_at: DateTime<Utc> = row.get("updated_at");

    let attributes: HashMap<String, String> = attributes
        .and_then(|v| serde_json::from_value(v).ok())
        .unwrap_or_default();

    let visibility = crate::domain::model::ConversationVisibility::from_code(visibility_int);

    let lifecycle_state = match lifecycle_state.as_str() {
        "active" => crate::domain::model::ConversationLifecycleState::Active,
        "suspended" => crate::domain::model::ConversationLifecycleState::Suspended,
        "archived" => crate::domain::model::ConversationLifecycleState::Archived,
        "deleted" => crate::domain::model::ConversationLifecycleState::Deleted,
        _ => crate::domain::model::ConversationLifecycleState::Unspecified,
    };

    // 查询参与者：成员口径——未退出即成员，隐藏了会话的也在（详情的成员数与成员项、详情读的
    // 调用者核对都按它）。
    let participant_rows = sqlx::query(
        r#"
        SELECT user_id, roles, muted, pinned, attributes,
               COALESCE(visible_from_seq, 0) AS visible_from_seq,
               COALESCE(mention_only, false) AS mention_only
        FROM conversation_participants
        WHERE tenant_id = $1 AND conversation_id = $2 AND quit_at IS NULL
        "#,
    )
    .bind(tenant_id)
    .bind(&conversation_id)
    .fetch_all(&*repo.pool)
    .await
    .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "Failed to get participants"))?;

    let mut participants = Vec::new();
    for p_row in participant_rows {
        let user_id: String = p_row.get("user_id");
        let roles: Vec<String> = p_row.get("roles");
        let muted: bool = p_row.get("muted");
        let pinned: bool = p_row.get("pinned");
        let attributes: Option<serde_json::Value> = p_row.get("attributes");
        let attributes: HashMap<String, String> = attributes
            .and_then(|v| serde_json::from_value(v).ok())
            .unwrap_or_default();

        participants.push(ConversationParticipant {
            user_id,
            roles,
            muted,
            pinned,
            attributes,
            visible_from_seq: p_row.get("visible_from_seq"),
            mention_only: p_row.get("mention_only"),
        });
    }

    Ok(Some(Conversation {
        tenant_id: tenant_id.to_string(),
        conversation_id,
        conversation_type,
        business_type,
        channel_id,
        display_name,
        attributes,
        participants,
        visibility,
        lifecycle_state,
        policy: None,
        created_at,
        updated_at,
    }))
}

pub(super) async fn update_conversation(
    repo: &PostgresConversationRepository,
    ctx: &flare_im_server_runtime::context::Context,
    conversation_id: &str,
    update: &ConversationUpdate,
) -> Result<()> {
    let tenant_id = required_tenant(ctx)?;
    let attributes = update
        .attributes
        .as_ref()
        .map(serde_json::to_value)
        .transpose()
        .map_err(|e| {
            map_infra_error(
                e,
                ErrorCode::SerializationError,
                "serialize session attributes",
            )
        })?;
    sqlx::query(
        r#"
        WITH previous AS (
            SELECT lifecycle_state
            FROM conversations
            WHERE tenant_id = $1 AND conversation_id = $2
            FOR NO KEY UPDATE
        ), updated AS (
            UPDATE conversations c
            SET display_name = COALESCE($3, c.display_name),
                attributes = COALESCE($4, c.attributes),
                visibility = COALESCE($5, c.visibility),
                lifecycle_state = COALESCE($6, c.lifecycle_state),
                updated_at = GREATEST(clock_timestamp(), c.updated_at + INTERVAL '1 millisecond')
            FROM previous
            WHERE c.tenant_id = $1 AND c.conversation_id = $2
            RETURNING (previous.lifecycle_state = 'archived') <> (c.lifecycle_state = 'archived')
                AS archive_changed
        )
        -- A lifecycle change updates the effective archive flag even when a client's
        -- local settings are dirty. Keep the member's personal archive preference.
        UPDATE conversation_participants sp
        SET settings_version = sp.settings_version + 1,
            updated_at = GREATEST(clock_timestamp(), sp.updated_at + INTERVAL '1 millisecond',
                                  sp.joined_at + INTERVAL '1 millisecond')
        FROM updated
        WHERE updated.archive_changed
          AND sp.tenant_id = $1 AND sp.conversation_id = $2
          AND NOT COALESCE(sp.is_deleted, false)
        "#,
    )
    .bind(tenant_id)
    .bind(conversation_id)
    .bind(update.display_name.as_deref())
    .bind(attributes)
    .bind(update.visibility.map(|value| value.code()))
    .bind(update.lifecycle_state.map(|value| value.as_str()))
    .execute(&*repo.pool)
    .await
    .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "Failed to update conversation"))?;

    debug!(%conversation_id, "Conversation updated");
    Ok(())
}

pub(super) async fn delete_conversation(
    repo: &PostgresConversationRepository,
    ctx: &flare_im_server_runtime::context::Context,
    conversation_id: &str,
    hard_delete: bool,
) -> Result<()> {
    let tenant_id = required_tenant(ctx)?;
    if hard_delete {
        hard_delete_conversation(repo, tenant_id, conversation_id).await?;
    } else {
        soft_delete_conversation(repo, ctx, tenant_id, conversation_id).await?;
    }

    debug!(conversation_id = %conversation_id, hard_delete = hard_delete, "Conversation deleted");
    Ok(())
}

async fn hard_delete_conversation(
    repo: &PostgresConversationRepository,
    tenant_id: &str,
    conversation_id: &str,
) -> Result<()> {
    // 物理删除：消息/事件与元数据一并清理，避免同 conversation_id 重建后 sync 拉回旧历史。
    let mut tx = repo
        .pool
        .begin()
        .await
        .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "begin transaction"))?;

    for stmt in [
        "DELETE FROM pinned_messages WHERE tenant_id = $1 AND conversation_id = $2",
        "DELETE FROM marked_messages WHERE tenant_id = $1 AND conversation_id = $2",
        "DELETE FROM events WHERE tenant_id = $1 AND conversation_id = $2",
        "DELETE FROM messages WHERE tenant_id = $1 AND conversation_id = $2",
    ] {
        sqlx::query(stmt)
            .bind(tenant_id)
            .bind(conversation_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| {
                map_infra_error(
                    e,
                    ErrorCode::DatabaseError,
                    "Failed to purge conversation messages",
                )
            })?;
    }

    sqlx::query("DELETE FROM conversations WHERE tenant_id = $1 AND conversation_id = $2")
        .bind(tenant_id)
        .bind(conversation_id)
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            map_infra_error(e, ErrorCode::DatabaseError, "Failed to delete conversation")
        })?;

    tx.commit().await.map_err(|e| {
        map_infra_error(
            e,
            ErrorCode::DatabaseError,
            "commit conversation hard delete",
        )
    })?;
    Ok(())
}

async fn soft_delete_conversation(
    repo: &PostgresConversationRepository,
    ctx: &flare_im_server_runtime::context::Context,
    tenant_id: &str,
    conversation_id: &str,
) -> Result<()> {
    // 用户侧软删除：只隐藏当前用户的会话视图，并把消息同步游标推进到当前尾部。
    // 这保留全局会话与对端视图；同一用户重新加入/重建会话后不会重新拉回删除前历史。
    //
    // 本人列表的未读清零，清到的位置记在参与者行的 last_sync_seq（只有这里写它），
    // 本人未读一律从它之后算。已读位置 last_read_seq 不动：它是别人看到的已读
    // （单聊 peer_read_seq、群已读摘要与名单），隐藏不是读过。删好友、拉黑在实现上
    // 就是隐藏主动方这一侧，推高它等于把「全部已读」和这个动作一起告诉对方。
    let user_id = require_user_id(ctx)?;
    let mut tx = repo.pool.begin().await.map_err(|e| {
        map_infra_error(
            e,
            ErrorCode::DatabaseError,
            "begin conversation soft delete",
        )
    })?;

    sqlx::query(
        r#"
        WITH tail AS (
            -- 与会话列表同一个尾部：会话行的 last_message_seq 由消费者异步推进，可能
            -- 落后于已落库的消息，取两者较大者（索引末端，不是全表扫）。
            SELECT GREATEST(
                COALESCE(c.last_message_seq, 0),
                COALESCE((
                    SELECT MAX(m.seq) FROM messages m
                    WHERE m.tenant_id = c.tenant_id AND m.conversation_id = c.conversation_id
                ), 0)
            ) AS max_seq
            FROM conversations c
            WHERE c.tenant_id = $1 AND c.conversation_id = $2
        ),
        participant AS (
            UPDATE conversation_participants sp
            SET
                is_deleted = TRUE,
                is_archived = FALSE,
                draft = NULL,
                unread_count = 0,
                last_sync_seq = GREATEST(COALESCE(sp.last_sync_seq, 0), (SELECT max_seq FROM tail)),
                updated_at = CURRENT_TIMESTAMP
            WHERE sp.tenant_id = $1
              AND sp.conversation_id = $2
              AND sp.user_id = $3
            RETURNING (SELECT max_seq FROM tail) AS max_seq
        )
        INSERT INTO user_sync_cursor (
            tenant_id, user_id, conversation_id, last_synced_seq, last_synced_ts, updated_at
        )
        SELECT $1, $3, $2, GREATEST(COALESCE(max_seq, 0), 0), (EXTRACT(EPOCH FROM CURRENT_TIMESTAMP) * 1000)::BIGINT, CURRENT_TIMESTAMP
        FROM participant
        ON CONFLICT (tenant_id, user_id, conversation_id)
        DO UPDATE SET
            last_synced_seq = GREATEST(COALESCE(user_sync_cursor.last_synced_seq, 0), EXCLUDED.last_synced_seq),
            last_synced_ts = GREATEST(COALESCE(user_sync_cursor.last_synced_ts, 0), EXCLUDED.last_synced_ts),
            updated_at = CURRENT_TIMESTAMP
        "#,
    )
    .bind(tenant_id)
    .bind(conversation_id)
    .bind(&user_id)
    .execute(&mut *tx)
    .await
    .map_err(|e| {
        map_infra_error(e, ErrorCode::DatabaseError, "Failed to soft delete conversation")
    })?;

    tx.commit().await.map_err(|e| {
        map_infra_error(
            e,
            ErrorCode::DatabaseError,
            "commit conversation soft delete",
        )
    })?;
    Ok(())
}
