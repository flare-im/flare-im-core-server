//! 单个会话的读取。

use super::*;

pub(super) async fn get_conversation(
    repo: &PostgresConversationRepository,
    ctx: &flare_im_server_runtime::context::Context,
    conversation_id: &str,
) -> Result<Option<Conversation>> {
    let app_id = required_app(ctx)?;
    let row = sqlx::query(
        r#"
        SELECT conversation_id, conversation_type, business_type, display_name,
               attributes, visibility, lifecycle_state, channel_id,
               created_at, updated_at
        FROM conversations
        WHERE app_id = $1 AND conversation_id = $2
        "#,
    )
    .bind(app_id)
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

    let visibility = crate::domain::ConversationVisibility::from_code(visibility_int);

    let lifecycle_state = match lifecycle_state.as_str() {
        "active" => crate::domain::ConversationLifecycleState::Active,
        "suspended" => crate::domain::ConversationLifecycleState::Suspended,
        "archived" => crate::domain::ConversationLifecycleState::Archived,
        "deleted" => crate::domain::ConversationLifecycleState::Deleted,
        _ => crate::domain::ConversationLifecycleState::Unspecified,
    };

    // 查询参与者：成员口径——未退出即成员，隐藏了会话的也在（详情的成员数与成员项、详情读的
    // 调用者核对都按它）。
    let participant_rows = sqlx::query(
        r#"
        SELECT user_id, roles, muted, pinned, attributes,
               COALESCE(visible_from_seq, 0) AS visible_from_seq,
               COALESCE(mention_only, false) AS mention_only,
               COALESCE(is_archived, false) AS archived
        FROM conversation_participants
        WHERE app_id = $1 AND conversation_id = $2 AND quit_at IS NULL
        "#,
    )
    .bind(app_id)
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
            archived: p_row.get("archived"),
        });
    }

    Ok(Some(Conversation {
        app_id: app_id.to_string(),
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
