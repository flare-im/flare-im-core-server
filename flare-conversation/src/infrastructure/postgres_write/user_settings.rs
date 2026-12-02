//! 会话个人设置的写入。

use super::*;

pub(super) async fn update_user_settings(
    repo: &PostgresConversationRepository,
    ctx: &flare_im_server_runtime::context::Context,
    patch: &crate::domain::model::UpdateConversationUserSettingsPatch,
) -> Result<crate::domain::model::ConversationUserSettings> {
    use crate::domain::model::ConversationUserSettings;

    let tenant_id = required_tenant(ctx)?;
    let user_id = require_user_id(ctx)?;

    let has_patch = patch.is_pinned.is_some()
        || patch.is_mention_only.is_some()
        || patch.is_muted.is_some()
        || patch.is_archived.is_some()
        || patch.draft.is_some()
        || patch.clear_history_through_seq.is_some()
        || patch.notify_all.is_some();
    if !has_patch {
        return Err(ErrorBuilder::new(
            ErrorCode::InvalidParameter,
            "at least one user setting field is required",
        )
        .build_error());
    }

    let row = sqlx::query(
        r#"
        WITH conversation AS (
            SELECT tenant_id, conversation_id, last_message_seq, lifecycle_state
            FROM conversations
            WHERE tenant_id = $1 AND conversation_id = $2
            FOR SHARE
        )
        UPDATE conversation_participants sp
        SET
            pinned = CASE WHEN $5::bool IS NOT NULL THEN $5 ELSE sp.pinned END,
            muted = CASE WHEN $6::bool IS NOT NULL THEN $6 ELSE sp.muted END,
            mention_only = CASE WHEN $9::bool IS NOT NULL THEN $9 ELSE sp.mention_only END,
            notify_all = CASE WHEN $11::bool IS NOT NULL THEN $11 ELSE sp.notify_all END,
            is_archived = CASE
                WHEN c.lifecycle_state <> 'archived' AND $7::bool IS NOT NULL THEN $7
                ELSE sp.is_archived
            END,
            draft = CASE
                WHEN $8::text IS NULL THEN sp.draft
                WHEN $8 = '' THEN NULL
                ELSE $8
            END,
            history_cleared_through_seq = CASE WHEN $10::bigint IS NULL THEN sp.history_cleared_through_seq
            ELSE GREATEST(
                sp.history_cleared_through_seq,
                LEAST($10::bigint, GREATEST(
                    c.last_message_seq,
                    (SELECT m.seq FROM messages m
                     WHERE m.tenant_id = sp.tenant_id AND m.conversation_id = sp.conversation_id
                     ORDER BY m.seq DESC LIMIT 1),
                    0
                ))
            ) END,
            settings_version = sp.settings_version + 1,
            updated_at = CURRENT_TIMESTAMP
        FROM conversation c
        WHERE sp.tenant_id = $1
          AND sp.conversation_id = $2
          AND sp.user_id = $3
          AND c.tenant_id = sp.tenant_id AND c.conversation_id = sp.conversation_id
          AND NOT COALESCE(sp.is_deleted, false)
          AND ($10::bigint IS NULL OR (sp.quit_at IS NULL AND c.lifecycle_state != 'deleted'))
          AND ($4 = 0 OR sp.settings_version = $4)
        RETURNING sp.pinned, sp.muted, sp.mention_only,
                  (c.lifecycle_state = 'archived' OR sp.is_archived) AS is_archived, sp.draft,
                  sp.settings_version, sp.history_cleared_through_seq, sp.notify_all
        "#,
    )
    .bind(tenant_id)
    .bind(&patch.conversation_id)
    .bind(&user_id)
    .bind(patch.base_settings_version as i64)
    .bind(patch.is_pinned)
    .bind(patch.is_muted)
    .bind(patch.is_archived)
    .bind(patch.draft.as_deref())
    .bind(patch.is_mention_only)
    .bind(patch.clear_history_through_seq.map(|seq| i64::try_from(seq).unwrap_or(i64::MAX)))
    .bind(patch.notify_all)
    .fetch_optional(&*repo.pool)
    .await
    .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "update user settings"))?;

    let Some(row) = row else {
        if patch.base_settings_version > 0 {
            return Err(ErrorBuilder::new(
                ErrorCode::HttpConflict,
                "user settings version conflict or participant not found",
            )
            .build_error());
        }
        return Err(ErrorBuilder::new(
            ErrorCode::HttpNotFound,
            "conversation participant not found",
        )
        .build_error());
    };

    Ok(ConversationUserSettings {
        is_pinned: row.get("pinned"),
        is_muted: row.get("muted"),
        is_mention_only: row.get("mention_only"),
        is_archived: row.get("is_archived"),
        draft: row.get::<Option<String>, _>("draft"),
        settings_version: row.get::<i64, _>("settings_version").max(0) as u64,
        history_cleared_through_seq: row.get::<i64, _>("history_cleared_through_seq") as u64,
        notify_all: row.get("notify_all"),
    })
}
