//! 用户级通知设置（`user_notification_settings`）与会话通知订阅者
//! （`conversation_participants.notify_all`）的 PostgreSQL 读取。

use flare_im_server_runtime::error::{ErrorCode, Result, map_infra_error};
use sqlx::Row;

use super::PostgresConversationRepository;
use crate::domain::UserNotificationSettings;
use crate::domain::read_repo::NotificationSettingsReadRepository;
use crate::infrastructure::mapping::{SETTINGS_COLUMNS, required_app, settings_from_row};

#[async_trait::async_trait]
impl NotificationSettingsReadRepository for PostgresConversationRepository {
    async fn get_user_notification_settings(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        user_id: &str,
    ) -> Result<Option<UserNotificationSettings>> {
        let app_id = required_app(ctx)?;
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {SETTINGS_COLUMNS} FROM user_notification_settings \
             WHERE app_id = $1 AND user_id = $2"
        )))
        .bind(app_id)
        .bind(user_id)
        .fetch_optional(&*self.pool)
        .await
        .map_err(|e| {
            map_infra_error(
                e,
                ErrorCode::DatabaseError,
                "read user notification settings",
            )
        })?;
        Ok(row.as_ref().map(settings_from_row))
    }

    async fn batch_get_user_notification_settings(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        user_ids: &[String],
    ) -> Result<Vec<(String, UserNotificationSettings)>> {
        let app_id = required_app(ctx)?;
        if user_ids.is_empty() {
            return Ok(Vec::new());
        }
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT user_id, {SETTINGS_COLUMNS} FROM user_notification_settings \
             WHERE app_id = $1 AND user_id = ANY($2)"
        )))
        .bind(app_id)
        .bind(user_ids)
        .fetch_all(&*self.pool)
        .await
        .map_err(|e| {
            map_infra_error(
                e,
                ErrorCode::DatabaseError,
                "batch read user notification settings",
            )
        })?;
        Ok(rows
            .iter()
            .map(|row| (row.get::<String, _>("user_id"), settings_from_row(row)))
            .collect())
    }

    async fn list_notification_subscribers(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        after_user_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<String>> {
        let app_id = required_app(ctx)?;
        if limit == 0 {
            return Ok(Vec::new());
        }
        // 部分索引 idx_conversation_participants_notify_all 只收 notify_all 为真的行，按 user_id
        // 有序；空串小于任何非空的 user_id，第一页也走同一个范围条件。
        sqlx::query_scalar::<_, String>(
            r#"
            SELECT user_id::text
            FROM conversation_participants
            WHERE app_id = $1
              AND conversation_id = $2
              AND notify_all
              AND user_id > $3
              AND quit_at IS NULL
              AND NOT COALESCE(is_deleted, false)
              AND NOT COALESCE(muted, false)
              AND NOT mention_only
            ORDER BY user_id ASC
            LIMIT $4
            "#,
        )
        .bind(app_id)
        .bind(conversation_id)
        .bind(after_user_id.unwrap_or(""))
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&*self.pool)
        .await
        .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "list notification subscribers"))
    }
}
