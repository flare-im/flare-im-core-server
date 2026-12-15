//! 用户级通知设置（`user_notification_settings`）的 PostgreSQL 写入。

use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result, map_infra_error};

use super::PostgresConversationRepository;
use crate::domain::write_repo::NotificationSettingsWriteRepository;
use crate::domain::{QuietHoursChange, UserNotificationSettings, UserNotificationSettingsPatch};
use crate::infrastructure::mapping::{SETTINGS_COLUMNS, required_app, settings_from_row};

/// 写入时各列的新值：`$3` 为真时整体替换勿扰四列（取消时写 NULL 与默认值），否则保留；预览与
/// 多端策略、提醒开关为 NULL 时保留。插入与按版本更新共用这一段。
const SETTINGS_ASSIGNMENTS: &str = r#"
    quiet_start_minute = CASE WHEN $3::boolean THEN $4::smallint ELSE s.quiet_start_minute END,
    quiet_end_minute = CASE WHEN $3::boolean THEN $5::smallint ELSE s.quiet_end_minute END,
    quiet_weekdays = CASE WHEN $3::boolean THEN $6::smallint ELSE s.quiet_weekdays END,
    quiet_allow_mentions = CASE WHEN $3::boolean THEN $7::boolean ELSE s.quiet_allow_mentions END,
    preview = COALESCE($8::smallint, s.preview),
    multi_device = COALESCE($9::smallint, s.multi_device),
    foreground_alerts = COALESCE($10::boolean, s.foreground_alerts),
    sound = COALESCE($11::boolean, s.sound),
    vibration = COALESCE($12::boolean, s.vibration),
    settings_version = s.settings_version + 1,
    updated_at = CURRENT_TIMESTAMP"#;

fn smallint(value: u32) -> Result<i16> {
    i16::try_from(value).map_err(|_| {
        ErrorBuilder::new(
            ErrorCode::InvalidParameter,
            "notification setting out of range",
        )
        .build_error()
    })
}

fn wire_smallint(value: i32) -> Result<i16> {
    i16::try_from(value).map_err(|_| {
        ErrorBuilder::new(
            ErrorCode::InvalidParameter,
            "notification setting out of range",
        )
        .build_error()
    })
}

/// 勿扰四列的写入值：(是否替换, 开始, 结束, 星期, 放行点名)。
type QuietColumns = (bool, Option<i16>, Option<i16>, i16, bool);

fn quiet_columns(change: QuietHoursChange) -> Result<QuietColumns> {
    Ok(match change {
        QuietHoursChange::Keep => (false, None, None, 0, false),
        QuietHoursChange::Clear => (true, None, None, 0, false),
        QuietHoursChange::Set(quiet) => (
            true,
            Some(smallint(quiet.start_minute)?),
            Some(smallint(quiet.end_minute)?),
            smallint(quiet.weekdays)?,
            quiet.allow_mentions,
        ),
    })
}

#[async_trait::async_trait]
impl NotificationSettingsWriteRepository for PostgresConversationRepository {
    async fn update_user_notification_settings(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        user_id: &str,
        patch: &UserNotificationSettingsPatch,
    ) -> Result<UserNotificationSettings> {
        let app_id = required_app(ctx)?;
        let (replace_quiet, start, end, weekdays, allow_mentions) =
            quiet_columns(patch.quiet_hours)?;
        let preview = patch
            .preview
            .map(|preview| wire_smallint(preview.wire()))
            .transpose()?;
        let multi_device = patch
            .multi_device
            .map(|policy| wire_smallint(policy.wire()))
            .transpose()?;

        // 不校验版本：没有行就以默认值为底插入（版本 1），有行就按补丁改并加一。
        // 校验版本：只改版本相符的那一行；没存过的用户当前版本是 0，非 0 的基准版本必然冲突。
        let sql = if patch.base_settings_version == 0 {
            format!(
                r#"
                INSERT INTO user_notification_settings AS s (
                    app_id, user_id, quiet_start_minute, quiet_end_minute, quiet_weekdays,
                    quiet_allow_mentions, preview, multi_device, foreground_alerts, sound, vibration,
                    settings_version, updated_at
                )
                VALUES (
                    $1, $2, $4::smallint, $5::smallint, $6::smallint, $7::boolean,
                    COALESCE($8::smallint, 0), COALESCE($9::smallint, 0),
                    COALESCE($10::boolean, TRUE), COALESCE($11::boolean, TRUE),
                    COALESCE($12::boolean, TRUE), 1, CURRENT_TIMESTAMP
                )
                ON CONFLICT (app_id, user_id) DO UPDATE SET {SETTINGS_ASSIGNMENTS}
                RETURNING {SETTINGS_COLUMNS}
                "#
            )
        } else {
            format!(
                r#"
                UPDATE user_notification_settings AS s SET {SETTINGS_ASSIGNMENTS}
                WHERE s.app_id = $1 AND s.user_id = $2 AND s.settings_version = $13
                RETURNING {SETTINGS_COLUMNS}
                "#
            )
        };
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(app_id)
            .bind(user_id)
            .bind(replace_quiet)
            .bind(start)
            .bind(end)
            .bind(weekdays)
            .bind(allow_mentions)
            .bind(preview)
            .bind(multi_device)
            .bind(patch.switches.foreground_alerts)
            .bind(patch.switches.sound)
            .bind(patch.switches.vibration);
        if patch.base_settings_version != 0 {
            query = query.bind(i64::try_from(patch.base_settings_version).unwrap_or(i64::MAX));
        }
        let row = query.fetch_optional(&*self.pool).await.map_err(|e| {
            map_infra_error(
                e,
                ErrorCode::DatabaseError,
                "update user notification settings",
            )
        })?;
        let Some(row) = row else {
            return Err(ErrorBuilder::new(
                ErrorCode::HttpConflict,
                "user notification settings version conflict",
            )
            .build_error());
        };
        Ok(settings_from_row(&row))
    }
}
