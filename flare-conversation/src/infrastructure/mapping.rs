//! 读写共用的行与上下文映射：存储应用、不计未读的消息状态、通知设置行。

use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};
use sqlx::Row;
use sqlx::postgres::PgRow;

use crate::domain::{
    MultiDeviceAlertPolicy, NotificationPreview, QuietHours, UserNotificationSettings,
};

/// 不计入未读的消息状态：已撤回、已删除。取 proto `MessageStatus` 的枚举值绑定进 SQL，不在 SQL
/// 里写数字：`messages.status` 存的就是 proto 编码（撤回 5、删除 6）。
pub(crate) const UNREAD_EXCLUDED_STATUSES: [i32; 2] = [
    flare_im_core_protocol::common::MessageStatus::Recalled as i32,
    flare_im_core_protocol::common::MessageStatus::Deleted as i32,
];

/// 本仓储读写所用的应用：只取上下文。读接口经签名优先层（签名必带应用），会话管理接口按调用方
/// 元数据，事件消费者按事件声明的应用建上下文；缺失时报错，不再按应用 "0" 读写——单聊会话 ID
/// 不含应用，落到 "0" 会读写应用 0 的同 ID 会话（W11-T）。显式的应用 "0" 照常。
pub(crate) fn required_app(ctx: &flare_im_server_runtime::context::Context) -> Result<&str> {
    ctx.app_id()
        .filter(|app_id| !app_id.trim().is_empty())
        .ok_or_else(|| {
            ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                "app required for conversation storage",
            )
            .build_error()
        })
}

/// 用户级通知设置的列，读与写后回读共用。
pub(crate) const SETTINGS_COLUMNS: &str = "quiet_start_minute, quiet_end_minute, quiet_weekdays, \
     quiet_allow_mentions, preview, multi_device, foreground_alerts, sound, vibration, settings_version";

/// 存储行 → 领域值。列上的 CHECK 保证取值在范围内；万一读到范围外的值按默认处理，不让一行坏数据
/// 拖垮整批推送判定。
pub(crate) fn settings_from_row(row: &PgRow) -> UserNotificationSettings {
    let start: Option<i16> = row.get("quiet_start_minute");
    let end: Option<i16> = row.get("quiet_end_minute");
    let quiet_hours = match (start, end) {
        (Some(start), Some(end)) => Some(QuietHours {
            start_minute: u32::try_from(start).unwrap_or_default(),
            end_minute: u32::try_from(end).unwrap_or_default(),
            weekdays: u32::try_from(row.get::<i16, _>("quiet_weekdays")).unwrap_or_default(),
            allow_mentions: row.get("quiet_allow_mentions"),
        }),
        _ => None,
    };
    UserNotificationSettings {
        quiet_hours,
        preview: NotificationPreview::from_wire(i32::from(row.get::<i16, _>("preview")))
            .unwrap_or_default(),
        multi_device: MultiDeviceAlertPolicy::from_wire(i32::from(
            row.get::<i16, _>("multi_device"),
        ))
        .unwrap_or_default(),
        foreground_alerts: row.get("foreground_alerts"),
        sound: row.get("sound"),
        vibration: row.get("vibration"),
        settings_version: u64::try_from(row.get::<i64, _>("settings_version")).unwrap_or_default(),
    }
}
