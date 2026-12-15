//! 用户级通知设置的 wire 转换：设置两向、部分更新命令、批量读与订阅者分页。

use flare_im_core_protocol::common::{
    QuietHours as ProtoQuietHours, UserNotificationSettings as ProtoUserNotificationSettings,
};
use flare_im_core_protocol_grpc::conversation::{
    BatchGetUserNotificationSettingsRequest, ListNotificationSubscribersRequest,
    ListNotificationSubscribersResponse, UpdateUserNotificationSettingsRequest,
};

use crate::application::commands::UpdateUserNotificationSettingsCommand;
use crate::application::queries::{
    BatchGetUserNotificationSettingsQuery, ListNotificationSubscribersQuery,
};
use crate::domain::aggregate::notification_settings::NotificationSwitchesPatch;
use crate::domain::{NotificationSubscriberPage, QuietHours, UserNotificationSettings};

impl From<UserNotificationSettings> for ProtoUserNotificationSettings {
    fn from(settings: UserNotificationSettings) -> Self {
        Self {
            quiet_hours: settings.quiet_hours.map(|quiet| ProtoQuietHours {
                start_minute: quiet.start_minute,
                end_minute: quiet.end_minute,
                weekdays: quiet.weekdays,
                allow_mentions: quiet.allow_mentions,
            }),
            preview: settings.preview.wire(),
            multi_device: settings.multi_device.wire(),
            foreground_alerts: Some(settings.foreground_alerts),
            sound: Some(settings.sound),
            vibration: Some(settings.vibration),
            settings_version: settings.settings_version,
        }
    }
}

/// 线上的勿扰时段 → 领域值（未校验，校验在构造补丁时做）。
impl From<ProtoQuietHours> for QuietHours {
    fn from(quiet: ProtoQuietHours) -> Self {
        Self {
            start_minute: quiet.start_minute,
            end_minute: quiet.end_minute,
            weekdays: quiet.weekdays,
            allow_mentions: quiet.allow_mentions,
        }
    }
}

impl From<UpdateUserNotificationSettingsRequest> for UpdateUserNotificationSettingsCommand {
    fn from(req: UpdateUserNotificationSettingsRequest) -> Self {
        Self {
            quiet_hours: req.quiet_hours.map(Into::into),
            clear_quiet_hours: req.clear_quiet_hours,
            preview: req.preview,
            multi_device: req.multi_device,
            switches: NotificationSwitchesPatch {
                foreground_alerts: req.foreground_alerts,
                sound: req.sound,
                vibration: req.vibration,
            },
            base_settings_version: req.base_settings_version,
        }
    }
}

impl From<BatchGetUserNotificationSettingsRequest> for BatchGetUserNotificationSettingsQuery {
    fn from(req: BatchGetUserNotificationSettingsRequest) -> Self {
        Self {
            user_ids: req.user_ids,
        }
    }
}

impl From<ListNotificationSubscribersRequest> for ListNotificationSubscribersQuery {
    fn from(req: ListNotificationSubscribersRequest) -> Self {
        Self {
            conversation_id: req.conversation_id,
            page_token: req.page_token,
            page_size: req.page_size,
        }
    }
}

impl From<NotificationSubscriberPage> for ListNotificationSubscribersResponse {
    fn from(page: NotificationSubscriberPage) -> Self {
        Self {
            user_ids: page.user_ids,
            next_page_token: page.next_page_token.unwrap_or_default(),
            truncated: page.truncated,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{MultiDeviceAlertPolicy, NotificationPreview};

    #[test]
    fn settings_map_to_the_wire_shape() {
        let wire = ProtoUserNotificationSettings::from(UserNotificationSettings {
            quiet_hours: Some(QuietHours {
                start_minute: 22 * 60,
                end_minute: 7 * 60,
                weekdays: 0b001_1111,
                allow_mentions: true,
            }),
            preview: NotificationPreview::SenderOnly,
            multi_device: MultiDeviceAlertPolicy::BadgeOnly,
            settings_version: 9,
            foreground_alerts: false,
            sound: true,
            vibration: false,
        });
        let quiet = wire.quiet_hours.expect("quiet hours");
        assert_eq!(quiet.start_minute, 1320);
        assert_eq!(quiet.end_minute, 420);
        assert_eq!(quiet.weekdays, 0b001_1111);
        assert!(quiet.allow_mentions);
        assert_eq!(
            wire.preview,
            flare_im_core_protocol::common::NotificationPreview::SenderOnly as i32
        );
        assert_eq!(
            wire.multi_device,
            flare_im_core_protocol::common::MultiDeviceAlertPolicy::BadgeOnly as i32
        );
        assert_eq!(wire.settings_version, 9);
        assert_eq!(wire.foreground_alerts, Some(false));
        assert_eq!(wire.sound, Some(true));
        assert_eq!(wire.vibration, Some(false));

        let defaults = ProtoUserNotificationSettings::from(UserNotificationSettings::default());
        assert!(defaults.quiet_hours.is_none());
        assert_eq!(defaults.preview, 0);
        assert_eq!(defaults.multi_device, 0);
        assert_eq!(defaults.settings_version, 0);
        assert_eq!(defaults.foreground_alerts, Some(true));
        assert_eq!(defaults.sound, Some(true));
        assert_eq!(defaults.vibration, Some(true));
    }

    #[test]
    fn switch_patch_keeps_omissions_and_explicit_false_distinct() {
        let command =
            UpdateUserNotificationSettingsCommand::from(UpdateUserNotificationSettingsRequest {
                foreground_alerts: None,
                sound: Some(false),
                vibration: Some(true),
                ..Default::default()
            });
        assert_eq!(command.switches.foreground_alerts, None);
        assert_eq!(command.switches.sound, Some(false));
        assert_eq!(command.switches.vibration, Some(true));
    }

    #[test]
    fn a_subscriber_page_maps_to_the_wire_shape() {
        let wire = ListNotificationSubscribersResponse::from(NotificationSubscriberPage {
            user_ids: vec!["a".into(), "b".into()],
            next_page_token: Some("2:b".into()),
            truncated: false,
        });
        assert_eq!(wire.user_ids, ["a", "b"]);
        assert_eq!(wire.next_page_token, "2:b");
        assert!(!wire.truncated);

        let last = ListNotificationSubscribersResponse::from(NotificationSubscriberPage {
            user_ids: vec!["z".into()],
            next_page_token: None,
            truncated: true,
        });
        assert_eq!(last.next_page_token, "");
        assert!(last.truncated);
    }
}
