use flare_im_core_protocol::common::sync::Payload;
use flare_im_core_protocol::common::sync_res::Payload as ResPayload;
use flare_im_core_protocol::common::sync_slice_item::Payload as SlicePayload;
use flare_im_core_protocol::common::{
    ConversationsAllSync, NotificationPreview, QueryEventsSync, QuietHours, Sync, SyncRes,
    UserNotificationSettings, UserNotificationSettingsSync,
};
use flare_im_server_runtime::error::ErrorCode;
use prost::Message as _;

use crate::application::queries::sync::{
    ConversationMessagesPage, EventReplayPreset, SyncItem, SyncItemPayload, SyncReply, SyncRequest,
};

fn sync(payload: Option<Payload>) -> Sync {
    Sync {
        device_id: "device-a".to_string(),
        payload,
    }
}

#[test]
fn missing_and_unsupported_payloads_are_invalid_parameters() {
    for request in [
        sync(None),
        sync(Some(Payload::ConversationsAll(
            ConversationsAllSync::default(),
        ))),
    ] {
        let error = SyncRequest::try_from(request).unwrap_err();
        assert_eq!(error.code(), Some(ErrorCode::InvalidParameter));
    }
}

#[test]
fn replay_preset_maps_known_values_and_rejects_unknown_ones() {
    let request = SyncRequest::try_from(sync(Some(Payload::QueryEvents(QueryEventsSync {
        conversation_id: "c1".to_string(),
        replay_preset: flare_im_core_protocol::common::EventReplayPreset::AllPersisted as i32,
        ..Default::default()
    }))))
    .unwrap();
    let SyncRequest::QueryEvents(query) = request else {
        panic!("expected query events");
    };
    assert_eq!(query.replay_preset, EventReplayPreset::AllPersisted);

    let error = SyncRequest::try_from(sync(Some(Payload::QueryEvents(QueryEventsSync {
        replay_preset: 99,
        ..Default::default()
    }))))
    .unwrap_err();
    assert_eq!(error.code(), Some(ErrorCode::InvalidParameter));
}

/// 通知设置是不透明载荷：补丁原样编码进命令，结果原样解码回客户端记录。
#[test]
fn notification_settings_pass_through_as_opaque_payloads() {
    let quiet = QuietHours {
        start_minute: 22 * 60,
        end_minute: 7 * 60,
        weekdays: 0,
        allow_mentions: true,
    };
    let patch = UserNotificationSettingsSync {
        quiet_hours: Some(quiet),
        clear_quiet_hours: false,
        preview: Some(NotificationPreview::Hidden as i32),
        multi_device: None,
        foreground_alerts: Some(true),
        sound: None,
        vibration: Some(false),
        base_settings_version: 4,
    };
    let request =
        SyncRequest::try_from(sync(Some(Payload::UserNotificationSettings(patch)))).unwrap();
    let SyncRequest::UserNotificationSettings(command) = request else {
        panic!("expected notification settings patch");
    };
    assert_eq!(command.base_settings_version, 4);
    assert_eq!(
        UserNotificationSettingsSync::decode(command.encoded.as_slice()).unwrap(),
        patch
    );

    let settings = UserNotificationSettings {
        quiet_hours: Some(quiet),
        foreground_alerts: Some(true),
        sound: Some(true),
        vibration: Some(false),
        settings_version: 5,
        ..Default::default()
    };
    let res = SyncRes::try_from(SyncReply::UserNotificationSettings(Some(
        settings.encode_to_vec(),
    )))
    .unwrap();
    let Some(ResPayload::UserNotificationSettings(res)) = res.payload else {
        panic!("expected notification settings response");
    };
    assert_eq!(res.settings, Some(settings));

    let error = SyncRes::try_from(SyncReply::GetUserNotificationSettings(Some(vec![
        0xff, 0xff,
    ])))
    .unwrap_err();
    assert_ne!(error.code(), Some(ErrorCode::InvalidParameter));
}

#[test]
fn sync_items_map_to_slice_payloads() {
    let res = SyncRes::try_from(SyncReply::SingleConversation(ConversationMessagesPage {
        conversation_id: "c1".to_string(),
        items: vec![SyncItem {
            conversation_seq: 7,
            created_at: 0,
            payload: SyncItemPayload::Tombstone {
                tombstone_id: "c1:7".to_string(),
                reason: Some("storage_missing_committed_seq".to_string()),
            },
        }],
        max_conversation_seq: 7,
        ..Default::default()
    }))
    .unwrap();
    let Some(ResPayload::SingleConversation(page)) = res.payload else {
        panic!("expected single conversation response");
    };
    assert_eq!(page.max_conversation_seq, 7);
    let Some(SlicePayload::Tombstone(tombstone)) = &page.items[0].payload else {
        panic!("expected tombstone");
    };
    assert_eq!(tombstone.tombstone_id, "c1:7");
}
