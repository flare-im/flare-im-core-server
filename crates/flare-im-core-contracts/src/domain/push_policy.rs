//! Mobile alerts are optional display, never a substitute for client state synchronization.
use flare_im_core_protocol::common::{
    Event, EventType, Message, event::Payload, message_content::Content,
};

use super::push_task::AlertClass;
use crate::constants::user_inbox::is_user_inbox_conversation_id;

pub fn message_has_mobile_alert(message: &Message) -> bool {
    match message.content.as_ref().and_then(|c| c.content.as_ref()) {
        Some(Content::Notification(notice)) => {
            !(notice.title.trim().is_empty()
                && notice.body.trim().is_empty()
                && !notice.show_in_list
                && !notice.show_badge
                && !notice.play_sound)
        }
        // 系统消息：声音与角标都明确关掉才不提示；没声明按普通消息。
        Some(Content::System(system)) => {
            !(system.play_sound == Some(false) && system.show_badge == Some(false))
        }
        _ => true,
    }
}

pub fn event_has_mobile_alert(event: &Event) -> bool {
    event.r#type == EventType::EventMessage as i32
        && matches!(&event.payload,Some(Payload::Message(message)) if message_has_mobile_alert(message))
}

/// 一条消息对「没被点名的普通接收者」的提示等级。
///
/// 是否点名因接收者而异，由推送路由在逐个接收者时升到 [`AlertClass::Mention`]；这里不看提及。
/// 通知类与系统消息按内容声明的提醒策略：要响铃的是普通消息，不响但仍要提示（计角标、进列表）的是
/// 静默更新，都不要则不提示。系统消息没声明的按普通消息；其余内容一律是普通消息。
pub fn message_alert_class(message: &Message) -> AlertClass {
    let play_sound = match message.content.as_ref().and_then(|c| c.content.as_ref()) {
        Some(Content::Notification(notice)) => notice.play_sound,
        Some(Content::System(system)) => system.play_sound != Some(false),
        _ => true,
    };
    if play_sound {
        AlertClass::Normal
    } else if message_has_mobile_alert(message) {
        AlertClass::Silent
    } else {
        AlertClass::None
    }
}

/// 事件的提示等级：只有承载消息的事件可能提示，其余（撤回、编辑、已读、表情回应等）一律不提示。
pub fn event_alert_class(event: &Event) -> AlertClass {
    if event.r#type != EventType::EventMessage as i32 {
        return AlertClass::None;
    }
    match &event.payload {
        Some(Payload::Message(message)) => message_alert_class(message),
        _ => AlertClass::None,
    }
}

/// 需要网关跟踪送达确认、确认超时要转推送的等级。`None` 不跟踪。
pub fn alert_class_needs_delivery_watch(class: AlertClass) -> bool {
    !matches!(class, AlertClass::Unspecified | AlertClass::None)
}

/// 通知在设备上的覆盖范围：槽位与合并键都按它取。普通会话按会话；用户收件箱里的通知互不相干，
/// 每条按消息各占一个（`inbox:<用户>#<消息>`），否则后一条会替换掉前一条。客户端核心用同一规则，
/// 链路与推送两条路径的通知才能落在同一条上。
pub fn alert_scope<'a>(conversation_id: &'a str, message_id: &str) -> std::borrow::Cow<'a, str> {
    let message_id = message_id.trim();
    if is_user_inbox_conversation_id(conversation_id) && !message_id.is_empty() {
        std::borrow::Cow::Owned(format!("{conversation_id}#{message_id}"))
    } else {
        std::borrow::Cow::Borrowed(conversation_id)
    }
}

/// 同一会话的通知在设备上互相覆盖所用的合并键，也用作分组键。
///
/// 厂商对长度有上限（APNs 的 `apns-collapse-id` 最多 64 字节），会话 ID 又可能含不宜出现在
/// 头部里的字符，所以取应用与会话的 SHA-256 前 16 字节的十六进制，固定 34 字节。
/// 客户端核心用同一算法给本地通知取标识，链路与推送两条路径的通知才能互相覆盖。
pub fn conversation_collapse_key(app_id: &str, conversation_id: &str) -> String {
    use sha2::{Digest, Sha256};
    use std::fmt::Write as _;

    let mut hasher = Sha256::new();
    hasher.update(app_id.as_bytes());
    hasher.update([0u8]);
    hasher.update(conversation_id.as_bytes());
    let digest = hasher.finalize();
    let mut key = String::with_capacity(34);
    key.push_str("c:");
    for byte in &digest[..16] {
        let _ = write!(key, "{byte:02x}");
    }
    key
}

/// 一台设备上摘要通知（「N 个会话有 M 条新消息」）的合并键，也用作分组键。
///
/// 摘要跨会话，一台设备只有一条：取应用、用户与设备的 SHA-256 前 16 字节的十六进制，前缀 `d:`，
/// 固定 34 字节，与会话合并键（`c:`）同样的长度与字符集，永远不会与任何会话的键相同。
pub fn device_digest_collapse_key(app_id: &str, user_id: &str, device_id: &str) -> String {
    use sha2::{Digest, Sha256};
    use std::fmt::Write as _;

    let mut hasher = Sha256::new();
    hasher.update(app_id.as_bytes());
    hasher.update([0u8]);
    hasher.update(user_id.as_bytes());
    hasher.update([0u8]);
    hasher.update(device_id.as_bytes());
    let digest = hasher.finalize();
    let mut key = String::with_capacity(34);
    key.push_str("d:");
    for byte in &digest[..16] {
        let _ = write!(key, "{byte:02x}");
    }
    key
}

#[cfg(test)]
mod tests {
    use super::*;
    use flare_im_core_protocol::common::{MessageContent, NotificationContent, SystemContent};
    #[test]
    fn sync_facts_keep_their_carrier_but_cannot_become_mobile_alerts() {
        let mut message = Message {
            content: Some(MessageContent {
                content: Some(Content::Notification(NotificationContent::default())),
            }),
            ..Default::default()
        };
        assert!(!message_has_mobile_alert(&message));
        if let Some(Content::Notification(notice)) =
            message.content.as_mut().and_then(|c| c.content.as_mut())
        {
            notice.body = "Visible optional notice".into();
        }
        assert!(message_has_mobile_alert(&message));
        let mut event = Event {
            r#type: EventType::EventReadReceipt as i32,
            payload: Some(Payload::Message(message)),
            ..Default::default()
        };
        assert!(!event_has_mobile_alert(&event));
        event.r#type = EventType::EventMessage as i32;
        assert!(event_has_mobile_alert(&event));
        event.payload = None;
        assert!(!event_has_mobile_alert(&event));
    }

    fn notice_message(notice: NotificationContent) -> Message {
        Message {
            content: Some(MessageContent {
                content: Some(Content::Notification(notice)),
            }),
            ..Default::default()
        }
    }

    #[test]
    fn notification_content_maps_to_normal_silent_or_none() {
        assert_eq!(
            message_alert_class(&Message::default()),
            AlertClass::Normal,
            "非通知类内容一律是普通消息"
        );
        assert_eq!(
            message_alert_class(&notice_message(NotificationContent::default())),
            AlertClass::None
        );
        assert_eq!(
            message_alert_class(&notice_message(NotificationContent {
                show_badge: true,
                ..Default::default()
            })),
            AlertClass::Silent
        );
        assert_eq!(
            message_alert_class(&notice_message(NotificationContent {
                body: "x".into(),
                play_sound: true,
                ..Default::default()
            })),
            AlertClass::Normal
        );
    }

    fn system_message(play_sound: Option<bool>, show_badge: Option<bool>) -> Message {
        Message {
            content: Some(MessageContent {
                content: Some(Content::System(SystemContent {
                    event_kind: "x.y".into(),
                    body: "notice".into(),
                    play_sound,
                    show_badge,
                    ..Default::default()
                })),
            }),
            ..Default::default()
        }
    }

    /// r19（X2）：系统消息带的提醒策略与通知类内容同一规则（I4）。都关掉的既不响铃也不计角标
    /// （不提示，送达确认也不跟踪），只关声音的静默更新，没声明的照旧按普通消息。
    #[test]
    fn a_system_message_that_declines_sound_and_badge_neither_rings_nor_counts() {
        let quiet = system_message(Some(false), Some(false));
        assert_eq!(message_alert_class(&quiet), AlertClass::None);
        assert!(!message_has_mobile_alert(&quiet));
        assert!(!alert_class_needs_delivery_watch(message_alert_class(
            &quiet
        )));
        assert_eq!(
            message_alert_class(&system_message(Some(false), None)),
            AlertClass::Silent
        );
        assert_eq!(
            message_alert_class(&system_message(Some(false), Some(true))),
            AlertClass::Silent
        );
        assert_eq!(
            message_alert_class(&system_message(None, None)),
            AlertClass::Normal
        );
        assert_eq!(
            message_alert_class(&system_message(Some(true), Some(false))),
            AlertClass::Normal
        );
    }

    #[test]
    fn only_message_events_can_alert() {
        let mut event = Event {
            r#type: EventType::EventReadReceipt as i32,
            payload: Some(Payload::Message(Message::default())),
            ..Default::default()
        };
        assert_eq!(event_alert_class(&event), AlertClass::None);
        assert!(!alert_class_needs_delivery_watch(event_alert_class(&event)));
        event.r#type = EventType::EventMessage as i32;
        assert_eq!(event_alert_class(&event), AlertClass::Normal);
        assert!(alert_class_needs_delivery_watch(event_alert_class(&event)));
        event.payload = None;
        assert_eq!(event_alert_class(&event), AlertClass::None);
    }

    #[test]
    fn collapse_key_is_stable_short_and_app_scoped() {
        let key = conversation_collapse_key("0", "conv-1");
        assert_eq!(key.len(), 34);
        assert!(key.starts_with("c:"));
        assert!(key[2..].bytes().all(|b| b.is_ascii_hexdigit()));
        assert_eq!(key, conversation_collapse_key("0", "conv-1"));
        assert_ne!(key, conversation_collapse_key("1", "conv-1"));
        assert_ne!(key, conversation_collapse_key("0", "conv-2"));
        // 分隔符参与摘要：("a", "bc") 与 ("ab", "c") 不能撞。
        assert_ne!(
            conversation_collapse_key("a", "bc"),
            conversation_collapse_key("ab", "c")
        );
    }

    #[test]
    fn inbox_notices_each_get_their_own_scope() {
        assert_eq!(alert_scope("conv-1", "m1"), "conv-1");
        assert_eq!(alert_scope("inbox:u1", "m1"), "inbox:u1#m1");
        assert_eq!(alert_scope("inbox:u1", " "), "inbox:u1");
        assert_ne!(
            conversation_collapse_key("0", &alert_scope("inbox:u1", "m1")),
            conversation_collapse_key("0", &alert_scope("inbox:u1", "m2"))
        );
        // 引擎按同一规则算合并键；这条向量两边都锁住。
        assert_eq!(
            conversation_collapse_key("0", &alert_scope("inbox:u1", "m1")),
            "c:40f63b98a6d190f01d6136d93dceb762"
        );
    }

    #[test]
    fn digest_key_is_per_device_and_never_a_conversation_key() {
        let key = device_digest_collapse_key("0", "u1", "phone");
        assert_eq!(key.len(), 34);
        assert!(key.starts_with("d:"));
        assert!(key[2..].bytes().all(|b| b.is_ascii_hexdigit()));
        assert_eq!(key, device_digest_collapse_key("0", "u1", "phone"));
        assert_ne!(key, device_digest_collapse_key("0", "u1", "pad"));
        assert_ne!(key, device_digest_collapse_key("0", "u2", "phone"));
        assert_ne!(key, device_digest_collapse_key("1", "u1", "phone"));
        assert_ne!(
            device_digest_collapse_key("0", "a", "bc"),
            device_digest_collapse_key("0", "ab", "c")
        );
        assert_ne!(key[2..], conversation_collapse_key("0", "u1")[2..]);
    }
}
