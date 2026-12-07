//! 提示等级与载荷里的提示事实：决定一条推送要不要在设备上产生提示。

use super::*;
use flare_im_core_contracts::domain::push_task::{AlertClass, PushTaskPayloadKind};

/// 这个等级要不要在设备上产生提示。不提示的载荷（已读回执、能力包、只供同步的事实）
/// 只走在线一路，永远不建离线任务。
pub(super) fn class_alerts(class: AlertClass) -> bool {
    !matches!(class, AlertClass::Unspecified | AlertClass::None)
}

/// 一份推送载荷里与提示有关的事实，解码一次得出。
#[derive(Debug)]
pub(super) struct AlertFacts {
    /// 对没被点名的普通接收者的提示等级。
    pub(super) class: AlertClass,
    /// 载荷里那条要提示的消息提到了谁。
    pub(super) mentions: MentionTargets,
    /// 所代表的最新消息的会话 seq；载荷不属于会话时为 0。
    pub(super) conversation_seq: u64,
    /// 要提示的那条消息的服务端 ID；载荷里没有消息时为空。
    pub(super) message_id: String,
    /// 要提示的那条消息的发送者；载荷里没有消息时为空。
    pub(super) sender_id: String,
    /// 会话类型，决定闸门用哪一条响铃阶梯。
    pub(super) conversation_kind: ConversationKind,
}

impl AlertFacts {
    /// 不提示的载荷：解不出来的、以及本来就只走在线一路的类型。
    pub(super) fn silent() -> Self {
        Self {
            class: AlertClass::None,
            mentions: MentionTargets::unknown(),
            conversation_seq: 0,
            message_id: String::new(),
            sender_id: String::new(),
            conversation_kind: ConversationKind::Group,
        }
    }

    /// 由一条要提示的消息得出。`class` 是整份载荷的等级，`conversation_seq` 是它所在事件或
    /// 请求给出的 seq，为 0 时取消息自己的。
    pub(super) fn of_message(
        class: AlertClass,
        message: &flare_im_core_protocol_grpc_types::common::Message,
        conversation_seq: u64,
    ) -> Self {
        Self {
            class,
            mentions: mentions_of_message(message),
            conversation_seq: if conversation_seq == 0 {
                message.conversation_seq
            } else {
                conversation_seq
            },
            message_id: message.server_id.clone(),
            sender_id: message.sender_id.clone(),
            conversation_kind: conversation_kind(
                message.conversation_type,
                &message.conversation_id,
            ),
        }
    }
}

/// 解出一份载荷的提示事实。
///
/// 等级取载荷里各条消息的最高等级；提及、seq、消息标识与发送者取第一条要提示的消息——
/// 设备上最终展示的也是这一条。
pub(super) fn alert_facts(
    codec: &dyn PushPayloadCodec,
    payload_kind: PushTaskPayloadKind,
    push_payload: &[u8],
) -> AlertFacts {
    use flare_im_core_contracts::domain::push_policy::{event_alert_class, message_alert_class};
    match payload_kind {
        PushTaskPayloadKind::Message => {
            let Ok(request) = codec.decode_message(push_payload) else {
                return AlertFacts::silent();
            };
            let class = request
                .messages
                .iter()
                .map(message_alert_class)
                .fold(AlertClass::None, AlertClass::max);
            match request
                .messages
                .iter()
                .find(|message| class_alerts(message_alert_class(message)))
            {
                Some(message) => AlertFacts::of_message(class, message, 0),
                None => AlertFacts::silent(),
            }
        }
        PushTaskPayloadKind::Event => {
            let Ok(request) = codec.decode_event(push_payload) else {
                return AlertFacts::silent();
            };
            let class = request
                .events
                .iter()
                .map(event_alert_class)
                .fold(AlertClass::None, AlertClass::max);
            let alerting = request
                .events
                .iter()
                .filter(|event| class_alerts(event_alert_class(event)))
                .find_map(|event| match &event.payload {
                    Some(flare_im_core_protocol_grpc_types::common::event::Payload::Message(
                        message,
                    )) => Some((event, message)),
                    _ => None,
                });
            match alerting {
                Some((event, message)) => {
                    AlertFacts::of_message(class, message, event.conversation_seq)
                }
                None => AlertFacts::silent(),
            }
        }
        // 通知与自定义推送没有消息体：按普通消息提示，提及无从解析，也不属于任何会话。
        PushTaskPayloadKind::Notification | PushTaskPayloadKind::Custom => AlertFacts {
            class: AlertClass::Normal,
            ..AlertFacts::silent()
        },
        _ => AlertFacts::silent(),
    }
}

#[cfg(test)]
pub(super) fn mobile_message_payload_fixture() -> Vec<u8> {
    crate::infrastructure::adapters::GatewayPushPayloadCodec.encode_message(&MessagePushRequest {
        messages: vec![flare_im_core_protocol_grpc_types::common::Message::default()],
        ..Default::default()
    })
}
