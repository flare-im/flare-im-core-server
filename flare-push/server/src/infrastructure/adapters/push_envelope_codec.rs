//! protobuf `PushEnvelope` → 领域 [`PushEnvelope`]：信封的载荷在这里编成网关请求。

use std::collections::HashMap;

use flare_im_core_contracts::domain::push_task::{PushTaskPayloadKind, TEST_PUSH_SYSTEM_TYPE};
use flare_im_core_protocol::common::{
    Ack, AckPayload, CustomData, CustomPayload, NotificationKind, NotificationMessage,
    NotificationPayload, NotificationPriority, PushAck, PushOptions, SystemPayload, ack,
    notification_message, push_envelope,
};
use flare_im_core_protocol_grpc::access_gateway;
use prost::Message as _;

use crate::domain::aggregate::{PushEnvelope, PushEnvelopeContent, PushTargetType, TestPushTarget};

impl From<flare_im_core_protocol::PushEnvelope> for PushEnvelope {
    fn from(envelope: flare_im_core_protocol::PushEnvelope) -> Self {
        let options = gateway_options(&envelope.options, &envelope.target_device_ids);
        let test = matches!(
            &envelope.payload,
            Some(push_envelope::Payload::System(system)) if system.system_type == TEST_PUSH_SYSTEM_TYPE
        )
        .then(|| TestPushTarget {
            device_ids: envelope.target_device_ids.clone(),
        });
        let content = envelope.payload.map(|payload| {
            gateway_request(
                &envelope.envelope_id,
                payload,
                envelope.target_user_ids.clone(),
                options,
            )
        });
        PushEnvelope {
            envelope_id: envelope.envelope_id,
            app_id: envelope.app_id,
            // 不认识的目标按未指定处理，路由会拒绝。
            target_type: PushTargetType::from_wire(envelope.target_type).unwrap_or_default(),
            target_user_ids: envelope.target_user_ids,
            priority: envelope.options.as_ref().map(|o| o.priority).unwrap_or(5),
            expire_at: envelope.options.as_ref().and_then(|o| o.expire_at),
            headers: envelope.headers,
            content,
            test,
        }
    }
}

fn gateway_options(
    options: &Option<PushOptions>,
    device_ids: &[String],
) -> Option<access_gateway::PushOptions> {
    if options.is_none() && device_ids.is_empty() {
        return None;
    }

    let common = options.as_ref();
    Some(access_gateway::PushOptions {
        require_ack: common.map(|o| o.require_ack).unwrap_or(false),
        priority: common.map(|o| o.priority).unwrap_or(5),
        expire_at_ms: common.and_then(|o| o.expire_at).unwrap_or_default(),
        offline_push: false,
        device_ids: device_ids.to_vec(),
        platforms: Vec::new(),
        delivery_mode: 0,
        allow_duplicate: false,
        enforce_order: false,
        shard_key: String::new(),
    })
}

fn gateway_request(
    envelope_id: &str,
    payload: push_envelope::Payload,
    user_ids: Vec<String>,
    options: Option<access_gateway::PushOptions>,
) -> PushEnvelopeContent {
    let content = |kind, message_id, gateway_request| PushEnvelopeContent {
        kind,
        message_id,
        gateway_request,
    };
    match payload {
        push_envelope::Payload::Ack(ack) => {
            let req = access_gateway::PushAckRequest {
                user_ids,
                ack: Some(ack_from_payload(envelope_id, ack)),
                options,
            };
            content(
                PushTaskPayloadKind::Ack,
                envelope_id.to_string(),
                req.encode_to_vec(),
            )
        }
        push_envelope::Payload::Notification(notification) => {
            let message_id = if notification.notification_id.is_empty() {
                envelope_id.to_string()
            } else {
                notification.notification_id.clone()
            };
            let req = access_gateway::PushNotificationRequest {
                user_ids,
                notification: Some(notification_from_payload(notification)),
                options,
            };
            content(
                PushTaskPayloadKind::Notification,
                message_id,
                req.encode_to_vec(),
            )
        }
        push_envelope::Payload::Custom(custom) => {
            let message_id = if custom.custom_type.is_empty() {
                envelope_id.to_string()
            } else {
                format!("{}:{}", envelope_id, custom.custom_type)
            };
            let req = access_gateway::PushCustomRequest {
                user_ids,
                custom_data: Some(custom_from_payload(custom)),
                options,
            };
            content(PushTaskPayloadKind::Custom, message_id, req.encode_to_vec())
        }
        push_envelope::Payload::Capability(packet) => {
            // Online only: alert_facts gives this kind no alert class, so no offline
            // task is ever made, and the gateway writes it as DataPacket.capability.
            let message_id = packet
                .correlation_id
                .clone()
                .filter(|id| !id.is_empty())
                .unwrap_or_else(|| envelope_id.to_string());
            let req = access_gateway::PushCapabilityRequest {
                user_ids,
                packet: Some(packet),
                options,
            };
            content(
                PushTaskPayloadKind::Capability,
                message_id,
                req.encode_to_vec(),
            )
        }
        push_envelope::Payload::System(system) => {
            let req = access_gateway::PushNotificationRequest {
                user_ids,
                notification: Some(notification_from_system(system)),
                options,
            };
            content(
                PushTaskPayloadKind::Notification,
                envelope_id.to_string(),
                req.encode_to_vec(),
            )
        }
    }
}

fn ack_from_payload(envelope_id: &str, payload: AckPayload) -> Ack {
    let mut metadata = HashMap::new();
    metadata.insert("conversation_id".to_string(), payload.conversation_id);
    metadata.insert("ack_type".to_string(), payload.ack_type);

    Ack {
        ack_id: Some(envelope_id.to_string()),
        ack_at: Some(payload.ack_at),
        payload: Some(ack::Payload::Push(PushAck {
            window_id: payload.message_id,
            ack_seq: payload.seq,
            ack_id: Some(envelope_id.to_string()),
            ack_at: Some(payload.ack_at),
            device_id: None,
            attributes: metadata,
        })),
    }
}

fn notification_from_payload(payload: NotificationPayload) -> NotificationMessage {
    let mut attributes = payload.attributes;
    if !payload.icon.is_empty() {
        attributes.insert("icon".to_string(), payload.icon);
    }
    if !payload.sound.is_empty() {
        attributes.insert("sound".to_string(), payload.sound);
    }
    if !payload.click_action.is_empty() {
        attributes.insert("click_action".to_string(), payload.click_action);
    }

    NotificationMessage {
        kind: NotificationKind::Custom as i32,
        notification_id: payload.notification_id,
        title: payload.title,
        body: payload.body,
        priority: NotificationPriority::Normal as i32,
        expire_at: None,
        created_at: payload.created_at,
        attributes,
        action: None,
        payload: None,
    }
}

fn notification_from_system(payload: SystemPayload) -> NotificationMessage {
    NotificationMessage {
        kind: NotificationKind::System as i32,
        notification_id: format!("system-{}", uuid::Uuid::new_v4()),
        title: payload.title,
        body: payload.content,
        priority: NotificationPriority::Normal as i32,
        expire_at: None,
        created_at: payload.created_at,
        attributes: payload.attributes,
        action: None,
        payload: Some(notification_message::Payload::System(Default::default())),
    }
}

fn custom_from_payload(payload: CustomPayload) -> CustomData {
    CustomData {
        r#type: payload.custom_type,
        payload: payload.custom_data,
        attributes: payload.attributes,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 能力包编成网关的能力请求：包、过期时间原样带上，消息 ID 取关联 ID。
    #[test]
    fn capability_envelope_becomes_a_capability_request() {
        let packet = flare_im_core_protocol::common::CapabilityPacket {
            capability_id: "plugin.call".into(),
            packet_type: "call.snapshot".into(),
            version: "1".into(),
            payload: b"{}".to_vec(),
            correlation_id: Some("d-1".into()),
            ..Default::default()
        };
        let envelope = PushEnvelope::from(flare_im_core_protocol::PushEnvelope {
            envelope_id: "env-1".into(),
            app_id: "t1".into(),
            target_type: flare_im_core_protocol::PushTargetType::Users as i32,
            target_user_ids: vec!["u1".into(), "u2".into()],
            payload_kind: flare_im_core_protocol::PushPayloadKind::Capability as i32,
            options: Some(PushOptions {
                priority: 9,
                expire_at: Some(1_730_000_060_000),
                ..Default::default()
            }),
            payload: Some(push_envelope::Payload::Capability(packet.clone())),
            ..Default::default()
        });

        assert_eq!(envelope.target_type, PushTargetType::Users);
        assert_eq!(envelope.priority, 9);
        assert_eq!(envelope.expire_at, Some(1_730_000_060_000));
        let content = envelope.content.expect("content");
        assert_eq!(content.kind, PushTaskPayloadKind::Capability);
        assert_eq!(content.message_id, "d-1");
        let request =
            access_gateway::PushCapabilityRequest::decode(content.gateway_request.as_slice())
                .unwrap();
        assert_eq!(request.user_ids, vec!["u1", "u2"]);
        assert_eq!(request.packet, Some(packet));
        assert_eq!(
            request.options.map(|o| o.expire_at_ms),
            Some(1_730_000_060_000)
        );
    }

    /// 不认识的目标按未指定处理；没有载荷时没有内容。
    #[test]
    fn unknown_target_and_missing_payload() {
        let envelope = PushEnvelope::from(flare_im_core_protocol::PushEnvelope {
            target_type: 99,
            ..Default::default()
        });
        assert_eq!(envelope.target_type, PushTargetType::Unspecified);
        assert!(envelope.content.is_none());
        assert!(envelope.test.is_none());
    }

    /// 只有测试推送的 SYSTEM 信封带测试目标；它的消息 ID 是信封 ID（决策链的键）。
    #[test]
    fn a_test_push_system_envelope_carries_its_target_devices() {
        let system = |system_type: &str| flare_im_core_protocol::PushEnvelope {
            envelope_id: "push-test-1".into(),
            app_id: "t1".into(),
            target_type: flare_im_core_protocol::PushTargetType::Users as i32,
            target_user_ids: vec!["u1".into()],
            target_device_ids: vec!["d1".into()],
            payload_kind: flare_im_core_protocol::PushPayloadKind::System as i32,
            payload: Some(push_envelope::Payload::System(SystemPayload {
                system_type: system_type.into(),
                ..Default::default()
            })),
            ..Default::default()
        };
        let envelope = PushEnvelope::from(system(TEST_PUSH_SYSTEM_TYPE));
        assert_eq!(
            envelope.test,
            Some(TestPushTarget {
                device_ids: vec!["d1".into()]
            })
        );
        let content = envelope.content.expect("content");
        assert_eq!(content.kind, PushTaskPayloadKind::Notification);
        assert_eq!(content.message_id, "push-test-1");

        assert!(PushEnvelope::from(system("maintenance")).test.is_none());
    }
}
