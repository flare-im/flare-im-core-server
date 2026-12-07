//! 领域推送请求 ⇄ 网关 protobuf 请求（`access_gateway.proto`）。

use flare_im_core_contracts::domain::push_task::PushTaskPayloadKind;
use flare_im_core_protocol_grpc::access_gateway;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};
use prost::Message;

use crate::domain::aggregate::{
    EventDeliveryMode, EventPushRequest, MessagePushRequest, PushOptions,
};
use crate::domain::ports::PushPayloadCodec;

#[derive(Clone, Copy, Debug, Default)]
pub struct GatewayPushPayloadCodec;

fn decode_error(what: &str, details: impl ToString) -> flare_im_server_runtime::error::FlareError {
    ErrorBuilder::new(ErrorCode::InvalidParameter, format!("decode {what} failed"))
        .details(details.to_string())
        .build_error()
}

fn decode<T: Message + Default>(what: &str, payload: &[u8]) -> Result<T> {
    T::decode(payload).map_err(|e| decode_error(what, e))
}

fn options_to_wire(options: &PushOptions) -> access_gateway::PushOptions {
    // `rest` 只由 `options_from_wire` 产生，解不出来说明不是本进程写的，按空选项处理。
    let mut wire = access_gateway::PushOptions::decode(options.rest.as_slice()).unwrap_or_default();
    wire.priority = options.priority;
    wire.expire_at_ms = options.expire_at_ms;
    wire
}

fn options_from_wire(mut wire: access_gateway::PushOptions) -> PushOptions {
    let options = PushOptions {
        priority: wire.priority,
        expire_at_ms: wire.expire_at_ms,
        rest: Vec::new(),
    };
    wire.priority = 0;
    wire.expire_at_ms = 0;
    PushOptions {
        rest: wire.encode_to_vec(),
        ..options
    }
}

fn rewrite<T: Message + Default>(
    what: &str,
    payload: &[u8],
    user_ids: &[String],
    recipients: impl FnOnce(&mut T) -> &mut Vec<String>,
) -> Result<Vec<u8>> {
    let mut request: T = decode(what, payload)?;
    *recipients(&mut request) = user_ids.to_vec();
    Ok(request.encode_to_vec())
}

impl PushPayloadCodec for GatewayPushPayloadCodec {
    fn encode_message(&self, request: &MessagePushRequest) -> Vec<u8> {
        access_gateway::PushMessageRequest {
            user_ids: request.user_ids.clone(),
            messages: request.messages.clone(),
            options: request.options.as_ref().map(options_to_wire),
        }
        .encode_to_vec()
    }

    fn decode_message(&self, payload: &[u8]) -> Result<MessagePushRequest> {
        let wire: access_gateway::PushMessageRequest = decode("PushMessageRequest", payload)?;
        Ok(MessagePushRequest {
            user_ids: wire.user_ids,
            messages: wire.messages,
            options: wire.options.map(options_from_wire),
        })
    }

    fn encode_event(&self, request: &EventPushRequest) -> Vec<u8> {
        access_gateway::PushEventRequest {
            user_ids: request.user_ids.clone(),
            events: request.events.clone(),
            options: request.options.as_ref().map(options_to_wire),
            conversation_id: request.conversation_id.clone(),
            max_conversation_seq: request.max_conversation_seq,
            delivery_mode: request.delivery_mode.wire(),
            inline_events_truncated: request.inline_events_truncated,
        }
        .encode_to_vec()
    }

    fn decode_event(&self, payload: &[u8]) -> Result<EventPushRequest> {
        let wire: access_gateway::PushEventRequest = decode("PushEventRequest", payload)?;
        let delivery_mode = EventDeliveryMode::from_wire(wire.delivery_mode).ok_or_else(|| {
            decode_error(
                "PushEventRequest",
                format!("unknown delivery_mode {}", wire.delivery_mode),
            )
        })?;
        Ok(EventPushRequest {
            user_ids: wire.user_ids,
            events: wire.events,
            options: wire.options.map(options_from_wire),
            conversation_id: wire.conversation_id,
            max_conversation_seq: wire.max_conversation_seq,
            delivery_mode,
            inline_events_truncated: wire.inline_events_truncated,
        })
    }

    fn with_recipients(
        &self,
        kind: PushTaskPayloadKind,
        payload: &[u8],
        user_ids: &[String],
    ) -> Result<Vec<u8>> {
        match kind {
            PushTaskPayloadKind::Message => rewrite(
                "PushMessageRequest",
                payload,
                user_ids,
                |r: &mut access_gateway::PushMessageRequest| &mut r.user_ids,
            ),
            PushTaskPayloadKind::Event => rewrite(
                "PushEventRequest",
                payload,
                user_ids,
                |r: &mut access_gateway::PushEventRequest| &mut r.user_ids,
            ),
            PushTaskPayloadKind::Notification => rewrite(
                "PushNotificationRequest",
                payload,
                user_ids,
                |r: &mut access_gateway::PushNotificationRequest| &mut r.user_ids,
            ),
            PushTaskPayloadKind::Ack => rewrite(
                "PushAckRequest",
                payload,
                user_ids,
                |r: &mut access_gateway::PushAckRequest| &mut r.user_ids,
            ),
            PushTaskPayloadKind::Custom => rewrite(
                "PushCustomRequest",
                payload,
                user_ids,
                |r: &mut access_gateway::PushCustomRequest| &mut r.user_ids,
            ),
            PushTaskPayloadKind::Capability => rewrite(
                "PushCapabilityRequest",
                payload,
                user_ids,
                |r: &mut access_gateway::PushCapabilityRequest| &mut r.user_ids,
            ),
            PushTaskPayloadKind::Unspecified => Err(ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                "PushTaskPayloadKind unspecified",
            )
            .build_error()),
        }
    }
}

/// 路由测试要用的、领域里没有对应类型的网关请求载荷。
#[cfg(test)]
pub mod fixtures {
    use super::*;

    pub fn capability_request(user_ids: &[&str], priority: i32, expire_at_ms: i64) -> Vec<u8> {
        access_gateway::PushCapabilityRequest {
            user_ids: user_ids.iter().map(|id| id.to_string()).collect(),
            packet: None,
            options: Some(access_gateway::PushOptions {
                priority,
                expire_at_ms,
                ..Default::default()
            }),
        }
        .encode_to_vec()
    }

    pub fn notification_request(user_ids: &[&str]) -> Vec<u8> {
        access_gateway::PushNotificationRequest {
            user_ids: user_ids.iter().map(|id| id.to_string()).collect(),
            ..Default::default()
        }
        .encode_to_vec()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_request_round_trips_with_options() {
        let request = EventPushRequest {
            user_ids: vec!["u1".into()],
            options: Some(PushOptions {
                priority: 7,
                expire_at_ms: 42,
                rest: Vec::new(),
            }),
            conversation_id: "c1".into(),
            max_conversation_seq: 9,
            delivery_mode: EventDeliveryMode::Ping,
            inline_events_truncated: true,
            ..Default::default()
        };
        let codec = GatewayPushPayloadCodec;
        assert_eq!(
            codec.decode_event(&codec.encode_event(&request)).unwrap(),
            request
        );
    }

    #[test]
    fn options_keep_the_fields_routing_does_not_read() {
        let wire = access_gateway::PushOptions {
            priority: 3,
            require_ack: true,
            shard_key: "k".into(),
            ..Default::default()
        };
        assert_eq!(options_to_wire(&options_from_wire(wire.clone())), wire);
    }

    #[test]
    fn unknown_delivery_mode_is_rejected() {
        let payload = access_gateway::PushEventRequest {
            delivery_mode: 99,
            ..Default::default()
        }
        .encode_to_vec();
        assert!(GatewayPushPayloadCodec.decode_event(&payload).is_err());
    }
}
