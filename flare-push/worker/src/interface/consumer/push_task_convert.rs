//! 推送任务载荷（wire 推送请求）→ 领域投递。

use flare_grpc_proto::access_gateway::{
    PushAckRequest, PushCapabilityRequest, PushCustomRequest, PushEventRequest, PushMessageRequest,
    PushNotificationRequest, PushOptions,
};
use flare_im_server_runtime::{ErrorCode, FlareError, flare_err};
use flare_proto::common::EventEnvelopeDeliveryMode;
use prost::Message as _;

use crate::domain::aggregate::{
    CapabilityPush, DirectPush, DirectPushKind, EnvelopeDelivery, EventPush, MessagePush,
    PushOptionsBlob,
};

pub(super) fn options_blob(options: &Option<PushOptions>) -> PushOptionsBlob {
    PushOptionsBlob(
        options
            .as_ref()
            .map(|options| options.encode_to_vec())
            .unwrap_or_default(),
    )
}

fn decode<T: prost::Message + Default>(bytes: &[u8], what: &str) -> Result<T, FlareError> {
    T::decode(bytes)
        .map_err(|e| flare_err!(ErrorCode::InvalidParameter, format!("decode {what}: {e}")))
}

impl From<PushMessageRequest> for MessagePush {
    fn from(request: PushMessageRequest) -> Self {
        Self {
            options: options_blob(&request.options),
            messages: request.messages,
        }
    }
}

impl TryFrom<PushEventRequest> for EventPush {
    type Error = FlareError;

    fn try_from(request: PushEventRequest) -> Result<Self, FlareError> {
        let delivery = match EventEnvelopeDeliveryMode::try_from(request.delivery_mode) {
            Ok(EventEnvelopeDeliveryMode::Unspecified) => EnvelopeDelivery::Unspecified,
            Ok(EventEnvelopeDeliveryMode::Inline) => EnvelopeDelivery::Inline,
            Ok(EventEnvelopeDeliveryMode::Ping) => EnvelopeDelivery::Ping,
            Ok(EventEnvelopeDeliveryMode::PingWithInline) => EnvelopeDelivery::PingWithInline,
            Err(_) => {
                return Err(flare_err!(
                    ErrorCode::InvalidParameter,
                    format!("delivery_mode: unknown value {}", request.delivery_mode)
                ));
            }
        };
        Ok(Self {
            options: options_blob(&request.options),
            events: request.events,
            conversation_id: request.conversation_id,
            max_conversation_seq: request.max_conversation_seq,
            delivery,
            inline_events_truncated: request.inline_events_truncated,
        })
    }
}

pub(super) fn decode_message_push(bytes: &[u8]) -> Result<MessagePush, FlareError> {
    decode::<PushMessageRequest>(bytes, "PushMessageRequest").map(MessagePush::from)
}

pub(super) fn decode_event_push(bytes: &[u8]) -> Result<EventPush, FlareError> {
    decode::<PushEventRequest>(bytes, "PushEventRequest").and_then(EventPush::try_from)
}

/// 直推包整包原样保留，只取出收件人。
pub(super) fn decode_direct_push(
    kind: DirectPushKind,
    bytes: &[u8],
) -> Result<DirectPush, FlareError> {
    let user_ids = match kind {
        DirectPushKind::Notification => {
            decode::<PushNotificationRequest>(bytes, "PushNotificationRequest")?.user_ids
        }
        DirectPushKind::Ack => decode::<PushAckRequest>(bytes, "PushAckRequest")?.user_ids,
        DirectPushKind::Custom => decode::<PushCustomRequest>(bytes, "PushCustomRequest")?.user_ids,
    };
    Ok(DirectPush {
        kind,
        user_ids,
        encoded: bytes.to_vec(),
    })
}

/// 插件实时包整包原样保留，只取出人数和过期时间。
pub(super) fn decode_capability_push(bytes: &[u8]) -> Result<CapabilityPush, FlareError> {
    let request = decode::<PushCapabilityRequest>(bytes, "PushCapabilityRequest")?;
    Ok(CapabilityPush {
        user_count: request.user_ids.len(),
        expire_at_ms: request.options.map_or(0, |options| options.expire_at_ms),
        encoded: bytes.to_vec(),
    })
}
