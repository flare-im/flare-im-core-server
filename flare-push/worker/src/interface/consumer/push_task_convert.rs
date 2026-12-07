//! 推送任务载荷（wire 推送请求）→ 领域投递。

use flare_im_core_protocol_grpc::access_gateway::{
    PushAckRequest, PushCapabilityRequest, PushCustomRequest, PushEventRequest, PushMessageRequest,
    PushNotificationRequest, PushOptions,
};
use flare_im_core_protocol_grpc_types::common::EventEnvelopeDeliveryMode;
use flare_im_server_runtime::{ErrorCode, FlareError, flare_err};
use prost::Message as _;

use flare_im_core_contracts::domain::push_task::{PushTask, PushTaskPayloadKind};

use crate::domain::aggregate::{
    CapabilityPush, DirectPush, DirectPushKind, EnvelopeDelivery, EventPush, MessagePush,
    OnlinePush, PushOptionsBlob,
};

/// 在线任务的载荷按它的类型解成一种投递；解不开或类型未定的是终态错误。
pub(super) fn online_push(task: &PushTask) -> Result<OnlinePush, FlareError> {
    let bytes = task.push_payload.as_slice();
    let direct = |kind| decode_direct_push(kind, bytes).map(OnlinePush::Direct);
    match task.payload_kind {
        PushTaskPayloadKind::Message => {
            let request = decode::<PushMessageRequest>(bytes, "PushMessageRequest")?;
            Ok(OnlinePush::Message {
                recipients: request.user_ids.clone(),
                push: MessagePush::from(request),
            })
        }
        PushTaskPayloadKind::Event => decode_event_push(bytes).map(OnlinePush::Event),
        PushTaskPayloadKind::Notification => direct(DirectPushKind::Notification),
        PushTaskPayloadKind::Ack => direct(DirectPushKind::Ack),
        PushTaskPayloadKind::Custom => direct(DirectPushKind::Custom),
        PushTaskPayloadKind::Capability => {
            decode_capability_push(bytes).map(OnlinePush::Capability)
        }
        PushTaskPayloadKind::Unspecified => Err(flare_err!(
            ErrorCode::InvalidParameter,
            "PushTaskPayloadKind unspecified"
        )),
    }
}

fn options_blob(options: &Option<PushOptions>) -> PushOptionsBlob {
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

fn decode_event_push(bytes: &[u8]) -> Result<EventPush, FlareError> {
    decode::<PushEventRequest>(bytes, "PushEventRequest").and_then(EventPush::try_from)
}

/// 直推包整包原样保留，只取出收件人。
fn decode_direct_push(kind: DirectPushKind, bytes: &[u8]) -> Result<DirectPush, FlareError> {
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
fn decode_capability_push(bytes: &[u8]) -> Result<CapabilityPush, FlareError> {
    let request = decode::<PushCapabilityRequest>(bytes, "PushCapabilityRequest")?;
    Ok(CapabilityPush {
        user_count: request.user_ids.len(),
        expire_at_ms: request.options.map_or(0, |options| options.expire_at_ms),
        encoded: bytes.to_vec(),
    })
}
