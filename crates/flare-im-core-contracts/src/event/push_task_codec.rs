//! 推送任务的线上编解码：领域 [`PushTask`] 与 `PushTaskEnvelope` 互转。

use flare_im_core_protocol::common::PushTaskEnvelope;
use flare_im_server_runtime::base::error::FlareError;
use prost::Message as _;

use crate::domain::push_task::{
    AlertClass, NotificationPreview, PushDisposition, PushTask, PushTaskPayloadKind,
};

fn unknown(field: &str, value: i32) -> FlareError {
    FlareError::deserialization_error(format!("PushTaskEnvelope.{field}: unknown value {value}"))
}

impl TryFrom<PushTaskEnvelope> for PushTask {
    type Error = FlareError;

    fn try_from(e: PushTaskEnvelope) -> Result<Self, Self::Error> {
        Ok(Self {
            payload_kind: PushTaskPayloadKind::from_wire(e.payload_kind)
                .ok_or_else(|| unknown("payload_kind", e.payload_kind))?,
            disposition: PushDisposition::from_wire(e.disposition)
                .ok_or_else(|| unknown("disposition", e.disposition))?,
            alert_class: AlertClass::from_wire(e.alert_class)
                .ok_or_else(|| unknown("alert_class", e.alert_class))?,
            preview: NotificationPreview::from_wire(e.preview)
                .ok_or_else(|| unknown("preview", e.preview))?,
            user_id: e.user_id,
            message_id: e.message_id,
            conversation_id: e.conversation_id,
            app_id: e.app_id,
            priority: e.priority,
            expire_at: e.expire_at,
            push_payload: e.push_payload,
            headers: e.headers,
            device_id: e.device_id,
            collapse_key: e.collapse_key,
            thread_key: e.thread_key,
            count: e.count,
            badge: e.badge,
            conversation_seq: e.conversation_seq,
            idempotency_key: e.idempotency_key,
            digest_conversations: e.digest_conversations,
            sound: e.sound,
            vibration: e.vibration,
        })
    }
}

impl From<PushTask> for PushTaskEnvelope {
    fn from(t: PushTask) -> Self {
        Self {
            user_id: t.user_id,
            message_id: t.message_id,
            conversation_id: t.conversation_id,
            app_id: t.app_id,
            priority: t.priority,
            expire_at: t.expire_at,
            push_payload: t.push_payload,
            headers: t.headers,
            payload_kind: t.payload_kind.wire(),
            device_id: t.device_id,
            collapse_key: t.collapse_key,
            thread_key: t.thread_key,
            disposition: t.disposition.wire(),
            alert_class: t.alert_class.wire(),
            count: t.count,
            badge: t.badge,
            conversation_seq: t.conversation_seq,
            idempotency_key: t.idempotency_key,
            preview: t.preview.wire(),
            digest_conversations: t.digest_conversations,
            sound: t.sound,
            vibration: t.vibration,
        }
    }
}

/// 编成发往 broker 的字节。
pub fn encode_push_task(task: &PushTask) -> Vec<u8> {
    PushTaskEnvelope::from(task.clone()).encode_to_vec()
}

/// 从 broker 的字节解出任务；字节坏了或枚举取值不认识都报错。
pub fn decode_push_task(payload: &[u8]) -> Result<PushTask, FlareError> {
    let envelope = PushTaskEnvelope::decode(payload)
        .map_err(|e| FlareError::deserialization_error(format!("decode PushTaskEnvelope: {e}")))?;
    PushTask::try_from(envelope)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn notification_switches_survive_broker_encoding() {
        for sound in [None, Some(false), Some(true)] {
            for vibration in [None, Some(false), Some(true)] {
                let task = PushTask {
                    sound,
                    vibration,
                    ..Default::default()
                };
                assert_eq!(decode_push_task(&encode_push_task(&task)).unwrap(), task);
            }
        }
    }
}
