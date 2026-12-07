//! 读侧领域事件模型。线上形状是 Core 共享内核的 `flare.common.v1.Event`（coding §1.1 M2 例外），
//! 事件类型号与整条事件的编解码在这里实现一次，存储与 gRPC 两侧共用。

use flare_im_core_protocol_grpc_types::common::{Event as WireEvent, EventType as WireEventType};
use prost::Message as _;

/// 事件类型（与 common/event.proto EventType 语义对齐）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum EventType {
    Unspecified = 0,
    Message = 1,
    MessageRecall = 2,
    MessageEdit = 3,
    MessageDelete = 4,
    ReadReceipt = 5,
    Typing = 6,
    ConversationUpdate = 7,
    ConversationDelete = 8,
    Presence = 9,
    Reaction = 11,
    Pin = 12,
    Unpin = 13,
    Mark = 14,
    Unmark = 15,
    MessageBurnScheduled = 16,
    MessageBurned = 17,
    MessageHardDeleted = 18,
    PluginState = 19,
    Custom = 99,
}

/// 读侧领域事件（用于 query_events / query_message_events）
#[derive(Debug, Clone)]
pub struct Event {
    pub app_id: String,
    pub conversation_id: String,
    pub seq: u64,
    pub r#type: EventType,
    pub created_at_ms: Option<i64>,
    pub operator_id: String,
    pub event_seq: Option<u64>,
    pub request_id: Option<String>,
    /// 序列化后的 payload（如 Message 或各操作 Payload 的 bytes），按需解码
    pub payload_bytes: Option<Vec<u8>>,
}

impl EventType {
    /// `flare.common.v1.EventType` 取值 → 领域类型；未知取值为 [`EventType::Unspecified`]。
    pub fn from_wire(v: i32) -> Self {
        match WireEventType::try_from(v) {
            Ok(WireEventType::EventMessage) => EventType::Message,
            Ok(WireEventType::EventMessageRecall) => EventType::MessageRecall,
            Ok(WireEventType::EventMessageEdit) => EventType::MessageEdit,
            Ok(WireEventType::EventMessageDelete) => EventType::MessageDelete,
            Ok(WireEventType::EventReadReceipt) => EventType::ReadReceipt,
            Ok(WireEventType::EventConversationUpdate) => EventType::ConversationUpdate,
            Ok(WireEventType::EventConversationDelete) => EventType::ConversationDelete,
            Ok(WireEventType::EventReaction) => EventType::Reaction,
            Ok(WireEventType::EventPin) => EventType::Pin,
            Ok(WireEventType::EventUnpin) => EventType::Unpin,
            Ok(WireEventType::EventMark) => EventType::Mark,
            Ok(WireEventType::EventUnmark) => EventType::Unmark,
            Ok(WireEventType::EventMessageRetentionScheduled) => EventType::MessageBurnScheduled,
            Ok(WireEventType::EventMessageRetentionExpired) => EventType::MessageBurned,
            Ok(WireEventType::EventMessageRetentionPurged) => EventType::MessageHardDeleted,
            Ok(WireEventType::EventCustom) => EventType::Custom,
            Ok(WireEventType::EventMessagePluginState) => EventType::PluginState,
            _ => EventType::Unspecified,
        }
    }

    /// 领域类型 → `flare.common.v1.EventType` 取值（`events.event_type` 列存的就是它）。
    pub fn wire(self) -> i32 {
        let wire = match self {
            EventType::Message => WireEventType::EventMessage,
            EventType::MessageRecall => WireEventType::EventMessageRecall,
            EventType::MessageEdit => WireEventType::EventMessageEdit,
            EventType::MessageDelete => WireEventType::EventMessageDelete,
            EventType::ReadReceipt => WireEventType::EventReadReceipt,
            EventType::ConversationUpdate => WireEventType::EventConversationUpdate,
            EventType::ConversationDelete => WireEventType::EventConversationDelete,
            EventType::Reaction => WireEventType::EventReaction,
            EventType::Pin => WireEventType::EventPin,
            EventType::Unpin => WireEventType::EventUnpin,
            EventType::Mark => WireEventType::EventMark,
            EventType::Unmark => WireEventType::EventUnmark,
            EventType::MessageBurnScheduled => WireEventType::EventMessageRetentionScheduled,
            EventType::MessageBurned => WireEventType::EventMessageRetentionExpired,
            EventType::MessageHardDeleted => WireEventType::EventMessageRetentionPurged,
            EventType::Custom => WireEventType::EventCustom,
            EventType::PluginState => WireEventType::EventMessagePluginState,
            EventType::Typing | EventType::Presence | EventType::Unspecified => {
                WireEventType::Unspecified
            }
        };
        i32::from(wire)
    }
}

impl Event {
    /// 存下的整条事件（`payload_bytes`）解码成线上形状；没有或解不开时为 `None`。
    pub fn wire_event(&self) -> Option<WireEvent> {
        self.payload_bytes
            .as_ref()
            .and_then(|bytes| WireEvent::decode(bytes.as_slice()).ok())
    }

    /// [`Event::wire_event`]，解不开时给只有位置与类型的占位事件（线上形状没有 operator_id）。
    pub fn wire_event_or_placeholder(&self) -> WireEvent {
        self.wire_event().unwrap_or_else(|| WireEvent {
            conversation_id: self.conversation_id.clone(),
            conversation_seq: self.seq,
            r#type: self.r#type.wire(),
            created_at: self.created_at_ms.unwrap_or_default(),
            event_id: format!("{}:{}", self.conversation_id, self.seq),
            request_id: self.request_id.clone(),
            ..Default::default()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_event_type_uses_proto_database_values() {
        assert_eq!(
            EventType::Reaction.wire(),
            i32::from(WireEventType::EventReaction)
        );
        assert_eq!(
            EventType::MessageBurnScheduled.wire(),
            i32::from(WireEventType::EventMessageRetentionScheduled)
        );
    }
}
