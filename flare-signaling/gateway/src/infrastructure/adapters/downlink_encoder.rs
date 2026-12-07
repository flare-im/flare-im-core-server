//! [`IDownlinkEncoder`]：消息批 → `MessagePush`，事件批 → `EventEnvelope`（客户端 SDK 按
//! `PayloadCommand::Message` 的内层载荷解码）。

use flare_im_core_protocol_grpc_types::common::{EventEnvelope, Message, MessagePush};
use prost::Message as _;

use crate::domain::aggregate::EventBatch;
use crate::domain::ports::IDownlinkEncoder;

pub struct ProtoDownlinkEncoder;

impl IDownlinkEncoder for ProtoDownlinkEncoder {
    fn encode_messages(&self, messages: Vec<Message>) -> Vec<u8> {
        MessagePush {
            messages,
            notifications: vec![],
        }
        .encode_to_vec()
    }

    fn encode_event_batch(&self, batch: EventBatch) -> Vec<u8> {
        event_envelope(batch).encode_to_vec()
    }
}

fn event_envelope(batch: EventBatch) -> EventEnvelope {
    EventEnvelope {
        events: batch.events,
        max_conversation_seq: batch.max_conversation_seq,
        has_more: false,
        next_cursor: if batch.max_conversation_seq > 0 {
            format!("evt:{}", batch.max_conversation_seq)
        } else {
            String::new()
        },
        window_id: batch.window_id,
        delivery_mode: batch.delivery_mode as i32,
        conversation_id: batch.conversation_id,
        min_conversation_seq: batch.min_conversation_seq,
        inline_events_truncated: batch.inline_events_truncated,
        attributes: Default::default(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::aggregate::EventDeliveryMode;
    use flare_im_core_protocol_grpc_types::common::{Event, EventEnvelopeDeliveryMode};

    #[test]
    fn an_event_batch_encodes_as_an_event_envelope_with_a_cursor() {
        let bytes = ProtoDownlinkEncoder.encode_event_batch(EventBatch {
            events: vec![Event {
                conversation_id: "c1".to_string(),
                conversation_seq: 42,
                ..Default::default()
            }],
            conversation_id: "c1".to_string(),
            window_id: "window-1".to_string(),
            min_conversation_seq: 42,
            max_conversation_seq: 42,
            delivery_mode: EventDeliveryMode::PingWithInline,
            inline_events_truncated: true,
        });
        let envelope = EventEnvelope::decode(bytes.as_slice()).expect("decode EventEnvelope");
        assert_eq!(envelope.window_id, "window-1");
        assert_eq!(envelope.conversation_id, "c1");
        assert_eq!(envelope.min_conversation_seq, 42);
        assert_eq!(envelope.max_conversation_seq, 42);
        assert_eq!(envelope.next_cursor, "evt:42");
        assert_eq!(
            envelope.delivery_mode,
            EventEnvelopeDeliveryMode::PingWithInline as i32
        );
        assert!(envelope.inline_events_truncated);
        assert_eq!(envelope.events.len(), 1);
    }

    #[test]
    fn the_domain_delivery_modes_match_the_wire_codes() {
        for (mode, wire) in [
            (EventDeliveryMode::Inline, EventEnvelopeDeliveryMode::Inline),
            (EventDeliveryMode::Ping, EventEnvelopeDeliveryMode::Ping),
            (
                EventDeliveryMode::PingWithInline,
                EventEnvelopeDeliveryMode::PingWithInline,
            ),
        ] {
            assert_eq!(mode as i32, wire as i32);
            assert_eq!(EventDeliveryMode::from_code(wire as i32), Some(mode));
        }
        assert_eq!(
            EventDeliveryMode::from_code(EventEnvelopeDeliveryMode::Unspecified as i32),
            None
        );
    }
}
