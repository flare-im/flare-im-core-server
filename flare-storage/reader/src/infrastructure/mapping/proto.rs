//! 存储侧的线上形状映射：消息与 Core 共享内核互转统一用 `flare_im_core_contracts::message`，
//! 存下的事件记录解成读侧领域事件。gRPC 响应的转换在 `interface/grpc/convert/`。

use crate::domain::aggregate::{Event, EventType};
use prost::Message as ProstMessage;

pub use flare_im_core_contracts::message::{message_from_proto, message_to_proto};

/// 从 proto Event 转为领域 Event（整条 event 序列化存于 payload_bytes；operator_id 由 metadata 注入，此处填空）
pub fn event_from_proto(p: &flare_im_core_protocol_grpc_types::common::Event) -> Event {
    let r#type = EventType::from_wire(p.r#type);
    let payload_bytes = p.encode_to_vec();
    Event {
        app_id: String::new(),
        conversation_id: p.conversation_id.clone(),
        seq: p.conversation_seq,
        r#type,
        created_at_ms: (p.created_at > 0).then_some(p.created_at),
        operator_id: String::new(),
        event_seq: None,
        request_id: p.request_id.clone(),
        payload_bytes: Some(payload_bytes),
    }
}
