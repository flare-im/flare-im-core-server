//! 下行事件批（领域形状）：网关校验并补齐会话、水位与投递方式，编码在 infrastructure。

use flare_im_core_protocol_grpc_types::common::Event;

/// 事件批的投递方式。取值与客户端协议的编码一致。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventDeliveryMode {
    /// 完整内联事件批
    Inline = 1,
    /// 仅水位通知，客户端按需拉取
    Ping = 2,
    /// 水位通知 + 小批 inline 事件
    PingWithInline = 3,
}

impl EventDeliveryMode {
    /// 调用方给的编码；未指定或不认识的值为 `None`。
    pub fn from_code(code: i32) -> Option<Self> {
        match code {
            1 => Some(Self::Inline),
            2 => Some(Self::Ping),
            3 => Some(Self::PingWithInline),
            _ => None,
        }
    }
}

/// 一个会话的下行事件批。
#[derive(Debug, Clone, PartialEq)]
pub struct EventBatch {
    pub events: Vec<Event>,
    pub conversation_id: String,
    pub window_id: String,
    pub min_conversation_seq: u64,
    pub max_conversation_seq: u64,
    pub delivery_mode: EventDeliveryMode,
    pub inline_events_truncated: bool,
}
