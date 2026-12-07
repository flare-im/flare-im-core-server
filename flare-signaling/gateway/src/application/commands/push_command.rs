//! 推送相关命令（与 access_gateway.proto 对齐）
//!
//! PushMessage / PushEvent / PushNotification / PushAck / PushCustom / PushCapability 均使用 user_ids + options。

use crate::domain::aggregate::ConnectionFilter;
use flare_im_core_protocol_grpc_types::common::{Event, Message};

/// 推送消息命令（对应 PushMessageRequest）
#[derive(Debug, Clone)]
pub struct PushMessageCommand {
    /// 目标用户 ID 列表（至少一个）
    pub user_ids: Vec<String>,
    /// 消息列表（至少一条）
    pub messages: Vec<Message>,
    /// 推送选项，空则用默认（至少一次、全部设备）
    pub options: Option<ConnectionFilter>,
}

impl PushMessageCommand {
    pub fn new(
        user_ids: Vec<String>,
        messages: Vec<Message>,
        options: Option<ConnectionFilter>,
    ) -> Self {
        Self {
            user_ids,
            messages,
            options,
        }
    }
}

/// 推送事件命令（对应 PushEventRequest）
#[derive(Debug, Clone)]
pub struct PushEventCommand {
    pub user_ids: Vec<String>,
    pub events: Vec<Event>,
    pub options: Option<ConnectionFilter>,
    pub conversation_id: String,
    pub max_conversation_seq: u64,
    pub delivery_mode: i32,
    pub inline_events_truncated: bool,
}

impl PushEventCommand {
    pub fn new(
        user_ids: Vec<String>,
        events: Vec<Event>,
        options: Option<ConnectionFilter>,
        conversation_id: String,
        max_conversation_seq: u64,
        delivery_mode: i32,
        inline_events_truncated: bool,
    ) -> Self {
        Self {
            user_ids,
            events,
            options,
            conversation_id,
            max_conversation_seq,
            delivery_mode,
            inline_events_truncated,
        }
    }
}

/// 推送通知命令（对应 PushNotificationRequest）。网关不下发通知内容（应答固定为 0 投递），
/// 入口层只校验请求带了通知。
#[derive(Debug, Clone)]
pub struct PushNotificationCommand {
    pub user_ids: Vec<String>,
    pub options: Option<ConnectionFilter>,
}

/// 推送 ACK 命令（对应 PushAckRequest）：`ack` 是已编码的 `Ack`，原样下行。
#[derive(Debug, Clone)]
pub struct PushAckCommand {
    pub user_ids: Vec<String>,
    pub ack: Vec<u8>,
    pub options: Option<ConnectionFilter>,
}

/// 推送自定义数据命令（对应 PushCustomRequest）。网关不下发自定义数据（应答固定为 0 投递），
/// 入口层只校验请求带了数据。
#[derive(Debug, Clone)]
pub struct PushCustomDataCommand {
    pub user_ids: Vec<String>,
    pub options: Option<ConnectionFilter>,
}

/// A plugin realtime packet for the listed users (`PushCapabilityRequest`). `packet` is the
/// encoded DATA payload (`DataPacket.capability`), opaque to the gateway.
#[derive(Debug, Clone)]
pub struct PushCapabilityCommand {
    pub user_ids: Vec<String>,
    pub capability_id: String,
    pub packet: Vec<u8>,
    pub options: Option<ConnectionFilter>,
}

/// 按会话读扩散的一次下行（对应 DeliverToConversationRequest），载荷缺失时为 `None`。
#[derive(Debug, Clone)]
pub struct DeliverToConversationCommand {
    pub conversation_id: String,
    pub payload: Option<ConversationPayload>,
}

#[derive(Debug, Clone)]
pub enum ConversationPayload {
    Messages(Vec<Message>),
    Events {
        events: Vec<Event>,
        delivery_mode: i32,
        inline_events_truncated: bool,
    },
    Ping {
        max_conversation_seq: u64,
        delivery_mode: i32,
        inline_events_truncated: bool,
    },
}
