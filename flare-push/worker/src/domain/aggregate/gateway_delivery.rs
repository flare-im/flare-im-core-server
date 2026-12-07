//! 在线推送交给网关的领域形状。
//!
//! 推送选项和客户端协议包（通知、ACK、自定义数据、插件实时包）由生产方编码，worker 不解释，
//! 在这里是不透明载荷；只在 `infrastructure::adapters::gateway_delivery_grpc` 里还原成 wire 请求。

use flare_im_core_protocol_grpc_types::common::{Event, Message};

/// 一台在线设备及其所在网关。
#[derive(Debug, Clone)]
pub struct OnlineDevice {
    pub device_id: String,
    pub gateway_id: String,
}

/// 发到某个网关的那一份收件人：用户与设备过滤。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GatewayAudience {
    pub user_ids: Vec<String>,
    pub device_ids: Vec<String>,
}

/// 生产方编码好的推送选项（空 = 未设置），原样转给网关。
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct PushOptionsBlob(pub Vec<u8>);

/// 事件批的下行方式。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum EnvelopeDelivery {
    #[default]
    Unspecified,
    Inline,
    Ping,
    PingWithInline,
}

/// 按会话读扩散的消息批。
#[derive(Debug, Clone, Default)]
pub struct MessagePush {
    pub messages: Vec<Message>,
    pub options: PushOptionsBlob,
}

/// 按会话读扩散的事件批；`events` 为空时是纯水位 ping。
#[derive(Debug, Clone, Default)]
pub struct EventPush {
    pub events: Vec<Event>,
    pub conversation_id: String,
    pub max_conversation_seq: u64,
    pub delivery: EnvelopeDelivery,
    pub inline_events_truncated: bool,
    pub options: PushOptionsBlob,
}

/// 发给一个会话所有在线订阅者的一次投递。
#[derive(Debug, Clone)]
pub struct ConversationDelivery {
    pub conversation_id: String,
    pub options: PushOptionsBlob,
    pub payload: ConversationPayload,
}

#[derive(Debug, Clone)]
pub enum ConversationPayload {
    Messages(Vec<Message>),
    Events {
        events: Vec<Event>,
        delivery: EnvelopeDelivery,
        inline_events_truncated: bool,
    },
    Ping {
        max_conversation_seq: u64,
        delivery: EnvelopeDelivery,
        inline_events_truncated: bool,
    },
}

/// 按用户设备直推的包类型。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DirectPushKind {
    Notification,
    Ack,
    Custom,
}

/// 按用户设备直推的一个包：`encoded` 是生产方编码的整个推送请求。
#[derive(Debug, Clone)]
pub struct DirectPush {
    pub kind: DirectPushKind,
    pub user_ids: Vec<String>,
    pub encoded: Vec<u8>,
}

/// 广播到所有网关的插件实时包：`encoded` 是生产方编码的整个推送请求。
#[derive(Debug, Clone)]
pub struct CapabilityPush {
    pub user_count: usize,
    /// `> 0` 时为过期时间（毫秒）。
    pub expire_at_ms: i64,
    pub encoded: Vec<u8>,
}

impl CapabilityPush {
    /// 设了过期时间且已经到点。
    pub fn expired_at(&self, now_ms: i64) -> bool {
        self.expire_at_ms > 0 && now_ms >= self.expire_at_ms
    }
}

/// 一条在线推送任务解出来的投递：按任务的载荷类型各一种。
#[derive(Debug, Clone)]
pub enum OnlinePush {
    /// `recipients` 是消息批请求里的收件人，只用来把同一批里的消息任务合并。
    Message {
        recipients: Vec<String>,
        push: MessagePush,
    },
    Event(EventPush),
    Direct(DirectPush),
    Capability(CapabilityPush),
}
