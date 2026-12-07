//! 交给网关的消息推送与事件推送请求。线上形状是网关的 protobuf 请求，编解码只在
//! `crate::infrastructure::adapters::push_payload_codec`。

use flare_im_core_protocol_grpc_types::common::{Event, Message};

use super::EventDeliveryMode;

/// 推送选项。路由只读优先级与过期时间，其余字段原样带回网关。
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PushOptions {
    /// 0-9，越大越高。
    pub priority: i32,
    /// 过期时间戳（毫秒），0 表示不过期。
    pub expire_at_ms: i64,
    /// 其余选项字段的已编码形状，路由不解释，编码请求时原样带回。
    pub rest: Vec<u8>,
}

/// 一批消息推给一组用户。
#[derive(Clone, Debug, Default, PartialEq)]
pub struct MessagePushRequest {
    pub user_ids: Vec<String>,
    pub messages: Vec<Message>,
    pub options: Option<PushOptions>,
}

/// 一批事件（或纯会话 ping）推给一组用户；没有收件人时按会话广播。
#[derive(Clone, Debug, Default, PartialEq)]
pub struct EventPushRequest {
    pub user_ids: Vec<String>,
    pub events: Vec<Event>,
    pub options: Option<PushOptions>,
    /// 纯 ping 或单会话事件批的会话 ID。
    pub conversation_id: String,
    /// 纯 ping 的服务端当前水位。
    pub max_conversation_seq: u64,
    /// `Unspecified` 时由网关按事件推断。
    pub delivery_mode: EventDeliveryMode,
    /// 事件不是完整连续批，客户端必须按 seq 补拉。
    pub inline_events_truncated: bool,
}
