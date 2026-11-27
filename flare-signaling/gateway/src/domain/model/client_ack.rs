//! 上行 ACK 的领域形状。
//!
//! 网关只解释送达确认（它清掉这条连接等确认的条目，不出网关）；其余回执（已读、PushAck）是
//! 不透明载荷，原样上报路由。上行 `Ack` → [`ClientAck`] 在 interface。

/// 一条上行 ACK：送达确认 + 仍要上报路由的部分。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClientAck {
    pub delivered: Vec<DeliveryAck>,
    /// 去掉送达确认后的上行 ACK（已编码）；没有剩余时为 `None`。
    pub upstream: Option<Vec<u8>>,
}

/// 客户端对某个会话的送达确认。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeliveryAck {
    pub conversation_id: String,
    /// 不大于它的会话 seq 都已送达
    pub last_delivered_seq: u64,
    /// 逐条点到的服务端消息 ID
    pub server_msg_ids: Vec<String>,
}
