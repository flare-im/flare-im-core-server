//! 路由透传、不解释内容的客户端上行包：只带包类型与编码后的原文，编解码在入口层与适配器。

/// 客户端 ACK 的种类（`common.Ack` 的 payload 分支）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientAckKind {
    Send,
    Event,
    Push,
    Conversation,
    Read,
    Batch,
}

impl ClientAckKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Send => "send",
            Self::Event => "event",
            Self::Push => "push",
            Self::Conversation => "conversation",
            Self::Read => "read",
            Self::Batch => "batch",
        }
    }

    /// 客户端可以经路由上行的 ACK：Push / Conversation / Read / Batch。Send / Event 是服务端下行的确认。
    pub fn is_client_uplink(self) -> bool {
        matches!(
            self,
            Self::Push | Self::Conversation | Self::Read | Self::Batch
        )
    }
}

/// 一条客户端上行 ACK。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientAck {
    /// 没有 payload 时为空。
    pub kind: Option<ClientAckKind>,
    /// 编码后的 `common.Ack`。
    pub encoded: Vec<u8>,
}

/// DATA 通道的一条自定义数据。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CustomDataUplink {
    /// 业务自定义的类型名（`common.CustomData.type`）。
    pub kind: String,
    /// 编码后的 `common.CustomData`。
    pub encoded: Vec<u8>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_client_uplink_ack_kinds_are_forwarded() {
        for kind in [
            ClientAckKind::Push,
            ClientAckKind::Conversation,
            ClientAckKind::Read,
            ClientAckKind::Batch,
        ] {
            assert!(kind.is_client_uplink(), "{kind:?}");
        }
        assert!(!ClientAckKind::Send.is_client_uplink());
        assert!(!ClientAckKind::Event.is_client_uplink());
    }
}
