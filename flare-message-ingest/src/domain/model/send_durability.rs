//! 发送成功应答已跨过的可靠性边界。

/// 成功 ACK 承诺到哪一步；整数编码与线上、幂等账本共用。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum SendAckDurability {
    #[default]
    Unspecified = 0,
    /// 仅实时投递已接受，不承诺离线/存储恢复。
    TransientAccepted = 1,
    /// 已写入发送侧 WAL，可由恢复任务重放。
    WalAccepted = 2,
    /// 已被主消息队列接受，异步存储/推送可恢复。
    BrokerAccepted = 3,
    /// 已提交存储，可立即作为查询/同步水位。
    Persisted = 4,
}

impl SendAckDurability {
    /// 按整数编码解析；未知值返回 `None`。
    pub fn from_code(value: i32) -> Option<Self> {
        match value {
            0 => Some(Self::Unspecified),
            1 => Some(Self::TransientAccepted),
            2 => Some(Self::WalAccepted),
            3 => Some(Self::BrokerAccepted),
            4 => Some(Self::Persisted),
            _ => None,
        }
    }

    pub fn code(self) -> i32 {
        self as i32
    }
}
