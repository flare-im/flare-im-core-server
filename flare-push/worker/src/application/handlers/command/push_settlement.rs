//! 推送任务处理完之后怎么了结：确认，或交给 broker 重投。

/// 用例对一条推送任务的结论；消费入口把它映射成 broker 的 ack / nack。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Settlement {
    /// 送达、过期、已停泊或已写进死信：确认。
    Ack,
    /// 暂时性失败：交给 broker 按退避重投。
    Nack,
}

/// 终态任务没能写进死信（或没有死信可写）：不能悄悄确认，由消费框架按重试预算处理。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeadLetterFailed(pub String);
