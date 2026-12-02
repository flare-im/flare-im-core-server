//! 推送代理领域：入队的推送请求和调外部的端口（入队 MQ、任务状态读取）。

pub mod ports;

/// 请求类型。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PushSubmissionKind {
    Message,
    Notification,
    Custom,
    Capability,
}

/// 一次推送请求：代理不解释内容，`encoded` 是客户端编码的整个请求，只在入队适配器里还原。
#[derive(Debug, Clone)]
pub struct PushSubmission {
    pub kind: PushSubmissionKind,
    pub user_count: usize,
    pub encoded: Vec<u8>,
}
