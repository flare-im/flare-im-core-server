//! 推送代理领域：入队的推送请求、设备推送绑定、推送决策链读模型和调外部的端口。

pub mod aggregate;
pub mod ports;

/// 请求类型。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PushSubmissionKind {
    Message,
    Notification,
    Custom,
    Capability,
    /// 员工测试推送：`encoded` 是 `AdminSendTestPushRequest`，`task_id` 是测试推送的标识。
    Test,
}

/// 代理能说出的任务状态：已写进推送 Topic。下游（Push Server / Worker）不回写任务状态，
/// 所以这是 QueryPushStatus 能给出的最终状态，不再承诺之后会变。
pub const TASK_STATUS_QUEUED: &str = "queued";

/// 一次推送请求：代理不解释内容，`encoded` 是客户端编码的整个请求，只在入队适配器里还原。
/// `task_id` 随记录一起写进 Broker（记录头），下游据它关联这次请求。
#[derive(Debug, Clone)]
pub struct PushSubmission {
    pub kind: PushSubmissionKind,
    pub task_id: String,
    pub user_count: usize,
    pub encoded: Vec<u8>,
}
