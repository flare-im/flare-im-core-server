//! 命令（Reader 唯一的写用例：管理面登记消息导出任务）。

use crate::domain::aggregate::ExportFilter;

/// 登记一个消息导出任务。应用、申请人、请求号取自已验证的上下文；任务号由应用、申请人与
/// 幂等键派生，同键重放返回同一个任务。
#[derive(Debug, Clone)]
pub struct CreateMessageExportCommand {
    pub conversation_id: String,
    /// 毫秒时间范围，`end_time > start_time`。
    pub start_time: i64,
    pub end_time: i64,
    pub filters: Vec<ExportFilter>,
    pub idempotency_key: String,
}
