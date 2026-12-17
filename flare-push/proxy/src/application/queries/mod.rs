//! 查询参数：推送任务状态、推送决策链、投递健康。

/// 一个用户的推送决策链：按消息查一条，或列最近的几条。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PushTraceLookup {
    Message(String),
    Recent(u32),
}

/// 员工查一个用户的推送决策链（应用取自已验证的员工上下文）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PushTraceQuery {
    pub app_id: String,
    pub user_id: String,
    pub lookup: PushTraceLookup,
}

/// 员工查本应用各厂商的投递健康（应用取自已验证的员工上下文）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PushHealthQuery {
    pub app_id: String,
}
