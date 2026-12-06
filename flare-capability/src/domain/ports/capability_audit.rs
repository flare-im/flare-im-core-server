//! 能力治理的审计：策略事件（写失败只打日志，不阻断）与员工治理调用的持久证据。

use crate::domain::aggregate::JsonDocument;

/// `capability_audit_log` 一行。
#[derive(Debug, Clone)]
pub struct PolicyAuditEvent<'a> {
    pub action: &'a str,
    pub app_id: &'a str,
    pub actor_id: Option<&'a str>,
    pub target_user_id: Option<&'a str>,
    pub capability_id: Option<&'a str>,
    pub detail: JsonDocument,
    pub trace_id: Option<&'a str>,
}

/// 员工治理调用的意图：持久证据加一行 `plugin_admin_intent`，同一事务。
#[derive(Debug, Clone)]
pub struct StaffIntent<'a> {
    pub app: &'a str,
    pub aggregate: &'static str,
    pub id: &'a str,
    pub action: &'static str,
    pub actor_id: &'a str,
    pub capability_id: &'a str,
    pub detail: JsonDocument,
    pub trace_id: Option<&'a str>,
}

#[async_trait::async_trait]
pub trait CapabilityAuditLog: Send + Sync {
    /// 写失败只打日志。
    async fn record_policy_event(&self, event: PolicyAuditEvent<'_>);

    /// 必须在员工作用域（`StaffAudit::staff_audit`）里调用；作用域外什么也不写。
    async fn record_staff_intent(&self, intent: StaffIntent<'_>) -> Result<(), String>;

    /// 不改 Core 表的治理调用的持久证据，自己一个事务。必须在员工作用域里调用。
    async fn record_staff_effect(
        &self,
        app: &str,
        aggregate: &'static str,
        id: &str,
        action: &'static str,
    ) -> Result<(), String>;
}
