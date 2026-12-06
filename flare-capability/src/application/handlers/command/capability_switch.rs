//! 员工改一个应用的能力开关：幂等写入策略；真的改了才计数并记一条 `app_switch` 审计。

use std::sync::Arc;

use flare_im_core_capability_core::ports::StaffCapabilitySwitch;
use flare_im_server_runtime::error::Result;

use super::capability_dispatch::CapabilityInvocationMetrics;
use crate::domain::ports::capability::CapabilityPolicyBackend;
use crate::domain::ports::capability_audit::{CapabilityAuditLog, PolicyAuditEvent};

/// 入口已核对员工、权限码、审计原因与幂等键。
#[derive(Debug, Clone)]
pub struct SetAppCapabilitySwitch {
    pub app_id: String,
    pub actor_id: String,
    pub idempotency_key: String,
    pub reason: String,
    pub capability_id: String,
    pub enabled: bool,
    pub trace_id: Option<String>,
}

pub struct AppCapabilitySwitchHandler {
    policy: Arc<dyn CapabilityPolicyBackend>,
    audit: Option<Arc<dyn CapabilityAuditLog>>,
    metrics: Option<Arc<CapabilityInvocationMetrics>>,
}

impl AppCapabilitySwitchHandler {
    pub fn new(
        policy: Arc<dyn CapabilityPolicyBackend>,
        audit: Option<Arc<dyn CapabilityAuditLog>>,
        metrics: Option<Arc<CapabilityInvocationMetrics>>,
    ) -> Self {
        Self {
            policy,
            audit,
            metrics,
        }
    }

    /// 同键不同命令为 `HttpConflict`。返回这次是否改了开关。
    pub async fn set(&self, command: &SetAppCapabilitySwitch) -> Result<bool> {
        let applied = self
            .policy
            .set_staff_capability(StaffCapabilitySwitch {
                app: &command.app_id,
                employee: &command.actor_id,
                key: &command.idempotency_key,
                reason: &command.reason,
                capability: &command.capability_id,
                enabled: command.enabled,
            })
            .await?;
        if applied {
            if let Some(metrics) = &self.metrics {
                metrics.record_app_switch();
            }
            if let Some(audit) = &self.audit {
                audit
                    .record_policy_event(PolicyAuditEvent {
                        action: "app_switch",
                        app_id: &command.app_id,
                        actor_id: Some(&command.actor_id),
                        target_user_id: None,
                        capability_id: Some(&command.capability_id),
                        detail: serde_json::json!({ "enabled": command.enabled }).into(),
                        trace_id: command.trace_id.as_deref(),
                    })
                    .await;
            }
        }
        Ok(applied)
    }
}
