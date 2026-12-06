//! Staff calls to a plugin's admin operations (`PluginInvocationAdminService`): audited like every
//! other governance call. Inside the Staff scope the durable evidence (`plugin_admin`,
//! `<pluginId>:<operation>`) is an intent written before the plugin is called (no evidence store,
//! or a failed write: the plugin is not called) and the outcome after it; every attempt is also
//! logged in `capability_audit_log`. Reads are audited too: an admin page may show personal data.

use std::sync::Arc;
use std::time::Duration;

use flare_im_core_service_kit::audit_effects::durable::StaffAudit;
use flare_im_core_service_kit::staff_context::VerifiedStaff;

use super::admin_dispatch::{
    AdminCall, AdminEvidence, AdminIntent, AdminOutcome, AdminPluginRequest, AdminPluginResult,
    admin_evidence_action, dispatch_admin,
};
use super::plugin_route_book::PluginRouteBook;
use crate::domain::aggregate::capability::Result;
use crate::domain::ports::capability_audit::{CapabilityAuditLog, PolicyAuditEvent, StaffIntent};

pub struct PluginAdminHandler {
    routes: Arc<PluginRouteBook>,
    audit: Option<Arc<dyn CapabilityAuditLog>>,
    timeout: Duration,
}

impl PluginAdminHandler {
    pub fn new(
        routes: Arc<PluginRouteBook>,
        audit: Option<Arc<dyn CapabilityAuditLog>>,
        timeout: Duration,
    ) -> Self {
        Self {
            routes,
            audit,
            timeout,
        }
    }

    pub async fn call(
        &self,
        staff: &VerifiedStaff,
        call: AdminCall,
        request: AdminPluginRequest,
    ) -> Result<AdminPluginResult> {
        let trace = staff.trace_id.as_deref();
        let plugin_id = request.plugin_id.clone();
        let operation = request.operation.clone();
        let effect = match call {
            AdminCall::Query => "query",
            AdminCall::Dispatch => "dispatch",
        };
        let evidence = StaffEffectEvidence {
            audit: self.audit.as_deref(),
            actor_id: &staff.actor_id,
            plugin_id: &plugin_id,
            operation: &operation,
            request_id: &staff.request_id,
            trace_id: trace,
        };
        let outcome = dispatch_admin(staff, &self.routes, call, request, self.timeout, &evidence)
            .staff_audit(&staff.ctx, "flare-capability")
            .await;
        if let Some(audit) = &self.audit {
            let detail = match &outcome {
                Ok(result) => serde_json::json!({
                    "pluginId": plugin_id,
                    "call": effect,
                    "requestId": result.request_id,
                    "success": result.success,
                    "errorCode": result.error_code,
                    "auditTarget": result.audit_target,
                    "reason": staff.reason,
                }),
                Err(error) => serde_json::json!({
                    "pluginId": plugin_id,
                    "call": effect,
                    "requestId": staff.request_id,
                    "success": false,
                    "error": error.plugin_code().unwrap_or("CAPABILITY_ERROR"),
                    "reason": staff.reason,
                }),
            };
            audit
                .record_policy_event(PolicyAuditEvent {
                    action: "plugin_admin",
                    app_id: &staff.app_id,
                    actor_id: Some(staff.actor_id.as_str()),
                    target_user_id: None,
                    capability_id: Some(operation.as_str()),
                    detail: detail.into(),
                    trace_id: trace,
                })
                .await;
        }
        outcome
    }
}

/// [`AdminEvidence`] on the durable audit outbox (inside the Staff scope); the intent also keeps
/// the stated reason and the audited target in `capability_audit_log`, in the same transaction.
/// Without an audit store no admin call reaches a plugin.
struct StaffEffectEvidence<'a> {
    audit: Option<&'a dyn CapabilityAuditLog>,
    actor_id: &'a str,
    plugin_id: &'a str,
    operation: &'a str,
    request_id: &'a str,
    trace_id: Option<&'a str>,
}

impl StaffEffectEvidence<'_> {
    fn store(&self) -> std::result::Result<&dyn CapabilityAuditLog, String> {
        self.audit
            .ok_or_else(|| "plugin admin audit store is not configured".to_owned())
    }
}

#[async_trait::async_trait]
impl AdminEvidence for StaffEffectEvidence<'_> {
    async fn intent(
        &self,
        app_id: &str,
        aggregate_id: &str,
        call: AdminCall,
        intent: AdminIntent<'_>,
    ) -> std::result::Result<(), String> {
        let audit = self.store()?;
        let action = admin_evidence_action(call, None);
        audit
            .record_staff_intent(StaffIntent {
                app: app_id,
                aggregate: "plugin_admin",
                id: aggregate_id,
                action,
                actor_id: self.actor_id,
                capability_id: self.operation,
                detail: serde_json::json!({
                    "pluginId": self.plugin_id,
                    "call": action,
                    "requestId": self.request_id,
                    "reason": intent.reason,
                    "auditTarget": intent.audit_target,
                })
                .into(),
                trace_id: self.trace_id,
            })
            .await
    }

    async fn outcome(
        &self,
        app_id: &str,
        aggregate_id: &str,
        call: AdminCall,
        outcome: AdminOutcome,
    ) -> std::result::Result<(), String> {
        self.store()?
            .record_staff_effect(
                app_id,
                "plugin_admin",
                aggregate_id,
                admin_evidence_action(call, Some(outcome)),
            )
            .await
    }
}
