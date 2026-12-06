//! The plugin registry as workloads and Staff reach it: registry commands and reads, the
//! development-mode gate, runtime convergence, and the execution record of a workload write.

use std::sync::Arc;

use serde_json::json;

use crate::application::commands::PluginRegistryCommands;
use crate::application::handlers::command::plugin_reconcile::PluginReconciler;
use crate::application::queries::PluginRegistryQueries;
use crate::domain::aggregate::plugin::{
    DesiredAppState, PluginRegistryError, PresentedAppState, RegistryResult, RuntimePatch,
};
use crate::domain::ports::capability_audit::{CapabilityAuditLog, PolicyAuditEvent};

pub struct PluginRegistryHandler {
    pub commands: PluginRegistryCommands,
    pub queries: PluginRegistryQueries,
    development: bool,
    /// Absent without a plugin call signing key: nothing converges.
    reconciler: Option<Arc<PluginReconciler>>,
    audit: Option<Arc<dyn CapabilityAuditLog>>,
}

/// A workload's registry write, as it stated it.
pub struct RegistryWriteRecord<'a> {
    pub app_id: &'a str,
    pub actor_id: &'a str,
    pub operation: &'a str,
    pub request_id: &'a str,
    pub reason: Option<&'a str>,
}

impl PluginRegistryHandler {
    pub fn new(
        commands: PluginRegistryCommands,
        queries: PluginRegistryQueries,
        development: bool,
        reconciler: Option<Arc<PluginReconciler>>,
        audit: Option<Arc<dyn CapabilityAuditLog>>,
    ) -> Self {
        Self {
            commands,
            queries,
            development,
            reconciler,
            audit,
        }
    }

    /// Development registrations are refused unless Capability started in development mode.
    pub fn require_development(&self) -> RegistryResult<()> {
        if self.development {
            Ok(())
        } else {
            Err(PluginRegistryError::Denied(
                "plugin development mode is not enabled".into(),
            ))
        }
    }

    /// The convergence task, when a plugin call signing key is configured.
    pub fn reconciler(&self) -> Option<&Arc<PluginReconciler>> {
        self.reconciler.as_ref()
    }

    /// Writes the desired state and answers it as a read would.
    pub async fn put_config(
        &self,
        desired: &DesiredAppState,
        rebound_deployment: Option<String>,
    ) -> RegistryResult<PresentedAppState> {
        let row = self
            .commands
            .put_config(desired, rebound_deployment.map(RuntimePatch::rebound))
            .await?;
        self.queries.present(row).await
    }

    /// The execution record of a workload write; the platform keeps the intent.
    pub async fn record_write(&self, record: RegistryWriteRecord<'_>) {
        if let Some(audit) = &self.audit {
            audit
                .record_policy_event(PolicyAuditEvent {
                    action: "plugin_registry",
                    app_id: record.app_id,
                    actor_id: Some(record.actor_id),
                    target_user_id: None,
                    capability_id: Some(record.operation),
                    detail: json!({"requestId": record.request_id, "reason": record.reason}).into(),
                    trace_id: None,
                })
                .await;
        }
    }
}
