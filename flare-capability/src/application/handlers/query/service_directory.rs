//! Core's admission for routed plugin service calls (`plugin.service.dispatch`).
//!
//! A service router asks three questions before it forwards a call to the providing plugin: what
//! the app's local projection says is installed and granted, whether the operation is switched
//! off for the app, and whether the shared per-request budget still has room. The answers come
//! only from Core's own state, never from the caller.
use crate::domain::ports::capability::CapabilityPolicyBackend;
use crate::domain::ports::resource_access::ResourceCallBudget;
use crate::domain::read_repo::PluginAuthorizationReader;
use flare_im_core_capability_core::plugin::{
    runtime::PluginRuntimeSnapshot, service::PluginServiceClaims,
};
use std::sync::Arc;

/// Why a routed service call is not admitted; the message is the one the router reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServiceAdmissionError {
    /// Core's own state could not be read; the call may be retried.
    Unavailable(&'static str),
    /// The app does not allow the call.
    Denied(&'static str),
    /// The shared per-request budget is spent.
    Exhausted(&'static str),
}

/// Query handler answering a service router's admission questions.
pub struct ServiceDirectory {
    authorization: Arc<dyn PluginAuthorizationReader>,
    policy: Arc<dyn CapabilityPolicyBackend>,
    budget: Arc<dyn ResourceCallBudget>,
}

impl ServiceDirectory {
    pub fn new(
        authorization: Arc<dyn PluginAuthorizationReader>,
        policy: Arc<dyn CapabilityPolicyBackend>,
        budget: Arc<dyn ResourceCallBudget>,
    ) -> Self {
        Self {
            authorization,
            policy,
            budget,
        }
    }

    /// The app's current local projection; an app without one has nothing installed.
    pub async fn snapshot(
        &self,
        app: &str,
    ) -> Result<Arc<PluginRuntimeSnapshot>, ServiceAdmissionError> {
        self.authorization
            .plugin_snapshot(app)
            .await
            .map_err(|_| ServiceAdmissionError::Unavailable("service authorization unavailable"))?
            .ok_or(ServiceAdmissionError::Denied(
                "service application not installed",
            ))
    }

    /// Refuses an operation the app has switched off.
    pub async fn check_policy(
        &self,
        app: &str,
        operation: &str,
    ) -> Result<(), ServiceAdmissionError> {
        self.policy
            .ensure_not_suspended(app, operation)
            .await
            .map_err(|_| ServiceAdmissionError::Denied("service stopped"))
    }

    /// Takes one slot of the shared admission ledger, keyed by the original Core request for
    /// member calls and by the signed workload request for recovery.
    pub async fn reserve_service(
        &self,
        claims: &PluginServiceClaims,
        origin_request: &str,
    ) -> Result<(), ServiceAdmissionError> {
        let actor = claims
            .actor_id
            .as_deref()
            .unwrap_or(&claims.source.plugin_id);
        if self
            .budget
            .reserve(
                &claims.app_id,
                &claims.source.plugin_id,
                actor,
                origin_request,
                claims.expires_at_ms,
            )
            .await
            .map_err(|_| ServiceAdmissionError::Unavailable("service budget unavailable"))?
        {
            Ok(())
        } else {
            Err(ServiceAdmissionError::Exhausted(
                "service invocation budget",
            ))
        }
    }
}
