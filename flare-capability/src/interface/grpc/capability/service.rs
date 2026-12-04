//! `flare.capability.v1.CapabilityService` gRPC 实现（生产护栏：超时、限流、Staff 上下文、审计）。
//!
//! 管理 RPC 只认 admin-gateway 转发的 Staff `x-flare-ctx`（网关 admin 分区按 `kid=gateway` 签），
//! 按 RPC 族复核签名里的权限码：目录读 `core:capabilities:read`，应用开关
//! `core:capabilities:write`，插件诊断读 `core:plugins:read`，
//! Hook 治理 `core:hooks:read` / `core:hooks:write` / `core:hooks:platform:write`。

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use flare_grpc_proto::capability::capability_service_server::CapabilityService;
use flare_grpc_proto::capability::plugin_invocation_admin_service_server::PluginInvocationAdminService;
use flare_grpc_proto::capability::{
    CapabilityDescriptor as ProtoDescriptor, CapabilityDispatchResult as ProtoDispatchResult,
    DispatchCapabilityRequest, DispatchCapabilityResponse, GenericRequest, GenericResponse,
    ListCapabilitiesRequest, ListCapabilitiesResponse, ListRegisteredPluginsRequest,
    ListRegisteredPluginsResponse, SetAppCapabilitySwitchRequest, SetAppCapabilitySwitchResponse,
};
use flare_grpc_proto::capability::{PluginAdminAnswer, PluginAdminCall};
use flare_grpc_proto::flare::gateway::v1::JsonValue;
use flare_im_core_contracts::app::normalize_app_id;
use flare_im_core_service_kit::audit_effects::durable::StaffAudit;
use flare_im_core_service_kit::staff_context::{VerifiedStaff, require_staff, require_staff_any};
use flare_im_server_runtime::SignedContextVerifier;
use flare_im_server_runtime::auth::core_admin::permission::{
    CAPABILITIES_READ, CAPABILITIES_WRITE, HOOKS_PLATFORM_WRITE, HOOKS_READ, HOOKS_WRITE,
    PLUGINS_READ,
};
use tonic::{Request, Response, Status};

use super::administer::{
    HookAdministrator, PLATFORM_WRITE_OPERATIONS, READ_OPERATIONS, WRITE_OPERATIONS,
    dispatch_hook_administer,
};
use super::dispatch_origin::{require_user_binding, verify_dispatch_origin};
use crate::application::commands::dispatch_context;
use crate::application::handlers::command::admin_dispatch::{
    AdminCall, AdminEvidence, AdminIntent, AdminOutcome, AdminPluginRequest,
    MAX_ADMIN_REQUEST_BYTES, admin_evidence_action, dispatch_admin,
};
use crate::application::handlers::command::capability_dispatch::dispatch_capability_command;
use crate::application::handlers::command::plugin_route_book::PluginRouteBook;
use crate::application::queries::list_registered_capabilities;
use crate::domain::aggregate::capability::CapabilityDispatchCommand;
use crate::domain::ports::capability::CapabilityPolicyBackend;
use crate::infrastructure::adapters::capability::{
    CapabilityExtensionRegistry, DispatchRateLimiter,
};
use crate::infrastructure::adapters::capability_runtime_config::CapabilityRuntimeConfig;
use crate::infrastructure::postgres_write::capability_audit::PostgresCapabilityAuditLog;
use crate::interface::grpc::hooks::HookServiceServer;
use crate::interface::grpc::shared::grpc_context::{
    capability_error_to_status, trace_id_from_request,
};

/// 可观测计数（后续可对接 Prometheus / OTel）。
#[derive(Debug, Default)]
pub struct CapabilityInvocationMetrics {
    dispatch_ok: AtomicU64,
    dispatch_err: AtomicU64,
    dispatch_deadline: AtomicU64,
    dispatch_rate_limited: AtomicU64,
    policy_app_switch: AtomicU64,
}

impl CapabilityInvocationMetrics {
    pub fn snapshot(&self) -> CapabilityMetricsSnapshot {
        CapabilityMetricsSnapshot {
            dispatch_ok: self.dispatch_ok.load(Ordering::Relaxed),
            dispatch_err: self.dispatch_err.load(Ordering::Relaxed),
            dispatch_deadline: self.dispatch_deadline.load(Ordering::Relaxed),
            dispatch_rate_limited: self.dispatch_rate_limited.load(Ordering::Relaxed),
            policy_app_switch: self.policy_app_switch.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct CapabilityMetricsSnapshot {
    pub dispatch_ok: u64,
    pub dispatch_err: u64,
    pub dispatch_deadline: u64,
    pub dispatch_rate_limited: u64,
    pub policy_app_switch: u64,
}

/// Capability 控制面 gRPC：能力目录 / 策略 / Dispatch / 插件路由 / Hook 治理（`Administer`）。
pub struct CapabilityGrpcServer {
    registry: CapabilityExtensionRegistry,
    policy: Arc<dyn CapabilityPolicyBackend>,
    runtime: Arc<CapabilityRuntimeConfig>,
    pub(super) audit: Option<Arc<PostgresCapabilityAuditLog>>,
    rate_limiter: Option<Arc<DispatchRateLimiter>>,
    metrics: Arc<CapabilityInvocationMetrics>,
    /// Hook 配置等治理命令（CQRS 写模型）；无 DB 时不挂载。
    hook_governance: Option<Arc<HookServiceServer>>,
    /// 远端插件调用的装配：授权快照、票据签名、卡片与共享状态。
    plugin_routes: Arc<PluginRouteBook>,
    /// Dispatch requires cell-signed identity (any component key).
    dispatch_verifier: Option<SignedContextVerifier>,
    /// The same key set with Staff pinned to `kid=gateway`: the admin RPCs.
    pub(super) staff_verifier: Option<SignedContextVerifier>,
    /// The plugin registry operations of `Administer`; without a database they are refused.
    pub(super) plugin_registry: Option<Arc<super::plugin_registry::PluginRegistryApi>>,
    /// Verifies the platform worker on those operations, the same assertion as the projection.
    pub(super) control_verifier:
        Option<flare_im_core_service_kit::control_auth::ControlTicketVerifier>,
}

impl CapabilityGrpcServer {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        registry: CapabilityExtensionRegistry,
        policy: Arc<dyn CapabilityPolicyBackend>,
        runtime: Arc<CapabilityRuntimeConfig>,
        audit: Option<Arc<PostgresCapabilityAuditLog>>,
        rate_limiter: Option<Arc<DispatchRateLimiter>>,
        metrics: Arc<CapabilityInvocationMetrics>,
        hook_governance: Option<Arc<HookServiceServer>>,
        plugin_routes: Arc<PluginRouteBook>,
        dispatch_verifier: Option<SignedContextVerifier>,
        staff_verifier: Option<SignedContextVerifier>,
    ) -> Self {
        Self {
            registry,
            policy,
            runtime,
            audit,
            rate_limiter,
            metrics,
            hook_governance,
            plugin_routes,
            dispatch_verifier,
            staff_verifier,
            plugin_registry: None,
            control_verifier: None,
        }
    }

    pub fn metrics(&self) -> CapabilityMetricsSnapshot {
        self.metrics.snapshot()
    }

    async fn administer_plugin(
        &self,
        request: Request<PluginAdminCall>,
        call: AdminCall,
    ) -> Result<Response<PluginAdminAnswer>, Status> {
        let staff = self.plugin_staff(&request)?;
        if call == AdminCall::Dispatch && staff.reason.is_none() {
            return Err(Status::permission_denied("signed audit reason required"));
        }
        let trace = staff.trace_id.clone();
        let admin = plugin_admin_input(request, call)?;
        // Audited like every other governance RPC: inside the Staff scope, the durable evidence
        // (`plugin_admin`, `<pluginId>:<operation>`) is an intent written before the plugin is
        // called (no evidence store, or a failed write: the plugin is not called) and the outcome
        // after it (`*_succeeded`, `*_refused`, `*_unknown`); every attempt is also logged in
        // capability_audit_log. Reads are audited too: an admin page may show personal data (a
        // poll's voter list).
        let plugin_id = admin.plugin_id.clone();
        let operation = admin.operation.clone();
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
            trace_id: trace.as_deref(),
        };
        let outcome = dispatch_admin(
            &staff,
            &self.plugin_routes,
            call,
            admin,
            self.runtime.plugin_call_timeout,
            &evidence,
        )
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
                .record_policy_event(
                    "plugin_admin",
                    &staff.app_id,
                    Some(staff.actor_id.as_str()),
                    None,
                    Some(operation.as_str()),
                    detail,
                    trace.as_deref(),
                )
                .await;
        }
        let result = outcome.map_err(capability_error_to_status)?;
        let utf8 = serde_json::to_vec(&result.data)
            .map_err(|_| Status::internal("plugin admin result encoding"))?;
        Ok(Response::new(PluginAdminAnswer {
            app_id: staff.app_id,
            plugin_id: result.plugin_id,
            operation: result.operation,
            request_id: result.request_id,
            success: Some(result.success),
            data: Some(JsonValue { utf8 }),
            error_code: result.error_code,
            error_message: result.error_message,
        }))
    }

    fn plugin_staff(&self, request: &Request<PluginAdminCall>) -> Result<VerifiedStaff, Status> {
        let verifier = self
            .staff_verifier
            .as_ref()
            .ok_or_else(|| Status::unauthenticated("staff context verifier not configured"))?
            .clone()
            .require_staff_kid([flare_im_server_runtime::auth::kid::ADMIN_GATEWAY]);
        let input = request.get_ref();
        let code = flare_im_core_capability_core::plugin::invocation::plugin_permission(
            &input.plugin_id,
            &input.permission,
        )
        .ok_or_else(|| Status::invalid_argument("invalid plugin permission target"))?;
        require_staff(request, &verifier, &code)
    }

    fn staff<T>(&self, request: &Request<T>, permission: &str) -> Result<VerifiedStaff, Status> {
        let verifier = self
            .staff_verifier
            .as_ref()
            .ok_or_else(|| Status::unauthenticated("staff context verifier not configured"))?;
        require_staff(request, verifier, permission)
    }

    pub fn runtime_config(&self) -> Arc<CapabilityRuntimeConfig> {
        Arc::clone(&self.runtime)
    }

    /// 按应用与用户的每分钟限流；应用已通过规范写法检查。
    fn admit_dispatch(&self, normalized_app_id: &str, user_id: Option<&str>) -> Result<(), Status> {
        if let Some(ref lim) = self.rate_limiter {
            // 限流键的应用就是已通过规范写法检查的应用（必然非空），不再有 "_" 占位（W14-D）。
            let u = user_id.unwrap_or("_");
            if !lim.check_and_record(normalized_app_id, u) {
                self.metrics
                    .dispatch_rate_limited
                    .fetch_add(1, Ordering::Relaxed);
                return Err(Status::resource_exhausted(
                    "capability dispatch rate limit exceeded for this app and user (per minute)",
                ));
            }
        }
        Ok(())
    }
}

fn plugin_admin_input(
    request: Request<PluginAdminCall>,
    mode: AdminCall,
) -> Result<AdminPluginRequest, Status> {
    let key = if mode == AdminCall::Dispatch {
        let mut keys = request.metadata().get_all("idempotency-key").iter();
        let (Some(key), None) = (keys.next(), keys.next()) else {
            return Err(Status::invalid_argument("one idempotency key is required"));
        };
        Some(
            key.to_str()
                .map_err(|_| Status::invalid_argument("invalid idempotency key"))?
                .to_owned(),
        )
    } else {
        None
    };
    let payload = request.into_inner();
    let input = payload
        .input
        .map(|input| {
            if input.utf8.len() > MAX_ADMIN_REQUEST_BYTES {
                return Err(Status::resource_exhausted("plugin admin input too large"));
            }
            serde_json::from_slice(&input.utf8)
                .map_err(|_| Status::invalid_argument("invalid plugin admin input"))
        })
        .transpose()?
        .filter(|value: &serde_json::Value| !value.is_null())
        .unwrap_or_else(|| serde_json::json!({}));
    let request = AdminPluginRequest {
        plugin_id: payload.plugin_id,
        operation: payload.operation.trim().to_owned(),
        input,
        idempotency_key: key,
    };
    request.validate().map_err(Status::invalid_argument)?;
    Ok(request)
}

#[tonic::async_trait]
impl PluginInvocationAdminService for CapabilityGrpcServer {
    async fn query(
        &self,
        request: Request<PluginAdminCall>,
    ) -> Result<Response<PluginAdminAnswer>, Status> {
        self.administer_plugin(request, AdminCall::Query).await
    }

    async fn dispatch(
        &self,
        request: Request<PluginAdminCall>,
    ) -> Result<Response<PluginAdminAnswer>, Status> {
        self.administer_plugin(request, AdminCall::Dispatch).await
    }
}

fn domain_descriptor_to_proto(
    d: crate::domain::aggregate::capability::CapabilityDescriptor,
) -> ProtoDescriptor {
    ProtoDescriptor {
        capability_id: d.capability_id,
        plugin_id: d.plugin_id,
        version: d.version,
        scope: d.scope,
        visibility: d.visibility,
        permissions: d.permissions,
        message_types: d.message_types,
        timeout_ms: d.timeout_ms,
        description: d.description,
    }
}

fn require_canonical_dispatch_app_id(app_id: &str) -> Result<String, Status> {
    let normalized = normalize_app_id(app_id);
    if normalized != app_id {
        return Err(Status::invalid_argument("app_id must be canonical"));
    }
    Ok(normalized)
}

fn dispatch_command(
    r: DispatchCapabilityRequest,
    normalized_app_id: String,
) -> Result<CapabilityDispatchCommand, Status> {
    let user_id = (!r.user_id.is_empty()).then_some(r.user_id.as_str());
    let payload = if r.payload_json.trim().is_empty() {
        serde_json::Value::Null
    } else {
        serde_json::from_str(&r.payload_json)
            .map_err(|e| Status::invalid_argument(format!("payload_json: {e}")))?
    };
    Ok(CapabilityDispatchCommand {
        capability_id: r.capability_id,
        app_id: Some(normalized_app_id),
        user_id: user_id.map(str::to_string),
        conversation_id: if r.conversation_id.is_empty() {
            None
        } else {
            Some(r.conversation_id)
        },
        payload: Some(payload),
        request_id: if r.request_id.is_empty() {
            None
        } else {
            Some(r.request_id)
        },
        message_id: (!r.message_id.is_empty()).then_some(r.message_id),
    })
}

#[tonic::async_trait]
impl CapabilityService for CapabilityGrpcServer {
    async fn list_capabilities(
        &self,
        request: Request<ListCapabilitiesRequest>,
    ) -> Result<Response<ListCapabilitiesResponse>, Status> {
        let _staff = self.staff(&request, CAPABILITIES_READ)?;
        let capabilities = list_registered_capabilities()
            .into_iter()
            .map(domain_descriptor_to_proto)
            .collect();
        Ok(Response::new(ListCapabilitiesResponse { capabilities }))
    }

    async fn dispatch(
        &self,
        request: Request<DispatchCapabilityRequest>,
    ) -> Result<Response<DispatchCapabilityResponse>, Status> {
        let verifier = self.dispatch_verifier.as_ref().ok_or_else(|| {
            Status::unauthenticated("signed dispatch context verifier not configured")
        })?;
        let origin = verify_dispatch_origin(request.metadata(), verifier)?;
        let r = request.into_inner();

        // Bind the body before policy lookup or plugin routing; normalization or
        // defaults must not turn a caller-supplied app/user into signed identity.
        require_user_binding(&origin, &r.app_id, &r.user_id, &r.request_id)?;
        let normalized_app_id = require_canonical_dispatch_app_id(&r.app_id)?;
        let ctx = dispatch_context(origin);

        if r.capability_id.is_empty() {
            return Err(Status::invalid_argument("capability_id required"));
        }
        if r.message_id.len() > 256 || r.message_id.chars().any(char::is_control) {
            return Err(Status::invalid_argument("invalid message_id"));
        }
        // 规范写法检查已拒绝空应用，这里的应用必然非空，日志直接记它，不再有 "0" 兜底（W13-D）。
        tracing::trace!(
            capability_id = %r.capability_id,
            app_id = %normalized_app_id,
            "capability.dispatch"
        );

        let payload_raw = r.payload_json.as_str();
        if payload_raw.len() > self.runtime.max_payload_json_bytes {
            self.metrics.dispatch_err.fetch_add(1, Ordering::Relaxed);
            return Err(Status::invalid_argument(format!(
                "payload_json exceeds max {} bytes",
                self.runtime.max_payload_json_bytes
            )));
        }

        let user_id = if r.user_id.is_empty() {
            None
        } else {
            Some(r.user_id.as_str())
        };

        self.admit_dispatch(&normalized_app_id, user_id)?;

        let cmd = dispatch_command(r, normalized_app_id)?;

        let dispatch_routes = self.registry.dispatch_routes().await;
        let fut = dispatch_capability_command(
            &ctx,
            &dispatch_routes,
            &self.plugin_routes,
            &self.policy,
            self.runtime.plugin_call_timeout,
            &cmd,
        );
        let out = match tokio::time::timeout(self.runtime.dispatch_timeout, fut).await {
            Ok(Ok(v)) => v,
            Ok(Err(e)) => {
                self.metrics.dispatch_err.fetch_add(1, Ordering::Relaxed);
                let kind = match &e {
                    crate::domain::aggregate::capability::CapabilityError::Timeout(_) => "timeout",
                    crate::domain::aggregate::capability::CapabilityError::System(_) => "system",
                    crate::domain::aggregate::capability::CapabilityError::Flare(_) => {
                        "infrastructure"
                    }
                    _ => "refused",
                };
                if kind != "refused" {
                    tracing::warn!(kind, "capability dispatch outcome unknown");
                }
                return Err(capability_error_to_status(e));
            }
            Err(_) => {
                self.metrics
                    .dispatch_deadline
                    .fetch_add(1, Ordering::Relaxed);
                return Err(Status::deadline_exceeded(format!(
                    "capability dispatch exceeded timeout {:?}",
                    self.runtime.dispatch_timeout
                )));
            }
        };

        self.metrics.dispatch_ok.fetch_add(1, Ordering::Relaxed);
        let result_json = serde_json::to_string(&out.data).unwrap_or_else(|_| "{}".into());
        let result = ProtoDispatchResult {
            request_id: out.request_id,
            success: out.success,
            plugin_id: out.plugin_id,
            capability_id: out.capability_id,
            result_json,
            error_message: out.error.unwrap_or_default(),
        };
        Ok(Response::new(DispatchCapabilityResponse {
            result: Some(result),
        }))
    }

    async fn set_app_capability_switch(
        &self,
        request: Request<SetAppCapabilitySwitchRequest>,
    ) -> Result<Response<SetAppCapabilitySwitchResponse>, Status> {
        let staff = self.staff(&request, CAPABILITIES_WRITE)?;
        let trace = staff
            .trace_id
            .clone()
            .or_else(|| trace_id_from_request(&request));
        let r = request.into_inner();
        staff.require_app(&r.app_id)?;
        if r.app_id.is_empty() || r.capability_id.is_empty() {
            return Err(Status::invalid_argument("app_id, capability_id required"));
        }
        self.policy
            .set_app_capability(&r.app_id, &r.capability_id, r.enabled)
            .staff_audit(&staff.ctx, "flare-capability")
            .await
            .map_err(capability_error_to_status)?;

        self.metrics
            .policy_app_switch
            .fetch_add(1, Ordering::Relaxed);
        if let Some(ref a) = self.audit {
            a.record_policy_event(
                "app_switch",
                &r.app_id,
                Some(staff.actor_id.as_str()),
                None,
                Some(r.capability_id.as_str()),
                serde_json::json!({ "enabled": r.enabled }),
                trace.as_deref(),
            )
            .await;
        }

        Ok(Response::new(SetAppCapabilitySwitchResponse {
            message: "app capability switch updated".into(),
        }))
    }

    /// Diagnostics: the plugins Core may call for this application, as its authorized snapshot
    /// says. Nothing writes this view; a deployment reaches it through the registry and a grant.
    async fn list_registered_plugins(
        &self,
        request: Request<ListRegisteredPluginsRequest>,
    ) -> Result<Response<ListRegisteredPluginsResponse>, Status> {
        let staff = self.staff(&request, PLUGINS_READ)?;
        let r = request.into_inner();
        staff.require_app(&r.app_id)?;
        if r.app_id.is_empty() {
            return Err(Status::invalid_argument("app_id required"));
        }
        let instances = self
            .plugin_routes
            .instances(r.app_id.as_str(), r.capability_id.as_str())
            .await
            .map_err(|_| Status::unavailable("plugin authorization is unavailable"))?;
        Ok(Response::new(ListRegisteredPluginsResponse {
            instances: instances
                .into_iter()
                .map(|i| flare_grpc_proto::capability::RegisteredPluginInstance {
                    plugin_id: i.plugin_id,
                    capability_id: i.capability_id,
                    grpc_authority: i.grpc_authority,
                    plugin_version: i.plugin_version,
                    api_version: i.api_version,
                    manifest_sha256: i.manifest_sha256,
                    declared_operations: i.declared_operations,
                    ..Default::default()
                })
                .collect(),
        }))
    }

    async fn administer(
        &self,
        request: Request<GenericRequest>,
    ) -> Result<Response<GenericResponse>, Status> {
        // The operation decides the code before anything is dispatched: reads need
        // core:hooks:read, writes core:hooks:write or core:hooks:platform:write (the dispatch
        // holds each to its scope), a test call the platform code; an unknown operation is
        // refused with the read code so it cannot probe for a weaker gate.
        let operation = request.get_ref().operation.as_str();
        if let Some(spec) = super::plugin_registry::spec_of(operation) {
            return self.administer_registry(request, spec).await;
        }
        let codes: &[&str] = if WRITE_OPERATIONS.contains(&operation) {
            &[HOOKS_WRITE, HOOKS_PLATFORM_WRITE]
        } else if PLATFORM_WRITE_OPERATIONS.contains(&operation) {
            &[HOOKS_PLATFORM_WRITE]
        } else if READ_OPERATIONS.contains(&operation) {
            &[HOOKS_READ]
        } else {
            self.staff(&request, HOOKS_READ)?;
            return Err(Status::unimplemented(format!(
                "unknown administer operation: {operation}"
            )));
        };
        let verifier = self
            .staff_verifier
            .as_ref()
            .ok_or_else(|| Status::unauthenticated("staff context verifier not configured"))?;
        let staff = require_staff_any(&request, verifier, codes)?;
        let Some(ref gov) = self.hook_governance else {
            return Err(Status::failed_precondition(
                "hook governance disabled: configure database_url for HookService",
            ));
        };
        dispatch_hook_administer(
            gov.as_ref(),
            request.into_inner(),
            &HookAdministrator::from_staff(&staff),
        )
        .await
    }
}

/// [`AdminEvidence`] on the durable audit outbox (`record_staff_effect`, inside the Staff scope);
/// the intent also keeps the stated reason and the audited target in `capability_audit_log`, in
/// the same transaction. Without an audit store no admin call reaches a plugin.
struct StaffEffectEvidence<'a> {
    audit: Option<&'a PostgresCapabilityAuditLog>,
    actor_id: &'a str,
    plugin_id: &'a str,
    operation: &'a str,
    request_id: &'a str,
    trace_id: Option<&'a str>,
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
        let audit = self
            .audit
            .ok_or_else(|| "plugin admin audit store is not configured".to_owned())?;
        let action = admin_evidence_action(call, None);
        let detail = serde_json::json!({
            "pluginId": self.plugin_id,
            "call": action,
            "requestId": self.request_id,
            "reason": intent.reason,
            "auditTarget": intent.audit_target,
        });
        audit
            .record_staff_intent(
                app_id,
                "plugin_admin",
                aggregate_id,
                action,
                self.actor_id,
                self.operation,
                detail,
                self.trace_id,
            )
            .await
            .map_err(|error| error.to_string())
    }

    async fn outcome(
        &self,
        app_id: &str,
        aggregate_id: &str,
        call: AdminCall,
        outcome: AdminOutcome,
    ) -> std::result::Result<(), String> {
        self.record(
            app_id,
            aggregate_id,
            admin_evidence_action(call, Some(outcome)),
        )
        .await
    }
}

impl StaffEffectEvidence<'_> {
    async fn record(
        &self,
        app_id: &str,
        aggregate_id: &str,
        action: &'static str,
    ) -> std::result::Result<(), String> {
        let audit = self
            .audit
            .ok_or_else(|| "plugin admin audit store is not configured".to_owned())?;
        audit
            .record_staff_effect(app_id, "plugin_admin", aggregate_id, action)
            .await
            .map_err(|error| error.to_string())
    }
}

#[cfg(test)]
#[path = "plugin_admin_reauth_tests.rs"]
mod plugin_admin_reauth_tests;

#[cfg(test)]
mod dispatch_identity_tests {
    use super::require_canonical_dispatch_app_id;

    #[test]
    fn dispatch_rejects_app_aliases_that_would_change_signed_identity() {
        assert_eq!(require_canonical_dispatch_app_id("0").unwrap(), "0");
        assert_eq!(require_canonical_dispatch_app_id("app-a").unwrap(), "app-a");
        for alias in ["", "default", " app-a", "app-a "] {
            assert!(require_canonical_dispatch_app_id(alias).is_err());
        }
    }
}
