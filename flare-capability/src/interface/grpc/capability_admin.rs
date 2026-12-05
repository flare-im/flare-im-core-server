//! Management operations owned by Capability.
use std::sync::Arc;

use flare_grpc_proto::capability::capability_admin_service_server::CapabilityAdminService;
use flare_grpc_proto::capability::*;
use flare_im_core_capability_core::ports::StaffCapabilitySwitch;
use flare_im_core_contracts::domain::app::AppStatus;
use flare_im_core_service_kit::audit_effects::{durable::StaffAudit, target::AuditTarget};
use flare_im_core_service_kit::staff_context::management_app_staff;
use flare_im_server_runtime::auth::management::permission::{
    APP_READ, CAPABILITIES_READ, CAPABILITIES_WRITE, PLUGINS_READ,
};
use flare_im_server_runtime::error::{ErrorCode, grpc::IntoGrpc};
use flare_im_server_runtime_gateway::errors::GatewayError;
use tonic::{Code, Request, Response, Status};

use crate::application::handlers::command::plugin_route_book::PluginRouteBook;
use crate::application::queries::{
    app_capability_switches, app_runtime, list_registered_capabilities,
};
use crate::domain::aggregate::AppRuntimeView;
use crate::domain::ports::capability::CapabilityPolicyBackend;
use crate::domain::read_repo::AppRuntimeReader;
use crate::infrastructure::postgres_write::capability_audit::PostgresCapabilityAuditLog;
use crate::interface::grpc::CapabilityInvocationMetrics;
use crate::interface::grpc::shared::grpc_context::capability_error_to_status;

pub struct CapabilityAdminGrpcServer<R: AppRuntimeReader + 'static> {
    policy: Arc<dyn CapabilityPolicyBackend>,
    runtime: Option<Arc<R>>,
    plugins: Arc<PluginRouteBook>,
    metrics: Option<Arc<CapabilityInvocationMetrics>>,
    audit: Option<Arc<PostgresCapabilityAuditLog>>,
}

impl<R: AppRuntimeReader + 'static> CapabilityAdminGrpcServer<R> {
    pub fn new(
        policy: Arc<dyn CapabilityPolicyBackend>,
        runtime: Option<Arc<R>>,
        plugins: Arc<PluginRouteBook>,
    ) -> Self {
        Self {
            policy,
            runtime,
            plugins,
            metrics: None,
            audit: None,
        }
    }

    pub(crate) fn with_switch_observation(
        mut self,
        metrics: Arc<CapabilityInvocationMetrics>,
        audit: Option<Arc<PostgresCapabilityAuditLog>>,
    ) -> Self {
        self.metrics = Some(metrics);
        self.audit = audit;
        self
    }
}

impl<R: AppRuntimeReader + 'static> Clone for CapabilityAdminGrpcServer<R> {
    fn clone(&self) -> Self {
        Self {
            policy: self.policy.clone(),
            runtime: self.runtime.clone(),
            plugins: self.plugins.clone(),
            metrics: self.metrics.clone(),
            audit: self.audit.clone(),
        }
    }
}

fn runtime_response(app_id: String, view: Option<AppRuntimeView>) -> AdminAppRuntime {
    let Some(view) = view else {
        return AdminAppRuntime {
            app_id,
            projected: Some(false),
            status: "unspecified".into(),
            settings_json: "{}".into(),
            version: "0".into(),
            quota: Some(AdminAppQuota::default()),
            ..Default::default()
        };
    };
    let status = match view.status {
        AppStatus::Active => "active",
        AppStatus::Suspended => "suspended",
        AppStatus::Deleting => "deleting",
    };
    AdminAppRuntime {
        app_id,
        projected: Some(true),
        name: view.name,
        status: status.into(),
        quota: Some(AdminAppQuota {
            max_users: view.quota.max_users,
            max_groups: view.quota.max_groups,
            max_group_members: view.quota.max_group_members,
            send_qps: view.quota.core.send_qps,
            sync_pull_qps: view.quota.core.sync_pull_qps,
            max_online_devices_per_user: view.quota.core.max_online_devices_per_user,
        }),
        settings_json: view.settings_json,
        version: view.version.to_string(),
        projected_at: view.projected_at.map(|at| at.timestamp_millis()),
        updated_at: view.updated_at.map(|at| at.timestamp_millis()),
    }
}

#[tonic::async_trait]
impl<R: AppRuntimeReader + 'static> CapabilityAdminService for CapabilityAdminGrpcServer<R> {
    async fn list_app_capability_switches(
        &self,
        request: Request<ListAppCapabilitySwitchesRequest>,
    ) -> Result<Response<AppCapabilityStates>, Status> {
        let staff = management_app_staff(&request, CAPABILITIES_READ)?;
        let mut switches: Vec<_> = app_capability_switches(self.policy.as_ref(), &staff.app_id)
            .await
            .map_err(capability_error_to_status)?
            .into_iter()
            .map(|switch| AppCapabilityState {
                capability_id: switch.capability_id,
                enabled: Some(switch.enabled),
                updated_at: switch.updated_at.map(|at| at.timestamp_millis()),
            })
            .collect();
        switches.sort_by(|a, b| a.capability_id.cmp(&b.capability_id));
        Ok(Response::new(AppCapabilityStates {
            app_id: staff.app_id,
            switches,
        }))
    }

    async fn get_app_runtime(
        &self,
        request: Request<GetAppRuntimeRequest>,
    ) -> Result<Response<AdminAppRuntime>, Status> {
        let staff = management_app_staff(&request, APP_READ)?;
        let reader = self.runtime.as_ref().ok_or_else(|| {
            Status::failed_precondition("application projection store not configured")
        })?;
        let view = app_runtime(reader.as_ref(), &staff.app_id)
            .await
            .into_grpc()?;
        Ok(Response::new(runtime_response(staff.app_id, view)))
    }

    async fn list_capabilities(
        &self,
        request: Request<ListCapabilitiesRequest>,
    ) -> Result<Response<ListCapabilitiesResponse>, Status> {
        management_app_staff(&request, CAPABILITIES_READ)?;
        let mut capabilities: Vec<_> = list_registered_capabilities()
            .into_iter()
            .map(|item| CapabilityDescriptor {
                capability_id: item.capability_id,
                plugin_id: item.plugin_id,
                version: item.version,
                scope: item.scope,
                visibility: item.visibility,
                permissions: item.permissions,
                message_types: item.message_types,
                timeout_ms: item.timeout_ms,
                description: item.description,
            })
            .collect();
        capabilities.sort_by(|a, b| a.capability_id.cmp(&b.capability_id));
        Ok(Response::new(ListCapabilitiesResponse { capabilities }))
    }

    async fn list_registered_plugins(
        &self,
        request: Request<AdminPluginListRequest>,
    ) -> Result<Response<AdminPluginList>, Status> {
        let staff = management_app_staff(&request, PLUGINS_READ)?;
        let filter = request
            .get_ref()
            .capability_id
            .as_deref()
            .unwrap_or_default();
        let mut plugins: Vec<_> = self
            .plugins
            .instances(&staff.app_id, filter)
            .await
            .map_err(|_| Status::unavailable("plugin authorization unavailable"))?
            .into_iter()
            .map(|item| AdminPluginInstance {
                plugin_id: item.plugin_id,
                capability_id: item.capability_id,
                grpc_authority: item.grpc_authority,
                plugin_version: item.plugin_version,
                api_version: item.api_version,
                manifest_sha256: item.manifest_sha256,
                declared_operations: item.declared_operations,
                unverified: Some(false),
                labels: Default::default(),
            })
            .collect();
        plugins.sort_by(|a, b| a.plugin_id.cmp(&b.plugin_id));
        Ok(Response::new(AdminPluginList {
            app_id: staff.app_id,
            plugins,
        }))
    }

    async fn set_app_capability_switch(
        &self,
        request: Request<AdminCapabilitySwitchRequest>,
    ) -> Result<Response<AdminCapabilitySwitchResult>, Status> {
        let staff = management_app_staff(&request, CAPABILITIES_WRITE)?;
        let input = request.get_ref();
        let capability_id = input.capability_id.as_str();
        let enabled = input
            .enabled
            .ok_or_else(|| Status::invalid_argument("enabled required"))?;
        let reason = staff
            .reason
            .as_deref()
            .ok_or_else(|| Status::permission_denied("audit reason required"))?;
        let key = request
            .metadata()
            .get("idempotency-key")
            .and_then(|value| value.to_str().ok())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| Status::invalid_argument("idempotency key required"))?;
        if !flare_im_server_runtime_gateway::routes::valid_identifier(capability_id) {
            return Err(Status::invalid_argument("invalid capability_id"));
        }
        tracing::info!(
            target: "admin_audit", access = "write", route = "capabilities.app.switch",
            app_id = %staff.app_id, actor_id = %staff.actor_id, request_id = %staff.request_id,
            target = %AuditTarget::id(capability_id).as_str(), audit_reason = %reason, idempotency_key = %key,
            "admin command accepted"
        );
        let applied = self
            .policy
            .set_staff_capability(StaffCapabilitySwitch {
                app: &staff.app_id,
                employee: &staff.actor_id,
                key,
                reason,
                capability: capability_id,
                enabled,
            })
            .staff_audit(&staff.ctx, "flare-capability")
            .await
            .map_err(|error| {
                if error.code() == Some(ErrorCode::HttpConflict) {
                    GatewayError::rpc_status(
                        Code::AlreadyExists,
                        "IDEMPOTENCY_CONFLICT",
                        "key already used with another command",
                    )
                } else {
                    error.into()
                }
            })?;
        if applied {
            if let Some(metrics) = &self.metrics {
                metrics.record_app_switch();
            }
            if let Some(audit) = &self.audit {
                audit
                    .record_policy_event(
                        "app_switch",
                        &staff.app_id,
                        Some(&staff.actor_id),
                        None,
                        Some(capability_id),
                        serde_json::json!({ "enabled": enabled }),
                        staff.trace_id.as_deref(),
                    )
                    .await;
            }
        }
        Ok(Response::new(AdminCapabilitySwitchResult {
            app_id: staff.app_id,
            capability_id: capability_id.to_owned(),
            enabled: Some(enabled),
            message: "app capability switch updated".into(),
        }))
    }
}

#[cfg(test)]
mod tests {
    //! 缺上下文、错误 kid、平台断言、权限码不符、跨应用的负向用例，外加应用只取自签名的正向对照。

    use std::collections::HashMap;

    use ed25519_dalek::SigningKey;
    use ed25519_dalek::pkcs8::{EncodePrivateKey, EncodePublicKey};
    use flare_im_core_contracts::domain::app::{AppCoreQuota, AppQuota};
    use flare_im_core_service_kit::control_auth::{
        CORE_PROJECTION_AUDIENCE, fixtures::ISSUER as TEST_ISSUER,
    };
    use flare_im_server_runtime::auth::kid;
    use flare_im_server_runtime::{SignedActorType, SignedContextIdentity, SignedContextSigner};
    use tonic::Code;

    use super::*;
    use crate::infrastructure::adapters::capability::InMemoryCapabilityGrants;

    #[derive(Default)]
    struct MemoryRuntime(HashMap<String, AppRuntimeView>);

    #[async_trait::async_trait]
    impl AppRuntimeReader for MemoryRuntime {
        async fn app_runtime(
            &self,
            app_id: &str,
        ) -> flare_im_server_runtime::error::Result<Option<AppRuntimeView>> {
            Ok(self.0.get(app_id).cloned())
        }
    }

    const GATEWAY_KEY: [u8; 32] = [53; 32];
    const HOOK_KEY: [u8; 32] = [54; 32];

    fn pem(seed: [u8; 32]) -> (String, String) {
        let key = SigningKey::from_bytes(&seed);
        (
            key.to_pkcs8_pem(Default::default()).unwrap().to_string(),
            key.verifying_key()
                .to_public_key_pem(Default::default())
                .unwrap(),
        )
    }

    fn view(app: &str, status: AppStatus, version: u64) -> AppRuntimeView {
        AppRuntimeView {
            app_id: app.to_string(),
            name: format!("name-{app}"),
            status,
            quota: AppQuota {
                max_users: 10,
                max_groups: 0,
                max_group_members: 0,
                core: AppCoreQuota {
                    send_qps: 5,
                    sync_pull_qps: 0,
                    max_online_devices_per_user: 2,
                },
            },
            settings_json: r#"{"locale":"zh-CN"}"#.to_string(),
            version,
            projected_at: Some(chrono::Utc::now()),
            updated_at: Some(chrono::Utc::now()),
        }
    }

    fn server(with_key: bool, with_db: bool) -> CapabilityAdminGrpcServer<MemoryRuntime> {
        let policy = Arc::new(InMemoryCapabilityGrants::new());
        policy.set_app_capability("app-a", "example.poll", true);
        policy.set_app_capability("app-a", "ai.summary", false);
        policy.set_app_capability("app-b", "plugin.example", true);
        let mut runtime = MemoryRuntime::default();
        runtime
            .0
            .insert("app-a".to_string(), view("app-a", AppStatus::Active, 7));
        runtime
            .0
            .insert("app-b".to_string(), view("app-b", AppStatus::Suspended, 9));
        let _ = with_key;
        CapabilityAdminGrpcServer::new(
            policy,
            with_db.then(|| Arc::new(runtime)),
            Arc::new(PluginRouteBook::default()),
        )
    }

    fn staff_token(seed: [u8; 32], key_id: &str, app: &str, permission: &str) -> String {
        SignedContextSigner::from_private_key(&pem(seed).0)
            .unwrap()
            .with_kid(key_id)
            .unwrap()
            .sign(
                &SignedContextIdentity::new(SignedActorType::Staff, "employee-1", app, "req-1")
                    .with_staff_grant(Some("tenant-1".into()), Some(permission.into()), 2),
            )
            .unwrap()
    }

    fn with_ctx<T>(payload: T, token: &str) -> Request<T> {
        use flare_im_server_runtime::grpc::middleware::signed_context::verify_signed_context_metadata;
        let (_, verifier) =
            SignedContextSigner::local_pair(&pem(GATEWAY_KEY).0, kid::ADMIN_GATEWAY).unwrap();
        let mut request = Request::new(payload);
        request
            .metadata_mut()
            .insert("x-flare-ctx", token.parse().unwrap());
        if let Ok(context) = verify_signed_context_metadata(request.metadata(), &verifier) {
            request.extensions_mut().insert(context);
        }
        request.metadata_mut().remove("x-flare-ctx");
        request
    }

    fn switches(app: &str) -> Request<ListAppCapabilitySwitchesRequest> {
        with_ctx(
            ListAppCapabilitySwitchesRequest {},
            &staff_token(GATEWAY_KEY, kid::ADMIN_GATEWAY, app, CAPABILITIES_READ),
        )
    }

    fn runtime(app: &str) -> Request<GetAppRuntimeRequest> {
        with_ctx(
            GetAppRuntimeRequest {},
            &staff_token(GATEWAY_KEY, kid::ADMIN_GATEWAY, app, APP_READ),
        )
    }

    fn code<T>(result: Result<T, Status>) -> Code {
        result.map(|_| ()).unwrap_err().code()
    }

    #[tokio::test]
    async fn admin_reads_require_the_forwarded_staff_context() {
        let capability = server(true, true);
        assert_eq!(
            code(
                capability
                    .list_app_capability_switches(Request::new(ListAppCapabilitySwitchesRequest {}))
                    .await
            ),
            Code::Unauthenticated
        );
        assert_eq!(
            code(
                capability
                    .get_app_runtime(Request::new(GetAppRuntimeRequest {}))
                    .await
            ),
            Code::Unauthenticated
        );
        // 平台断言放在 authorization 里不是身份。
        let platform = flare_im_server_runtime::TokenService::from_ed25519_private_key(
            &pem([55; 32]).0,
            TEST_ISSUER,
            60,
        )
        .unwrap();
        for (token_use, aud) in [
            ("admin", "flare-core-admin"),
            ("control", CORE_PROJECTION_AUDIENCE),
        ] {
            let token = platform
                .generate_with_ed25519("employee-1", Some("app-a"), token_use, aud)
                .unwrap();
            let mut request = Request::new(GetAppRuntimeRequest {});
            request
                .metadata_mut()
                .insert("authorization", format!("Bearer {token}").parse().unwrap());
            assert_eq!(
                code(capability.get_app_runtime(request).await),
                Code::Unauthenticated,
                "{token_use}/{aud}"
            );
        }
    }

    #[tokio::test]
    async fn admin_reads_reject_wrong_kid_and_wrong_permission() {
        let capability = server(true, true);
        let forged = staff_token(HOOK_KEY, kid::HOOK, "app-a", CAPABILITIES_READ);
        assert_eq!(
            code(
                capability
                    .list_app_capability_switches(with_ctx(
                        ListAppCapabilitySwitchesRequest {},
                        &forged
                    ))
                    .await
            ),
            Code::Unauthenticated
        );
        // 开关的码读不了运行时，运行时的码读不了开关。
        assert_eq!(
            code(
                capability
                    .get_app_runtime(with_ctx(
                        GetAppRuntimeRequest {},
                        &staff_token(GATEWAY_KEY, kid::ADMIN_GATEWAY, "app-a", CAPABILITIES_READ)
                    ))
                    .await
            ),
            Code::PermissionDenied
        );
        assert_eq!(
            code(
                capability
                    .list_app_capability_switches(with_ctx(
                        ListAppCapabilitySwitchesRequest {},
                        &staff_token(GATEWAY_KEY, kid::ADMIN_GATEWAY, "app-a", APP_READ)
                    ))
                    .await
            ),
            Code::PermissionDenied
        );
        for app in ["", "*"] {
            assert_eq!(
                code(capability.get_app_runtime(runtime(app)).await),
                Code::PermissionDenied,
                "{app:?}"
            );
        }
    }

    #[tokio::test]
    async fn admin_reads_are_scoped_to_the_signed_app() {
        let capability = server(true, true);
        let a = capability
            .list_app_capability_switches(switches("app-a"))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(a.app_id, "app-a");
        let a: Vec<_> = a
            .switches
            .iter()
            .map(|s| (s.capability_id.as_str(), s.enabled))
            .collect();
        assert_eq!(
            a,
            vec![("ai.summary", Some(false)), ("example.poll", Some(true))]
        );

        let b = capability
            .list_app_capability_switches(switches("app-b"))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(b.switches.len(), 1);
        assert_eq!(b.switches[0].capability_id, "plugin.example");

        let projected = capability
            .get_app_runtime(runtime("app-b"))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(projected.projected, Some(true));
        assert_eq!(projected.app_id, "app-b");
        assert_eq!(projected.status, "suspended");
        assert_eq!(projected.version, "9");
        assert_eq!(projected.quota.unwrap().max_online_devices_per_user, 2);

        // 跨应用：没有投影行的应用只拿到自己的空视图，拿不到别人的。
        let unknown = capability
            .get_app_runtime(runtime("app-c"))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(unknown.app_id, "app-c");
        assert_eq!(unknown.projected, Some(false));
        assert_eq!(unknown.version, "0");
        assert!(
            capability
                .list_app_capability_switches(switches("app-c"))
                .await
                .unwrap()
                .into_inner()
                .switches
                .is_empty()
        );
    }

    #[tokio::test]
    async fn runtime_read_without_a_database_fails_after_authentication() {
        let capability = server(true, false);
        assert_eq!(
            code(
                capability
                    .get_app_runtime(Request::new(GetAppRuntimeRequest {}))
                    .await
            ),
            Code::Unauthenticated
        );
        assert_eq!(
            code(capability.get_app_runtime(runtime("app-a")).await),
            Code::FailedPrecondition
        );
    }
}
