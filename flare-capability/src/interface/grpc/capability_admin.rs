//! `flare.capability.v1.CapabilityAdminService`：管理员只读（admin-gateway 专用下游）。
//!
//! 只认 admin-gateway 原样转发的 Staff `x-flare-ctx`（网关 admin 分区按 `kid=gateway` 签）：
//! 应用运行时要求 `core:app:read`，能力开关要求 `core:capabilities:read`；应用只取自签名，
//! 请求不带 app_id。数据只来自本进程持有的开关表与应用投影，网关不需要任何数据库角色。

use std::sync::Arc;

use flare_grpc_proto::capability::capability_admin_service_server::CapabilityAdminService;
use flare_grpc_proto::capability::{
    GetAppRuntimeRequest, GetAppRuntimeResponse, ListAppCapabilitySwitchesRequest,
    ListAppCapabilitySwitchesResponse, AppCapabilitySwitch as ProtoSwitch,
};
use flare_grpc_proto::control::{
    CoreQuota as ProtoCoreQuota, AppQuota as ProtoQuota, AppStatus as ProtoStatus,
};
use flare_im_core_contracts::domain::app::AppStatus;
use flare_im_core_service_kit::staff_context::{VerifiedStaff, require_staff};
use flare_im_server_runtime::SignedContextVerifier;
use flare_im_server_runtime::auth::core_admin::permission::{CAPABILITIES_READ, APP_READ};
use flare_im_server_runtime::error::grpc::IntoGrpc;
use prost_types::Timestamp;
use tonic::{Request, Response, Status};

use crate::application::queries::{app_capability_switches, app_runtime};
use crate::domain::aggregate::AppRuntimeView;
use crate::domain::ports::capability::CapabilityPolicyBackend;
use crate::domain::read_repo::AppRuntimeReader;
use crate::interface::grpc::shared::grpc_context::capability_error_to_status;

pub struct CapabilityAdminGrpcServer<R: AppRuntimeReader + 'static> {
    policy: Arc<dyn CapabilityPolicyBackend>,
    /// 无数据库时没有 `apps` 表可读：`GetAppRuntime` 返回 FAILED_PRECONDITION。
    runtime: Option<Arc<R>>,
    /// Cell 公钥集，Staff 钉死 `kid=gateway`；没有配置时两个 RPC 一律 UNAUTHENTICATED。
    staff_verifier: Option<SignedContextVerifier>,
}

impl<R: AppRuntimeReader + 'static> CapabilityAdminGrpcServer<R> {
    pub fn new(
        policy: Arc<dyn CapabilityPolicyBackend>,
        runtime: Option<Arc<R>>,
        staff_verifier: Option<SignedContextVerifier>,
    ) -> Self {
        Self {
            policy,
            runtime,
            staff_verifier,
        }
    }

    fn staff<T>(&self, request: &Request<T>, permission: &str) -> Result<VerifiedStaff, Status> {
        let verifier = self
            .staff_verifier
            .as_ref()
            .ok_or_else(|| Status::unauthenticated("staff context verifier not configured"))?;
        require_staff(request, verifier, permission)
    }
}

impl<R: AppRuntimeReader + 'static> Clone for CapabilityAdminGrpcServer<R> {
    fn clone(&self) -> Self {
        Self {
            policy: Arc::clone(&self.policy),
            runtime: self.runtime.clone(),
            staff_verifier: self.staff_verifier.clone(),
        }
    }
}

fn timestamp(at: chrono::DateTime<chrono::Utc>) -> Timestamp {
    Timestamp {
        seconds: at.timestamp(),
        nanos: at.timestamp_subsec_nanos() as i32,
    }
}

fn runtime_response(
    app_id: String,
    view: Option<AppRuntimeView>,
) -> GetAppRuntimeResponse {
    let Some(view) = view else {
        return GetAppRuntimeResponse {
            app_id,
            projected: false,
            ..Default::default()
        };
    };
    let status = match view.status {
        AppStatus::Active => ProtoStatus::Active,
        AppStatus::Suspended => ProtoStatus::Suspended,
        AppStatus::Deleting => ProtoStatus::Deleting,
    };
    GetAppRuntimeResponse {
        app_id,
        projected: true,
        name: view.name,
        status: status as i32,
        quota: Some(ProtoQuota {
            max_users: view.quota.max_users,
            max_groups: view.quota.max_groups,
            max_group_members: view.quota.max_group_members,
            core: Some(ProtoCoreQuota {
                send_qps: view.quota.core.send_qps,
                sync_pull_qps: view.quota.core.sync_pull_qps,
                max_online_devices_per_user: view.quota.core.max_online_devices_per_user,
            }),
        }),
        settings_json: view.settings_json,
        version: view.version,
        projected_at: view.projected_at.map(timestamp),
        updated_at: view.updated_at.map(timestamp),
    }
}

#[tonic::async_trait]
impl<R: AppRuntimeReader + 'static> CapabilityAdminService for CapabilityAdminGrpcServer<R> {
    async fn list_app_capability_switches(
        &self,
        request: Request<ListAppCapabilitySwitchesRequest>,
    ) -> Result<Response<ListAppCapabilitySwitchesResponse>, Status> {
        let staff = self.staff(&request, CAPABILITIES_READ)?;
        tracing::info!(actor_id = %staff.actor_id, app_id = %staff.app_id, request_id = %staff.request_id, "admin list_app_capability_switches");
        let switches = app_capability_switches(self.policy.as_ref(), &staff.app_id)
            .await
            .map_err(capability_error_to_status)?
            .into_iter()
            .map(|switch| ProtoSwitch {
                capability_id: switch.capability_id,
                enabled: switch.enabled,
                updated_at: switch.updated_at.map(timestamp),
            })
            .collect();
        Ok(Response::new(ListAppCapabilitySwitchesResponse {
            app_id: staff.app_id,
            switches,
        }))
    }

    async fn get_app_runtime(
        &self,
        request: Request<GetAppRuntimeRequest>,
    ) -> Result<Response<GetAppRuntimeResponse>, Status> {
        let staff = self.staff(&request, APP_READ)?;
        let reader = self.runtime.as_ref().ok_or_else(|| {
            Status::failed_precondition(
                "app projection store not configured: configure database_url for flare-capability",
            )
        })?;
        tracing::info!(actor_id = %staff.actor_id, app_id = %staff.app_id, request_id = %staff.request_id, "admin get_app_runtime");
        let view = app_runtime(reader.as_ref(), &staff.app_id)
            .await
            .into_grpc()?;
        Ok(Response::new(runtime_response(staff.app_id, view)))
    }
}

#[cfg(test)]
mod tests {
    //! 缺上下文、错误 kid、平台断言、权限码不符、跨应用的负向用例，外加应用只取自签名的正向对照。

    use std::collections::HashMap;

    use ed25519_dalek::SigningKey;
    use ed25519_dalek::pkcs8::{EncodePrivateKey, EncodePublicKey};
    use flare_im_core_contracts::domain::app::{AppCoreQuota, AppQuota};
    use flare_im_core_service_kit::control_auth::{CORE_PROJECTION_AUDIENCE, PLATFORM_ISSUER};
    use flare_im_server_runtime::auth::{KeySet, kid};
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
        runtime.0.insert(
            "app-a".to_string(),
            view("app-a", AppStatus::Active, 7),
        );
        runtime.0.insert(
            "app-b".to_string(),
            view("app-b", AppStatus::Suspended, 9),
        );
        let verifier = with_key.then(|| {
            let mut keys = KeySet::empty();
            keys.insert(kid::GATEWAY, &pem(GATEWAY_KEY).1).unwrap();
            keys.insert(kid::HOOK, &pem(HOOK_KEY).1).unwrap();
            SignedContextVerifier::from_key_set(keys).require_staff_kid([kid::GATEWAY])
        });
        CapabilityAdminGrpcServer::new(policy, with_db.then(|| Arc::new(runtime)), verifier)
    }

    fn staff_token(seed: [u8; 32], key_id: &str, app: &str, permission: &str) -> String {
        SignedContextSigner::from_private_key(&pem(seed).0)
            .unwrap()
            .with_kid(key_id)
            .unwrap()
            .sign(
                &SignedContextIdentity::new(SignedActorType::Staff, "employee-1", app, "req-1")
                    .with_staff_grant(Some("org-1".into()), Some(permission.into()), 2),
            )
            .unwrap()
    }

    fn with_ctx<T>(payload: T, token: &str) -> Request<T> {
        let mut request = Request::new(payload);
        request
            .metadata_mut()
            .insert("x-flare-ctx", token.parse().unwrap());
        request
    }

    fn switches(app: &str) -> Request<ListAppCapabilitySwitchesRequest> {
        with_ctx(
            ListAppCapabilitySwitchesRequest {},
            &staff_token(GATEWAY_KEY, kid::GATEWAY, app, CAPABILITIES_READ),
        )
    }

    fn runtime(app: &str) -> Request<GetAppRuntimeRequest> {
        with_ctx(
            GetAppRuntimeRequest {},
            &staff_token(GATEWAY_KEY, kid::GATEWAY, app, APP_READ),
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
                    .list_app_capability_switches(Request::new(
                        ListAppCapabilitySwitchesRequest {}
                    ))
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
            PLATFORM_ISSUER,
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
        let unkeyed = server(false, true);
        assert_eq!(
            code(unkeyed.get_app_runtime(runtime("app-a")).await),
            Code::Unauthenticated
        );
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
                        &staff_token(GATEWAY_KEY, kid::GATEWAY, "app-a", CAPABILITIES_READ)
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
                        &staff_token(GATEWAY_KEY, kid::GATEWAY, "app-a", APP_READ)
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
        assert_eq!(a, vec![("ai.summary", false), ("example.poll", true)]);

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
        assert!(projected.projected);
        assert_eq!(projected.app_id, "app-b");
        assert_eq!(projected.status, ProtoStatus::Suspended as i32);
        assert_eq!(projected.version, 9);
        assert_eq!(
            projected
                .quota
                .unwrap()
                .core
                .unwrap()
                .max_online_devices_per_user,
            2
        );

        // 跨应用：没有投影行的应用只拿到自己的空视图，拿不到别人的。
        let unknown = capability
            .get_app_runtime(runtime("app-c"))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(unknown.app_id, "app-c");
        assert!(!unknown.projected);
        assert_eq!(unknown.version, 0);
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
