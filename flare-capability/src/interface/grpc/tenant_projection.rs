//! `flare.control.v1.TenantProjectionService` gRPC 实现（控制面 → 核的租户投影接收端）。
//!
//! - `UpsertTenant`：校验 → 按 version 幂等写 `tenants`；旧版本返回 `accepted=false`。
//! - `GetVersions`：对账；核不消费功能开关投影，`features_version` 恒为 0。
//! - `UpsertFeatureFlags`：核只有能力开关（`CapabilityService.SetTenantCapabilitySwitch`），返回 `Unimplemented`。
//!
//! - `UpsertPlugins`：按 version 幂等替换插件授权投影；接受更新的版本后发租户通知
//!   `flare.plugin.catalog`，在线客户端据此刷新插件目录。
//! - `UpsertClientPolicy`：按 version 幂等写 `tenant_client_policy`；水位前进时在同一事务里排队
//!   `flare.access` / `flare.release` 通知，由后台中继发出。
//!
//! 所有投影 RPC 均验证平台公钥（`FLARE_CORE_PLATFORM_PUBLIC_KEY`）签的 worker 控制断言并绑定租户；
//! 内网监听不构成授权。员工不经这里：他们的 Staff 上下文只到 admin-gateway 与管理 RPC。

use std::collections::HashMap;
use std::sync::Arc;

use flare_grpc_proto::control::tenant_projection_service_server::TenantProjectionService;
use flare_grpc_proto::control::{
    ClientPolicyUpsert, CredentialsProjectionUpsert, FeatureFlagsProjectionUpsert,
    GetVersionsRequest, ProjectionAck, ProjectionVersions, RoleBundleProjectionUpsert,
    TenantProjectionUpsert, TenantVersions,
};
use flare_im_core_contracts::domain::tenant::{ClientBuildPolicy, ClientBuildRange};
use flare_im_core_service_kit::control_auth::{
    PlatformActorKind, PlatformAssertionVerifier, require_platform_assertion,
};
use flare_im_server_runtime::auth::credential_snapshot::{
    CredentialKeyRecord, CredentialSnapshot, MAX_CREDENTIAL_KEYS,
};
use flare_im_server_runtime::error::grpc::IntoGrpc;
use tonic::{Request, Response, Status};

use crate::application::commands::{apply_client_policy, apply_tenant_projection};
use crate::application::handlers::command::plugin_reconcile::ReconcileSignal;
use crate::application::queries::tenant_projection_versions;
use crate::domain::aggregate::{ClientPolicyRecord, TenantProjectionRecord};
use crate::domain::ports::tenant_notice::TenantNotices;
use crate::domain::write_repo::TenantProjectionRepository;
use flare_im_core_service_kit::tenant_notice::PLUGIN_CATALOG_TOPIC;

fn credentials_snapshot(req: CredentialsProjectionUpsert) -> Result<CredentialSnapshot, Status> {
    let invalid = || Status::invalid_argument("invalid credential projection");
    if !flare_im_core_contracts::domain::tenant::is_valid_tenant_id(&req.app_id)
        || req.app_id != flare_im_core_contracts::tenant::normalize_tenant_id(&req.app_id)
        || req.keys.len() > MAX_CREDENTIAL_KEYS
    {
        return Err(invalid());
    }
    let keys = req
        .keys
        .into_iter()
        .map(|key| {
            Ok(CredentialKeyRecord {
                key_id: key.key_id,
                service_account_id: key.service_account_id,
                mode: u8::try_from(key.mode).map_err(|_| invalid())?,
                hash: key.hash.try_into().map_err(|_| invalid())?,
                pepper_fingerprint: key.pepper_fingerprint.try_into().map_err(|_| invalid())?,
                scopes: key.scopes,
                expires_at_ms: key.expires_at_ms,
                ip_allow: key.ip_allow,
                revoked: key.revoked,
                service_account_enabled: key.service_account_enabled,
            })
        })
        .collect::<Result<Vec<_>, Status>>()?;
    CredentialSnapshot::new(req.app_id, req.version, keys).map_err(|_| invalid())
}

fn client_policy_record(req: ClientPolicyUpsert) -> Result<ClientPolicyRecord, Status> {
    let build_policies = req
        .build_policies
        .into_iter()
        .map(|(platform, policy)| {
            let blocked = policy
                .blocked
                .into_iter()
                .map(|range| ClientBuildRange {
                    from: range.from,
                    to: range.to,
                })
                .collect();
            (
                platform,
                ClientBuildPolicy {
                    min_build: policy.min_build,
                    min_build_effective_from_ms: policy.min_build_effective_from_ms,
                    blocked,
                },
            )
        })
        .collect();
    ClientPolicyRecord::new(
        req.app_id,
        req.version,
        req.access_serial,
        req.release_generation,
        build_policies,
    )
    .map_err(|e| Status::invalid_argument(e.to_string()))
}

pub struct TenantProjectionGrpcServer<R: TenantProjectionRepository + 'static> {
    repository: Arc<R>,
    control_verifier: Option<PlatformAssertionVerifier>,
    notices: Option<Arc<dyn TenantNotices>>,
    reconcile: Option<Arc<ReconcileSignal>>,
}

impl<R: TenantProjectionRepository + 'static> TenantProjectionGrpcServer<R> {
    pub fn new(repository: Arc<R>, control_verifier: Option<PlatformAssertionVerifier>) -> Self {
        Self {
            repository,
            control_verifier,
            notices: None,
            reconcile: None,
        }
    }

    /// Woken by an accepted plugin projection, so a change does not wait for the next tick.
    pub fn with_reconcile_signal(mut self, signal: Option<Arc<ReconcileSignal>>) -> Self {
        self.reconcile = signal;
        self
    }

    /// Where accepted plugin projections are announced (none: clients refresh on their own).
    pub fn with_notices(mut self, notices: Option<Arc<dyn TenantNotices>>) -> Self {
        self.notices = notices;
        self
    }
}

impl<R: TenantProjectionRepository + 'static> Clone for TenantProjectionGrpcServer<R> {
    fn clone(&self) -> Self {
        Self {
            repository: Arc::clone(&self.repository),
            control_verifier: self.control_verifier.clone(),
            notices: self.notices.clone(),
            reconcile: self.reconcile.clone(),
        }
    }
}

#[tonic::async_trait]
impl<R: TenantProjectionRepository + 'static> TenantProjectionService
    for TenantProjectionGrpcServer<R>
{
    async fn upsert_plugins(
        &self,
        request: Request<flare_grpc_proto::control::PluginsProjectionUpsert>,
    ) -> Result<Response<ProjectionAck>, Status> {
        let actor = require_platform_assertion(&request, self.control_verifier.as_ref())?;
        actor.require_kind(PlatformActorKind::ProjectionWorker)?;
        actor.require_tenant(&request.get_ref().app_id)?;
        let wire = request.into_inner();
        let now = chrono::Utc::now().timestamp_millis();
        let snapshot = flare_im_core_capability_core::plugin::runtime::PluginProjection::from_json(
            &wire.snapshot_json,
            now,
        )
        .map_err(|_| Status::invalid_argument("invalid plugin authorization projection"))?;
        if snapshot.tenant_id != wire.app_id || snapshot.version != wire.version {
            return Err(Status::invalid_argument(
                "plugin projection binding mismatch",
            ));
        }
        let outcome = self
            .repository
            .replace_plugins(&snapshot)
            .await
            .into_grpc()?;
        if outcome.accepted
            && let Some(signal) = &self.reconcile
        {
            signal.wake();
        }
        // Committed above; an older or equal version changes nothing and says nothing.
        if outcome.accepted
            && let Some(notices) = &self.notices
            && let Err(error) = notices
                .publish(&snapshot.tenant_id, PLUGIN_CATALOG_TOPIC, snapshot.version)
                .await
        {
            // Best effort: clients that miss it refresh their catalog on reconnect.
            tracing::warn!(%error, tenant_id = %snapshot.tenant_id, "plugin catalog notice not published");
        }
        Ok(Response::new(ProjectionAck {
            accepted: outcome.accepted,
            current_version: outcome.current_version,
        }))
    }
    async fn upsert_credentials(
        &self,
        request: Request<CredentialsProjectionUpsert>,
    ) -> Result<Response<ProjectionAck>, Status> {
        let actor = require_platform_assertion(&request, self.control_verifier.as_ref())?;
        actor.require_kind(PlatformActorKind::ProjectionWorker)?;
        actor.require_tenant(&request.get_ref().app_id)?;
        let snapshot = credentials_snapshot(request.into_inner())?;
        let outcome = self
            .repository
            .replace_credentials(&snapshot)
            .await
            .into_grpc()?;
        Ok(Response::new(ProjectionAck {
            accepted: outcome.accepted,
            current_version: outcome.current_version,
        }))
    }
    async fn upsert_client_policy(
        &self,
        request: Request<ClientPolicyUpsert>,
    ) -> Result<Response<ProjectionAck>, Status> {
        let actor = require_platform_assertion(&request, self.control_verifier.as_ref())?;
        actor.require_kind(PlatformActorKind::ProjectionWorker)?;
        actor.require_tenant(&request.get_ref().app_id)?;
        let record = client_policy_record(request.into_inner())?;
        let outcome = apply_client_policy(self.repository.as_ref(), &record)
            .await
            .into_grpc()?;
        Ok(Response::new(ProjectionAck {
            accepted: outcome.accepted,
            current_version: outcome.current_version,
        }))
    }
    async fn upsert_tenant(
        &self,
        request: Request<TenantProjectionUpsert>,
    ) -> Result<Response<ProjectionAck>, Status> {
        let actor = require_platform_assertion(&request, self.control_verifier.as_ref())?;
        actor.require_kind(PlatformActorKind::ProjectionWorker)?;
        actor.require_tenant(&request.get_ref().im_tenant_id)?;
        let record = TenantProjectionRecord::try_from(request.get_ref())
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let outcome = apply_tenant_projection(self.repository.as_ref(), &record)
            .await
            .into_grpc()?;
        Ok(Response::new(ProjectionAck {
            accepted: outcome.accepted,
            current_version: outcome.current_version,
        }))
    }

    async fn upsert_feature_flags(
        &self,
        request: Request<FeatureFlagsProjectionUpsert>,
    ) -> Result<Response<ProjectionAck>, Status> {
        let actor = require_platform_assertion(&request, self.control_verifier.as_ref())?;
        actor.require_kind(PlatformActorKind::ProjectionWorker)?;
        let tenant_id = &request.get_ref().im_tenant_id;
        if tenant_id == "*" {
            if actor.tenant_id != "*" {
                return Err(Status::permission_denied("control tenant mismatch"));
            }
        } else {
            actor.require_tenant(tenant_id)?;
        }
        Err(Status::unimplemented(
            "flare-im-core does not consume feature flag projections; core capability switches go through CapabilityService.SetTenantCapabilitySwitch",
        ))
    }

    /// 核不持有员工角色权限包:只有业务系统的投影接收端实现它(供统一网关 admin 分区)。
    /// 先验签并要求通配 worker 范围,再回 UNIMPLEMENTED,与 `UpsertFeatureFlags` 同样的口径。
    async fn upsert_role_bundle(
        &self,
        request: Request<RoleBundleProjectionUpsert>,
    ) -> Result<Response<ProjectionAck>, Status> {
        let actor = require_platform_assertion(&request, self.control_verifier.as_ref())?;
        actor.require_kind(PlatformActorKind::ProjectionWorker)?;
        if actor.tenant_id != "*" {
            return Err(Status::permission_denied("control tenant mismatch"));
        }
        Err(Status::unimplemented(
            "flare-im-core does not consume role bundle projections; the business projection receiver serves the gateway admin partition",
        ))
    }

    async fn get_versions(
        &self,
        request: Request<GetVersionsRequest>,
    ) -> Result<Response<ProjectionVersions>, Status> {
        let actor = require_platform_assertion(&request, self.control_verifier.as_ref())?;
        actor.require_kind(PlatformActorKind::ProjectionWorker)?;
        let ids = request.into_inner().im_tenant_ids;
        if ids.len() > 512 {
            return Err(Status::invalid_argument("too many projection tenants"));
        }
        if ids.len() == 1 {
            actor.require_tenant(&ids[0])?;
        } else if actor.tenant_id != "*" {
            return Err(Status::permission_denied(
                "multi-tenant projection read requires platform token",
            ));
        }
        if ids.iter().any(|id| {
            !flare_im_core_contracts::domain::tenant::is_valid_tenant_id(id)
                || id != &flare_im_core_contracts::tenant::normalize_tenant_id(id)
        }) {
            return Err(Status::invalid_argument("im_tenant_ids must be canonical"));
        }
        let versions = tenant_projection_versions(self.repository.as_ref(), &ids)
            .await
            .into_grpc()?;
        let mut versions: HashMap<String, TenantVersions> = versions
            .into_iter()
            .map(|(tenant_id, tenant_version)| {
                (
                    tenant_id,
                    TenantVersions {
                        tenant_version,
                        features_version: 0,
                        credentials_version: 0,
                        role_bundle_version: 0,
                        plugins_version: 0,
                        client_policy_version: 0,
                    },
                )
            })
            .collect();
        for (app_id, version) in self
            .repository
            .credential_versions(&ids)
            .await
            .into_grpc()?
        {
            versions.entry(app_id).or_default().credentials_version = version;
        }
        for (app, version) in self.repository.plugin_versions(&ids).await.into_grpc()? {
            versions.entry(app).or_default().plugins_version = version;
        }
        for (app, version) in self
            .repository
            .client_policy_versions(&ids)
            .await
            .into_grpc()?
        {
            versions.entry(app).or_default().client_policy_version = version;
        }
        Ok(Response::new(ProjectionVersions { versions }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::aggregate::TenantProjectionOutcome;
    use ed25519_dalek::SigningKey;
    use ed25519_dalek::pkcs8::{EncodePrivateKey, EncodePublicKey};
    use flare_grpc_proto::control::TenantStatus as ProtoStatus;
    use flare_im_server_runtime::error::Result as FlareResult;
    use std::sync::Mutex;

    /// 内存仓储：复刻「只接受更高版本」的写规则，用来验证接口层的幂等语义。
    #[derive(Default)]
    struct MemoryRepo {
        rows: Mutex<HashMap<String, (TenantProjectionRecord, u64)>>,
        credentials: Mutex<HashMap<String, CredentialSnapshot>>,
        plugins: Mutex<
            HashMap<String, flare_im_core_capability_core::plugin::runtime::PluginProjection>,
        >,
        client_policies: Mutex<HashMap<String, ClientPolicyRecord>>,
    }

    #[async_trait::async_trait]
    impl TenantProjectionRepository for MemoryRepo {
        async fn replace_plugins(
            &self,
            p: &flare_im_core_capability_core::plugin::runtime::PluginProjection,
        ) -> FlareResult<TenantProjectionOutcome> {
            let mut rows = self.plugins.lock().unwrap();
            let current = rows.get(&p.tenant_id).map(|p| p.version).unwrap_or(0);
            if p.version > current {
                rows.insert(p.tenant_id.clone(), p.clone());
            }
            Ok(TenantProjectionOutcome {
                accepted: p.version > current,
                current_version: current.max(p.version),
            })
        }
        async fn plugin_versions(&self, ids: &[String]) -> FlareResult<Vec<(String, u64)>> {
            Ok(self
                .plugins
                .lock()
                .unwrap()
                .iter()
                .filter(|(id, _)| ids.is_empty() || ids.contains(id))
                .map(|(id, p)| (id.clone(), p.version))
                .collect())
        }
        async fn replace_credentials(
            &self,
            p: &CredentialSnapshot,
        ) -> FlareResult<TenantProjectionOutcome> {
            let mut rows = self.credentials.lock().unwrap();
            let current = rows
                .get(p.app_id())
                .map(|p| p.version() as u64)
                .unwrap_or(0);
            let accepted = p.version() as u64 > current;
            if accepted {
                rows.insert(p.app_id().into(), p.clone());
            }
            Ok(TenantProjectionOutcome {
                accepted,
                current_version: current.max(p.version() as u64),
            })
        }
        async fn credential_versions(&self, ids: &[String]) -> FlareResult<Vec<(String, u64)>> {
            Ok(self
                .credentials
                .lock()
                .unwrap()
                .iter()
                .filter(|(id, _)| ids.is_empty() || ids.contains(id))
                .map(|(id, p)| (id.clone(), p.version() as u64))
                .collect())
        }
        async fn upsert_client_policy(
            &self,
            record: &ClientPolicyRecord,
        ) -> FlareResult<TenantProjectionOutcome> {
            let mut rows = self.client_policies.lock().unwrap();
            let current = rows.get(&record.tenant_id).map_or(0, |row| row.version);
            let accepted = record.version > current;
            if accepted {
                rows.insert(record.tenant_id.clone(), record.clone());
            }
            Ok(TenantProjectionOutcome {
                accepted,
                current_version: current.max(record.version),
            })
        }
        async fn client_policy_versions(&self, ids: &[String]) -> FlareResult<Vec<(String, u64)>> {
            Ok(self
                .client_policies
                .lock()
                .unwrap()
                .iter()
                .filter(|(id, _)| ids.is_empty() || ids.contains(id))
                .map(|(id, row)| (id.clone(), row.version))
                .collect())
        }
        async fn upsert_if_newer(
            &self,
            record: &TenantProjectionRecord,
        ) -> FlareResult<TenantProjectionOutcome> {
            let mut rows = self.rows.lock().unwrap();
            let current = rows.get(&record.tenant_id).map(|(_, v)| *v).unwrap_or(0);
            if record.version > current {
                rows.insert(record.tenant_id.clone(), (record.clone(), record.version));
                Ok(TenantProjectionOutcome {
                    accepted: true,
                    current_version: record.version,
                })
            } else {
                Ok(TenantProjectionOutcome {
                    accepted: false,
                    current_version: current,
                })
            }
        }

        async fn versions(&self, tenant_ids: &[String]) -> FlareResult<Vec<(String, u64)>> {
            let rows = self.rows.lock().unwrap();
            Ok(rows
                .iter()
                .filter(|(id, _)| tenant_ids.is_empty() || tenant_ids.contains(id))
                .map(|(id, (_, v))| (id.clone(), *v))
                .collect())
        }
    }

    fn upsert(tenant: &str, status: ProtoStatus, version: u64) -> TenantProjectionUpsert {
        TenantProjectionUpsert {
            organization_id: Default::default(),
            im_tenant_id: tenant.to_string(),
            name: tenant.to_string(),
            status: status as i32,
            quota: None,
            settings_json: Vec::new(),
            version,
        }
    }

    fn server() -> (Arc<MemoryRepo>, TenantProjectionGrpcServer<MemoryRepo>) {
        let repo = Arc::new(MemoryRepo::default());
        let key = SigningKey::from_bytes(&[71; 32]);
        let public = key
            .verifying_key()
            .to_public_key_pem(Default::default())
            .unwrap();
        let verifier = PlatformAssertionVerifier::from_public_key(&public).unwrap();
        (
            repo.clone(),
            TenantProjectionGrpcServer::new(repo, Some(verifier)),
        )
    }

    fn authed<T>(payload: T, tenant_id: &str) -> Request<T> {
        signed_request(
            payload,
            tenant_id,
            flare_im_core_service_kit::control_auth::PROJECTION_WORKER_SUBJECT,
            flare_im_core_service_kit::control_auth::CORE_PROJECTION_AUDIENCE,
        )
    }

    #[derive(Default)]
    struct RecordedNotices(Mutex<Vec<(String, u64)>>);

    #[async_trait::async_trait]
    impl TenantNotices for RecordedNotices {
        async fn publish(
            &self,
            tenant_id: &str,
            topic: &str,
            version: u64,
        ) -> flare_im_server_runtime::error::Result<crate::domain::aggregate::NoticeOutcome>
        {
            assert_eq!(topic, PLUGIN_CATALOG_TOPIC);
            self.0.lock().unwrap().push((tenant_id.into(), version));
            Ok(crate::domain::aggregate::NoticeOutcome {
                accepted: true,
                current_version: version,
            })
        }
    }

    /// Only a projection that was accepted (a newer version) is announced, once, after the
    /// repository committed it; a replay or a refused projection says nothing.
    #[tokio::test]
    async fn an_accepted_plugin_projection_announces_the_catalog_change() {
        use flare_grpc_proto::control::PluginsProjectionUpsert;
        use flare_im_core_capability_core::plugin::runtime::PluginProjection;
        let (repo, server) = server();
        let notices = Arc::new(RecordedNotices::default());
        let server = server.with_notices(Some(notices.clone() as Arc<dyn TenantNotices>));
        let now = chrono::Utc::now().timestamp_millis();
        let body = |version: u64| PluginsProjectionUpsert {
            app_id: "app-a".into(),
            version,
            snapshot_json: serde_json::to_vec(&PluginProjection {
                organization_id: Some("org-1".into()),
                tenant_id: "app-a".into(),
                version,
                issued_at_ms: now,
                valid_until_ms: now + 60000,
                plugins: vec![],
                bindings: Vec::new(),
            })
            .unwrap(),
        };
        for version in [5, 5, 4, 6] {
            server
                .upsert_plugins(authed(body(version), "app-a"))
                .await
                .unwrap();
        }
        assert!(
            server
                .upsert_plugins(authed(body(7), "other"))
                .await
                .is_err()
        );
        assert_eq!(
            *notices.0.lock().unwrap(),
            vec![("app-a".to_string(), 5), ("app-a".to_string(), 6)]
        );
        assert_eq!(repo.plugins.lock().unwrap()["app-a"].version, 6);
    }

    #[tokio::test]
    async fn plugins_require_worker_and_exact_app_and_keep_empty_revocation_watermark() {
        use flare_grpc_proto::control::PluginsProjectionUpsert;
        use flare_im_core_capability_core::plugin::runtime::PluginProjection;
        let (_, server) = server();
        let now = chrono::Utc::now().timestamp_millis();
        let snapshot = PluginProjection {
            organization_id: Some("org-1".into()),
            tenant_id: "app-a".into(),
            version: 17,
            issued_at_ms: now,
            valid_until_ms: now + 60000,
            plugins: vec![],
            bindings: Vec::new(),
        };
        let body = PluginsProjectionUpsert {
            app_id: "app-a".into(),
            version: 17,
            snapshot_json: serde_json::to_vec(&snapshot).unwrap(),
        };
        assert_eq!(
            server
                .upsert_plugins(Request::new(body.clone()))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::Unauthenticated
        );
        assert!(
            server
                .upsert_plugins(authed(body.clone(), "other"))
                .await
                .is_err()
        );
        assert!(
            server
                .upsert_plugins(signed_request(
                    body.clone(),
                    "app-a",
                    "employee",
                    flare_im_core_service_kit::control_auth::CORE_PROJECTION_AUDIENCE
                ))
                .await
                .is_err()
        );
        assert!(
            server
                .upsert_plugins(authed(body.clone(), "app-a"))
                .await
                .unwrap()
                .into_inner()
                .accepted
        );
        assert!(
            !server
                .upsert_plugins(authed(body.clone(), "app-a"))
                .await
                .unwrap()
                .into_inner()
                .accepted
        );
        let mut changed = body.clone();
        changed.version += 1;
        assert!(
            server
                .upsert_plugins(authed(changed, "app-a"))
                .await
                .is_err()
        );
        let mut expired = snapshot.clone();
        expired.valid_until_ms = 1;
        let mut changed = body;
        changed.snapshot_json = serde_json::to_vec(&expired).unwrap();
        assert!(
            server
                .upsert_plugins(authed(changed, "app-a"))
                .await
                .is_err()
        );
        let versions = server
            .get_versions(authed(
                GetVersionsRequest {
                    im_tenant_ids: vec!["app-a".into()],
                },
                "app-a",
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(versions.versions["app-a"].plugins_version, 17);
    }

    #[tokio::test]
    async fn credentials_rpc_requires_worker_scope_and_preserves_empty_watermarks() {
        let (repo, server) = server();
        let request = || CredentialsProjectionUpsert {
            app_id: "app-a".into(),
            version: 9,
            keys: vec![],
        };
        assert_eq!(
            server
                .upsert_credentials(Request::new(request()))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::Unauthenticated
        );
        assert_eq!(
            server
                .upsert_credentials(authed(request(), "app-b"))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
        // An employee subject is not a platform service: refused as unauthenticated.
        let employee = signed_request(
            request(),
            "app-a",
            "employee-7",
            flare_im_core_service_kit::control_auth::CORE_PROJECTION_AUDIENCE,
        );
        assert_eq!(
            server
                .upsert_credentials(employee)
                .await
                .unwrap_err()
                .code(),
            tonic::Code::Unauthenticated
        );
        assert!(repo.credentials.lock().unwrap().is_empty());
        let ack = server
            .upsert_credentials(authed(request(), "app-a"))
            .await
            .unwrap()
            .into_inner();
        assert!(ack.accepted);
        assert_eq!(ack.current_version, 9);
        let mut old = request();
        old.version = 8;
        let ack = server
            .upsert_credentials(authed(old, "app-a"))
            .await
            .unwrap()
            .into_inner();
        assert!(!ack.accepted);
        assert_eq!(ack.current_version, 9);
        let versions = server
            .get_versions(authed(
                GetVersionsRequest {
                    im_tenant_ids: vec!["app-a".into()],
                },
                "app-a",
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(versions.versions["app-a"].credentials_version, 9);
        let mut invalid = request();
        invalid.version = 0;
        assert_eq!(
            server
                .upsert_credentials(authed(invalid, "app-a"))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
        let mut invalid = request();
        invalid
            .keys
            .push(flare_grpc_proto::control::CredentialKey::default());
        assert_eq!(
            server
                .upsert_credentials(authed(invalid, "app-a"))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
        assert_eq!(repo.credentials.lock().unwrap()["app-a"].version(), 9);
    }

    fn signed_request<T>(payload: T, tenant_id: &str, subject: &str, audience: &str) -> Request<T> {
        let key = SigningKey::from_bytes(&[71; 32]);
        let private = key.to_pkcs8_pem(Default::default()).unwrap();
        let signer = flare_im_server_runtime::TokenService::from_ed25519_private_key(
            &private,
            flare_im_core_service_kit::control_auth::PLATFORM_ISSUER,
            60,
        )
        .unwrap();
        let token = signer
            .generate_with_ed25519(subject, Some(tenant_id), "control", audience)
            .unwrap();
        let mut request = Request::new(payload);
        request
            .metadata_mut()
            .insert("authorization", format!("Bearer {token}").parse().unwrap());
        request
    }

    fn client_policy(app_id: &str, version: u64, access_serial: u64) -> ClientPolicyUpsert {
        use flare_grpc_proto::control::{BuildPolicy, BuildRange};
        ClientPolicyUpsert {
            app_id: app_id.into(),
            version,
            access_serial,
            release_generation: 2,
            build_policies: HashMap::from([(
                "android".to_string(),
                BuildPolicy {
                    min_build: 120,
                    min_build_effective_from_ms: 1_700_000_000_000,
                    blocked: vec![BuildRange { from: 130, to: 135 }],
                },
            )]),
        }
    }

    #[tokio::test]
    async fn client_policy_is_idempotent_by_version_and_reported_for_reconciliation() {
        let (repo, server) = server();
        let upsert = |version, serial| {
            let server = server.clone();
            async move {
                server
                    .upsert_client_policy(authed(client_policy("app-a", version, serial), "app-a"))
                    .await
                    .unwrap()
                    .into_inner()
            }
        };
        let ack = upsert(5, 40).await;
        assert!(ack.accepted);
        assert_eq!(ack.current_version, 5);
        for (version, serial) in [(5, 41), (4, 42)] {
            let ack = upsert(version, serial).await;
            assert!(!ack.accepted, "version {version}");
            assert_eq!(ack.current_version, 5);
        }
        let stored = repo.client_policies.lock().unwrap()["app-a"].clone();
        assert_eq!(stored.access_serial, 40);
        assert_eq!(stored.release_generation, 2);
        assert_eq!(stored.build_policies["android"].min_build, 120);
        assert_eq!(
            stored.build_policies["android"].blocked,
            vec![ClientBuildRange { from: 130, to: 135 }]
        );

        let versions = server
            .get_versions(authed(
                GetVersionsRequest {
                    im_tenant_ids: vec!["app-a".into()],
                },
                "app-a",
            ))
            .await
            .unwrap()
            .into_inner()
            .versions;
        assert_eq!(versions["app-a"].client_policy_version, 5);
    }

    #[tokio::test]
    async fn client_policy_requires_the_worker_of_exactly_that_app() {
        let (repo, server) = server();
        let denied = [
            authed(client_policy("app-a", 1, 1), "app-b"),
            authed(client_policy("app-a", 1, 1), "*"),
            signed_request(
                client_policy("app-a", 1, 1),
                "app-a",
                flare_im_core_service_kit::control_auth::SCHEDULER_SUBJECT,
                flare_im_core_service_kit::control_auth::CORE_PROJECTION_AUDIENCE,
            ),
        ];
        for request in denied {
            assert_eq!(
                server
                    .upsert_client_policy(request)
                    .await
                    .unwrap_err()
                    .code(),
                tonic::Code::PermissionDenied
            );
        }
        assert_eq!(
            server
                .upsert_client_policy(Request::new(client_policy("app-a", 1, 1)))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::Unauthenticated
        );
        assert_eq!(
            server
                .upsert_client_policy(authed(client_policy("app-a", 0, 1), "app-a"))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
        assert!(repo.client_policies.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn upsert_is_idempotent_by_version() {
        let (repo, server) = server();

        let ack = server
            .upsert_tenant(authed(upsert("acme", ProtoStatus::Active, 3), "acme"))
            .await
            .unwrap()
            .into_inner();
        assert!(ack.accepted);
        assert_eq!(ack.current_version, 3);

        // 同版本重放：丢弃，报告本地版本。
        let ack = server
            .upsert_tenant(authed(upsert("acme", ProtoStatus::Suspended, 3), "acme"))
            .await
            .unwrap()
            .into_inner();
        assert!(!ack.accepted);
        assert_eq!(ack.current_version, 3);

        // 旧版本乱序到达：丢弃。
        let ack = server
            .upsert_tenant(authed(upsert("acme", ProtoStatus::Suspended, 2), "acme"))
            .await
            .unwrap()
            .into_inner();
        assert!(!ack.accepted);
        assert_eq!(ack.current_version, 3);
        assert_eq!(
            repo.rows.lock().unwrap()["acme"].0.status,
            flare_im_core_contracts::domain::tenant::TenantStatus::Active
        );

        // 更高版本：生效。
        let ack = server
            .upsert_tenant(authed(upsert("acme", ProtoStatus::Suspended, 4), "acme"))
            .await
            .unwrap()
            .into_inner();
        assert!(ack.accepted);
        assert_eq!(ack.current_version, 4);
        assert_eq!(
            repo.rows.lock().unwrap()["acme"].0.status,
            flare_im_core_contracts::domain::tenant::TenantStatus::Suspended
        );
    }

    #[tokio::test]
    async fn invalid_projection_is_invalid_argument() {
        let (_, server) = server();
        let status = server
            .upsert_tenant(authed(upsert("acme", ProtoStatus::Active, 0), "acme"))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument);

        let status = server
            .upsert_tenant(authed(upsert("*", ProtoStatus::Active, 1), "*"))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::PermissionDenied);
    }

    #[tokio::test]
    async fn get_versions_reports_tenant_version_and_zero_features_version() {
        let (_, server) = server();
        server
            .upsert_tenant(authed(upsert("a", ProtoStatus::Active, 5), "a"))
            .await
            .unwrap();
        server
            .upsert_tenant(authed(upsert("b", ProtoStatus::Active, 8), "b"))
            .await
            .unwrap();

        let all = server
            .get_versions(authed(
                GetVersionsRequest {
                    im_tenant_ids: vec![],
                },
                "*",
            ))
            .await
            .unwrap()
            .into_inner()
            .versions;
        assert_eq!(all.len(), 2);
        assert_eq!(all["a"].tenant_version, 5);
        assert_eq!(all["a"].features_version, 0);

        let some = server
            .get_versions(authed(
                GetVersionsRequest {
                    im_tenant_ids: vec!["b".to_string(), "missing".to_string()],
                },
                "*",
            ))
            .await
            .unwrap()
            .into_inner()
            .versions;
        assert_eq!(some.len(), 1);
        assert_eq!(some["b"].tenant_version, 8);
    }

    #[tokio::test]
    async fn feature_flags_are_unimplemented() {
        let (_, server) = server();
        let status = server
            .upsert_feature_flags(authed(
                FeatureFlagsProjectionUpsert {
                    im_tenant_id: "acme".into(),
                    ..Default::default()
                },
                "acme",
            ))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::Unimplemented);
    }

    #[tokio::test]
    async fn projection_rejects_untrusted_actor_audience_and_cross_tenant_body() {
        let (_, server) = server();
        let body = upsert("tenant-a", ProtoStatus::Active, 1);
        assert_eq!(
            server
                .upsert_tenant(Request::new(body.clone()))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::Unauthenticated
        );
        assert_eq!(
            server
                .upsert_tenant(authed(body.clone(), "tenant-b"))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
        // An employee subject is not a platform service at all (no admin assertion exists).
        assert_eq!(
            server
                .upsert_tenant(signed_request(
                    body.clone(),
                    "tenant-a",
                    "employee-1",
                    flare_im_core_service_kit::control_auth::CORE_PROJECTION_AUDIENCE
                ))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::Unauthenticated
        );
        assert_eq!(
            server
                .upsert_tenant(signed_request(
                    body,
                    "tenant-a",
                    flare_im_core_service_kit::control_auth::PROJECTION_WORKER_SUBJECT,
                    "flare-core-admin"
                ))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::Unauthenticated
        );
        assert_eq!(
            server
                .get_versions(authed(
                    GetVersionsRequest {
                        im_tenant_ids: vec!["tenant-a".into(), "tenant-b".into()]
                    },
                    "tenant-a"
                ))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
    }
}
