use super::*;
use crate::domain::aggregate::{AppProjectionOutcome, ClientPolicyRecord};
use crate::domain::ports::app_notice::AppNotices;
use ed25519_dalek::SigningKey;
use ed25519_dalek::pkcs8::{EncodePrivateKey, EncodePublicKey};
use flare_im_core_contracts::domain::app::ClientBuildRange;
use flare_im_core_protocol_grpc::control::AppStatus as ProtoStatus;
use flare_im_core_service_kit::app_notice::PLUGIN_CATALOG_TOPIC;
use flare_im_server_runtime::auth::credential_snapshot::CredentialSnapshot;
use flare_im_server_runtime::error::Result as FlareResult;
use std::collections::HashMap;
use std::sync::Mutex;

/// 内存仓储：复刻「只接受更高版本」的写规则，用来验证接口层的幂等语义。
#[derive(Default)]
struct MemoryRepo {
    rows: Mutex<HashMap<String, (AppProjectionRecord, u64)>>,
    credentials: Mutex<HashMap<String, CredentialSnapshot>>,
    plugins:
        Mutex<HashMap<String, flare_im_core_capability_core::plugin::runtime::PluginProjection>>,
    client_policies: Mutex<HashMap<String, ClientPolicyRecord>>,
}

#[async_trait::async_trait]
impl AppProjectionRepository for MemoryRepo {
    async fn replace_plugins(
        &self,
        p: &flare_im_core_capability_core::plugin::runtime::PluginProjection,
    ) -> FlareResult<(
        AppProjectionOutcome,
        Option<flare_im_core_capability_core::plugin::runtime::PluginProjection>,
    )> {
        let mut rows = self.plugins.lock().unwrap();
        let current = rows.get(&p.app_id).map(|p| p.version).unwrap_or(0);
        let previous = if p.version > current {
            rows.insert(p.app_id.clone(), p.clone())
        } else {
            None
        };
        Ok((
            AppProjectionOutcome {
                accepted: p.version > current,
                current_version: current.max(p.version),
            },
            previous,
        ))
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
    ) -> FlareResult<AppProjectionOutcome> {
        let mut rows = self.credentials.lock().unwrap();
        let current = rows
            .get(p.app_id())
            .map(|p| p.version() as u64)
            .unwrap_or(0);
        let accepted = p.version() as u64 > current;
        if accepted {
            rows.insert(p.app_id().into(), p.clone());
        }
        Ok(AppProjectionOutcome {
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
    ) -> FlareResult<AppProjectionOutcome> {
        let mut rows = self.client_policies.lock().unwrap();
        let current = rows.get(&record.app_id).map_or(0, |row| row.version);
        let accepted = record.version > current;
        if accepted {
            rows.insert(record.app_id.clone(), record.clone());
        }
        Ok(AppProjectionOutcome {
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
        record: &AppProjectionRecord,
    ) -> FlareResult<AppProjectionOutcome> {
        let mut rows = self.rows.lock().unwrap();
        let current = rows.get(&record.app_id).map(|(_, v)| *v).unwrap_or(0);
        if record.version > current {
            rows.insert(record.app_id.clone(), (record.clone(), record.version));
            Ok(AppProjectionOutcome {
                accepted: true,
                current_version: record.version,
            })
        } else {
            Ok(AppProjectionOutcome {
                accepted: false,
                current_version: current,
            })
        }
    }

    async fn versions(&self, app_ids: &[String]) -> FlareResult<Vec<(String, u64)>> {
        let rows = self.rows.lock().unwrap();
        Ok(rows
            .iter()
            .filter(|(id, _)| app_ids.is_empty() || app_ids.contains(id))
            .map(|(id, (_, v))| (id.clone(), *v))
            .collect())
    }
}

fn upsert(app: &str, status: ProtoStatus, version: u64) -> AppProjectionUpsert {
    AppProjectionUpsert {
        tenant_id: Default::default(),
        app_id: app.to_string(),
        name: app.to_string(),
        status: status as i32,
        quota: None,
        settings_json: Vec::new(),
        version,
    }
}

fn server() -> (Arc<MemoryRepo>, AppProjectionGrpcServer<MemoryRepo>) {
    server_with(None)
}

fn server_with(
    notices: Option<Arc<dyn AppNotices>>,
) -> (Arc<MemoryRepo>, AppProjectionGrpcServer<MemoryRepo>) {
    let repo = Arc::new(MemoryRepo::default());
    let key = SigningKey::from_bytes(&[71; 32]);
    let public = key
        .verifying_key()
        .to_public_key_pem(Default::default())
        .unwrap();
    let verifier = flare_im_core_service_kit::control_auth::fixtures::verifier(&public).unwrap();
    (
        repo.clone(),
        AppProjectionGrpcServer::new(
            Arc::new(AppProjectionHandler::new(repo.clone()).with_notices(notices)),
            Arc::new(AppProjectionQueryHandler::new(repo)),
            Some(verifier),
        ),
    )
}

fn authed<T>(payload: T, app_id: &str) -> Request<T> {
    signed_request(
        payload,
        app_id,
        flare_im_core_service_kit::control_auth::fixtures::PROJECTION_SUBJECT,
        flare_im_core_service_kit::control_auth::CORE_PROJECTION_AUDIENCE,
    )
}

#[derive(Default)]
struct RecordedNotices(Mutex<Vec<(String, u64)>>);

#[async_trait::async_trait]
impl AppNotices for RecordedNotices {
    async fn publish(
        &self,
        app_id: &str,
        topic: &str,
        version: u64,
    ) -> flare_im_server_runtime::error::Result<crate::domain::aggregate::NoticeOutcome> {
        assert_eq!(topic, PLUGIN_CATALOG_TOPIC);
        self.0.lock().unwrap().push((app_id.into(), version));
        Ok(crate::domain::aggregate::NoticeOutcome {
            accepted: true,
            current_version: version,
        })
    }
}

/// Only a projection that was accepted (a newer version) and changed what clients read is
/// announced, once, after the repository committed it; a replay, a refused projection or a
/// lease renewal says nothing.
#[tokio::test]
async fn an_accepted_plugin_projection_announces_the_catalog_change() {
    use flare_im_core_capability_core::plugin::runtime::PluginProjection;
    use flare_im_core_protocol_grpc::control::PluginsProjectionUpsert;
    let notices = Arc::new(RecordedNotices::default());
    let (repo, server) = server_with(Some(notices.clone() as Arc<dyn AppNotices>));
    let now = chrono::Utc::now().timestamp_millis();
    // Versions 6 and 7 renew the lease of 5 (a later issue time, the same content); 8 changes
    // the owner, which clients read.
    let body = |version: u64| PluginsProjectionUpsert {
        app_id: "app-a".into(),
        version,
        snapshot_json: serde_json::to_vec(&PluginProjection {
            tenant_id: Some(if version < 8 { "tenant-1" } else { "tenant-2" }.into()),
            app_id: "app-a".into(),
            version,
            issued_at_ms: now - 10 + version as i64,
            valid_until_ms: now + 60000 + version as i64,
            plugins: vec![],
            bindings: Vec::new(),
        })
        .unwrap(),
    };
    for version in [5, 5, 4, 6, 7, 8] {
        server
            .upsert_plugins(authed(body(version), "app-a"))
            .await
            .unwrap();
    }
    assert!(
        server
            .upsert_plugins(authed(body(9), "other"))
            .await
            .is_err()
    );
    assert_eq!(
        *notices.0.lock().unwrap(),
        vec![("app-a".to_string(), 5), ("app-a".to_string(), 8)]
    );
    assert_eq!(repo.plugins.lock().unwrap()["app-a"].version, 8);
}

#[tokio::test]
async fn plugins_require_worker_and_exact_app_and_keep_empty_revocation_watermark() {
    use flare_im_core_capability_core::plugin::runtime::PluginProjection;
    use flare_im_core_protocol_grpc::control::PluginsProjectionUpsert;
    let (_, server) = server();
    let now = chrono::Utc::now().timestamp_millis();
    let snapshot = PluginProjection {
        tenant_id: Some("tenant-1".into()),
        app_id: "app-a".into(),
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
                app_ids: vec!["app-a".into()],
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
                app_ids: vec!["app-a".into()],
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
        .push(flare_im_core_protocol_grpc::control::CredentialKey::default());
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

fn signed_request<T>(payload: T, app_id: &str, subject: &str, audience: &str) -> Request<T> {
    let key = SigningKey::from_bytes(&[71; 32]);
    let private = key.to_pkcs8_pem(Default::default()).unwrap();
    let signer = flare_im_server_runtime::TokenService::from_ed25519_private_key(
        &private,
        flare_im_core_service_kit::control_auth::fixtures::ISSUER,
        60,
    )
    .unwrap();
    let token = signer
        .generate_with_ed25519(subject, Some(app_id), "control", audience)
        .unwrap();
    let mut request = Request::new(payload);
    request
        .metadata_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    request
}

fn client_policy(app_id: &str, version: u64, access_serial: u64) -> ClientPolicyUpsert {
    use flare_im_core_protocol_grpc::control::{BuildPolicy, BuildRange};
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
                app_ids: vec!["app-a".into()],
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
            flare_im_core_service_kit::control_auth::fixtures::SCHEDULER_SUBJECT,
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
        .upsert_app(authed(upsert("acme", ProtoStatus::Active, 3), "acme"))
        .await
        .unwrap()
        .into_inner();
    assert!(ack.accepted);
    assert_eq!(ack.current_version, 3);

    // 同版本重放：丢弃，报告本地版本。
    let ack = server
        .upsert_app(authed(upsert("acme", ProtoStatus::Suspended, 3), "acme"))
        .await
        .unwrap()
        .into_inner();
    assert!(!ack.accepted);
    assert_eq!(ack.current_version, 3);

    // 旧版本乱序到达：丢弃。
    let ack = server
        .upsert_app(authed(upsert("acme", ProtoStatus::Suspended, 2), "acme"))
        .await
        .unwrap()
        .into_inner();
    assert!(!ack.accepted);
    assert_eq!(ack.current_version, 3);
    assert_eq!(
        repo.rows.lock().unwrap()["acme"].0.status,
        flare_im_core_contracts::domain::app::AppStatus::Active
    );

    // 更高版本：生效。
    let ack = server
        .upsert_app(authed(upsert("acme", ProtoStatus::Suspended, 4), "acme"))
        .await
        .unwrap()
        .into_inner();
    assert!(ack.accepted);
    assert_eq!(ack.current_version, 4);
    assert_eq!(
        repo.rows.lock().unwrap()["acme"].0.status,
        flare_im_core_contracts::domain::app::AppStatus::Suspended
    );
}

#[tokio::test]
async fn invalid_projection_is_invalid_argument() {
    let (_, server) = server();
    let status = server
        .upsert_app(authed(upsert("acme", ProtoStatus::Active, 0), "acme"))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);

    let status = server
        .upsert_app(authed(upsert("*", ProtoStatus::Active, 1), "*"))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::PermissionDenied);
}

#[tokio::test]
async fn get_versions_reports_app_version_and_zero_features_version() {
    let (_, server) = server();
    server
        .upsert_app(authed(upsert("a", ProtoStatus::Active, 5), "a"))
        .await
        .unwrap();
    server
        .upsert_app(authed(upsert("b", ProtoStatus::Active, 8), "b"))
        .await
        .unwrap();

    let all = server
        .get_versions(authed(GetVersionsRequest { app_ids: vec![] }, "*"))
        .await
        .unwrap()
        .into_inner()
        .versions;
    assert_eq!(all.len(), 2);
    assert_eq!(all["a"].app_version, 5);
    assert_eq!(all["a"].features_version, 0);

    let some = server
        .get_versions(authed(
            GetVersionsRequest {
                app_ids: vec!["b".to_string(), "missing".to_string()],
            },
            "*",
        ))
        .await
        .unwrap()
        .into_inner()
        .versions;
    assert_eq!(some.len(), 1);
    assert_eq!(some["b"].app_version, 8);
}

#[tokio::test]
async fn feature_flags_are_unimplemented() {
    let (_, server) = server();
    let status = server
        .upsert_feature_flags(authed(
            FeatureFlagsProjectionUpsert {
                app_id: "acme".into(),
                ..Default::default()
            },
            "acme",
        ))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unimplemented);
}

#[tokio::test]
async fn projection_rejects_untrusted_actor_audience_and_cross_app_body() {
    let (_, server) = server();
    let body = upsert("app-a", ProtoStatus::Active, 1);
    assert_eq!(
        server
            .upsert_app(Request::new(body.clone()))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );
    assert_eq!(
        server
            .upsert_app(authed(body.clone(), "app-b"))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    // An employee subject is not a platform service at all (no admin assertion exists).
    assert_eq!(
        server
            .upsert_app(signed_request(
                body.clone(),
                "app-a",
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
            .upsert_app(signed_request(
                body,
                "app-a",
                flare_im_core_service_kit::control_auth::fixtures::PROJECTION_SUBJECT,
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
                    app_ids: vec!["app-a".into(), "app-b".into()]
                },
                "app-a"
            ))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
}
