use super::*;
use crate::application::commands::dispatch_context;
use crate::application::handlers::command::plugin_state::tests::{with_features, with_manifest};
use crate::domain::aggregate::capability::VerifiedDispatchOrigin;
use crate::domain::read_repo::PluginAuthorizationReader;
use crate::infrastructure::adapters::capability::InMemoryCapabilityGrants;
use crate::infrastructure::adapters::plugin_test_server::PluginServer;
use flare_im_core_capability_core::plugin::{
    PluginManifest,
    authorization::AppPluginGrant,
    invocation::{PluginCallSigner, PluginCallVerifier},
    runtime::*,
};
use flare_im_server_runtime::SignedActorType;
use std::sync::Mutex;

#[path = "remote_dispatch_tests/catalog_bridge_tests.rs"]
mod catalog_bridge_tests;
#[path = "remote_dispatch_tests/conditional_catalog_tests.rs"]
mod conditional_catalog_tests;
#[path = "remote_dispatch_tests/ui_catalog_tests.rs"]
mod ui_catalog_tests;

#[path = "remote_dispatch_tests/command_audit_pg_tests.rs"]
mod command_audit_pg_tests;

struct Projection(Mutex<Option<PluginRuntimeSnapshot>>);
#[async_trait::async_trait]
impl PluginAuthorizationReader for Projection {
    async fn plugin_snapshot(
        &self,
        app: &str,
    ) -> flare_im_server_runtime::error::Result<Option<Arc<PluginRuntimeSnapshot>>> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .clone()
            .filter(|s| s.app_id == app)
            .map(Arc::new))
    }
}
fn echo_manifest() -> String {
    serde_json::to_string(&serde_json::json!({"manifestVersion":1,"pluginId":"example.echo","version":"1.0.0","apiVersion":"1.0","displayName":"Echo","publisher":{"publisherId":"test","displayName":"Test"},"runtime":{"kind":"grpc","service":"example.echo.v1.PluginService","protocol":"flare.capability.v1"},"capabilities":[{"id":"example.echo","operations":[{"id":"run","http":{"method":"POST","path":"/run"},"inputSchema":{"type":"object"},"outputSchema":{"type":"object"},"permissionIds":["example.echo.run"],"idempotent":true,"timeoutMs":1000}]}],"permissions":[{"id":"example.echo.run","description":"Run","dataScopes":[],"riskLevel":"low"}],"features":[{"id":"run","label":{"en-US":"Run"},"gates":{"operations":["example.echo.run"]}}],"artifact":{"digest":format!("sha256:{}","a".repeat(64))}})).unwrap()
}
const DECLARED_ERROR: &str = "example.echo.closed";

fn manifest_with_error() -> PluginManifest {
    let mut manifest: Value = serde_json::from_str(&echo_manifest()).unwrap();
    manifest["errors"] = serde_json::json!([{
        "code": DECLARED_ERROR,
        "status": 410,
        "retryable": true,
        "messages": {"en-US": "Closed", "fr": "Fermé"}
    }]);
    PluginManifest::from_json(manifest.to_string().as_bytes()).unwrap()
}

fn snapshot(authority: String) -> PluginRuntimeSnapshot {
    snapshot_for_manifest(authority, echo_manifest())
}
fn snapshot_for_manifest(authority: String, raw: String) -> PluginRuntimeSnapshot {
    let digest = digest_bytes(raw.as_bytes());
    let now = chrono::Utc::now().timestamp_millis();
    PluginRuntimeSnapshot {
        tenant_id: Some("tenant-1".into()),
        app_id: "app-a".into(),
        version: 10,
        issued_at_ms: now,
        valid_until_ms: now + 300000,
        plugins: vec![
            ResolvedPlugin::new(
                AppPluginGrant {
                    grant_id: "g1".into(),
                    revision: 2,
                    app_id: "app-a".into(),
                    plugin_id: "example.echo".into(),
                    plugin_version: "1.0.0".into(),
                    manifest_digest: digest.clone(),
                    approved_operations: ["example.echo.run".into()].into(),
                    approved_permissions: ["example.echo.run".into()].into(),
                    approved_data_scopes: Default::default(),
                    enabled: true,
                    revoked: false,
                    suspended: false,
                    valid_from_ms: now,
                    valid_until_ms: now + 300000,
                },
                Arc::new(PluginManifest::from_json(raw.as_bytes()).unwrap()),
                PluginDeployment {
                    deployment_id: "echo-1".into(),
                    plugin_id: "example.echo".into(),
                    plugin_version: "1.0.0".into(),
                    manifest_digest: digest,
                    artifact_digest: format!("sha256:{}", "a".repeat(64)),
                    grpc_authority: authority,
                },
                configuration_digest(&serde_json::json!({})).unwrap(),
                Default::default(),
                [("run".to_owned(), true)].into(),
            )
            .unwrap(),
        ],
    }
}
fn command() -> CapabilityDispatchCommand {
    CapabilityDispatchCommand {
        capability_id: "example.echo.run".into(),
        app_id: Some("app-a".into()),
        user_id: Some("u1".into()),
        conversation_id: Some("conversation-1".into()),
        payload: None,
        request_id: Some("r1".into()),
        message_id: None,
    }
}
/// What a web client of build 1 renders: the engine vocabulary, a bundle runtime when `bundle`.
fn catalog_descriptor(
    bundle: bool,
) -> flare_im_core_capability_core::plugin::ui::ClientUiDescriptor {
    use flare_im_core_capability_core::plugin::manifest::ClientPlatform;
    use flare_im_core_capability_core::plugin::ui::{
        BundleRuntime, ClientUiDescriptor, engine_vocabulary,
    };
    ClientUiDescriptor::new(
        &engine_vocabulary(),
        ClientPlatform::Web,
        1,
        "web",
        bundle.then(|| BundleRuntime {
            bridge: 1,
            engine: "browser".into(),
            engine_major: 120,
        }),
    )
}
/// The catalog request payload of [`catalog_descriptor`].
fn catalog_payload(bundle: bool) -> Value {
    serde_json::json!({"descriptor": catalog_descriptor(bundle), "digest": null})
}
/// A policy backend with no user grant at all: plugin operations never need one.
fn policy() -> Arc<InMemoryCapabilityGrants> {
    Arc::new(InMemoryCapabilityGrants::new())
}

fn plugin_code(result: &Result<CapabilityDispatchResult>) -> Option<&str> {
    match result {
        Err(error) => error.plugin_code(),
        Ok(_) => None,
    }
}

#[tokio::test]
async fn dispatch_refuses_an_absent_disabled_or_revoked_plugin() {
    let ctx = identity(SignedActorType::User);
    let reader = Arc::new(Projection(Mutex::new(None)));
    let routes = Arc::new(PluginRouteBook::new().with_plugin_invocation(Arc::new(crate::infrastructure::adapters::plugin_invocation_grpc::PluginInvocationGrpcAdapter::plaintext_loopback_fixture())).with_runtime_authorization(
        reader.clone(),
        Some(Arc::new(
            PluginCallSigner::new("call".into(), [29; 32]).unwrap(),
        )),
    ));
    let backend: Arc<dyn CapabilityPolicyBackend> = policy();
    use flare_im_core_service_kit::plugin_platform::{
        PLUGIN_DISABLED, PLUGIN_FEATURE_DISABLED, PLUGIN_NOT_INSTALLED, PLUGIN_PERMISSION_DENIED,
    };
    for (mode, code) in [
        (0, PLUGIN_NOT_INSTALLED),
        (2, PLUGIN_DISABLED),
        (3, PLUGIN_NOT_INSTALLED),
        (4, PLUGIN_PERMISSION_DENIED),
        (5, PLUGIN_NOT_INSTALLED),
        (6, PLUGIN_DISABLED),
        (7, PLUGIN_FEATURE_DISABLED),
        (8, PLUGIN_FEATURE_DISABLED),
    ] {
        let mut value = snapshot("http://127.0.0.1:1".into());
        match mode {
            0 => value.plugins.clear(),
            2 => value.plugins[0].grant.enabled = false,
            3 => value.plugins[0].grant.revoked = true,
            4 => value.plugins[0].grant.approved_permissions.clear(),
            5 => value.app_id = "other".into(),
            6 => value.plugins[0].grant.suspended = true,
            7 => {
                value.plugins[0] =
                    with_features(&value.plugins[0], [("run".to_owned(), false)].into())
            }
            _ => value.plugins[0] = with_features(&value.plugins[0], Default::default()),
        };
        *reader.0.lock().unwrap() = Some(value);
        let result =
            dispatch_remote(&ctx, &command(), &routes, &backend, Duration::from_secs(1)).await;
        assert_eq!(plugin_code(&result), Some(code), "mode {mode}");
    }
}

#[tokio::test]
async fn projection_reads_distinguish_a_lapse_from_no_installation_and_storage_failure() {
    use flare_im_server_runtime::error::FlareError;

    #[derive(Debug, Clone, Copy)]
    enum ProjectionState {
        NeverInstalled,
        ExpiredCached,
        LapsedWithoutSnapshot,
        SnapshotReadFailed,
        LapseProbeFailed,
    }

    #[async_trait::async_trait]
    impl PluginAuthorizationReader for ProjectionState {
        async fn plugin_snapshot(
            &self,
            _app: &str,
        ) -> flare_im_server_runtime::error::Result<Option<Arc<PluginRuntimeSnapshot>>> {
            match self {
                Self::ExpiredCached => {
                    let mut value = snapshot("http://127.0.0.1:1".into());
                    value.issued_at_ms -= 2_000;
                    value.valid_until_ms = value.issued_at_ms + 1_000;
                    value.plugins[0].grant.valid_from_ms = value.issued_at_ms;
                    value.plugins[0].grant.valid_until_ms = value.valid_until_ms;
                    value.validate(value.issued_at_ms).unwrap();
                    Ok(Some(Arc::new(value)))
                }
                Self::SnapshotReadFailed => Err(FlareError::system("snapshot read failed")),
                _ => Ok(None),
            }
        }

        async fn plugin_projection_lapsed(
            &self,
            _app: &str,
        ) -> flare_im_server_runtime::error::Result<bool> {
            match self {
                Self::NeverInstalled => Ok(false),
                Self::LapsedWithoutSnapshot => Ok(true),
                Self::LapseProbeFailed => Err(FlareError::system("lapse probe failed")),
                _ => panic!("a snapshot or its read error already determines the answer"),
            }
        }
    }

    let ctx = identity(SignedActorType::User);
    let backend: Arc<dyn CapabilityPolicyBackend> = policy();
    let mut catalog = command();
    catalog.capability_id = flare_im_core_capability_core::plugin::ui::UI_CATALOG_OPERATION.into();
    catalog.payload = Some(catalog_payload(false));
    for (state, expected_reason) in [
        (ProjectionState::NeverInstalled, None),
        (
            ProjectionState::ExpiredCached,
            Some(PLUGIN_PROJECTION_LAPSED),
        ),
        (
            ProjectionState::LapsedWithoutSnapshot,
            Some(PLUGIN_PROJECTION_LAPSED),
        ),
        (
            ProjectionState::SnapshotReadFailed,
            Some("SERVICE_UNAVAILABLE"),
        ),
        (
            ProjectionState::LapseProbeFailed,
            Some("SERVICE_UNAVAILABLE"),
        ),
    ] {
        let routes =
            Arc::new(PluginRouteBook::new().with_runtime_authorization(Arc::new(state), None));
        let operation =
            dispatch_remote(&ctx, &command(), &routes, &backend, Duration::from_secs(1)).await;
        let read = dispatch_remote(&ctx, &catalog, &routes, &backend, Duration::from_secs(1)).await;
        if let Some(expected_reason) = expected_reason {
            for (path, result) in [("invoke", operation), ("catalog", read)] {
                let error = result.unwrap_err().into_flare();
                assert_eq!(
                    error.code(),
                    Some(ErrorCode::ServiceUnavailable),
                    "{state:?} {path}"
                );
                assert_eq!(error.reason(), expected_reason, "{state:?} {path}");
                assert!(error.is_retryable(), "{state:?} {path}");
            }
        } else {
            assert_eq!(plugin_code(&operation), Some(PLUGIN_NOT_INSTALLED));
            assert!(
                read.unwrap().data["catalog"]["plugins"]
                    .as_array()
                    .unwrap()
                    .is_empty()
            );
        }
    }
}

#[tokio::test]
async fn an_installed_plugin_needs_no_user_grant_and_the_emergency_switch_still_stops_it() {
    let signer = Arc::new(PluginCallSigner::new("call".into(), [29; 32]).unwrap());
    let mut verifier = PluginCallVerifier::default();
    verifier.insert("call".into(), signer.public_key()).unwrap();
    let plugin = PluginServer::start(Arc::new(|_, _| Ok(serde_json::Value::Null))).await;
    let reader = Arc::new(Projection(Mutex::new(Some(snapshot(
        plugin.authority.clone(),
    )))));
    let routes = Arc::new(PluginRouteBook::new().with_plugin_invocation(Arc::new(crate::infrastructure::adapters::plugin_invocation_grpc::PluginInvocationGrpcAdapter::plaintext_loopback_fixture())).with_runtime_authorization(reader, Some(signer)));
    let ctx = identity(SignedActorType::User);
    let policy = policy();
    let backend: Arc<dyn CapabilityPolicyBackend> = policy.clone();
    let result = dispatch_remote(&ctx, &command(), &routes, &backend, Duration::from_secs(1))
        .await
        .unwrap();
    assert!(result.success);
    // An absent app switch is no refusal; a switch turned off is the emergency stop.
    policy.set_app_capability("app-a", "example.echo.run", false);
    let result = dispatch_remote(&ctx, &command(), &routes, &backend, Duration::from_secs(1)).await;
    assert_eq!(
        plugin_code(&result),
        Some(flare_im_core_service_kit::plugin_platform::PLUGIN_DISABLED)
    );
    let calls = plugin.calls();
    assert!(!calls[0].signed_context_header);
    let claims = verifier
        .verify(&calls[0].ticket, chrono::Utc::now().timestamp_millis())
        .unwrap();
    assert_eq!(claims.conversation_id.as_deref(), Some("conversation-1"));
    assert_eq!(
        (
            claims.app_id.as_str(),
            claims.actor_id.as_str(),
            claims.operation.as_str(),
            claims.request_id.as_str(),
            claims.deployment_id.as_str(),
            claims.grant_revision
        ),
        ("app-a", "u1", "example.echo.run", "r1", "echo-1", 2)
    );
}

#[tokio::test]
async fn routes_bound_compact_utf8_input_and_sign_fresh_tickets() {
    use flare_im_core_capability_core::plugin::manifest::{
        DEFAULT_HTTP_BODY_BYTES, MAX_HTTP_BODY_BYTES,
    };
    use flare_im_core_service_kit::plugin_platform::CAPABILITY_INPUT_TOO_LARGE;

    let signer = Arc::new(PluginCallSigner::new("call".into(), [29; 32]).unwrap());
    let mut verifier = PluginCallVerifier::default();
    verifier.insert("call".into(), signer.public_key()).unwrap();
    let endpoint = PluginServer::start(Arc::new(|_, _| Ok(Value::Null))).await;
    let reader = Arc::new(Projection(Mutex::new(None)));
    let routes = Arc::new(PluginRouteBook::new()
        .with_plugin_invocation(Arc::new(crate::infrastructure::adapters::plugin_invocation_grpc::PluginInvocationGrpcAdapter::plaintext_loopback_fixture()))
        .with_runtime_authorization(reader.clone(), Some(signer)));
    let ctx = identity(SignedActorType::User);
    let backend: Arc<dyn CapabilityPolicyBackend> = policy();
    let mut request = command();

    for (declared, limit) in [
        (Some(16), 16),
        (None, DEFAULT_HTTP_BODY_BYTES),
        (Some(MAX_HTTP_BODY_BYTES), MAX_HTTP_BODY_BYTES),
    ] {
        let mut manifest: Value = serde_json::from_str(&echo_manifest()).unwrap();
        if let Some(declared) = declared {
            manifest["capabilities"][0]["operations"][0]["http"]["maxBodyBytes"] = declared.into();
        }
        *reader.0.lock().unwrap() = Some(snapshot_for_manifest(
            endpoint.authority.clone(),
            manifest.to_string(),
        ));
        let limit = usize::try_from(limit).unwrap();
        let exact = "é".repeat((limit - 2) / 2);
        request.payload = Some(Value::String(exact.clone()));
        assert_eq!(request.payload.as_ref().unwrap().to_string().len(), limit);
        let count = endpoint.calls().len();
        for _ in 0..2 {
            assert!(
                dispatch_remote(&ctx, &request, &routes, &backend, Duration::from_secs(3))
                    .await
                    .unwrap()
                    .success
            );
        }
        let calls = endpoint.calls();
        let now = chrono::Utc::now().timestamp_millis();
        let claims = verifier.verify(&calls[count].ticket, now).unwrap();
        let second = verifier.verify(&calls[count + 1].ticket, now).unwrap();
        claims.matches_input(&calls[count].payload).unwrap();
        assert_eq!(claims.input_sha256, second.input_sha256);
        assert_eq!(claims.request_id, second.request_id);
        assert_ne!(claims.jti, second.jti);
        assert!(uuid::Uuid::parse_str(&claims.jti).is_ok());

        request.payload = Some(Value::String(exact + "x"));
        assert!(
            claims
                .matches_input(request.payload.as_ref().unwrap())
                .is_err()
        );
        let refused =
            dispatch_remote(&ctx, &request, &routes, &backend, Duration::from_secs(3)).await;
        assert_eq!(plugin_code(&refused), Some(CAPABILITY_INPUT_TOO_LARGE));
        assert_eq!(endpoint.calls().len(), count + 2);
    }
}

fn identity(actor: SignedActorType) -> Ctx {
    dispatch_context(VerifiedDispatchOrigin::new(
        actor == SignedActorType::User,
        "app-a".into(),
        "u1".into(),
        "r1".into(),
        vec![],
    ))
}
/// The handlers refuse a context whose verified origin does not bind the command, or that
/// carries no verified origin at all.
#[tokio::test]
async fn dispatch_without_a_binding_verified_origin_is_denied() {
    let backend: Arc<dyn CapabilityPolicyBackend> = Arc::new(InMemoryCapabilityGrants::new());
    let routes = Arc::new(PluginRouteBook::default());
    let service = identity(SignedActorType::Service);
    let unverified: Ctx =
        Arc::new(flare_im_server_runtime::base::context::Context::with_request_id("r1"));
    for ctx in [service, unverified] {
        let result =
            dispatch_remote(&ctx, &command(), &routes, &backend, Duration::from_secs(1)).await;
        assert!(
            matches!(result, Err(CapabilityError::PolicyDenied(_))),
            "{result:?}"
        );
    }
}

#[tokio::test]
async fn authorization_storage_wait_is_bounded_by_dispatch_deadline() {
    struct Pending;
    #[async_trait::async_trait]
    impl PluginAuthorizationReader for Pending {
        async fn plugin_snapshot(
            &self,
            _: &str,
        ) -> flare_im_server_runtime::error::Result<Option<Arc<PluginRuntimeSnapshot>>> {
            std::future::pending().await
        }
    }
    let ctx = identity(SignedActorType::User);
    let routes =
        Arc::new(PluginRouteBook::new().with_plugin_invocation(Arc::new(crate::infrastructure::adapters::plugin_invocation_grpc::PluginInvocationGrpcAdapter::plaintext_loopback_fixture())).with_runtime_authorization(Arc::new(Pending), None));
    let backend: Arc<dyn CapabilityPolicyBackend> = policy();
    assert!(matches!(
        dispatch_remote(
            &ctx,
            &command(),
            &routes,
            &backend,
            Duration::from_millis(1)
        )
        .await,
        Err(CapabilityError::Timeout(_))
    ));
}

#[cfg(test)]
#[path = "remote_dispatch_tests/plugin_state_and_catalog_tests.rs"]
mod plugin_state_and_catalog_tests;

/// The application side of the port: a scripted endpoint (no transport) answers each reply kind,
/// and the dispatch result is what the gRPC path gave before.
#[cfg(test)]
#[path = "remote_dispatch_tests/invocation_port_tests.rs"]
mod invocation_port_tests;
