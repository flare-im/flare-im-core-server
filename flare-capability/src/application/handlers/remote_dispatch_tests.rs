use super::*;
use crate::application::handlers::plugin_state::tests::{with_features, with_manifest};
use crate::domain::repository::PluginAuthorizationReader;
use crate::infrastructure::capability::InMemoryCapabilityGrants;
use crate::interface::grpc::capability::dispatch_origin::{
    dispatch_context, verify_dispatch_origin,
};
use ed25519_dalek::{
    SigningKey,
    pkcs8::{EncodePrivateKey, EncodePublicKey},
};
use flare_grpc_proto::capability::GenericRequest;
use flare_im_core_capability_core::plugin::{
    PluginManifest,
    authorization::TenantPluginGrant,
    invocation::{PLUGIN_CALL_HEADER, PluginCallSigner, PluginCallVerifier},
    runtime::*,
};
use flare_im_server_runtime::{
    SignedActorType, SignedContextIdentity, SignedContextSigner, SignedContextVerifier,
};
use std::sync::Mutex;
use tonic::metadata::MetadataMap;
use tonic::{Request, Status};

#[path = "remote_dispatch_tests/ui_catalog_tests.rs"]
mod ui_catalog_tests;

struct Projection(Mutex<Option<PluginRuntimeSnapshot>>);
#[async_trait::async_trait]
impl PluginAuthorizationReader for Projection {
    async fn plugin_snapshot(
        &self,
        tenant: &str,
    ) -> flare_im_server_runtime::error::Result<Option<Arc<PluginRuntimeSnapshot>>> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .clone()
            .filter(|s| s.tenant_id == tenant)
            .map(Arc::new))
    }
}
fn echo_manifest() -> String {
    serde_json::to_string(&serde_json::json!({"manifestVersion":1,"pluginId":"example.echo","version":"1.0.0","apiVersion":"1.0","displayName":"Echo","publisher":{"publisherId":"test","displayName":"Test"},"runtime":{"kind":"grpc","service":"example.echo.v1.PluginService","protocol":"flare.capability.v1"},"capabilities":[{"id":"example.echo","operations":[{"id":"run","inputSchema":{"type":"object"},"outputSchema":{"type":"object"},"permissionIds":["example.echo.run"],"idempotent":true,"timeoutMs":1000}]}],"permissions":[{"id":"example.echo.run","description":"Run","dataScopes":[],"riskLevel":"low"}],"features":[{"id":"run","label":{"en-US":"Run"},"gates":{"operations":["example.echo.run"]}}],"artifact":{"digest":format!("sha256:{}","a".repeat(64)),"signatureRef":"test"}})).unwrap()
}
fn snapshot(authority: String) -> PluginRuntimeSnapshot {
    let raw = echo_manifest();
    let digest = digest_bytes(raw.as_bytes());
    let now = chrono::Utc::now().timestamp_millis();
    PluginRuntimeSnapshot {
        organization_id: Some("org-1".into()),
        tenant_id: "app-a".into(),
        version: 10,
        issued_at_ms: now,
        valid_until_ms: now + 300000,
        plugins: vec![
            ResolvedPlugin::new(
                TenantPluginGrant {
                    grant_id: "g1".into(),
                    revision: 2,
                    tenant_id: "app-a".into(),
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
        tenant_id: Some("app-a".into()),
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
    serde_json::json!({"descriptor": catalog_descriptor(bundle)})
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
async fn dispatch_refuses_an_absent_expired_disabled_or_revoked_projection() {
    let ctx = identity(SignedActorType::User);
    let reader = Arc::new(Projection(Mutex::new(None)));
    let routes = Arc::new(PluginRouteBook::new().with_plugin_invocation(Arc::new(crate::infrastructure::adapters::plugin_invocation_grpc::PluginInvocationGrpcAdapter)).with_runtime_authorization(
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
        (1, PLUGIN_DISABLED),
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
            1 => value.valid_until_ms = 1,
            2 => value.plugins[0].grant.enabled = false,
            3 => value.plugins[0].grant.revoked = true,
            4 => value.plugins[0].grant.approved_permissions.clear(),
            5 => value.tenant_id = "other".into(),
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

/// The control plane stopped renewing the projection (the platform stalled or restarted):
/// the plugins are still installed. Neither an operation nor the catalog may then read as
/// "not installed"; both answer a temporary failure the client retries.
#[tokio::test]
async fn a_lapsed_projection_is_an_outage_not_an_uninstall() {
    struct Lapsed(bool);
    #[async_trait::async_trait]
    impl PluginAuthorizationReader for Lapsed {
        async fn plugin_snapshot(
            &self,
            _tenant: &str,
        ) -> flare_im_server_runtime::error::Result<Option<Arc<PluginRuntimeSnapshot>>> {
            Ok(None)
        }
        async fn plugin_projection_lapsed(
            &self,
            _tenant: &str,
        ) -> flare_im_server_runtime::error::Result<bool> {
            Ok(self.0)
        }
    }
    let ctx = identity(SignedActorType::User);
    let backend: Arc<dyn CapabilityPolicyBackend> = policy();
    let mut catalog = command();
    catalog.capability_id = flare_im_core_capability_core::plugin::ui::UI_CATALOG_OPERATION.into();
    catalog.payload = Some(catalog_payload(false));
    for lapsed in [true, false] {
        let routes = Arc::new(
            PluginRouteBook::new().with_plugin_invocation(Arc::new(crate::infrastructure::adapters::plugin_invocation_grpc::PluginInvocationGrpcAdapter)).with_runtime_authorization(Arc::new(Lapsed(lapsed)), None),
        );
        let operation =
            dispatch_remote(&ctx, &command(), &routes, &backend, Duration::from_secs(1)).await;
        let read = dispatch_remote(&ctx, &catalog, &routes, &backend, Duration::from_secs(1)).await;
        if lapsed {
            assert!(
                matches!(operation, Err(CapabilityError::System(_))),
                "lapsed operation: {operation:?}"
            );
            assert!(
                matches!(read, Err(CapabilityError::System(_))),
                "lapsed catalog: {read:?}"
            );
        } else {
            assert_eq!(
                plugin_code(&operation),
                Some(flare_im_core_service_kit::plugin_platform::PLUGIN_NOT_INSTALLED)
            );
            let read = read.unwrap();
            assert!(read.data["plugins"].as_array().unwrap().is_empty());
        }
    }
}

#[tokio::test]
async fn an_installed_plugin_needs_no_user_grant_and_the_emergency_switch_still_stops_it() {
    use flare_grpc_proto::capability::{
        GenericResponse,
        extension_plugin_service_server::{ExtensionPluginService, ExtensionPluginServiceServer},
    };
    struct Endpoint {
        verifier: PluginCallVerifier,
    }
    #[tonic::async_trait]
    impl ExtensionPluginService for Endpoint {
        async fn call(
            &self,
            request: Request<GenericRequest>,
        ) -> std::result::Result<tonic::Response<GenericResponse>, Status> {
            assert!(request.metadata().get("x-flare-ctx").is_none());
            let token = request
                .metadata()
                .get(PLUGIN_CALL_HEADER)
                .unwrap()
                .to_str()
                .unwrap();
            let claims = self
                .verifier
                .verify(token, chrono::Utc::now().timestamp_millis())
                .unwrap();
            assert_eq!(claims.conversation_id.as_deref(), Some("conversation-1"));
            assert_eq!(
                (
                    claims.tenant_id.as_str(),
                    claims.actor_id.as_str(),
                    claims.operation.as_str(),
                    claims.request_id.as_str(),
                    claims.deployment_id.as_str(),
                    claims.grant_revision
                ),
                ("app-a", "u1", "example.echo.run", "r1", "echo-1", 2)
            );
            Ok(tonic::Response::new(GenericResponse {
                ok: true,
                request_id: claims.request_id,
                ..Default::default()
            }))
        }
    }
    let signer = Arc::new(PluginCallSigner::new("call".into(), [29; 32]).unwrap());
    let mut verifier = PluginCallVerifier::default();
    verifier.insert("call".into(), signer.public_key()).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(ExtensionPluginServiceServer::new(Endpoint { verifier }))
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::TcpListenerStream::new(listener),
                async {
                    rx.await.ok();
                },
            ),
    );
    let reader = Arc::new(Projection(Mutex::new(Some(snapshot(format!(
        "http://{addr}"
    ))))));
    let routes = Arc::new(PluginRouteBook::new().with_plugin_invocation(Arc::new(crate::infrastructure::adapters::plugin_invocation_grpc::PluginInvocationGrpcAdapter)).with_runtime_authorization(reader, Some(signer)));
    let ctx = identity(SignedActorType::User);
    let policy = policy();
    let backend: Arc<dyn CapabilityPolicyBackend> = policy.clone();
    let result = dispatch_remote(&ctx, &command(), &routes, &backend, Duration::from_secs(1))
        .await
        .unwrap();
    assert!(result.success);
    // An absent tenant switch is no refusal; a switch turned off is the emergency stop.
    policy.set_tenant_capability("app-a", "example.echo.run", false);
    let result = dispatch_remote(&ctx, &command(), &routes, &backend, Duration::from_secs(1)).await;
    assert_eq!(
        plugin_code(&result),
        Some(flare_im_core_service_kit::plugin_platform::PLUGIN_DISABLED)
    );
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}

fn identity(actor: SignedActorType) -> Ctx {
    let key = SigningKey::from_bytes(&[54; 32]);
    let signer =
        SignedContextSigner::from_private_key(&key.to_pkcs8_pem(Default::default()).unwrap())
            .unwrap();
    let verifier = SignedContextVerifier::from_public_key(
        &key.verifying_key()
            .to_public_key_pem(Default::default())
            .unwrap(),
    )
    .unwrap();
    let token = signer
        .sign(&SignedContextIdentity::new(actor, "u1", "app-a", "r1"))
        .unwrap();
    let mut metadata = MetadataMap::new();
    metadata.insert("x-flare-ctx", token.parse().unwrap());
    dispatch_context(verify_dispatch_origin(&metadata, &verifier).unwrap())
}
/// The handlers refuse a context whose verified origin does not bind the command, or that
/// carries no verified origin at all.
#[tokio::test]
async fn dispatch_without_a_binding_verified_origin_is_denied() {
    let backend: Arc<dyn CapabilityPolicyBackend> = Arc::new(InMemoryCapabilityGrants::new());
    let routes = Arc::new(PluginRouteBook::default());
    let service = identity(SignedActorType::Service);
    let unverified: Ctx =
        Arc::new(flare_im_server_runtime_base::context::Context::with_request_id("r1"));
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
        Arc::new(PluginRouteBook::new().with_plugin_invocation(Arc::new(crate::infrastructure::adapters::plugin_invocation_grpc::PluginInvocationGrpcAdapter)).with_runtime_authorization(Arc::new(Pending), None));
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
