//! Exercise the production mount and issuer registry across every management binding.
use std::{collections::BTreeMap, sync::Arc};

use axum::{
    body::{Body, to_bytes},
    extract::State,
    http::{Request, StatusCode},
    response::IntoResponse,
};
use ed25519_dalek::{
    SigningKey,
    pkcs8::{EncodePrivateKey, EncodePublicKey},
};
use flare_admin_gateway::bootstrap::{admin_openapi, management_routes, router};
use flare_im_core_protocol_grpc::{
    CORE_MANAGEMENT_HTTP_AUDIENCE, CORE_MANAGEMENT_HTTP_PURPOSE,
    flare::gateway::v1::route::{Audience, Requirement, Scope},
};
use flare_im_core_service_kit::discovery::{ConsulAgent, GrpcChannelResolver};
use flare_im_server_runtime::config::{ConfigArgs, ConfigTree};
use flare_im_server_runtime::{
    SignedActorType, SignedContextIdentity, SignedContextSigner, SignedContextVerifier, auth::kid,
};
use tokio::{net::TcpListener, sync::Mutex};
use tower::ServiceExt;

fn example_path(template: &str) -> String {
    template
        .split('/')
        .map(|part| match part {
            "{plugin_id}" => "example.poll",
            "{permission}" => "view",
            "{version}" => "1.0.0+build",
            _ if part.starts_with('{') => "sample",
            _ => part,
        })
        .collect::<Vec<_>>()
        .join("/")
}

#[derive(Clone)]
struct Owner {
    verifier: SignedContextVerifier,
    calls: Arc<Mutex<Vec<(String, String, String)>>>,
}

async fn grpc_owner(State(owner): State<Owner>, request: Request<Body>) -> impl IntoResponse {
    let token = request.headers()["x-flare-ctx"].to_str().unwrap();
    let grants = owner.verifier.verify(token).unwrap();
    assert_eq!(grants.kid, kid::ADMIN_GATEWAY);
    assert_eq!(grants.actor_id, "staff");
    assert_eq!(grants.request_id, "bound-request");
    assert!(request.headers().get("authorization").is_none());
    assert!(request.headers().get("x-app-id").is_none());
    owner.calls.lock().await.push((
        request.uri().path().to_owned(),
        grants.permission.unwrap(),
        grants.app_id,
    ));
    let payload = to_bytes(request.into_body(), 1_048_576).await.unwrap();
    assert!(payload.len() >= 5);
    (
        [("content-type", "application/grpc"), ("grpc-status", "0")],
        [0u8; 5],
    )
}

#[tokio::test]
async fn every_management_binding_admits_only_its_signed_request() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let external = SigningKey::from_bytes(&[34; 32]);
    let rpc = SigningKey::from_bytes(&[35; 32]);
    let rpc_private = rpc.to_pkcs8_pem(Default::default()).unwrap();
    let (_, verifier) = SignedContextSigner::local_pair(&rpc_private, kid::ADMIN_GATEWAY).unwrap();
    let owner = Owner {
        verifier,
        calls: Default::default(),
    };
    let service = axum::Router::new()
        .fallback(grpc_owner)
        .with_state(owner.clone());
    let server = tokio::spawn(async move { axum::serve(listener, service).await.unwrap() });

    let config = format!(
        r#"
[registry]
mode = "static"
[registry.static.core]
capability = "http://{address}"
conversation = "http://{address}"
storage_reader = "http://{address}"
media = "http://{address}"
push_proxy = "http://{address}"
signaling_online = "http://{address}"
[services.admin_gateway]
rpc_signing_key = "env:RPC_PRIVATE"
[[services.admin_gateway.issuers]]
kid = "test"
public_key = "env:EXTERNAL_PUBLIC"
permission_prefixes = ["core:", "plugin:"]
apps = ["control-app"]
deployment_scope = true
"#
    );
    let directory = std::env::temp_dir().join(format!("management-matrix-{}", address.port()));
    std::fs::create_dir(&directory).unwrap();
    let config_path = directory.join("test.toml");
    std::fs::write(&config_path, config).unwrap();
    let tree = ConfigTree::from_sources(
        &flare_im_core_service_kit::config::PRODUCT,
        &ConfigArgs {
            config: vec![config_path],
            ..Default::default()
        },
        [
            ("RPC_PRIVATE".to_owned(), rpc_private.to_string()),
            (
                "EXTERNAL_PUBLIC".to_owned(),
                external
                    .verifying_key()
                    .to_public_key_pem(Default::default())
                    .unwrap(),
            ),
        ],
    )
    .unwrap();
    std::fs::remove_dir_all(directory).unwrap();
    let settings = tree.service().unwrap();
    let registry = &tree.runtime().registry;
    let app = router(
        &settings,
        registry,
        &GrpcChannelResolver::new(ConsulAgent::new(), registry),
        address,
    )
    .await
    .unwrap();
    let signer =
        SignedContextSigner::from_private_key(&external.to_pkcs8_pem(Default::default()).unwrap())
            .unwrap()
            .with_kid("test")
            .unwrap()
            .with_scope(CORE_MANAGEMENT_HTTP_AUDIENCE, CORE_MANAGEMENT_HTTP_PURPOSE)
            .unwrap();

    let routes = management_routes().unwrap();
    assert_eq!(routes.bindings().len(), 71);
    let expected = admin_openapi().unwrap();
    let mut success_calls = 0;
    for binding in routes.bindings() {
        let method = &binding.method;
        let path = example_path(&binding.path);
        let (_, captures) = routes.find(&[Audience::Staff], method, &path).unwrap();
        let permission = binding.permission_for(&captures).unwrap();
        let deployment = binding.options.scope() == Scope::Deployment;
        let signed_app = if deployment { "" } else { "control-app" };
        let operation = &expected["paths"][&binding.path][method.as_str().to_ascii_lowercase()];
        let token = |method: &str,
                     path: &str,
                     app: &str,
                     permission: &str,
                     tenant: Option<String>| {
            let identity =
                SignedContextIdentity::new(SignedActorType::Staff, "staff", app, "bound-request")
                    .with_staff_grant(tenant, Some(permission.to_owned()), 1);
            signer.sign_http(&identity, method, path).unwrap()
        };
        let request = |signed: Option<&str>, reason: bool, key: bool| {
            let mut req = Request::builder()
                .method(method)
                .uri(&path)
                .header("content-type", "application/json")
                .header("x-app-id", "unverified")
                .header("authorization", "Bearer unverified");
            if let Some(signed) = signed {
                req = req.header("x-flare-ctx", signed);
            }
            if reason {
                req = req.header("x-audit-reason", "test%20reason");
            }
            if key {
                req = req.header("idempotency-key", "one-operation");
            }
            req.body(if operation["requestBody"].is_object() {
                Body::from("{}")
            } else {
                Body::empty()
            })
            .unwrap()
        };
        let valid = token(method.as_str(), &path, signed_app, &permission, None);
        let wrong_method = token("TRACE", &path, signed_app, &permission, None);
        let wrong_path = token(
            method.as_str(),
            "/api/v1/admin/unrelated",
            signed_app,
            &permission,
            None,
        );
        let wrong_code = token(method.as_str(), &path, signed_app, "core:other:read", None);
        let wrong_scope = token(
            method.as_str(),
            &path,
            if deployment { signed_app } else { "other-app" },
            &permission,
            deployment.then(|| "tenant".into()),
        );
        for (signed, status) in [
            (None, 401),
            (Some(wrong_method.as_str()), 401),
            (Some(wrong_path.as_str()), 401),
            (Some(wrong_code.as_str()), 403),
            (Some(wrong_scope.as_str()), 403),
        ] {
            tokio::time::sleep(std::time::Duration::from_millis(65)).await;
            let reply = app
                .clone()
                .oneshot(request(signed, true, true))
                .await
                .unwrap();
            assert_eq!(reply.status(), status, "{method} {path}");
        }
        if binding.options.audit_reason() == Requirement::Required {
            assert_eq!(
                app.clone()
                    .oneshot(request(Some(&valid), false, true))
                    .await
                    .unwrap()
                    .status(),
                400,
                "{path}"
            );
        }
        if binding.options.idempotency() == Requirement::Required {
            assert_eq!(
                app.clone()
                    .oneshot(request(Some(&valid), true, false))
                    .await
                    .unwrap()
                    .status(),
                400,
                "{path}"
            );
        }
        let response = app
            .clone()
            .oneshot(request(Some(&valid), true, true))
            .await
            .unwrap();
        let (head, body) = response.into_parts();
        let bytes = to_bytes(body, 2 * 1024 * 1024).await.unwrap();
        assert_eq!(
            head.status,
            StatusCode::OK,
            "{method} {path}: {}",
            String::from_utf8_lossy(&bytes)
        );
        assert_eq!(head.headers["cache-control"], "no-store");
        assert_eq!(
            expected["paths"][&binding.path][method.as_str().to_ascii_lowercase()]["x-rpc"],
            binding.rpc_path()
        );
        if binding.rpc.parent_service().name() != "GatewayInspectService" {
            success_calls += 1;
            assert_eq!(
                owner.calls.lock().await.last().unwrap(),
                &(binding.rpc_path(), permission, signed_app.to_owned()),
            );
        }
        assert_eq!(owner.calls.lock().await.len(), success_calls);
    }
    let openapi = app
        .oneshot(
            Request::get("/api-doc/openapi.json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let live: serde_json::Value = serde_json::from_slice(
        &to_bytes(openapi.into_body(), 4 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(live, expected);
    let operation_counts: BTreeMap<_, _> = live["paths"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(path, operations)| (path, operations.as_object().unwrap().len()))
        .collect();
    assert_eq!(operation_counts.values().sum::<usize>(), 71);
    server.abort();
}
