use std::{collections::HashMap, sync::Arc, time::Duration};

use axum::Router;
use flare_im_core_protocol_grpc::{
    CORE_MANAGEMENT_HTTP_AUDIENCE, CORE_MANAGEMENT_HTTP_PURPOSE, FILE_DESCRIPTOR_SET,
    flare::gateway::v1::{GatewayUpstream, route::Audience},
};
use flare_im_core_service_kit::{
    discovery::{GrpcChannelResolver, RegistryView},
    gateway::{GatewayScope, capability_downstream},
};
use flare_im_server_runtime::{
    SignedContextSigner,
    auth::kid,
    error::{ErrorBuilder, ErrorCode, Result},
};
use flare_im_server_runtime::config::Registry;
use flare_im_server_runtime::gateway::{
    AudienceConfig, Gateway,
    admission::{Budget, BudgetConfig},
    auth::{Issuer, SignedStaffProvider},
    routes::{INSPECT_SERVICE, InspectionConfig, Routes, descriptor_digest, inspection_channel},
};

use tonic::transport::Channel;

use super::config::AdminGatewaySection;

pub(super) const PACKAGE_SERVICE: &str = "flare.capability.v1.PluginPackageAdminService";
const PLUGIN_INVOCATION_ADMIN_SERVICE: &str = "flare.capability.v1.PluginInvocationAdminService";
const CAPABILITY_ADMIN_SERVICE: &str = "flare.capability.v1.CapabilityAdminService";
const HOOK_MANAGEMENT_SERVICE: &str = "flare.capability.v1.HookManagementService";
const REGISTRY_ADMIN_SERVICE: &str = "flare.capability.v1.PluginRegistryAdminService";
const STORAGE_ADMIN_SERVICE: &str = "flare.storage.v1.StorageAdminService";
const MEDIA_ADMIN_SERVICE: &str = "flare.media.v1.MediaAdminService";
const MEDIA_INVENTORY_ADMIN_SERVICE: &str = "flare.media.v1.MediaInventoryAdminService";
const CONVERSATION_ADMIN_SERVICE: &str = "flare.conversation.v1.ConversationAdminService";
const PUSH_ADMIN_SERVICE: &str = "flare.push.v1.PushAdminService";
const ONLINE_ADMIN_SERVICE: &str = "flare.signaling.online.v1.OnlineAdminService";

pub fn management_routes() -> Result<Routes> {
    let routes = Routes::load(FILE_DESCRIPTOR_SET, descriptor_digest(FILE_DESCRIPTOR_SET))
        .map_err(|error| invalid_config(error.to_string()))?;
    Ok(routes.for_services(&[
        PACKAGE_SERVICE,
        PLUGIN_INVOCATION_ADMIN_SERVICE,
        CONVERSATION_ADMIN_SERVICE,
        STORAGE_ADMIN_SERVICE,
        MEDIA_ADMIN_SERVICE,
        MEDIA_INVENTORY_ADMIN_SERVICE,
        PUSH_ADMIN_SERVICE,
        ONLINE_ADMIN_SERVICE,
        CAPABILITY_ADMIN_SERVICE,
        HOOK_MANAGEMENT_SERVICE,
        REGISTRY_ADMIN_SERVICE,
        INSPECT_SERVICE,
    ]))
}

fn invalid_config(message: impl Into<String>) -> flare_im_server_runtime::error::FlareError {
    ErrorBuilder::new(ErrorCode::ConfigurationError, message.into()).build_error()
}

pub async fn router(
    service: &AdminGatewaySection,
    registry: &Registry,
    channels: &GrpcChannelResolver,
    address: std::net::SocketAddr,
) -> Result<Router> {
    let auth = SignedStaffProvider::new(
        service.issuers.iter().map(|issuer| Issuer {
            kid: issuer.kid.clone(),
            public_key: issuer.public_key.expose().to_owned(),
            permission_prefixes: issuer.permission_prefixes.clone(),
            apps: issuer.apps.clone(),
            deployment_scope: issuer.deployment_scope,
        }),
        CORE_MANAGEMENT_HTTP_AUDIENCE,
        CORE_MANAGEMENT_HTTP_PURPOSE,
    )
    .map_err(|error| invalid_config(format!("invalid admin issuer registry: {error}")))?;
    let private_key = service
        .rpc_signing_key
        .as_ref()
        .ok_or_else(|| invalid_config("admin gateway rpc_signing_key is required"))?;
    let (signer, verifier) =
        SignedContextSigner::local_pair(private_key.expose(), kid::ADMIN_GATEWAY)
            .map_err(|_| invalid_config("invalid admin gateway rpc_signing_key"))?;
    let max_body_size = service
        .max_body_size
        .unwrap_or_else(|| GatewayScope::Admin.default_max_body_size());
    let catalog = management_routes()?.with_limits(
        max_body_size,
        service.grpc.request_timeout_secs.map(Duration::from_secs),
    );
    let (mut upstreams, inspected) = connect_upstreams(service, registry, channels).await?;
    let request_timeout_secs = service
        .grpc
        .request_timeout_secs
        .unwrap_or_else(|| GatewayScope::Admin.default_request_timeout_secs());
    let inspection = inspection_channel(
        &catalog,
        InspectionConfig {
            service: "flare-admin-gateway",
            listen: address,
            request_timeout_secs,
            max_body_size: max_body_size as u64,
            issuer_count: u32::try_from(service.issuers.len()).unwrap_or(u32::MAX),
        },
        inspected,
        verifier,
    );
    upstreams.insert(INSPECT_SERVICE.to_owned(), inspection);
    let gateway = Gateway::new(
        catalog,
        HashMap::from([(
            Audience::Staff,
            AudienceConfig {
                auth: Arc::new(auth),
                signer,
                upstreams,
                budgets: management_budgets()?,
            },
        )]),
        vec![],
    )
    .map_err(|error| invalid_config(error.to_string()))?;
    Ok(gateway.router())
}

async fn connect_upstreams(
    service: &AdminGatewaySection,
    registry: &Registry,
    channels: &GrpcChannelResolver,
) -> Result<(HashMap<String, Channel>, Vec<GatewayUpstream>)> {
    let downstream = capability_downstream(registry);
    let authority = if registry.static_mode() {
        &downstream.static_fallback
    } else {
        &downstream.service_url
    };
    let channel = channels.resolve(authority).await.map_err(invalid_config)?;
    let grpc = service.grpc.downstream(GatewayScope::Admin, registry);
    let downstreams = [
        (
            CONVERSATION_ADMIN_SERVICE,
            "conversation",
            grpc.conversation_service_url,
            grpc.conversation_static_fallback,
        ),
        (
            STORAGE_ADMIN_SERVICE,
            "storage-reader",
            grpc.storage_reader_service_url,
            grpc.storage_reader_static_fallback,
        ),
        (
            MEDIA_ADMIN_SERVICE,
            "media",
            grpc.media_service_url,
            grpc.media_static_fallback,
        ),
        (
            PUSH_ADMIN_SERVICE,
            "push-proxy",
            grpc.push_proxy_service_url,
            grpc.push_proxy_static_fallback,
        ),
        (
            ONLINE_ADMIN_SERVICE,
            "signaling-online",
            grpc.online_service_url,
            grpc.online_static_fallback,
        ),
    ];
    let mut upstreams = HashMap::from([
        (PACKAGE_SERVICE.to_owned(), channel.clone()),
        (PLUGIN_INVOCATION_ADMIN_SERVICE.to_owned(), channel.clone()),
        (CAPABILITY_ADMIN_SERVICE.to_owned(), channel.clone()),
        (HOOK_MANAGEMENT_SERVICE.to_owned(), channel.clone()),
        (REGISTRY_ADMIN_SERVICE.to_owned(), channel),
    ]);
    let request_timeout_secs = service
        .grpc
        .request_timeout_secs
        .unwrap_or_else(|| GatewayScope::Admin.default_request_timeout_secs());
    let mut inspected = vec![GatewayUpstream {
        name: "capability".to_owned(),
        route: downstream.service_url,
        static_fallback: Some(downstream.static_fallback),
        connect_timeout_secs: service.grpc.connect_timeout_secs,
        request_timeout_secs,
    }];
    for (rpc_service, name, route, fallback) in downstreams {
        let configured = if registry.static_mode() {
            &fallback
        } else {
            &route
        };
        let channel = channels.resolve(configured).await.map_err(invalid_config)?;
        if rpc_service == MEDIA_ADMIN_SERVICE {
            upstreams.insert(MEDIA_INVENTORY_ADMIN_SERVICE.to_owned(), channel.clone());
        }
        upstreams.insert(rpc_service.to_owned(), channel);
        inspected.push(GatewayUpstream {
            name: name.to_owned(),
            route,
            static_fallback: Some(fallback),
            connect_timeout_secs: service.grpc.connect_timeout_secs,
            request_timeout_secs,
        });
    }
    Ok((upstreams, inspected))
}

fn management_budgets() -> Result<HashMap<String, Budget>> {
    [
        ("package_uploads", 8, 16, 16),
        ("plugin_admin", 64, 128, 64),
        ("inspection", 8, 16, 16),
        ("management_reads", 64, 128, 64),
        ("management_commands", 16, 32, 32),
    ]
    .into_iter()
    .map(|(name, max_in_flight, requests_per_second, burst)| {
        Budget::new(
            name,
            BudgetConfig {
                max_in_flight,
                requests_per_second,
                burst,
                failure_threshold: 5,
                open_for: Duration::from_secs(2),
            },
        )
        .map(|budget| (name.to_owned(), budget))
        .map_err(|error| invalid_config(error.to_string()))
    })
    .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::{Body, to_bytes};
    use ed25519_dalek::{
        SigningKey,
        pkcs8::{EncodePrivateKey, EncodePublicKey},
    };
    use flare_im_core_protocol_grpc::capability::{
        PluginAdminAnswer, PluginAdminCall, PluginPackageReference, PluginPackageUpload,
        PluginPackageVersion, RegisterPluginPackageRequest,
        plugin_invocation_admin_service_server::{
            PluginInvocationAdminService, PluginInvocationAdminServiceServer,
        },
        plugin_package_admin_service_server::{
            PluginPackageAdminService, PluginPackageAdminServiceServer,
        },
    };
    use flare_im_core_service_kit::discovery::ConsulAgent;
    use flare_im_server_runtime::{SignedActorType, SignedContextIdentity};
    use flare_im_server_runtime::config::{ConfigArgs, ConfigTree};
    use flare_im_server_runtime::gateway::errors::GatewayError;
    use tonic::{Request, Response, Status};
    use tower::ServiceExt;

    const UPLOADS: &str = "/api/v1/admin/deployment/plugin-registry/uploads";
    const VERSIONS: &str = "/api/v1/admin/deployment/plugin-registry/versions";
    const PERMISSION: &str = "core:plugins:deployment:write";
    const PLUGIN_QUERY: &str = "/api/v1/admin/plugin-admin/example.poll/read/query";

    struct PackageService;

    struct PluginService(flare_im_server_runtime::SignedContextVerifier);

    #[tonic::async_trait]
    impl PluginInvocationAdminService for PluginService {
        async fn query(
            &self,
            request: Request<PluginAdminCall>,
        ) -> std::result::Result<Response<PluginAdminAnswer>, Status> {
            let assertion = request
                .metadata()
                .get("x-flare-ctx")
                .unwrap()
                .to_str()
                .unwrap();
            let claims = self.0.verify(assertion).unwrap();
            assert_eq!(claims.kid, kid::ADMIN_GATEWAY);
            assert_eq!(
                claims.permission.as_deref(),
                Some("plugin:example.poll:read")
            );
            assert_eq!(claims.request_id, "plugin-request");
            assert_eq!(
                request.metadata().get("x-flare-staff-reauth").unwrap(),
                "head.payload.signature"
            );
            let input = request.into_inner();
            assert_eq!(
                (input.plugin_id.as_str(), input.permission.as_str()),
                ("example.poll", "read")
            );
            assert_eq!(
                input.input.as_ref().unwrap().utf8,
                br#"{"count":9007199254740993}"#
            );
            Ok(Response::new(PluginAdminAnswer {
                app_id: claims.app_id,
                plugin_id: input.plugin_id,
                operation: input.operation,
                request_id: claims.request_id,
                success: Some(false),
                data: input.input,
                ..Default::default()
            }))
        }

        async fn dispatch(
            &self,
            _: Request<PluginAdminCall>,
        ) -> std::result::Result<Response<PluginAdminAnswer>, Status> {
            Err(Status::unimplemented("fixture only serves query"))
        }
    }

    #[tonic::async_trait]
    impl PluginPackageAdminService for PackageService {
        async fn prepare_upload(
            &self,
            request: Request<PluginPackageReference>,
        ) -> std::result::Result<Response<PluginPackageUpload>, Status> {
            if !request.metadata().contains_key("x-flare-ctx") {
                return Err(Status::unauthenticated("missing signed downstream context"));
            }
            let reference = request.into_inner();
            assert_eq!(reference.sha256, "a".repeat(64));
            assert_eq!(reference.size_bytes, 3);
            Err(GatewayError::rpc_configuration_unavailable(
                "CORE_PLUGIN_PACKAGE_REGISTRATION_UNAVAILABLE",
                "registration disabled",
            ))
        }
        async fn verify_package(
            &self,
            _: Request<PluginPackageReference>,
        ) -> std::result::Result<Response<PluginPackageVersion>, Status> {
            Err(Status::unimplemented(
                "fixture only serves upload preparation",
            ))
        }
        async fn register_package(
            &self,
            _: Request<RegisterPluginPackageRequest>,
        ) -> std::result::Result<Response<PluginPackageVersion>, Status> {
            Err(Status::unimplemented(
                "fixture only serves upload preparation",
            ))
        }
    }

    #[tokio::test]
    async fn descriptor_mount_authenticates_the_actual_package_route_and_reports_registration_disabled()
     {
        let listening = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listening.local_addr().unwrap();
        let key = SigningKey::from_bytes(&[51; 32]);
        let public = key
            .verifying_key()
            .to_public_key_pem(Default::default())
            .unwrap();
        let verifier =
            flare_im_server_runtime::SignedContextVerifier::from_public_key(&public).unwrap();
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(PluginPackageAdminServiceServer::new(PackageService))
                .add_service(PluginInvocationAdminServiceServer::new(PluginService(
                    verifier,
                )))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listening))
                .await
                .unwrap();
        });
        let private = key.to_pkcs8_pem(Default::default()).unwrap();
        let plugin_key = SigningKey::from_bytes(&[52; 32]);
        let plugin_public = plugin_key
            .verifying_key()
            .to_public_key_pem(Default::default())
            .unwrap();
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
rpc_signing_key = "env:PRIVATE_KEY"
[[services.admin_gateway.issuers]]
kid = "test"
public_key = "env:PUBLIC_KEY"
permission_prefixes = ["core:plugins:", "core:gateway:"]
apps = ["*"]
deployment_scope = true
[[services.admin_gateway.issuers]]
kid = "plugin-staff"
public_key = "env:PLUGIN_PUBLIC_KEY"
permission_prefixes = ["plugin:"]
apps = ["acme"]
deployment_scope = false
"#
        );
        let dir = std::env::temp_dir().join(format!("package-admin-{}", address.port()));
        std::fs::create_dir(&dir).unwrap();
        let file = dir.join("gateway.toml");
        std::fs::write(&file, config).unwrap();
        let tree = ConfigTree::from_sources(
            &flare_im_core_service_kit::config::PRODUCT,
            &ConfigArgs {
                config: vec![file],
                ..Default::default()
            },
            [
                ("PRIVATE_KEY".to_owned(), private.to_string()),
                ("PUBLIC_KEY".to_owned(), public),
                ("PLUGIN_PUBLIC_KEY".to_owned(), plugin_public),
            ],
        )
        .unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
        let service = tree.service().unwrap();
        let registry = &tree.runtime().registry;
        let channels = GrpcChannelResolver::new(ConsulAgent::new(), registry);
        let app = router(&service, registry, &channels, address)
            .await
            .unwrap();
        verify_readiness_probe(app.clone()).await;
        let issuer = SignedContextSigner::from_private_key(&private)
            .unwrap()
            .with_kid("test")
            .unwrap()
            .with_scope(CORE_MANAGEMENT_HTTP_AUDIENCE, CORE_MANAGEMENT_HTTP_PURPOSE)
            .unwrap();
        let identity = SignedContextIdentity::new(SignedActorType::Staff, "staff", "", "request")
            .with_staff_grant(None, Some(PERMISSION.into()), 1);
        let ask = |token: &str| {
            axum::http::Request::post(UPLOADS)
                .header("x-flare-ctx", token)
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({"sha256": "a".repeat(64), "size_bytes": 3}).to_string(),
                ))
                .unwrap()
        };

        let replay = issuer.sign_http(&identity, "POST", VERSIONS).unwrap();
        assert_eq!(
            app.clone()
                .oneshot(ask(&replay))
                .await
                .unwrap()
                .status()
                .as_u16(),
            401
        );

        let signed = issuer.sign_http(&identity, "POST", UPLOADS).unwrap();
        for _ in 0..6 {
            let response = app.clone().oneshot(ask(&signed)).await.unwrap();
            assert_eq!(response.status().as_u16(), 503);
            let body = to_bytes(response.into_body(), 4096).await.unwrap();
            let data: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(
                data["reason"],
                "CORE_PLUGIN_PACKAGE_REGISTRATION_UNAVAILABLE"
            );
        }
        verify_inspection(&app, &issuer).await;
        let plugin_signer = SignedContextSigner::from_private_key(
            &plugin_key.to_pkcs8_pem(Default::default()).unwrap(),
        )
        .unwrap()
        .with_kid("plugin-staff")
        .unwrap()
        .with_scope(CORE_MANAGEMENT_HTTP_AUDIENCE, CORE_MANAGEMENT_HTTP_PURPOSE)
        .unwrap();
        let plugin_call = |app: &str, permission: &str, method: &str| {
            let staff =
                SignedContextIdentity::new(SignedActorType::Staff, "staff", app, "plugin-request")
                    .with_staff_grant(None, Some(permission.into()), 1);
            plugin_signer
                .sign_http(&staff, method, PLUGIN_QUERY)
                .unwrap()
        };
        for (app_id, code, method, expected) in [
            ("acme", "plugin:example.poll:read", "POST", 200),
            ("other", "plugin:example.poll:read", "POST", 403),
            ("acme", "plugin:example.poll:edit", "POST", 403),
            ("acme", "plugin:other.poll:read", "POST", 403),
            ("acme", "plugin:example.poll:read", "GET", 401),
        ] {
            let response = app.clone().oneshot(axum::http::Request::post(PLUGIN_QUERY)
                .header("x-flare-ctx", plugin_call(app_id, code, method))
                .header("x-flare-staff-reauth", "head.payload.signature")
                .body(Body::from(r#"{"operation":"example.poll.list","input":{"count":9007199254740993}}"#)).unwrap())
                .await.unwrap();
            assert_eq!(
                response.status().as_u16(),
                expected,
                "{app_id} {code} {method}"
            );
            if expected == 200 {
                let body = to_bytes(response.into_body(), 4096).await.unwrap();
                let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(body["data"]["success"], false);
                assert_eq!(
                    body["data"]["data"]["count"].as_u64(),
                    Some(9007199254740993)
                );
            }
        }
        let deployment = plugin_signer.sign_http(&identity, "POST", UPLOADS).unwrap();
        assert_eq!(
            app.oneshot(ask(&deployment))
                .await
                .unwrap()
                .status()
                .as_u16(),
            403
        );
    }

    async fn verify_readiness_probe(app: Router) {
        use flare_im_core_service_kit::{gateway::serve_http, health::Readiness};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let readiness = Arc::new(Readiness::default());
        let (stop, shutdown) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(serve_http(listener, app, readiness.clone(), shutdown));

        let probe = |path| async move {
            let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
            stream
                .write_all(
                    format!("GET {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n",)
                        .as_bytes(),
                )
                .await
                .unwrap();
            let mut response = String::new();
            stream.read_to_string(&mut response).await.unwrap();
            response
        };
        assert!(probe("/readyz").await.starts_with("HTTP/1.1 200 "));
        readiness.mark_draining();
        assert!(probe("/readyz").await.starts_with("HTTP/1.1 503 "));
        assert!(probe("/health").await.starts_with("HTTP/1.1 200 "));
        stop.send(()).unwrap();
        server.await.unwrap().unwrap();
    }

    async fn verify_inspection(app: &Router, issuer: &SignedContextSigner) {
        let identity =
            SignedContextIdentity::new(SignedActorType::Staff, "operator", "acme", "req-inspect")
                .with_staff_grant(Some("tenant".into()), Some("core:gateway:read".into()), 1);
        let routes = management_routes().unwrap();
        let paths: Vec<_> = routes
            .bindings()
            .iter()
            .filter(|route| route.rpc.parent_service().full_name() == INSPECT_SERVICE)
            .collect();
        assert_eq!(paths.len(), 6);
        for route in paths {
            let token = issuer
                .sign_http(&identity, route.method.as_str(), &route.path)
                .unwrap();
            let request = |token: Option<&str>| {
                let mut req = axum::http::Request::get(&route.path).header("x-app-id", "injected");
                if let Some(token) = token {
                    req = req.header("x-flare-ctx", token);
                }
                req.body(Body::empty()).unwrap()
            };
            assert_eq!(
                app.clone()
                    .oneshot(request(None))
                    .await
                    .unwrap()
                    .status()
                    .as_u16(),
                401
            );
            if route.rpc.name() == "CheckAuth" {
                let other_target = issuer.sign_http(&identity, "POST", &route.path).unwrap();
                assert_eq!(
                    app.clone()
                        .oneshot(request(Some(&other_target)))
                        .await
                        .unwrap()
                        .status()
                        .as_u16(),
                    401
                );
            }
            let response = app.clone().oneshot(request(Some(&token))).await.unwrap();
            assert_eq!(response.status().as_u16(), 200, "{}", route.path);
            let body = to_bytes(response.into_body(), 16 * 1024).await.unwrap();
            let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["code"], 0);
            if route.rpc.name() == "CheckAuth" {
                assert_eq!(body["data"]["app_id"], "acme");
                assert_eq!(body["data"]["request_id"], "req-inspect");
            }
            if route.rpc.name() == "GetConfig" {
                assert_eq!(body["data"]["auth"]["issuer_count"], 2);
                assert_eq!(body["data"]["grpc"]["upstreams"][0]["name"], "capability");
                assert!(
                    body["data"]["grpc"]["upstreams"][0]
                        .get("static_fallback")
                        .is_none()
                );
            }
        }
    }
}
