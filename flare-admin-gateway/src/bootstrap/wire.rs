use std::{collections::HashMap, sync::Arc, time::Duration};

use axum::Router;
use flare_grpc_proto::{
    CORE_MANAGEMENT_HTTP_AUDIENCE, CORE_MANAGEMENT_HTTP_PURPOSE, FILE_DESCRIPTOR_SET,
    flare::gateway::v1::route::Audience,
};
use flare_im_core_service_kit::{
    discovery::{GrpcChannelResolver, RegistryView},
    gateway::capability_downstream,
};
use flare_im_server_runtime::{
    SignedContextSigner,
    auth::kid,
    error::{ErrorBuilder, ErrorCode, Result},
};
use flare_im_server_runtime_config::Registry;
use flare_im_server_runtime_gateway::{
    AudienceConfig, Gateway,
    admission::{Budget, BudgetConfig},
    auth::{Issuer, SignedStaffProvider},
    routes::{Routes, descriptor_digest},
};

use super::config::AdminGatewaySection;

pub(super) const PACKAGE_SERVICE: &str = "flare.capability.v1.PluginPackageAdminService";

fn invalid_config(message: impl Into<String>) -> flare_im_server_runtime::error::FlareError {
    ErrorBuilder::new(ErrorCode::ConfigurationError, message.into()).build_error()
}

pub(super) async fn router(
    service: &AdminGatewaySection,
    registry: &Registry,
    channels: &GrpcChannelResolver,
) -> Result<Option<Router>> {
    let auth = if service.issuers.is_empty() {
        return Ok(None);
    } else {
        SignedStaffProvider::new(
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
        .map_err(|error| invalid_config(format!("invalid admin issuer registry: {error}")))?
    };
    let private_key = service
        .rpc_signing_key
        .as_ref()
        .ok_or_else(|| invalid_config("admin gateway rpc_signing_key is required"))?;
    let signer = SignedContextSigner::from_private_key(private_key.expose())
        .and_then(|signer| signer.with_kid(kid::ADMIN_GATEWAY))
        .map_err(|_| invalid_config("invalid admin gateway rpc_signing_key"))?;
    let catalog = Routes::load(FILE_DESCRIPTOR_SET, descriptor_digest(FILE_DESCRIPTOR_SET))
        .map_err(|error| invalid_config(error.to_string()))?
        .for_services(&[PACKAGE_SERVICE]);
    let budget = Budget::new(
        "package_uploads",
        BudgetConfig {
            max_in_flight: 8,
            requests_per_second: 16,
            burst: 16,
            failure_threshold: 5,
            open_for: Duration::from_secs(2),
        },
    )
    .map_err(|error| invalid_config(error.to_string()))?;

    let downstream = capability_downstream(registry);
    let authority = if registry.static_mode() {
        &downstream.static_fallback
    } else {
        &downstream.service_url
    };
    let channel = channels.resolve(authority).await.map_err(invalid_config)?;
    let gateway = Gateway::new(
        catalog,
        HashMap::from([(
            Audience::Staff,
            AudienceConfig {
                auth: Arc::new(auth),
                signer,
                upstreams: HashMap::from([(PACKAGE_SERVICE.to_owned(), channel)]),
                budgets: HashMap::from([("package_uploads".to_owned(), budget)]),
            },
        )]),
        vec![],
    )
    .map_err(|error| invalid_config(error.to_string()))?;
    Ok(Some(gateway.router()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::{Body, to_bytes};
    use ed25519_dalek::{
        SigningKey,
        pkcs8::{EncodePrivateKey, EncodePublicKey},
    };
    use flare_grpc_proto::capability::{
        PluginPackageReference, PluginPackageUpload, PluginPackageVersion,
        RegisterPluginPackageRequest,
        plugin_package_admin_service_server::{
            PluginPackageAdminService, PluginPackageAdminServiceServer,
        },
    };
    use flare_im_core_service_kit::discovery::ConsulAgent;
    use flare_im_server_runtime::{SignedActorType, SignedContextIdentity};
    use flare_im_server_runtime_config::{ConfigArgs, ConfigTree};
    use flare_im_server_runtime_gateway::errors::GatewayError;
    use tonic::{Request, Response, Status};
    use tower::ServiceExt;

    const UPLOADS: &str = "/api/v1/admin/deployment/plugin-registry/uploads";
    const VERSIONS: &str = "/api/v1/admin/deployment/plugin-registry/versions";
    const PERMISSION: &str = "core:plugins:deployment:write";

    struct PackageService;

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
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(PluginPackageAdminServiceServer::new(PackageService))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listening))
                .await
                .unwrap();
        });
        let key = SigningKey::from_bytes(&[51; 32]);
        let public = key
            .verifying_key()
            .to_public_key_pem(Default::default())
            .unwrap();
        let private = key.to_pkcs8_pem(Default::default()).unwrap();
        let config = format!(
            r#"
[registry]
mode = "static"
[registry.static.core]
capability = "http://{address}"
[services.admin_gateway]
ctx_public_key = "env:PUBLIC_KEY"
rpc_signing_key = "env:PRIVATE_KEY"
[[services.admin_gateway.issuers]]
kid = "test"
public_key = "env:PUBLIC_KEY"
permission_prefixes = ["core:plugins:"]
apps = ["*"]
deployment_scope = true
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
            ],
        )
        .unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
        let service = tree.service().unwrap();
        let registry = &tree.runtime().registry;
        let channels = GrpcChannelResolver::new(ConsulAgent::new(), registry);
        let app = Router::new()
            .nest(
                "/api/v1/admin",
                Router::new().route("/test", axum::routing::get(|| async {})),
            )
            .fallback_service(
                router(&service, registry, &channels)
                    .await
                    .unwrap()
                    .unwrap(),
            );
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
    }
}
