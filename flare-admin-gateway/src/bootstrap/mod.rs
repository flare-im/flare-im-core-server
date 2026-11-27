use axum::extract::DefaultBodyLimit;
use flare_im_core_service_kit::{
    AdminGatewayServiceConfig, FlareAppConfig,
    clients::{AdminGrpcClients, CapabilityAdminClientWrapper, DownstreamGrpcResolver},
    gateway::{GatewayEnvScope, GatewaySettings, capability_downstream_from_env},
    service_names::ADMIN_GATEWAY,
    staff_context::admin_staff_verifier_from_env,
};
use flare_im_server_runtime::error::{AnyhowContext, Result};
use flare_im_server_runtime_lifecycle::ServiceRuntime;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tower::ServiceBuilder;
use tower_http::{cors::CorsLayer, trace::TraceLayer};
use tracing::{info, warn};

use crate::interface::http::{AdminCapabilityDownstream, create_admin_router};

/// 进程入口：读配置、初始化日志并启动网关。
pub async fn run() -> Result<()> {
    ApplicationBootstrap::run().await
}

pub struct ApplicationBootstrap;

impl ApplicationBootstrap {
    pub async fn run() -> Result<()> {
        let app_config = flare_im_core_service_kit::load_config(Some("config"));
        let _tracing = flare_im_core_service_kit::tracing::init_tracing_from_config(Some(
            app_config.logging(),
        ))?;

        let settings = GatewaySettings::from_env_for(GatewayEnvScope::Admin)?;
        let admin_config = app_config.admin_gateway_service();
        let address = listen_address(app_config, &admin_config)?;
        info!(address = %address, "Admin Gateway HTTP listen address resolved");

        // The Staff context the business gateway admin partition signs is the only identity on
        // the admin surface: the Cell key set is required, with Staff pinned to `kid=gateway`.
        let staff_verifier = Arc::new(admin_staff_verifier_from_env("admin-gateway")?);
        info!(
            kids = ?staff_verifier.key_set().kids(),
            single_key = staff_verifier.key_set().is_single_key(),
            "Admin Gateway staff context verifier initialized"
        );

        // Only the downstreams the admin surface uses; Message Ingest and the Orchestrator are
        // never dialed. Every call is bounded by FLARE_CORE_ADMIN_GATEWAY_GRPC_REQUEST_TIMEOUT_SECS.
        info!("Connecting Admin Gateway to downstream gRPC services...");
        info!(
            storage_reader_service_url = %settings.grpc.storage_reader_service_url,
            conversation_service_url = %settings.grpc.conversation_service_url,
            online_service_url = %settings.grpc.online_service_url,
            media_service_url = %settings.grpc.media_service_url,
            push_proxy_service_url = %settings.grpc.push_proxy_service_url,
            request_timeout_secs = settings.grpc.request_timeout_secs,
            "Using downstream grpc endpoints for admin typed facade"
        );
        let request_timeout = Duration::from_secs(settings.grpc.request_timeout_secs);
        // 进程级 gRPC 通道解析器：固定下游与可选的 Capability 下游共用。
        let consul = flare_im_core_service_kit::discovery::ConsulAgent::new();
        let channels = Arc::new(
            flare_im_core_service_kit::discovery::GrpcChannelResolver::new(consul.clone()),
        );
        let clients = Arc::new(
            AdminGrpcClients::connect(
                Arc::new(app_config.clone()),
                &settings.grpc,
                Arc::clone(&channels),
                Some(request_timeout),
            )
            .await?,
        );
        info!("Admin Gateway gRPC clients initialized");

        // 租户运行时、能力目录与开关、插件、Hook 治理只经这条可选下游；URL 设为空串即关闭，
        // 对应路由回 503，其余管理接口不受影响。
        let capability = connect_capability(app_config, &settings, channels).await?;

        let observed_verifier = staff_verifier.clone();
        let ops =
            flare_im_server_runtime::flare_im_server_runtime_infra::ops::RuntimeProbe::from_env(
                flare_im_core_service_kit::env_registry::CORE_ENV,
                "core-admin",
                move || {
                    use flare_im_server_runtime::flare_im_server_runtime_infra::ops::LoadedKeys;
                    Some(std::collections::BTreeMap::from([(
                        "context".into(),
                        LoadedKeys::context(observed_verifier.key_set()),
                    )]))
                },
            )?;
        let app = create_admin_router(clients, capability)
            .layer(flare_im_core_service_kit::metrics::HttpMetricsLayer::new(
                ADMIN_GATEWAY,
            ))
            .layer(DefaultBodyLimit::max(settings.server.max_body_size))
            .layer(axum::Extension(settings.clone()))
            .layer(axum::Extension(staff_verifier))
            .layer(
                ServiceBuilder::new()
                    .layer(TraceLayer::new_for_http())
                    .layer(CorsLayer::permissive()),
            )
            .merge(flare_im_server_runtime::http::ops::router(ops));

        let runtime = flare_im_core_service_kit::health::attach_runtime_health_checks(
            ServiceRuntime::new(ADMIN_GATEWAY)
                .with_address(address)
                .with_health_failure_action(
                    flare_im_server_runtime_lifecycle::HealthFailureAction::GracefulShutdown,
                )
                .add_spawn_with_shutdown("admin-gateway-http", move |shutdown_rx| async move {
                    let listener = TcpListener::bind(address).await?;
                    info!(address = %address, "Admin Gateway HTTP service is listening");

                    axum::serve(listener, app)
                        .with_graceful_shutdown(async {
                            let _ = shutdown_rx.await;
                        })
                        .await
                        .map_err(|e| e.into())
                }),
            ADMIN_GATEWAY,
        );
        let metrics = flare_im_core_service_kit::metrics::MetricsEndpointConfig::from_section(
            ADMIN_GATEWAY,
            admin_config.runtime.metrics.as_ref(),
        )?;
        let runtime = flare_im_core_service_kit::metrics::attach_metrics_endpoint(
            runtime,
            ADMIN_GATEWAY,
            metrics,
        );

        Ok(runtime
            .run_with_registration(|addr| {
                Box::pin(async move {
                    flare_im_core_service_kit::discovery::register_runtime_service_only(
                        &consul,
                        ADMIN_GATEWAY,
                        addr,
                        None,
                    )
                    .await
                })
            })
            .await?)
    }
}

/// The configured listen address, overridden by `FLARE_CORE_ADMIN_GATEWAY_BIND_ADDRESS`.
fn listen_address(
    app_config: &FlareAppConfig,
    admin_config: &AdminGatewayServiceConfig,
) -> Result<SocketAddr> {
    let configured_address: SocketAddr =
        flare_im_core_service_kit::ServiceStartup::parse_server_addr(
            app_config,
            &admin_config.runtime,
            ADMIN_GATEWAY,
        )
        .context(
            "invalid admin-gateway listen address (check config/services/flare-admin-gateway.toml)",
        )?;
    match std::env::var("FLARE_CORE_ADMIN_GATEWAY_BIND_ADDRESS") {
        Ok(value) => Ok(value
            .parse::<SocketAddr>()
            .context("invalid FLARE_CORE_ADMIN_GATEWAY_BIND_ADDRESS")?),
        Err(std::env::VarError::NotPresent) => Ok(configured_address),
        Err(std::env::VarError::NotUnicode(_)) => {
            Err(flare_im_server_runtime::error::FlareError::system(
                "FLARE_CORE_ADMIN_GATEWAY_BIND_ADDRESS has invalid encoding",
            ))
        }
    }
}

/// 租户运行时、能力目录与开关、插件、Hook 治理只经这条可选下游；URL 设为空串即关闭。
async fn connect_capability(
    app_config: &FlareAppConfig,
    settings: &GatewaySettings,
    channels: Arc<flare_im_core_service_kit::discovery::GrpcChannelResolver>,
) -> Result<Option<AdminCapabilityDownstream>> {
    Ok(
        match capability_downstream_from_env(GatewayEnvScope::Admin)? {
            Some(config) => {
                info!(
                    capability_service_url = %config.service_url,
                    "Using capability downstream for admin tenant runtime, switches, plugins and hooks"
                );
                let resolver = DownstreamGrpcResolver::new(
                    Arc::new(app_config.clone()),
                    settings.grpc.clone(),
                    channels,
                );
                let client = CapabilityAdminClientWrapper::connect(&resolver, &config).await?;
                Some(AdminCapabilityDownstream { config, client })
            }
            None => {
                warn!("capability downstream disabled; admin capability routes answer 503");
                None
            }
        },
    )
}
