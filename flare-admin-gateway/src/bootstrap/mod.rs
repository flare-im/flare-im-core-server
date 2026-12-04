pub mod config;
mod wire;
pub(crate) use wire::management_routes;

use axum::extract::DefaultBodyLimit;
use flare_im_core_service_kit::{
    ImServiceRuntimePlan,
    clients::{AdminGrpcClients, CapabilityAdminClientWrapper, DownstreamGrpcResolver},
    gateway::{GatewayScope, GatewaySettings, RateLimitConfig, capability_downstream},
    service_names::ADMIN_GATEWAY,
    staff_context::admin_staff_verifier_from_sources,
};
use flare_im_server_runtime::auth::AuthProviderConfig;
use flare_im_server_runtime::error::Result;
use flare_im_server_runtime_config::{Registry, Secret};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tower::ServiceBuilder;
use tower_http::{cors::CorsLayer, trace::TraceLayer};
use tracing::{info, warn};

use self::config::{AdminGatewayConfig, AdminGatewaySection};
use crate::interface::http::{AdminCapabilityDownstream, create_admin_router};

/// 进程入口：读配置（`services.admin_gateway`）、初始化日志并启动网关。
pub async fn run() -> Result<()> {
    let startup = flare_im_core_service_kit::config::start(AdminGatewayConfig::load);
    let _tracing = startup.tracing;
    serve(&startup.tree, startup.config).await
}

async fn serve(
    tree: &flare_im_server_runtime_config::ConfigTree,
    config: AdminGatewayConfig,
) -> Result<()> {
    let service = &config.service;
    let registry = Arc::new(config.runtime.registry.clone());
    let plan = ImServiceRuntimePlan::for_service::<AdminGatewaySection>(
        tree,
        service.listen,
        service.metrics.as_ref(),
    );
    let address = plan.address;
    info!(address = %address, "Admin Gateway HTTP listen address resolved");
    let settings = GatewaySettings::new(
        GatewayScope::Admin,
        address,
        service.max_body_size,
        service.grpc.downstream(GatewayScope::Admin, &*registry),
        AuthProviderConfig::default(),
        RateLimitConfig::not_applied(),
    );

    // The Staff context the staff gateway signs is the only identity on
    // the admin surface: the Cell key set is required, with Staff pinned to `kid=gateway`.
    let staff_verifier = Arc::new(admin_staff_verifier_from_sources(
        "admin-gateway",
        service.ctx_public_keys.as_ref().map(Secret::expose),
        service.ctx_public_key.as_ref().map(Secret::expose),
    )?);
    info!(
        kids = ?staff_verifier.key_set().kids(),
        single_key = staff_verifier.key_set().is_single_key(),
        "Admin Gateway staff context verifier initialized"
    );

    // Only the downstreams the admin surface uses; Message Ingest and the Orchestrator are
    // never dialed. Every call is bounded by grpc.request_timeout_secs.
    info!(
        request_timeout_secs = settings.grpc.request_timeout_secs,
        "Connecting Admin Gateway to downstream gRPC services..."
    );
    let request_timeout = Duration::from_secs(settings.grpc.request_timeout_secs);
    // 进程级 gRPC 通道解析器：固定下游与可选的 Capability 下游共用。
    let consul = flare_im_core_service_kit::discovery::ConsulAgent::new();
    let channels = Arc::new(
        flare_im_core_service_kit::discovery::GrpcChannelResolver::new(consul.clone(), &*registry),
    );
    let clients = Arc::new(
        AdminGrpcClients::connect(
            registry.clone(),
            &settings.grpc,
            Arc::clone(&channels),
            Some(request_timeout),
        )
        .await?,
    );
    info!("Admin Gateway gRPC clients initialized");

    // 应用运行时、能力目录与开关、插件、Hook 治理只经这条可选下游；关掉时对应路由回 503，
    // 其余管理接口不受影响。
    let capability = connect_capability(service, &registry, &settings, Arc::clone(&channels)).await?;
    let generated_routes = wire::router(service, &registry, &channels).await?;

    let ops = ops_probe(tree, staff_verifier.clone())?;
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

    let app = match generated_routes {
        Some(generated) => app.fallback_service(generated),
        None => app,
    };

    let runtime = plan.service_runtime().add_spawn_with_shutdown(
        "admin-gateway-http",
        move |shutdown_rx| async move {
            let listener = TcpListener::bind(address).await?;
            info!(address = %address, "Admin Gateway HTTP service is listening");

            axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = shutdown_rx.await;
                })
                .await
                .map_err(|e| e.into())
        },
    );

    Ok(runtime
        .run_with_registration(|addr| {
            Box::pin(async move {
                flare_im_core_service_kit::discovery::register_runtime_service(
                    &consul,
                    &*registry,
                    &plan.service_name,
                    addr,
                    None,
                )
                .await
            })
        })
        .await?)
}

/// 应用运行时、能力目录与开关、插件、Hook 治理只经这条可选下游；`capability = false` 即关闭。
/// The read-only ops probe: `observability.ops_read_token` enables it; it reports the context
/// key set the staff verifier holds.
fn ops_probe(
    tree: &flare_im_server_runtime_config::ConfigTree,
    verifier: Arc<flare_im_server_runtime::SignedContextVerifier>,
) -> Result<Option<flare_im_server_runtime::flare_im_server_runtime_infra::ops::RuntimeProbe>> {
    use flare_im_server_runtime::flare_im_server_runtime_infra::ops::{LoadedKeys, RuntimeProbe};
    let token = tree.runtime().observability.ops_read_token.as_ref();
    Ok(RuntimeProbe::configured(
        "core-admin",
        token.map(|t| t.expose()),
        move || {
            Some(std::collections::BTreeMap::from([(
                "context".into(),
                LoadedKeys::context(verifier.key_set()),
            )]))
        },
    )?)
}

async fn connect_capability(
    service: &AdminGatewaySection,
    registry: &Arc<Registry>,
    settings: &GatewaySettings,
    channels: Arc<flare_im_core_service_kit::discovery::GrpcChannelResolver>,
) -> Result<Option<AdminCapabilityDownstream>> {
    if !service.capability {
        warn!("capability downstream disabled; admin capability routes answer 503");
        return Ok(None);
    }
    let config = capability_downstream(&**registry);
    info!(
        capability_service_url = %config.service_url,
        "Using capability downstream for admin app runtime, switches, plugins and hooks"
    );
    let resolver = DownstreamGrpcResolver::new(registry.clone(), settings.grpc.clone(), channels);
    let client = CapabilityAdminClientWrapper::connect(&resolver, &config).await?;
    Ok(Some(AdminCapabilityDownstream { config, client }))
}
