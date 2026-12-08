pub mod config;
mod wire;

pub use wire::public_routes;

use std::{sync::Arc, time::Duration};

use flare_im_core_service_kit::{
    ImServiceRuntimePlan,
    discovery::ConsulAgent,
    gateway::serve_http,
    health::{Readiness, dependency_checks},
    service_names::API_GATEWAY,
};
use flare_im_server_runtime::config::ConfigTree;
use flare_im_server_runtime::error::{FlareError, Result};
use flare_im_server_runtime::lifecycle::ServiceRuntime;
use tokio::net::TcpListener;
use tower_http::{cors::CorsLayer, trace::TraceLayer};
use tracing::info;

use self::config::{ApiGatewayConfig, ApiGatewaySection};

const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(7);

pub async fn run() -> Result<()> {
    let startup = flare_im_core_service_kit::config::start(ApiGatewayConfig::load);
    let _tracing = startup.tracing;
    serve(&startup.tree, startup.config).await
}

async fn serve(tree: &ConfigTree, config: ApiGatewayConfig) -> Result<()> {
    let service = &config.service;
    let registry = config.runtime.registry.clone();
    let plan = ImServiceRuntimePlan::for_service::<ApiGatewaySection>(
        tree,
        service.listen,
        service.metrics.as_ref(),
    )
    .with_health_targets(service.health_targets.clone());
    let consul = ConsulAgent::new();
    let usage = flare_im_core_usage::UsageReporter::from_config(
        API_GATEWAY,
        config.usage_url.as_deref(),
        service.usage_window_secs,
    )
    .await?;
    let (tokens, watch) = service
        .application_tokens
        .subscribe(&registry, &consul, API_GATEWAY)
        .await?;
    tokens
        .register_age_metric(&flare_im_core_service_kit::metrics::REGISTRY)
        .map_err(|error| FlareError::system(error.to_string()))?;
    let mut checks = dependency_checks(&plan.health_targets);
    checks.push(tokens.readiness_check());
    let (router, credentials) =
        wire::router(service, &registry, &consul, tokens, usage.recorder()).await?;
    let app = router
        .layer(flare_im_core_service_kit::metrics::HttpMetricsLayer::new(
            API_GATEWAY,
        ))
        .layer(TraceLayer::new_for_http())
        .layer(CorsLayer::permissive());
    if let Some((_, _, check)) = &credentials {
        checks.push(check.clone());
    }
    let readiness = Arc::new(Readiness::new(checks));
    let mut runtime = build_runtime(&plan, app, readiness, usage)
        .add_spawn_with_shutdown("application-token-material", move |shutdown| {
            supervise_watch(watch, shutdown)
        });
    if let Some((source, updater, _)) = credentials {
        runtime = runtime.add_spawn_with_shutdown("api-key-material", move |shutdown| {
            supervise_watch(updater.run(source), shutdown)
        });
    }
    Ok(runtime
        .run_with_registration(|addr| {
            Box::pin(async move {
                flare_im_core_service_kit::discovery::register_runtime_service(
                    &consul,
                    &registry,
                    &plan.service_name,
                    addr,
                    None,
                )
                .await
            })
        })
        .await?)
}

async fn supervise_watch(
    task: impl Future<Output = ()>,
    shutdown: tokio::sync::oneshot::Receiver<()>,
) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tokio::select! {
        _ = shutdown => Ok(()),
        _ = task => Err(std::io::Error::other("authentication material Watch exited").into()),
    }
}

/// 运行时：HTTP 监听（带就绪探针与停机排空）、用量 flush 循环、健康检查与指标端点。
fn build_runtime(
    plan: &ImServiceRuntimePlan,
    app: axum::Router,
    readiness: Arc<Readiness>,
    usage: flare_im_core_usage::UsageReporter,
) -> ServiceRuntime {
    let address = plan.address;
    plan.service_runtime()
        .with_config(
            flare_im_server_runtime::lifecycle::RuntimeConfig::default()
                .with_shutdown_timeout(SHUTDOWN_TIMEOUT),
        )
        .add_spawn_with_shutdown("gateway-http", move |shutdown| async move {
            let listener = TcpListener::bind(address).await?;
            info!(%address, "Gateway HTTP service is listening");
            serve_http(listener, app, readiness, shutdown)
                .await
                .map_err(Into::into)
        })
        .add_spawn_with_shutdown("api-gateway-usage", move |shutdown| usage.run(shutdown))
}
