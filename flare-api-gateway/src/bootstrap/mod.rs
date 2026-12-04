pub mod config;
mod wire;

pub use wire::public_routes;

use std::{net::SocketAddr, sync::Arc, time::Duration};

use flare_im_core_service_kit::{
    ImServiceRuntimePlan, discovery::ConsulAgent, service_names::API_GATEWAY,
};
use flare_im_server_runtime::error::{FlareError, Result};
use flare_im_server_runtime_config::ConfigTree;
use flare_im_server_runtime_lifecycle::ServiceRuntime;
use tokio::net::TcpListener;
use tower_http::{cors::CorsLayer, trace::TraceLayer};
use tracing::info;

use self::config::{ApiGatewayConfig, ApiGatewaySection};

const READINESS_DRAIN_GRACE: Duration = Duration::from_secs(2);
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
    let (router, credentials) =
        wire::router(service, &registry, &consul, tokens, usage.recorder()).await?;
    let app = router
        .layer(flare_im_core_service_kit::metrics::HttpMetricsLayer::new(
            API_GATEWAY,
        ))
        .layer(TraceLayer::new_for_http())
        .layer(CorsLayer::permissive());
    let mut runtime = build_runtime(&plan, app, usage)
        .add_spawn_with_shutdown("application-token-material", move |shutdown| {
            supervise_watch(watch, shutdown)
        });
    if let Some((source, updater)) = credentials {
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
    usage: flare_im_core_usage::UsageReporter,
) -> ServiceRuntime {
    // 就绪探针：上面的下游客户端、令牌与应用投影都已装配好，监听建立后即就绪；
    // `health_targets` 声明的依赖不可达时不就绪。
    let readiness = Arc::new(flare_im_core_service_kit::health::Readiness::new(
        flare_im_core_service_kit::health::dependency_checks(&plan.health_targets),
    ));
    let app = app.merge(flare_im_core_service_kit::health::readyz_router(
        readiness.clone(),
    ));
    let address = plan.address;

    let runtime = flare_im_core_service_kit::health::attach_runtime_health_checks(
        ServiceRuntime::new(&plan.service_name)
            .with_address(address)
            .with_config(
                flare_im_server_runtime_lifecycle::RuntimeConfig::default()
                    .with_shutdown_timeout(SHUTDOWN_TIMEOUT),
            )
            .with_health_failure_action(
                flare_im_server_runtime_lifecycle::HealthFailureAction::GracefulShutdown,
            )
            .add_spawn_with_shutdown("gateway-http", move |shutdown_rx| async move {
                let listener = TcpListener::bind(address).await?;
                info!(address = %address, "✅ Gateway HTTP service is listening");
                readiness.mark_ready();

                axum::serve(
                    listener,
                    app.into_make_service_with_connect_info::<SocketAddr>(),
                )
                .with_graceful_shutdown(async move {
                    let _ = shutdown_rx.await;
                    // 先转 503 并继续接一会儿请求，让负载均衡的探测看到「不就绪」后摘流量，
                    // 再停止接受新连接。
                    readiness.mark_draining();
                    tokio::time::sleep(READINESS_DRAIN_GRACE).await;
                })
                .await
                .map_err(|e| e.into())
            })
            .add_spawn_with_shutdown("api-gateway-usage", move |shutdown_rx| {
                usage.run(shutdown_rx)
            }),
        &plan.health_targets,
    );
    flare_im_core_service_kit::metrics::attach_metrics_endpoint(
        runtime,
        &plan.service_name,
        plan.metrics.clone(),
    )
}
