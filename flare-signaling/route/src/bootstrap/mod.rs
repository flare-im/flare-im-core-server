//! 服务模块 - 应用启动、依赖注入、服务注册
//!
//! 与 flare-storage 一致：wire 构建 ApplicationContext，bootstrap 提供 ApplicationBootstrap::run()。

pub mod config;
pub mod metrics;
pub mod wire;

pub use metrics::RouterMetrics;
pub use wire::ApplicationContext;

// 应用启动器 - 负责依赖注入和服务启动

use flare_im_server_runtime::error::Result;
use tracing::info;

use flare_im_core_contracts::service_names::SIGNALING_ROUTE;

/// 进程入口：初始化日志后启动服务。
pub async fn run() -> Result<()> {
    let _tracing = flare_im_core_service_kit::tracing::init_tracing_from_config(None)?;
    ApplicationBootstrap::run().await
}

/// 应用启动器
pub struct ApplicationBootstrap;

impl ApplicationBootstrap {
    /// 运行应用的主入口点
    pub async fn run() -> Result<()> {
        let app_config = flare_im_core_service_kit::load_app_config_from_env();
        let service_config = app_config.signaling_route_service();
        let runtime_plan = flare_im_core_service_kit::build_service_runtime_plan(
            app_config,
            &service_config.runtime,
            SIGNALING_ROUTE,
            "SIGNALING_ROUTE",
            50062,
        )?;
        info!(address = %runtime_plan.address, "Server address parsed successfully");

        let consul = flare_im_core_service_kit::discovery::ConsulAgent::new();

        let context = wire::initialize(app_config, &consul).await?;

        info!("ApplicationBootstrap created successfully");

        Self::run_with_context(consul, context, runtime_plan).await
    }

    /// 运行服务（带应用上下文）
    async fn run_with_context(
        consul: flare_im_core_service_kit::discovery::ConsulAgent,
        context: ApplicationContext,
        runtime_plan: flare_im_core_service_kit::ImServiceRuntimePlan,
    ) -> Result<()> {
        use flare_grpc_proto::signaling::router::router_upstream_service_server::RouterUpstreamServiceServer;
        use tonic::transport::Server;

        let address = runtime_plan.address;
        let service_name = runtime_plan.service_name.clone();
        let grpc_metrics =
            flare_im_core_service_kit::metrics::GrpcMetricsLayer::new(service_name.clone());
        let upstream_handler = context.upstream_handler;

        info!(
            address = %address,
            port = %address.port(),
            "Starting Router gRPC service (upstream only; downstream push lives in flare-push-worker)"
        );

        let address_clone = address;
        let runtime = runtime_plan.service_runtime().add_spawn_with_shutdown(
            "router-grpc",
            move |shutdown_rx| async move {
                use flare_im_server_runtime::middleware::ContextLayer;

                let upstream_service = ContextLayer::new()
                    .allow_missing()
                    .layer(RouterUpstreamServiceServer::new(upstream_handler));

                Server::builder()
                    .layer(grpc_metrics)
                    .add_service(upstream_service)
                    .serve_with_shutdown(address_clone, async {
                        let _ = shutdown_rx.await;
                    })
                    .await
                    .map_err(|e| format!("gRPC server error: {}", e).into())
            },
        );

        runtime
            .run_with_registration(|addr| {
                Box::pin(async move {
                    flare_im_core_service_kit::discovery::register_runtime_service_only(
                        &consul,
                        &service_name,
                        addr,
                        None,
                    )
                    .await
                })
            })
            .await
            .map_err(flare_im_server_runtime::error::FlareError::from)
    }
}
