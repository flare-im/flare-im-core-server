use flare_im_core_contracts::service_names::SYNC_ORCHESTRATOR;
use flare_im_core_protocol_grpc::sync::sync_service_server::SyncServiceServer;
use flare_im_server_runtime::error::Result;
use tonic::transport::Server;

use self::config::{SyncOrchestratorConfig, SyncOrchestratorSection};

pub mod config;
mod wire;

/// 进程入口：加载配置（日志随之初始化）并启动服务。
pub async fn run() -> Result<()> {
    let startup = flare_im_core_service_kit::config::start(SyncOrchestratorConfig::load);
    ApplicationBootstrap::run(&startup.tree, startup.config).await
}

pub struct ApplicationBootstrap;

impl ApplicationBootstrap {
    pub async fn run(
        tree: &flare_im_server_runtime::config::ConfigTree,
        config: SyncOrchestratorConfig,
    ) -> Result<()> {
        let runtime_plan = flare_im_core_service_kit::ImServiceRuntimePlan::for_service::<
            SyncOrchestratorSection,
        >(tree, config.section.listen, config.section.metrics.as_ref());
        let address = runtime_plan.address;
        let service_name = runtime_plan.service_name.clone();
        let grpc_metrics =
            flare_im_core_service_kit::metrics::GrpcMetricsLayer::new(service_name.clone());

        // 同步是按用户读会话与消息的聚合入口：必须带验过签的 x-flare-ctx，只收用户身份；验过的令牌
        // 随下游读原样转发。
        let read_layer = flare_im_core_service_kit::signed_read::signed_read_layer(
            SYNC_ORCHESTRATOR,
            Some(config.section.internal_ctx_public_key.expose()),
        )?
        .allow_actor_types([flare_im_server_runtime::SignedActorType::User]);
        let consul = flare_im_core_service_kit::discovery::ConsulAgent::new();
        let handler = wire::sync_grpc_handler(&config, &consul);
        let runtime = runtime_plan.service_runtime().add_spawn_with_shutdown(
            "sync-orchestrator-grpc",
            move |shutdown_rx| async move {
                Server::builder()
                    .layer(grpc_metrics)
                    .add_service(read_layer.layer(SyncServiceServer::new(handler)))
                    .serve_with_shutdown(address, async {
                        let _ = shutdown_rx.await;
                    })
                    .await
                    .map_err(|e| format!("sync orchestrator grpc error: {}", e).into())
            },
        );

        let registry = config.registry;
        runtime
            .run_with_registration(|addr| {
                Box::pin(async move {
                    flare_im_core_service_kit::discovery::register_runtime_service(
                        &consul,
                        &registry,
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
