pub mod config;
use flare_im_core_contracts::service_names::STORAGE_READER;
use flare_im_server_runtime::error::Result;
use tracing::info;

mod wire;

pub use wire::{ApplicationContext, MessageStorageType};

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
        let service_config = app_config.storage_reader_service();
        let runtime_plan = flare_im_core_service_kit::build_service_runtime_plan(
            app_config,
            &service_config.runtime,
            STORAGE_READER,
            "STORAGE_READER",
            60083,
        )?;
        info!(address = %runtime_plan.address, "Server address parsed successfully");

        // 使用 Wire 风格的依赖注入构建应用上下文
        let consul = flare_im_core_service_kit::discovery::ConsulAgent::new();
        let context = self::wire::initialize(app_config, &consul).await?;

        info!("ApplicationBootstrap created successfully");

        // 读接口的身份边界：每次读都必须带验过签的 x-flare-ctx，身份以之为准；没有公钥不启动。
        // 管理检索只认转发的 Staff 上下文。
        let read_layer =
            flare_im_core_service_kit::signed_read::signed_read_layer_from_env(STORAGE_READER)?;

        // 运行服务
        Self::run_with_context(consul, context, runtime_plan, read_layer).await
    }

    /// 运行服务（带应用上下文）
    async fn run_with_context(
        consul: flare_im_core_service_kit::discovery::ConsulAgent,
        context: ApplicationContext<MessageStorageType>,
        runtime_plan: flare_im_core_service_kit::ImServiceRuntimePlan,
        read_layer: flare_im_server_runtime::SignedIdentityLayer,
    ) -> Result<()> {
        use tonic::transport::Server;

        let address = runtime_plan.address;
        let service_name = runtime_plan.service_name.clone();
        let grpc_metrics =
            flare_im_core_service_kit::metrics::GrpcMetricsLayer::new(service_name.clone());
        let handler = context.handler.clone();

        info!(
            address = %address,
            port = %address.port(),
            "Starting Storage Reader gRPC service..."
        );

        let address_clone = address;
        let (audit_pool, audit_publisher) = context.audit_delivery;
        let runtime = runtime_plan
            .service_runtime()
            .add_spawn_with_shutdown(
                "storage-reader-audit-delivery",
                move |shutdown| async move {
                    audit_publisher
                        .run_durable(audit_pool, async {
                            let _ = shutdown.await;
                        })
                        .await;
                    Ok(())
                },
            )
            .add_spawn_with_shutdown("storage-reader-grpc", move |shutdown_rx| async move {
                let message_lookup_service =
                    crate::interface::grpc::message_lookup_service(handler.clone());
                let storage_reader_service =
                    crate::interface::grpc::signed_read_service(handler, &read_layer);

                Server::builder()
                    .layer(grpc_metrics)
                    .add_service(storage_reader_service)
                    .add_service(message_lookup_service)
                    .serve_with_shutdown(address_clone, async {
                        let _ = shutdown_rx.await;
                    })
                    .await
                    .map_err(|e| format!("gRPC server error: {}", e).into())
            });

        // 运行服务（带服务注册）
        Ok(runtime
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
            .await?)
    }
}
