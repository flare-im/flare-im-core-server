pub mod config;
use flare_im_server_runtime::error::Result;
use tracing::info;

mod wire;

pub use wire::{ApplicationContext, MessageStorageType};

/// 进程入口：加载配置、初始化日志后启动服务。
pub async fn run() -> Result<()> {
    let startup = flare_im_core_service_kit::config::start(config::StorageReaderConfig::load);
    let _tracing = startup.tracing;
    let config = startup.config;
    let runtime_plan = flare_im_core_service_kit::ImServiceRuntimePlan::for_service::<
        config::StorageReaderSection,
    >(&startup.tree, config.listen, config.metrics.as_ref());
    info!(address = %runtime_plan.address, "Server address parsed successfully");

    // 读接口的身份边界：每次读都必须带验过签的 x-flare-ctx，身份以之为准；没有公钥不启动。
    // 管理检索只认转发的 Staff 上下文。
    let read_layer = flare_im_core_service_kit::signed_read::signed_read_layer(
        &runtime_plan.service_name,
        Some(config.internal_ctx_public_key.expose()),
    )?;
    let registry = config.registry.clone();

    // 使用 Wire 风格的依赖注入构建应用上下文
    let consul = flare_im_core_service_kit::discovery::ConsulAgent::new();
    let context = self::wire::initialize(config, &consul).await?;
    info!("ApplicationBootstrap created successfully");

    ApplicationBootstrap::run_with_context(consul, registry, context, runtime_plan, read_layer)
        .await
}

/// 应用启动器
pub struct ApplicationBootstrap;

impl ApplicationBootstrap {
    /// 运行服务（带应用上下文）
    async fn run_with_context(
        consul: flare_im_core_service_kit::discovery::ConsulAgent,
        registry: flare_im_server_runtime::config::Registry,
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
        let admin_context = context.admin_context;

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
                let admin_service = tower::Layer::layer(
                    &admin_context,
                    flare_im_core_protocol_grpc::storage::storage_admin_service_server::StorageAdminServiceServer::new(handler.clone()),
                );
                let message_lookup_service =
                    crate::interface::grpc::message_lookup_service(handler.clone());
                let storage_reader_service =
                    crate::interface::grpc::signed_read_service(handler, &read_layer);

                Server::builder()
                    .layer(grpc_metrics)
                    .add_service(storage_reader_service)
                    .add_service(message_lookup_service)
                    .add_service(admin_service)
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
            .await?)
    }
}
