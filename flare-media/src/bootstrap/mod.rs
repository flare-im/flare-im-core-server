//! 服务模块 - 包含服务启动、注册和管理相关功能

pub mod config;
mod wire;

pub use wire::ApplicationContext;

// 应用启动器 - 负责依赖注入和服务启动

use flare_im_server_runtime::SignedContextVerifier;
use flare_im_server_runtime::error::Result;
use tracing::info;

use crate::application::handlers::command::media_service::{
    MediaService, UPLOAD_SESSION_RECLAIM_INTERVAL, UploadReclaimReport,
};
use crate::bootstrap::config::{MediaConfig, MediaSection};

/// 进程入口：加载配置、初始化日志后启动服务。
pub async fn run() -> Result<()> {
    let startup = flare_im_core_service_kit::config::start(MediaConfig::load);
    let _tracing = startup.tracing;
    ApplicationBootstrap::run(&startup.tree, startup.config).await
}

/// 应用启动器
pub struct ApplicationBootstrap;

impl ApplicationBootstrap {
    /// 运行应用的主入口点
    pub async fn run(
        tree: &flare_im_server_runtime::config::ConfigTree,
        config: MediaConfig,
    ) -> Result<()> {
        let verifier = media_identity_verifier(&config.service)?;
        let runtime_plan = flare_im_core_service_kit::ImServiceRuntimePlan::for_service::<
            MediaSection,
        >(tree, config.service.listen, config.service.metrics.as_ref());
        info!(address = %runtime_plan.address, "Server address parsed successfully");

        // 使用 Wire 风格的依赖注入构建应用上下文
        let consul = flare_im_core_service_kit::discovery::ConsulAgent::new();
        let context = wire::initialize(&config, &consul).await?;

        info!("ApplicationBootstrap created successfully");

        // 运行服务
        Self::run_with_context(consul, config.registry, context, runtime_plan, verifier).await
    }

    /// 运行服务（带应用上下文）
    async fn run_with_context(
        consul: flare_im_core_service_kit::discovery::ConsulAgent,
        registry: flare_im_server_runtime::config::Registry,
        context: wire::ApplicationContext,
        runtime_plan: flare_im_core_service_kit::ImServiceRuntimePlan,
        verifier: SignedContextVerifier,
    ) -> Result<()> {
        use tonic::transport::Server;

        let address = runtime_plan.address;
        let service_name = runtime_plan.service_name.clone();
        let grpc_metrics =
            flare_im_core_service_kit::metrics::GrpcMetricsLayer::new(service_name.clone());
        let handler = context.handler.clone();
        let admin_context = flare_im_core_service_kit::staff_context::management_rpc_layer(
            "flare.media.v1.MediaAdminService",
            flare_im_core_service_kit::staff_context::management_rpc_verifier(
                verifier.key_set().clone(),
            ),
        )?;

        let inventory_service = crate::interface::grpc::authenticated_inventory_service(
            handler.clone(),
            verifier.clone(),
        )?;
        let user_context = flare_im_core_service_kit::staff_context::management_rpc_layer(
            "flare.media.v1.MediaUserService",
            verifier.clone(),
        )?;

        info!(
            address = %address,
            port = %address.port(),
            "Starting Media gRPC service..."
        );

        let address_clone = address;
        let mut runtime = runtime_plan.service_runtime();
        if let Some((pool, publisher)) = context.audit_delivery {
            runtime = runtime.add_spawn_with_shutdown(
                "media-audit-delivery",
                move |shutdown| async move {
                    publisher
                        .run_durable(pool, async {
                            let _ = shutdown.await;
                        })
                        .await;
                    Ok(())
                },
            );
        }
        let runtime =
            runtime.add_spawn_with_shutdown("media-grpc", move |shutdown_rx| async move {
                let admin_service = tower::Layer::layer(
                    &admin_context,
                    flare_im_core_protocol_grpc::media::media_admin_service_server::MediaAdminServiceServer::new(handler.clone()),
                );
                // 只接受 Cell 签名的内部上下文；未签名的网内调用方无法冒用任意应用。
                let user_service = tower::Layer::layer(
                    &user_context,
                    flare_im_core_protocol_grpc::media::media_user_service_server::MediaUserServiceServer::new(
                        handler.clone(),
                    ),
                );
                let media_service =
                    crate::interface::grpc::authenticated_media_service(handler, verifier);

                Server::builder()
                    .layer(grpc_metrics)
                    .add_service(media_service)
                    .add_service(user_service)
                    .add_service(admin_service)
                    .add_service(inventory_service)
                    .serve_with_shutdown(address_clone, async {
                        let _ = shutdown_rx.await;
                    })
                    .await
                    .map_err(|e| format!("gRPC server error: {}", e).into())
            });

        let runtime =
            runtime.add_spawn_with_shutdown("media-image-variant", move |shutdown| async move {
                context
                    .variant_worker
                    .run(shutdown, std::env::current_exe()?)
                    .await?;
                Ok(())
            });
        let runtime = runtime.add_spawn_with_shutdown(
            "media-upload-session-reaper",
            move |shutdown| async move {
                reclaim_uploads(&context.media_service, shutdown).await;
                Ok(())
            },
        );

        // 用量 flush 循环：停机时补发当前窗口。
        let usage = context.usage;
        let runtime = runtime
            .add_spawn_with_shutdown("media-usage", move |shutdown_rx| usage.run(shutdown_rx));

        // 运行服务（带服务注册）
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

/// 定期回收过期上传会话，多个副本靠会话存储的领取租约分工。
async fn reclaim_uploads(media_service: &MediaService, shutdown: impl Future) {
    tokio::pin!(shutdown);
    let mut interval = tokio::time::interval(UPLOAD_SESSION_RECLAIM_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = &mut shutdown => break,
            _ = interval.tick() => reclaim_round(media_service).await,
        }
    }
}

async fn reclaim_round(media_service: &MediaService) {
    match media_service
        .reclaim_expired_upload_sessions(chrono::Utc::now())
        .await
    {
        Ok(report) if report == UploadReclaimReport::default() => {}
        Ok(report) => info!(
            reclaimed = report.reclaimed,
            failed = report.failed,
            renewed = report.renewed,
            stale_chunk_dirs = report.stale_chunk_dirs,
            "expired upload sessions reclaimed"
        ),
        Err(error) => tracing::warn!(error = %error, "upload session reclaim round failed"),
    }
}

/// Media 缺少 Cell 公钥时拒绝启动，而不是退回无认证的 gRPC 入口。
fn media_identity_verifier(section: &MediaSection) -> Result<SignedContextVerifier> {
    flare_im_core_service_kit::staff_context::required_internal_context_verifier(
        "Media",
        section
            .internal_ctx_public_keys
            .as_ref()
            .map(|s| s.expose()),
        section.internal_ctx_public_key.as_ref().map(|s| s.expose()),
    )
}

#[cfg(test)]
mod identity_startup_tests {
    #[test]
    fn missing_or_invalid_public_key_prevents_media_start() {
        use flare_im_core_service_kit::staff_context::required_internal_context_verifier;
        assert!(required_internal_context_verifier("Media", None, None).is_err());
        assert!(required_internal_context_verifier("Media", None, Some("")).is_err());
        assert!(
            required_internal_context_verifier("Media", None, Some("not a public key")).is_err()
        );
    }
}
