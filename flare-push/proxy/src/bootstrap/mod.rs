//! 应用启动与依赖装配

pub mod config;
mod wire;

pub use wire::ApplicationContext;

// 应用启动：gRPC PushService 与 PushAdminService 监听

use flare_im_core_service_kit::ImServiceRuntimePlan;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};
use flare_im_server_runtime::{SignedContextLayer, SignedContextVerifier};
use tracing::info;

use self::config::{PushProxyConfig, PushProxySection};

/// 进程入口：加载配置、初始化日志后启动服务。
pub async fn run() -> Result<()> {
    let startup = flare_im_core_service_kit::config::start(PushProxyConfig::load);
    ApplicationBootstrap::run(&startup.tree, startup.config).await
}

/// 应用启动器
pub struct ApplicationBootstrap;

impl ApplicationBootstrap {
    /// 运行应用的主入口点
    pub async fn run(
        tree: &flare_im_server_runtime::config::ConfigTree,
        config: PushProxyConfig,
    ) -> Result<()> {
        let verifier = verifier_from_public_key(Some(config.internal_ctx_public_key.expose()))?;
        let runtime_plan = ImServiceRuntimePlan::for_service::<PushProxySection>(
            tree,
            config.listen,
            config.metrics.as_ref(),
        );
        info!(address = %runtime_plan.address, "Push Proxy listen address");

        let consul = flare_im_core_service_kit::discovery::ConsulAgent::new();
        let registry = config.registry.clone();

        let context = wire::initialize(config).await?;
        Self::run_with_context(consul, registry, context, runtime_plan, verifier).await
    }

    async fn run_with_context(
        consul: flare_im_core_service_kit::discovery::ConsulAgent,
        registry: flare_im_server_runtime::config::Registry,
        context: ApplicationContext,
        runtime_plan: flare_im_core_service_kit::ImServiceRuntimePlan,
        verifier: SignedContextVerifier,
    ) -> Result<()> {
        use flare_im_core_protocol_grpc::push::push_admin_service_server::PushAdminServiceServer;
        use flare_im_core_protocol_grpc::push::push_service_server::PushServiceServer;
        use flare_im_core_protocol_grpc::push::push_user_service_server::PushUserServiceServer;
        use tonic::transport::Server;

        let user_context = flare_im_core_service_kit::staff_context::management_rpc_layer(
            "flare.push.v1.PushUserService",
            verifier.clone(),
        )?;
        let address = runtime_plan.address;
        let service_name = runtime_plan.service_name.clone();
        let grpc_metrics =
            flare_im_core_service_kit::metrics::GrpcMetricsLayer::new(service_name.clone());
        let handler = context.handler.clone();
        let admin_handler = context.admin_handler.clone();
        let admin_context = context.admin_context;
        let address_clone = address;

        let runtime = runtime_plan.service_runtime().add_spawn_with_shutdown(
            "push-proxy-grpc",
            move |shutdown_rx| async move {
                let svc = SignedContextLayer::new(verifier)
                    .layer(PushServiceServer::new(handler.clone()));
                let user_svc =
                    tower::Layer::layer(&user_context, PushUserServiceServer::new(handler));
                let admin_svc =
                    tower::Layer::layer(&admin_context, PushAdminServiceServer::new(admin_handler));

                Server::builder()
                    .layer(grpc_metrics)
                    .add_service(svc)
                    .add_service(admin_svc)
                    .add_service(user_svc)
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

fn verifier_from_public_key(key: Option<&str>) -> Result<SignedContextVerifier> {
    let key = key.filter(|k| !k.trim().is_empty()).ok_or_else(|| {
        ErrorBuilder::new(
            ErrorCode::ServiceUnavailable,
            "FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY is required for Push Proxy",
        )
        .build_error()
    })?;
    SignedContextVerifier::from_public_key(key).map_err(|_| {
        ErrorBuilder::new(
            ErrorCode::ServiceUnavailable,
            "FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY is invalid for Push Proxy",
        )
        .build_error()
    })
}

#[cfg(test)]
mod identity_startup_tests {
    use super::*;

    #[test]
    fn missing_or_invalid_public_key_prevents_push_proxy_start() {
        assert!(verifier_from_public_key(None).is_err());
        assert!(verifier_from_public_key(Some("")).is_err());
        assert!(verifier_from_public_key(Some("not a public key")).is_err());
    }
}
