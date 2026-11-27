//! 应用启动与依赖装配

pub mod config;
mod wire;

pub use wire::ApplicationContext;

// 应用启动：gRPC PushService 与 PushAdminService 监听

use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};
use flare_im_server_runtime::{SignedContextLayer, SignedContextVerifier};
use tracing::info;

use flare_im_core_contracts::service_names::PUSH_PROXY;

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
        let verifier = push_proxy_identity_verifier()?;
        let app_config = flare_im_core_service_kit::load_app_config_from_env();
        let service_config = app_config.push_proxy_service();
        let runtime_plan = flare_im_core_service_kit::build_service_runtime_plan(
            app_config,
            &service_config.runtime,
            PUSH_PROXY,
            "PUSH_PROXY",
            50091,
        )?;
        info!(address = %runtime_plan.address, "Push Proxy listen address");

        let consul = flare_im_core_service_kit::discovery::ConsulAgent::new();

        let context = wire::initialize(app_config).await?;
        Self::run_with_context(consul, context, runtime_plan, verifier).await
    }

    async fn run_with_context(
        consul: flare_im_core_service_kit::discovery::ConsulAgent,
        context: ApplicationContext,
        runtime_plan: flare_im_core_service_kit::ImServiceRuntimePlan,
        verifier: SignedContextVerifier,
    ) -> Result<()> {
        use flare_grpc_proto::push::push_admin_service_server::PushAdminServiceServer;
        use flare_grpc_proto::push::push_service_server::PushServiceServer;
        use flare_im_server_runtime::middleware::ContextLayer;
        use tonic::transport::Server;

        let address = runtime_plan.address;
        let service_name = runtime_plan.service_name.clone();
        let grpc_metrics =
            flare_im_core_service_kit::metrics::GrpcMetricsLayer::new(service_name.clone());
        let handler = context.handler.clone();
        let admin_handler = context.admin_handler.clone();
        let address_clone = address;

        let runtime = runtime_plan.service_runtime().add_spawn_with_shutdown(
            "push-proxy-grpc",
            move |shutdown_rx| async move {
                let svc = SignedContextLayer::new(verifier).layer(PushServiceServer::new(handler));
                // 管理员入口不走内部工作负载的签名层：handler 自己按 Staff 上下文验签（与 Online 的
                // OnlineAdminService 相同）。
                let admin_svc = ContextLayer::new()
                    .allow_missing()
                    .layer(PushAdminServiceServer::new(admin_handler));

                Server::builder()
                    .layer(grpc_metrics)
                    .add_service(svc)
                    .add_service(admin_svc)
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

fn push_proxy_identity_verifier() -> Result<SignedContextVerifier> {
    let key = std::env::var("FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY").ok();
    verifier_from_public_key(key.as_deref())
}

fn verifier_from_public_key(key: Option<&str>) -> Result<SignedContextVerifier> {
    let key = key.ok_or_else(|| {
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
