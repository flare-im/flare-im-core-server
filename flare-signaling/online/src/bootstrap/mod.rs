//! 服务模块 - 应用启动、依赖注入、服务注册
//!
//! 与 flare-storage 一致：wire 构建 ApplicationContext，bootstrap 提供 ApplicationBootstrap::run()。

pub mod config;
mod wire;

pub use wire::ApplicationContext;

// 应用启动器 - 负责依赖注入和服务启动

use tracing::info;

use flare_im_core_service_kit::ImServiceRuntimePlan;
use flare_im_core_service_kit::config::Startup;
use flare_im_server_runtime::error::{ErrorCode, Result, map_infra_error};
use flare_im_server_runtime_config::Registry;

use config::{OnlineConfig, SignalingOnlineSection};

/// 进程入口：加载配置、初始化日志后启动服务。
pub async fn run() -> Result<()> {
    let Startup {
        tree,
        config,
        tracing: _tracing,
        ..
    } = flare_im_core_service_kit::config::start(OnlineConfig::load);
    let runtime_plan = ImServiceRuntimePlan::for_service::<SignalingOnlineSection>(
        &tree,
        config.service.listen,
        config.service.metrics.as_ref(),
    );
    info!(address = %runtime_plan.address, "Server address parsed successfully");

    // 使用 Wire 风格的依赖注入构建应用上下文
    let consul = flare_im_core_service_kit::discovery::ConsulAgent::new();
    let registry = config.registry.clone();
    let context = wire::initialize(&config, &consul).await?;
    info!("ApplicationBootstrap created successfully");
    ApplicationBootstrap::run_with_context(consul, registry, context, runtime_plan).await
}

/// 应用启动器
pub struct ApplicationBootstrap;

impl ApplicationBootstrap {
    /// 运行服务（带应用上下文）
    async fn run_with_context(
        consul: flare_im_core_service_kit::discovery::ConsulAgent,
        registry: Registry,
        context: ApplicationContext,
        runtime_plan: ImServiceRuntimePlan,
    ) -> Result<()> {
        use flare_grpc_proto::signaling::online::online_admin_service_server::OnlineAdminServiceServer;
        use flare_grpc_proto::signaling::online::online_service_server::OnlineServiceServer;
        use flare_grpc_proto::signaling::online::online_user_service_server::OnlineUserServiceServer;
        use flare_im_core_service_kit::staff_context::management_rpc_layer;
        use flare_im_core_service_kit::{
            discovery::{GrpcChannelResolver, RegistryView},
            service_names::CAPABILITY,
        };
        use tonic::transport::Server;

        let address = runtime_plan.address;
        let service_name = runtime_plan.service_name.clone();
        let grpc_metrics =
            flare_im_core_service_kit::metrics::GrpcMetricsLayer::new(service_name.clone());
        let online_handler = context.online_handler.clone();
        let admin_context = context.admin_context.clone();
        let resolver = GrpcChannelResolver::new(consul.clone(), &registry);
        let fallback = registry.static_endpoint(CAPABILITY).unwrap_or_default();
        let capability = resolver
            .connect_with_fallback(CAPABILITY, &fallback)
            .await
            .map_err(flare_im_server_runtime::error::FlareError::system)?;

        info!(
            address = %address,
            port = %address.port(),
            "Starting Signaling Online gRPC service..."
        );

        let address_clone = address;
        let runtime = Self::attach_background_tasks(runtime_plan.service_runtime(), context);
        let runtime = runtime.add_spawn_with_shutdown(
            "signaling-online-grpc",
            move |shutdown_rx| async move {
                // 使用 ContextLayer 包裹 Service
                use flare_im_server_runtime::middleware::ContextLayer;

                let online_admin_service = tower::Layer::layer(
                    &admin_context, OnlineAdminServiceServer::new(online_handler.clone()),
                );
                let auth_revocation_service = ContextLayer::new().allow_missing().layer(
                    flare_grpc_proto::auth_revoke::auth_revocation_service_server::AuthRevocationServiceServer::new(
                        crate::interface::grpc::ProjectedRevocation {online: online_handler.clone(), capability},
                    )
                );
                let user_context = management_rpc_layer(
                    "flare.signaling.online.v1.OnlineUserService", online_handler.gateway_verifier(),
                )?;
                let user_service = tower::Layer::layer(
                    &user_context, OnlineUserServiceServer::new(online_handler.clone()),
                );
                let online_service = ContextLayer::new()
                    .allow_missing()
                    .layer(OnlineServiceServer::new(online_handler));

                Server::builder()
                    .layer(grpc_metrics)
                    .add_service(online_service)
                    .add_service(user_service)
                    .add_service(online_admin_service)
                    .add_service(auth_revocation_service)
                    .serve_with_shutdown(address_clone, async {
                        let _ = shutdown_rx.await;
                    })
                    .await
                    .map_err(|e| format!("gRPC server error: {}", e).into())
            },
        );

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
            .map_err(|e| {
                map_infra_error(
                    flare_im_server_runtime::error::FlareError::system(format!("{}", e)),
                    ErrorCode::InternalError,
                    "Runtime error",
                )
            })
    }

    /// 挂上网关清扫、交接上报、绑定吊销与命令投递这几条后台任务（没配的跳过）。
    fn attach_background_tasks(
        runtime: flare_im_server_runtime_lifecycle::ServiceRuntime,
        context: ApplicationContext,
    ) -> flare_im_server_runtime_lifecycle::ServiceRuntime {
        let gateway_sweeper = context.gateway_sweeper;
        let mut runtime =
            runtime.add_spawn_with_shutdown("online-gateway-sweeper", move |shutdown| async move {
                gateway_sweeper
                    .run(async {
                        let _ = shutdown.await;
                    })
                    .await;
                Ok(())
            });
        // 交接上报与清扫分开跑：清扫器只入队，推送代理慢或不可达都不拖住清扫。
        if let Some(dispatcher) = context.handoff_dispatcher {
            runtime = runtime.add_spawn_with_shutdown(
                "online-handoff-reporter",
                move |shutdown| async move {
                    dispatcher
                        .run(async {
                            let _ = shutdown.await;
                        })
                        .await;
                    Ok(())
                },
            );
        }
        // 推送绑定吊销同样在后台送：踢线与身份吊销只提交请求，不等推送代理，也不因它失败。
        if let Some(dispatcher) = context.revocation_dispatcher {
            runtime = runtime.add_spawn_with_shutdown(
                "online-binding-revoker",
                move |shutdown| async move {
                    dispatcher
                        .run(async {
                            let _ = shutdown.await;
                        })
                        .await;
                    Ok(())
                },
            );
        }
        if let Some((repository, pool, publisher)) = context.command_delivery {
            runtime = runtime.add_spawn_with_shutdown(
                "online-command-delivery",
                move |shutdown| async move {
                    repository
                        .run_commands(pool, publisher, async {
                            let _ = shutdown.await;
                        })
                        .await;
                    Ok(())
                },
            );
        }
        runtime
    }
}
