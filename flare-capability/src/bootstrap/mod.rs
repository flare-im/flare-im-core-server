//! 进程 **组合根**（Composition Root）：配置、**wire** 装配与启动器。
//!
//! - **`config`**：`services.capability` 私有段与解析后的启动配置（非领域模型）。
//! - **`wire`**：依赖图构建（数据库 → Hook 治理 → 能力扩展栈）；**`initialize`** 为唯一总装入口；
//!   也定义装配结果 `ApplicationContext` 与二进制注入的可选能力 `CapabilityExtensions`（插件服务路由，开源构建不注入）。
//! - **`ApplicationBootstrap`**（本文件）：监听地址解析 + gRPC `Server` + `ServiceRuntime`（基础设施边界）。
//!
//! 此处 **不实现** 业务规则，只做接线。

pub mod config;
pub mod wire;

pub use config::CapabilityConfig;
pub use wire::{
    ApplicationContext, CapabilityExtensions, ServiceDispatchFactory, ServiceDispatchParts,
    init_capability_extension_stack,
};

/// 进程入口：加载配置、初始化日志并启动服务。
pub async fn run() -> flare_im_server_runtime::error::Result<()> {
    ApplicationBootstrap::run_from_env().await
}

// # 进程启动（Composition Root）
//
// 解析监听地址、调用 [`self::wire::initialize`] 装配依赖，并注册 **gRPC + 运行时**。

use std::sync::Arc;

use flare_im_core_protocol_grpc::control::{
    application_token_material_service_server::ApplicationTokenMaterialServiceServer,
    application_token_projection_service_server::ApplicationTokenProjectionServiceServer,
    application_token_service_server::ApplicationTokenServiceServer,
};
use flare_im_core_service_kit::{
    control_auth::ControlTicketVerifier,
    staff_context::{RpcContextLayer, management_rpc_layer, required_internal_context_verifier},
};
use flare_im_server_runtime::{
    auth::{AppCredential, token::application::ApplicationTokenSigner},
    error::{FlareError, Result},
};

use flare_im_server_runtime::lifecycle::ServiceRuntime;
use tracing::info;

use crate::{
    application::commands::application_tokens::ApplicationTokens,
    domain::ports::application_tokens::{ApplicationTokenRevocationNotice, VerificationKey},
    infrastructure::adapters::redis_token_revocation::RedisTokenRevocation,
    infrastructure::postgres_write::application_tokens::PostgresApplicationTokens,
    interface::grpc::application_tokens::{
        ApplicationTokenExchange, ApplicationTokenMaterial, SERVICE,
    },
};

/// 应用启动器（仅进程生命周期与传输层）。
pub struct ApplicationBootstrap;

impl ApplicationBootstrap {
    pub async fn run_from_env() -> Result<()> {
        Self::run_from_env_with(CapabilityExtensions::default()).await
    }

    /// [`Self::run_from_env`] with what the binary adds, such as a plugin service router. Reads the
    /// configuration tree (`--config`, `FLARE_CORE_CONFIG`, …) and initializes logging.
    pub async fn run_from_env_with(extensions: CapabilityExtensions) -> Result<()> {
        let startup = flare_im_core_service_kit::config::start(CapabilityConfig::load);
        let _tracing = startup.tracing;
        info!("Starting Flare Capability service");
        Self::run_with(&startup.tree, startup.config, extensions).await
    }

    pub async fn run_with(
        tree: &flare_im_server_runtime::config::ConfigTree,
        config: CapabilityConfig,
        extensions: CapabilityExtensions,
    ) -> Result<()> {
        let runtime_plan = flare_im_core_service_kit::ImServiceRuntimePlan::for_service::<
            config::CapabilitySection,
        >(tree, config.service.listen, config.service.metrics.as_ref());
        info!(address = %runtime_plan.address, "Server address parsed successfully");

        let consul = flare_im_core_service_kit::discovery::ConsulAgent::new();
        let context = wire::initialize(&config, extensions, &consul).await?;
        info!("ApplicationBootstrap created successfully");

        Self::run_with_context(consul, config.registry, context, runtime_plan).await
    }

    async fn run_with_context(
        consul: flare_im_core_service_kit::discovery::ConsulAgent,
        registry: flare_im_server_runtime::config::Registry,
        mut context: ApplicationContext,
        runtime_plan: flare_im_core_service_kit::ImServiceRuntimePlan,
    ) -> Result<()> {
        let address = runtime_plan.address;
        let service_name = runtime_plan.service_name.clone();
        let grpc_metrics =
            flare_im_core_service_kit::metrics::GrpcMetricsLayer::new(service_name.clone());
        info!(
            address = %address,
            port = %address.port(),
            "Starting Flare Capability gRPC (ExtensionPlugin + CapabilityService)..."
        );

        let runtime = Self::with_background_tasks(runtime_plan.service_runtime(), &mut context);
        let runtime = runtime
            .add_spawn_with_shutdown("flare-capability-grpc", move |shutdown_rx| {
                Self::serve_grpc(context, grpc_metrics, address, shutdown_rx)
            });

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

    /// 把装配好的后台任务挂到运行时上；取走 `context` 里的后台句柄，gRPC 句柄留给 [`Self::serve_grpc`]。
    fn with_background_tasks(
        mut runtime: ServiceRuntime,
        context: &mut ApplicationContext,
    ) -> ServiceRuntime {
        for task in std::mem::take(&mut context.plugin_message_events) {
            runtime = runtime.add_task(Box::new(task));
        }
        if let Some((pool, publisher)) = context.audit_delivery.take() {
            runtime = runtime.add_spawn_with_shutdown(
                "flare-capability-audit-delivery",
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
        // 插件实体生命周期通知：至少一次调用插件的 entityLifecycle.unbound，停机时结束本轮。
        if let Some(worker) = context.entity_lifecycle_worker.take() {
            runtime = runtime.add_spawn_with_shutdown(
                "flare-capability-entity-lifecycle",
                move |shutdown| async move {
                    worker
                        .run(async {
                            let _ = shutdown.await;
                        })
                        .await;
                    Ok(())
                },
            );
        }
        // 插件运行时收敛：比较期望和已确认状态，向插件进程下发，停机时结束本轮。
        if let Some(reconciler) = context.plugin_reconciler.take() {
            runtime = runtime.add_spawn_with_shutdown(
                "flare-capability-plugin-reconcile",
                move |shutdown| async move {
                    reconciler
                        .run(async {
                            let _ = shutdown.await;
                        })
                        .await;
                    Ok(())
                },
            );
        }
        // 应用通知 outbox：至少一次发到通知通道，多副本并发时通道按版本去重。
        if let Some(relay) = context.app_notice_relay.take() {
            runtime = runtime.add_spawn_with_shutdown(
                "flare-capability-app-notice-relay",
                move |shutdown| async move {
                    relay
                        .run(async {
                            let _ = shutdown.await;
                        })
                        .await;
                    Ok(())
                },
            );
        }
        // Hook 执行证据的保留期清理；写入在 Ingest。
        if let Some(background) = context.hook_retention_background.take() {
            runtime = runtime.add_spawn_with_shutdown(
                "flare-capability-hook-execution-retention",
                move |shutdown_rx| async move {
                    crate::application::handlers::command::hook_retention::run_retention(
                        background.repository,
                        background.metrics,
                        background.task,
                        shutdown_rx,
                    )
                    .await;
                    Ok(())
                },
            );
        }
        runtime
    }

    async fn serve_grpc(
        context: ApplicationContext,
        grpc_metrics: flare_im_core_service_kit::metrics::GrpcMetricsLayer,
        address: std::net::SocketAddr,
        shutdown_rx: tokio::sync::oneshot::Receiver<()>,
    ) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
        use tonic::transport::Server;

        let capability_grpc = std::sync::Arc::new(context.capability_grpc);
        let extension_router = context.extension_router;
        let extension_verifier = context.extension_verifier;
        let plugin_resource_bridge = context.plugin_resource_bridge;
        let app_projection = context.app_projection;
        let client_build_stats = context.client_build_stats;
        let app_notice = context.app_notice;
        let realtime = context.realtime;
        let capability_admin = context.capability_admin;
        use flare_im_server_runtime::middleware::ContextLayer;
        let (extension_plugin_signed, extension_plugin_unverified) =
            crate::interface::grpc::extensions::extension_plugin_services(
                extension_router,
                extension_verifier,
            );
        let registry_management_service = tower::Layer::layer(
            &context.registry_management_context,
            flare_im_core_protocol_grpc::capability::plugin_registry_admin_service_server::PluginRegistryAdminServiceServer::from_arc(
                capability_grpc.clone(),
            ).max_decoding_message_size(4 * 1024 * 1024),
        );
        let package_service =
            flare_im_core_protocol_grpc::capability::plugin_package_admin_service_server::PluginPackageAdminServiceServer::from_arc(
                capability_grpc.clone(),
            );
        let plugin_invocation_admin_service =
            flare_im_core_protocol_grpc::capability::plugin_invocation_admin_service_server::PluginInvocationAdminServiceServer::from_arc(
                capability_grpc.clone(),
            );
        let user_context = flare_im_core_service_kit::staff_context::management_rpc_layer(
            "flare.capability.v1.CapabilityUserService",
            capability_grpc.gateway_verifier(),
        )?;
        let user_service = tower::Layer::layer(&user_context,
            flare_im_core_protocol_grpc::capability::capability_user_service_server::CapabilityUserServiceServer::from_arc(
                capability_grpc.clone(),
            )
        );
        let capability_service = ContextLayer::new().allow_missing().layer(
            flare_im_core_protocol_grpc::capability::capability_service_server::CapabilityServiceServer::from_arc(
                capability_grpc,
            )
            .max_encoding_message_size(48 * 1024 * 1024),
        );
        let capability_admin_service = tower::Layer::layer(
            &context.capability_admin_context,
            flare_im_core_protocol_grpc::capability::capability_admin_service_server::CapabilityAdminServiceServer::new(
                capability_admin,
            ),
        );
        let hook_management_service = tower::Layer::layer(
            &context.hook_management_context,
            flare_im_core_protocol_grpc::capability::hook_management_service_server::HookManagementServiceServer::new(
                context.hook_management,
            ),
        );
        let app_projection_service = app_projection.map(|server| {
            ContextLayer::new().allow_missing().layer(
                flare_im_core_protocol_grpc::control::app_projection_service_server::AppProjectionServiceServer::new(
                    server,
                ),
            )
        });
        let client_build_stats_service = client_build_stats.map(|server| {
            ContextLayer::new().allow_missing().layer(
                flare_im_core_protocol_grpc::control::client_build_stats_service_server::ClientBuildStatsServiceServer::new(
                    server,
                ),
            )
        });
        let (exchange, material) = context
            .application_tokens
            .map(|services| (services.exchange, Some(services.material)))
            .unwrap_or_default();
        let server = Server::builder()
            .layer(grpc_metrics)
            .add_optional_service(extension_plugin_signed)
            .add_optional_service(extension_plugin_unverified)
            .add_service(capability_service)
            .add_service(user_service)
            .add_service(capability_admin_service)
            .add_service(hook_management_service)
            .add_service(registry_management_service)
            .add_service(package_service)
            .add_service(plugin_invocation_admin_service)
            .add_optional_service(plugin_resource_bridge.map(|bridge| flare_im_core_protocol_grpc::capability::plugin_host_bridge_service_server::PluginHostBridgeServiceServer::new(bridge)
                .max_decoding_message_size(16384).max_encoding_message_size(66560)))
            .add_optional_service(app_projection_service)
            .add_optional_service(exchange.map(|(rpc, layer)| tower::Layer::layer(&layer, rpc)))
            .add_optional_service(material.clone().map(ApplicationTokenMaterialServiceServer::new))
            .add_optional_service(material.map(token_projection_server))
            .add_optional_service(context.gateway_credentials.map(
                flare_im_core_protocol_grpc::control::gateway_credential_snapshot_service_server::GatewayCredentialSnapshotServiceServer::new,
            ))
            .add_optional_service(client_build_stats_service)
            .add_service(
                flare_im_core_protocol_grpc::capability::app_notice_service_server::AppNoticeServiceServer::new(
                    app_notice,
                ),
            )
            .add_service(
                flare_im_core_protocol_grpc::capability::realtime_service_server::RealtimeServiceServer::new(
                    realtime,
                ),
            );
        server
            .serve_with_shutdown(address, async {
                let _ = shutdown_rx.await;
            })
            .await
            .map_err(|error| serve_error(address, error))
    }
}

fn serve_error(
    address: std::net::SocketAddr,
    error: tonic::transport::Error,
) -> Box<dyn std::error::Error + Send + Sync> {
    // Preserve the underlying bind or TLS failure in supervisor logs.
    let mut detail = error.to_string();
    let mut cause = std::error::Error::source(&error);
    while let Some(error) = cause {
        detail.push_str(&format!(" <- {error}"));
        cause = error.source();
    }
    format!("gRPC server error: {detail} (address={address})").into()
}

type TokenExchange = (
    ApplicationTokenServiceServer<ApplicationTokenExchange>,
    RpcContextLayer,
);

fn token_projection_server(
    material: ApplicationTokenMaterial,
) -> ApplicationTokenProjectionServiceServer<ApplicationTokenMaterial> {
    ApplicationTokenProjectionServiceServer::new(material).max_decoding_message_size(8192)
}

pub(super) struct ApplicationTokenServices {
    pub exchange: Option<TokenExchange>,
    pub opening_keys: Vec<VerificationKey>,
    pub material: ApplicationTokenMaterial,
}

fn build_application_tokens(
    config: &CapabilityConfig,
    pool: Option<Arc<sqlx::PgPool>>,
    verifier: Option<ControlTicketVerifier>,
) -> Result<Option<ApplicationTokenServices>> {
    let section = &config.service;
    let Some(pool) = pool else {
        if section.application_tokens.is_some() {
            return Err(FlareError::system("application tokens require a database"));
        }
        return Ok(None);
    };
    let store = Arc::new(PostgresApplicationTokens(pool));
    let (exchange, opening_keys) = match build_token_exchange(config, store.clone())? {
        Some((exchange, keys)) => (Some(exchange), keys),
        None => (None, Vec::new()),
    };
    Ok(Some(ApplicationTokenServices {
        exchange,
        opening_keys,
        material: ApplicationTokenMaterial {
            material: Arc::new(
                crate::application::handlers::command::application_token_material::ApplicationTokenMaterialHandler::new(store),
            ),
            verifier,
            identity_verifier: wire::internal_ctx::internal_ctx_verifier(section, "Token projection")?,
            trusted_integrations: flare_im_core_service_kit::trusted_integration::TrustedIntegrationPrincipals::from_list(
                &section.trusted_integration_principals,
            ),
        },
    }))
}

fn build_token_exchange(
    config: &CapabilityConfig,
    store: Arc<PostgresApplicationTokens>,
) -> Result<Option<(TokenExchange, Vec<VerificationKey>)>> {
    let section = &config.service;
    let Some(settings) = &section.application_tokens else {
        return Ok(None);
    };
    if settings.key_generation == 0 {
        return Err(FlareError::system(
            "application tokens require a nonzero key generation",
        ));
    }
    let credentials = AppCredential::parse_list(settings.exchange_credentials.expose())
        .map_err(|_| FlareError::system("invalid application token exchange credentials"))?;
    let key_id = format!("application-{}", settings.key_generation);
    let signer = ApplicationTokenSigner::new(settings.signing_key.expose(), &key_id)
        .map_err(|_| FlareError::system("invalid application token signing key"))?;
    let internal = required_internal_context_verifier(
        SERVICE,
        section
            .internal_ctx_public_keys
            .as_ref()
            .map(|key| key.expose()),
        section
            .internal_ctx_public_key
            .as_ref()
            .map(|key| key.expose()),
    )?;
    let notice = config
        .notice_redis_url
        .as_deref()
        .map(|url| RedisTokenRevocation::new(url, &section.notice_namespace))
        .transpose()?
        .map(|notice| Arc::new(notice) as Arc<dyn ApplicationTokenRevocationNotice>);
    let tokens = ApplicationTokens::new(store, signer, key_id, credentials, notice);
    let opening_keys = tokens.opening_keys();
    let exchange = ApplicationTokenExchange(Arc::new(tokens));
    Ok(Some((
        (
            ApplicationTokenServiceServer::new(exchange).max_decoding_message_size(8192),
            management_rpc_layer(SERVICE, internal)?,
        ),
        opening_keys,
    )))
}

/// Core 来源审计证据的队列投递；没有库或 broker 关闭时证据只留在 PostgreSQL。
async fn audit_delivery(
    db_pool: Option<Arc<sqlx::PgPool>>,
    audit_nats_url: Option<&str>,
) -> Result<
    Option<(
        Arc<sqlx::PgPool>,
        flare_im_core_service_kit::audit_effects::AuditEffects,
    )>,
> {
    Ok(if let Some(pool) = db_pool {
        let publisher = flare_im_core_service_kit::audit_effects::AuditEffects::from_url(
            "flare-capability",
            audit_nats_url,
        )
        .await?;
        if publisher.enabled() {
            Some((pool, publisher))
        } else {
            tracing::warn!(
                "Core source audit evidence is retained in PostgreSQL; broker delivery is disabled"
            );
            None
        }
    } else {
        None
    })
}

/// The online build distribution, read from the notice (token store) Redis the gateways write to.
fn connection_build_stats(
    config: &CapabilityConfig,
) -> Result<Option<Arc<dyn crate::domain::ports::connection_builds::ConnectionBuildStats>>> {
    use crate::infrastructure::adapters::redis_connection_builds::RedisConnectionBuildStats;
    let Some(url) = config.notice_redis_url.as_deref() else {
        tracing::warn!("no token store Redis; ClientBuildStats is not served");
        return Ok(None);
    };
    let client = redis::Client::open(url).map_err(|_| {
        flare_im_server_runtime::error::FlareError::system("invalid connection build Redis URL")
    })?;
    Ok(Some(Arc::new(RedisConnectionBuildStats::new(client))))
}

/// The app notice channel, from the notice Redis URL. Absent: accepted plugin projections are
/// not announced and online clients pick them up when they next refresh their catalog.
fn app_notices(
    config: &CapabilityConfig,
) -> Result<Option<Arc<dyn crate::domain::ports::app_notice::AppNotices>>> {
    use crate::infrastructure::adapters::redis_app_notices::RedisAppNotices;
    let Some(url) = config.notice_redis_url.as_deref() else {
        tracing::warn!(
            "no notice Redis (services.capability.notice_redis); plugin catalog and client policy changes are not announced"
        );
        return Ok(None);
    };
    let client = redis::Client::open(url).map_err(|_| {
        flare_im_server_runtime::error::FlareError::system("invalid app notice Redis URL")
    })?;
    Ok(Some(Arc::new(RedisAppNotices::new(
        client,
        config.notice_channel.clone(),
    ))))
}
