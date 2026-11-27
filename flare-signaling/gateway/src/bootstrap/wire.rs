//! Wire 风格的依赖注入模块
//!
//! 提供简洁的依赖构建方法，类似 Go 的 Wire 框架

use std::sync::Arc;

use flare_im_server_runtime::error::AnyhowContext;

use crate::application::handlers::{ConnectionHandler, ConnectionQueryHandler, PushHandler};
use crate::bootstrap::builder::{
    build_authenticator, build_long_connection_handler, build_long_connection_server,
};
use crate::bootstrap::config::{AccessGatewayConfig, PortConfig};
use crate::domain::model::ConnectionDomainServiceConfig;
use crate::domain::ports::{ConnectionQuery, IConnectionPort};
use crate::domain::service::{
    ConnectionDomainService, ConnectionQualityService, PushDomainService,
};
use crate::infrastructure::adapters::{
    ConnectionRepository, ManagerConnectionQuery, PushRepository, SignalingRouteGrpcPool,
    StorageSyncGrpcPool,
};
use crate::interface::grpc::handler::AccessGatewayHandler;
use flare_im_core_service_kit::metrics::AccessGatewayMetrics;
use flare_im_server_runtime::Config;
use flare_im_server_runtime::error::Result;
use flare_im_transport::server::connection::{ConnectionManager, ConnectionManagerTrait};
use tokio::sync::Mutex;

/// gRPC 服务集合
pub struct GrpcServices {
    pub access_gateway_handler: Arc<AccessGatewayHandler>,
    pub grpc_addr: std::net::SocketAddr,
}

/// 应用上下文 - 包含所有已初始化的服务
pub struct ApplicationContext {
    pub long_connection_server:
        Arc<tokio::sync::Mutex<Option<flare_im_transport::server::builder::flare::FlareServer>>>,
    pub grpc_services: GrpcServices,
    pub push_domain_service: Arc<PushDomainService>,
    pub gateway_id: String,
    pub region: Option<String>,
    pub zone: Option<String>,
    /// 网关租约续期器（没配 Online 会话 Redis 时为 `None`）；startup 把续租循环挂进运行时。
    pub lease: Option<Arc<crate::bootstrap::gateway_lease::GatewayLeaseWriter>>,
    /// 构建分布上报（没配 token_store Redis 时为 `None`）；startup 把上报循环挂进运行时。
    pub build_reporter:
        Option<Arc<crate::bootstrap::connection_build_reporter::ConnectionBuildReporter>>,
    /// 指标端点配置。带进上下文是为了让 startup 能真正起 serve_prometheus_metrics
    /// —— 网关此前只注册指标、从不暴露。
    pub metrics_config: flare_im_core_service_kit::metrics::MetricsEndpointConfig,
    /// 用量预聚合（连接峰值、连接分钟、当日活跃用户）；startup 把 flush 循环挂进运行时。
    pub usage: flare_im_core_usage::UsageReporter,
}

/// 构建应用上下文
///
/// 按照 Wire 风格的依赖顺序构建所有组件
pub async fn initialize(
    app_config: &flare_im_core_service_kit::config::FlareAppConfig,
    runtime_config: &Config,
    port_config: PortConfig,
) -> Result<ApplicationContext> {
    use tracing::{debug, info};

    // 1. 加载配置
    let access_config = Arc::new(AccessGatewayConfig::load(app_config)?);

    // 2. 获取 gateway_id、region 与 zone。ID 必须稳定：生产缺失拒绝启动，其余环境取主机名 + WS 端口。
    let gateway_id = access_config.resolve_gateway_id(port_config.ws_port)?;
    let region = access_config.region.clone();
    let zone = access_config.zone.clone();

    info!(gateway_id = %gateway_id, "Gateway initialized");
    if let Some(ref r) = region {
        info!(region = %r, "Gateway region configured");
    }
    if let Some(ref z) = zone {
        info!(zone = %z, "Gateway zone configured");
    }

    // 3. 初始化指标
    let metrics = Arc::new(AccessGatewayMetrics::new());
    debug!("Prometheus metrics initialized");

    // 4. 构建连接管理器
    let connection_manager = Arc::new(ConnectionManager::new());

    // 4a. 网关租约：必须在长连接服务器开始接受连接（第 13 步）之前，把上一个进程遗留的连接集合
    // 交给 Online 清扫器、并写下第一份租约。没配 Online 会话 Redis 时不启用，行为与以前一致。
    let lease = match flare_im_core_service_kit::gateway::lease::session_redis_url(app_config) {
        Some(url) => {
            let counted = connection_manager.clone();
            match crate::bootstrap::gateway_lease::GatewayLeaseWriter::open(
                &url,
                gateway_id.clone(),
                region.clone(),
                zone.clone(),
                Arc::new(move || counted.connection_count() as u64),
            ) {
                Ok(writer) => {
                    if let Err(error) = writer.adopt_previous_incarnation().await {
                        tracing::warn!(%error, "previous gateway connections not handed to the sweeper; they expire with the session TTL");
                    }
                    if let Err(error) = writer.renew().await {
                        tracing::warn!(%error, "initial gateway lease write failed; renewal keeps retrying");
                    }
                    Some(Arc::new(writer))
                }
                Err(error) => {
                    tracing::warn!(%error, "invalid Online session redis url; gateway lease disabled");
                    None
                }
            }
        }
        None => {
            tracing::warn!(
                "Online session redis not configured; gateway lease disabled (dead-gateway sessions expire with the session TTL)"
            );
            None
        }
    };

    // 4a'. 构建分布上报：写进 token_store Redis（capability 从同一个 Redis 汇总），没配时不上报。
    let build_reporter = match access_config.token_store_redis_url.as_deref() {
        Some(url) => {
            match crate::bootstrap::connection_build_reporter::ConnectionBuildReporter::open(
                url,
                gateway_id.clone(),
                metrics.clone(),
            ) {
                Ok(reporter) => Some(Arc::new(reporter)),
                Err(error) => {
                    tracing::warn!(%error, "invalid token store redis url; connection build report disabled");
                    None
                }
            }
        }
        None => {
            tracing::warn!(
                "token store redis not configured; connection build distribution is not reported"
            );
            None
        }
    };

    // 4b. 撤销即断：若配了 token_store，订阅 kick 频道，收到撤销的 user_id 就关本地该用户连接。
    if let Some(redis_url) = access_config.token_store_redis_url.clone() {
        let namespace = access_config
            .token_store_namespace
            .clone()
            .unwrap_or_else(|| "flare".to_string());
        crate::bootstrap::revoke_subscriber::spawn_revoke_subscriber(
            redis_url,
            namespace,
            connection_manager.clone() as Arc<dyn ConnectionManagerTrait>,
            gateway_id.clone(),
        );
    }

    // 5. 连接查询和端口
    let connection_query: Arc<dyn ConnectionQuery> = Arc::new(ManagerConnectionQuery::new(
        connection_manager.clone() as Arc<dyn ConnectionManagerTrait>,
        access_config.default_tenant_id.clone(),
    ));

    // Only this token-authenticated ingress may sign User context for Online
    // login, heartbeat and logout. The same key serves the already-bound
    // message ingress path; callers must prove connection provenance.
    let message_signer = match std::env::var("FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY") {
        Ok(key) => Some(
            flare_im_server_runtime::SignedContextSigner::from_private_key(&key).map_err(|_| {
                flare_im_server_runtime::error::FlareError::system(
                    "invalid FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY for signaling gateway",
                )
            })?,
        ),
        Err(std::env::VarError::NotPresent) => {
            tracing::warn!(
                "signaling message and Online RPCs disabled: internal context signer missing"
            );
            None
        }
        Err(std::env::VarError::NotUnicode(_)) => {
            return Err(flare_im_server_runtime::error::FlareError::system(
                "invalid FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY encoding",
            ));
        }
    };

    let connection_port: Arc<dyn IConnectionPort> = Arc::new(
        ConnectionRepository::new(
            connection_manager.clone() as Arc<dyn ConnectionManagerTrait>,
            access_config.default_tenant_id.clone(),
        )
        .with_static_online_endpoint(ConnectionRepository::resolve_online_static_endpoint(
            app_config,
            app_config.uses_static_registry(),
        )?)
        .with_signer(message_signer.clone()),
    );

    // 6. 连接领域服务
    let quality_service = Arc::new(ConnectionQualityService::new());
    let session_domain_service = Arc::new(ConnectionDomainService::new(
        connection_port.clone(),
        quality_service.clone(),
        ConnectionDomainServiceConfig {
            gateway_id: gateway_id.clone(),
        },
    ));

    // 6a. 送达确认跟踪：按连接记未确认的可提示下行帧，确认超时或链路断开时把提示交接给推送通道
    // （经 Push Proxy 上报）。探活与关连接走 `ServerHandle`，槽位在第 13 步长连接服务器启动时填入；
    // 那之前没有连接，也就没有要探的。
    let push_handle_slot: Arc<
        Mutex<Option<Arc<dyn flare_im_transport::server::handle::ServerHandle>>>,
    > = Arc::new(Mutex::new(None));
    let handoff_reporter: Arc<dyn crate::domain::ports::IDeviceHandoffPort> = Arc::new(
        crate::infrastructure::adapters::PushProxyHandoffReporter::spawn(
            Arc::new(crate::infrastructure::adapters::PushProxyGrpcPool::new()),
            message_signer.clone(),
            metrics.clone(),
        ),
    );
    let delivery_watch = Arc::new(crate::domain::service::DeliveryWatch::new(
        gateway_id.clone(),
        access_config.delivery_watch_config(),
        handoff_reporter,
        Arc::new(crate::infrastructure::adapters::ServerHandleLinkProbe::new(
            push_handle_slot.clone(),
        )),
        quality_service,
        metrics.clone(),
    ));
    delivery_watch.spawn();

    // 会话级在线订阅注册表（统一读扩散地基）：组合根创建、共享单例，注入连接/投递/订阅路径。
    let conversation_subscriptions =
        Arc::new(crate::domain::service::ConversationSubscriptionRegistry::new());
    // Conversation 读客户端池：登录 eager 订阅用户会话列表。
    let static_read_endpoints = crate::infrastructure::adapters::StaticReadEndpoints::resolve(
        app_config,
        app_config.uses_static_registry(),
    )?;
    let conversation_read_pool = Arc::new(
        crate::infrastructure::adapters::ConversationReadGrpcPool::new()
            .with_static_endpoint(static_read_endpoints.conversation)
            .with_signer(message_signer.clone()),
    );

    let usage = flare_im_core_usage::UsageReporter::from_env("flare-signaling-gateway").await?;
    let connection_handler_app = Arc::new(
        ConnectionHandler::new(
            session_domain_service.clone(),
            metrics.clone(),
            Arc::new(flare_im_core_contracts::abstractions::state::NoopConnectionStateNotifier),
            connection_port.clone(),
            conversation_subscriptions.clone(),
            conversation_read_pool.clone(),
            delivery_watch.clone(),
        )
        .with_usage(usage.recorder()),
    );

    // 7. Push 端口
    let push_port: Arc<dyn crate::domain::ports::IPushPort> =
        Arc::new(PushRepository::new(push_handle_slot.clone()));

    // 8. gRPC 连接池
    let route_grpc_pool =
        Arc::new(SignalingRouteGrpcPool::new().with_static_endpoint(static_read_endpoints.route));
    let storage_sync_pool = Arc::new(StorageSyncGrpcPool::new().with_static_endpoints(
        static_read_endpoints.storage_reader,
        static_read_endpoints.sync,
    ));

    // 8.5 轻量信令直转：一份实现，上行路径与对等节点的 RelayRealtimeControl 共用。
    let realtime_relay = Arc::new(crate::domain::service::RealtimeControlRelay::new(
        conversation_subscriptions.clone(),
        push_port.clone(),
    ));
    // 广播给其余网关节点。会话订阅表是本节点局部的，不广播的话，对端在另一台网关上就永远看不到
    // 「正在输入」。没有注册中心时没有对等节点可广播，本地直转已经覆盖了全部在线订阅者。
    let realtime_broadcast: Arc<dyn crate::domain::service::IRealtimeBroadcastPort> = {
        let service_name = flare_im_core_service_kit::service_names::get_service_name(
            flare_im_core_service_kit::service_names::ACCESS_GATEWAY,
        );
        match flare_im_core_service_kit::discovery::build_gateway_router_from_app_config(
            app_config,
            &service_name,
            None,
        )
        .await
        {
            Ok(router) => Arc::new(
                crate::infrastructure::adapters::GatewayRealtimeBroadcast::new(
                    router,
                    gateway_id.clone(),
                    message_signer.clone(),
                ),
            ),
            Err(err) => {
                // 有损信号不值得让网关起不来：退回单节点行为并说清楚，而不是静默。
                tracing::warn!(
                    ?err,
                    "realtime control cross-node relay disabled: gateway router unavailable"
                );
                Arc::new(crate::domain::service::NoRealtimeBroadcast)
            }
        }
    };

    // 8.6 租户运行时投影（tenants 表）：认证闸门 + sync 拉取配额共用一份缓存。
    // 没配库就退化为「不校验状态、配额回落全局」；strict 无库已在配置层拒绝启动。
    let tenant_runtime = match access_config.tenant_runtime_postgres_url.as_deref() {
        Some(url) => flare_im_core_service_kit::tenant_runtime::TenantRuntimeCache::connect(url, 2)
            .await
            .map_err(flare_im_server_runtime::error::FlareError::system)?,
        None => {
            info!(
                policy = access_config.tenant_policy.as_str(),
                "tenant runtime database not configured; tenant status is not enforced and quotas fall back to global limits"
            );
            flare_im_core_service_kit::tenant_runtime::TenantRuntimeCache::disabled()
        }
    };
    info!(
        enabled = tenant_runtime.is_enabled(),
        policy = access_config.tenant_policy.as_str(),
        "tenant runtime cache ready"
    );

    // 8.7 下限抬高即断：版本门禁只在 CONNECT 判；应用的 client_policy 之后抬高下限时，
    // 已在线、CONNECT 会被拒的连接收到同一个 UPGRADE_REQUIRED 后断开（按通知即时扫 + 周期扫，限速分摊）。
    let build_floor_evictor = Arc::new(
        crate::bootstrap::build_floor_evictor::BuildFloorEvictor::new(
            connection_manager.clone() as Arc<dyn ConnectionManagerTrait>,
            tenant_runtime.clone(),
            metrics.clone(),
            crate::bootstrap::build_floor_evictor::EvictionPacing::from_env(),
        ),
    );
    build_floor_evictor
        .spawn_periodic(crate::bootstrap::build_floor_evictor::sweep_interval_from_env());

    // 8.8 租户配置通知：与 kick 同一个 token_store Redis，`{namespace}:notice` 上的通知转给本节点该租户（`*` 为全部租户）的连接。
    // 放在租户运行时缓存之后：`flare.access` / `flare.release` 通知同时触发下限抬高即断。
    if let Some(redis_url) = access_config.token_store_redis_url.clone() {
        crate::bootstrap::notice_subscriber::spawn_notice_subscriber(
            redis_url,
            access_config
                .token_store_namespace
                .clone()
                .unwrap_or_else(|| "flare".to_string()),
            connection_manager.clone() as Arc<dyn ConnectionManagerTrait>,
            push_port.clone(),
            crate::bootstrap::notice_subscriber::refresh_rps_per_node_from_env(),
            tenant_runtime
                .is_enabled()
                .then(|| build_floor_evictor.clone()),
        );
    }

    // 9. 长连接处理器
    let connection_handler = build_long_connection_handler(
        connection_handler_app.clone(),
        connection_port.clone(),
        route_grpc_pool,
        storage_sync_pool,
        access_config.sync_pull_rate_limit_config(),
        tenant_runtime.clone(),
        realtime_relay.clone(),
        realtime_broadcast,
        message_signer,
        delivery_watch.clone(),
    );

    // 10. 推送领域服务
    let push_domain_service = Arc::new(PushDomainService::new(
        push_port,
        connection_query.clone(),
        conversation_subscriptions.clone(),
        conversation_read_pool.clone(),
        metrics.clone(),
        delivery_watch,
    ));

    // 12. 认证器
    let authenticator =
        build_authenticator(&access_config, tenant_runtime, metrics.clone()).await?;

    // 13. 长连接服务器
    debug!(ws_port = %port_config.ws_port, quic_port = %port_config.quic_port, "Building long connection server");
    let long_connection_server = build_long_connection_server(
        runtime_config,
        port_config.ws_port,
        port_config.quic_port,
        connection_manager.clone(),
        authenticator,
        connection_handler.clone(),
        access_config.clone(),
        push_handle_slot,
    )
    .await
    .with_context(|| "Failed to build long connection server")?;

    info!("Long connection server built successfully");

    // 14. gRPC 处理器
    debug!("Building gRPC handlers");
    let gateway_identity_verifier = match std::env::var("FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY") {
        Ok(key) => Some(
            flare_im_server_runtime::SignedContextVerifier::from_public_key(&key).map_err(
                |_| {
                    flare_im_server_runtime::error::FlareError::system(
                        "invalid FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY for Gateway",
                    )
                },
            )?,
        ),
        Err(std::env::VarError::NotPresent) => {
            tracing::warn!("Gateway GetUserConnections disabled: identity verifier missing");
            None
        }
        Err(std::env::VarError::NotUnicode(_)) => {
            return Err(flare_im_server_runtime::error::FlareError::system(
                "invalid FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY encoding",
            ));
        }
    };
    let access_gateway_grpc_handler = Arc::new(
        AccessGatewayHandler::new(
            Arc::new(PushHandler::new(push_domain_service.clone())),
            Arc::new(ConnectionQueryHandler::new(connection_port.clone())),
            realtime_relay,
        )
        .with_identity_verifier(gateway_identity_verifier),
    );
    debug!("gRPC handlers built successfully");

    // 15. gRPC 地址
    let grpc_addr = format!(
        "{}:{}",
        runtime_config.server.address, port_config.grpc_port
    )
    .parse::<std::net::SocketAddr>()
    .with_context(|| "Invalid gRPC address")?;

    info!("Application context initialized successfully");
    Ok(ApplicationContext {
        metrics_config: access_config.metrics.clone(),
        usage,
        long_connection_server,
        grpc_services: GrpcServices {
            access_gateway_handler: access_gateway_grpc_handler,
            grpc_addr,
        },
        push_domain_service: push_domain_service.clone(),
        gateway_id,
        region,
        zone,
        lease,
        build_reporter,
    })
}
