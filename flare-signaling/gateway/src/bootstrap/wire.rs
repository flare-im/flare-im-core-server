//! Wire 风格的依赖注入模块
//!
//! 提供简洁的依赖构建方法，类似 Go 的 Wire 框架

use flare_im_core_service_kit::discovery::GrpcChannelResolver;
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
use flare_im_transport::server::connection::{ConnectionRegistry, ConnectionRegistryPort};
use tokio::sync::Mutex;

/// gRPC 服务集合
pub struct GrpcServices {
    pub access_gateway_handler: Arc<AccessGatewayHandler>,
    pub grpc_addr: std::net::SocketAddr,
}

/// 长连接服务器启动后才填入的推送句柄槽位。
type PushHandleSlot = Arc<Mutex<Option<Arc<dyn flare_im_transport::server::handle::ServerHandle>>>>;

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
    consul: &flare_im_core_service_kit::discovery::ConsulAgent,
    runtime_config: &Config,
    port_config: PortConfig,
) -> Result<ApplicationContext> {
    let access_config = Arc::new(AccessGatewayConfig::load(app_config)?);

    // 2. 获取 gateway_id、region 与 zone。ID 必须稳定：生产缺失拒绝启动，其余环境取主机名 + WS 端口。
    let gateway_id = access_config.resolve_gateway_id(port_config.ws_port)?;
    let region = access_config.region.clone();
    let zone = access_config.zone.clone();

    log_gateway_placement(&gateway_id, &region, &zone);

    // 进程级 gRPC 通道解析器：Online、Conversation、Route、Storage/Sync 与 Push Proxy 的连接池共用。
    let channels = Arc::new(GrpcChannelResolver::new(consul.clone()));
    let ConnectionLayer {
        metrics,
        connection_manager,
        lease,
        build_reporter,
        connection_query,
        message_signer,
        connection_port,
    } = build_connection_layer(
        app_config,
        &access_config,
        &gateway_id,
        &region,
        &zone,
        &channels,
    )
    .await?;

    let delivery = build_delivery_layer(
        consul,
        app_config,
        &access_config,
        &gateway_id,
        &message_signer,
        &metrics,
        &connection_port,
        &channels,
    )
    .await?;

    // 8.6 租户运行时投影；8.7 / 8.8 下限抬高即断与租户配置通知（见 spawn_build_floor_eviction）。
    let tenant_runtime = connect_tenant_runtime(&access_config).await?;
    spawn_build_floor_eviction(
        &access_config,
        &connection_manager,
        &tenant_runtime,
        &metrics,
        &delivery.push_port,
    );

    // 9. 长连接处理器
    let connection_handler = build_long_connection_handler(
        delivery.connection_handler_app.clone(),
        connection_port.clone(),
        delivery.route_grpc_pool,
        delivery.storage_sync_pool,
        access_config.sync_pull_rate_limit_config(),
        tenant_runtime.clone(),
        delivery.realtime_relay.clone(),
        delivery.realtime_broadcast,
        message_signer,
        delivery.delivery_watch.clone(),
    );

    // 10. 推送领域服务
    let push_domain_service = Arc::new(PushDomainService::new(
        delivery.push_port,
        connection_query.clone(),
        delivery.conversation_subscriptions.clone(),
        delivery.conversation_read_pool.clone(),
        metrics.clone(),
        delivery.delivery_watch,
        Arc::new(crate::infrastructure::adapters::ProtoDownlinkEncoder),
    ));

    // 12–13. 认证器与长连接服务器
    let long_connection_server = build_authenticated_server(
        runtime_config,
        &port_config,
        &access_config,
        tenant_runtime,
        &metrics,
        &connection_manager,
        connection_handler,
        delivery.push_handle_slot,
    )
    .await?;

    // 14–15. gRPC 处理器与地址
    let grpc_services = build_grpc_services(
        runtime_config,
        &port_config,
        &push_domain_service,
        &connection_port,
        delivery.realtime_relay,
    )?;

    tracing::info!("Application context initialized successfully");
    Ok(ApplicationContext {
        metrics_config: access_config.metrics.clone(),
        usage: delivery.usage,
        long_connection_server,
        grpc_services,
        push_domain_service: push_domain_service.clone(),
        gateway_id,
        region,
        zone,
        lease,
        build_reporter,
    })
}

/// 4a. 网关租约：必须在长连接服务器开始接受连接（第 13 步）之前，把上一个进程遗留的连接集合
/// 交给 Online 清扫器、并写下第一份租约。没配 Online 会话 Redis 时不启用，行为与以前一致。
async fn open_gateway_lease(
    app_config: &flare_im_core_service_kit::config::FlareAppConfig,
    gateway_id: &str,
    region: &Option<String>,
    zone: &Option<String>,
    connection_manager: &Arc<ConnectionRegistry>,
) -> Option<Arc<crate::bootstrap::gateway_lease::GatewayLeaseWriter>> {
    match flare_im_core_service_kit::gateway::lease::session_redis_url(app_config) {
        Some(url) => {
            let counted = connection_manager.clone();
            match crate::bootstrap::gateway_lease::GatewayLeaseWriter::open(
                &url,
                gateway_id.to_string(),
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
    }
}

/// 4a'. 构建分布上报：写进 token_store Redis（capability 从同一个 Redis 汇总），没配时不上报。
fn open_build_reporter(
    access_config: &AccessGatewayConfig,
    gateway_id: &str,
    metrics: &Arc<AccessGatewayMetrics>,
) -> Option<Arc<crate::bootstrap::connection_build_reporter::ConnectionBuildReporter>> {
    match access_config.token_store_redis_url.as_deref() {
        Some(url) => {
            match crate::bootstrap::connection_build_reporter::ConnectionBuildReporter::open(
                url,
                gateway_id.to_string(),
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
    }
}

/// 读取网关签名内部上下文用的私钥。
fn load_message_signer() -> Result<flare_im_server_runtime::SignedContextSigner> {
    let signer = match std::env::var("FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY") {
        Ok(key) => {
            flare_im_server_runtime::SignedContextSigner::from_private_key(&key).map_err(|_| {
                flare_im_server_runtime::error::FlareError::system(
                    "invalid FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY for signaling gateway",
                )
            })?
        }
        Err(std::env::VarError::NotPresent) => {
            return Err(flare_im_server_runtime::error::FlareError::system(
                "the signaling gateway needs FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY",
            ));
        }
        Err(std::env::VarError::NotUnicode(_)) => {
            return Err(flare_im_server_runtime::error::FlareError::system(
                "invalid FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY encoding",
            ));
        }
    };
    Ok(signer)
}

/// 广播给其余网关节点。会话订阅表是本节点局部的，不广播的话，对端在另一台网关上就永远看不到
/// 「正在输入」。没有注册中心时没有对等节点可广播，本地直转已经覆盖了全部在线订阅者。
async fn build_realtime_broadcast(
    app_config: &flare_im_core_service_kit::config::FlareAppConfig,
    consul: &flare_im_core_service_kit::discovery::ConsulAgent,
    gateway_id: &str,
    message_signer: &flare_im_server_runtime::SignedContextSigner,
) -> Arc<dyn crate::domain::service::IRealtimeBroadcastPort> {
    let service_name = flare_im_core_service_kit::service_names::get_service_name(
        flare_im_core_service_kit::service_names::ACCESS_GATEWAY,
    );
    match flare_im_core_service_kit::discovery::build_gateway_router_from_app_config(
        consul,
        app_config,
        &service_name,
        None,
    )
    .await
    {
        Ok(router) => Arc::new(
            crate::infrastructure::adapters::GatewayRealtimeBroadcast::new(
                router,
                gateway_id.to_string(),
                message_signer.clone(),
            ),
        ),
        Err(err) => {
            // 有损信号不值得让网关起不来：退回单节点行为并说清楚，而不是静默。
            tracing::warn!(
                ?err,
                "realtime control cross-node relay disabled: gateway router unavailable"
            );
            Arc::new(crate::infrastructure::adapters::NoRealtimeBroadcast)
        }
    }
}

/// 8.6 租户运行时投影（tenants 表）：认证闸门 + sync 拉取配额共用一份缓存。
/// 没配库就退化为「不校验状态、配额回落全局」；strict 无库已在配置层拒绝启动。
async fn connect_tenant_runtime(
    access_config: &AccessGatewayConfig,
) -> Result<flare_im_core_service_kit::tenant_runtime::TenantRuntimeCache> {
    use tracing::info;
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
    Ok(tenant_runtime)
}

/// 读取校验内部调用方身份的公钥；缺失时只关掉 GetUserConnections。
fn load_gateway_identity_verifier() -> Result<Option<flare_im_server_runtime::SignedContextVerifier>>
{
    let verifier = match std::env::var("FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY") {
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
    Ok(verifier)
}

fn log_gateway_placement(gateway_id: &str, region: &Option<String>, zone: &Option<String>) {
    use tracing::info;
    info!(gateway_id = %gateway_id, "Gateway initialized");
    if let Some(r) = region {
        info!(region = %r, "Gateway region configured");
    }
    if let Some(z) = zone {
        info!(zone = %z, "Gateway zone configured");
    }
}

/// 4b. 撤销即断：若配了 token_store，订阅 kick 频道，收到撤销的 user_id 就关本地该用户连接。
fn spawn_kick_revocation(
    access_config: &AccessGatewayConfig,
    connection_manager: &Arc<ConnectionRegistry>,
    gateway_id: &str,
) {
    if let Some(redis_url) = access_config.token_store_redis_url.clone() {
        let namespace = access_config
            .token_store_namespace
            .clone()
            .unwrap_or_else(|| "flare".to_string());
        crate::bootstrap::revoke_subscriber::spawn_revoke_subscriber(
            redis_url,
            namespace,
            connection_manager.clone() as Arc<dyn ConnectionRegistryPort>,
            gateway_id.to_string(),
        );
    }
}

fn build_connection_port(
    app_config: &flare_im_core_service_kit::config::FlareAppConfig,
    access_config: &AccessGatewayConfig,
    connection_manager: &Arc<ConnectionRegistry>,
    message_signer: &flare_im_server_runtime::SignedContextSigner,
    channels: &Arc<flare_im_core_service_kit::discovery::GrpcChannelResolver>,
) -> Result<Arc<dyn IConnectionPort>> {
    let connection_port: Arc<dyn IConnectionPort> = Arc::new(
        ConnectionRepository::new(
            connection_manager.clone() as Arc<dyn ConnectionRegistryPort>,
            access_config.default_tenant_id.clone(),
            message_signer.clone(),
            Arc::clone(channels),
        )
        .with_static_online_endpoint(ConnectionRepository::resolve_online_static_endpoint(
            app_config,
            app_config.uses_static_registry(),
        )?),
    );
    Ok(connection_port)
}

/// 6a. 送达确认跟踪：按连接记未确认的可提示下行帧，确认超时或链路断开时把提示交接给推送通道
/// （经 Push Proxy 上报）。探活与关连接走 `ServerHandle`，槽位在第 13 步长连接服务器启动时填入；
/// 那之前没有连接，也就没有要探的。
fn start_delivery_watch(
    access_config: &AccessGatewayConfig,
    gateway_id: &str,
    message_signer: &flare_im_server_runtime::SignedContextSigner,
    metrics: &Arc<AccessGatewayMetrics>,
    quality_service: Arc<ConnectionQualityService>,
    channels: &Arc<flare_im_core_service_kit::discovery::GrpcChannelResolver>,
) -> (PushHandleSlot, Arc<crate::domain::service::DeliveryWatch>) {
    let push_handle_slot: PushHandleSlot = Arc::new(Mutex::new(None));
    let handoff_reporter: Arc<dyn crate::domain::ports::IDeviceHandoffPort> = Arc::new(
        crate::infrastructure::adapters::PushProxyHandoffReporter::spawn(
            Arc::new(crate::infrastructure::adapters::PushProxyGrpcPool::new(
                Arc::clone(channels),
            )),
            message_signer.clone(),
            metrics.clone(),
        ),
    );
    let delivery_watch = Arc::new(crate::domain::service::DeliveryWatch::new(
        gateway_id.to_string(),
        access_config.delivery_watch_config(),
        handoff_reporter,
        Arc::new(crate::infrastructure::adapters::ServerHandleLinkProbe::new(
            push_handle_slot.clone(),
        )),
        quality_service,
        metrics.clone(),
    ));
    delivery_watch.spawn();
    (push_handle_slot, delivery_watch)
}

/// 8.7 下限抬高即断：版本门禁只在 CONNECT 判；应用的 client_policy 之后抬高下限时，
/// 已在线、CONNECT 会被拒的连接收到同一个 UPGRADE_REQUIRED 后断开（按通知即时扫 + 周期扫，限速分摊）。
fn spawn_build_floor_eviction(
    access_config: &AccessGatewayConfig,
    connection_manager: &Arc<ConnectionRegistry>,
    tenant_runtime: &flare_im_core_service_kit::tenant_runtime::TenantRuntimeCache,
    metrics: &Arc<AccessGatewayMetrics>,
    push_port: &Arc<dyn crate::domain::ports::IPushPort>,
) {
    let build_floor_evictor = Arc::new(
        crate::bootstrap::build_floor_evictor::BuildFloorEvictor::new(
            connection_manager.clone() as Arc<dyn ConnectionRegistryPort>,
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
            connection_manager.clone() as Arc<dyn ConnectionRegistryPort>,
            push_port.clone(),
            crate::bootstrap::notice_subscriber::refresh_rps_per_node_from_env(),
            tenant_runtime
                .is_enabled()
                .then(|| build_floor_evictor.clone()),
        );
    }
}

/// 14–15. gRPC 处理器与监听地址。
fn build_grpc_services(
    runtime_config: &Config,
    port_config: &PortConfig,
    push_domain_service: &Arc<PushDomainService>,
    connection_port: &Arc<dyn IConnectionPort>,
    realtime_relay: Arc<crate::domain::service::RealtimeControlRelay>,
) -> Result<GrpcServices> {
    use tracing::debug;
    debug!("Building gRPC handlers");
    let gateway_identity_verifier = load_gateway_identity_verifier()?;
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
    Ok(GrpcServices {
        access_gateway_handler: access_gateway_grpc_handler,
        grpc_addr,
    })
}

/// 3–5 步的产物：指标、连接管理器及其上挂的租约 / 上报 / 撤销订阅、连接查询与端口。
struct ConnectionLayer {
    metrics: Arc<AccessGatewayMetrics>,
    connection_manager: Arc<ConnectionRegistry>,
    lease: Option<Arc<crate::bootstrap::gateway_lease::GatewayLeaseWriter>>,
    build_reporter:
        Option<Arc<crate::bootstrap::connection_build_reporter::ConnectionBuildReporter>>,
    connection_query: Arc<dyn ConnectionQuery>,
    message_signer: flare_im_server_runtime::SignedContextSigner,
    connection_port: Arc<dyn IConnectionPort>,
}

async fn build_connection_layer(
    app_config: &flare_im_core_service_kit::config::FlareAppConfig,
    access_config: &AccessGatewayConfig,
    gateway_id: &String,
    region: &Option<String>,
    zone: &Option<String>,
    channels: &Arc<flare_im_core_service_kit::discovery::GrpcChannelResolver>,
) -> Result<ConnectionLayer> {
    use tracing::debug;

    // 3. 初始化指标
    let metrics = Arc::new(AccessGatewayMetrics::new());
    debug!("Prometheus metrics initialized");

    // 4. 构建连接管理器
    let connection_manager = Arc::new(ConnectionRegistry::new());

    // 4a. 网关租约（见 open_gateway_lease）。
    let lease = open_gateway_lease(app_config, gateway_id, region, zone, &connection_manager).await;

    // 4a'. 构建分布上报（见 open_build_reporter）。
    let build_reporter = open_build_reporter(access_config, gateway_id, &metrics);

    // 4b. 撤销即断（见 spawn_kick_revocation）。
    spawn_kick_revocation(access_config, &connection_manager, gateway_id);

    // 5. 连接查询和端口
    let connection_query: Arc<dyn ConnectionQuery> = Arc::new(ManagerConnectionQuery::new(
        connection_manager.clone() as Arc<dyn ConnectionRegistryPort>,
        access_config.default_tenant_id.clone(),
    ));

    // Only this token-authenticated ingress may sign User context for Online
    // login, heartbeat and logout. The same key serves the already-bound
    // message ingress path; callers must prove connection provenance.
    let message_signer = load_message_signer()?;

    let connection_port = build_connection_port(
        app_config,
        access_config,
        &connection_manager,
        &message_signer,
        channels,
    )?;
    Ok(ConnectionLayer {
        metrics,
        connection_manager,
        lease,
        build_reporter,
        connection_query,
        message_signer,
        connection_port,
    })
}

/// 6. 连接领域服务与连接应用处理器。
#[allow(clippy::too_many_arguments)]
fn build_connection_handler_app(
    connection_port: &Arc<dyn IConnectionPort>,
    quality_service: Arc<ConnectionQualityService>,
    gateway_id: &str,
    metrics: &Arc<AccessGatewayMetrics>,
    conversation_subscriptions: &Arc<crate::domain::service::ConversationSubscriptionRegistry>,
    conversation_read_pool: &Arc<crate::infrastructure::adapters::ConversationReadGrpcPool>,
    delivery_watch: &Arc<crate::domain::service::DeliveryWatch>,
    usage: &flare_im_core_usage::UsageReporter,
) -> Arc<ConnectionHandler> {
    let session_domain_service = Arc::new(ConnectionDomainService::new(
        connection_port.clone(),
        quality_service,
        ConnectionDomainServiceConfig {
            gateway_id: gateway_id.to_string(),
        },
    ));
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
    connection_handler_app
}

/// 12–13. 认证器与长连接服务器。
#[allow(clippy::too_many_arguments)]
async fn build_authenticated_server(
    runtime_config: &Config,
    port_config: &PortConfig,
    access_config: &Arc<AccessGatewayConfig>,
    tenant_runtime: flare_im_core_service_kit::tenant_runtime::TenantRuntimeCache,
    metrics: &Arc<AccessGatewayMetrics>,
    connection_manager: &Arc<ConnectionRegistry>,
    connection_handler: Arc<crate::interface::link::LongConnectionHandler>,
    push_handle_slot: PushHandleSlot,
) -> Result<Arc<Mutex<Option<flare_im_transport::server::builder::flare::FlareServer>>>> {
    use tracing::{debug, info};
    // 12. 认证器
    let authenticator = build_authenticator(access_config, tenant_runtime, metrics.clone()).await?;

    // 13. 长连接服务器
    debug!(ws_port = %port_config.ws_port, quic_port = %port_config.quic_port, "Building long connection server");
    let long_connection_server = build_long_connection_server(
        runtime_config,
        port_config.ws_port,
        port_config.quic_port,
        connection_manager.clone(),
        authenticator,
        connection_handler,
        access_config.clone(),
        push_handle_slot,
    )
    .await
    .with_context(|| "Failed to build long connection server")?;
    info!("Long connection server built successfully");
    Ok(long_connection_server)
}

/// 6–8 步的产物：送达确认、会话订阅与读池、连接应用处理器、推送端口与下游 gRPC 池。
struct DeliveryLayer {
    push_handle_slot: PushHandleSlot,
    delivery_watch: Arc<crate::domain::service::DeliveryWatch>,
    conversation_subscriptions: Arc<crate::domain::service::ConversationSubscriptionRegistry>,
    conversation_read_pool: Arc<crate::infrastructure::adapters::ConversationReadGrpcPool>,
    usage: flare_im_core_usage::UsageReporter,
    connection_handler_app: Arc<ConnectionHandler>,
    push_port: Arc<dyn crate::domain::ports::IPushPort>,
    route_grpc_pool: Arc<SignalingRouteGrpcPool>,
    storage_sync_pool: Arc<StorageSyncGrpcPool>,
    realtime_relay: Arc<crate::domain::service::RealtimeControlRelay>,
    realtime_broadcast: Arc<dyn crate::domain::service::IRealtimeBroadcastPort>,
}

async fn build_delivery_layer(
    consul: &flare_im_core_service_kit::discovery::ConsulAgent,
    app_config: &flare_im_core_service_kit::config::FlareAppConfig,
    access_config: &AccessGatewayConfig,
    gateway_id: &str,
    message_signer: &flare_im_server_runtime::SignedContextSigner,
    metrics: &Arc<AccessGatewayMetrics>,
    connection_port: &Arc<dyn IConnectionPort>,
    channels: &Arc<flare_im_core_service_kit::discovery::GrpcChannelResolver>,
) -> Result<DeliveryLayer> {
    // 6. 连接质量（连接领域服务在 build_connection_handler_app 里装配）
    let quality_service = Arc::new(ConnectionQualityService::new());

    // 6a. 送达确认跟踪（见 start_delivery_watch）。
    let (push_handle_slot, delivery_watch) = start_delivery_watch(
        access_config,
        gateway_id,
        message_signer,
        metrics,
        quality_service.clone(),
        channels,
    );

    // 会话级在线订阅注册表（统一读扩散地基）：组合根创建、共享单例，注入连接/投递/订阅路径。
    let conversation_subscriptions =
        Arc::new(crate::domain::service::ConversationSubscriptionRegistry::new());
    // Conversation 读客户端池：登录 eager 订阅用户会话列表。
    let static_read_endpoints = crate::infrastructure::adapters::StaticReadEndpoints::resolve(
        app_config,
        app_config.uses_static_registry(),
    )?;
    let conversation_read_pool = Arc::new(
        crate::infrastructure::adapters::ConversationReadGrpcPool::new(
            message_signer.clone(),
            Arc::clone(channels),
        )
        .with_static_endpoint(static_read_endpoints.conversation),
    );

    let usage = flare_im_core_usage::UsageReporter::from_env("flare-signaling-gateway").await?;
    let connection_handler_app = build_connection_handler_app(
        connection_port,
        quality_service,
        gateway_id,
        metrics,
        &conversation_subscriptions,
        &conversation_read_pool,
        &delivery_watch,
        &usage,
    );

    // 7. Push 端口
    let push_port: Arc<dyn crate::domain::ports::IPushPort> =
        Arc::new(PushRepository::new(push_handle_slot.clone()));

    // 8. gRPC 连接池
    let route_grpc_pool = Arc::new(
        SignalingRouteGrpcPool::new(Arc::clone(channels))
            .with_static_endpoint(static_read_endpoints.route),
    );
    let storage_sync_pool = Arc::new(
        StorageSyncGrpcPool::new(Arc::clone(channels)).with_static_endpoints(
            static_read_endpoints.storage_reader,
            static_read_endpoints.sync,
        ),
    );

    // 8.5 轻量信令直转：一份实现，上行路径与对等节点的 RelayRealtimeControl 共用。
    let realtime_relay = Arc::new(crate::domain::service::RealtimeControlRelay::new(
        conversation_subscriptions.clone(),
        push_port.clone(),
    ));
    let realtime_broadcast =
        build_realtime_broadcast(app_config, consul, gateway_id, message_signer).await;
    Ok(DeliveryLayer {
        push_handle_slot,
        delivery_watch,
        conversation_subscriptions,
        conversation_read_pool,
        usage,
        connection_handler_app,
        push_port,
        route_grpc_pool,
        storage_sync_pool,
        realtime_relay,
        realtime_broadcast,
    })
}
