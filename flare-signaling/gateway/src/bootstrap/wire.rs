//! Wire 风格的依赖注入模块
//!
//! 提供简洁的依赖构建方法，类似 Go 的 Wire 框架

use crate::application::handlers::SendHandler;
use crate::application::handlers::{
    ConnectionDomainService, ConnectionQualityService, PushDomainService,
};
use crate::application::handlers::{ConnectionHandler, ConnectionQueryHandler, PushHandler};
use crate::application::handlers::{
    SendAckDomainService, SendDataDomainService, SendEventDomainService, SendMessageDomainService,
    SyncPullLimiter, SyncPullRateLimitConfig, SyncService,
};
use crate::bootstrap::config::{AccessGatewayConfig, PortConfig};
use crate::domain::aggregate::ConnectionDomainServiceConfig;
use crate::domain::ports::{ConnectionQuery, IConnectionPort};
use crate::infrastructure::adapters::{
    ConnectionContextResolver, RouterAckReportPort, RouterDataCommandPort, RouterEventCommandPort,
    RouterMessageCommandPort, StorageSyncPort,
};
use crate::infrastructure::adapters::{
    ConnectionRepository, ManagerConnectionQuery, PushRepository, SignalingRouteGrpcPool,
    StorageSyncGrpcPool,
};
use crate::interface::consumer::link::LongConnectionHandler;
use crate::interface::grpc::handler::AccessGatewayHandler;
use flare_im_core_service_kit::discovery::GrpcChannelResolver;
use flare_im_core_service_kit::metrics::AccessGatewayMetrics;
use flare_im_core_service_kit::tenant_runtime::TenantRuntimeCache;
use flare_im_server_runtime::Config;
use flare_im_server_runtime::auth::{
    AuthProviderConfig, AuthProviderMode, RedisTokenStore, TokenService, TokenValidator,
    TrustedIssuerConfig, build_http_hook_token_validator, build_token_validator,
};
use flare_im_server_runtime::error::AnyhowContext;
use flare_im_server_runtime::error::Result;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode};
use flare_im_transport::server::builder::flare::{FlareServer, FlareServerBuilder};
use flare_im_transport::server::connection::{ConnectionRegistry, ConnectionRegistryPort};
use std::sync::Arc;
use std::time::Duration;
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
    pub lease: Option<Arc<crate::infrastructure::adapters::gateway_lease_redis::GatewayLeaseWriter>>,
    /// 构建分布上报（没配 token_store Redis 时为 `None`）；startup 把上报循环挂进运行时。
    pub build_reporter:
        Option<Arc<crate::infrastructure::adapters::connection_build_reporter_redis::ConnectionBuildReporter>>,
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
) -> Option<Arc<crate::infrastructure::adapters::gateway_lease_redis::GatewayLeaseWriter>> {
    match flare_im_core_service_kit::gateway::lease::session_redis_url(app_config) {
        Some(url) => {
            let counted = connection_manager.clone();
            match crate::infrastructure::adapters::gateway_lease_redis::GatewayLeaseWriter::open(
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
) -> Option<
    Arc<crate::infrastructure::adapters::connection_build_reporter_redis::ConnectionBuildReporter>,
> {
    match access_config.token_store_redis_url.as_deref() {
        Some(url) => {
            match crate::infrastructure::adapters::connection_build_reporter_redis::ConnectionBuildReporter::open(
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
) -> Arc<dyn crate::domain::ports::IRealtimeBroadcastPort> {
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
        crate::infrastructure::adapters::revoke_subscriber_redis::spawn_revoke_subscriber(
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
) -> (
    PushHandleSlot,
    Arc<crate::application::handlers::DeliveryWatch>,
) {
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
    let delivery_watch = Arc::new(crate::application::handlers::DeliveryWatch::new(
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
        crate::infrastructure::adapters::build_floor_evictor::BuildFloorEvictor::new(
            connection_manager.clone() as Arc<dyn ConnectionRegistryPort>,
            tenant_runtime.clone(),
            metrics.clone(),
            crate::infrastructure::adapters::build_floor_evictor::EvictionPacing::from_env(),
        ),
    );
    build_floor_evictor.spawn_periodic(
        crate::infrastructure::adapters::build_floor_evictor::sweep_interval_from_env(),
    );

    // 8.8 租户配置通知：与 kick 同一个 token_store Redis，`{namespace}:notice` 上的通知转给本节点该租户（`*` 为全部租户）的连接。
    // 放在租户运行时缓存之后：`flare.access` / `flare.release` 通知同时触发下限抬高即断。
    if let Some(redis_url) = access_config.token_store_redis_url.clone() {
        crate::infrastructure::adapters::notice_subscriber_redis::spawn_notice_subscriber(
            redis_url,
            access_config
                .token_store_namespace
                .clone()
                .unwrap_or_else(|| "flare".to_string()),
            connection_manager.clone() as Arc<dyn ConnectionRegistryPort>,
            push_port.clone(),
            crate::infrastructure::adapters::notice_subscriber_redis::refresh_rps_per_node_from_env(
            ),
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
    realtime_relay: Arc<crate::application::handlers::RealtimeControlRelay>,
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
    lease: Option<Arc<crate::infrastructure::adapters::gateway_lease_redis::GatewayLeaseWriter>>,
    build_reporter:
        Option<Arc<crate::infrastructure::adapters::connection_build_reporter_redis::ConnectionBuildReporter>>,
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
    conversation_subscriptions: &Arc<
        crate::application::handlers::ConversationSubscriptionRegistry,
    >,
    conversation_read_pool: &Arc<crate::infrastructure::adapters::ConversationReadGrpcPool>,
    delivery_watch: &Arc<crate::application::handlers::DeliveryWatch>,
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
    connection_handler: Arc<crate::interface::consumer::link::LongConnectionHandler>,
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
    delivery_watch: Arc<crate::application::handlers::DeliveryWatch>,
    conversation_subscriptions: Arc<crate::application::handlers::ConversationSubscriptionRegistry>,
    conversation_read_pool: Arc<crate::infrastructure::adapters::ConversationReadGrpcPool>,
    usage: flare_im_core_usage::UsageReporter,
    connection_handler_app: Arc<ConnectionHandler>,
    push_port: Arc<dyn crate::domain::ports::IPushPort>,
    route_grpc_pool: Arc<SignalingRouteGrpcPool>,
    storage_sync_pool: Arc<StorageSyncGrpcPool>,
    realtime_relay: Arc<crate::application::handlers::RealtimeControlRelay>,
    realtime_broadcast: Arc<dyn crate::domain::ports::IRealtimeBroadcastPort>,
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
        Arc::new(crate::application::handlers::ConversationSubscriptionRegistry::new());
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
    let realtime_relay = Arc::new(crate::application::handlers::RealtimeControlRelay::new(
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

// 处理器构建逻辑

type SharedAuthenticator = Arc<dyn flare_im_transport::server::auth::Authenticator + Send + Sync>;

/// 构建认证器（token 校验 + 租户投影闸门）
pub async fn build_authenticator(
    config: &AccessGatewayConfig,
    tenant_runtime: TenantRuntimeCache,
    metrics: Arc<flare_im_core_service_kit::metrics::AccessGatewayMetrics>,
) -> flare_im_server_runtime::error::Result<SharedAuthenticator> {
    let core_tokens = match config.auth_provider.mode {
        AuthProviderMode::CoreJwt => Some(Arc::new(core_token_service(config)?)),
        AuthProviderMode::HttpHook => None,
    };
    let token_validator = connect_token_validator(
        &config.auth_provider,
        core_tokens,
        &config.trusted_token_issuers,
    )
    .map_err(|err| {
        flare_im_server_runtime::error::FlareError::system(format!(
            "failed to initialize access-gateway auth validator: {err}"
        ))
    })?;
    tracing::info!(
        auth_mode = ?config.auth_provider.mode,
        hook_fallback = config.auth_provider.mode == AuthProviderMode::CoreJwt
            && config.auth_provider.hook_url.is_some(),
        "access-gateway auth validator initialized"
    );

    Ok(Arc::new(
        crate::application::handlers::AuthHandler::new(
            token_validator,
            tenant_runtime,
            config.tenant_policy,
        )
        .with_metrics(metrics),
    ))
}

/// `core_jwt` 模式下本地验签用的 [`TokenService`]：core 密钥，配了 token store 时挂上撤销检查。
fn core_token_service(
    config: &AccessGatewayConfig,
) -> flare_im_server_runtime::error::Result<TokenService> {
    use tracing::{info, warn};

    let token_secret = config.token_secret.as_deref().ok_or_else(|| {
        flare_im_server_runtime::error::FlareError::system(
            "access-gateway token secret is required when auth.mode=core_jwt",
        )
    })?;
    let mut token_service = TokenService::new(
        token_secret.to_string(),
        config.token_issuer.clone(),
        config.token_ttl_seconds,
    );

    if let Some(store_url) = &config.token_store_redis_url {
        // 建连撤销检查复用 TokenService::validate_token 里的 is_revoked。
        // namespace 必须与 api-gateway 的 token_store 一致，否则读不到它写的撤销位。
        let store_result = match config.token_store_namespace.as_deref() {
            Some(ns) => RedisTokenStore::with_namespace(store_url, ns),
            None => RedisTokenStore::new(store_url),
        };
        match store_result {
            Ok(store) => {
                token_service = token_service.with_store(Arc::new(store));
                info!(
                    namespace = config.token_store_namespace.as_deref().unwrap_or("flare"),
                    "token store attached: connect-time revocation check enabled"
                );
            }
            Err(err) => {
                warn!(
                    ?err,
                    "Failed to initialize token store, proceeding without revocation support"
                );
            }
        }
    }

    Ok(token_service)
}

/// 长连接令牌校验器，与 API 网关的构造一致。
///
/// 有 core [`TokenService`]（`core_jwt` 模式）时走共享的 [`build_token_validator`]：先本地验
/// core JWT 与受信 issuer，本地不认、且配了 `auth.hook_url` 时再转问三方验证钩子；没配钩子只做
/// 本地校验。没有（`http_hook` 模式）时每枚令牌都交给钩子。
fn connect_token_validator(
    auth: &AuthProviderConfig,
    core_tokens: Option<Arc<TokenService>>,
    trusted_issuers: &[TrustedIssuerConfig],
) -> flare_im_server_runtime::error::Result<Arc<dyn TokenValidator>> {
    // 基建层的 build_* 返回 anyhow::Result；服务边界统一转为 server_core 错误体系。
    let base = match core_tokens {
        Some(token_service) => build_token_validator(auth, token_service, trusted_issuers),
        None => build_http_hook_token_validator(auth),
    }?;
    // Application keys, when configured, verify end-user tokens before any other layer.
    flare_im_core_service_kit::application_tokens::with_application_keys(base)
}

/// 构建长连接上行处理器
#[allow(clippy::too_many_arguments)]
pub fn build_long_connection_handler(
    connection_handler_app: Arc<ConnectionHandler>,
    connection_port: Arc<dyn IConnectionPort>,
    route_pool: Arc<SignalingRouteGrpcPool>,
    storage_sync_pool: Arc<StorageSyncGrpcPool>,
    sync_pull_rate_limit_config: SyncPullRateLimitConfig,
    tenant_runtime: TenantRuntimeCache,
    realtime_relay: Arc<crate::application::handlers::RealtimeControlRelay>,
    realtime_broadcast: Arc<dyn crate::domain::ports::IRealtimeBroadcastPort>,
    message_signer: flare_im_server_runtime::SignedContextSigner,
    delivery_watch: Arc<crate::application::handlers::DeliveryWatch>,
) -> Arc<LongConnectionHandler> {
    let storage_sync = Arc::new(StorageSyncPort::new(
        storage_sync_pool,
        message_signer.clone(),
    ));
    let event_port: Arc<dyn crate::domain::ports::IEventCommandPort> = Arc::new(
        RouterEventCommandPort::new(route_pool.clone(), message_signer.clone()),
    );
    let message_port: Arc<dyn crate::domain::ports::IMessageCommandPort> = Arc::new(
        RouterMessageCommandPort::new(route_pool.clone(), message_signer.clone()),
    );
    let sync_port: Arc<dyn crate::domain::ports::ISyncPort> = storage_sync;

    let sync_service = Arc::new(
        SyncService::new(sync_port)
            .with_pull_limiter(Arc::new(SyncPullLimiter::new(sync_pull_rate_limit_config)))
            .with_tenant_runtime(tenant_runtime),
    );
    let send_event_service = Arc::new(SendEventDomainService::new(event_port));

    let data_port: Arc<dyn crate::domain::ports::IDataCommandPort> =
        Arc::new(RouterDataCommandPort::new(route_pool.clone()));
    let ack_port: Arc<dyn crate::domain::ports::IAckReportPort> =
        Arc::new(RouterAckReportPort::new(route_pool, message_signer));
    let context_resolver: Arc<dyn crate::domain::ports::IContextResolver> =
        Arc::new(ConnectionContextResolver::new(connection_port));

    let send_handler = Arc::new(SendHandler::new(
        Arc::new(SendMessageDomainService::new(message_port)),
        send_event_service,
        Arc::new(SendDataDomainService::new(
            data_port,
            sync_service,
            realtime_relay,
            realtime_broadcast,
        )),
        Arc::new(SendAckDomainService::new(ack_port, delivery_watch)),
        context_resolver,
    ));

    Arc::new(LongConnectionHandler::new(
        connection_handler_app,
        send_handler,
    ))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use base64::Engine;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use flare_im_server_runtime::auth::{AuthError, TokenValidationRequest};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    use super::*;

    const CORE_SECRET: &str = "connect-validator-test-secret-longer-than-32-bytes";

    fn core_tokens() -> Arc<TokenService> {
        Arc::new(TokenService::new(CORE_SECRET, "flare-im-core", 3600))
    }

    fn core_token(tokens: &TokenService) -> String {
        tokens
            .generate_token("core-user", Some("device-a"), Some("tenant-a"))
            .expect("core token")
    }

    /// IM Server 签发的那类连接令牌：EdDSA 签名，本地 HS256 校验报 `InvalidAlgorithm`。
    fn business_token() -> String {
        let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"EdDSA","typ":"JWT"}"#);
        let claims =
            URL_SAFE_NO_PAD.encode(br#"{"sub":"im-user","iss":"flare-im","exp":4102444800}"#);
        let signature = URL_SAFE_NO_PAD.encode([7u8; 64]);
        format!("{header}.{claims}.{signature}")
    }

    fn request(token: &str) -> TokenValidationRequest {
        TokenValidationRequest {
            token: token.to_string(),
            trace_id: None,
            request_id: None,
            path: None,
            method: None,
        }
    }

    /// 认可任何令牌的验证钩子，返回它的地址和被问的次数。
    async fn accepting_hook() -> (String, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "http://{}/internal/auth/validate",
            listener.local_addr().unwrap()
        );
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let counter = counter.clone();
                tokio::spawn(async move {
                    read_request(&mut socket).await;
                    counter.fetch_add(1, Ordering::SeqCst);
                    let body = r#"{"active":true,"userId":"im-user","tenantId":"tenant-a"}"#;
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                });
            }
        });
        (url, calls)
    }

    /// 读完一个 HTTP 请求（头 + Content-Length 指定的正文）再回应，免得半途关连接。
    async fn read_request(socket: &mut TcpStream) {
        let mut raw = Vec::new();
        let mut chunk = [0u8; 4096];
        loop {
            let read = socket.read(&mut chunk).await.unwrap_or(0);
            if read == 0 {
                return;
            }
            raw.extend_from_slice(&chunk[..read]);
            let text = String::from_utf8_lossy(&raw);
            let Some(head_end) = text.find("\r\n\r\n") else {
                continue;
            };
            let body_len = text[..head_end]
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(name, _)| name.trim().eq_ignore_ascii_case("content-length"))
                .and_then(|(_, value)| value.trim().parse::<usize>().ok())
                .unwrap_or(0);
            if raw.len() >= head_end + 4 + body_len {
                return;
            }
        }
    }

    /// `core_jwt` 配了钩子：本地验不过的业务层令牌转问钩子，钩子认可即放行；core 自签令牌
    /// 仍在本地验过，不去问钩子。
    #[tokio::test]
    async fn core_jwt_with_hook_accepts_tokens_the_hook_vouches_for() {
        let (hook_url, calls) = accepting_hook().await;
        let auth = AuthProviderConfig {
            mode: AuthProviderMode::CoreJwt,
            hook_url: Some(hook_url),
            hook_timeout_ms: 2000,
            ..Default::default()
        };
        let tokens = core_tokens();
        let validator = connect_token_validator(&auth, Some(tokens.clone()), &[]).unwrap();

        let principal = validator
            .validate(request(&business_token()))
            .await
            .expect("the hook vouches for the business token");
        assert_eq!(principal.user_id, "im-user");
        assert_eq!(principal.tenant_id.as_deref(), Some("tenant-a"));
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let principal = validator
            .validate(request(&core_token(&tokens)))
            .await
            .expect("core token");
        assert_eq!(principal.user_id, "core-user");
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "core tokens never reach the hook"
        );
    }

    /// `core_jwt` 没配钩子：只做本地校验，业务层令牌按无效拒绝，core 自签令牌照常放行。
    #[tokio::test]
    async fn core_jwt_without_hook_validates_locally_only() {
        let tokens = core_tokens();
        let validator =
            connect_token_validator(&AuthProviderConfig::default(), Some(tokens.clone()), &[])
                .unwrap();

        let err = validator
            .validate(request(&business_token()))
            .await
            .unwrap_err();
        assert!(matches!(err, AuthError::InvalidToken(_)), "{err}");

        let principal = validator
            .validate(request(&core_token(&tokens)))
            .await
            .expect("core token");
        assert_eq!(principal.user_id, "core-user");
    }
}

// 服务器构建逻辑

/// 使用 Flare 模式构建服务器
///
/// Flare 模式特点：
/// - 只需实现 `ServerEventHandler` trait
/// - 自动消息路由和 ACK 处理
/// - 支持设备管理、认证、多协议等完整功能
#[allow(clippy::too_many_arguments)]
pub fn build_flare_server(
    ws_addr: String,
    quic_addr: Option<String>,
    connection_handler: Arc<LongConnectionHandler>,
    connection_manager: Arc<ConnectionRegistry>,
    device_manager: Arc<flare_im_transport::server::device::DeviceSessions>,
    authenticator: Arc<dyn flare_im_transport::server::auth::Authenticator + Send + Sync>,
    compression_algorithm: flare_im_transport::compression::CompressionAlgorithm,
    encryption_enabled: bool,
    access_config: &AccessGatewayConfig,
    gateway_id: &str,
) -> Result<FlareServer> {
    use flare_im_transport::config_types::{HeartbeatConfig, TransportProtocol};
    use flare_im_transport::protocol::SerializationFormat;

    let event_handler: Arc<dyn flare_im_transport::server::events::handler::ServerEventHandler> =
        connection_handler.clone();

    let mut builder = FlareServerBuilder::new(ws_addr.clone(), event_handler)
        .with_connection_manager(connection_manager)
        .with_device_manager(device_manager)
        .enable_auth()
        .with_authenticator(authenticator)
        .with_auth_timeout(Duration::from_secs(access_config.auth_timeout_secs))
        .with_max_connections(access_config.max_connections)
        // 握手闸门：不设的话用 flare-im-transport 默认 1024，会先于 fd 和
        // max_connections 成为接入瓶颈（压测实测连接数恒定在 1038）。
        .with_max_handshake_concurrency(access_config.max_handshake_concurrency)
        .with_connection_timeout(Duration::from_secs(access_config.connection_timeout_secs))
        .with_heartbeat(
            HeartbeatConfig::new()
                .with_interval(Duration::from_secs(access_config.heartbeat_interval_secs))
                .with_timeout(Duration::from_secs(access_config.heartbeat_timeout_secs)),
        )
        .with_default_format(SerializationFormat::Protobuf)
        .with_default_compression(compression_algorithm)
        // CONNECT_ACK 带给客户端的诊断信息：稳定网关 ID、接入点 ID（配置了才报）。服务端时间与
        // 心跳建议（取上面的心跳间隔）由 flare-im-transport 填；清单 serial 由认证器按应用给出。
        .with_gateway_id(gateway_id);
    if let Some(ap_id) = access_config.ap_id.as_deref() {
        builder = builder.with_ap_id(ap_id);
    }

    // 可选：启用加密
    if encryption_enabled {
        builder = builder.with_default_encryption(
            flare_im_transport::encryption::EncryptionAlgorithm::Aes256Gcm,
        );
    }

    // 协议配置
    if let Some(quic) = quic_addr {
        builder = builder
            .with_protocols(vec![TransportProtocol::WebSocket, TransportProtocol::QUIC])
            .with_protocol_address(TransportProtocol::WebSocket, ws_addr)
            .with_protocol_address(TransportProtocol::QUIC, quic);
    } else {
        builder = builder
            .with_protocols(vec![TransportProtocol::WebSocket])
            .with_protocol_address(TransportProtocol::WebSocket, ws_addr);
    }

    builder.build().map_err(|e| {
        ErrorBuilder::new(
            ErrorCode::InternalError,
            format!("Failed to build FlareServer: {}", e),
        )
        .build_error()
    })
}

/// 构建长连接服务器
#[allow(clippy::too_many_arguments)]
pub async fn build_long_connection_server(
    runtime_config: &flare_im_server_runtime::Config,
    ws_port: u16,
    quic_port: u16,
    connection_manager: Arc<ConnectionRegistry>,
    authenticator: Arc<dyn flare_im_transport::server::auth::Authenticator + Send + Sync>,
    connection_handler: Arc<LongConnectionHandler>,
    access_config: Arc<AccessGatewayConfig>,
    push_handle_slot: PushHandleSlot,
) -> Result<Arc<tokio::sync::Mutex<Option<FlareServer>>>> {
    use tracing::{error, info, warn};

    // 创建设备管理器（平台互斥策略）
    //
    // 同平台互斥只在同一（租户，用户）内生效：租户取自 AuthHandler 写进认证结果的已验证租户，
    // 两个租户里 user_id 相同的用户不会互相顶掉设备。
    use flare_im_transport::device::DeviceConflictStrategyBuilder;
    use flare_im_transport::server::device::DeviceSessions;
    let device_manager = Arc::new(DeviceSessions::new(
        DeviceConflictStrategyBuilder::new()
            .platform_exclusive()
            .build(),
    ));

    let ws_addr = format!("{}:{}", runtime_config.server.address, ws_port);
    let quic_addr = format!("{}:{}", runtime_config.server.address, quic_port);
    // 与服务发现、Online 会话用的是同一个稳定 ID（同一函数、同一输入）
    let gateway_id = access_config.resolve_gateway_id(ws_port)?;

    // 配置压缩和加密
    info!(
        compression_algorithm = ?access_config.compression_algorithm,
        enable_encryption = %access_config.enable_encryption,
        "Reading compression and encryption configuration"
    );

    let compression_algorithm =
        super::config::parse_compression_algorithm(access_config.compression_algorithm.as_deref());

    // 注册加密器（如果启用）
    let encryption_config = super::config::setup_encryption_config(
        access_config.enable_encryption,
        access_config.encryption_key.as_deref(),
    )
    .await;

    info!(
        compression = ?compression_algorithm,
        encryption_enabled = %encryption_config.enabled,
        "Configuration parsed, building FlareServer"
    );

    let server = match build_flare_server(
        ws_addr.clone(),
        Some(quic_addr.clone()),
        connection_handler.clone(),
        connection_manager.clone(),
        device_manager.clone(),
        authenticator.clone(),
        compression_algorithm.clone(),
        encryption_config.enabled,
        access_config.as_ref(),
        &gateway_id,
    ) {
        Ok(server) => server,
        Err(e) => {
            // 判据优先看**端口是否真的占用**，而不是错误文本。
            //
            // 底层 io::Error 在 flare-im-transport 里被格式化成了字符串，ErrorKind 丢失，
            // 所以这里原本只能匹配 "Address already in use"——那是**依赖系统 locale
            // 的英文文案**：换个语言环境或上游改一版措辞，这条降级就静默失效，
            // 网关不再退回 WS-only 而是直接起不来。
            // 端口探测与语言、与上游措辞都无关；文本匹配保留为兜底（探测与真正 bind
            // 之间存在时间窗，端口可能刚好在这期间被占）。
            let error_msg = e.to_string();
            if quic_port_unavailable(&quic_addr)
                || error_msg.contains("Address already in use")
                || error_msg.contains("创建 QUIC 端点失败")
            {
                warn!(quic_addr = %quic_addr, "QUIC port unavailable, falling back to WebSocket-only mode");
                build_flare_server(
                    ws_addr.clone(),
                    None,
                    connection_handler.clone(),
                    connection_manager.clone(),
                    device_manager.clone(),
                    authenticator.clone(),
                    compression_algorithm,
                    encryption_config.enabled,
                    access_config.as_ref(),
                    &gateway_id,
                )?
            } else {
                error!(error = %e, "Failed to build FlareServer");
                return Err(ErrorBuilder::new(
                    ErrorCode::InternalError,
                    format!("Failed to build server: {}", e),
                )
                .build_error());
            }
        }
    };

    // 设置 server handle
    setup_server_components(&connection_manager, Some(&push_handle_slot)).await;

    // 启动服务器
    server.start().await.map_err(|e| {
        error!(error = %e, "Failed to start FlareServer");
        ErrorBuilder::new(
            ErrorCode::InternalError,
            format!("Failed to start server: {}", e),
        )
        .build_error()
    })?;

    info!(ws_addr = %ws_addr, quic_addr = %quic_addr, "Long connection server started");

    Ok(Arc::new(tokio::sync::Mutex::new(Some(server))))
}

/// 设置服务器组件
async fn setup_server_components(
    connection_manager: &Arc<ConnectionRegistry>,
    push_handle_slot: Option<&PushHandleSlot>,
) {
    use flare_im_transport::server::handle::DefaultServerHandle;

    let handle = Arc::new(DefaultServerHandle::new(connection_manager.clone()
        as Arc<dyn flare_im_transport::server::connection::ConnectionRegistryPort>));

    if let Some(slot) = push_handle_slot {
        let mut guard = slot.lock().await;
        *guard = Some(handle.clone());
    }
}

/// QUIC 用的 UDP 端口是否已被占用。
///
/// 只做一次绑定尝试并立刻释放：这是个与语言环境无关的结构化判据，
/// 用来替代对错误文案的字符串匹配。地址解析不了时返回 false —— 那不是
/// 「端口被占」，该让真正的构建流程去报出真实原因。
fn quic_port_unavailable(quic_addr: &str) -> bool {
    use std::net::{ToSocketAddrs, UdpSocket};

    let Ok(mut addrs) = quic_addr.to_socket_addrs() else {
        return false;
    };
    let Some(addr) = addrs.next() else {
        return false;
    };
    match UdpSocket::bind(addr) {
        Ok(_socket) => false, // 立刻 drop，端口随即释放
        Err(err) => err.kind() == std::io::ErrorKind::AddrInUse,
    }
}

#[cfg(test)]
mod quic_port_probe_tests {
    use super::quic_port_unavailable;
    use std::net::UdpSocket;

    #[test]
    fn reports_occupied_port_as_unavailable() {
        let held = UdpSocket::bind("127.0.0.1:0").expect("bind probe port");
        let addr = held.local_addr().expect("local addr").to_string();
        assert!(quic_port_unavailable(&addr), "端口被占用时应判定为不可用");
    }

    #[test]
    fn reports_free_port_as_available() {
        // 先占一个再释放，拿到一个几乎肯定空闲的端口号
        let addr = {
            let probe = UdpSocket::bind("127.0.0.1:0").expect("bind probe port");
            probe.local_addr().expect("local addr").to_string()
        };
        assert!(!quic_port_unavailable(&addr), "端口空闲时不该判定为占用");
    }

    #[test]
    fn unparseable_address_is_not_treated_as_occupied() {
        // 地址不合法不是「端口被占」，该让后续流程报出真实原因
        assert!(!quic_port_unavailable("not-an-address"));
    }
}
