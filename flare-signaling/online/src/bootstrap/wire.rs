//! Wire 风格的依赖注入模块
//!
//! 类似 Go 的 Wire 框架，提供简单的依赖构建方法

use std::sync::Arc;

use redis::Client;

use crate::application::handlers::command::{
    GatewaySweeper, HandoffDispatchConfig, HandoffDispatcher, HandoffQueue, OnlineCommandHandler,
    OnlinePresenceWatcherHandler, OnlineUserHandler, RevocationDispatchConfig,
    RevocationDispatcher, handoff_channel, revocation_channel,
};
use crate::application::handlers::command::{
    OnlineStatusService, SubscriptionService, UserService,
};
use crate::application::handlers::query::OnlineQueryHandler;
use crate::bootstrap::config::OnlineConfig;
use crate::domain::ports::connection_event_publisher::NoopConnectionEventPublisher;
use crate::domain::ports::push_binding::BindingRevocationSink;
use crate::infrastructure::adapters::GrpcPushProxyClient;
use crate::infrastructure::adapters::app_kick_fence::PgAppKickFence;
use crate::infrastructure::adapters::session_redis::{
    RedisConversationRepository, RedisGatewaySweepRepository, RedisPresencePublisher,
    RedisPresenceWatcher, RedisSubscriptionRepository,
};
use crate::infrastructure::adapters::session_revocation_projection::GrpcSessionRevocationProjection;
use crate::interface::grpc::OnlineHandler;
use flare_im_core_service_kit::app_runtime::AppRuntimeCache;
use flare_im_server_runtime::SignedContextVerifier;
use flare_im_server_runtime::error::{ErrorCode, Result, map_infra_error};

/// 单态化后的 gRPC Handler（Redis 实现 + 无事件发布）
pub type WiredOnlineHandler = OnlineHandler<
    RedisConversationRepository,
    RedisSubscriptionRepository,
    RedisPresencePublisher,
    RedisPresenceWatcher,
>;

/// 单态化后的网关宕机清扫器
pub type WiredGatewaySweeper = GatewaySweeper<
    RedisGatewaySweepRepository,
    RedisConversationRepository,
    RedisSubscriptionRepository,
    RedisPresencePublisher,
>;

/// 单态化后的交接上报派发器（Push Proxy gRPC）
pub type WiredHandoffDispatcher = HandoffDispatcher<GrpcPushProxyClient>;

/// 单态化后的推送绑定吊销派发器（Push Proxy gRPC，与交接上报共用同一个客户端）
pub type WiredRevocationDispatcher = RevocationDispatcher<GrpcPushProxyClient>;

/// 应用上下文 - 包含所有已初始化的服务
pub struct ApplicationContext {
    pub online_handler: WiredOnlineHandler,
    pub admin_context: flare_im_core_service_kit::staff_context::RpcContextLayer,
    /// 网关宕机清扫器（单例锁保证多实例只有一个在扫）；bootstrap 把它挂进运行时。
    pub gateway_sweeper: WiredGatewaySweeper,
    /// 网关失联交接的上报派发；没配 Push Proxy 地址时为空，清扫器也不产生交接。
    pub handoff_dispatcher: Option<WiredHandoffDispatcher>,
    /// 推送绑定吊销的派发；没配 Push Proxy 地址时为空，踢线与身份吊销也不提交吊销。
    pub revocation_dispatcher: Option<WiredRevocationDispatcher>,
    pub command_delivery: Option<CommandDelivery>,
}

/// 构建应用上下文
///
/// 类似 Go Wire 的 Initialize 函数，按照依赖顺序构建所有组件
///
/// # 返回
/// * `ApplicationContext` - 构建好的应用上下文
pub async fn initialize(
    online_config: &OnlineConfig,
    consul: &flare_im_core_service_kit::discovery::ConsulAgent,
) -> Result<ApplicationContext> {
    // 2. 创建 Redis 客户端
    let redis_client = Arc::new(Client::open(online_config.redis_url.as_str()).map_err(|e| {
        map_infra_error(e, ErrorCode::NetworkError, "Failed to create Redis client")
    })?);

    // 3. 构建仓储（具体类型，禁止 `Arc<dyn>` + 异步 trait）
    let (conversation_repository, command_delivery) =
        build_conversation_repository(&redis_client, online_config).await?;

    let subscription_repository: Arc<RedisSubscriptionRepository> =
        Arc::new(RedisSubscriptionRepository::new(
            redis_client.clone(),
            online_config.service.online_ttl_seconds,
        ));

    let presence_publisher: Arc<RedisPresencePublisher> =
        Arc::new(RedisPresencePublisher::new(redis_client.clone()));

    let presence_watcher: Arc<RedisPresenceWatcher> =
        Arc::new(RedisPresenceWatcher::new(redis_client.clone()));

    let PushProxyChannels {
        handoff_queue,
        handoff_dispatcher,
        binding_revocations,
        revocation_dispatcher,
    } = push_proxy_channels(online_config, consul)?;

    // 4. 构建领域服务
    let gateway_id = format!("gateway-{}", &uuid::Uuid::new_v4().to_string()[..8]);
    let app_runtime = app_runtime(online_config).await?;
    let online_domain_service = Arc::new(
        OnlineStatusService::<RedisConversationRepository, NoopConnectionEventPublisher>::new(
            conversation_repository.clone(),
            gateway_id,
        )
        .with_app_runtime(
            app_runtime.clone(),
            online_config.service.app_policy,
            online_config.service.max_online_devices_per_user,
        )
        .with_binding_revocations(binding_revocations.clone()),
    );

    let subscription_domain_service = Arc::new(SubscriptionService::new(
        subscription_repository,
        presence_publisher,
    ));

    let user_domain_service = Arc::new(
        UserService::new(conversation_repository.clone())
            .with_binding_revocations(binding_revocations),
    );

    let user_handler = user_handler(
        online_config,
        consul,
        user_domain_service.clone(),
        &app_runtime,
    )
    .await?;
    let presence_watcher_handler =
        Arc::new(OnlinePresenceWatcherHandler::new(presence_watcher.clone()));

    // 5. 构建应用层 handlers
    let command_handler = Arc::new(OnlineCommandHandler::new(
        online_domain_service.clone(),
        subscription_domain_service.clone(),
    ));

    // 网关宕机清扫：与会话同一个 Redis（网关租约与连接索引都在这里），移除走与正常断开同一个命令处理器。
    let gateway_sweeper = GatewaySweeper::new(
        Arc::new(RedisGatewaySweepRepository::new(
            redis_client.as_ref().clone(),
        )),
        command_handler.clone(),
        Arc::new(flare_im_core_service_kit::metrics::OnlineSweeperMetrics::new()),
    )
    .with_handoff_queue(handoff_queue);

    // Query handler: 直接使用基础设施层（查询侧不经过领域层）
    let query_handler = Arc::new(OnlineQueryHandler::new(conversation_repository.clone()));

    // 6. 构建 OnlineService Handler（interface::grpc，仅编排 application handlers）
    let (control_verifier, identity_verifier) = load_rpc_verifiers(&online_config.service)?;
    let admin_context = management_context(identity_verifier.as_ref())?;
    let online_handler = OnlineHandler::new(
        command_handler,
        query_handler,
        user_handler,
        presence_watcher_handler,
    )
    .with_control_verifier(control_verifier)
    .with_identity_verifier(identity_verifier)
    .with_trusted_integrations(
        flare_im_core_service_kit::trusted_integration::TrustedIntegrationPrincipals::from_list(
            &online_config.service.trusted_integration_principals,
        ),
    );

    Ok(ApplicationContext {
        online_handler,
        admin_context,
        gateway_sweeper,
        handoff_dispatcher,
        revocation_dispatcher,
        command_delivery,
    })
}

async fn app_runtime(online_config: &OnlineConfig) -> Result<AppRuntimeCache> {
    Ok(match &online_config.app_runtime_postgres {
        Some((url, max_connections)) => AppRuntimeCache::connect(url, *max_connections)
            .await
            .map_err(|error| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "Online app runtime connection failed: {error}"
                ))
            })?,
        None => AppRuntimeCache::disabled(),
    })
}

fn management_context(
    verifier: Option<&SignedContextVerifier>,
) -> Result<flare_im_core_service_kit::staff_context::RpcContextLayer> {
    use flare_im_core_service_kit::staff_context::{management_rpc_layer, management_rpc_verifier};

    let keys = verifier
        .map(|verifier| verifier.key_set().clone())
        .unwrap_or_else(flare_im_server_runtime::KeySet::empty);
    management_rpc_layer(
        "flare.signaling.online.v1.OnlineAdminService",
        management_rpc_verifier(keys),
    )
}

/// 命令投递所需：会话仓储、命令侧库与审计副作用（没配命令侧库时为空）。
type CommandDelivery = (
    Arc<RedisConversationRepository>,
    Arc<sqlx::PgPool>,
    flare_im_core_service_kit::audit_effects::AuditEffects,
);

/// 会话仓储；配了命令侧库时同时挂上命令池并备好命令投递。
async fn build_conversation_repository(
    redis_client: &Arc<Client>,
    online_config: &OnlineConfig,
) -> Result<(Arc<RedisConversationRepository>, Option<CommandDelivery>)> {
    let command_pool = open_command_pool(online_config)?;
    let mut repository = RedisConversationRepository::new(
        redis_client.clone(),
        redis_session_settings(online_config),
    );
    if let Some(pool) = &command_pool {
        repository = repository.with_command_pool(pool.clone());
    }
    let conversation_repository = Arc::new(repository);
    let command_delivery = if let Some(pool) = command_pool {
        Some((
            conversation_repository.clone(),
            pool,
            flare_im_core_service_kit::audit_effects::AuditEffects::from_url(
                "signaling-online",
                online_config.audit_nats_url.as_deref(),
            )
            .await?,
        ))
    } else {
        None
    };
    Ok((conversation_repository, command_delivery))
}

/// 3. 命令侧库：配了应用运行时库才开（懒连接，小池）。
fn open_command_pool(online_config: &OnlineConfig) -> Result<Option<Arc<sqlx::PgPool>>> {
    let pool = if let Some((url, _)) = &online_config.app_runtime_postgres {
        Some(Arc::new(
            sqlx::postgres::PgPoolOptions::new()
                .max_connections(2)
                .min_connections(0)
                .acquire_timeout(std::time::Duration::from_millis(500))
                .connect_lazy(url)
                .map_err(|_| {
                    flare_im_server_runtime::error::FlareError::system(
                        "invalid Online command store configuration",
                    )
                })?,
        ))
    } else {
        None
    };
    Ok(pool)
}

/// 推送通道的两端：交接上报与绑定吊销各自的队列与派发器（没配 Push Proxy 时全为空）。
struct PushProxyChannels {
    handoff_queue: Option<HandoffQueue>,
    handoff_dispatcher: Option<WiredHandoffDispatcher>,
    binding_revocations: Option<Arc<dyn BindingRevocationSink>>,
    revocation_dispatcher: Option<WiredRevocationDispatcher>,
}

/// 推送通道：配了 Push Proxy 地址才接。交接上报与绑定吊销共用一个客户端（同一条通道、同一把
/// 签名器），各有各的队列与派发任务。调用以 Online 自己的 Service 身份签名，所以地址配了而没有
/// 本 Cell 的签名私钥时拒绝启动，不留一个每次调用都被拒的半配置状态。
/// 用户侧用例：身份吊销先投影到 Capability，调度器踢应用走 Postgres 围栏。
async fn user_handler(
    online_config: &OnlineConfig,
    consul: &flare_im_core_service_kit::discovery::ConsulAgent,
    users: Arc<UserService<RedisConversationRepository>>,
    app_runtime: &AppRuntimeCache,
) -> Result<Arc<OnlineUserHandler<RedisConversationRepository>>> {
    let capability = capability_channel(online_config, consul).await?;
    let fence = app_runtime.kick_fence().map(|fence| {
        Arc::new(PgAppKickFence(fence)) as Arc<dyn crate::domain::ports::AppKickFence>
    });
    Ok(Arc::new(
        OnlineUserHandler::new(
            users,
            Arc::new(GrpcSessionRevocationProjection::new(capability)),
        )
        .with_app_kick_fence(fence),
    ))
}

/// Capability 通道：身份吊销先记进它的令牌投影。
async fn capability_channel(
    online_config: &OnlineConfig,
    consul: &flare_im_core_service_kit::discovery::ConsulAgent,
) -> Result<tonic::transport::Channel> {
    use flare_im_core_service_kit::discovery::{GrpcChannelResolver, RegistryView};
    use flare_im_core_service_kit::service_names::CAPABILITY;
    let fallback = online_config
        .registry
        .static_endpoint(CAPABILITY)
        .unwrap_or_default();
    GrpcChannelResolver::new(consul.clone(), &online_config.registry)
        .connect_with_fallback(CAPABILITY, &fallback)
        .await
        .map_err(flare_im_server_runtime::error::FlareError::system)
}

fn push_proxy_channels(
    online_config: &OnlineConfig,
    consul: &flare_im_core_service_kit::discovery::ConsulAgent,
) -> Result<PushProxyChannels> {
    let signer = flare_im_core_service_kit::signed_read::service_signer(
        "signaling-online",
        online_config
            .service
            .internal_ctx_private_key
            .as_ref()
            .map(|key| key.expose()),
    )?;
    let (handoff_queue, handoff_dispatcher, binding_revocations, revocation_dispatcher) =
        match signer.filter(|_| online_config.service.push_proxy) {
            Some(signer) => {
                let url = push_proxy_authority(&online_config.registry)?;
                // 进程级 gRPC 通道解析器：Online 只经这一个客户端按 authority 取通道。
                let channels = Arc::new(
                    flare_im_core_service_kit::discovery::GrpcChannelResolver::new(
                        consul.clone(),
                        &online_config.registry,
                    ),
                );
                let push_proxy = Arc::new(GrpcPushProxyClient::new(&url, signer, channels)?);
                let (handoff_queue, handoff_dispatcher) =
                    handoff_channel(push_proxy.clone(), HandoffDispatchConfig::default());
                let (revocation_queue, revocation_dispatcher) =
                    revocation_channel(push_proxy, RevocationDispatchConfig::default());
                let binding_revocations: Arc<dyn BindingRevocationSink> =
                    Arc::new(revocation_queue);
                (
                    Some(handoff_queue),
                    Some(handoff_dispatcher),
                    Some(binding_revocations),
                    Some(revocation_dispatcher),
                )
            }
            None => {
                tracing::info!(
                    "push proxy disabled: lost-gateway devices are not handed off to push and push bindings are not revoked on kicks"
                );
                (None, None, None, None)
            }
        };
    Ok(PushProxyChannels {
        handoff_queue,
        handoff_dispatcher,
        binding_revocations,
        revocation_dispatcher,
    })
}

/// Push Proxy 的地址：静态模式查地址簿 `push_proxy`，否则经服务发现。
fn push_proxy_authority(registry: &flare_im_server_runtime::config::Registry) -> Result<String> {
    use flare_im_core_contracts::service_names::PUSH_PROXY;
    use flare_im_core_service_kit::discovery::{RegistryView, discovery_route_authority};
    if registry.static_mode() {
        registry.static_endpoint(PUSH_PROXY)
    } else {
        Ok(discovery_route_authority(PUSH_PROXY))
    }
}

/// Load independent control-ticket and internal context trust domains.
fn load_rpc_verifiers(
    service: &crate::bootstrap::config::SignalingOnlineSection,
) -> Result<(
    Option<flare_im_core_service_kit::control_auth::ControlTicketVerifier>,
    Option<SignedContextVerifier>,
)> {
    let control_verifier =
        flare_im_core_service_kit::control_auth::ControlTicketVerifier::from_config(
            &service.control_issuers,
        )?;
    if control_verifier.is_none() {
        tracing::warn!("control ticket issuers are missing; scheduler requests fail closed");
    }
    let keys_spec = service
        .internal_ctx_public_keys
        .as_ref()
        .map(|k| k.expose());
    let single_key = service.internal_ctx_public_key.as_ref().map(|k| k.expose());
    let identity_verifier = match flare_im_server_runtime::KeySet::from_sources(
        keys_spec, single_key,
    ) {
        Ok(Some(keys)) => Some(SignedContextVerifier::from_key_set(keys)),
        Ok(None) => {
            tracing::warn!(
                "Online session, presence and admin RPCs disabled: internal context verifier missing"
            );
            None
        }
        Err(error) => {
            return Err(flare_im_server_runtime::error::FlareError::system(format!(
                "invalid Cell public key set for Online: {error}"
            )));
        }
    };

    Ok((control_verifier, identity_verifier))
}

use flare_im_core_protocol_grpc::signaling::online::online_admin_service_server::OnlineAdminService;
use flare_im_core_protocol_grpc::signaling::online::online_service_server::OnlineService;
use flare_im_core_protocol_grpc::signaling::online::online_user_service_server::OnlineUserService;
use flare_im_core_protocol_grpc::signaling::online::*;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

#[tonic::async_trait]
impl OnlineService for WiredOnlineHandler {
    async fn login(
        &self,
        request: Request<LoginRequest>,
    ) -> std::result::Result<Response<LoginResponse>, Status> {
        self.handle_login(request).await
    }

    async fn logout(
        &self,
        request: Request<LogoutRequest>,
    ) -> std::result::Result<Response<LogoutResponse>, Status> {
        self.handle_logout(request).await
    }

    async fn heartbeat(
        &self,
        request: Request<HeartbeatRequest>,
    ) -> std::result::Result<Response<HeartbeatResponse>, Status> {
        self.handle_heartbeat(request).await
    }

    async fn report_device_state(
        &self,
        request: Request<ReportDeviceStateRequest>,
    ) -> std::result::Result<Response<ReportDeviceStateResponse>, Status> {
        self.handle_report_device_state(request).await
    }

    async fn get_online_status(
        &self,
        request: Request<GetOnlineStatusRequest>,
    ) -> std::result::Result<Response<GetOnlineStatusResponse>, Status> {
        self.handle_get_online_status(request).await
    }

    type WatchPresenceStream = ReceiverStream<std::result::Result<PresenceEvent, Status>>;

    async fn watch_presence(
        &self,
        request: Request<WatchPresenceRequest>,
    ) -> std::result::Result<Response<Self::WatchPresenceStream>, Status> {
        self.handle_watch_presence(request).await
    }

    async fn get_user_presence(
        &self,
        request: Request<GetUserPresenceRequest>,
    ) -> std::result::Result<Response<GetUserPresenceResponse>, Status> {
        self.handle_get_user_presence(request).await
    }

    async fn batch_get_user_presence(
        &self,
        request: Request<BatchGetUserPresenceRequest>,
    ) -> std::result::Result<Response<BatchGetUserPresenceResponse>, Status> {
        self.handle_batch_get_user_presence(request).await
    }

    type SubscribeUserPresenceStream =
        ReceiverStream<std::result::Result<UserPresenceEvent, Status>>;

    async fn subscribe_user_presence(
        &self,
        request: Request<SubscribeUserPresenceRequest>,
    ) -> std::result::Result<Response<Self::SubscribeUserPresenceStream>, Status> {
        self.handle_subscribe_user_presence(request).await
    }

    async fn list_user_devices(
        &self,
        request: Request<ListUserDevicesRequest>,
    ) -> std::result::Result<Response<ListUserDevicesResponse>, Status> {
        self.handle_list_user_devices(request).await
    }

    async fn self_kick_device(
        &self,
        request: Request<KickDeviceRequest>,
    ) -> std::result::Result<Response<KickDeviceResponse>, Status> {
        self.handle_self_kick_device(request).await
    }

    async fn kick_app(
        &self,
        request: Request<KickAppRequest>,
    ) -> std::result::Result<Response<KickAppResponse>, Status> {
        self.handle_kick_app(request).await
    }

    async fn get_device(
        &self,
        request: Request<GetDeviceRequest>,
    ) -> std::result::Result<Response<GetDeviceResponse>, Status> {
        self.handle_get_device(request).await
    }
}

#[tonic::async_trait]
impl OnlineAdminService for WiredOnlineHandler {
    async fn admin_list_user_devices(
        &self,
        request: Request<AdminListUserDevicesRequest>,
    ) -> std::result::Result<Response<AdminUserDevices>, Status> {
        self.handle_admin_list_user_devices(request).await
    }

    async fn admin_get_user_presence(
        &self,
        request: Request<AdminGetUserPresenceRequest>,
    ) -> std::result::Result<Response<AdminUserPresence>, Status> {
        self.handle_admin_get_user_presence(request).await
    }

    async fn admin_kick_user(
        &self,
        request: Request<AdminKickUserRequest>,
    ) -> std::result::Result<Response<AdminUserKickResult>, Status> {
        self.handle_admin_kick_user(request).await
    }

    async fn admin_kick_device(
        &self,
        request: Request<AdminKickDeviceRequest>,
    ) -> std::result::Result<Response<AdminDeviceKickResult>, Status> {
        self.handle_admin_kick_device(request).await
    }

    async fn admin_kick_app(
        &self,
        request: Request<AdminKickAppRequest>,
    ) -> std::result::Result<Response<AdminAppKickResult>, Status> {
        self.handle_admin_kick_app(request).await
    }
}

#[tonic::async_trait]
impl flare_im_core_protocol_grpc::auth_revoke::auth_revocation_service_server::AuthRevocationService
    for WiredOnlineHandler
{
    async fn revoke_identity_sessions(
        &self,
        request: Request<flare_im_core_protocol_grpc::auth_revoke::RevokeIdentitySessionsRequest>,
    ) -> std::result::Result<
        Response<flare_im_core_protocol_grpc::auth_revoke::RevokeIdentitySessionsResponse>,
        Status,
    > {
        self.handle_revoke_identity_sessions(request).await
    }
}

fn redis_session_settings(
    config: &OnlineConfig,
) -> crate::infrastructure::adapters::session_redis::RedisSessionSettings {
    crate::infrastructure::adapters::session_redis::RedisSessionSettings {
        ttl_seconds: config.service.online_ttl_seconds,
        redis_url: config.redis_url.clone(),
        kick_redis_url: config.kick_redis_url.clone(),
        kick_channel: config.service.kick_channel.clone(),
    }
}

#[tonic::async_trait]
impl OnlineUserService for WiredOnlineHandler {
    async fn get_presence(
        &self,
        request: Request<GetUserPresenceRequest>,
    ) -> std::result::Result<Response<GetUserPresenceResponse>, Status> {
        self.handle_get_user_presence(request).await
    }

    async fn list_devices(
        &self,
        request: Request<ListUserDevicesRequest>,
    ) -> std::result::Result<Response<ListUserDevicesResponse>, Status> {
        self.handle_list_user_devices(request).await
    }

    async fn get_device(
        &self,
        request: Request<UserDeviceRequest>,
    ) -> std::result::Result<Response<GetDeviceResponse>, Status> {
        let (_, claims) = self.verified_identity(&request)?;
        self.handle_get_device(request.map(|input| GetDeviceRequest {
            user_id: claims.actor_id,
            device_id: input.device_id,
        }))
        .await
    }

    async fn batch_get_presence(
        &self,
        request: Request<BatchGetUserPresenceRequest>,
    ) -> std::result::Result<Response<BatchGetUserPresenceResponse>, Status> {
        self.handle_batch_get_user_presence(request).await
    }

    async fn watch_presence(
        &self,
        request: Request<WatchUserPresenceRequest>,
    ) -> std::result::Result<Response<WatchUserPresenceResponse>, Status> {
        self.handle_watch_user_presence(request).await
    }

    async fn kick_device(
        &self,
        request: Request<UserKickDeviceRequest>,
    ) -> std::result::Result<Response<KickDeviceResponse>, Status> {
        let (_, claims) = self.verified_identity(&request)?;
        self.handle_self_kick_device(request.map(|input| KickDeviceRequest {
            user_id: claims.actor_id,
            device_id: input.device_id,
            reason: input.reason,
        }))
        .await
    }

    async fn logout(
        &self,
        request: Request<UserLogoutRequest>,
    ) -> std::result::Result<Response<LogoutResponse>, Status> {
        let (_, claims) = self.verified_identity(&request)?;
        self.handle_logout(request.map(|input| LogoutRequest {
            user_id: claims.actor_id,
            conversation_id: input.conversation_id,
        }))
        .await
    }
}
