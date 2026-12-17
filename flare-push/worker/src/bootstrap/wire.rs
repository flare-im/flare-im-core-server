//! Wire 风格依赖注入：组装 Push Worker 相关组件

use std::sync::Arc;

use flare_im_server_runtime::error::Result;
use flare_im_server_runtime::mq::NatsConsumerConfig;
use flare_im_server_runtime::{ErrorCode, FlareError};

use flare_im_core_contracts::service_names::SIGNALING_ONLINE;
use flare_im_core_service_kit::discovery::{
    RegistryView, build_gateway_router, connect_grpc_channel_lazy,
};
use flare_im_core_service_kit::metrics::PushWorkerMetrics;
use flare_im_core_service_kit::push_delivery::{
    AttestedRecordHandler, BrokerRecordIdentity, PushDeliveryMode,
};
use flare_im_server_runtime::mq::consumer::ConsumerConfig;
use flare_im_server_runtime::mq::consumer::MessageHandler;
use flare_im_server_runtime::mq::consumer::TopicDispatcher;
use flare_im_server_runtime::mq::consumer::dispatcher::Dispatcher;

use crate::application::GatewayPushExecutor;
use crate::application::handlers::command::binding_delivery::DeliveryRuntime;
use crate::application::handlers::command::digest_coalescer::{CoalescerLimits, DigestCoalescer};
use crate::application::handlers::command::offline_push::OfflinePushCommandHandler;
use crate::application::handlers::command::online_push::OnlinePushCommandHandler;
use crate::application::handlers::command::vendor_governance::VendorGovernance;
use crate::application::handlers::command::vendor_trace::VendorTrace;
use crate::bootstrap::config::{LaneKind, LaneSpec, LaneTopics, lane_specs, push_consumer_config};
use crate::bootstrap::config::{OfflineDeliveryBackend, PushWorkerConfig};
use crate::domain::ports::{OfflinePushExecutor, PushDeadLetterPort};
use crate::infrastructure::adapters::device_tokens_redis::RedisDeviceTokenRepository;
use crate::infrastructure::adapters::dlq_publisher_mq::DlqPublisher;
use crate::infrastructure::adapters::offline_outbox_redis::RedisOfflineOutbox;
use crate::infrastructure::adapters::offline_parking_memory::OfflineParkingLot;
use crate::infrastructure::adapters::online_client_grpc::OnlineServiceClient;
use crate::infrastructure::adapters::usage_counted_executor::UsageCountedExecutor;
use crate::interface::consumer::offline_consumer::OfflinePushConsumerFactory;
use crate::interface::consumer::online_consumer::OnlinePushConsumerFactory;
use flare_im_core_service_kit::push_trace::{PushTraceConfig, PushTraceRecorder};

/// 一个消费者：它的形状、消费配置与只登记了它那个主题的分发器。
pub struct ConsumerLane {
    pub spec: LaneSpec,
    pub consumer_config: ConsumerConfig,
    pub dispatcher: Arc<dyn Dispatcher>,
}

pub struct ApplicationContext {
    pub config: Arc<PushWorkerConfig>,
    /// 在线投递与离线任务三条优先级通道，各一个消费者。
    pub consumers: Vec<ConsumerLane>,
    /// 用量预聚合（`push.attempts`）；启动层把它的 flush 循环挂进运行时。
    pub usage: flare_im_core_usage::UsageReporter,
    /// 厂商限流时攒下的提示（只在厂商后端时有）；启动层把它的交还循环挂进运行时。
    pub digest_coalescer: Option<Arc<DigestCoalescer>>,
}

pub async fn initialize(
    config: PushWorkerConfig,
    consul: &flare_im_core_service_kit::discovery::ConsulAgent,
    mode: PushDeliveryMode,
) -> Result<ApplicationContext> {
    let config = Arc::new(config);
    // Every consumed record is re-attested as this service for its app.
    let identity = BrokerRecordIdentity::new(
        mode,
        "flare-push-worker",
        Some(config.internal_ctx_private_key.expose()),
        Some(config.internal_ctx_public_key.expose()),
    )?;

    // 1. 创建 DLQ 发布器
    let dlq: Arc<dyn PushDeadLetterPort> = Arc::new(build_dlq_publisher(&config).await?);
    let metrics = Arc::new(PushWorkerMetrics::new());

    // 2-4. Online 客户端 + Gateway Router → GatewayPushExecutor
    let gateway_push = build_gateway_push(consul, &config).await?;

    // 5. 创建 MessageHandler（直接实现，无适配器）
    let online_handler = OnlinePushConsumerFactory::create_handler(Arc::new(
        OnlinePushCommandHandler::new(gateway_push, dlq.clone()),
    ));

    // 5.1 离线推送后端：开发期按生产目标显式选择，不做隐式降级。每个后端经用量计数包一层。
    let usage = flare_im_core_usage::UsageReporter::from_config(
        "flare-push-worker",
        config.usage_nats_url.as_deref(),
        config.usage_window_secs,
    )
    .await?;
    let (offline_handler, digest_coalescer) =
        build_offline_handler(&config, dlq, metrics, &usage).await?;

    // 6. 每个主题一个消费者：在线投递，与离线任务的单聊、群、批量三条通道。三条离线通道共用
    //    同一个处理器，只是各自拉取、各自限并发：批量通道积压不影响单聊。
    let online_handler: Arc<dyn MessageHandler> =
        Arc::new(AttestedRecordHandler::new(identity.clone(), online_handler));
    let offline_handler: Arc<dyn MessageHandler> =
        Arc::new(AttestedRecordHandler::new(identity, offline_handler));
    let consumers = build_consumer_lanes(&config, online_handler, offline_handler)?;

    Ok(ApplicationContext {
        config,
        consumers,
        usage,
        digest_coalescer,
    })
}

/// 2-4. 解析 Online gRPC 与 Access Gateway，组成在线推送执行器。
async fn build_gateway_push(
    consul: &flare_im_core_service_kit::discovery::ConsulAgent,
    config: &PushWorkerConfig,
) -> Result<Arc<GatewayPushExecutor>> {
    // 2. 创建 Online 服务客户端
    tracing::info!(
        service = SIGNALING_ONLINE,
        static_fallback = %config.online_service_endpoint,
        "Resolving Online gRPC (registry or static fallback)"
    );
    let online_fallback = config.online_service_endpoint.as_str();
    let online_channel = connect_grpc_channel_lazy(
        &config.registry,
        SIGNALING_ONLINE,
        SIGNALING_ONLINE,
        online_fallback,
    )
    .map_err(|e| {
        flare_im_server_runtime::error::FlareError::system(format!(
            "Online gRPC lazy channel: {}",
            e
        ))
    })?;
    let online_client = Arc::new(OnlineServiceClient::from_channel(online_channel));

    // 3. 创建 Gateway Router：静态模式下网关地址来自地址簿；租约探针用 Online 会话 Redis。
    let gateway_service = flare_im_core_service_kit::config::PRODUCT
        .service("signaling_gateway")
        .map(|entry| entry.discovery_name)
        .expect("signaling_gateway is in the Core service catalog");
    let static_fallback = if config.registry.static_mode() {
        Some(config.registry.static_endpoint(gateway_service)?)
    } else {
        None
    };
    let gateway_router = build_gateway_router(
        consul,
        &config.registry,
        gateway_service,
        static_fallback,
        config.session_redis_url.as_deref(),
    )
    .await
    .map_err(|e| {
        flare_im_server_runtime::error::FlareError::system(format!("GatewayRouter: {}", e))
    })?;

    // 4. 创建 GatewayPushExecutor（统一读扩散：事件按会话广播，无 per-user ping 去抖）
    let mut executor = GatewayPushExecutor::new(
        online_client,
        Arc::new(
            crate::infrastructure::adapters::gateway_delivery_grpc::GatewayRouterDelivery::new(
                gateway_router,
            ),
        ),
    );
    if let Some(ttl) = config.device_route_cache_ttl {
        executor = executor.with_device_route_cache_ttl(ttl);
    }
    Ok(Arc::new(executor))
}

/// 5.1 按配置选离线推送后端；厂商后端额外返回攒提示的合并器。
async fn build_offline_handler(
    config: &PushWorkerConfig,
    dlq: Arc<dyn PushDeadLetterPort>,
    metrics: Arc<PushWorkerMetrics>,
    usage: &flare_im_core_usage::UsageReporter,
) -> Result<(Arc<dyn MessageHandler>, Option<Arc<DigestCoalescer>>)> {
    match config.offline_delivery_backend {
        OfflineDeliveryBackend::Outbox => {
            let redis_url = config.offline_outbox_redis_url.as_deref().ok_or_else(|| {
                FlareError::localized(
                    ErrorCode::InvalidParameter,
                    "offline outbox backend requires services.push_worker.offline_outbox_redis",
                )
            })?;
            let outbox = RedisOfflineOutbox::connect(
                redis_url,
                config.offline_outbox_stream.clone(),
                config.offline_outbox_maxlen,
            )
            .await?;
            tracing::info!(
                stream = %config.offline_outbox_stream,
                maxlen = config.offline_outbox_maxlen,
                "{} (Redis Stream)",
                OfflineDeliveryBackend::Outbox.enabled_line()
            );
            let handler = offline_consumer(
                config,
                dlq,
                Some(UsageCountedExecutor::wrap(
                    Arc::new(outbox),
                    "outbox",
                    usage.recorder(),
                )),
                metrics,
                VendorTrace::disabled(),
            );
            Ok((handler, None))
        }
        backend @ (OfflineDeliveryBackend::Apns
        | OfflineDeliveryBackend::Fcm
        | OfflineDeliveryBackend::Getui
        | OfflineDeliveryBackend::Jpush
        | OfflineDeliveryBackend::Mobile) => {
            let (handler, coalescer) =
                build_vendor_offline_handler(config, backend, dlq, metrics, usage).await?;
            Ok((handler, Some(coalescer)))
        }
        OfflineDeliveryBackend::Disabled => {
            // 启动时只说这一次：离线推送是关着的，不是坏了。生产环境走到这里必然是显式配置的，
            // 其他环境也可能只是没配置。
            tracing::warn!(
                "offline push is off: services.push_worker.offline_delivery_backend is disabled or unset; nothing reaches a phone and offline tasks go to the DLQ"
            );
            let handler = offline_consumer(config, dlq, None, metrics, VendorTrace::disabled());
            Ok((handler, None))
        }
    }
}

/// 厂商后端（APNs / FCM / 个推 / 极光 / 多厂商）：设备绑定、治理、合并器与凭据来源。
async fn build_vendor_offline_handler(
    config: &PushWorkerConfig,
    backend: OfflineDeliveryBackend,
    dlq: Arc<dyn PushDeadLetterPort>,
    metrics: Arc<PushWorkerMetrics>,
    usage: &flare_im_core_usage::UsageReporter,
) -> Result<(Arc<dyn MessageHandler>, Arc<DigestCoalescer>)> {
    let providers = if backend == OfflineDeliveryBackend::Mobile {
        config.offline_mobile_providers.clone()
    } else {
        vec![backend]
    };
    let provider_names = providers
        .iter()
        .map(|provider| provider.name())
        .collect::<Vec<_>>()
        .join(",");
    let tokens = Arc::new(
        RedisDeviceTokenRepository::connect(
            &config.device_token_redis_url,
            config.device_token_key_prefix.clone(),
            config.binding_inactive_days,
        )
        .await?,
    );
    // 厂商治理、绑定选择与限流降级摘要活得和进程一样长：凭据租约轮换只重建厂商适配器。
    // 决策链写进推送 Redis（与设备绑定同一个实例），读 `[services.push_worker.trace]`。
    let trace = VendorTrace::new(push_trace_recorder(
        &config.device_token_redis_url,
        config.trace.clone(),
    ));
    let governance = Arc::new(VendorGovernance::new(|vendor| config.vendor_limits(vendor)));
    let coalescer = Arc::new(DigestCoalescer::new(
        CoalescerLimits::default(),
        governance.clone(),
        trace.clone(),
    ));
    let runtime = Arc::new(DeliveryRuntime {
        binding_order: config.binding_order.clone(),
        governance,
        coalescer: coalescer.clone(),
        trace: trace.clone(),
        usage: usage.recorder(),
    });
    let binding_order = config
        .binding_order
        .iter()
        .map(|vendor| vendor.as_str())
        .collect::<Vec<_>>()
        .join(",");
    tracing::info!(binding_order = %binding_order, "offline push binding order");
    let executor: Arc<dyn OfflinePushExecutor> = match (
        &config.mobile_applications_file,
        &config.mobile_snapshot_file,
    ) {
        (Some(path), None) => Arc::new(mobile_credentials::build(
            path,
            &providers,
            tokens,
            runtime,
            config.getui_default_ttl_ms,
            config.getui_request_timeout_ms,
        )?),
        (None, Some(path)) => Arc::new(mobile_credentials::LeasedApplications::new(
            path.clone(),
            providers,
            tokens,
            runtime,
            config.getui_default_ttl_ms,
            config.getui_request_timeout_ms,
        )),
        _ => {
            return Err(FlareError::localized(
                ErrorCode::InvalidParameter,
                "exactly one private mobile credential source required",
            ));
        }
    };
    // 攒下的提示交还给同一个投递后端（弱引用：后端本身持有攒提示的地方）。
    coalescer.set_target(Arc::downgrade(&executor));
    // 每次启动一行，说明在用哪个厂商后端（部署冒烟据此核对）。
    tracing::info!(providers = %provider_names, "{}", backend.enabled_line());
    let handler = offline_consumer(config, dlq, Some(executor), metrics, trace);
    Ok((handler, coalescer))
}

/// 离线推送用例与它的消费入口；停车场由用例持有，活得和进程一样长。
fn offline_consumer(
    config: &PushWorkerConfig,
    dlq: Arc<dyn PushDeadLetterPort>,
    delivery: Option<Arc<dyn OfflinePushExecutor>>,
    metrics: Arc<PushWorkerMetrics>,
    trace: VendorTrace,
) -> Arc<dyn MessageHandler> {
    OfflinePushConsumerFactory::create_handler(Arc::new(OfflinePushCommandHandler::new(
        Some(dlq),
        delivery,
        Arc::new(OfflineParkingLot::new(config.offline_parking_capacity)),
        metrics,
        trace,
    )))
}

/// 6. 按通道清单为每个主题建一个只登记了它自己的分发器。
fn build_consumer_lanes(
    config: &PushWorkerConfig,
    online_handler: Arc<dyn MessageHandler>,
    offline_handler: Arc<dyn MessageHandler>,
) -> Result<Vec<ConsumerLane>> {
    let mut consumers = Vec::new();
    let topics = LaneTopics {
        online: config.push_online_topic.clone(),
        offline: config.push_offline_topic.clone(),
        offline_group: config.push_offline_group_topic.clone(),
        offline_bulk: config.push_offline_bulk_topic.clone(),
    };
    for spec in lane_specs(&config.consumer_group, &topics, config.consumer_concurrency) {
        let handler = match spec.kind {
            LaneKind::Online => online_handler.clone(),
            LaneKind::Offline => offline_handler.clone(),
        };
        let mut dispatcher = TopicDispatcher::new();
        Dispatcher::register(&mut dispatcher, spec.topic.clone(), handler).map_err(|err| {
            flare_im_server_runtime::error::FlareError::system(format!(
                "register push worker consumer {}: {err}",
                spec.topic
            ))
        })?;
        tracing::info!(
            consumer = spec.name,
            topic = %spec.topic,
            group = %spec.group,
            concurrency = spec.concurrency,
            "push worker consumer registered"
        );
        consumers.push(ConsumerLane {
            consumer_config: push_consumer_config(config.batch_size(), config.batch_timeout_ms())
                .with_concurrency(spec.concurrency),
            dispatcher: Arc::new(dispatcher),
            spec,
        });
    }
    Ok(consumers)
}

/// 决策链的写入端：推送 Redis 地址读不懂时关掉决策链（不拦启动，也不把地址写进日志）。
fn push_trace_recorder(redis_url: &str, config: PushTraceConfig) -> PushTraceRecorder {
    match redis::Client::open(redis_url) {
        Ok(client) => PushTraceRecorder::spawn(client, config),
        Err(_) => {
            tracing::warn!("push decision trace disabled: the push Redis address is not usable");
            PushTraceRecorder::disabled()
        }
    }
}

/// 按配置的 MQ 后端建死信发布器。
async fn build_dlq_publisher(config: &PushWorkerConfig) -> Result<DlqPublisher> {
    let producer: Arc<dyn flare_im_server_runtime::mq::producer::Producer> =
        match config.mq_backend.as_str() {
            "kafka" => Arc::new(
                flare_im_server_runtime::mq::kafka::KafkaProducerBuilder::new()
                    .build(config)
                    .map_err(|e| {
                        flare_im_server_runtime::error::FlareError::system(format!(
                            "failed to build kafka producer: {}",
                            e
                        ))
                    })?,
            ),
            "nats" => Arc::new(
                flare_im_server_runtime::mq::nats::NatsProducerBuilder::new()
                    .build(config)
                    .await
                    .map_err(|e| {
                        flare_im_server_runtime::error::FlareError::system(format!(
                            "failed to build jetstream producer: {}",
                            e
                        ))
                    })?,
            ),
            other => {
                return Err(flare_im_server_runtime::error::FlareError::system(format!(
                    "unsupported mq backend: {other}"
                )));
            }
        };

    Ok(DlqPublisher::from_producer(
        producer,
        config.push_dlq_topic.clone(),
    ))
}

mod mobile_credentials {
    //! Explicit private per-application credential mount. No default project/topic,
    //! environment credential fallback or remote secret fetch. A separate leased
    //! file adapter supports generic authorities without Core business dependencies.
    mod leased {
        use super::*;
        use crate::domain::ports::OfflinePushExecutor;
        use flare_im_core_contracts::Ctx;
        use flare_im_core_contracts::domain::push_task::PushTask;
        use sha2::{Digest, Sha256};
        use std::{
            path::PathBuf,
            time::{Duration, Instant, SystemTime, UNIX_EPOCH},
        };
        struct Cached {
            checked: Instant,
            expires: i64,
            digest: [u8; 32],
            delivery: Arc<ApplicationDelivery>,
        }
        /// One bounded cache per worker, not per app/user/device. Refresh uses
        /// try_lock: no unbounded queue when the private authority fails.
        pub struct LeasedApplications {
            path: PathBuf,
            allowed: Vec<OfflineDeliveryBackend>,
            tokens: Arc<dyn DeviceTokenRepository>,
            /// Survives every rebuild: governance and the digest hold are not per lease.
            runtime: Arc<DeliveryRuntime>,
            ttl_ms: u64,
            request_ms: u64,
            cache: tokio::sync::Mutex<Option<Cached>>,
        }
        fn unavailable() -> FlareError {
            FlareError::localized(
                ErrorCode::ServiceUnavailable,
                "leased push configuration unavailable",
            )
        }
        fn now_ms() -> Result<i64, FlareError> {
            i64::try_from(
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_err(|_| unavailable())?
                    .as_millis(),
            )
            .map_err(|_| unavailable())
        }
        impl LeasedApplications {
            pub fn new(
                path: PathBuf,
                allowed: Vec<OfflineDeliveryBackend>,
                tokens: Arc<dyn DeviceTokenRepository>,
                runtime: Arc<DeliveryRuntime>,
                ttl_ms: u64,
                request_ms: u64,
            ) -> Self {
                Self {
                    path,
                    allowed,
                    tokens,
                    runtime,
                    ttl_ms,
                    request_ms,
                    cache: tokio::sync::Mutex::new(None),
                }
            }
            async fn current(&self) -> Result<Arc<ApplicationDelivery>, FlareError> {
                let now = now_ms()?;
                let mut cache = self.cache.try_lock().map_err(|_| unavailable())?;
                if let Some(c) = cache
                    .as_ref()
                    .filter(|c| c.checked.elapsed() < Duration::from_secs(1) && c.expires > now)
                {
                    return Ok(c.delivery.clone());
                }
                let path = self.path.clone();
                let doc = tokio::time::timeout(
                    Duration::from_secs(2),
                    tokio::task::spawn_blocking(move || read(&path)),
                )
                .await
                .map_err(|_| unavailable())?
                .map_err(|_| unavailable())?
                .map_err(|_| unavailable())?;
                let expires = doc.valid_until_ms.ok_or_else(unavailable)?;
                let now = now_ms()?;
                if expires <= now || expires > now.saturating_add(30_000) {
                    return Err(unavailable());
                }
                // Exclude heartbeat lease from identity: retain vendor OAuth caches.
                let bytes = serde_json::to_vec(&doc.applications).map_err(|_| unavailable())?;
                let digest: [u8; 32] = Sha256::digest(&bytes).into();
                if let Some(c) = cache.as_mut().filter(|c| c.digest == digest) {
                    c.expires = expires;
                    c.checked = Instant::now();
                    return Ok(c.delivery.clone());
                }
                let delivery = Arc::new(assemble(
                    doc,
                    &self.allowed,
                    self.tokens.clone(),
                    self.runtime.clone(),
                    self.ttl_ms,
                    self.request_ms,
                )?);
                *cache = Some(Cached {
                    checked: Instant::now(),
                    expires,
                    digest,
                    delivery: delivery.clone(),
                });
                Ok(delivery)
            }
        }
        #[async_trait::async_trait]
        impl OfflinePushExecutor for LeasedApplications {
            async fn deliver(&self, ctx: &Ctx, envelope: &PushTask) -> Result<(), FlareError> {
                if ctx.app_id() != Some(envelope.app_id.as_str()) {
                    return Err(FlareError::localized(
                        ErrorCode::PermissionDenied,
                        "push application context mismatch",
                    ));
                }
                // The device's bindings are listed once per task. A target device without a binding
                // needs no credentials: skip the lease read.
                let registered = self
                    .tokens
                    .list_device_tokens(
                        ctx,
                        &envelope.app_id,
                        &envelope.user_id,
                        &envelope.device_id,
                    )
                    .await?;
                if registered.is_empty() {
                    return Ok(());
                }
                self.current()
                    .await?
                    .deliver_listed(ctx, envelope, registered)
                    .await
            }
        }
        #[cfg(test)]
        mod tests {
            use super::*;
            fn write(path: &std::path::Path, secret: &str, expires: i64) {
                let value = serde_json::json!({"schema":"flare.mobile-push-applications/v2","valid_until_ms":expires,"applications":[{"app_id":"t1","getui":{"app_id":"vendor-a","app_key":"key","master_secret":secret}}]});
                std::fs::write(path, serde_json::to_vec(&value).unwrap()).unwrap();
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
                }
            }
            fn path() -> PathBuf {
                std::env::temp_dir()
                    .canonicalize()
                    .unwrap()
                    .join(format!("flare-leased-push-{}", uuid::Uuid::new_v4()))
            }
            fn executor(path: PathBuf) -> LeasedApplications {
                LeasedApplications::new(
                    path,
                    vec![OfflineDeliveryBackend::Getui],
                    Arc::new(crate::infrastructure::adapters::push_test_support::Tokens::default()),
                    DeliveryRuntime::for_tests(),
                    60_000,
                    5_000,
                )
            }
            async fn refresh(e: &LeasedApplications) {
                if let Some(c) = e.cache.lock().await.as_mut() {
                    c.checked = Instant::now() - Duration::from_secs(2);
                }
            }
            #[tokio::test]
            async fn hot_rotation_preserves_same_credentials_cache_and_expires_closed() {
                let path = path();
                write(&path, "secret-one", now_ms().unwrap() + 20_000);
                let e = executor(path.clone());
                let first = e.current().await.unwrap();
                write(&path, "secret-one", now_ms().unwrap() + 25_000);
                refresh(&e).await;
                assert!(Arc::ptr_eq(&first, &e.current().await.unwrap()));
                write(&path, "secret-two", now_ms().unwrap() + 25_000);
                refresh(&e).await;
                assert!(!Arc::ptr_eq(&first, &e.current().await.unwrap()));
                write(&path, "secret-two", now_ms().unwrap() - 1);
                refresh(&e).await;
                assert!(e.current().await.is_err());
                std::fs::remove_file(&path).unwrap();
                assert!(e.current().await.is_err());
            }
            #[tokio::test]
            async fn lease_and_private_file_are_required_and_no_stale_or_cross_app_fallback() {
                let path = path();
                let e = executor(path.clone());
                assert!(e.current().await.is_err());
                write(&path, "secret", now_ms().unwrap() + 90_000);
                assert!(e.current().await.is_err());
                std::fs::write(
                    &path,
                    br#"{"schema":"flare.mobile-push-applications/v2","applications":[]}"#,
                )
                .unwrap();
                assert!(e.current().await.is_err());
                write(&path, "secret", now_ms().unwrap() + 20_000);
                let current = e.current().await.unwrap();
                assert!(current.applications.contains_key("t1"));
                assert!(!current.applications.contains_key("another-app"));
                let held = e.cache.lock().await;
                assert!(e.current().await.is_err());
                drop(held);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644))
                        .unwrap();
                    refresh(&e).await;
                    assert!(e.current().await.is_err());
                }
                std::fs::remove_file(path).unwrap();
            }
            #[tokio::test]
            async fn explicit_disabled_channel_is_an_intentional_no_send_not_missing_configuration()
            {
                let path = path();
                let value = serde_json::json!({"schema":"flare.mobile-push-applications/v2","valid_until_ms":now_ms().unwrap()+20_000,"applications":[{"app_id":"t1","disabled_providers":["fcm"]}]});
                std::fs::write(&path, serde_json::to_vec(&value).unwrap()).unwrap();
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600))
                        .unwrap();
                }
                let tokens =
                    Arc::new(crate::infrastructure::adapters::push_test_support::Tokens::default());
                tokens.rows.lock().unwrap().push(
                    crate::infrastructure::adapters::push_test_support::token("device-one"),
                );
                let e = LeasedApplications::new(
                    path.clone(),
                    vec![OfflineDeliveryBackend::Fcm],
                    tokens,
                    DeliveryRuntime::for_tests(),
                    60_000,
                    5_000,
                );
                let ctx = Arc::new(Ctx::default().with_app_id("t1"));
                let envelope = PushTask {
                    app_id: "t1".into(),
                    user_id: "u1".into(),
                    device_id: "device-one".into(),
                    ..Default::default()
                };
                e.deliver(&ctx, &envelope).await.unwrap();
                std::fs::remove_file(path).unwrap();
            }
        }
    }
    use crate::{
        application::handlers::command::{
            application_delivery::ApplicationDelivery,
            binding_delivery::{DeliveryRuntime, DeviceBindingsDelivery, DevicePush},
        },
        bootstrap::config::OfflineDeliveryBackend,
        domain::{
            aggregate::vendor_delivery::Vendor,
            ports::{BindingDelivery, DeviceTokenRepository},
        },
        infrastructure::adapters::{
            push_apns::{ApnsCredentials, ApnsOfflinePushExecutor},
            push_fcm::{FcmOfflinePushExecutor, FcmServiceAccount},
            push_getui::{GetuiAndroidVendor, GetuiClient, GetuiConfig, GetuiOfflinePushExecutor},
            push_jpush::{JpushCredentials, JpushExecutor},
            vendor_http,
        },
    };
    use flare_im_server_runtime::{ErrorCode, FlareError};
    pub use leased::LeasedApplications;
    use std::{collections::HashMap, fs::File, io::Read, path::Path, sync::Arc};
    const MAX_BYTES: u64 = 4 * 1024 * 1024;
    /// 现行的凭据文件格式。v2 起 APNs 凭据列出允许的包名（`topics`），topic 与沙盒按绑定定；
    /// 个推可带 Android 厂商通道参数（`android_vendor`：华为分类、荣耀重要级、小米单聊与群聊的
    /// 私信通道和模板、OPPO 旧私信通道与新分类的私信模板和提醒级别、vivo 分类、华为与荣耀角标
    /// 用的入口 Activity），取值与搭配规则见 `GetuiAndroidVendor::validate`。
    const SCHEMA: &str = "flare.mobile-push-applications/v2";
    /// 不再接受的旧格式：它的 APNs 凭据只有一个 topic 和一个全局的沙盒开关。
    const SCHEMA_V1: &str = "flare.mobile-push-applications/v1";
    /// 只读格式名，用来在完整解析之前认出旧格式：旧文件带着 v2 不认识的字段，
    /// 完整解析只会报一个说不清原因的错误。
    #[derive(serde::Deserialize)]
    struct SchemaProbe {
        schema: String,
    }
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Document {
        schema: String,
        #[serde(default)]
        valid_until_ms: Option<i64>,
        applications: Vec<Application>,
    }
    #[derive(serde::Deserialize, serde::Serialize)]
    #[serde(deny_unknown_fields)]
    struct Application {
        app_id: String,
        #[serde(default)]
        disabled_providers: Vec<String>,
        fcm: Option<FcmServiceAccount>,
        apns: Option<ApnsCredentials>,
        getui: Option<GetuiCredentials>,
        jpush: Option<JpushCredentials>,
    }
    #[derive(serde::Deserialize, serde::Serialize)]
    #[serde(deny_unknown_fields)]
    struct GetuiCredentials {
        app_id: String,
        app_key: String,
        master_secret: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        android_vendor: Option<GetuiAndroidVendor>,
    }
    fn rejected() -> FlareError {
        FlareError::localized(
            ErrorCode::InvalidParameter,
            "private per-application push credentials rejected",
        )
    }

    fn read(path: &Path) -> Result<Document, FlareError> {
        let before = std::fs::symlink_metadata(path).map_err(|_| rejected())?;
        if !before.is_file() || before.len() > MAX_BYTES {
            return Err(rejected());
        }
        let file = File::open(path).map_err(|_| rejected())?;
        let actual = file.metadata().map_err(|_| rejected())?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if actual.mode() & 0o077 != 0
                || actual.nlink() != 1
                || before.dev() != actual.dev()
                || before.ino() != actual.ino()
            {
                return Err(rejected());
            }
        }
        let mut bytes = Vec::new();
        file.take(MAX_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| rejected())?;
        if bytes.len() as u64 > MAX_BYTES {
            return Err(rejected());
        }
        parse(&bytes)
    }

    fn parse(bytes: &[u8]) -> Result<Document, FlareError> {
        let probe: SchemaProbe = serde_json::from_slice(bytes).map_err(|_| rejected())?;
        if probe.schema == SCHEMA_V1 {
            return Err(FlareError::localized(
                ErrorCode::InvalidParameter,
                "private per-application push credentials use flare.mobile-push-applications/v1, \
             which is no longer accepted: publish flare.mobile-push-applications/v2, where \
             apns.topics lists the allowed bundle ids and apns.topic and apns.sandbox are gone \
             (the APNs environment now comes from each device binding)",
            ));
        }
        if probe.schema != SCHEMA {
            return Err(rejected());
        }
        let doc: Document = serde_json::from_slice(bytes).map_err(|_| rejected())?;
        if doc.schema != SCHEMA || doc.applications.len() > 1024 {
            return Err(rejected());
        }
        Ok(doc)
    }

    /// `runtime` outlives the document: a lease rotation rebuilds the vendor adapters of every
    /// application, not the governance, the digest hold, the trace or the usage meter behind them.
    pub fn build(
        path: &Path,
        allowed: &[OfflineDeliveryBackend],
        tokens: Arc<dyn DeviceTokenRepository>,
        runtime: Arc<DeliveryRuntime>,
        ttl_ms: u64,
        request_ms: u64,
    ) -> Result<ApplicationDelivery, FlareError> {
        let document = read(path)?;
        assemble(document, allowed, tokens, runtime, ttl_ms, request_ms)
    }
    fn assemble(
        document: Document,
        allowed: &[OfflineDeliveryBackend],
        tokens: Arc<dyn DeviceTokenRepository>,
        runtime: Arc<DeliveryRuntime>,
        ttl_ms: u64,
        request_ms: u64,
    ) -> Result<ApplicationDelivery, FlareError> {
        let http = vendor_http::client()?;
        let mut apps = HashMap::new();
        for app in document.applications {
            if app.app_id.is_empty()
                || app.app_id.len() > 128
                || !app
                    .app_id
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
                || apps.contains_key(&app.app_id)
            {
                return Err(rejected());
            }
            // Usage (`push.attempts`) is counted per attempt by the binding selection, with the
            // vendor as provider.
            let mut providers = Vec::<(Vendor, Arc<dyn BindingDelivery>)>::new();
            let disabled = disabled_vendors(app.disabled_providers)?;
            if let Some(account) = app.fcm {
                if !allowed.contains(&OfflineDeliveryBackend::Fcm) {
                    return Err(rejected());
                }
                providers.push((
                    Vendor::Fcm,
                    Arc::new(FcmOfflinePushExecutor::new(
                        account,
                        http.clone(),
                        tokens.clone(),
                    )?),
                ));
            }
            if let Some(account) = app.apns {
                if !allowed.contains(&OfflineDeliveryBackend::Apns) {
                    return Err(rejected());
                }
                providers.push((
                    Vendor::Apns,
                    Arc::new(ApnsOfflinePushExecutor::new(
                        account,
                        http.clone(),
                        tokens.clone(),
                    )?),
                ));
            }
            if let Some(account) = app.jpush {
                if !allowed.contains(&OfflineDeliveryBackend::Jpush) {
                    return Err(rejected());
                }
                providers.push((
                    Vendor::Jpush,
                    Arc::new(JpushExecutor::new(
                        account,
                        http.clone(),
                        tokens.clone(),
                        ttl_ms,
                        request_ms,
                    )?),
                ));
            }
            if let Some(account) = app.getui {
                if !allowed.contains(&OfflineDeliveryBackend::Getui) {
                    return Err(rejected());
                }
                providers.push((
                    Vendor::Getui,
                    getui_adapter(account, tokens.clone(), ttl_ms, request_ms)?,
                ));
            }
            if (providers.is_empty() && disabled.is_empty())
                || providers
                    .iter()
                    .any(|(vendor, _)| disabled.contains(vendor))
            {
                return Err(rejected());
            }
            let device: Arc<dyn DeviceBindingsDelivery> = Arc::new(DevicePush::new(
                app.app_id.clone(),
                providers,
                disabled,
                runtime.clone(),
            ));
            apps.insert(app.app_id, device);
        }
        Ok(ApplicationDelivery {
            applications: apps,
            tokens,
        })
    }

    /// `disabled_providers` as vendors; an unknown name or a duplicate rejects the document.
    fn disabled_vendors(names: Vec<String>) -> Result<Vec<Vendor>, FlareError> {
        let mut disabled = Vec::new();
        for p in names {
            let name = match p.as_str() {
                "apns" => Vendor::Apns,
                "fcm" => Vendor::Fcm,
                "getui" => Vendor::Getui,
                "jpush" => Vendor::Jpush,
                _ => return Err(rejected()),
            };
            if disabled.contains(&name) {
                return Err(rejected());
            }
            disabled.push(name);
        }
        Ok(disabled)
    }

    fn getui_adapter(
        account: GetuiCredentials,
        tokens: Arc<dyn DeviceTokenRepository>,
        ttl_ms: u64,
        request_ms: u64,
    ) -> Result<Arc<dyn BindingDelivery>, FlareError> {
        let android_vendor = account.android_vendor.unwrap_or_default();
        android_vendor.validate()?;
        let cfg = GetuiConfig::new(
            account.app_id,
            account.app_key,
            account.master_secret,
            None,
            ttl_ms,
            request_ms,
        )?;
        Ok(Arc::new(GetuiOfflinePushExecutor::new(
            tokens,
            Arc::new(GetuiClient::new(cfg)?),
            ttl_ms,
            android_vendor,
        )))
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        #[tokio::test]
        async fn application_map_rejects_duplicates_and_disallowed_providers() {
            let make = |ids: &[&str]| -> Document {
                serde_json::from_value(serde_json::json!({"schema":"flare.mobile-push-applications/v2","applications":ids.iter().map(|app|serde_json::json!({"app_id":app,"getui":{"app_id":"vendor-a","app_key":"private-test-key","master_secret":"private-test-secret"}})).collect::<Vec<_>>()})).unwrap()
            };
            let tokens =
                Arc::new(crate::infrastructure::adapters::push_test_support::Tokens::default());
            let runtime = DeliveryRuntime::for_tests();
            let good = assemble(
                make(&["app-a", "app-b"]),
                &[OfflineDeliveryBackend::Getui],
                tokens.clone(),
                runtime.clone(),
                60_000,
                5_000,
            )
            .unwrap();
            assert_eq!(good.applications.len(), 2);
            assert!(
                assemble(
                    make(&["app-a", "app-a"]),
                    &[OfflineDeliveryBackend::Getui],
                    tokens.clone(),
                    runtime.clone(),
                    60_000,
                    5_000
                )
                .is_err()
            );
            assert!(
                assemble(
                    make(&["app-a"]),
                    &[OfflineDeliveryBackend::Fcm],
                    tokens.clone(),
                    runtime.clone(),
                    60_000,
                    5_000
                )
                .is_err()
            );
            assert!(
                assemble(
                    make(&["app.*"]),
                    &[OfflineDeliveryBackend::Getui],
                    tokens,
                    runtime,
                    60_000,
                    5_000
                )
                .is_err()
            );
        }
        #[test]
        fn schema_unknown_fields_and_private_file_permissions_are_checked() {
            use std::io::Write;
            #[cfg(unix)]
            use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
            let dir = std::env::temp_dir()
                .join(format!("flare-push-credentials-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir(&dir).unwrap();
            let path = dir.join("applications.json");
            let mut options = std::fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            options.mode(0o600);
            let mut file = options.open(&path).unwrap();
            file.write_all(br#"{"schema":"flare.mobile-push-applications/v2","applications":[{"app_id":"app-a","getui":{"app_id":"vendor-a","app_key":"private-test-key","master_secret":"private-test-secret"}}]}"#).unwrap();
            drop(file);
            assert!(read(&path).is_ok());
            #[cfg(unix)]
            {
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
                let err = read(&path).err().unwrap().to_string();
                assert!(!err.contains("private-test"));
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
                let link = dir.join("alias");
                std::os::unix::fs::symlink(&path, &link).unwrap();
                assert!(read(&link).is_err());
                std::fs::remove_file(link).unwrap();
            }
            assert!(
                serde_json::from_str::<Document>(
                    r#"{"schema":"x","applications":[],"unknown":"secret"}"#
                )
                .is_err()
            );
            std::fs::remove_file(path).unwrap();
            std::fs::remove_dir(dir).unwrap();
        }

        /// v1 文件给出说得清的拒绝原因；v2 的 APNs 凭据列出包名，个推可带 Android 厂商参数。
        #[test]
        fn v1_is_refused_with_a_reason_and_v2_carries_topics_and_vendor_options() {
            let v1 = br#"{"schema":"flare.mobile-push-applications/v1","applications":[{"app_id":"app-a","apns":{"team_id":"TEAM000000","key_id":"KEY0000000","private_key_pem":"private-test-key","topic":"com.example.app","sandbox":true}}]}"#;
            let error = parse(v1).err().unwrap().to_string();
            assert!(
                error.contains("flare.mobile-push-applications/v2"),
                "{error}"
            );
            assert!(!error.contains("private-test"), "{error}");
            assert!(
                parse(br#"{"schema":"flare.mobile-push-applications/v3","applications":[]}"#)
                    .is_err()
            );

            let v2 = serde_json::json!({
                "schema": "flare.mobile-push-applications/v2",
                "applications": [{
                    "app_id": "app-a",
                    "apns": {
                        "team_id": "TEAM000000",
                        "key_id": "KEY0000000",
                        "private_key_pem": "private-test-key",
                        "topics": ["com.example.app", "com.example.app.beta"],
                    },
                    "getui": {
                        "app_id": "vendor-a",
                        "app_key": "private-test-key",
                        "master_secret": "private-test-secret",
                        "android_vendor": {
                            "huawei_category": "IM",
                            "xiaomi_channel_id": "100001",
                            "xiaomi_template_id": "xm-direct",
                            "xiaomi_group_channel_id": "100002",
                            "xiaomi_group_template_id": "xm-group",
                            "oppo_private_template_id": "op-im",
                            "oppo_notify_level": 16,
                        },
                    },
                }],
            });
            let document = parse(&serde_json::to_vec(&v2).unwrap()).unwrap();
            let app = &document.applications[0];
            assert_eq!(
                app.apns.as_ref().unwrap().topics,
                vec!["com.example.app", "com.example.app.beta"]
            );
            let vendor = app.getui.as_ref().unwrap().android_vendor.clone().unwrap();
            assert_eq!(vendor.huawei_category.as_deref(), Some("IM"));
            assert_eq!(vendor.honor_importance, None);
            assert_eq!(vendor.xiaomi_group_template_id.as_deref(), Some("xm-group"));
            assert_eq!(vendor.oppo_notify_level, Some(16));
            assert!(vendor.validate().is_ok());

            // 厂商参数写错是启动错误，不是悄悄不带：取值不合形状、小米通道缺模板、OPPO 提醒级别不认得。
            let getui_only = |mutate: &dyn Fn(&mut serde_json::Value)| {
                let mut bad = v2.clone();
                bad["applications"][0]
                    .as_object_mut()
                    .unwrap()
                    .remove("apns");
                mutate(&mut bad["applications"][0]["getui"]["android_vendor"]);
                parse(&serde_json::to_vec(&bad).unwrap()).unwrap()
            };
            let good = getui_only(&|_| {});
            let assembled = |document| {
                assemble(
                    document,
                    &[OfflineDeliveryBackend::Getui],
                    Arc::new(crate::infrastructure::adapters::push_test_support::Tokens::default()),
                    DeliveryRuntime::for_tests(),
                    60_000,
                    5_000,
                )
            };
            assert!(assembled(good).is_ok());
            for bad in [
                getui_only(&|vendor| vendor["vivo_category"] = serde_json::json!("I M")),
                getui_only(&|vendor| {
                    vendor.as_object_mut().unwrap().remove("xiaomi_template_id");
                }),
                getui_only(&|vendor| vendor["oppo_notify_level"] = serde_json::json!(5)),
            ] {
                assert!(assembled(bad).is_err());
            }
        }
    }
}
