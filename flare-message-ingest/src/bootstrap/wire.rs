//! Wire 风格的依赖注入模块
//!
//! Message Ingest 只负责上行消息摄入：发送 gRPC、seq 分配、WAL、PreSend Hook、
//! conversation ensure 与写入主消息流。主流消费、存储/推送 fanout 和消息操作事件由
//! `flare-orchestrator` 独立承担。

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use flare_im_core_contracts::service_names::{CONVERSATION, MESSAGE_INGEST, STORAGE_READER};
use flare_im_core_hooks::hooks::adapters::DefaultHookFactory;
use flare_im_core_hooks::hooks::execution::{
    HookExecutionBuffer, HookExecutionGuard, HookExecutionMetrics, HookExecutionObserver,
    HookExecutionSink, MetricsOnlyHookExecutions,
};
use flare_im_core_hooks::hooks::{
    HookConfig, HookConfigLoader, HookConfigReloader, HookConfigStore, HookDispatcher, HookRegistry,
};
use flare_im_core_message_pipeline::{
    ConversationClient, ConversationRecipientRepository, MqPushRepository,
};
use flare_im_core_seq::SequenceAllocator;
use flare_im_core_service_kit::discovery::RegistryView;
use flare_im_core_service_kit::metrics::MessageOrchestratorMetrics;
use flare_im_server_runtime::auth::{KeySet, SignedContextVerifier};
use flare_im_server_runtime::error::{AnyhowContext, Result};
use flare_im_server_runtime::mq::kafka::KafkaProducer;
use flare_im_server_runtime::mq::nats::NatsProducer;

use crate::application::handlers::command::{
    ConversationEnsureService, MessageIngestHandler, MessageIngestService,
    MessageIngestServiceOptions, WalReplayHandler,
};
use crate::application::policy::{SendRateLimitConfig, SendRateLimiter};
use crate::bootstrap::config::{MessageIngestConfig, MessageIngestSection};
use crate::infrastructure::adapters::conversation_ensure_mq::MqConversationEnsurePublisher;
use crate::infrastructure::adapters::hook_store_postgres::PostgresHookStore;
use crate::infrastructure::adapters::wal_redis::{RedisWalRepository, RedisWalSettings};
use crate::interface::grpc::MessageSendGrpcHandler;
use flare_im_core_message_pipeline::{
    ExtensionOrchestrator, ExtensionRouting, HookExecutionService, RecipientRepository,
};

/// 应用上下文 - 包含所有已初始化的服务
pub struct ApplicationContext {
    pub message_send_grpc: MessageSendGrpcHandler,
    pub wal_replay_handler: Arc<WalReplayHandler>,
    pub config: Arc<MessageIngestConfig>,
    /// 用量预聚合（`messages.accepted`）；启动层把它的 flush 循环挂进运行时。
    pub usage: flare_im_core_usage::UsageReporter,
    /// Hook 配置热加载与执行记录写入；启动层把它们挂进运行时。
    pub hook_tasks: HookBackgroundTasks,
}

/// Hook 运行时的后台任务（配了 Core 库时才有）。
#[derive(Default)]
pub struct HookBackgroundTasks {
    pub reloader: Option<HookConfigReloader>,
    pub writer: Option<HookExecutionWriter>,
}

/// 执行记录的批量写入：缓冲、去处与刷新间隔。
pub struct HookExecutionWriter {
    pub buffer: Arc<HookExecutionBuffer>,
    pub sink: Arc<dyn HookExecutionSink>,
    pub flush_interval: Duration,
}

/// 构建应用上下文。
pub async fn initialize(
    config: Arc<MessageIngestConfig>,
    consul: &flare_im_core_service_kit::discovery::ConsulAgent,
) -> Result<ApplicationContext> {
    // Validate the deployment policy before any I/O: a broken explicit policy path must fail
    // startup even when infrastructure is down. The database hooks come next, ahead of Redis/MQ:
    // when they cannot be read the service does not become ready.
    let static_registry_mode = config.registry.static_mode();
    let deployment_hooks = load_deployment_hooks(&config.service, static_registry_mode)?;
    let (hook_dispatcher, hook_tasks) = build_hook_runtime(
        consul,
        config.as_ref(),
        &deployment_hooks,
        static_registry_mode,
    )
    .await?;

    let redis_client = build_redis_client(&config).await?;
    let mq_producer = build_mq_producer(&config).await?;
    // 摄入是写入证明的签发方。
    let push_repository = MqPushRepository::with_write_signer(
        mq_producer.clone(),
        Some(
            flare_im_core_service_kit::audit_effects::write_proof::ProofSigner::from_base64_der(
                config.service.write_proof_private_key.expose(),
            )
            .map_err(flare_im_server_runtime::error::FlareError::system)?,
        ),
    );

    let (conversation_repository, service_signer) = build_conversation_client(&config)?;

    let recipient_repository: Arc<dyn RecipientRepository> = Arc::new(
        ConversationRecipientRepository::new(conversation_repository.clone()),
    );

    let wal_repository: Arc<dyn crate::domain::write_repo::WalRepository> =
        Arc::new(RedisWalRepository::new(
            redis_client.clone(),
            RedisWalSettings {
                wal_hash_key: Some(config.service.wal_hash_key.clone()),
                wal_ttl_seconds: config.service.wal_ttl_seconds,
                wal_replay_claim_lease_ms: config.service.wal_replay_claim_lease_ms,
            },
        ));

    let sequence_allocator =
        build_sequence_allocator(&config.registry, redis_client.clone(), service_signer).await?;

    let message_ingest_service = Arc::new(MessageIngestService::new(
        push_repository,
        recipient_repository,
        wal_repository.clone(),
        Arc::new(sequence_allocator),
        config.defaults(),
        MessageIngestServiceOptions::new(),
    ));

    let wal_replay_handler = Arc::new(
        WalReplayHandler::new(
            wal_repository,
            message_ingest_service.clone(),
            config.default_app_id.clone(),
        )
        .with_write_verifier(write_verifier(&config)?),
    );

    let hook_execution_service = Arc::new(HookExecutionService::new(
        hook_dispatcher,
        config.default_app_id.clone(),
    ));

    let conversation_ensure_service = Arc::new(ConversationEnsureService::with_cache(
        Some(conversation_repository),
        config.service.session_creation_mode,
        Some(MqConversationEnsurePublisher::new(mq_producer)),
        config.service.conversation_ensure_cache_capacity,
        std::time::Duration::from_secs(config.service.conversation_ensure_cache_ttl_seconds),
    ));

    let extension_orchestrator = Arc::new(ExtensionOrchestrator::new(
        hook_execution_service,
        ExtensionRouting::new(
            config.service.extension_app_allowlist.clone(),
            config.service.extension_hook_message_type_allowlist.clone(),
        ),
    ));

    let ingest_metrics = Arc::new(MessageOrchestratorMetrics::new());

    let message_ingest_handler = MessageIngestHandler::new(
        message_ingest_service,
        extension_orchestrator,
        conversation_ensure_service,
        ingest_metrics.clone(),
    );
    let (message_send_grpc, usage) = wire_message_send(
        &config,
        message_ingest_handler,
        ingest_metrics,
        redis_client,
    )
    .await?;

    tracing::info!(
        service = MESSAGE_INGEST,
        "Message ingest dependencies initialized"
    );

    Ok(ApplicationContext {
        message_send_grpc,
        wal_replay_handler,
        config,
        usage,
        hook_tasks,
    })
}

async fn wire_message_send(
    config: &MessageIngestConfig,
    message_ingest_handler: MessageIngestHandler,
    ingest_metrics: Arc<MessageOrchestratorMetrics>,
    redis_client: Arc<redis::Client>,
) -> Result<(MessageSendGrpcHandler, flare_im_core_usage::UsageReporter)> {
    let (idempotency_store, idem_result_ttl) = build_idempotency_store(config, redis_client);

    let message_ingest_handler = message_ingest_handler.with_idempotency(idempotency_store);
    let (mut message_ingest_handler, app_runtime) =
        attach_app_admission(message_ingest_handler, config).await?;
    message_ingest_handler =
        attach_idempotency_ledger(message_ingest_handler, config, idem_result_ttl)?;

    message_ingest_handler = attach_send_limits(message_ingest_handler, config, &app_runtime);
    let usage = flare_im_core_usage::UsageReporter::from_config(
        MESSAGE_INGEST,
        config.usage_nats_url.as_deref(),
        config.service.usage_window_secs,
    )
    .await?;
    let trusted_integrations =
        flare_im_core_service_kit::trusted_integration::TrustedIntegrationPrincipals::from_list(
            &config.service.trusted_integration_principals,
        );
    let message_ingest_handler = Arc::new(
        message_ingest_handler
            .with_usage(usage.recorder())
            .with_trusted_integrations(trusted_integrations.clone()),
    );

    let message_send_grpc = build_message_send_grpc(
        config,
        message_ingest_handler,
        ingest_metrics,
        trusted_integrations,
    )?;

    Ok((message_send_grpc, usage))
}

/// WAL 重放校验写入证明的公钥；不配则不校验。
fn write_verifier(
    config: &MessageIngestConfig,
) -> Result<Option<flare_im_core_service_kit::audit_effects::write_proof::ProofVerifier>> {
    config
        .service
        .write_proof_public_key
        .as_ref()
        .map(|key| {
            flare_im_core_service_kit::audit_effects::write_proof::ProofVerifier::from_base64_der(
                key.expose(),
            )
        })
        .transpose()
        .map_err(flare_im_server_runtime::error::FlareError::system)
}

/// 发送 gRPC 入口：验签器缺失时只告警，发送接口 fail closed。
fn build_message_send_grpc(
    config: &MessageIngestConfig,
    message_ingest_handler: Arc<MessageIngestHandler>,
    ingest_metrics: Arc<MessageOrchestratorMetrics>,
    trusted_integrations: flare_im_core_service_kit::trusted_integration::TrustedIntegrationPrincipals,
) -> Result<MessageSendGrpcHandler> {
    let message_verifier = send_verifier(
        config
            .service
            .internal_ctx_public_keys
            .as_ref()
            .map(|k| k.expose()),
        config
            .service
            .internal_ctx_public_key
            .as_ref()
            .map(|k| k.expose()),
    )?;
    if message_verifier.is_none() {
        tracing::warn!(
            "internal_ctx_public_keys and internal_ctx_public_key are not configured; message send RPCs fail closed"
        );
    }
    let message_send_grpc =
        MessageSendGrpcHandler::new(message_ingest_handler, ingest_metrics, message_verifier)
            .with_trusted_integrations(trusted_integrations);
    Ok(message_send_grpc)
}

/// 会话读客户端，以摄入自己的 Service 身份签名。
fn build_conversation_client(
    config: &MessageIngestConfig,
) -> Result<(
    Arc<ConversationClient>,
    flare_im_server_runtime::SignedContextSigner,
)> {
    let conversation_channel = flare_im_core_service_kit::discovery::connect_grpc_channel_lazy(
        &config.registry,
        CONVERSATION,
        CONVERSATION,
        flare_im_core_service_kit::discovery::default_static_grpc_fallback(CONVERSATION),
    )
    .map_err(|e| {
        flare_im_server_runtime::error::FlareError::system(format!(
            "lazy conversation channel failed: {e}"
        ))
    })?;
    // 摄入自己的 Service 身份：成员读（WAL 重放、没有入站签名时）与 seq floor 读都以它签名，
    // 读接口只收签名的调用，所以没有 Cell 私钥不启动。
    let service_signer = flare_im_core_service_kit::signed_read::service_signer(
        MESSAGE_INGEST,
        Some(config.service.internal_ctx_private_key.expose()),
    )?
    .ok_or_else(|| {
        flare_im_server_runtime::error::FlareError::system(format!(
            "{MESSAGE_INGEST} needs internal_ctx_private_key"
        ))
    })?;
    let conversation_repository = Arc::new(
        ConversationClient::new(conversation_channel)
            .with_service_read_signer(service_signer.clone(), MESSAGE_INGEST),
    );
    Ok((conversation_repository, service_signer))
}

async fn build_sequence_allocator(
    registry: &flare_im_server_runtime::config::Registry,
    redis_client: Arc<redis::Client>,
    service_signer: flare_im_server_runtime::SignedContextSigner,
) -> Result<SequenceAllocator> {
    let sequence_allocator = SequenceAllocator::new(redis_client, 100)
        .await
        .map_err(|e| {
            flare_im_server_runtime::error::FlareError::system(format!("sequence allocator: {}", e))
        })?;

    // seq 回退自愈：懒连接 storage-reader，用其权威 max_seq 作 seq 分配 floor 下限。
    // 懒连接失败仅告警并退化为普通 INCR（绝不比现状更差），不阻断摄入服务启动。
    // floor 是摄入自己按应用与会话做的读：以摄入的 Service 身份为消息应用签名，不转发可能属于
    // 另一应用的入站签名。
    let floor_channel = flare_im_core_service_kit::discovery::connect_grpc_channel_lazy(
        registry,
        STORAGE_READER,
        STORAGE_READER,
        flare_im_core_service_kit::discovery::default_static_grpc_fallback(STORAGE_READER),
    )
    .map_err(|e| {
        flare_im_server_runtime::error::FlareError::system(format!("sequence floor reader: {e}"))
    })?;
    let sequence_allocator = sequence_allocator.with_floor_provider(Arc::new(
        flare_im_core_service_kit::sequence_floor::StorageSeqFloorProvider::new(
            floor_channel,
            service_signer,
            MESSAGE_INGEST,
        ),
    ));
    Ok(sequence_allocator)
}

/// 摄入边界幂等(按 client_msg_id 去重重发)。reserve_ttl 须 ≥ 单次发送处理时长(覆盖客户端 ack 超时窗口),
/// 否则慢首发会被并发重试误判;result_ttl 覆盖合理重试窗口(含离线重连补发)。复用 WAL 的 Redis 连接。
fn build_idempotency_store(
    config: &MessageIngestConfig,
    redis_client: Arc<redis::Client>,
) -> (
    Arc<crate::infrastructure::adapters::idempotency_redis::RedisIngestIdempotencyStore>,
    u64,
) {
    use crate::infrastructure::adapters::idempotency_redis::MIN_IDEMPOTENCY_RESULT_TTL_SECS;
    let idem_reserve_ttl = config.service.idempotency_reserve_ttl_secs;
    let idem_result_ttl = config.service.idempotency_result_ttl_secs;
    if idem_result_ttl < MIN_IDEMPOTENCY_RESULT_TTL_SECS {
        tracing::warn!(
            configured_secs = idem_result_ttl,
            minimum_secs = MIN_IDEMPOTENCY_RESULT_TTL_SECS,
            "idempotency_result_ttl_secs is shorter than the longest upstream redelivery span; a late retry of an accepted send can be stored twice"
        );
    }
    let idempotency_store = Arc::new(
        crate::infrastructure::adapters::idempotency_redis::RedisIngestIdempotencyStore::new(
            redis_client,
            idem_reserve_ttl,
            idem_result_ttl,
        ),
    );
    (idempotency_store, idem_result_ttl)
}

async fn attach_app_admission(
    message_ingest_handler: MessageIngestHandler,
    config: &MessageIngestConfig,
) -> Result<(
    MessageIngestHandler,
    flare_im_core_service_kit::app_runtime::AppRuntimeCache,
)> {
    // 应用运行时投影（apps 表）：发送限流的 app 阈值先取投影 quota.core.send_qps。
    let app_runtime = match config.app_runtime.as_ref() {
        Some(db) => flare_im_core_service_kit::app_runtime::AppRuntimeCache::connect(
            &db.url,
            db.max_connections.unwrap_or(2),
        )
        .await
        .map_err(flare_im_server_runtime::error::FlareError::system)?,
        None => {
            tracing::info!(
                "app runtime database not configured; send quotas fall back to global rate limits"
            );
            flare_im_core_service_kit::app_runtime::AppRuntimeCache::disabled()
        }
    };
    // strict 无 app_runtime 已在配置检查里拒绝。
    let app_policy = config.service.app_policy;
    tracing::info!(
        policy = app_policy.as_str(),
        enabled = app_runtime.is_enabled(),
        "message-ingest app admission initialized"
    );
    let message_ingest_handler = message_ingest_handler
        .with_app_runtime(app_runtime.clone())
        .with_app_policy(app_policy);
    Ok((message_ingest_handler, app_runtime))
}

/// 发送幂等账本与 apps 表同在 Core 库，复用同一个连接串；池子懒建，供持久回执确认与过 Redis 窗口的重发共用。
fn attach_idempotency_ledger(
    mut message_ingest_handler: MessageIngestHandler,
    config: &MessageIngestConfig,
    idem_result_ttl: u64,
) -> Result<MessageIngestHandler> {
    match config.app_runtime.as_ref() {
        Some(db) => {
            use crate::infrastructure::postgres_read::PostgresIdempotencyLedger;
            let ledger = match config.service.ledger_max_connections {
                Some(limit) => PostgresIdempotencyLedger::connect_with_limit(&db.url, limit)?,
                None => PostgresIdempotencyLedger::connect_lazy(&db.url)?,
            };
            message_ingest_handler = message_ingest_handler.with_idempotency_ledger(
                Arc::new(ledger),
                // 与 Redis 存储实际使用的结果 TTL 一致（它把 0 抬成 1 秒）。
                crate::domain::aggregate::LedgerLookbackPolicy::new(
                    std::time::Duration::from_secs(idem_result_ttl.max(1)),
                ),
            );
        }
        None => tracing::warn!(
            "Core database not configured for message-ingest: resends beyond the Redis dedup window are not checked against the idempotency ledger"
        ),
    }
    Ok(message_ingest_handler)
}

fn attach_send_limits(
    mut message_ingest_handler: MessageIngestHandler,
    config: &MessageIngestConfig,
    app_runtime: &flare_im_core_service_kit::app_runtime::AppRuntimeCache,
) -> MessageIngestHandler {
    let s = &config.service;
    let send_rate_limit_config = SendRateLimitConfig {
        enabled: s.send_rate_limit_enabled,
        app_per_second: s.send_rate_limit_app_per_second,
        app_sender_per_second: s.send_rate_limit_app_sender_per_second,
        app_conversation_per_second: s.send_rate_limit_app_conversation_per_second,
        window_ms: s.send_rate_limit_window_ms,
        max_tracked_keys: s.send_rate_limit_max_tracked_keys,
    };
    // 全局阈值全 0 但投影可用时限流器仍要在：应用配额可能随时投影进来。
    if send_rate_limit_config.is_effective()
        || (send_rate_limit_config.enabled && app_runtime.is_enabled())
    {
        message_ingest_handler = message_ingest_handler
            .with_send_rate_limiter(Arc::new(SendRateLimiter::new(send_rate_limit_config)));
    }
    if s.send_publish_timeout_ms > 0 {
        message_ingest_handler = message_ingest_handler
            .with_send_publish_timeout(std::time::Duration::from_millis(s.send_publish_timeout_ms));
    }
    message_ingest_handler
}

/// 发送接口的验签器：组件公钥集（`FLARE_CORE_INTERNAL_CTX_PUBLIC_KEYS`，按 kid）叠在 Cell 单钥
/// （`FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY`）上，与 Orchestrator 的加载相同。平台代发插件卡的上下文由
/// Capability 以 `kid=capability` 签名，只认公钥集里这把命名的公钥：只装单钥时这类上下文全部
/// 验不过，每张卡都会被当成投递失败。两者都没有时返回 `None`，发送接口 fail closed。
pub fn send_verifier(
    key_set: Option<&str>,
    single_key: Option<&str>,
) -> Result<Option<SignedContextVerifier>> {
    KeySet::from_sources(key_set, single_key)
        .map(|keys| keys.map(SignedContextVerifier::from_key_set))
        .map_err(|e| {
            flare_im_server_runtime::error::FlareError::system(format!(
                "invalid internal context public keys: {e}"
            ))
        })
}

async fn build_redis_client(config: &MessageIngestConfig) -> Result<Arc<redis::Client>> {
    // 连接串含口令：错误里不带 URL。
    let client = redis::Client::open(config.redis_url.as_str())
        .context("failed to open the wal_store Redis client")?;

    Ok(Arc::new(client))
}

async fn build_mq_producer(
    config: &MessageIngestConfig,
) -> Result<Arc<dyn flare_im_server_runtime::mq::producer::Producer>> {
    match config.mq_backend.as_str() {
        "kafka" => {
            let producer = KafkaProducer::new(config).map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "failed to create Kafka producer: {}",
                    e
                ))
            })?;
            Ok(Arc::new(producer))
        }
        "nats" => {
            let producer = NatsProducer::new(config).await.map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "failed to create JetStream producer: {}",
                    e
                ))
            })?;
            Ok(Arc::new(producer))
        }
        other => Err(flare_im_server_runtime::error::FlareError::system(format!(
            "unsupported mq backend: {}",
            other
        ))),
    }
}

fn validate_static_hook_routes(hook_cfg: &HookConfig, static_registry_mode: bool) -> Result<()> {
    if !static_registry_mode {
        return Ok(());
    }
    hook_cfg
        .pre_send
        .iter()
        .filter(|hook| hook.enabled)
        .try_for_each(|hook| hook.validate_static_route())
}

/// 部署文件：缺失或非法就报错，服务不启动。
fn load_deployment_hooks(
    ingest_cfg: &MessageIngestSection,
    static_registry_mode: bool,
) -> Result<HookConfig> {
    let mut loader = HookConfigLoader::new();
    if let Some(p) = &ingest_cfg.hook_config {
        loader = loader.add_candidate(p.clone());
    }
    if let Some(d) = &ingest_cfg.hook_config_dir {
        loader = loader.add_candidate(d.clone());
    }
    let hook_cfg = loader.load().map_err(|e| {
        flare_im_server_runtime::error::FlareError::system(format!("load hook config: {e}"))
    })?;
    validate_static_hook_routes(&hook_cfg, static_registry_mode)?;
    Ok(hook_cfg)
}

/// 部署摘要里写的来源：配置的路径，没配时是内置的空 profile。
fn deployment_source(hook_config: Option<&Path>, hook_config_dir: Option<&Path>) -> String {
    let paths: Vec<String> = [hook_config, hook_config_dir]
        .into_iter()
        .flatten()
        .map(|p| p.display().to_string())
        .collect();
    if paths.is_empty() {
        "embedded:hooks.core.toml".to_string()
    } else {
        paths.join(",")
    }
}

/// 一个 Hook 运行时：部署文件装进部署段，`hook_configs` 全量读进平台段和应用段。读不到库就报错，
/// 服务不就绪。没配 Core 库的进程（本地联调）只跑部署 Hook，不记录执行证据。
async fn build_hook_runtime(
    consul: &flare_im_core_service_kit::discovery::ConsulAgent,
    ingest_cfg: &MessageIngestConfig,
    deployment_hooks: &HookConfig,
    static_registry_mode: bool,
) -> Result<(Arc<HookDispatcher>, HookBackgroundTasks)> {
    let registry = HookRegistry::new();
    // 进程级通道解析器：本服务只有 gRPC Hook 按 authority 取通道。
    let channels = Arc::new(
        flare_im_core_service_kit::discovery::GrpcChannelResolver::new(
            consul.clone(),
            &ingest_cfg.registry,
        ),
    );
    let factory = Arc::new(DefaultHookFactory::new(channels).map_err(|e| {
        flare_im_server_runtime::error::FlareError::system(format!("hook DefaultHookFactory: {e}"))
    })?);

    // DefaultHookFactory installs each enabled definition or returns an error.
    // Disabled definitions must not masquerade as active policy gates in logs.
    deployment_hooks
        .install(&registry, factory.as_ref())
        .map_err(|e| {
            flare_im_server_runtime::error::FlareError::system(format!("install hooks: {e}"))
        })?;
    tracing::info!(
        pre_send = deployment_hooks.enabled_count(),
        "message ingest hooks installed"
    );

    let settings = ingest_cfg.service.hook_runtime_settings();
    let metrics = HookExecutionMetrics::registered();
    let mut tasks = HookBackgroundTasks::default();
    let mut observer: Arc<dyn HookExecutionObserver> =
        Arc::new(MetricsOnlyHookExecutions::new(Arc::clone(&metrics)));

    match ingest_cfg.app_runtime.as_ref() {
        Some(db) => {
            let store = Arc::new(PostgresHookStore::connect_lazy(&db.url)?);
            let mut reloader = HookConfigReloader::new(
                Arc::clone(&store) as Arc<dyn HookConfigStore>,
                Arc::clone(&registry),
                factory,
                static_registry_mode,
            );
            reloader.load_initial().await.map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "load database hooks: {e}"
                ))
            })?;
            tasks.reloader = Some(reloader);

            // 摘要只给页面看：写不进去不影响发送。
            if let Err(error) = store
                .write_deployment_summary(
                    MESSAGE_INGEST,
                    &deployment_source(
                        ingest_cfg.service.hook_config.as_deref(),
                        ingest_cfg.service.hook_config_dir.as_deref(),
                    ),
                    &deployment_hooks.summary(),
                    ingest_cfg.server_id.as_deref(),
                )
                .await
            {
                tracing::warn!(%error, "deployment hook summary not written");
            }

            if settings.executions.enabled {
                let buffer = Arc::new(HookExecutionBuffer::new(
                    settings.executions.buffer_settings(),
                    metrics,
                ));
                observer = buffer.clone();
                tasks.writer = Some(HookExecutionWriter {
                    buffer,
                    sink: store,
                    flush_interval: settings.executions.flush_interval,
                });
            } else {
                tracing::info!("hook execution recording disabled; circuit breakers stay on");
            }
        }
        None => tracing::warn!(
            "Core database not configured for message-ingest: only deployment hooks run, and hook executions are not recorded"
        ),
    }

    let dispatcher = HookDispatcher::new(registry)
        .with_guard(Arc::new(HookExecutionGuard::new(
            settings.circuit,
            observer,
        )))
        .with_budget(Duration::from_millis(
            ingest_cfg.service.extension_pre_send_timeout_ms,
        ));
    Ok((Arc::new(dispatcher), tasks))
}

#[cfg(test)]
mod hook_startup_tests {
    use std::collections::HashMap;

    use flare_im_core_hooks::hooks::{HookDefinition, HookTransportConfig};

    use super::*;

    #[test]
    fn shipped_defaults_select_the_empty_core_profile_not_a_business_profile_link() {
        let value: toml::Value = toml::from_str(include_str!(
            "../../../config/services/flare-message-ingest.toml"
        ))
        .unwrap();
        assert_eq!(
            value["services"]["message_ingest"]["hook_config"].as_str(),
            Some("config/hooks.core.toml")
        );
        let cfg: HookConfig =
            toml::from_str(include_str!("../../../config/hooks.core.toml")).unwrap();
        assert!(cfg.pre_send.is_empty());
    }

    #[test]
    fn static_mode_rejects_discovery_hooks_but_accepts_explicit_uri() {
        let mut config = HookConfig::default();
        config.pre_send.push(HookDefinition {
            name: "policy-pre-send".into(),
            transport: HookTransportConfig::Grpc {
                endpoint: "discovery://policy-hook".into(),
                metadata: HashMap::new(),
            },
            ..Default::default()
        });
        assert!(validate_static_hook_routes(&config, false).is_ok());
        let error = validate_static_hook_routes(&config, true)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("explicit private http(s) gRPC URI"),
            "{error}"
        );
        config.pre_send[0].transport = HookTransportConfig::Grpc {
            endpoint: "http://policy-hook.internal:50210".into(),
            metadata: HashMap::new(),
        };
        assert!(validate_static_hook_routes(&config, true).is_ok());
        config.pre_send[0].transport = HookTransportConfig::Grpc {
            endpoint: "http://".into(),
            metadata: HashMap::new(),
        };
        assert!(validate_static_hook_routes(&config, true).is_err());
    }

    #[test]
    fn static_mode_checks_enabled_hooks_only() {
        let discovery_hook = HookDefinition {
            name: "phase-hook".into(),
            transport: HookTransportConfig::Grpc {
                endpoint: "discovery://policy-hook".into(),
                metadata: HashMap::new(),
            },
            ..Default::default()
        };
        let mut config = HookConfig::default();
        config.pre_send.push(HookDefinition {
            enabled: false,
            ..discovery_hook.clone()
        });
        assert!(validate_static_hook_routes(&config, true).is_ok());
        config.pre_send.push(discovery_hook);
        assert!(validate_static_hook_routes(&config, true).is_err());
    }

    #[test]
    fn a_discovery_profile_requires_static_endpoint_override() {
        let profile = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../crates/flare-im-core-hooks/tests/fixtures/mandatory_pre_send.toml"
        );
        let config = HookConfigLoader::new()
            .add_candidate(profile)
            .load()
            .unwrap();
        assert!(validate_static_hook_routes(&config, false).is_ok());
        assert!(validate_static_hook_routes(&config, true).is_err());
    }

    #[test]
    fn the_deployment_gate_rejects_a_discovery_hook_in_static_mode() {
        let config = crate::bootstrap::config::test_support::test_config(concat!(
            "hook_config = \"",
            env!("CARGO_MANIFEST_DIR"),
            "/../crates/flare-im-core-hooks/tests/fixtures/mandatory_pre_send.toml\""
        ));
        let error = match load_deployment_hooks(&config.service, true) {
            Ok(_) => panic!("a discovery hook must fail the static gate"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("policy-pre-send"), "{error}");
    }

    #[test]
    fn the_summary_names_the_configured_paths_or_the_embedded_profile() {
        assert_eq!(deployment_source(None, None), "embedded:hooks.core.toml");
        assert_eq!(
            deployment_source(
                Some(Path::new("/etc/flare/hooks.toml")),
                Some(Path::new("/etc/flare/hooks.d"))
            ),
            "/etc/flare/hooks.toml,/etc/flare/hooks.d"
        );
    }

    #[tokio::test]
    async fn missing_explicit_policy_fails_before_unconfigured_infrastructure() {
        let missing = std::env::temp_dir().join(format!("missing-hook-{}", uuid::Uuid::new_v4()));
        // Redis 与 NATS 指向不可达地址：策略文件缺失必须先于它们报错。
        let config = crate::bootstrap::config::test_support::test_config(&format!(
            "hook_config = \"{}\"",
            missing.display()
        ));
        let error = match initialize(
            Arc::new(config),
            &flare_im_core_service_kit::discovery::ConsulAgent::new(),
        )
        .await
        {
            Ok(_) => panic!("missing explicit policy must prevent startup"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("load hook config"), "{error}");
    }
}
