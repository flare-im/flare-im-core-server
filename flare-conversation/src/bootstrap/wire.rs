//! Wire 风格的依赖注入模块
//!
//! 类似 Go 的 Wire 框架，提供简单的依赖构建方法

use std::sync::Arc;
use std::time::Duration;

use flare_im_server_runtime::auth::SignedContextVerifier;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;

use crate::application::ConversationAdminQueryHandler;
use crate::application::handlers::{ConversationCommandHandler, ConversationQueryHandler};
use crate::bootstrap::config::ConversationConfig;
use crate::domain::ConversationDomainConfig;
use crate::infrastructure::adapters::event_feed_mq::MqEventFeed;
use crate::infrastructure::adapters::message_cache_redis::RedisMessageCacheInvalidator;
use crate::infrastructure::adapters::presence_redis::RedisPresenceRepository;
use crate::infrastructure::adapters::storage_reader_grpc::StorageReaderClient;
use crate::infrastructure::postgres_read::admin::PostgresConversationAdminRepository;
use crate::infrastructure::postgres_write::PostgresConversationRepository;
use crate::interface::consumer::{ConversationEnsureEventConsumer, ReadReceiptEventConsumer};
use crate::interface::grpc::{ConversationAdminGrpcHandler, ConversationGrpcHandler};

/// 生产装配的会话适配器：Postgres 会话仓储 + Redis 在线状态 + Storage Reader 消息源。
pub type ProductionConversationAdapters = (
    PostgresConversationRepository,
    RedisPresenceRepository,
    StorageReaderClient,
);

/// 生产装配的已读回执消费者。
pub type ProductionReadReceiptConsumer =
    ReadReceiptEventConsumer<PostgresConversationRepository, RedisPresenceRepository>;
/// 生产装配的会话确保消费者。
pub type ProductionConversationEnsureConsumer =
    ConversationEnsureEventConsumer<PostgresConversationRepository, RedisPresenceRepository>;

/// 应用上下文 - 包含所有已初始化的服务
pub struct ApplicationContext {
    pub handler: ConversationGrpcHandler<ProductionConversationAdapters>,
    /// 管理员只读（`ConversationAdminService`）：只认 admin-gateway 转发的 Staff 上下文。
    pub admin_handler: ConversationAdminGrpcHandler<PostgresConversationAdminRepository>,
    /// 配置了 JetStream 且初始化成功时存在，由 bootstrap 后台 `run`（`ctx` 在 MQ 侧重建）
    pub read_receipt_consumer: Option<ProductionReadReceiptConsumer>,
    pub conversation_ensure_consumer: Option<ProductionConversationEnsureConsumer>,
}

/// 构建应用上下文
///
/// 类似 Go Wire 的 Initialize 函数，按照依赖顺序构建所有组件
///
/// 注意：由于 Rust 2024 原生 async fn 不支持 dyn 兼容性，
/// 我们使用泛型 + 具体类型的方式，在编译期确定实现
pub async fn initialize(
    app_config: &flare_im_core_service_kit::config::FlareAppConfig,
    consul: &flare_im_core_service_kit::discovery::ConsulAgent,
) -> Result<ApplicationContext> {
    // 1. 加载会话配置
    let conversation_config = Arc::new(ConversationConfig::load(app_config).map_err(|e| {
        ErrorBuilder::new(
            ErrorCode::InternalError,
            "Failed to load conversation service configuration",
        )
        .details(e.to_string())
        .build_error()
    })?);

    // 2. 创建 Redis 客户端
    let redis_client = Arc::new(
        redis::Client::open(conversation_config.redis_url.clone()).map_err(|e| {
            ErrorBuilder::new(ErrorCode::NetworkError, "Failed to create Redis client")
                .details(e.to_string())
                .build_error()
        })?,
    );

    // 3. 创建 PostgreSQL 连接池（可选）
    let postgres_pool = connect_postgres(&conversation_config).await?;

    // 管理员只读仓储与会话仓储共用连接池，不另开连接。
    let admin_repository = Arc::new(PostgresConversationAdminRepository::new(Arc::clone(
        &postgres_pool,
    )));

    // 4. 创建会话仓储（硬切到 Postgres，会话元数据必须来自持久化读模型）
    let conversation_repo =
        build_conversation_repo(app_config, postgres_pool, conversation_config.clone())?;

    // 5. 创建在线状态仓储
    let presence_repo: Arc<RedisPresenceRepository> = Arc::new(RedisPresenceRepository::new(
        redis_client.clone(),
        conversation_config.presence_prefix.clone(),
    ));

    // 进程级 gRPC 通道解析器：Storage Reader 发现与名册策略服务共用。
    let channels =
        Arc::new(flare_im_core_service_kit::discovery::GrpcChannelResolver::new(consul.clone()));

    // 6. 创建消息提供者（可选）
    let message_provider: Option<Arc<StorageReaderClient>> =
        Some(Arc::new(build_storage_reader_provider(&channels).await?));

    // 7. 构建领域配置
    let domain_config = ConversationDomainConfig::new(conversation_config.recent_message_limit);

    // 8. 构建命令处理器
    let command_handler = Arc::new(ConversationCommandHandler::new(
        conversation_repo.clone(),
        presence_repo.clone(),
    ));

    // 9. 构建查询处理器
    let query_handler = Arc::new(ConversationQueryHandler::new(
        conversation_repo,
        presence_repo,
        message_provider,
        domain_config,
    ));

    // 10. 构建 gRPC 处理器
    let purge_verifier = purge_verifier_from_env()?;
    let roster_policy_endpoint = flare_im_core_service_kit::roster_policy::endpoint_from_env();
    if roster_policy_endpoint.is_none() {
        tracing::warn!(
            "{} is unset; rosters of externally managed groups stay hidden",
            flare_im_core_service_kit::roster_policy::ENDPOINT_ENV
        );
    }
    let grpc_handler = ConversationGrpcHandler::new(Arc::clone(&command_handler), query_handler)
        .with_purge_verifier(purge_verifier)
        .with_trusted_integrations(
            flare_im_core_service_kit::trusted_integration::TrustedIntegrationPrincipals::from_env(
            ),
        )
        .with_roster_policy_endpoint(roster_policy_endpoint, Arc::clone(&channels))
        .with_external_roster_business_types(
            flare_im_core_service_kit::roster_policy::external_business_types_from_env(),
        );
    let staff_verifier = admin_staff_verifier()?;
    let admin_handler = ConversationAdminGrpcHandler::new(
        Arc::new(ConversationAdminQueryHandler::new(admin_repository)),
        staff_verifier,
    );

    let (read_receipt_consumer, conversation_ensure_consumer) =
        build_mq_consumers(&conversation_config, &command_handler).await;

    Ok(ApplicationContext {
        handler: grpc_handler,
        admin_handler,
        read_receipt_consumer,
        conversation_ensure_consumer,
    })
}

/// 连接 PostgreSQL；会话服务没有 Postgres 配置就拒绝启动。
async fn connect_postgres(conversation_config: &ConversationConfig) -> Result<Arc<PgPool>> {
    let postgres_pool = if let Some(ref postgres_url) = conversation_config.postgres_url {
        let max_connections = conversation_config.postgres_max_connections.max(1);
        let min_connections = conversation_config
            .postgres_min_connections
            .min(max_connections);
        Arc::new(
            PgPoolOptions::new()
                .max_connections(max_connections)
                .min_connections(min_connections)
                .acquire_timeout(Duration::from_secs(
                    conversation_config.postgres_acquire_timeout_seconds.max(1),
                ))
                .idle_timeout(Duration::from_secs(
                    conversation_config.postgres_idle_timeout_seconds.max(1),
                ))
                .max_lifetime(Duration::from_secs(
                    conversation_config.postgres_max_lifetime_seconds.max(1),
                ))
                .connect(postgres_url)
                .await
                .map_err(|e| {
                    ErrorBuilder::new(ErrorCode::DatabaseError, "Failed to connect to PostgreSQL")
                        .details(e.to_string())
                        .build_error()
                })?,
        )
    } else {
        return Err(ErrorBuilder::new(
            ErrorCode::InvalidParameter,
            "postgres config is required for conversation service",
        )
        .build_error());
    };
    Ok(postgres_pool)
}

/// 会话仓储（硬切到 Postgres，会话元数据必须来自持久化读模型）。
fn build_conversation_repo(
    app_config: &flare_im_core_service_kit::config::FlareAppConfig,
    postgres_pool: Arc<PgPool>,
    conversation_config: Arc<ConversationConfig>,
) -> Result<Arc<PostgresConversationRepository>> {
    let mut conversation_repo =
        PostgresConversationRepository::new(postgres_pool, conversation_config.postgres_settings());
    // storage-reader 读消息热缓存时，清除历史要在同一个 Redis 上失效被删的消息。
    if let Some(cache_url) = RedisMessageCacheInvalidator::storage_reader_redis_url(app_config) {
        let cache_client = redis::Client::open(cache_url).map_err(|e| {
            ErrorBuilder::new(
                ErrorCode::NetworkError,
                "Failed to create storage cache Redis client",
            )
            .details(e.to_string())
            .build_error()
        })?;
        conversation_repo = conversation_repo.with_message_cache_invalidator(Arc::new(
            RedisMessageCacheInvalidator::new(Arc::new(cache_client)),
        ));
    }
    Ok(Arc::new(conversation_repo))
}

/// 消息提供者：固定地址优先，否则走服务发现。
async fn build_storage_reader_provider(
    channels: &Arc<flare_im_core_service_kit::discovery::GrpcChannelResolver>,
) -> Result<StorageReaderClient> {
    use flare_im_core_contracts::service_names::{STORAGE_READER, get_service_name};
    let storage_reader_service = get_service_name(STORAGE_READER);
    let explicit_url = storage_reader_url(
        std::env::var("FLARE_CORE_CONVERSATION_STORAGE_READER_SERVICE_URL").ok(),
        std::env::var("FLARE_CORE_STORAGE_READER_GRPC_ADDR").ok(),
    )?;
    let discover_name = storage_reader_service.clone();
    let consul = channels.consul().clone();
    let provider = build_message_provider(
        explicit_url,
        storage_reader_service,
        Arc::clone(channels),
        async move || {
            flare_im_core_service_kit::discovery::create_discover(&consul, &discover_name)
                .await
                .map_err(|e| {
                    ErrorBuilder::new(
                        ErrorCode::NetworkError,
                        format!(
                            "Failed to create storage reader service discover for {}: {}",
                            discover_name, e
                        ),
                    )
                    .build_error()
                })
        },
    )
    .await?;
    Ok(provider)
}

/// 管理员只读只认网关 admin 分区签的 Staff `x-flare-ctx`（Cell 公钥集，Staff 钉死
/// kid=gateway）；没配公钥时 fail closed（UNAUTHENTICATED）。
fn admin_staff_verifier() -> Result<Option<SignedContextVerifier>> {
    let staff_verifier = match SignedContextVerifier::from_env_optional(
        flare_im_core_service_kit::env_registry::CORE_ENV,
    ) {
        Ok(Some(_)) => Some(
            flare_im_core_service_kit::staff_context::admin_staff_verifier_from_env(
                "conversation",
            )?,
        ),
        Ok(None) => {
            tracing::warn!(
                "FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY(S) missing; conversation admin RPCs fail closed"
            );
            None
        }
        Err(error) => {
            return Err(ErrorBuilder::new(
                ErrorCode::ConfigurationError,
                format!("invalid Cell public key set for conversation: {error}"),
            )
            .build_error());
        }
    };
    Ok(staff_verifier)
}

/// PurgeConversationHistory 逐 RPC 验受信业务集成服务的签名；没配公钥时该 RPC fail closed。
fn purge_verifier_from_env() -> Result<Option<SignedContextVerifier>> {
    let purge_verifier = match std::env::var("FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY") {
        Ok(material) => Some(
            SignedContextVerifier::from_public_key(&material).map_err(|_| {
                ErrorBuilder::new(
                    ErrorCode::ConfigurationError,
                    "invalid FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY for conversation",
                )
                .build_error()
            })?,
        ),
        Err(_) => {
            tracing::warn!(
                "FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY is missing; PurgeConversationHistory fails closed"
            );
            None
        }
    };
    Ok(purge_verifier)
}

/// 配了 MQ 才建已读回执与会话确保消费者；初始化失败只告警跳过。
async fn build_mq_consumers(
    conversation_config: &ConversationConfig,
    command_handler: &Arc<
        ConversationCommandHandler<PostgresConversationRepository, RedisPresenceRepository>,
    >,
) -> (
    Option<ProductionReadReceiptConsumer>,
    Option<ProductionConversationEnsureConsumer>,
) {
    let mq_consumers_enabled =
        conversation_config.mq_backend == "kafka" || conversation_config.jetstream_url.is_some();
    let mq_settings = conversation_config.mq_settings();
    let read_receipt_consumer = if mq_consumers_enabled {
        match MqEventFeed::read_receipt(&mq_settings).await {
            Ok(feed) => Some(ReadReceiptEventConsumer::new(
                feed,
                Arc::clone(command_handler),
            )),
            Err(e) => {
                tracing::warn!(error = %e, "ReadReceipt JetStream consumer init failed, skipping");
                None
            }
        }
    } else {
        None
    };

    let conversation_ensure_consumer = if mq_consumers_enabled {
        match MqEventFeed::conversation_ensure(&mq_settings).await {
            Ok(feed) => Some(ConversationEnsureEventConsumer::new(
                feed,
                Arc::clone(command_handler),
            )),
            Err(e) => {
                tracing::warn!(error = %e, "ConversationEnsure JetStream consumer init failed, skipping");
                None
            }
        }
    } else {
        None
    };
    (read_receipt_consumer, conversation_ensure_consumer)
}

/// Storage Reader 的固定地址只认一个变量：`FLARE_CORE_CONVERSATION_STORAGE_READER_SERVICE_URL`（见
/// [`explicit_storage_reader_url`]）。旧变量 `FLARE_CORE_STORAGE_READER_GRPC_ADDR`（`host:port`，曾只在单条查询
/// 与批量扇出的回退里各读一次，批量路径的默认端口 50091 实为 push-proxy）仍兼容：新变量没设时
/// 采用它并告警改名；两个都设时以新变量为准，告警旧变量被忽略。旧变量因此从「服务发现缺失或
/// 失败时的回退」变成了与新变量同义的固定地址：设了就不做服务发现。
fn storage_reader_url(url: Option<String>, legacy_addr: Option<String>) -> Result<Option<String>> {
    let url = explicit_storage_reader_url(url)?;
    let legacy = legacy_addr
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    Ok(match (url, legacy) {
        (Some(url), Some(_)) => {
            tracing::warn!(
                "FLARE_CORE_STORAGE_READER_GRPC_ADDR is ignored because FLARE_CORE_CONVERSATION_STORAGE_READER_SERVICE_URL is set; remove the old variable"
            );
            Some(url)
        }
        (Some(url), None) => Some(url),
        (None, Some(addr)) => {
            let url = if addr.starts_with("http://") || addr.starts_with("https://") {
                addr
            } else {
                format!("http://{addr}")
            };
            tracing::warn!(
                url = %url,
                "FLARE_CORE_STORAGE_READER_GRPC_ADDR is deprecated; set FLARE_CORE_CONVERSATION_STORAGE_READER_SERVICE_URL instead"
            );
            Some(url)
        }
        (None, None) => None,
    })
}

/// `FLARE_CORE_CONVERSATION_STORAGE_READER_SERVICE_URL`：Storage Reader 的显式地址。设了就直连、不做服务发现，
/// 单容器 static 注册模式由 `release/supervise-core.toml` 写成容器内的监听地址。只收
/// `http://`、`https://`；空值等于没设。
fn explicit_storage_reader_url(raw: Option<String>) -> Result<Option<String>> {
    let Some(url) = raw.map(|value| value.trim().to_string()) else {
        return Ok(None);
    };
    if url.is_empty() {
        return Ok(None);
    }
    if url.starts_with("http://") || url.starts_with("https://") {
        Ok(Some(url))
    } else {
        Err(ErrorBuilder::new(
            ErrorCode::ConfigurationError,
            "FLARE_CORE_CONVERSATION_STORAGE_READER_SERVICE_URL must be an http:// or https:// URL",
        )
        .build_error())
    }
}

/// 消息提供者：有显式地址就直连（不调用 `discover`，也不打印回退告警）；否则按服务发现；
/// 发现也未配置时启动时告警一次，固定连单 Cell 默认地址（Storage Reader 的 60083），单条查询与
/// 批量扇出共用这一条懒连接通道。
async fn build_message_provider<D>(
    explicit_url: Option<String>,
    service_name: String,
    channels: Arc<flare_im_core_service_kit::discovery::GrpcChannelResolver>,
    discover: D,
) -> Result<StorageReaderClient>
where
    D: AsyncFnOnce() -> Result<Option<flare_im_core_service_kit::ServiceDiscover>>,
{
    if let Some(url) = explicit_url {
        tracing::info!(url = %url, "Storage Reader at its explicit address; service discovery not used");
        return StorageReaderClient::with_static_endpoint(&url);
    }
    Ok(match discover().await? {
        Some(discover) => StorageReaderClient::with_service_client(
            service_name,
            flare_im_server_runtime::discovery::ServiceClient::new(discover),
            channels,
        ),
        None => {
            let url = flare_im_core_service_kit::discovery::default_static_grpc_fallback(
                flare_im_core_contracts::service_names::STORAGE_READER,
            );
            tracing::warn!(
                url,
                "Storage Reader service discovery not configured and no address set; using the single-Cell default (set FLARE_CORE_CONVERSATION_STORAGE_READER_SERVICE_URL)"
            );
            StorageReaderClient::with_static_endpoint(url)?
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::sync::Mutex;

    const FALLBACK_WARNING: &str = "Storage Reader service discovery not configured";

    /// 收集本线程上的日志输出。
    #[derive(Clone, Default)]
    struct Captured(Arc<Mutex<Vec<u8>>>);

    impl Write for Captured {
        fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buffer);
            Ok(buffer.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl Captured {
        fn text(&self) -> String {
            String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
        }
    }

    fn capture() -> (Captured, tracing::subscriber::DefaultGuard) {
        let captured = Captured::default();
        let writer = captured.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::INFO)
            .finish();
        (captured, tracing::subscriber::set_default(subscriber))
    }

    #[test]
    fn explicit_url_accepts_http_schemes_and_treats_blank_as_unset() {
        assert_eq!(explicit_storage_reader_url(None).unwrap(), None);
        assert_eq!(
            explicit_storage_reader_url(Some("  ".into())).unwrap(),
            None
        );
        assert_eq!(
            explicit_storage_reader_url(Some(" http://127.0.0.1:60083 ".into())).unwrap(),
            Some("http://127.0.0.1:60083".to_string())
        );
        assert!(
            explicit_storage_reader_url(Some("https://reader.internal:443".into()))
                .unwrap()
                .is_some()
        );
        assert!(explicit_storage_reader_url(Some("127.0.0.1:60083".into())).is_err());
    }

    #[tokio::test]
    async fn an_explicit_url_skips_discovery_and_the_fallback_warning() {
        let (captured, _guard) = capture();
        let provider = build_message_provider(
            Some("http://127.0.0.1:60083".into()),
            "storage-reader".into(),
            Default::default(),
            async || -> Result<Option<flare_im_core_service_kit::ServiceDiscover>> {
                panic!("discovery must not run when the address is explicit")
            },
        )
        .await
        .unwrap();
        // The lazy channel answers without discovery or a connection attempt.
        assert!(provider.client().await.is_ok());
        let logs = captured.text();
        assert!(!logs.contains(FALLBACK_WARNING), "{logs}");
        assert!(
            logs.contains("Storage Reader at its explicit address"),
            "{logs}"
        );
    }

    #[tokio::test]
    async fn without_an_address_or_discovery_the_fallback_is_still_reported() {
        let (captured, _guard) = capture();
        let provider = build_message_provider(
            None,
            "storage-reader".into(),
            Default::default(),
            async || Ok(None),
        )
        .await
        .unwrap();
        let logs = captured.text();
        assert!(logs.contains(FALLBACK_WARNING), "{logs}");
        // 回退到 Storage Reader 自己的端口，而不是 push-proxy 的 50091。
        assert_eq!(provider.static_endpoint(), Some("http://127.0.0.1:60083"));
        // 只在构造时告警一次；取通道不再逐次建连、也不再告警。
        assert!(provider.client().await.is_ok());
        assert!(provider.client().await.is_ok());
        assert_eq!(captured.text().matches(FALLBACK_WARNING).count(), 1);
    }

    #[test]
    fn one_variable_names_the_storage_reader_and_the_old_name_still_works() {
        let (captured, _guard) = capture();
        assert_eq!(storage_reader_url(None, None).unwrap(), None);
        assert_eq!(
            storage_reader_url(Some("http://reader:60083".into()), None).unwrap(),
            Some("http://reader:60083".to_string())
        );
        assert!(
            !captured
                .text()
                .contains("FLARE_CORE_STORAGE_READER_GRPC_ADDR")
        );

        // 旧名：host:port 补成 http://，告警改名。
        assert_eq!(
            storage_reader_url(None, Some(" reader-old:60083 ".into())).unwrap(),
            Some("http://reader-old:60083".to_string())
        );
        assert!(
            captured
                .text()
                .contains("FLARE_CORE_STORAGE_READER_GRPC_ADDR is deprecated"),
            "{}",
            captured.text()
        );

        // 两个都设：新变量为准，旧变量被忽略并告警。
        assert_eq!(
            storage_reader_url(
                Some("http://reader-new:60083".into()),
                Some("reader-old:60083".into())
            )
            .unwrap(),
            Some("http://reader-new:60083".to_string())
        );
        assert!(
            captured
                .text()
                .contains("FLARE_CORE_STORAGE_READER_GRPC_ADDR is ignored")
        );

        // 新变量格式错仍拒绝启动；旧变量为空等于没设。
        assert!(storage_reader_url(Some("reader:60083".into()), None).is_err());
        assert_eq!(storage_reader_url(None, Some("  ".into())).unwrap(), None);
    }
}
