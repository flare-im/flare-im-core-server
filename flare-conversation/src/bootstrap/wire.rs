//! Wire 风格的依赖注入模块
//!
//! 类似 Go 的 Wire 框架，提供简单的依赖构建方法

use std::sync::Arc;
use std::time::Duration;

use flare_im_core_contracts::service_names::STORAGE_READER;
use flare_im_core_service_kit::discovery::{GrpcChannelResolver, RegistryView, ServiceClient};
use flare_im_server_runtime::auth::{KeySet, SignedContextVerifier, kid};
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};
use flare_im_server_runtime_config::{Registry, Secret};
use flare_im_server_runtime_gateway::{
    context::RpcContextLayer,
    routes::{Routes, descriptor_digest},
};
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
    /// 管理员只读，由 RPC 描述集校验签名应用与权限。
    pub admin_handler: ConversationAdminGrpcHandler<PostgresConversationAdminRepository>,
    pub admin_context: RpcContextLayer,
    /// 配置了 JetStream 且初始化成功时存在，由 bootstrap 后台 `run`（`ctx` 在 MQ 侧重建）
    pub read_receipt_consumer: Option<ProductionReadReceiptConsumer>,
    pub conversation_ensure_consumer: Option<ProductionConversationEnsureConsumer>,
}

/// 构建应用上下文：按依赖顺序装配全部组件。
///
/// 注意：由于 Rust 2024 原生 async fn 不支持 dyn 兼容性，
/// 我们使用泛型 + 具体类型的方式，在编译期确定实现
pub async fn initialize(
    config: &ConversationConfig,
    consul: &flare_im_core_service_kit::discovery::ConsulAgent,
) -> Result<ApplicationContext> {
    let section = &config.section;
    let redis_client = Arc::new(redis::Client::open(config.redis_url.as_str()).map_err(|e| {
        ErrorBuilder::new(ErrorCode::NetworkError, "Failed to create Redis client")
            .details(e.to_string())
            .build_error()
    })?);

    let postgres_pool = connect_postgres(config).await?;

    // 管理员只读仓储与会话仓储共用连接池，不另开连接。
    let admin_repository = Arc::new(PostgresConversationAdminRepository::new(Arc::clone(
        &postgres_pool,
    )));

    // 会话仓储（硬切到 Postgres，会话元数据必须来自持久化读模型）
    let conversation_repo = build_conversation_repo(config, postgres_pool)?;

    let presence_repo: Arc<RedisPresenceRepository> = Arc::new(RedisPresenceRepository::new(
        redis_client.clone(),
        section.presence_prefix.clone(),
    ));

    // 进程级 gRPC 通道解析器：Storage Reader 发现与名册策略服务共用。
    let channels = Arc::new(GrpcChannelResolver::new(consul.clone(), &config.registry));

    let message_provider: Option<Arc<StorageReaderClient>> = Some(Arc::new(
        build_storage_reader_provider(&config.registry, &channels).await?,
    ));

    let domain_config = ConversationDomainConfig::new(section.recent_message_limit);

    let command_handler = Arc::new(ConversationCommandHandler::new(
        conversation_repo.clone(),
        presence_repo.clone(),
    ));

    let query_handler = Arc::new(ConversationQueryHandler::new(
        conversation_repo,
        presence_repo,
        message_provider,
        domain_config,
    ));

    let purge_verifier = purge_verifier(section.internal_ctx_public_key.as_ref())?;
    let roster_policy_endpoint = section
        .roster_policy_endpoint
        .as_ref()
        .map(|url| url.as_str().trim_end_matches('/').to_string());
    if roster_policy_endpoint.is_none() {
        tracing::warn!(
            "services.conversation.roster_policy_endpoint is unset; rosters of externally managed groups stay hidden"
        );
    }
    let grpc_handler = ConversationGrpcHandler::new(Arc::clone(&command_handler), query_handler)
        .with_purge_verifier(purge_verifier)
        .with_trusted_integrations(
            flare_im_core_service_kit::trusted_integration::TrustedIntegrationPrincipals::from_list(
                &section.trusted_integration_principals,
            ),
        )
        .with_roster_policy_endpoint(roster_policy_endpoint, Arc::clone(&channels))
        .with_external_roster_business_types(section.external_roster_business_types.clone());
    let staff_verifier = admin_staff_verifier(
        section.internal_ctx_public_keys.as_ref(),
        section.internal_ctx_public_key.as_ref(),
    )?;
    let descriptor = flare_grpc_proto::FILE_DESCRIPTOR_SET;
    let routes = Routes::load(descriptor, descriptor_digest(descriptor))
        .map_err(|error| {
            ErrorBuilder::new(ErrorCode::ConfigurationError, format!("admin routes: {error}"))
                .build_error()
        })?
        .for_services(&["flare.conversation.v1.ConversationAdminService"]);
    let admin_context = RpcContextLayer::new(
        &routes,
        staff_verifier.clone().unwrap_or_else(|| {
            SignedContextVerifier::from_key_set(KeySet::empty())
                .require_staff_kid([kid::ADMIN_GATEWAY])
        }),
        4 * 1024 * 1024,
    );
    let admin_handler = ConversationAdminGrpcHandler::new(
        Arc::new(ConversationAdminQueryHandler::new(admin_repository)),
        staff_verifier,
    );

    let (read_receipt_consumer, conversation_ensure_consumer) =
        build_mq_consumers(config, &command_handler).await;

    Ok(ApplicationContext {
        handler: grpc_handler,
        admin_handler,
        admin_context,
        read_receipt_consumer,
        conversation_ensure_consumer,
    })
}

/// 连接 PostgreSQL（`services.conversation.postgres` 引用的资源）；超时用代码默认。
async fn connect_postgres(config: &ConversationConfig) -> Result<Arc<PgPool>> {
    let postgres = &config.postgres;
    let max_connections = postgres.max_connections.unwrap_or(24).max(1);
    let min_connections = postgres.min_connections.unwrap_or(4).min(max_connections);
    let pool = PgPoolOptions::new()
        .max_connections(max_connections)
        .min_connections(min_connections)
        .acquire_timeout(Duration::from_secs(
            postgres.acquire_timeout_seconds.unwrap_or(10).max(1),
        ))
        .idle_timeout(Duration::from_secs(
            postgres.idle_timeout_seconds.unwrap_or(300).max(1),
        ))
        .max_lifetime(Duration::from_secs(
            postgres.max_lifetime_seconds.unwrap_or(1800).max(1),
        ))
        .connect(&postgres.url)
        .await
        .map_err(|e| {
            ErrorBuilder::new(ErrorCode::DatabaseError, "Failed to connect to PostgreSQL")
                .details(e.to_string())
                .build_error()
        })?;
    Ok(Arc::new(pool))
}

/// 会话仓储（硬切到 Postgres，会话元数据必须来自持久化读模型）。
fn build_conversation_repo(
    config: &ConversationConfig,
    postgres_pool: Arc<PgPool>,
) -> Result<Arc<PostgresConversationRepository>> {
    let mut conversation_repo =
        PostgresConversationRepository::new(postgres_pool, config.postgres_settings());
    // storage-reader 读消息热缓存时，清除历史要在同一个 Redis 上失效被删的消息。
    if let Some(cache_url) = &config.message_cache_redis_url {
        let cache_client = redis::Client::open(cache_url.as_str()).map_err(|e| {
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

/// 消息提供者：静态注册模式用地址簿 `registry.static.core.storage_reader`，否则走服务发现。
async fn build_storage_reader_provider(
    registry: &Registry,
    channels: &Arc<GrpcChannelResolver>,
) -> Result<StorageReaderClient> {
    if registry.static_mode() {
        let url = registry.static_endpoint(STORAGE_READER)?;
        tracing::info!(url = %url, "Storage Reader at its static address");
        return StorageReaderClient::with_static_endpoint(&url);
    }
    let discover = flare_im_core_service_kit::discovery::create_discover_from_config(
        channels.consul(),
        registry,
        STORAGE_READER,
    )
    .await
    .map_err(|e| {
        ErrorBuilder::new(
            ErrorCode::NetworkError,
            format!("Failed to create storage reader service discover for {STORAGE_READER}: {e}"),
        )
        .build_error()
    })?
    .ok_or_else(|| {
        ErrorBuilder::new(
            ErrorCode::ConfigurationError,
            "service discovery is not configured for the Storage Reader",
        )
        .build_error()
    })?;
    Ok(StorageReaderClient::with_service_client(
        STORAGE_READER,
        ServiceClient::new(discover),
        Arc::clone(channels),
    ))
}

/// 管理员只读只认管理网关的专用 RPC 签名密钥。
fn admin_staff_verifier(
    keys_spec: Option<&Secret>,
    single_key: Option<&Secret>,
) -> Result<Option<SignedContextVerifier>> {
    if keys_spec.is_none() && single_key.is_none() {
        tracing::warn!(
            "services.conversation.internal_ctx_public_key(s) missing; conversation admin RPCs fail closed"
        );
        return Ok(None);
    }
    let Some(keys) = KeySet::from_sources(
        keys_spec.map(Secret::expose), single_key.map(Secret::expose),
    )? else {
        return Ok(None);
    };
    let signer = kid::ADMIN_GATEWAY;
    Ok(keys.contains(signer).then(|| {
        SignedContextVerifier::from_key_set(keys).require_staff_kid([signer])
    }))
}

/// PurgeConversationHistory 逐 RPC 验受信业务集成服务的签名；没配公钥时该 RPC fail closed。
fn purge_verifier(public_key: Option<&Secret>) -> Result<Option<SignedContextVerifier>> {
    let Some(key) = public_key else {
        tracing::warn!(
            "services.conversation.internal_ctx_public_key is missing; PurgeConversationHistory fails closed"
        );
        return Ok(None);
    };
    SignedContextVerifier::from_public_key(key.expose())
        .map(Some)
        .map_err(|_| {
            ErrorBuilder::new(
                ErrorCode::ConfigurationError,
                format!("invalid {} for conversation", key.reference()),
            )
            .build_error()
        })
}

/// 配了 MQ 才建已读回执与会话确保消费者；初始化失败只告警跳过。
async fn build_mq_consumers(
    config: &ConversationConfig,
    command_handler: &Arc<
        ConversationCommandHandler<PostgresConversationRepository, RedisPresenceRepository>,
    >,
) -> (
    Option<ProductionReadReceiptConsumer>,
    Option<ProductionConversationEnsureConsumer>,
) {
    let mq_settings = &config.mq;
    if mq_settings.mq_backend != "kafka" && mq_settings.jetstream_url.is_none() {
        return (None, None);
    }
    let read_receipt_consumer = match MqEventFeed::read_receipt(mq_settings).await {
        Ok(feed) => Some(ReadReceiptEventConsumer::new(
            feed,
            Arc::clone(command_handler),
        )),
        Err(e) => {
            tracing::warn!(error = %e, "ReadReceipt JetStream consumer init failed, skipping");
            None
        }
    };
    let conversation_ensure_consumer = match MqEventFeed::conversation_ensure(mq_settings).await {
        Ok(feed) => Some(ConversationEnsureEventConsumer::new(
            feed,
            Arc::clone(command_handler),
        )),
        Err(e) => {
            tracing::warn!(error = %e, "ConversationEnsure JetStream consumer init failed, skipping");
            None
        }
    };
    (read_receipt_consumer, conversation_ensure_consumer)
}

#[cfg(test)]
mod tests {
    use super::*;
    use flare_im_server_runtime_config::{ConfigArgs, ConfigTree};

    fn registry(vars: &[(&str, &str)]) -> Registry {
        let vars = vars.iter().map(|(k, v)| (k.to_string(), v.to_string()));
        ConfigTree::from_sources(
            &flare_im_core_service_kit::config::PRODUCT,
            &ConfigArgs::default(),
            vars,
        )
        .expect("config tree")
        .runtime()
        .registry
        .clone()
    }

    #[tokio::test]
    async fn static_mode_reaches_the_storage_reader_from_the_address_book() {
        let registry = registry(&[
            ("FLARE_CORE__REGISTRY__MODE", "static"),
            (
                "FLARE_CORE__REGISTRY__STATIC__CORE__STORAGE_READER",
                "http://127.0.0.1:60083",
            ),
        ]);
        let provider = build_storage_reader_provider(&registry, &Default::default())
            .await
            .unwrap();
        assert_eq!(provider.static_endpoint(), Some("http://127.0.0.1:60083"));
        // 懒连接：取通道不需要下游在线。
        assert!(provider.client().await.is_ok());
    }

    #[tokio::test]
    async fn static_mode_without_an_address_refuses_to_start() {
        let registry = registry(&[("FLARE_CORE__REGISTRY__MODE", "static")]);
        assert!(
            build_storage_reader_provider(&registry, &Default::default())
                .await
                .is_err()
        );
    }
}
