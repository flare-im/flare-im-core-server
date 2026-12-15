use std::sync::Arc;

use flare_im_server_runtime::error::{AnyhowContext, Result};
use sqlx::ConnectOptions;
use sqlx::postgres::PgConnectOptions;
use sqlx::postgres::PgPoolOptions;

use crate::application::handlers::{MessageExportCommandHandler, MessageStorageQueryHandler};
use crate::bootstrap::config::StorageReaderConfig;
use crate::domain::read_repo::MessageStorage;
use crate::infrastructure::adapters::message_cache_redis::{RedisCacheConfig, RedisMessageCache};
use crate::infrastructure::adapters::roster_policy_grpc::GrpcRosterPolicy;
use crate::infrastructure::postgres_read::PgMessageStorage;
use crate::infrastructure::postgres_read::base::PostgresBaseStorage;
use crate::interface::grpc::StorageReaderGrpcHandler;
use flare_im_core_service_kit::redis_connection::SharedRedisConnection;
use flare_im_core_service_kit::staff_context::{management_rpc_layer, management_rpc_verifier};
use flare_im_server_runtime::gateway::context::RpcContextLayer;

// 类型别名，简化泛型参数
pub type MessageStorageType = PgMessageStorage;
type QueryHandlerType = MessageStorageQueryHandler<MessageStorageType>;
type GrpcHandlerType = StorageReaderGrpcHandler<MessageStorageType>;

/// 应用上下文 - 包含所有已初始化的服务
pub struct ApplicationContext<M>
where
    M: MessageStorage + Send + Sync + Clone + 'static,
{
    pub handler: StorageReaderGrpcHandler<M>,
    pub admin_context: RpcContextLayer,
    pub audit_delivery: (
        Arc<sqlx::PgPool>,
        flare_im_core_service_kit::audit_effects::AuditEffects,
    ),
}

/// 构建应用上下文
///
/// 类似 Go Wire 的 Initialize 函数，按照依赖顺序构建所有组件
///
/// # 参数
/// * `config` - 已加载的存储读取器配置
///
/// # 返回
/// * `ApplicationContext` - 构建好的应用上下文
pub async fn initialize(
    config: StorageReaderConfig,
    consul: &flare_im_core_service_kit::discovery::ConsulAgent,
) -> Result<ApplicationContext<MessageStorageType>> {
    // 1. 创建基础存储组件（在 wire 中建池并开启 SQL 日志便于调试）
    let connect_opts: PgConnectOptions = config
        .postgres_url
        .parse::<PgConnectOptions>()
        .with_context(|| "Invalid PostgreSQL URL")?
        .log_statements(log::LevelFilter::Trace);
    let pool = PgPoolOptions::new()
        .max_connections(config.postgres_max_connections)
        .min_connections(config.postgres_min_connections)
        .acquire_timeout(std::time::Duration::from_secs(
            config.postgres_acquire_timeout_seconds,
        ))
        .idle_timeout(Some(std::time::Duration::from_secs(
            config.postgres_idle_timeout_seconds,
        )))
        .max_lifetime(Some(std::time::Duration::from_secs(
            config.postgres_max_lifetime_seconds,
        )))
        .test_before_acquire(true)
        .connect_with(connect_opts)
        .await
        .with_context(|| "Failed to connect to PostgreSQL")?;
    let cache: Option<Arc<RedisMessageCache>> = match &config.redis_url {
        Some(redis_url) => {
            let client =
                redis::Client::open(redis_url.as_str()).with_context(|| "Invalid Redis URL")?;
            // 一个进程一条共享的 Redis 连接（有界建连、应答与重建）。
            Some(Arc::new(RedisMessageCache::new(
                Arc::new(SharedRedisConnection::new(client, config.redis_limits)),
                &RedisCacheConfig {
                    message_ttl_seconds: config.redis_message_cache_ttl_seconds,
                    session_ttl_seconds: config.redis_session_cache_ttl_seconds,
                },
            )))
        }
        None => None,
    };
    let audit_delivery = (
        Arc::new(pool.clone()),
        flare_im_core_service_kit::audit_effects::AuditEffects::from_url(
            "storage-reader",
            config.audit_nats_url.as_deref(),
        )
        .await?,
    );
    let postgres_base_storage = PostgresBaseStorage::from_pool_and_cache(pool, cache.clone())
        .await
        .with_context(|| "Failed to create PostgreSQL base storage")?;

    // 3. 创建优化的消息存储实例（实现 MessageStorage trait）
    let storage: Arc<MessageStorageType> = Arc::new(MessageStorageType::new(
        postgres_base_storage.clone(),
        cache,
        None,
    ));
    tracing::info!("Using PostgreSQL storage with optimizations");

    // 4. 查询处理器（群通知身份经名册策略服务裁剪）与导出任务命令处理器。
    let roster_policy = GrpcRosterPolicy::new(
        // 进程级 gRPC 通道解析器。
        Arc::new(
            flare_im_core_service_kit::discovery::GrpcChannelResolver::new(
                consul.clone(),
                &config.registry,
            ),
        ),
        config.roster_policy_endpoint.clone(),
    );
    let command_handler = Arc::new(MessageExportCommandHandler::new(storage.clone()));
    let retention = SharedRedisConnection::new(
        redis::Client::open(config.wal_store_url.as_str())
            .with_context(|| "Invalid retention store")?,
        config.redis_limits,
    );
    let query_handler: Arc<QueryHandlerType> = Arc::new(
        QueryHandlerType::new(storage)
            .with_roster_policy(Arc::new(roster_policy))
            .with_retention(Arc::new(retention)),
    );

    // 管理检索只信管理网关的专用签名密钥。
    let keys_spec = config.internal_ctx_public_keys.as_ref().map(|k| k.expose());
    let single_key = Some(config.internal_ctx_public_key.expose());
    let cell_keys = flare_im_server_runtime::auth::KeySet::from_sources(keys_spec, single_key)
        .map_err(|error| {
            flare_im_server_runtime::error::FlareError::system(format!(
                "invalid Cell public key set for storage reader: {error}"
            ))
        })?;
    let head_verifier = cell_keys
        .clone()
        .map(flare_im_server_runtime::SignedContextVerifier::from_key_set);
    let staff_verifier = management_rpc_verifier(
        cell_keys.unwrap_or_else(flare_im_server_runtime::auth::KeySet::empty),
    );
    let admin_context = management_rpc_layer(
        "flare.storage.v1.StorageAdminService",
        staff_verifier.clone(),
    )?;
    // 会话头读（seq floor、同步、业务集成受理时读 max_seq）只认验过签的上下文。
    let trusted_integrations =
        flare_im_core_service_kit::trusted_integration::TrustedIntegrationPrincipals::from_list(
            &config.trusted_integration_principals,
        );
    let grpc_handler: GrpcHandlerType =
        GrpcHandlerType::new(query_handler, command_handler, Some(staff_verifier))
            .with_head_readers(head_verifier, trusted_integrations);
    Ok(ApplicationContext {
        handler: grpc_handler,
        admin_context,
        audit_delivery,
    })
}
