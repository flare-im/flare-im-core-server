use std::sync::Arc;

use flare_im_server_runtime::error::{AnyhowContext, Result};
use sqlx::ConnectOptions;
use sqlx::postgres::PgConnectOptions;
use sqlx::postgres::PgPoolOptions;

use crate::application::handlers::MessageStorageQueryHandler;
use crate::bootstrap::config::StorageReaderConfig;
use crate::domain::repository::MessageStorage;
use crate::infrastructure::persistence::optimized_postgres_store::PgMessageStorage;
use crate::infrastructure::persistence::postgres_base::PostgresBaseStorage;
use crate::infrastructure::persistence::redis_cache::{RedisCacheConfig, RedisMessageCache};
use crate::interface::grpc::StorageReaderGrpcHandler;
use flare_im_core_service_kit::redis_connection::SharedRedisConnection;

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
/// * `app_config` - 应用配置
///
/// # 返回
/// * `ApplicationContext` - 构建好的应用上下文
pub async fn initialize(
    app_config: &flare_im_core_service_kit::config::FlareAppConfig,
    consul: &flare_im_core_service_kit::discovery::ConsulAgent,
) -> Result<ApplicationContext<MessageStorageType>> {
    // 1. 加载存储读取器配置
    let config = Arc::new(
        StorageReaderConfig::load(app_config)
            .with_context(|| "Failed to load storage reader service configuration")?,
    );

    // 2. 创建基础存储组件（在 wire 中建池并开启 SQL 日志便于调试）
    let postgres_url = config
        .postgres_url
        .as_ref()
        .ok_or_else(|| flare_im_server_runtime::error::FlareError::system("PostgreSQL URL not configured. Set FLARE_CORE_STORAGE_POSTGRES_URL, or define postgres profile in config".to_string()))?;
    let connect_opts: PgConnectOptions = postgres_url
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
        flare_im_core_service_kit::audit_effects::AuditEffects::from_env("storage-reader").await?,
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

    // 4. 构建查询处理器（直接使用存储层）
    let query_handler: Arc<QueryHandlerType> = Arc::new(QueryHandlerType::new(storage));

    // 5. 构建 gRPC 处理器。管理检索只认 admin-gateway 转发的 Staff `x-flare-ctx`，用 Cell 公钥集
    //    验签（Staff 钉死 kid=gateway）；没配公钥时这些 RPC 一律 UNAUTHENTICATED（其余 RPC 不受影响）。
    let cell_verifier = flare_im_server_runtime::SignedContextVerifier::from_env_optional(
        flare_im_core_service_kit::env_registry::CORE_ENV,
    );
    let head_verifier = cell_verifier.as_ref().ok().cloned().flatten();
    let staff_verifier = match cell_verifier {
        Ok(Some(_)) => Some(
            flare_im_core_service_kit::staff_context::admin_staff_verifier_from_env(
                "storage-reader",
            )?,
        ),
        Ok(None) => {
            tracing::warn!(
                "FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY(S) is not set; admin message retrieval fails closed"
            );
            None
        }
        Err(error) => {
            return Err(flare_im_server_runtime::error::FlareError::system(format!(
                "invalid Cell public key set for storage reader: {error}"
            )));
        }
    };
    // 会话头读（seq floor、同步、业务集成受理时读 max_seq）只认验过签的上下文。
    let grpc_handler: GrpcHandlerType = GrpcHandlerType::new(
        query_handler.clone(),
        staff_verifier,
        // 进程级 gRPC 通道解析器。
        Arc::new(flare_im_core_service_kit::discovery::GrpcChannelResolver::new(consul.clone())),
    )
    .await?
    .with_head_readers(
        head_verifier,
        flare_im_core_service_kit::trusted_integration::TrustedIntegrationPrincipals::from_env(),
    );
    Ok(ApplicationContext {
        handler: grpc_handler,
        audit_delivery,
    })
}
