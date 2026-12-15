//! Storage Reader 配置：私有段 `services.storage_reader` 加它引用的资源。

use std::net::SocketAddr;

use flare_im_core_service_kit::config::{self as kit, ServiceMetrics};
use flare_im_core_service_kit::redis_connection::RedisConnectionLimits;
use flare_im_server_runtime::config::{
    ConfigError, ConfigTree, Nats, Postgres, Problems, Redis, ResourceRef, Secret, ServiceSection,
    Validate, ValidateContext, collect,
};
use serde::Deserialize;
use url::Url;

/// `services.storage_reader`。
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageReaderSection {
    /// 缺省 `0.0.0.0:<服务目录端口>`。
    #[serde(default)]
    pub listen: Option<SocketAddr>,
    #[serde(default)]
    pub metrics: Option<ServiceMetrics>,
    pub postgres: ResourceRef<Postgres>,
    pub wal_store: ResourceRef<Redis>,
    /// 消息缓存；不写则只读 PostgreSQL。
    #[serde(default)]
    pub redis: Option<ResourceRef<Redis>>,
    #[serde(default = "default_message_cache_ttl_seconds")]
    pub redis_message_cache_ttl_seconds: u64,
    #[serde(default = "default_session_cache_ttl_seconds")]
    pub redis_session_cache_ttl_seconds: u64,
    /// Redis 建连上限（1..=60000 ms）。
    #[serde(default)]
    pub redis_connect_timeout_ms: Option<u64>,
    /// Redis 应答上限（1..=60000 ms）。
    #[serde(default)]
    pub redis_response_timeout_ms: Option<u64>,
    /// Redis 建连失败后的重试次数（0..=5）。
    #[serde(default)]
    pub redis_connect_retries: Option<usize>,
    /// Cell 公钥：每次读都要验签 `x-flare-ctx`，必填。
    #[serde(default = "default_internal_ctx_public_key")]
    pub internal_ctx_public_key: Secret,
    /// Cell 公钥集（kid → 公钥的 JSON 或 `<kid>.pem` 目录），叠在单把公钥之上验 Staff 上下文。
    #[serde(default)]
    pub internal_ctx_public_keys: Option<Secret>,
    /// 部署信任的业务集成服务身份，可读会话头。
    #[serde(default)]
    pub trusted_integration_principals: Vec<String>,
    /// 外部名册策略服务的 gRPC 地址（`http://…` 或 `discovery://<name>`）；不写则外管群一律按无权处理。
    #[serde(default)]
    pub roster_policy_url: Option<Url>,
    /// 审计 NATS；不写则审计发布关闭。
    #[serde(default)]
    pub audit: Option<ResourceRef<Nats>>,
}

fn default_message_cache_ttl_seconds() -> u64 {
    3600
}
fn default_session_cache_ttl_seconds() -> u64 {
    1800
}
fn default_internal_ctx_public_key() -> Secret {
    Secret::env_default("FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY")
}

impl ServiceSection for StorageReaderSection {
    const KEY: &'static str = "storage_reader";
}

impl Validate for StorageReaderSection {
    fn validate(&self, _cx: &ValidateContext<'_>, out: &mut Problems) {
        for (key, value) in [
            (
                "redis_message_cache_ttl_seconds",
                self.redis_message_cache_ttl_seconds,
            ),
            (
                "redis_session_cache_ttl_seconds",
                self.redis_session_cache_ttl_seconds,
            ),
        ] {
            if value == 0 {
                out.push(key, "must be positive");
            }
        }
    }
}

/// 连接池超时：资源只给连接数，超时沿用代码默认。
const POSTGRES_ACQUIRE_TIMEOUT_SECONDS: u64 = 30;
const POSTGRES_IDLE_TIMEOUT_SECONDS: u64 = 600;
const POSTGRES_MAX_LIFETIME_SECONDS: u64 = 1800;

#[derive(Clone)]
pub struct StorageReaderConfig {
    pub redis_url: Option<String>,
    pub wal_store_url: String,
    pub postgres_url: String,
    // PostgreSQL 连接池配置
    pub postgres_max_connections: u32,
    pub postgres_min_connections: u32,
    pub postgres_acquire_timeout_seconds: u64,
    pub postgres_idle_timeout_seconds: u64,
    pub postgres_max_lifetime_seconds: u64,
    // Redis 缓存配置（仅消息与查询索引 TTL）
    pub redis_message_cache_ttl_seconds: u64,
    pub redis_session_cache_ttl_seconds: u64,
    /// 进程共享的 Redis 连接的建连、应答与重试上限。
    pub redis_limits: RedisConnectionLimits,
    pub internal_ctx_public_key: Secret,
    pub internal_ctx_public_keys: Option<Secret>,
    pub trusted_integration_principals: Vec<String>,
    pub roster_policy_endpoint: Option<String>,
    pub audit_nats_url: Option<String>,
    pub listen: Option<SocketAddr>,
    pub metrics: Option<ServiceMetrics>,
    pub registry: flare_im_server_runtime::config::Registry,
}

impl StorageReaderConfig {
    pub fn load(tree: &ConfigTree) -> Result<Self, ConfigError> {
        collect(|p| {
            let section: StorageReaderSection = p.take(tree.service())?;
            let postgres = p.take(kit::postgres(tree, &section.postgres));
            let wal_store = p.take(kit::redis(tree, &section.wal_store));
            let redis_url = section
                .redis
                .as_ref()
                .and_then(|r| p.take(kit::redis(tree, r)))
                .map(|r| r.url);
            let audit_nats_url = section
                .audit
                .as_ref()
                .and_then(|r| p.take(kit::nats_url(tree, r)));
            let redis_limits = p.take(redis_limits(&section));
            let (postgres, redis_limits) = (postgres?, redis_limits?);
            Some(Self {
                redis_url,
                wal_store_url: wal_store?.url,
                postgres_url: postgres.url,
                postgres_max_connections: postgres.max_connections.unwrap_or(20),
                postgres_min_connections: postgres.min_connections.unwrap_or(5),
                postgres_acquire_timeout_seconds: POSTGRES_ACQUIRE_TIMEOUT_SECONDS,
                postgres_idle_timeout_seconds: POSTGRES_IDLE_TIMEOUT_SECONDS,
                postgres_max_lifetime_seconds: POSTGRES_MAX_LIFETIME_SECONDS,
                redis_message_cache_ttl_seconds: section.redis_message_cache_ttl_seconds,
                redis_session_cache_ttl_seconds: section.redis_session_cache_ttl_seconds,
                redis_limits,
                internal_ctx_public_key: section.internal_ctx_public_key,
                internal_ctx_public_keys: section.internal_ctx_public_keys,
                trusted_integration_principals: section.trusted_integration_principals,
                // Url 给 http 地址补的末尾 `/` 去掉，与旧的环境变量写法一致。
                roster_policy_endpoint: section
                    .roster_policy_url
                    .map(|u| u.as_str().trim_end_matches('/').to_string()),
                audit_nats_url,
                listen: section.listen,
                metrics: section.metrics,
                registry: tree.runtime().registry.clone(),
            })
        })
    }
}

/// 三个 Redis 上限沿用 `RedisConnectionLimits` 的范围检查；错误里写配置路径。
fn redis_limits(section: &StorageReaderSection) -> Result<RedisConnectionLimits, ConfigError> {
    let path = |field: &str| format!("services.storage_reader.{field}");
    let connect = section.redis_connect_timeout_ms.map(|v| v.to_string());
    let response = section.redis_response_timeout_ms.map(|v| v.to_string());
    let retries = section.redis_connect_retries.map(|v| v.to_string());
    RedisConnectionLimits::from_env_values(
        (&path("redis_connect_timeout_ms"), connect.as_deref()),
        (&path("redis_response_timeout_ms"), response.as_deref()),
        (&path("redis_connect_retries"), retries.as_deref()),
    )
    .map_err(|e| kit::problem("services.storage_reader", e.to_string()))
}
