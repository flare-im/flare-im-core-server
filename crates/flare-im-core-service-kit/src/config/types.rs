//! 解析后的连接参数：由 [`super::product`] 的资源与 `product` 段解析出来，交给基础设施适配器。
//! 不是配置文件的形状（文件形状在 `product.rs` 与各服务的私有段），所以不反序列化。

use std::collections::HashMap;
use std::time::Duration;

/// Redis 连接池配置
#[derive(Debug, Clone, Default)]
pub struct RedisPoolConfig {
    /// Redis 服务器地址
    pub url: String,
    /// 命名空间前缀
    pub namespace: Option<String>,
    /// 数据库编号
    pub database: Option<u32>,
    /// 过期时间（秒）
    pub ttl_seconds: Option<u64>,
}

/// NATS JetStream 集群配置
#[derive(Debug, Clone, Default)]
pub struct JetStreamClusterConfig {
    /// NATS server URL
    pub url: String,
    /// 客户端标识
    pub client_id: Option<String>,
    /// 超时时间（毫秒）
    pub timeout_ms: Option<u64>,
    /// 重试次数
    pub retries: Option<u32>,
    /// 重试退避（毫秒）
    pub retry_backoff_ms: Option<u64>,
    /// JetStream stream 名称
    pub stream_name: Option<String>,
    /// Stream 绑定的 subjects
    pub subjects: Vec<String>,
    /// 其他选项
    pub options: HashMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JetStreamTopologySpec {
    pub stream_name: String,
    pub subjects: Vec<String>,
    pub max_age: Duration,
    pub duplicate_window: Duration,
    pub num_replicas: usize,
    pub max_bytes: i64,
}

/// Kafka 集群配置。仅在 `[mq].default_backend = "kafka"` 时作为主 MQ 后端使用。
#[derive(Debug, Clone, Default)]
pub struct KafkaClusterConfig {
    pub brokers: Vec<String>,
    pub client_id: Option<String>,
    pub acks: Option<String>,
    pub compression: Option<String>,
    pub linger_ms: Option<u64>,
    pub batch_size_bytes: Option<usize>,
    pub message_timeout_ms: Option<u64>,
    pub request_timeout_ms: Option<u64>,
    pub enable_idempotence: Option<bool>,
    pub max_in_flight_requests_per_connection: Option<u32>,
    pub replication_factor: Option<i16>,
    pub min_insync_replicas: Option<i16>,
    pub partitions: Option<i32>,
    pub retention_ms: Option<i64>,
    pub options: HashMap<String, String>,
}

/// PostgreSQL 数据库实例配置
#[derive(Debug, Clone, Default)]
pub struct PostgresInstanceConfig {
    /// 数据库连接 URL
    pub url: String,
    /// 最大连接数
    pub max_connections: Option<u32>,
    /// 最小连接数
    pub min_connections: Option<u32>,
    /// 获取连接超时（秒）
    pub acquire_timeout_seconds: Option<u64>,
    /// 空闲连接超时（秒）
    pub idle_timeout_seconds: Option<u64>,
    /// 连接最大生命周期（秒）
    pub max_lifetime_seconds: Option<u64>,
}

impl PostgresInstanceConfig {
    pub fn max_connections_or(&self, default: u32) -> u32 {
        self.max_connections.unwrap_or(default).max(1)
    }

    pub fn min_connections_or(&self, default: u32) -> u32 {
        self.min_connections
            .unwrap_or(default)
            .min(self.max_connections_or(default.max(1)))
    }

    pub fn acquire_timeout_or(&self, default_seconds: u64) -> Duration {
        Duration::from_secs(
            self.acquire_timeout_seconds
                .unwrap_or(default_seconds)
                .max(1),
        )
    }

    pub fn idle_timeout_or(&self, default_seconds: u64) -> Duration {
        Duration::from_secs(self.idle_timeout_seconds.unwrap_or(default_seconds).max(1))
    }

    pub fn max_lifetime_or(&self, default_seconds: u64) -> Duration {
        Duration::from_secs(self.max_lifetime_seconds.unwrap_or(default_seconds).max(1))
    }
}
