//! Storage Writer 配置：私有段 `services.storage_writer` 加它引用的资源与 MQ profile。
//!
//! **架构落地**：消费 **TOPIC_MESSAGE_EVENTS**（统一事件流），
//! 与 Orchestrator 单事件流对齐，处理 message.created 和 operation.* 事件。

use flare_im_core_contracts::constants::groups::STORAGE_GROUP_DEFAULT;
use flare_im_core_contracts::constants::topics::{
    TOPIC_MESSAGE_MAIN_DLQ, TOPIC_MESSAGE_STORAGE_RETRY_5S, TOPIC_PUSH_ACKS,
};
use flare_im_core_service_kit::config::{self as kit, CoreProduct, ServiceMetrics};
use flare_im_core_service_kit::redis_connection::RedisConnectionLimits;
use flare_im_server_runtime::mq::kafka::{KafkaConsumerConfig, KafkaProducerConfig};
use flare_im_server_runtime::mq::nats::{
    NatsConsumerConfig, NatsProducerConfig, NatsStreamSpec, default_stream_specs,
};
use flare_im_server_runtime::config::{
    ConfigError, ConfigTree, Nats, Postgres, Problems, Redis, ResourceRef, Secret, ServiceSection,
    Validate, ValidateContext, collect,
};
use serde::Deserialize;
use std::collections::HashMap;

/// `services.storage_writer`。
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageWriterSection {
    /// Prometheus 出口；不写则不开。
    #[serde(default)]
    pub metrics: Option<ServiceMetrics>,
    /// `product.mq.jetstream.<name>`：连接参数（NATS 后端）。
    #[serde(default = "default_mq_profile")]
    pub jetstream: String,
    /// `product.mq.kafka.<name>`：Kafka 后端时必须存在。
    #[serde(default = "default_mq_profile")]
    pub kafka: String,
    /// 缺省取 Kafka profile 的 client_id，再缺省 `flare-im-storage-writer`。
    #[serde(default)]
    pub kafka_client_id: Option<String>,
    #[serde(default = "default_consumer_group")]
    pub consumer_group: String,
    /// 落库回执发往的 subject。
    #[serde(default = "default_ack_subject")]
    pub ack_subject: String,
    #[serde(default = "default_dlq_topic")]
    pub message_dlq_topic: String,
    #[serde(default = "default_retry_topic")]
    pub message_retry_topic: String,
    #[serde(default = "default_retry_delay_ms")]
    pub message_retry_delay_ms: u64,
    #[serde(default = "default_max_poll_records")]
    pub max_poll_records: usize,
    #[serde(default = "default_fetch_min_bytes")]
    pub fetch_min_bytes: usize,
    #[serde(default = "default_fetch_max_wait_ms")]
    pub fetch_max_wait_ms: u64,
    /// 归档与事件流的库（必填）。
    pub postgres: ResourceRef<Postgres>,
    /// WAL 与热缓存的 Redis；不写则两者都关。
    #[serde(default)]
    pub wal_store: Option<ResourceRef<Redis>>,
    /// 缺省 `storage:wal:buffer`（只在有 `wal_store` 时使用）。
    #[serde(default)]
    pub wal_hash_key: Option<String>,
    #[serde(default = "default_hot_ttl_seconds")]
    pub redis_hot_ttl_seconds: u64,
    #[serde(default = "default_hot_tail_limit")]
    pub redis_hot_tail_limit: usize,
    /// Redis 建连上限（1..=60000 ms），缺省见 `RedisConnectionLimits`。
    #[serde(default)]
    pub redis_connect_timeout_ms: Option<u64>,
    /// Redis 应答上限（1..=60000 ms）。
    #[serde(default)]
    pub redis_response_timeout_ms: Option<u64>,
    /// Redis 建连失败后的重试次数（0..=5）。
    #[serde(default)]
    pub redis_connect_retries: Option<usize>,
    /// 平台系统消息的写入凭证公钥（Base64 SPKI DER），必填。
    #[serde(default = "default_write_proof_public_key")]
    pub write_proof_public_key: Secret,
    /// 审计 NATS；不写则审计发布关闭。
    #[serde(default)]
    pub audit: Option<ResourceRef<Nats>>,
    /// 用量 NATS；不写则不上报用量。
    #[serde(default)]
    pub usage: Option<ResourceRef<Nats>>,
    /// 用量窗口（10..=3600 秒，缺省 60）。
    #[serde(default)]
    pub usage_window_secs: Option<u64>,
}

fn default_mq_profile() -> String {
    "message".into()
}
fn default_consumer_group() -> String {
    STORAGE_GROUP_DEFAULT.into()
}
fn default_ack_subject() -> String {
    TOPIC_PUSH_ACKS.into()
}
fn default_dlq_topic() -> String {
    TOPIC_MESSAGE_MAIN_DLQ.into()
}
fn default_retry_topic() -> String {
    TOPIC_MESSAGE_STORAGE_RETRY_5S.into()
}
fn default_retry_delay_ms() -> u64 {
    5000
}
fn default_max_poll_records() -> usize {
    32
}
fn default_fetch_min_bytes() -> usize {
    1024
}
fn default_fetch_max_wait_ms() -> u64 {
    5
}
fn default_hot_ttl_seconds() -> u64 {
    7 * 24 * 3600
}
fn default_hot_tail_limit() -> usize {
    50
}
fn default_write_proof_public_key() -> Secret {
    Secret::env_default("FLARE_CORE_WRITE_PROOF_PUBLIC_KEY")
}

impl ServiceSection for StorageWriterSection {
    const KEY: &'static str = "storage_writer";
}

impl Validate for StorageWriterSection {
    fn validate(&self, _cx: &ValidateContext<'_>, out: &mut Problems) {
        for (key, value) in [
            ("max_poll_records", self.max_poll_records),
            ("redis_hot_tail_limit", self.redis_hot_tail_limit),
        ] {
            if value == 0 {
                out.push(key, "must be positive");
            }
        }
        if self.fetch_max_wait_ms == 0 {
            out.push("fetch_max_wait_ms", "must be positive");
        }
        if let Some(secs) = self.usage_window_secs
            && !(10..=3600).contains(&secs)
        {
            out.push("usage_window_secs", "must be between 10 and 3600");
        }
    }
}

/// 连接池超时：资源只给连接数，超时沿用代码默认。
const POSTGRES_ACQUIRE_TIMEOUT_SECONDS: u64 = 30;
const POSTGRES_IDLE_TIMEOUT_SECONDS: u64 = 600;
const POSTGRES_MAX_LIFETIME_SECONDS: u64 = 3600;

#[derive(Clone, Debug)]
pub struct StorageWriterConfig {
    pub mq_backend: String,
    pub jetstream_url: String,
    pub jetstream_group: String,
    pub jetstream_ack_topic: Option<String>,
    pub jetstream_timeout_ms: u64,
    pub jetstream_retries: u32,
    pub jetstream_retry_backoff_ms: u64,
    pub jetstream_stream_specs: Vec<NatsStreamSpec>,
    pub kafka_brokers: Vec<String>,
    pub kafka_client_id: String,
    pub kafka_options: HashMap<String, String>,
    pub message_dlq_topic: String,
    pub message_retry_topic: String,
    pub message_retry_delay_ms: u64,

    // 批量消费配置
    pub max_poll_records: usize,
    pub fetch_min_bytes: usize,
    pub fetch_max_wait_ms: u64,
    pub redis_url: Option<String>,
    pub redis_hot_ttl_seconds: u64,
    pub redis_hot_tail_limit: usize,
    /// 进程共享的 Redis 连接的建连、应答与重试上限（热缓存、WAL 清理共用）。
    pub redis_limits: RedisConnectionLimits,
    pub wal_hash_key: Option<String>,
    pub postgres_url: Option<String>,
    // PostgreSQL 连接池配置
    pub postgres_max_connections: u32,
    pub postgres_min_connections: u32,
    pub postgres_acquire_timeout_seconds: u64,
    pub postgres_idle_timeout_seconds: u64,
    pub postgres_max_lifetime_seconds: u64,
    /// 写入凭证公钥（Base64 SPKI DER），wire 里解析，格式不对启动失败。
    pub write_proof_public_key: String,
    pub audit_nats_url: Option<String>,
    pub usage_nats_url: Option<String>,
    pub usage_window_secs: Option<u64>,
    pub metrics: Option<ServiceMetrics>,
}

impl StorageWriterConfig {
    pub fn load(tree: &ConfigTree) -> Result<Self, ConfigError> {
        collect(|p| {
            let product = p.take(CoreProduct::load(tree));
            let section: StorageWriterSection = p.take(tree.service())?;
            let postgres = p.take(kit::postgres(tree, &section.postgres));
            let redis_url = section
                .wal_store
                .as_ref()
                .and_then(|r| p.take(kit::redis(tree, r)))
                .map(|r| r.url);
            let audit_nats_url = section
                .audit
                .as_ref()
                .and_then(|r| p.take(kit::nats_url(tree, r)));
            let usage_nats_url = section
                .usage
                .as_ref()
                .and_then(|r| p.take(kit::nats_url(tree, r)));
            let redis_limits = p.take(redis_limits(&section));
            let product = product?;
            let jetstream = p.take(
                product.require_jetstream("services.storage_writer.jetstream", &section.jetstream),
            );
            let kafka = if product.mq_uses_kafka() {
                p.take(product.require_kafka("services.storage_writer.kafka", &section.kafka))
            } else {
                product.kafka_profile(&section.kafka)
            };
            let (jetstream, postgres, redis_limits) = (jetstream?, postgres?, redis_limits?);

            let specs: Vec<NatsStreamSpec> = product
                .jetstream_topology()
                .iter()
                .map(|spec| {
                    NatsStreamSpec::new(spec.stream_name.clone(), spec.subjects.clone())
                        .with_max_age(spec.max_age)
                        .with_duplicate_window(spec.duplicate_window)
                        .with_num_replicas(spec.num_replicas)
                        .with_max_bytes(spec.max_bytes)
                })
                .collect();
            let wal_hash_key = redis_url.as_ref().map(|_| {
                section
                    .wal_hash_key
                    .clone()
                    .unwrap_or_else(|| "storage:wal:buffer".to_string())
            });

            Some(Self {
                mq_backend: product.mq_default_backend().to_string(),
                jetstream_url: jetstream.url.clone(),
                jetstream_group: section.consumer_group.clone(),
                jetstream_ack_topic: Some(section.ack_subject.clone()),
                jetstream_timeout_ms: jetstream.timeout_ms.unwrap_or(5000),
                jetstream_retries: jetstream.retries.unwrap_or(8),
                jetstream_retry_backoff_ms: jetstream.retry_backoff_ms.unwrap_or(25),
                jetstream_stream_specs: if specs.is_empty() {
                    default_stream_specs()
                } else {
                    specs
                },
                kafka_brokers: kafka
                    .map(|k| k.brokers.clone())
                    .unwrap_or_else(|| vec!["127.0.0.1:29092".to_string()]),
                kafka_client_id: section
                    .kafka_client_id
                    .clone()
                    .or_else(|| kafka.and_then(|k| k.client_id.clone()))
                    .unwrap_or_else(|| "flare-im-storage-writer".to_string()),
                kafka_options: kafka.map(|k| k.options.clone()).unwrap_or_default(),
                message_dlq_topic: section.message_dlq_topic.clone(),
                message_retry_topic: section.message_retry_topic.clone(),
                message_retry_delay_ms: section.message_retry_delay_ms,
                max_poll_records: section.max_poll_records,
                fetch_min_bytes: section.fetch_min_bytes,
                fetch_max_wait_ms: section.fetch_max_wait_ms,
                redis_url,
                redis_hot_ttl_seconds: section.redis_hot_ttl_seconds,
                redis_hot_tail_limit: section.redis_hot_tail_limit,
                redis_limits,
                wal_hash_key,
                postgres_url: Some(postgres.url),
                postgres_max_connections: postgres.max_connections.unwrap_or(50),
                postgres_min_connections: postgres.min_connections.unwrap_or(10),
                postgres_acquire_timeout_seconds: POSTGRES_ACQUIRE_TIMEOUT_SECONDS,
                postgres_idle_timeout_seconds: POSTGRES_IDLE_TIMEOUT_SECONDS,
                postgres_max_lifetime_seconds: POSTGRES_MAX_LIFETIME_SECONDS,
                write_proof_public_key: section.write_proof_public_key.expose().to_string(),
                audit_nats_url,
                usage_nats_url,
                usage_window_secs: section.usage_window_secs,
                metrics: section.metrics,
            })
        })
    }
}

/// 三个 Redis 上限沿用 `RedisConnectionLimits` 的范围检查；错误里写配置路径。
fn redis_limits(section: &StorageWriterSection) -> Result<RedisConnectionLimits, ConfigError> {
    let path = |field: &str| format!("services.storage_writer.{field}");
    let connect = section.redis_connect_timeout_ms.map(|v| v.to_string());
    let response = section.redis_response_timeout_ms.map(|v| v.to_string());
    let retries = section.redis_connect_retries.map(|v| v.to_string());
    RedisConnectionLimits::from_env_values(
        (&path("redis_connect_timeout_ms"), connect.as_deref()),
        (&path("redis_response_timeout_ms"), response.as_deref()),
        (&path("redis_connect_retries"), retries.as_deref()),
    )
    .map_err(|e| kit::problem("services.storage_writer", e.to_string()))
}

// 实现 NatsConsumerConfig trait，使 StorageWriterConfig 可以使用通用的 JetStream 消费者构建器
impl NatsConsumerConfig for StorageWriterConfig {
    fn nats_url(&self) -> &str {
        &self.jetstream_url
    }

    fn consumer_group(&self) -> &str {
        &self.jetstream_group
    }

    fn enable_manual_ack(&self) -> bool {
        true
    }

    fn batch_size(&self) -> usize {
        self.max_poll_records
    }

    fn batch_timeout_ms(&self) -> u64 {
        self.fetch_max_wait_ms
    }

    fn enable_durable(&self) -> bool {
        true
    }

    fn stream_specs(&self) -> Vec<NatsStreamSpec> {
        self.jetstream_stream_specs.clone()
    }
}

// 实现 NatsProducerConfig trait，使 StorageWriterConfig 可以使用通用的 JetStream 生产者构建器
impl NatsProducerConfig for StorageWriterConfig {
    fn nats_url(&self) -> &str {
        &self.jetstream_url
    }

    fn timeout_ms(&self) -> u64 {
        self.jetstream_timeout_ms
    }

    fn retries(&self) -> u32 {
        self.jetstream_retries
    }

    fn retry_backoff_ms(&self) -> u64 {
        self.jetstream_retry_backoff_ms
    }

    fn stream_specs(&self) -> Vec<NatsStreamSpec> {
        self.jetstream_stream_specs.clone()
    }
}

impl KafkaProducerConfig for StorageWriterConfig {
    fn kafka_brokers(&self) -> Vec<String> {
        self.kafka_brokers.clone()
    }

    fn kafka_client_id(&self) -> &str {
        &self.kafka_client_id
    }

    fn kafka_options(&self) -> HashMap<String, String> {
        self.kafka_options.clone()
    }
}

impl KafkaConsumerConfig for StorageWriterConfig {
    fn kafka_consumer_group(&self) -> &str {
        &self.jetstream_group
    }
}
