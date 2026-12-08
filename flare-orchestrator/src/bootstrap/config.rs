//! `services.orchestrator` 私有段与解析好的服务配置。

use std::collections::HashMap;
use std::net::SocketAddr;

use flare_im_core_contracts::constants::groups::ORCHESTRATOR_MAIN_GROUP_DEFAULT;
use flare_im_core_contracts::constants::topics::{
    TOPIC_MESSAGE_MAIN_DLQ, TOPIC_MESSAGE_MAIN_RETRY_5S,
};
use flare_im_core_service_kit::config::{CoreProduct, ServiceMetrics, problem};
use flare_im_server_runtime::config::{
    ConfigError, ConfigTree, Problems, Redis, Registry, ResourceRef, Secret, ServiceSection,
    Validate, ValidateContext, collect,
};
use flare_im_server_runtime::mq::kafka::{KafkaConsumerConfig, KafkaProducerConfig};
use flare_im_server_runtime::mq::nats::{
    NatsConsumerConfig, NatsProducerConfig, NatsStreamSpec, default_stream_specs,
};
use serde::Deserialize;

/// `[services.orchestrator]`。
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrchestratorSection {
    /// 缺省用服务目录的默认端口（50181）。
    #[serde(default)]
    pub listen: Option<SocketAddr>,
    #[serde(default)]
    pub metrics: Option<ServiceMetrics>,
    /// `product.mq.jetstream.<name>`，NATS 后端必须存在。
    #[serde(default = "default_mq_profile")]
    pub jetstream: String,
    /// `product.mq.kafka.<name>`，Kafka 后端必须存在。
    #[serde(default = "default_mq_profile")]
    pub kafka: String,
    /// seq 分配、user_sync 索引与已读水位共用的 Redis。
    pub redis: ResourceRef<Redis>,
    #[serde(default = "default_dlq_topic")]
    pub message_dlq_topic: String,
    #[serde(default = "default_retry_topic")]
    pub message_retry_topic: String,
    #[serde(default = "default_retry_delay_ms")]
    pub message_retry_delay_ms: u64,
    #[serde(default = "default_max_changes_per_user")]
    pub user_sync_index_max_changes_per_user: usize,
    #[serde(default = "default_user_sync_ttl_seconds")]
    pub user_sync_index_ttl_seconds: u64,
    /// 一个 Redis pipeline 里最多写多少个用户的 user_sync 变更（见 `user_sync_index_redis`）。
    #[serde(default = "default_user_sync_record_chunk")]
    pub user_sync_index_record_chunk: usize,
    #[serde(default = "default_true")]
    pub inline_message_push_enabled: bool,
    /// 事件处理超过这个毫秒数写一条慢日志。
    #[serde(default = "default_event_slow_log_ms")]
    pub event_slow_log_ms: u64,
    /// 服务注册元数据 `server_id`。
    #[serde(default)]
    pub server_id: Option<String>,
    /// 服务注册元数据 `svid`（业务系统标识，发现时过滤用）。
    #[serde(default = "default_svid")]
    pub svid: String,
    /// 受信任的业务集成服务主体（见 `trusted_integration`）。
    #[serde(default)]
    pub trusted_integration_principals: Vec<String>,
    /// Cell 私钥：本服务以 `Service` 身份签读请求，必填。
    #[serde(default = "default_internal_ctx_private_key")]
    pub internal_ctx_private_key: Secret,
    /// 写入证明私钥；不写则不签写入证明。
    #[serde(default)]
    pub write_proof_private_key: Option<Secret>,
    /// Cell 公钥：两个 RPC 服务的每次调用都验签 `x-flare-ctx`，必填。
    #[serde(default = "default_internal_ctx_public_key")]
    pub internal_ctx_public_key: Secret,
    /// Cell 公钥集（kid → 公钥的 JSON 或 `<kid>.pem` 目录），叠在单把公钥之上；含 Capability 自己的
    /// `capability` 键时它的调用也能验过。
    #[serde(default)]
    pub internal_ctx_public_keys: Option<Secret>,
}

fn default_mq_profile() -> String {
    "message".into()
}
fn default_dlq_topic() -> String {
    TOPIC_MESSAGE_MAIN_DLQ.into()
}
fn default_retry_topic() -> String {
    TOPIC_MESSAGE_MAIN_RETRY_5S.into()
}
fn default_retry_delay_ms() -> u64 {
    5000
}
fn default_max_changes_per_user() -> usize {
    1000
}
fn default_user_sync_ttl_seconds() -> u64 {
    7 * 24 * 60 * 60
}
fn default_user_sync_record_chunk() -> usize {
    crate::infrastructure::adapters::user_sync_index_redis::RECORD_CHANGE_CHUNK_DEFAULT
}
fn default_true() -> bool {
    true
}
fn default_event_slow_log_ms() -> u64 {
    200
}
fn default_svid() -> String {
    "svid.im".into()
}
fn default_internal_ctx_private_key() -> Secret {
    Secret::env_default("FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY")
}
fn default_internal_ctx_public_key() -> Secret {
    Secret::env_default("FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY")
}

impl ServiceSection for OrchestratorSection {
    const KEY: &'static str = "orchestrator";
}

impl Validate for OrchestratorSection {
    fn validate(&self, _cx: &ValidateContext<'_>, out: &mut Problems) {
        if self.user_sync_index_max_changes_per_user == 0 {
            out.push("user_sync_index_max_changes_per_user", "must be positive");
        }
        // slice::chunks(0) panics.
        if self.user_sync_index_record_chunk == 0 {
            out.push("user_sync_index_record_chunk", "must be positive");
        }
        if self.message_retry_delay_ms == 0 {
            out.push("message_retry_delay_ms", "must be positive");
        }
        if self.svid.trim().is_empty() {
            out.push("svid", "must not be empty");
        }
    }
}

/// 加载好的服务配置。
pub struct OrchestratorConfig {
    pub registry: Registry,
    pub service: OrchestratorSection,
    pub mq: OrchestratorMqConfig,
    pub redis_url: String,
}

impl OrchestratorConfig {
    pub fn load(tree: &ConfigTree) -> Result<Self, ConfigError> {
        collect(|p| {
            let product = p.take(CoreProduct::load(tree));
            let service: OrchestratorSection = p.take(tree.service())?;
            let redis = p.take(flare_im_core_service_kit::config::redis(
                tree,
                &service.redis,
            ));
            let mq = p.take(OrchestratorMqConfig::resolve(&product?, &service));
            Some(Self {
                registry: tree.runtime().registry.clone(),
                redis_url: redis?.url,
                mq: mq?,
                service,
            })
        })
    }
}

/// 生产者与主队列消费者用的 MQ 设置。
#[derive(Clone, Debug, Default)]
pub struct OrchestratorMqConfig {
    pub mq_backend: String,
    pub jetstream_url: String,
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
}

impl OrchestratorMqConfig {
    fn resolve(product: &CoreProduct, service: &OrchestratorSection) -> Result<Self, ConfigError> {
        let mut config = Self {
            mq_backend: product.mq_default_backend().to_string(),
            jetstream_timeout_ms: 5000,
            jetstream_retries: 8,
            jetstream_retry_backoff_ms: 25,
            jetstream_stream_specs: stream_specs(product),
            kafka_client_id: "flare-im-message".into(),
            message_dlq_topic: service.message_dlq_topic.clone(),
            message_retry_topic: service.message_retry_topic.clone(),
            message_retry_delay_ms: service.message_retry_delay_ms,
            ..Self::default()
        };
        if product.mq_uses_kafka() {
            let kafka = product.require_kafka("services.orchestrator.kafka", &service.kafka)?;
            if kafka.brokers.is_empty() {
                return Err(problem(
                    "services.orchestrator.kafka",
                    format!("product.mq.kafka.{} has no brokers", service.kafka),
                ));
            }
            config.kafka_brokers = kafka.brokers.clone();
            if let Some(client_id) = &kafka.client_id {
                config.kafka_client_id = client_id.clone();
            }
            config.kafka_options = kafka.options.clone();
        } else {
            let js =
                product.require_jetstream("services.orchestrator.jetstream", &service.jetstream)?;
            config.jetstream_url = js.url.clone();
            config.jetstream_timeout_ms = js.timeout_ms.unwrap_or(config.jetstream_timeout_ms);
            config.jetstream_retries = js.retries.unwrap_or(config.jetstream_retries);
            config.jetstream_retry_backoff_ms = js
                .retry_backoff_ms
                .unwrap_or(config.jetstream_retry_backoff_ms);
        }
        Ok(config)
    }
}

fn stream_specs(product: &CoreProduct) -> Vec<NatsStreamSpec> {
    let specs = product
        .jetstream_topology()
        .iter()
        .map(|spec| {
            NatsStreamSpec::new(spec.stream_name.clone(), spec.subjects.clone())
                .with_max_age(spec.max_age)
                .with_duplicate_window(spec.duplicate_window)
                .with_num_replicas(spec.num_replicas)
                .with_max_bytes(spec.max_bytes)
        })
        .collect::<Vec<_>>();
    if specs.is_empty() {
        default_stream_specs()
    } else {
        specs
    }
}

impl NatsProducerConfig for OrchestratorMqConfig {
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

impl NatsConsumerConfig for OrchestratorMqConfig {
    fn nats_url(&self) -> &str {
        &self.jetstream_url
    }

    fn consumer_group(&self) -> &str {
        ORCHESTRATOR_MAIN_GROUP_DEFAULT
    }

    fn enable_manual_ack(&self) -> bool {
        true
    }

    fn batch_size(&self) -> usize {
        64
    }

    fn batch_timeout_ms(&self) -> u64 {
        50
    }

    fn enable_durable(&self) -> bool {
        true
    }

    fn stream_specs(&self) -> Vec<NatsStreamSpec> {
        self.jetstream_stream_specs.clone()
    }
}

impl KafkaProducerConfig for OrchestratorMqConfig {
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

impl KafkaConsumerConfig for OrchestratorMqConfig {
    fn kafka_consumer_group(&self) -> &str {
        ORCHESTRATOR_MAIN_GROUP_DEFAULT
    }
}
