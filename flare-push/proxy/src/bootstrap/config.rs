//! Push Proxy 配置：私有段 `services.push_proxy`（设计 flare-im-engineering/designs/server-configuration.md）。

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;

use flare_im_core_contracts::constants::topics::{TOPIC_PUSH_ENVELOPE, TOPIC_PUSH_MESSAGES};
use flare_im_core_service_kit::config::{CoreProduct, ServiceMetrics};
use flare_im_core_service_kit::push_trace::PushTraceConfig;
use flare_im_server_runtime::config::{
    ConfigError, ConfigTree, Problems, Redis, RedisResource, ResourceRef, Secret, ServiceSection,
    Validate, ValidateContext, collect,
};
use flare_im_server_runtime::mq::kafka::KafkaProducerConfig;
use flare_im_server_runtime::mq::nats::{NatsProducerConfig, NatsStreamSpec, default_stream_specs};
use serde::Deserialize;

/// `services.push_proxy`。
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PushProxySection {
    #[serde(default)]
    pub listen: Option<SocketAddr>,
    #[serde(default)]
    pub metrics: Option<ServiceMetrics>,
    /// `product.mq.jetstream.<name>`。
    #[serde(default = "default_profile")]
    pub jetstream: String,
    /// `product.mq.kafka.<name>`，只在 Kafka 后端时用。
    #[serde(default = "default_profile")]
    pub kafka: String,
    #[serde(default = "default_kafka_client_id")]
    pub kafka_client_id: String,
    /// 推送任务粗粒度状态（QueryPushStatus）所在的 Redis。
    pub redis: ResourceRef<Redis>,
    #[serde(default = "default_redis_key_prefix")]
    pub redis_key_prefix: String,
    /// 设备推送绑定登记表：Proxy 登记、Push Server 与 Push Worker 读，三者引用同一个资源与前缀。
    pub device_tokens: ResourceRef<Redis>,
    #[serde(default = "default_device_token_key_prefix")]
    pub device_token_key_prefix: String,
    #[serde(default = "default_push_request_topic")]
    pub push_request_topic: String,
    #[serde(default = "default_push_envelope_topic")]
    pub push_envelope_topic: String,
    /// 推送事件来源保护：不写即 `paused`，拒绝入队；`broker-isolated` 见 `push_delivery`。
    #[serde(default)]
    pub event_provenance_mode: Option<String>,
    /// 推送决策链（到达回执）。
    #[serde(default)]
    pub trace: PushTraceConfig,
    /// 控制台发布的推送通道状态文件（`flare.mobile-push-status/v1`，绝对路径）；不配时每个通道都答复不可投递。
    #[serde(default)]
    pub mobile_push_status_file: Option<PathBuf>,
    /// 内部签名上下文的 Cell 公钥（PushService 入口验签）。
    #[serde(default = "default_internal_ctx_public_key")]
    pub internal_ctx_public_key: Secret,
    /// 多把公钥（`kid` → 公钥 JSON 或 `<kid>.pem` 目录）；配了就叠在单把之上，供管理员查询验 Staff 上下文。
    #[serde(default)]
    pub internal_ctx_public_keys: Option<Secret>,
}

pub(crate) fn default_profile() -> String {
    "push".to_string()
}
fn default_kafka_client_id() -> String {
    "flare-im-push-proxy".to_string()
}
fn default_redis_key_prefix() -> String {
    "flare:push:proxy".to_string()
}
fn default_device_token_key_prefix() -> String {
    "flare:im:push:device_tokens".to_string()
}
fn default_push_request_topic() -> String {
    TOPIC_PUSH_MESSAGES.to_string()
}
fn default_push_envelope_topic() -> String {
    TOPIC_PUSH_ENVELOPE.to_string()
}
fn default_internal_ctx_public_key() -> Secret {
    Secret::env_default("FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY")
}

impl ServiceSection for PushProxySection {
    const KEY: &'static str = "push_proxy";
}

impl Validate for PushProxySection {
    fn validate(&self, _cx: &ValidateContext<'_>, out: &mut Problems) {
        for (key, value) in [
            ("redis_key_prefix", &self.redis_key_prefix),
            ("device_token_key_prefix", &self.device_token_key_prefix),
            ("push_request_topic", &self.push_request_topic),
            ("push_envelope_topic", &self.push_envelope_topic),
        ] {
            if value.trim().is_empty() {
                out.push(key, "must not be empty");
            }
        }
        if self
            .mobile_push_status_file
            .as_ref()
            .is_some_and(|path| !path.is_absolute())
        {
            out.push("mobile_push_status_file", "must be an absolute path");
        }
    }
}

#[derive(Clone, Debug)]
pub struct PushProxyConfig {
    pub listen: Option<SocketAddr>,
    pub metrics: Option<ServiceMetrics>,
    pub registry: flare_im_server_runtime::config::Registry,
    pub mq_backend: String,
    pub jetstream_url: String,
    pub push_request_topic: String,
    pub push_envelope_topic: String,
    pub jetstream_timeout_ms: u64,
    pub jetstream_retries: u32,
    pub jetstream_retry_backoff_ms: u64,
    pub jetstream_stream_specs: Vec<NatsStreamSpec>,
    pub kafka_brokers: Vec<String>,
    pub kafka_client_id: String,
    pub kafka_options: HashMap<String, String>,
    /// 任务粗粒度状态的 Redis。
    pub redis_url: String,
    pub redis_key_prefix: String,
    /// 设备推送绑定登记表（与推送决策链同一个 Redis）。
    pub device_token_redis_url: String,
    pub device_token_key_prefix: String,
    pub event_provenance_mode: Option<String>,
    pub trace: PushTraceConfig,
    pub mobile_push_status_file: Option<PathBuf>,
    pub internal_ctx_public_key: Secret,
    pub internal_ctx_public_keys: Option<Secret>,
}

impl PushProxyConfig {
    pub fn load(tree: &ConfigTree) -> Result<Self, ConfigError> {
        collect(|p| {
            let product = p.take(CoreProduct::load(tree));
            let section: PushProxySection = p.take(tree.service())?;
            let redis = p.take(tree.resource(&section.redis));
            let device_tokens = p.take(tree.resource(&section.device_tokens));
            let product = product?;
            let mq = p.take(mq_settings(&product, &section.jetstream, &section.kafka))?;
            let (redis, device_tokens): (RedisResource, RedisResource) = (redis?, device_tokens?);
            Some(Self {
                listen: section.listen,
                metrics: section.metrics,
                registry: tree.runtime().registry.clone(),
                mq_backend: product.mq_default_backend().to_string(),
                jetstream_url: mq.jetstream_url,
                push_request_topic: section.push_request_topic,
                push_envelope_topic: section.push_envelope_topic,
                jetstream_timeout_ms: mq.timeout_ms,
                jetstream_retries: mq.retries,
                jetstream_retry_backoff_ms: mq.retry_backoff_ms,
                jetstream_stream_specs: stream_specs(&product),
                kafka_brokers: mq.kafka_brokers,
                kafka_client_id: mq.kafka_client_id.unwrap_or(section.kafka_client_id),
                kafka_options: mq.kafka_options,
                redis_url: redis.url.expose().to_string(),
                redis_key_prefix: section.redis_key_prefix,
                device_token_redis_url: device_tokens.url.expose().to_string(),
                device_token_key_prefix: section.device_token_key_prefix,
                event_provenance_mode: section.event_provenance_mode,
                trace: section.trace.sanitized(),
                mobile_push_status_file: section.mobile_push_status_file,
                internal_ctx_public_key: section.internal_ctx_public_key,
                internal_ctx_public_keys: section.internal_ctx_public_keys,
            })
        })
    }
}

/// 从 `product.mq` 取出的连接参数。后端是 NATS 时 jetstream profile 必须存在，Kafka 时 kafka profile 必须存在。
struct MqSettings {
    jetstream_url: String,
    timeout_ms: u64,
    retries: u32,
    retry_backoff_ms: u64,
    kafka_brokers: Vec<String>,
    kafka_client_id: Option<String>,
    kafka_options: HashMap<String, String>,
}

fn mq_settings(
    product: &CoreProduct,
    jetstream: &str,
    kafka: &str,
) -> Result<MqSettings, ConfigError> {
    let section = format!("services.{}", PushProxySection::KEY);
    let js = if product.mq_uses_nats() {
        Some(product.require_jetstream(&format!("{section}.jetstream"), jetstream)?)
    } else {
        product.jetstream_profile(jetstream)
    };
    let kf = if product.mq_uses_kafka() {
        Some(product.require_kafka(&format!("{section}.kafka"), kafka)?)
    } else {
        product.kafka_profile(kafka)
    };
    Ok(MqSettings {
        jetstream_url: js.map(|c| c.url.clone()).unwrap_or_default(),
        timeout_ms: js.and_then(|c| c.timeout_ms).unwrap_or(5000),
        retries: js.and_then(|c| c.retries).unwrap_or(8),
        retry_backoff_ms: js.and_then(|c| c.retry_backoff_ms).unwrap_or(25),
        kafka_brokers: kf.map(|c| c.brokers.clone()).unwrap_or_default(),
        kafka_client_id: kf.and_then(|c| c.client_id.clone()),
        kafka_options: kf.map(|c| c.options.clone()).unwrap_or_default(),
    })
}

/// `product.mq.jetstream.*` 声明的 stream；一个都没有时用运行时的缺省拓扑。
pub(crate) fn stream_specs(product: &CoreProduct) -> Vec<NatsStreamSpec> {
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
    if specs.is_empty() {
        default_stream_specs()
    } else {
        specs
    }
}

impl NatsProducerConfig for PushProxyConfig {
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

impl KafkaProducerConfig for PushProxyConfig {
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
