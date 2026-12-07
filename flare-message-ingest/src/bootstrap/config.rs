//! `services.message_ingest` 私有段与解析好的启动配置。

use std::collections::HashMap;
use std::net::SocketAddr;
use std::num::NonZeroU32;
use std::path::PathBuf;

use flare_im_core_contracts::app::normalize_app_id;
use flare_im_core_contracts::constants::groups::MESSAGE_INGEST_MAIN_GROUP_DEFAULT;
use flare_im_core_hooks::hooks::execution::{
    HookCircuitSection, HookExecutionsSection, HookRuntimeSettings,
};
use flare_im_core_service_kit::app_runtime::AppAccessPolicy;
use flare_im_core_service_kit::config::{
    self as kit_config, ConfigError, ConfigTree, CoreProduct, PostgresInstanceConfig,
    ServiceMetrics, ServiceSection, Validate,
};
use flare_im_server_runtime::mq::kafka::{KafkaConsumerConfig, KafkaProducerConfig};
use flare_im_server_runtime::mq::nats::{
    NatsConsumerConfig, NatsProducerConfig, NatsStreamSpec, default_stream_specs,
};
use flare_im_server_runtime_config::{
    Nats, Postgres, Problems, Redis, Registry, ResourceRef, Secret, ValidateContext, collect,
};
use serde::Deserialize;

use crate::domain::aggregate::MessageDefaults;
use crate::domain::aggregate::SessionCreationMode;
use crate::infrastructure::adapters::idempotency_redis::{
    DEFAULT_IDEMPOTENCY_RESERVE_TTL_SECS, DEFAULT_IDEMPOTENCY_RESULT_TTL_SECS,
};
use flare_im_core_message_pipeline::ConversationType;

const fn n64<const N: u64>() -> u64 {
    N
}
const fn nsize<const N: usize>() -> usize {
    N
}
const fn yes() -> bool {
    true
}

/// `services.message_ingest`。默认值即旧加载器的代码默认。
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MessageIngestSection {
    #[serde(default)]
    pub listen: Option<SocketAddr>,
    #[serde(default)]
    pub metrics: Option<ServiceMetrics>,
    /// `product.mq.jetstream.<name>`（nats 后端时必须存在）。
    #[serde(default = "default_jetstream")]
    pub jetstream: String,
    /// `product.mq.kafka.<name>`（kafka 后端时必须存在）。
    #[serde(default = "default_kafka")]
    pub kafka: String,
    /// WAL、seq 与幂等共用的 Redis。
    pub wal_store: ResourceRef<Redis>,
    /// Core 库（`apps` 投影、`hook_configs`、执行记录、幂等账本）；不配则只用全局限流、只跑部署 Hook。
    #[serde(default)]
    pub app_runtime: Option<ResourceRef<Postgres>>,
    /// 用量上报（`messages.accepted`）；不配则不上报。
    #[serde(default)]
    pub usage: Option<ResourceRef<Nats>>,
    #[serde(default)]
    pub usage_window_secs: Option<u64>,
    /// 摄入自己的 Service 身份：成员读与 seq floor 读都以它签名，没有不启动。
    #[serde(default = "default_internal_ctx_private_key")]
    pub internal_ctx_private_key: Secret,
    /// 发送接口验签的 Cell 单钥；与 `internal_ctx_public_keys` 都没有时发送接口 fail closed。
    #[serde(default)]
    pub internal_ctx_public_key: Option<Secret>,
    /// 按 kid 的组件公钥集（含 Capability 代发插件卡的 `kid=capability`）。
    #[serde(default)]
    pub internal_ctx_public_keys: Option<Secret>,
    /// 写入证明私钥（Base64 PKCS8 DER）：摄入给需要证明的消息签发证明。
    #[serde(default = "default_write_proof_private_key")]
    pub write_proof_private_key: Secret,
    /// WAL 重放校验写入证明的公钥（Base64 SPKI DER）。
    #[serde(default)]
    pub write_proof_public_key: Option<Secret>,
    #[serde(default)]
    pub trusted_integration_principals: Vec<String>,
    /// 未知应用的接入策略；`strict` 要求配 `app_runtime`。
    #[serde(default)]
    pub app_policy: AppAccessPolicy,

    #[serde(default = "default_wal_hash_key")]
    pub wal_hash_key: String,
    #[serde(default = "n64::<86_400>")]
    pub wal_ttl_seconds: u64,
    #[serde(default = "yes")]
    pub wal_replay_enabled: bool,
    #[serde(default = "n64::<1_000>")]
    pub wal_replay_interval_ms: u64,
    #[serde(default = "n64::<5_000>")]
    pub wal_replay_error_backoff_ms: u64,
    #[serde(default = "nsize::<256>")]
    pub wal_replay_batch_limit: usize,
    #[serde(default = "n64::<30_000>")]
    pub wal_replay_claim_lease_ms: u64,

    #[serde(default)]
    pub default_app_id: Option<String>,
    #[serde(default = "default_business_type")]
    pub default_business_type: String,
    #[serde(default = "default_conversation_type")]
    pub default_conversation_type: i32,
    #[serde(default = "default_sender_type")]
    pub default_sender_type: String,
    /// 注册元数据里的业务系统标识。
    #[serde(default = "default_svid")]
    pub svid: String,

    /// 静态 Hook 定义（数据文件，不并进配置树）；缺失或非法服务不启动。
    #[serde(default)]
    pub hook_config: Option<PathBuf>,
    #[serde(default)]
    pub hook_config_dir: Option<PathBuf>,
    #[serde(default)]
    pub hook_executions: HookExecutionsSection,
    #[serde(default)]
    pub hook_circuit: HookCircuitSection,
    /// 一次发送的 PreSend Hook 总时限（毫秒）。
    #[serde(default = "n64::<1_500>")]
    pub extension_pre_send_timeout_ms: u64,
    /// 扩展执行应用白名单，空表示全量。
    #[serde(default)]
    pub extension_app_allowlist: Vec<String>,
    /// Hook 扩展允许的消息类型，空表示全量。
    #[serde(default)]
    pub extension_hook_message_type_allowlist: Vec<i32>,

    #[serde(default = "default_session_creation_mode")]
    pub session_creation_mode: SessionCreationMode,
    #[serde(default = "n64::<100_000>")]
    pub conversation_ensure_cache_capacity: u64,
    #[serde(default = "n64::<30>")]
    pub conversation_ensure_cache_ttl_seconds: u64,

    #[serde(default)]
    pub send_rate_limit_enabled: bool,
    #[serde(default)]
    pub send_rate_limit_app_per_second: u32,
    #[serde(default)]
    pub send_rate_limit_app_sender_per_second: u32,
    #[serde(default)]
    pub send_rate_limit_app_conversation_per_second: u32,
    #[serde(default = "n64::<1_000>")]
    pub send_rate_limit_window_ms: u64,
    #[serde(default = "nsize::<200_000>")]
    pub send_rate_limit_max_tracked_keys: usize,
    /// WAL 后 MQ publish 阶段超时（毫秒），0 表示不启用。
    #[serde(default = "n64::<5_000>")]
    pub send_publish_timeout_ms: u64,

    #[serde(default = "n64::<DEFAULT_IDEMPOTENCY_RESERVE_TTL_SECS>")]
    pub idempotency_reserve_ttl_secs: u64,
    #[serde(default = "n64::<DEFAULT_IDEMPOTENCY_RESULT_TTL_SECS>")]
    pub idempotency_result_ttl_secs: u64,
    /// 幂等账本连接池上限；不配用账本自己的默认。
    #[serde(default)]
    pub ledger_max_connections: Option<NonZeroU32>,
}

fn default_jetstream() -> String {
    "message".into()
}
fn default_kafka() -> String {
    "message".into()
}
fn default_internal_ctx_private_key() -> Secret {
    Secret::env_default("FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY")
}
fn default_write_proof_private_key() -> Secret {
    Secret::env_default("FLARE_CORE_WRITE_PROOF_PRIVATE_KEY")
}
fn default_wal_hash_key() -> String {
    "storage:wal:buffer".into()
}
fn default_business_type() -> String {
    "im".into()
}
fn default_conversation_type() -> i32 {
    flare_im_core_protocol_grpc_types::common::ConversationType::Single as i32
}
fn default_sender_type() -> String {
    "user".into()
}
fn default_svid() -> String {
    "svid.im".into()
}
fn default_session_creation_mode() -> SessionCreationMode {
    SessionCreationMode::Async
}

impl ServiceSection for MessageIngestSection {
    const KEY: &'static str = "message_ingest";
}

impl Validate for MessageIngestSection {
    fn validate(&self, cx: &ValidateContext<'_>, out: &mut Problems) {
        if self.app_policy == AppAccessPolicy::Strict && self.app_runtime.is_none() {
            out.push(
                "app_policy",
                "strict needs app_runtime (the apps projection database)",
            );
        }
        self.hook_executions.validate(cx, out);
        self.hook_circuit.validate(cx, out);
    }
}

impl MessageIngestSection {
    pub fn hook_runtime_settings(&self) -> HookRuntimeSettings {
        HookRuntimeSettings::from_sections(&self.hook_executions, &self.hook_circuit)
    }
}

/// 解析好的启动配置：私有段 + 解析出的连接参数。
pub struct MessageIngestConfig {
    pub service: MessageIngestSection,
    pub registry: Registry,
    /// `deployment.instance_id`（默认 `HOSTNAME`）。
    pub server_id: Option<String>,
    pub mq_backend: String,
    pub jetstream_url: String,
    pub jetstream_timeout_ms: u64,
    pub jetstream_retries: u32,
    pub jetstream_retry_backoff_ms: u64,
    pub jetstream_stream_specs: Vec<NatsStreamSpec>,
    pub kafka_brokers: Vec<String>,
    pub kafka_client_id: String,
    pub kafka_options: HashMap<String, String>,
    pub redis_url: String,
    pub app_runtime: Option<PostgresInstanceConfig>,
    pub usage_nats_url: Option<String>,
    /// 已规范化的 `default_app_id`。
    pub default_app_id: Option<String>,
}

impl MessageIngestConfig {
    pub fn load(tree: &ConfigTree) -> Result<Self, ConfigError> {
        collect(|p| {
            let product = p.take(CoreProduct::load(tree));
            let service: MessageIngestSection = p.take(tree.service())?;
            let redis = p.take(kit_config::redis(tree, &service.wal_store));
            let app_runtime = match &service.app_runtime {
                Some(r) => p.take(kit_config::postgres(tree, r)).map(Some),
                None => Some(None),
            };
            let usage_nats_url = match &service.usage {
                Some(r) => p.take(kit_config::nats_url(tree, r)).map(Some),
                None => Some(None),
            };
            let product = product?;
            let path = |field: &str| format!("services.{}.{field}", MessageIngestSection::KEY);
            let mut config = Self {
                registry: tree.runtime().registry.clone(),
                server_id: tree.runtime().deployment.instance_id.clone(),
                mq_backend: product.mq_default_backend().to_string(),
                jetstream_url: String::new(),
                jetstream_timeout_ms: 5_000,
                jetstream_retries: 8,
                jetstream_retry_backoff_ms: 25,
                jetstream_stream_specs: stream_specs(&product),
                kafka_brokers: Vec::new(),
                kafka_client_id: "flare-im-message".into(),
                kafka_options: HashMap::new(),
                redis_url: String::new(),
                app_runtime: None,
                usage_nats_url: None,
                default_app_id: service.default_app_id.clone().map(normalize_app_id),
                service,
            };
            if product.mq_uses_kafka() {
                let k = p.take(product.require_kafka(&path("kafka"), &config.service.kafka))?;
                config.kafka_brokers = k.brokers.clone();
                if let Some(id) = &k.client_id {
                    config.kafka_client_id = id.clone();
                }
                config.kafka_options = k.options.clone();
            } else {
                let js = p.take(
                    product.require_jetstream(&path("jetstream"), &config.service.jetstream),
                )?;
                config.jetstream_url = js.url.clone();
                config.jetstream_timeout_ms = js.timeout_ms.unwrap_or(5_000);
                config.jetstream_retries = js.retries.unwrap_or(8);
                config.jetstream_retry_backoff_ms = js.retry_backoff_ms.unwrap_or(25);
            }
            config.redis_url = redis?.url;
            config.app_runtime = app_runtime?;
            config.usage_nats_url = usage_nats_url?;
            Some(config)
        })
    }

    pub fn defaults(&self) -> MessageDefaults {
        MessageDefaults {
            default_business_type: self.service.default_business_type.clone(),
            default_conversation_type: ConversationType::from_proto(
                self.service.default_conversation_type,
            ),
            default_sender_type: self.service.default_sender_type.clone(),
            default_app_id: self.default_app_id.clone(),
        }
    }
}

fn stream_specs(product: &CoreProduct) -> Vec<NatsStreamSpec> {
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

impl NatsProducerConfig for MessageIngestConfig {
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

impl NatsConsumerConfig for MessageIngestConfig {
    fn nats_url(&self) -> &str {
        &self.jetstream_url
    }

    fn consumer_group(&self) -> &str {
        MESSAGE_INGEST_MAIN_GROUP_DEFAULT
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

impl KafkaProducerConfig for MessageIngestConfig {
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

impl KafkaConsumerConfig for MessageIngestConfig {
    fn kafka_consumer_group(&self) -> &str {
        MESSAGE_INGEST_MAIN_GROUP_DEFAULT
    }
}

#[cfg(test)]
pub mod test_support {
    use super::*;

    /// 测试用：一个只含本服务所需资源的配置文件，加上私有段的覆盖行。
    pub(crate) fn try_test_config(service_lines: &str) -> Result<MessageIngestConfig, ConfigError> {
        let dir =
            std::env::temp_dir().join(format!("flare-ingest-config-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("ingest.toml");
        std::fs::write(
            &file,
            format!(
                r#"
    [resources.redis.message_wal]
    url = "env:T_REDIS"
    [resources.nats.core]
    url = "env:T_NATS"
    [product.mq.jetstream.message]
    nats = "core"
    [services.message_ingest]
    wal_store = "message_wal"
    {service_lines}
    "#
            ),
        )
        .unwrap();
        let args = flare_im_server_runtime_config::ConfigArgs {
            config: vec![file],
            ..Default::default()
        };
        let vars = [
            ("T_REDIS", "redis://127.0.0.1:1"),
            ("T_NATS", "nats://127.0.0.1:1"),
            ("FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY", "test-key"),
            ("FLARE_CORE_WRITE_PROOF_PRIVATE_KEY", "test-key"),
        ]
        .map(|(k, v)| (k.to_string(), v.to_string()));
        let result = ConfigTree::from_sources(&kit_config::PRODUCT, &args, vars)
            .and_then(|tree| MessageIngestConfig::load(&tree));
        std::fs::remove_dir_all(&dir).unwrap();
        result
    }

    pub(crate) fn test_config(service_lines: &str) -> MessageIngestConfig {
        try_test_config(service_lines).unwrap_or_else(|e| panic!("{e}"))
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::*;
    use super::*;

    #[test]
    fn defaults_match_the_old_loader() {
        let config = test_config("");
        assert_eq!(config.service.wal_ttl_seconds, 86_400);
        assert_eq!(
            config.service.session_creation_mode,
            SessionCreationMode::Async
        );
        assert_eq!(config.jetstream_url, "nats://127.0.0.1:1");
        assert_eq!(
            config.service.hook_runtime_settings(),
            HookRuntimeSettings::from_sections(
                &HookExecutionsSection::default(),
                &HookCircuitSection::default(),
            )
        );
    }

    #[test]
    fn out_of_range_hook_settings_and_strict_without_database_are_refused() {
        let error = try_test_config("app_policy = \"strict\"\nhook_circuit = { open_secs = 0 }")
            .err()
            .expect("must be refused")
            .to_string();
        assert!(error.contains("hook_circuit.open_secs"), "{error}");
        assert!(error.contains("app_policy"), "{error}");
    }
}
