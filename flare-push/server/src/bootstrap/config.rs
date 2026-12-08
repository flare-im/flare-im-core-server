//! Push Server 配置：私有段 `services.push_server`（设计 flare-im-engineering/designs/server-configuration.md）。
//!
//! 防打扰闸门的配置在 `[services.push_server.notify]`，按应用的覆盖在它下面：
//!
//! ```toml
//! [services.push_server.notify]
//! enabled = true
//! due_shards = 16
//! due_poll_interval_ms = 250
//! due_batch = 256
//!
//! [services.push_server.notify.apps."app-a"]
//! force_hidden_preview = true
//! all_mention_interval_ms = 1800000
//!
//! [services.push_server.notify.apps."app-a".gate]
//! loud_ladder_group = [60000, 300000, 900000]
//! vendor_cap = 20
//! ```

use std::collections::HashMap;

use flare_im_core_contracts::app::normalize_app_id;
use flare_im_core_contracts::constants::groups::PUSH_SERVER_CONSUMER_GROUP_DEFAULT;
use flare_im_core_contracts::constants::topics::{
    TOPIC_PUSH_DLQ, TOPIC_PUSH_ENVELOPE, TOPIC_PUSH_EVENTS, TOPIC_PUSH_MESSAGES,
    TOPIC_PUSH_OFFLINE, TOPIC_PUSH_OFFLINE_BULK, TOPIC_PUSH_OFFLINE_GROUP, TOPIC_PUSH_ONLINE,
};
use flare_im_core_contracts::domain::push_binding::PUSH_BINDING_INACTIVE_DAYS_DEFAULT;
use flare_im_core_contracts::service_names::SIGNALING_ONLINE;
use flare_im_core_service_kit::config::{CoreProduct, ServiceMetrics};
use flare_im_core_service_kit::discovery::RegistryView;
use flare_im_core_service_kit::push_trace::PushTraceConfig;
use flare_im_server_runtime::mq::kafka::{KafkaConsumerConfig, KafkaProducerConfig};
use flare_im_server_runtime::mq::nats::{
    NatsConsumerConfig, NatsProducerConfig, NatsStreamSpec, default_stream_specs,
};
use flare_im_server_runtime::config::{
    ConfigError, ConfigTree, Problems, Redis, ResourceRef, Secret, ServiceSection, Validate,
    ValidateContext, collect,
};

/// `services.push_server`。后台服务，不监听 gRPC。
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PushServerSection {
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
    #[serde(default = "default_consumer_group")]
    pub consumer_group: String,
    #[serde(default = "default_push_message_topic")]
    pub push_message_topic: String,
    #[serde(default = "default_push_event_topic")]
    pub push_event_topic: String,
    #[serde(default = "default_push_envelope_topic")]
    pub push_envelope_topic: String,
    #[serde(default = "default_push_online_topic")]
    pub push_online_topic: String,
    #[serde(default = "default_push_offline_topic")]
    pub push_offline_topic: String,
    #[serde(default = "default_push_offline_group_topic")]
    pub push_offline_group_topic: String,
    #[serde(default = "default_push_offline_bulk_topic")]
    pub push_offline_bulk_topic: String,
    #[serde(default = "default_push_dlq_topic")]
    pub push_dlq_topic: String,
    /// Online 写会话、设备前台标记与角标基线的会话 Redis（在线状态 `redis` 后端也读它）。
    pub redis: ResourceRef<Redis>,
    /// `redis` 或 `grpc`。
    #[serde(default = "default_online_status_backend")]
    pub online_status_backend: String,
    /// 设备推送绑定登记表：与 Push Proxy、Push Worker 引用同一个资源与前缀。
    pub device_tokens: ResourceRef<Redis>,
    #[serde(default = "default_device_token_key_prefix")]
    pub device_token_key_prefix: String,
    /// 多少天没活跃的绑定视为不存在，应与 Push Worker 的同名设置一致。
    #[serde(default = "default_binding_inactive_days")]
    pub binding_inactive_days: u32,
    /// 大群 pure ping 在解析成员前按会话合并的窗口（毫秒），0 表示关闭。
    #[serde(default = "default_event_ping_coalesce_window_ms")]
    pub event_ping_coalesce_window_ms: u64,
    #[serde(default = "default_app_id")]
    pub default_app_id: String,
    /// 成员数超过它的群只按订阅者枚举离线接收者；不写用路由的缺省（1000）。
    #[serde(default)]
    pub offline_fanout_member_cap: Option<usize>,
    /// 防打扰闸门与决策链所在的推送 Redis。
    pub gate_redis: ResourceRef<Redis>,
    #[serde(default)]
    pub notify: NotifySection,
    #[serde(default)]
    pub trace: PushTraceConfig,
    /// 推送事件来源保护：不写即 `paused`，拒绝消费；`broker-isolated` 见 `push_delivery`。
    #[serde(default)]
    pub event_provenance_mode: Option<String>,
    /// 逐条消费记录按本服务重新背书用的 Cell 内部签名密钥对。
    #[serde(default = "default_internal_ctx_private_key")]
    pub internal_ctx_private_key: Secret,
    #[serde(default = "default_internal_ctx_public_key")]
    pub internal_ctx_public_key: Secret,
}

fn default_profile() -> String {
    "push".to_string()
}
fn default_kafka_client_id() -> String {
    "flare-im-push-server".to_string()
}
fn default_consumer_group() -> String {
    PUSH_SERVER_CONSUMER_GROUP_DEFAULT.to_string()
}
fn default_push_message_topic() -> String {
    TOPIC_PUSH_MESSAGES.to_string()
}
fn default_push_event_topic() -> String {
    TOPIC_PUSH_EVENTS.to_string()
}
fn default_push_envelope_topic() -> String {
    TOPIC_PUSH_ENVELOPE.to_string()
}
fn default_push_online_topic() -> String {
    TOPIC_PUSH_ONLINE.to_string()
}
fn default_push_offline_topic() -> String {
    TOPIC_PUSH_OFFLINE.to_string()
}
fn default_push_offline_group_topic() -> String {
    TOPIC_PUSH_OFFLINE_GROUP.to_string()
}
fn default_push_offline_bulk_topic() -> String {
    TOPIC_PUSH_OFFLINE_BULK.to_string()
}
fn default_push_dlq_topic() -> String {
    TOPIC_PUSH_DLQ.to_string()
}
fn default_online_status_backend() -> String {
    "redis".to_string()
}
fn default_device_token_key_prefix() -> String {
    "flare:im:push:device_tokens".to_string()
}
fn default_binding_inactive_days() -> u32 {
    PUSH_BINDING_INACTIVE_DAYS_DEFAULT
}
fn default_event_ping_coalesce_window_ms() -> u64 {
    200
}
fn default_app_id() -> String {
    "0".to_string()
}
fn default_internal_ctx_private_key() -> Secret {
    Secret::env_default("FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY")
}
fn default_internal_ctx_public_key() -> Secret {
    Secret::env_default("FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY")
}

impl ServiceSection for PushServerSection {
    const KEY: &'static str = "push_server";
}

impl Validate for PushServerSection {
    fn validate(&self, _cx: &ValidateContext<'_>, out: &mut Problems) {
        for (key, value) in [
            ("consumer_group", &self.consumer_group),
            ("push_message_topic", &self.push_message_topic),
            ("push_event_topic", &self.push_event_topic),
            ("push_envelope_topic", &self.push_envelope_topic),
            ("push_online_topic", &self.push_online_topic),
            ("push_offline_topic", &self.push_offline_topic),
            ("push_offline_group_topic", &self.push_offline_group_topic),
            ("push_offline_bulk_topic", &self.push_offline_bulk_topic),
            ("push_dlq_topic", &self.push_dlq_topic),
            ("device_token_key_prefix", &self.device_token_key_prefix),
        ] {
            if value.trim().is_empty() {
                out.push(key, "must not be empty");
            }
        }
        if !matches!(
            self.online_status_backend.to_ascii_lowercase().as_str(),
            "redis" | "grpc"
        ) {
            out.push("online_status_backend", "must be redis or grpc");
        }
        if self.binding_inactive_days == 0 {
            out.push("binding_inactive_days", "must be positive");
        }
        if self.offline_fanout_member_cap == Some(0) {
            out.push("offline_fanout_member_cap", "must be positive");
        }
    }
}

#[derive(Debug, Clone)]
pub struct PushServerConfig {
    pub metrics: Option<ServiceMetrics>,
    pub mq_backend: String,
    pub jetstream_url: String,
    pub jetstream_timeout_ms: u64,
    pub jetstream_retries: u32,
    pub jetstream_retry_backoff_ms: u64,
    pub jetstream_stream_specs: Vec<NatsStreamSpec>,
    pub kafka_brokers: Vec<String>,
    pub kafka_client_id: String,
    pub kafka_options: HashMap<String, String>,
    pub consumer_group: String,

    pub push_message_topic: String,
    pub push_event_topic: String,
    pub push_envelope_topic: String,
    pub push_online_topic: String,
    /// 离线任务的单聊通道（单聊、紧急、点名、修正）。
    pub push_offline_topic: String,
    /// 离线任务的群通道（群里的普通提示、尾部刷新）。
    pub push_offline_group_topic: String,
    /// 离线任务的批量通道（大群波次、@所有人 波次、摘要、补提示）。
    pub push_offline_bulk_topic: String,
    pub push_dlq_topic: String,
    pub redis_url: String,
    pub online_status_backend: String,
    /// 设备推送绑定所在的 Redis。必须与 Push Proxy 登记、Push Worker 读取的是同一个实例，
    /// 否则路由看不到任何绑定，一条离线任务都建不出来。
    pub device_token_redis_url: String,
    /// 设备推送绑定的 key 前缀，同样要与 Proxy、Worker 一致。
    pub device_token_key_prefix: String,
    /// 多少天没活跃的绑定视为不存在，应与 Worker 的同名设置一致：路由先不给它建任务，
    /// Worker 遇到时删除。
    pub binding_inactive_days: u32,

    /// flare-signaling-online 的 gRPC 地址（`online_status_backend = "grpc"` 时用）：静态地址簿里的
    /// `registry.static.core.signaling_online`，没有时本机缺省端口。
    pub online_service_endpoint: String,
    /// 大群 pure ping 在解析成员前按会话合并的窗口（毫秒），0 表示关闭。
    pub event_ping_coalesce_window_ms: u64,
    pub offline_fanout_member_cap: Option<usize>,

    /// 默认 app（用于填充 Envelope）
    pub default_app_id: String,

    /// 防打扰闸门：状态所在的推送 Redis、到期队列与应用覆盖。
    pub notify: NotifyGateSettings,

    /// 推送决策链（`[services.push_server.trace]`），写在闸门所在的同一个推送 Redis。
    pub trace: PushTraceConfig,

    pub event_provenance_mode: Option<String>,
    pub internal_ctx_private_key: Option<Secret>,
    pub internal_ctx_public_key: Option<Secret>,
    /// `registry` 段：`discovery://` 路由与静态地址簿。
    pub registry: flare_im_server_runtime::config::Registry,
}

impl PushServerConfig {
    pub fn load(tree: &ConfigTree) -> Result<Self, ConfigError> {
        collect(|p| {
            let product = p.take(CoreProduct::load(tree));
            let section: PushServerSection = p.take(tree.service())?;
            let redis = p.take(tree.resource(&section.redis));
            let device_tokens = p.take(tree.resource(&section.device_tokens));
            let gate_redis = p.take(tree.resource(&section.gate_redis));
            let product = product?;
            let mq = p.take(mq_settings(&product, &section.jetstream, &section.kafka))?;
            let (redis, device_tokens, gate_redis) = (redis?, device_tokens?, gate_redis?);
            Some(Self {
                metrics: section.metrics,
                mq_backend: product.mq_default_backend().to_string(),
                jetstream_url: mq.jetstream_url,
                jetstream_timeout_ms: mq.timeout_ms,
                jetstream_retries: mq.retries,
                jetstream_retry_backoff_ms: mq.retry_backoff_ms,
                jetstream_stream_specs: stream_specs(&product),
                kafka_brokers: mq.kafka_brokers,
                kafka_client_id: mq.kafka_client_id.unwrap_or(section.kafka_client_id),
                kafka_options: mq.kafka_options,
                consumer_group: section.consumer_group,
                push_message_topic: section.push_message_topic,
                push_event_topic: section.push_event_topic,
                push_envelope_topic: section.push_envelope_topic,
                push_online_topic: section.push_online_topic,
                push_offline_topic: section.push_offline_topic,
                push_offline_group_topic: section.push_offline_group_topic,
                push_offline_bulk_topic: section.push_offline_bulk_topic,
                push_dlq_topic: section.push_dlq_topic,
                redis_url: redis.url.expose().to_string(),
                online_status_backend: section.online_status_backend.to_ascii_lowercase(),
                device_token_redis_url: device_tokens.url.expose().to_string(),
                device_token_key_prefix: section.device_token_key_prefix,
                binding_inactive_days: section.binding_inactive_days,
                registry: tree.runtime().registry.clone(),
                online_service_endpoint: tree
                    .runtime()
                    .registry
                    .static_endpoint(SIGNALING_ONLINE)
                    .unwrap_or_else(|_| "http://127.0.0.1:50061".to_string()),
                event_ping_coalesce_window_ms: section.event_ping_coalesce_window_ms,
                offline_fanout_member_cap: section.offline_fanout_member_cap,
                default_app_id: normalize_app_id(section.default_app_id),
                notify: NotifyGateSettings::from_section(
                    section.notify,
                    gate_redis.url.expose().to_string(),
                ),
                trace: section.trace.sanitized(),
                event_provenance_mode: section.event_provenance_mode,
                internal_ctx_private_key: Some(section.internal_ctx_private_key),
                internal_ctx_public_key: Some(section.internal_ctx_public_key),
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
    let section = format!("services.{}", PushServerSection::KEY);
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
        timeout_ms: js.and_then(|c| c.timeout_ms).unwrap_or(5_000),
        retries: js.and_then(|c| c.retries).unwrap_or(8),
        retry_backoff_ms: js.and_then(|c| c.retry_backoff_ms).unwrap_or(25),
        kafka_brokers: kf.map(|c| c.brokers.clone()).unwrap_or_default(),
        kafka_client_id: kf.and_then(|c| c.client_id.clone()),
        kafka_options: kf.map(|c| c.options.clone()).unwrap_or_default(),
    })
}

/// `product.mq.jetstream.*` 声明的 stream；一个都没有时用运行时的缺省拓扑。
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

impl NatsConsumerConfig for PushServerConfig {
    fn nats_url(&self) -> &str {
        &self.jetstream_url
    }
    fn consumer_group(&self) -> &str {
        &self.consumer_group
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

impl NatsProducerConfig for PushServerConfig {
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

impl KafkaProducerConfig for PushServerConfig {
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

impl KafkaConsumerConfig for PushServerConfig {
    fn kafka_consumer_group(&self) -> &str {
        &self.consumer_group
    }
}

#[cfg(test)]
mod test_support {
    use super::{
        NotifyGateSettings, PUSH_BINDING_INACTIVE_DAYS_DEFAULT, PushServerConfig, PushTraceConfig,
    };

    impl PushServerConfig {
        /// 测试用配置：不指向任何真实依赖，各用例用结构体更新语法只覆盖自己关心的字段。
        /// 新增配置项时只改这一处，不必逐个用例补字段。
        pub(crate) fn for_tests() -> Self {
            Self {
                metrics: None,
                mq_backend: "nats".into(),
                jetstream_url: "nats://127.0.0.1:1".into(),
                jetstream_timeout_ms: 1_000,
                jetstream_retries: 0,
                jetstream_retry_backoff_ms: 0,
                jetstream_stream_specs: Vec::new(),
                kafka_brokers: Vec::new(),
                kafka_client_id: String::new(),
                kafka_options: Default::default(),
                consumer_group: "push-server".into(),
                push_message_topic: String::new(),
                push_event_topic: String::new(),
                push_envelope_topic: String::new(),
                push_online_topic: String::new(),
                push_offline_topic: String::new(),
                push_offline_group_topic: String::new(),
                push_offline_bulk_topic: String::new(),
                push_dlq_topic: String::new(),
                redis_url: String::new(),
                online_status_backend: "redis".into(),
                device_token_redis_url: String::new(),
                device_token_key_prefix: String::new(),
                binding_inactive_days: PUSH_BINDING_INACTIVE_DAYS_DEFAULT,
                online_service_endpoint: String::new(),
                event_ping_coalesce_window_ms: 0,
                offline_fanout_member_cap: None,
                default_app_id: "0".into(),
                notify: NotifyGateSettings::default(),
                trace: PushTraceConfig::default(),
                event_provenance_mode: None,
                internal_ctx_private_key: None,
                internal_ctx_public_key: None,
                registry: toml::Value::Table(Default::default())
                    .try_into()
                    .expect("static registry"),
            }
        }
    }
}

use flare_im_notify_rules::{Gate, GateConfig};
use serde::Deserialize;

use crate::domain::aggregate::{
    AppNotifyPolicy, DEFAULT_ALL_MENTION_INTERVAL_MS, GateOverride, NotifyPolicy,
};
use crate::infrastructure::adapters::gate_keys_redis::{DEFAULT_DUE_SHARDS, DEFAULT_KEY_PREFIX};

/// 一个应用的覆盖。
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppNotifyOverride {
    /// 强制隐藏预览：不论用户怎么设置，推送一律用通用文案。
    #[serde(default)]
    pub force_hidden_preview: bool,
    /// 超过成员上限的群里，同一个会话两次全员 @所有人 波次之间的最短间隔（毫秒），缺省 10 分钟。
    #[serde(default)]
    pub all_mention_interval_ms: Option<i64>,
    #[serde(default)]
    pub gate: GateOverride,
}

/// `[services.push_server.notify]`。
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NotifySection {
    #[serde(default)]
    enabled: Option<bool>,
    #[serde(default)]
    key_prefix: Option<String>,
    #[serde(default)]
    due_shards: Option<u32>,
    #[serde(default)]
    due_poll_interval_ms: Option<u64>,
    #[serde(default)]
    due_batch: Option<usize>,
    #[serde(default)]
    apps: HashMap<String, AppNotifyOverride>,
}

/// 防打扰闸门的设置。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotifyGateSettings {
    /// 关掉时离线任务按消息逐条发出，不经过闸门（与接入闸门之前一样）。
    pub enabled: bool,
    /// 闸门状态所在的推送 Redis（`services.push_server.gate_redis`）。
    pub redis_url: String,
    pub key_prefix: String,
    /// 到期队列的分片数。各实例都轮询全部分片，分片只是把一个大有序集合拆小。
    pub due_shards: u32,
    /// 到期循环多久领取一次（毫秒）。决定尾部刷新与延迟推送最多晚多少。
    pub due_poll_interval_ms: u64,
    /// 每个分片每次最多领取多少条。
    pub due_batch: usize,
    pub apps: HashMap<String, AppNotifyOverride>,
}

impl Default for NotifyGateSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            redis_url: String::new(),
            key_prefix: DEFAULT_KEY_PREFIX.to_string(),
            due_shards: DEFAULT_DUE_SHARDS,
            due_poll_interval_ms: 250,
            due_batch: 256,
            apps: HashMap::new(),
        }
    }
}

impl NotifyGateSettings {
    /// 配置段叠到缺省值上；0 与空前缀按缺省值处理。
    pub fn from_section(section: NotifySection, redis_url: String) -> Self {
        let defaults = Self::default();
        Self {
            enabled: section.enabled.unwrap_or(defaults.enabled),
            redis_url,
            key_prefix: section
                .key_prefix
                .filter(|prefix| !prefix.trim().is_empty())
                .unwrap_or(defaults.key_prefix),
            due_shards: section
                .due_shards
                .filter(|n| *n > 0)
                .unwrap_or(defaults.due_shards),
            due_poll_interval_ms: section
                .due_poll_interval_ms
                .filter(|ms| *ms > 0)
                .unwrap_or(defaults.due_poll_interval_ms),
            due_batch: section
                .due_batch
                .filter(|n| *n > 0)
                .unwrap_or(defaults.due_batch),
            apps: section.apps,
        }
    }

    /// 各应用的提示策略。覆盖不合法的应用告警后用缺省参数，强制隐藏预览照样生效。
    pub fn policy(&self) -> NotifyPolicy {
        let apps = self
            .apps
            .iter()
            .map(|(app_id, app)| {
                let gate = match app.gate.apply(GateConfig::default()) {
                    Ok(config) => Gate::new(config),
                    Err(error) => {
                        tracing::error!(
                            app_id = %app_id,
                            error = %error,
                            "invalid gate override; the app uses the default gate"
                        );
                        Gate::default()
                    }
                };
                let all_mention_interval_ms = match app.all_mention_interval_ms {
                    None => DEFAULT_ALL_MENTION_INTERVAL_MS,
                    Some(interval_ms) if interval_ms > 0 => interval_ms,
                    Some(interval_ms) => {
                        tracing::error!(
                            app_id = %app_id,
                            interval_ms,
                            "invalid all_mention_interval_ms; the app uses the default"
                        );
                        DEFAULT_ALL_MENTION_INTERVAL_MS
                    }
                };
                (
                    app_id.clone(),
                    AppNotifyPolicy {
                        gate,
                        force_hidden_preview: app.force_hidden_preview,
                        all_mention_interval_ms,
                    },
                )
            })
            .collect();
        NotifyPolicy::new(apps)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overrides_apply_by_field_name_and_are_validated() {
        let applied = GateOverride {
            loud_ladder_group: Some(vec![60_000, 300_000]),
            vendor_cap: Some(20),
            ..GateOverride::default()
        }
        .apply(GateConfig::default())
        .unwrap();
        assert_eq!(applied.loud_ladder_group.steps_ms(), &[60_000, 300_000]);
        assert_eq!(applied.vendor_cap, 20);
        assert_eq!(applied.quiet_ladder, GateConfig::default().quiet_ladder);

        let decreasing = GateOverride {
            quiet_ladder: Some(vec![5_000, 1_000]),
            ..GateOverride::default()
        };
        assert!(decreasing.apply(GateConfig::default()).is_err());
        let too_short_expiry = GateOverride {
            slot_idle_expiry_ms: Some(1_000),
            ..GateOverride::default()
        };
        assert!(too_short_expiry.apply(GateConfig::default()).is_err());
    }

    #[test]
    fn the_section_is_read_from_toml_with_app_overrides() {
        let value: toml::Value = toml::from_str(
            r#"
            [services.push_server.notify]
            due_shards = 4

            [services.push_server.notify.apps."t-strict"]
            force_hidden_preview = true
            all_mention_interval_ms = 1800000

            [services.push_server.notify.apps."t-strict".gate]
            vendor_cap = 10

            [services.push_server.notify.apps."t-broken"]
            all_mention_interval_ms = 0

            [services.push_server.notify.apps."t-broken".gate]
            vendor_cap = 0
            "#,
        )
        .unwrap();
        let section: NotifySection = value["services"]["push_server"]["notify"]
            .clone()
            .try_into()
            .unwrap();
        let settings = NotifyGateSettings::from_section(section, "redis://x".into());
        assert_eq!(settings.due_shards, 4);
        assert_eq!(settings.due_poll_interval_ms, 250);
        assert!(settings.enabled);
        let policy = settings.policy();
        assert!(policy.of("t-strict").force_hidden_preview);
        assert_eq!(policy.gate_config("t-strict").vendor_cap, 10);
        assert_eq!(
            policy.gate_config("t-broken"),
            GateConfig::default(),
            "不合法的覆盖退回缺省参数"
        );
        assert_eq!(policy.all_mention_interval_ms("t-strict"), 1_800_000);
        assert_eq!(
            policy.all_mention_interval_ms("t-broken"),
            DEFAULT_ALL_MENTION_INTERVAL_MS
        );
        assert_eq!(
            policy.all_mention_interval_ms("someone-else"),
            DEFAULT_ALL_MENTION_INTERVAL_MS
        );
    }
}
