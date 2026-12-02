//! Push Server 配置（以设计文档为准）
//!
//! 防打扰闸门的配置：`[services.push_server.notify]` 与按租户的覆盖。
//!
//! ```toml
//! [services.push_server.notify]
//! enabled = true
//! due_shards = 16
//! due_poll_interval_ms = 250
//! due_batch = 256
//!
//! [services.push_server.notify.tenants."tenant-a"]
//! force_hidden_preview = true
//! all_mention_interval_ms = 1800000
//!
//! [services.push_server.notify.tenants."tenant-a".gate]
//! loud_ladder_group = [60000, 300000, 900000]
//! vendor_cap = 20
//! ```
//!
//! 共享的强类型配置不认识这一段（多余的键被忽略），所以这里自己从配置目录的同一批文件里读：
//! 目录下的 `base.toml`、`shared/*.toml`、`services/*.toml`、`overrides/*.toml`，后读的覆盖先读的；
//! `FLARE_CORE_CONFIG_PATH` 指向单个文件时只读那个文件。读不懂的段告警后用缺省值，不阻止启动。

use std::{collections::HashMap, env};

use flare_im_core_contracts::constants::groups::PUSH_SERVER_CONSUMER_GROUP_DEFAULT;
use flare_im_core_contracts::constants::topics::{
    TOPIC_PUSH_DLQ, TOPIC_PUSH_ENVELOPE, TOPIC_PUSH_EVENTS, TOPIC_PUSH_MESSAGES,
    TOPIC_PUSH_OFFLINE, TOPIC_PUSH_OFFLINE_BULK, TOPIC_PUSH_OFFLINE_GROUP, TOPIC_PUSH_ONLINE,
};
use flare_im_core_contracts::domain::push_binding::PUSH_BINDING_INACTIVE_DAYS_DEFAULT;
use flare_im_core_contracts::tenant::normalize_tenant_id;
use flare_im_core_service_kit::config::{
    FlareAppConfig, PushServerServiceConfig, ServiceEndpointConfig,
};
use flare_im_core_service_kit::push_trace::PushTraceConfig;
use flare_im_server_runtime::mq::kafka::{KafkaConsumerConfig, KafkaProducerConfig};
use flare_im_server_runtime::mq::nats::{
    NatsConsumerConfig, NatsProducerConfig, NatsStreamSpec, default_stream_specs,
};

#[derive(Debug, Clone)]
pub struct PushServerConfig {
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

    /// flare-signaling/online 的 gRPC endpoint（与 `config/services/flare-signaling-online.toml` 中 server.port 一致）
    pub online_service_endpoint: String,
    /// 大群 pure ping 在解析成员前按会话合并的窗口（毫秒），0 表示关闭。
    pub event_ping_coalesce_window_ms: u64,

    /// 默认 tenant（用于填充 Envelope）
    pub default_tenant_id: String,

    /// 防打扰闸门：状态所在的推送 Redis、到期队列与租户覆盖。
    pub notify: NotifyGateSettings,

    /// 推送决策链（`[services.push_server.trace]`），写在闸门所在的同一个推送 Redis。
    pub trace: PushTraceConfig,
}

/// 与 `signaling-online` 监听地址对齐：优先读 app 中 `[services.signaling_online.server]`，否则本地默认 50061。
fn default_signaling_online_grpc_endpoint(app: &FlareAppConfig) -> String {
    let so = app.signaling_online_service();
    let Some(server) = so.runtime.server.as_ref() else {
        return "http://127.0.0.1:50061".to_string();
    };
    endpoint_from_service_server(server, 50061)
}

fn endpoint_from_service_server(server: &ServiceEndpointConfig, default_port: u16) -> String {
    let port = server.port.unwrap_or(default_port);
    let host = server
        .address
        .as_deref()
        .filter(|a| !a.is_empty())
        .map(|a| if a == "0.0.0.0" { "127.0.0.1" } else { a })
        .unwrap_or("127.0.0.1");
    format!("http://{}:{}", host, port)
}

impl PushServerConfig {
    pub fn load(app: &FlareAppConfig) -> Self {
        // 复用现有 app config 的 jetstream profile（不改变外部依赖边界）
        let service = app.push_server_service();
        let mq_backend = app.mq_default_backend().to_string();
        let (
            jetstream_url,
            jetstream_timeout_ms,
            jetstream_retries,
            jetstream_retry_backoff_ms,
            jetstream_stream_specs,
        ) = jetstream_section(app, &service);

        let consumer_group = env::var("FLARE_CORE_PUSH_SERVER_CONSUMER_GROUP")
            .unwrap_or_else(|_| PUSH_SERVER_CONSUMER_GROUP_DEFAULT.to_string());
        let (kafka_brokers, kafka_client_id, kafka_options) = kafka_section(app);
        let (
            push_message_topic,
            push_event_topic,
            push_envelope_topic,
            push_online_topic,
            push_offline_topic,
            push_offline_group_topic,
            push_offline_bulk_topic,
            push_dlq_topic,
        ) = topics_section(&service);
        let (
            redis_url,
            online_status_backend,
            device_token_redis_url,
            device_token_key_prefix,
            binding_inactive_days,
        ) = redis_section(app, &service);

        let online_service_endpoint = env::var("FLARE_CORE_PUSH_SERVER_ONLINE_SERVICE_ENDPOINT")
            .ok()
            .unwrap_or_else(|| default_signaling_online_grpc_endpoint(app));
        let event_ping_coalesce_window_ms =
            env::var("FLARE_CORE_PUSH_SERVER_EVENT_PING_COALESCE_WINDOW_MS")
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .or(service.event_ping_coalesce_window_ms)
                .unwrap_or(200);

        let default_tenant_id = env::var("FLARE_CORE_PUSH_SERVER_DEFAULT_TENANT_ID")
            .ok()
            .or_else(|| service.default_tenant_id.clone())
            .map(normalize_tenant_id)
            .unwrap_or_else(|| "0".to_string());

        // 闸门状态与设备绑定表默认在同一个推送 Redis（`[redis.push]`），可以单独指到别处。
        let gate_redis_url = env::var("FLARE_CORE_PUSH_SERVER_GATE_REDIS_URL")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .or_else(|| app.redis_profile("push").map(|profile| profile.url.clone()))
            .unwrap_or_else(|| "redis://127.0.0.1:6379".to_string());
        let notify = NotifyGateSettings::load(
            &flare_im_core_service_kit::resolve_config_path(),
            gate_redis_url,
        );
        let trace = PushTraceConfig::load(
            &flare_im_core_service_kit::resolve_config_path(),
            "push_server",
        );

        Self {
            mq_backend,
            jetstream_url,
            jetstream_timeout_ms,
            jetstream_retries,
            jetstream_retry_backoff_ms,
            jetstream_stream_specs,
            kafka_brokers,
            kafka_client_id,
            kafka_options,
            consumer_group,
            push_message_topic,
            push_event_topic,
            push_envelope_topic,
            push_online_topic,
            push_offline_topic,
            push_offline_group_topic,
            push_offline_bulk_topic,
            push_dlq_topic,
            redis_url,
            online_status_backend,
            device_token_redis_url,
            device_token_key_prefix,
            binding_inactive_days,
            online_service_endpoint,
            event_ping_coalesce_window_ms,
            default_tenant_id,
            notify,
            trace,
        }
    }
}

/// JetStream 连接与流拓扑：(url, timeout_ms, retries, retry_backoff_ms, stream_specs)。
fn jetstream_section(
    app: &FlareAppConfig,
    service: &PushServerServiceConfig,
) -> (String, u64, u32, u64, Vec<NatsStreamSpec>) {
    let jetstream_name = service.jetstream.as_deref().unwrap_or("push");
    let jetstream_profile = app.jetstream_profile(jetstream_name);
    let jetstream_stream_specs = {
        let specs = app
            .jetstream_topology()
            .into_iter()
            .map(|spec| {
                NatsStreamSpec::new(spec.stream_name, spec.subjects)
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
    };

    let jetstream_url = env::var("FLARE_CORE_PUSH_SERVER_JETSTREAM_URL")
        .ok()
        .or_else(|| jetstream_profile.map(|cfg| cfg.url.clone()))
        .unwrap_or_else(|| "nats://127.0.0.1:24222".to_string());
    let jetstream_timeout_ms = env::var("FLARE_CORE_PUSH_SERVER_JETSTREAM_TIMEOUT_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .or_else(|| jetstream_profile.and_then(|cfg| cfg.timeout_ms))
        .unwrap_or(5_000);
    let jetstream_retries = env::var("FLARE_CORE_PUSH_SERVER_JETSTREAM_RETRIES")
        .ok()
        .and_then(|v| v.parse::<u32>().ok())
        .or_else(|| jetstream_profile.and_then(|cfg| cfg.retries))
        .unwrap_or(8);
    let jetstream_retry_backoff_ms = env::var("FLARE_CORE_PUSH_SERVER_JETSTREAM_RETRY_BACKOFF_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .or_else(|| jetstream_profile.and_then(|cfg| cfg.retry_backoff_ms))
        .unwrap_or(25);

    (
        jetstream_url,
        jetstream_timeout_ms,
        jetstream_retries,
        jetstream_retry_backoff_ms,
        jetstream_stream_specs,
    )
}

/// Kafka 连接：(brokers, client_id, options)。
fn kafka_section(app: &FlareAppConfig) -> (Vec<String>, String, HashMap<String, String>) {
    let kafka_profile = app.kafka_profile("push");
    let kafka_brokers = env::var("FLARE_CORE_PUSH_SERVER_KAFKA_BROKERS")
        .ok()
        .map(|v| {
            v.split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
                .collect::<Vec<_>>()
        })
        .filter(|v| !v.is_empty())
        .or_else(|| kafka_profile.map(|p| p.brokers.clone()))
        .unwrap_or_else(|| vec!["127.0.0.1:29092".to_string()]);
    let kafka_client_id = env::var("FLARE_CORE_PUSH_SERVER_KAFKA_CLIENT_ID")
        .ok()
        .or_else(|| kafka_profile.and_then(|p| p.client_id.clone()))
        .unwrap_or_else(|| "flare-im-push-server".to_string());
    let kafka_options = kafka_profile.map(|p| p.options.clone()).unwrap_or_default();

    (kafka_brokers, kafka_client_id, kafka_options)
}

/// 推送主题：(message, event, envelope, online, offline, offline_group, offline_bulk, dlq)。
fn topics_section(
    service: &PushServerServiceConfig,
) -> (
    String,
    String,
    String,
    String,
    String,
    String,
    String,
    String,
) {
    let push_message_topic = env::var("FLARE_CORE_PUSH_SERVER_PUSH_MESSAGE_TOPIC")
        .ok()
        .or_else(|| service.push_message_topic.clone())
        .unwrap_or_else(|| TOPIC_PUSH_MESSAGES.to_string());
    let push_event_topic = env::var("FLARE_CORE_PUSH_SERVER_PUSH_EVENT_TOPIC")
        .ok()
        .or_else(|| service.push_event_topic.clone())
        .unwrap_or_else(|| TOPIC_PUSH_EVENTS.to_string());
    let push_envelope_topic = env::var("FLARE_CORE_PUSH_SERVER_PUSH_ENVELOPE_TOPIC")
        .ok()
        .or_else(|| service.push_envelope_topic.clone())
        .unwrap_or_else(|| TOPIC_PUSH_ENVELOPE.to_string());
    let push_online_topic = env::var("FLARE_CORE_PUSH_SERVER_PUSH_ONLINE_TOPIC")
        .ok()
        .or_else(|| service.push_online_topic.clone())
        .unwrap_or_else(|| TOPIC_PUSH_ONLINE.to_string());
    let push_offline_topic = env::var("FLARE_CORE_PUSH_SERVER_PUSH_OFFLINE_TOPIC")
        .ok()
        .or_else(|| service.push_offline_topic.clone())
        .unwrap_or_else(|| TOPIC_PUSH_OFFLINE.to_string());
    // 另外两条通道只走环境变量，缺省与 Push Worker 的同名设置一致。
    let push_offline_group_topic = env::var("FLARE_CORE_PUSH_SERVER_PUSH_OFFLINE_GROUP_TOPIC")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| TOPIC_PUSH_OFFLINE_GROUP.to_string());
    let push_offline_bulk_topic = env::var("FLARE_CORE_PUSH_SERVER_PUSH_OFFLINE_BULK_TOPIC")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| TOPIC_PUSH_OFFLINE_BULK.to_string());
    let push_dlq_topic = env::var("FLARE_CORE_PUSH_SERVER_PUSH_DLQ_TOPIC")
        .ok()
        .or_else(|| service.push_dlq_topic.clone())
        .unwrap_or_else(|| TOPIC_PUSH_DLQ.to_string());
    (
        push_message_topic,
        push_event_topic,
        push_envelope_topic,
        push_online_topic,
        push_offline_topic,
        push_offline_group_topic,
        push_offline_bulk_topic,
        push_dlq_topic,
    )
}

/// 在线状态与设备绑定所在的 Redis：(redis_url, online_status_backend, device_token_redis_url,
/// device_token_key_prefix, binding_inactive_days)。
fn redis_section(
    app: &FlareAppConfig,
    service: &PushServerServiceConfig,
) -> (String, String, String, String, u32) {
    let redis_url = env::var("FLARE_CORE_PUSH_SERVER_REDIS_URL")
        .ok()
        .or_else(|| {
            service
                .redis
                .as_deref()
                .and_then(|name| app.redis_profile(name))
                .map(|profile| profile.url.clone())
        })
        .unwrap_or_else(|| "redis://127.0.0.1:6379/0".to_string());
    let online_status_backend = env::var("FLARE_CORE_PUSH_SERVER_ONLINE_STATUS_BACKEND")
        .ok()
        .or_else(|| service.online_status_backend.clone())
        .unwrap_or_else(|| "redis".to_string())
        .to_ascii_lowercase();
    // 缺省值与 Push Worker 的 PUSH_WORKER_DEVICE_TOKEN_* 逐项相同：两边读的是同一份绑定。
    let device_token_redis_url = env::var("FLARE_CORE_PUSH_SERVER_DEVICE_TOKEN_REDIS_URL")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .or_else(|| app.redis_profile("push").map(|profile| profile.url.clone()))
        .unwrap_or_else(|| "redis://127.0.0.1:6379".to_string());
    let device_token_key_prefix = env::var("FLARE_CORE_PUSH_SERVER_DEVICE_TOKEN_KEY_PREFIX")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| "flare:im:push:device_tokens".to_string());
    let binding_inactive_days = env::var("FLARE_CORE_PUSH_SERVER_BINDING_INACTIVE_DAYS")
        .ok()
        .and_then(|value| value.trim().parse::<u32>().ok())
        .filter(|days| *days > 0)
        .unwrap_or(PUSH_BINDING_INACTIVE_DAYS_DEFAULT);

    (
        redis_url,
        online_status_backend,
        device_token_redis_url,
        device_token_key_prefix,
        binding_inactive_days,
    )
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
                default_tenant_id: "0".into(),
                notify: NotifyGateSettings::default(),
                trace: PushTraceConfig::default(),
            }
        }
    }
}

use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};

use flare_im_notify_rules::{Gate, GateConfig};
use serde::Deserialize;

use crate::domain::aggregate::{
    DEFAULT_ALL_MENTION_INTERVAL_MS, GateOverride, NotifyPolicy, TenantNotifyPolicy,
};
use crate::infrastructure::adapters::gate_keys_redis::{DEFAULT_DUE_SHARDS, DEFAULT_KEY_PREFIX};

/// 一个租户的覆盖。
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TenantNotifyOverride {
    /// 强制隐藏预览：不论用户怎么设置，推送一律用通用文案。
    #[serde(default)]
    pub force_hidden_preview: bool,
    /// 超过成员上限的群里，同一个会话两次全员 @所有人 波次之间的最短间隔（毫秒），缺省 10 分钟。
    #[serde(default)]
    pub all_mention_interval_ms: Option<i64>,
    #[serde(default)]
    pub gate: GateOverride,
}

/// 配置文件里的那一段。
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct NotifySection {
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
    tenants: HashMap<String, TenantNotifyOverride>,
}

/// 防打扰闸门的设置。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotifyGateSettings {
    /// 关掉时离线任务按消息逐条发出，不经过闸门（与接入闸门之前一样）。
    pub enabled: bool,
    /// 闸门状态所在的推送 Redis（`FLARE_CORE_PUSH_SERVER_GATE_REDIS_URL`，缺省 `[redis.push]`）。
    pub redis_url: String,
    pub key_prefix: String,
    /// 到期队列的分片数。各实例都轮询全部分片，分片只是把一个大有序集合拆小。
    pub due_shards: u32,
    /// 到期循环多久领取一次（毫秒）。决定尾部刷新与延迟推送最多晚多少。
    pub due_poll_interval_ms: u64,
    /// 每个分片每次最多领取多少条。
    pub due_batch: usize,
    pub tenants: HashMap<String, TenantNotifyOverride>,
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
            tenants: HashMap::new(),
        }
    }
}

impl NotifyGateSettings {
    /// 从配置目录读出这一段，叠到缺省值上。
    pub fn load(config_path: &str, redis_url: String) -> Self {
        let section = read_section(Path::new(config_path));
        Self::from_section(section, redis_url)
    }

    fn from_section(section: Option<NotifySection>, redis_url: String) -> Self {
        let defaults = Self::default();
        let Some(section) = section else {
            return Self {
                redis_url,
                ..defaults
            };
        };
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
            tenants: section.tenants,
        }
    }

    /// 各租户的提示策略。覆盖不合法的租户告警后用缺省参数，强制隐藏预览照样生效。
    pub fn policy(&self) -> NotifyPolicy {
        let tenants = self
            .tenants
            .iter()
            .map(|(tenant_id, tenant)| {
                let gate = match tenant.gate.apply(GateConfig::default()) {
                    Ok(config) => Gate::new(config),
                    Err(error) => {
                        tracing::error!(
                            tenant_id = %tenant_id,
                            error = %error,
                            "invalid gate override; the tenant uses the default gate"
                        );
                        Gate::default()
                    }
                };
                let all_mention_interval_ms = match tenant.all_mention_interval_ms {
                    None => DEFAULT_ALL_MENTION_INTERVAL_MS,
                    Some(interval_ms) if interval_ms > 0 => interval_ms,
                    Some(interval_ms) => {
                        tracing::error!(
                            tenant_id = %tenant_id,
                            interval_ms,
                            "invalid all_mention_interval_ms; the tenant uses the default"
                        );
                        DEFAULT_ALL_MENTION_INTERVAL_MS
                    }
                };
                (
                    tenant_id.clone(),
                    TenantNotifyPolicy {
                        gate,
                        force_hidden_preview: tenant.force_hidden_preview,
                        all_mention_interval_ms,
                    },
                )
            })
            .collect();
        NotifyPolicy::new(tenants)
    }
}

/// 配置目录里按合并顺序排好的文件。
fn fragment_files(dir: &Path) -> Vec<PathBuf> {
    let mut files = vec![dir.join("base.toml")];
    for sub in ["shared", "services", "overrides"] {
        let Ok(entries) = fs::read_dir(dir.join(sub)) else {
            continue;
        };
        let mut found: Vec<PathBuf> = entries
            .filter_map(|entry| entry.ok().map(|entry| entry.path()))
            .filter(|path| {
                path.extension()
                    .and_then(OsStr::to_str)
                    .is_some_and(|ext| ext.eq_ignore_ascii_case("toml"))
            })
            .collect();
        found.sort();
        files.extend(found);
    }
    files
}

fn merge(base: &mut toml::Value, overlay: toml::Value) {
    match (base, overlay) {
        (toml::Value::Table(base), toml::Value::Table(overlay)) => {
            for (key, value) in overlay {
                match base.get_mut(&key) {
                    Some(existing) => merge(existing, value),
                    None => {
                        base.insert(key, value);
                    }
                }
            }
        }
        (base, overlay) => *base = overlay,
    }
}

fn read_section(path: &Path) -> Option<NotifySection> {
    let files = if path.is_file() {
        vec![path.to_path_buf()]
    } else {
        fragment_files(path)
    };
    let mut merged: Option<toml::Value> = None;
    for file in files {
        let Ok(text) = fs::read_to_string(&file) else {
            continue;
        };
        let value: toml::Value = match toml::from_str(&text) {
            Ok(value) => value,
            Err(error) => {
                tracing::warn!(file = %file.display(), error = %error, "config fragment not readable for the notify gate");
                continue;
            }
        };
        let Some(section) = value
            .get("services")
            .and_then(|services| services.get("push_server"))
            .and_then(|service| service.get("notify"))
        else {
            continue;
        };
        match merged.as_mut() {
            Some(merged) => merge(merged, section.clone()),
            None => merged = Some(section.clone()),
        }
    }
    let merged = merged?;
    match merged.try_into::<NotifySection>() {
        Ok(section) => Some(section),
        Err(error) => {
            tracing::error!(error = %error, "invalid [services.push_server.notify]; using defaults");
            None
        }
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
    fn the_section_is_read_from_toml_with_tenant_overrides() {
        let value: toml::Value = toml::from_str(
            r#"
            [services.push_server.notify]
            due_shards = 4

            [services.push_server.notify.tenants."t-strict"]
            force_hidden_preview = true
            all_mention_interval_ms = 1800000

            [services.push_server.notify.tenants."t-strict".gate]
            vendor_cap = 10

            [services.push_server.notify.tenants."t-broken"]
            all_mention_interval_ms = 0

            [services.push_server.notify.tenants."t-broken".gate]
            vendor_cap = 0
            "#,
        )
        .unwrap();
        let section: NotifySection = value["services"]["push_server"]["notify"]
            .clone()
            .try_into()
            .unwrap();
        let settings = NotifyGateSettings::from_section(Some(section), "redis://x".into());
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

    #[test]
    fn a_missing_config_directory_means_defaults() {
        let settings = NotifyGateSettings::load("/definitely/not/a/config/dir", "redis://x".into());
        assert_eq!(
            settings,
            NotifyGateSettings {
                redis_url: "redis://x".into(),
                ..NotifyGateSettings::default()
            }
        );
    }

    #[test]
    fn later_fragments_override_earlier_ones() {
        let mut base: toml::Value = toml::from_str("a = 1\n[t]\nx = 1\ny = 2").unwrap();
        let overlay: toml::Value = toml::from_str("[t]\ny = 3\nz = 4").unwrap();
        merge(&mut base, overlay);
        assert_eq!(base["a"].as_integer(), Some(1));
        assert_eq!(base["t"]["x"].as_integer(), Some(1));
        assert_eq!(base["t"]["y"].as_integer(), Some(3));
        assert_eq!(base["t"]["z"].as_integer(), Some(4));
    }
}
