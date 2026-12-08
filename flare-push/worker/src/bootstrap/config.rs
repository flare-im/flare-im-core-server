//! Push Worker 配置：私有段 `services.push_worker`（设计 flare-im-engineering/designs/server-configuration.md）。

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use flare_im_core_contracts::constants::groups::PUSH_WORKER_GROUP_DEFAULT;
use flare_im_core_contracts::constants::topics::{
    TOPIC_PUSH_DLQ, TOPIC_PUSH_OFFLINE, TOPIC_PUSH_OFFLINE_BULK, TOPIC_PUSH_OFFLINE_GROUP,
    TOPIC_PUSH_ONLINE,
};
use flare_im_core_contracts::domain::push_binding::PUSH_BINDING_INACTIVE_DAYS_DEFAULT;
use flare_im_core_contracts::service_names::SIGNALING_ONLINE;
use flare_im_core_service_kit::config::{CoreProduct, ServiceMetrics, problem};
use flare_im_core_service_kit::discovery::RegistryView;
use flare_im_core_service_kit::push_trace::PushTraceConfig;
use flare_im_server_runtime::error::{FlareError, Result};
use flare_im_server_runtime::mq::consumer::{ConsumerConfig, RetryBackoff};
use flare_im_server_runtime::mq::kafka::{KafkaConsumerConfig, KafkaProducerConfig};
use flare_im_server_runtime::mq::nats::{
    NatsConsumerConfig, NatsProducerConfig, NatsStreamSpec, default_stream_specs,
};
use flare_im_server_runtime::config::{
    ConfigError, ConfigTree, Nats, Problems, Redis, Registry, ResourceRef, Secret, ServiceSection,
    Tier, Validate, ValidateContext, collect,
};
use serde::Deserialize;

use crate::domain::aggregate::vendor_delivery::{Vendor, resolve_binding_order};
use crate::domain::aggregate::vendor_policy::{BreakerConfig, VendorLimits};

/// `services.push_worker`。后台服务，不监听 gRPC。
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PushWorkerSection {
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
    /// 在线投递消费者的消费组；三条离线通道在它后面加 `-offline`、`-offline-group`、`-offline-bulk`。
    #[serde(default = "default_consumer_group")]
    pub consumer_group: String,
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
    #[serde(default)]
    pub concurrency: ConsumerConcurrency,
    /// Online 的会话 Redis：网关租约在这里，网关路由据此跳过宕机网关上的设备；不写则不查租约。
    #[serde(default)]
    pub session_redis: Option<ResourceRef<Redis>>,
    /// 用户在线设备的进程内缓存（毫秒），0 关闭缓存；不写用缺省 5000。
    #[serde(default)]
    pub device_route_cache_ttl_ms: Option<u64>,
    /// 未配置离线推送提供者时的有界本地 parking 容量。
    #[serde(default = "default_offline_parking_capacity")]
    pub offline_parking_capacity: usize,
    /// outbox / getui / jpush / fcm / apns / mobile / disabled；不写即 disabled，`tier = production` 时必须写。
    #[serde(default)]
    pub offline_delivery_backend: Option<String>,
    /// backend = mobile 时的厂商清单，如 `"fcm,apns,getui"`。
    #[serde(default)]
    pub offline_providers: Option<String>,
    /// outbox 后端的 Redis Stream 所在的 Redis；不写则 outbox 后端拒绝启动。
    #[serde(default)]
    pub offline_outbox_redis: Option<ResourceRef<Redis>>,
    #[serde(default = "default_offline_outbox_stream")]
    pub offline_outbox_stream: String,
    /// Stream MAXLEN（~ 近似裁剪）。
    #[serde(default = "default_offline_outbox_maxlen")]
    pub offline_outbox_maxlen: usize,
    /// 设备推送绑定登记表：与 Push Proxy、Push Server 引用同一个资源与前缀。决策链也写在这里。
    pub device_tokens: ResourceRef<Redis>,
    #[serde(default = "default_device_token_key_prefix")]
    pub device_token_key_prefix: String,
    /// 多少天没活跃的绑定视为不存在：投递时跳过并删除。应与 Push Server 的同名设置一致。
    #[serde(default = "default_binding_inactive_days")]
    pub binding_inactive_days: u32,
    /// 按应用的私有凭据文件（schema flare.mobile-push-applications/v2），由 worker 自己读。
    #[serde(default)]
    pub mobile_applications_file: Option<PathBuf>,
    /// 同格式的租约快照，worker 按租约反复重读；与 `mobile_applications_file` 二选一。
    #[serde(default)]
    pub mobile_snapshot_file: Option<PathBuf>,
    #[serde(default = "default_getui_default_ttl_ms")]
    pub getui_default_ttl_ms: u64,
    #[serde(default = "default_getui_request_timeout_ms")]
    pub getui_request_timeout_ms: u64,
    /// 设备有多条推送绑定时依次尝试的厂商；没列出的厂商按缺省顺序排在后面。
    #[serde(default)]
    pub binding_order: Vec<String>,
    #[serde(default)]
    pub vendors: PushWorkerVendors,
    /// 用量上报（`push.attempts`）的 NATS；不写则不上报。
    #[serde(default)]
    pub usage: Option<ResourceRef<Nats>>,
    /// 用量预聚合窗口（秒，10..=3600），缺省 60。
    #[serde(default)]
    pub usage_window_secs: Option<u64>,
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

/// `[services.push_worker.vendors.<apns|fcm|getui|jpush>]`；没写的厂商、没写的字段用缺省值。
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PushWorkerVendors {
    #[serde(default)]
    pub apns: Option<PushVendorGovernance>,
    #[serde(default)]
    pub fcm: Option<PushVendorGovernance>,
    #[serde(default)]
    pub getui: Option<PushVendorGovernance>,
    #[serde(default)]
    pub jpush: Option<PushVendorGovernance>,
}

/// 一个厂商的并发、速率与熔断参数。缺省值见 [`VendorLimits::defaults`]。
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PushVendorGovernance {
    /// 本 worker 同时向这个厂商发出的请求上限。
    #[serde(default)]
    pub max_concurrency: Option<usize>,
    /// 每个应用凭据每秒至多发多少条。
    #[serde(default)]
    pub rate_per_sec: Option<u32>,
    /// 令牌桶容量，缺省等于 `rate_per_sec`。
    #[serde(default)]
    pub burst: Option<u32>,
    /// 滚动窗口里失败占比达到它就熔断。
    #[serde(default)]
    pub failure_ratio: Option<f64>,
    /// 滚动窗口的调用数。
    #[serde(default)]
    pub window: Option<usize>,
    /// 窗口里至少这么多次调用才下结论。
    #[serde(default)]
    pub min_calls: Option<usize>,
    /// 熔断后多久放探测请求（毫秒）。
    #[serde(default)]
    pub open_ms: Option<u64>,
    /// 半开时同时放行的探测数；这么多次成功就恢复。
    #[serde(default)]
    pub half_open_probes: Option<u32>,
}

fn default_profile() -> String {
    "push".to_string()
}
fn default_kafka_client_id() -> String {
    "flare-im-push-worker".to_string()
}
fn default_consumer_group() -> String {
    PUSH_WORKER_GROUP_DEFAULT.to_string()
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
fn default_offline_parking_capacity() -> usize {
    4096
}
fn default_offline_outbox_stream() -> String {
    "flare:im:push:offline:outbox".to_string()
}
fn default_offline_outbox_maxlen() -> usize {
    100_000
}
fn default_device_token_key_prefix() -> String {
    "flare:im:push:device_tokens".to_string()
}
fn default_binding_inactive_days() -> u32 {
    PUSH_BINDING_INACTIVE_DAYS_DEFAULT
}
fn default_getui_default_ttl_ms() -> u64 {
    7_200_000
}
fn default_getui_request_timeout_ms() -> u64 {
    5_000
}
fn default_internal_ctx_private_key() -> Secret {
    Secret::env_default("FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY")
}
fn default_internal_ctx_public_key() -> Secret {
    Secret::env_default("FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY")
}

impl ServiceSection for PushWorkerSection {
    const KEY: &'static str = "push_worker";
}

impl Validate for PushWorkerSection {
    fn validate(&self, _cx: &ValidateContext<'_>, out: &mut Problems) {
        for (key, value) in [
            ("consumer_group", &self.consumer_group),
            ("push_online_topic", &self.push_online_topic),
            ("push_offline_topic", &self.push_offline_topic),
            ("push_offline_group_topic", &self.push_offline_group_topic),
            ("push_offline_bulk_topic", &self.push_offline_bulk_topic),
            ("push_dlq_topic", &self.push_dlq_topic),
            ("offline_outbox_stream", &self.offline_outbox_stream),
            ("device_token_key_prefix", &self.device_token_key_prefix),
        ] {
            if value.trim().is_empty() {
                out.push(key, "must not be empty");
            }
        }
        let c = self.concurrency;
        for (key, value) in [
            ("concurrency.online", c.online),
            ("concurrency.offline", c.offline),
            ("concurrency.offline_group", c.offline_group),
            ("concurrency.offline_bulk", c.offline_bulk),
        ] {
            if value == 0 {
                out.push(key, "must be positive");
            }
        }
        if self.binding_inactive_days == 0 {
            out.push("binding_inactive_days", "must be positive");
        }
        if self.mobile_applications_file.is_some() && self.mobile_snapshot_file.is_some() {
            out.push(
                "mobile_applications_file",
                "choose exactly one mobile credential source (mobile_applications_file or mobile_snapshot_file)",
            );
        }
        if let Some(secs) = self.usage_window_secs
            && !(10..=3600).contains(&secs)
        {
            out.push("usage_window_secs", "must be between 10 and 3600");
        }
    }
}

#[derive(Clone)]
pub struct PushWorkerConfig {
    pub metrics: Option<ServiceMetrics>,
    pub registry: Registry,
    pub mq_backend: String,
    pub jetstream_url: String,
    pub jetstream_timeout_ms: u64,
    pub jetstream_retries: u32,
    pub jetstream_retry_backoff_ms: u64,
    pub jetstream_stream_specs: Vec<NatsStreamSpec>,
    pub kafka_brokers: Vec<String>,
    pub kafka_client_id: String,
    pub kafka_options: HashMap<String, String>,
    /// 在线投递消费者的消费组；三条离线通道的消费组在它后面加 `-offline`、`-offline-group`、
    /// `-offline-bulk`。
    pub consumer_group: String,

    pub push_online_topic: String,
    /// 离线任务的单聊通道（单聊、紧急、点名、修正）。
    pub push_offline_topic: String,
    /// 离线任务的群通道（群里的普通提示、尾部刷新）。
    pub push_offline_group_topic: String,
    /// 离线任务的批量通道（大群波次、@所有人 波次、摘要、补提示）。
    pub push_offline_bulk_topic: String,
    pub push_dlq_topic: String,
    pub consumer_concurrency: ConsumerConcurrency,

    /// flare-signaling-online（ListUserDevices）gRPC 地址：静态地址簿的 `signaling_online`，没有时本机缺省端口。
    pub online_service_endpoint: String,
    /// Online 会话 Redis（网关租约）；`None` 时不查租约。
    pub session_redis_url: Option<String>,
    pub device_route_cache_ttl: Option<Duration>,
    /// 未配置离线推送提供者时的有界本地 parking 容量。
    pub offline_parking_capacity: usize,
    /// 离线推送后端：outbox/getui/fcm/apns/mobile/disabled。生产档位必须显式配置，且不接受 outbox。
    pub offline_delivery_backend: OfflineDeliveryBackend,
    pub offline_mobile_providers: Vec<OfflineDeliveryBackend>,
    /// 离线推送 outbox Redis 地址；None 表示没配（outbox 后端拒绝启动）。
    pub offline_outbox_redis_url: Option<String>,
    /// 离线推送 outbox Stream key
    pub offline_outbox_stream: String,
    /// 离线推送 outbox Stream MAXLEN（~ 近似裁剪）
    pub offline_outbox_maxlen: usize,
    /// 设备厂商 token registry Redis 地址。
    pub device_token_redis_url: String,
    /// 设备厂商 token registry Redis key 前缀。
    pub device_token_key_prefix: String,
    /// 多少天没活跃的绑定视为不存在：投递时跳过并删除。应与 Push Server 的同名设置一致。
    pub binding_inactive_days: u32,
    /// Private per-application credentials mount, consumed only by push-worker.
    pub mobile_applications_file: Option<PathBuf>,
    /// Neutral leased configuration authority; no Platform API dependency.
    pub mobile_snapshot_file: Option<PathBuf>,
    /// 个推离线消息默认 TTL。
    pub getui_default_ttl_ms: u64,
    /// 个推 HTTP 请求超时。
    pub getui_request_timeout_ms: u64,
    /// 设备有多条推送绑定时依次尝试的厂商（`[services.push_worker] binding_order`），总是含全部厂商。
    pub binding_order: Vec<Vendor>,
    /// 各厂商的并发、速率与熔断（`[services.push_worker.vendors.<vendor>]` 叠在缺省值上）。
    pub vendor_limits: HashMap<Vendor, VendorLimits>,
    pub usage_nats_url: Option<String>,
    pub usage_window_secs: Option<u64>,
    pub trace: PushTraceConfig,
    pub event_provenance_mode: Option<String>,
    pub internal_ctx_private_key: Secret,
    pub internal_ctx_public_key: Secret,
}

impl PushWorkerConfig {
    /// 一个厂商的治理参数；没解析到的厂商用缺省值。
    pub fn vendor_limits(&self, vendor: Vendor) -> VendorLimits {
        self.vendor_limits
            .get(&vendor)
            .copied()
            .unwrap_or_else(|| VendorLimits::defaults(vendor))
    }
}

impl PushWorkerConfig {
    pub fn load(tree: &ConfigTree) -> std::result::Result<Self, ConfigError> {
        let path = |field: &str| format!("services.{}.{field}", PushWorkerSection::KEY);
        let production = tree.runtime().deployment.tier == Tier::Production;
        collect(|p| {
            let product = p.take(CoreProduct::load(tree));
            let section: PushWorkerSection = p.take(tree.service())?;
            let device_tokens = p.take(tree.resource(&section.device_tokens));
            let session_redis = match &section.session_redis {
                Some(r) => p.take(tree.resource(r)).map(Some),
                None => Some(None),
            };
            let outbox_redis = match &section.offline_outbox_redis {
                Some(r) => p.take(tree.resource(r)).map(Some),
                None => Some(None),
            };
            let usage = match &section.usage {
                Some(r) => p.take(tree.resource(r)).map(Some),
                None => Some(None),
            };
            let as_problem = |field: &str, e: FlareError| problem(path(field), e.reason());
            let backend = p.take(
                resolve_offline_delivery_backend(
                    section.offline_delivery_backend.as_deref(),
                    production,
                )
                .map_err(|e| as_problem("offline_delivery_backend", e)),
            );
            let providers = backend.and_then(|backend| {
                p.take(
                    mobile_providers(backend, section.offline_providers.as_deref())
                        .map_err(|e| as_problem("offline_providers", e)),
                )
            });
            let binding_order = p.take(
                resolve_binding_order(&section.binding_order)
                    .map_err(|e| as_problem("binding_order", e)),
            );
            let vendor_limits = p.take(
                resolve_vendor_limits(&section.vendors).map_err(|e| as_problem("vendors", e)),
            );
            let product = product?;
            let mq = p.take(mq_settings(&product, &section.jetstream, &section.kafka))?;
            let registry = tree.runtime().registry.clone();
            Some(Self {
                metrics: section.metrics,
                online_service_endpoint: registry
                    .static_endpoint(SIGNALING_ONLINE)
                    .unwrap_or_else(|_| "http://127.0.0.1:50061".to_string()),
                registry,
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
                push_online_topic: section.push_online_topic,
                push_offline_topic: section.push_offline_topic,
                push_offline_group_topic: section.push_offline_group_topic,
                push_offline_bulk_topic: section.push_offline_bulk_topic,
                push_dlq_topic: section.push_dlq_topic,
                consumer_concurrency: section.concurrency,
                session_redis_url: session_redis?.map(|r| r.url.expose().to_string()),
                device_route_cache_ttl: section
                    .device_route_cache_ttl_ms
                    .map(Duration::from_millis),
                offline_parking_capacity: section.offline_parking_capacity,
                offline_delivery_backend: backend?,
                offline_mobile_providers: providers?,
                offline_outbox_redis_url: outbox_redis?.map(|r| r.url.expose().to_string()),
                offline_outbox_stream: section.offline_outbox_stream,
                offline_outbox_maxlen: section.offline_outbox_maxlen,
                device_token_redis_url: device_tokens?.url.expose().to_string(),
                device_token_key_prefix: section.device_token_key_prefix,
                binding_inactive_days: section.binding_inactive_days,
                mobile_applications_file: section.mobile_applications_file,
                mobile_snapshot_file: section.mobile_snapshot_file,
                getui_default_ttl_ms: section.getui_default_ttl_ms,
                getui_request_timeout_ms: section.getui_request_timeout_ms,
                binding_order: binding_order?,
                vendor_limits: vendor_limits?,
                usage_nats_url: usage?.map(|n| n.url.expose().to_string()),
                usage_window_secs: section.usage_window_secs,
                trace: section.trace.sanitized(),
                event_provenance_mode: section.event_provenance_mode,
                internal_ctx_private_key: section.internal_ctx_private_key,
                internal_ctx_public_key: section.internal_ctx_public_key,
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
) -> std::result::Result<MqSettings, ConfigError> {
    let section = format!("services.{}", PushWorkerSection::KEY);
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OfflineDeliveryBackend {
    Outbox,
    Getui,
    Jpush,
    Fcm,
    Apns,
    Mobile,
    Disabled,
}

impl OfflineDeliveryBackend {
    fn parse(value: &str) -> Result<Self> {
        Ok(match value.trim().to_ascii_lowercase().as_str() {
            "outbox" => Self::Outbox,
            "getui" => Self::Getui,
            "jpush" => Self::Jpush,
            "fcm" | "firebase" => Self::Fcm,
            "apns" | "apple" => Self::Apns,
            "mobile" => Self::Mobile,
            "disabled" | "off" | "none" => Self::Disabled,
            _ => {
                return Err(FlareError::system(
                    "unsupported offline delivery backend: use outbox, getui, jpush, fcm, apns, mobile or disabled",
                ));
            }
        })
    }

    /// 后端的主名（`parse` 接受的第一个写法），用在启动日志里。
    pub fn name(self) -> &'static str {
        match self {
            Self::Outbox => "outbox",
            Self::Getui => "getui",
            Self::Jpush => "jpush",
            Self::Fcm => "fcm",
            Self::Apns => "apns",
            Self::Mobile => "mobile",
            Self::Disabled => "disabled",
        }
    }

    /// 投递后端启动时打的那一行。部署冒烟（flarectl smoke）按这行认出 worker 在用哪个后端，
    /// 改措辞要同步那边；关闭时另有一行说明离线推送是关着的。
    pub fn enabled_line(self) -> String {
        format!("offline push {} backend enabled", self.name())
    }
}

/// `[services.push_worker.vendors.<apns|fcm|getui|jpush>]` 叠到各厂商的缺省值上。取值越界是配置错误，
/// 启动即失败，不悄悄改成别的值。
fn resolve_vendor_limits(section: &PushWorkerVendors) -> Result<HashMap<Vendor, VendorLimits>> {
    Vendor::ALL
        .into_iter()
        .map(|vendor| {
            let configured = match vendor {
                Vendor::Apns => section.apns.as_ref(),
                Vendor::Fcm => section.fcm.as_ref(),
                Vendor::Getui => section.getui.as_ref(),
                Vendor::Jpush => section.jpush.as_ref(),
            };
            Ok((vendor, configured_vendor_limits(vendor, configured)?))
        })
        .collect()
}

fn configured_vendor_limits(
    vendor: Vendor,
    configured: Option<&PushVendorGovernance>,
) -> Result<VendorLimits> {
    let defaults = VendorLimits::defaults(vendor);
    let Some(configured) = configured else {
        return Ok(defaults);
    };
    let rate_per_sec = configured.rate_per_sec.unwrap_or(defaults.rate_per_sec);
    let window = configured.window.unwrap_or(defaults.breaker.window);
    let limits = VendorLimits {
        max_concurrency: configured
            .max_concurrency
            .unwrap_or(defaults.max_concurrency),
        rate_per_sec,
        // 没写容量时与速率相同：一秒的量可以一次用掉。
        burst: configured.burst.unwrap_or(rate_per_sec),
        breaker: BreakerConfig {
            failure_ratio: configured
                .failure_ratio
                .unwrap_or(defaults.breaker.failure_ratio),
            window,
            // 窗口改小时，缺省的最少调用数随窗口收小。
            min_calls: configured
                .min_calls
                .unwrap_or(defaults.breaker.min_calls.min(window)),
            open_for: configured
                .open_ms
                .map_or(defaults.breaker.open_for, Duration::from_millis),
            half_open_probes: configured
                .half_open_probes
                .unwrap_or(defaults.breaker.half_open_probes),
        },
    };
    let breaker = &limits.breaker;
    let valid = limits.max_concurrency >= 1
        && limits.rate_per_sec >= 1
        && limits.burst >= 1
        && breaker.failure_ratio.is_finite()
        && breaker.failure_ratio > 0.0
        && breaker.failure_ratio <= 1.0
        && breaker.window >= 1
        && (1..=breaker.window).contains(&breaker.min_calls)
        && !breaker.open_for.is_zero()
        && breaker.half_open_probes >= 1;
    if !valid {
        return Err(FlareError::system(format!(
            "[services.push_worker.vendors.{}] has a value out of range: max_concurrency, rate_per_sec, burst, window, open_ms and half_open_probes must be at least 1, failure_ratio in (0, 1], min_calls between 1 and window",
            vendor.as_str()
        )));
    }
    Ok(limits)
}

/// 解析离线投递后端。没配置时缺省为 `disabled`：不选后端就不投递，也不冒充投递。
///
/// 生产环境另有规则，都在连 MQ 之前生效：
/// - 没配置就拒绝启动。缺省的 `disabled` 会把每条离线任务送进死信，进程照常运行、没有任何报错，
///   漏配一个变量不该变成「用户离线就收不到提示」。
/// - 显式写 `disabled` 可以启动：没有移动端的部署仍然需要 worker 做在线推送，这是有意的选择。
/// - `outbox` 只落库不投递，生产上没有人消费它，照旧拒绝。
fn resolve_offline_delivery_backend(
    raw: Option<&str>,
    production: bool,
) -> Result<OfflineDeliveryBackend> {
    let Some(raw) = raw else {
        if production {
            return Err(FlareError::system(
                "deployment.tier = production requires offline_delivery_backend to be set: choose fcm, apns, getui, jpush or mobile, or set it to disabled to run without offline push",
            ));
        }
        return Ok(OfflineDeliveryBackend::Disabled);
    };
    let backend = OfflineDeliveryBackend::parse(raw)?;
    if production && backend == OfflineDeliveryBackend::Outbox {
        return Err(FlareError::system(
            "deployment.tier = production forbids the offline outbox backend: it stores tasks and delivers nothing; set offline_delivery_backend to fcm, apns, getui, jpush or mobile, or to disabled to run without offline push",
        ));
    }
    Ok(backend)
}

fn mobile_providers(
    backend: OfflineDeliveryBackend,
    raw: Option<&str>,
) -> Result<Vec<OfflineDeliveryBackend>> {
    if backend != OfflineDeliveryBackend::Mobile {
        if raw.is_some() {
            return Err(FlareError::system(
                "offline_providers requires the mobile backend",
            ));
        }
        return Ok(Vec::new());
    }
    let raw = raw.ok_or_else(|| {
        FlareError::system("the mobile backend requires explicit offline_providers")
    })?;
    let mut providers = Vec::new();
    for name in raw.split(',') {
        let provider = OfflineDeliveryBackend::parse(name)?;
        if !matches!(
            provider,
            OfflineDeliveryBackend::Fcm
                | OfflineDeliveryBackend::Apns
                | OfflineDeliveryBackend::Getui
                | OfflineDeliveryBackend::Jpush
        ) || providers.contains(&provider)
        {
            return Err(FlareError::system(
                "offline_providers must be unique fcm/apns/getui/jpush entries",
            ));
        }
        providers.push(provider);
    }
    Ok(providers)
}

impl NatsConsumerConfig for PushWorkerConfig {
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

impl NatsProducerConfig for PushWorkerConfig {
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

impl KafkaProducerConfig for PushWorkerConfig {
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

impl KafkaConsumerConfig for PushWorkerConfig {
    fn kafka_consumer_group(&self) -> &str {
        &self.consumer_group
    }
}

// ---- 推送任务的消费者通道 ----
// 推送任务的四个消费者：在线投递，与离线任务的三条优先级通道（单聊、群、批量）。
//
// 一个主题一个消费者，各有自己的消费组与并发：批量通道（大群波次、@所有人、摘要、补提示）
// 积压时，单聊通道与在线投递照常推进。消费组不同，在 JetStream 上就是不同的 durable；启动时
// 清理陈旧 durable 只清同一个消费组的，四个消费者互不误删。

/// 每个消费者同时处理多少条。四个主题各一个消费者：批量通道积压时，单聊与在线投递照常。
/// 配置在 `[services.push_worker.concurrency]`，没写的字段用缺省值。
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ConsumerConcurrency {
    pub online: usize,
    /// 单聊、紧急、点名与修正。
    pub offline: usize,
    /// 群里的普通提示与尾部刷新。
    pub offline_group: usize,
    /// 大群波次、@所有人 波次、摘要与补提示。
    pub offline_bulk: usize,
}

impl Default for ConsumerConcurrency {
    /// 单聊通道拿得最多：批量通道再忙，也只占它自己那一份。
    fn default() -> Self {
        Self {
            online: 128,
            offline: 64,
            offline_group: 32,
            offline_bulk: 16,
        }
    }
}

/// 四个消费者各自的主题。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaneTopics {
    pub online: String,
    pub offline: String,
    pub offline_group: String,
    pub offline_bulk: String,
}

/// 消费的是在线任务还是离线任务。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LaneKind {
    Online,
    Offline,
}

/// 一个消费者的形状。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaneSpec {
    /// 任务名前缀，也用在日志里。
    pub name: &'static str,
    pub kind: LaneKind,
    pub topic: String,
    pub group: String,
    pub concurrency: usize,
    /// 新建的 durable 从此刻之后开始投递，不重放流里的历史。
    pub deliver_from_new: bool,
}

/// 四个消费者。在线投递沿用配置的消费组；离线三条通道在它后面加后缀。
///
/// 在线投递只管此刻：它的订阅从「在线加离线」收窄成只有在线之后，durable 是新建的，从此刻开始
/// 投递，不把流里已经过时的在线任务再推一遍（客户端连上后自己同步）。离线通道的新 durable 从头
/// 投递：没送到的提示要送，已经送过的有回执去重，过期的直接确认。
pub fn lane_specs(
    consumer_group: &str,
    topics: &LaneTopics,
    concurrency: ConsumerConcurrency,
) -> Vec<LaneSpec> {
    let base = consumer_group.trim();
    vec![
        LaneSpec {
            name: "push-online",
            kind: LaneKind::Online,
            topic: topics.online.clone(),
            group: base.to_string(),
            concurrency: concurrency.online,
            deliver_from_new: true,
        },
        LaneSpec {
            name: "push-offline",
            kind: LaneKind::Offline,
            topic: topics.offline.clone(),
            group: format!("{base}-offline"),
            concurrency: concurrency.offline,
            deliver_from_new: false,
        },
        LaneSpec {
            name: "push-offline-group",
            kind: LaneKind::Offline,
            topic: topics.offline_group.clone(),
            group: format!("{base}-offline-group"),
            concurrency: concurrency.offline_group,
            deliver_from_new: false,
        },
        LaneSpec {
            name: "push-offline-bulk",
            kind: LaneKind::Offline,
            topic: topics.offline_bulk.clone(),
            group: format!("{base}-offline-bulk"),
            concurrency: concurrency.offline_bulk,
            deliver_from_new: false,
        },
    ]
}

/// 一个消费者的 broker 设置：服务配置原样带过来，只换消费组与新建 durable 的起点。
pub struct LaneBrokerSettings<C> {
    inner: Arc<C>,
    group: String,
    deliver_from_new: bool,
}

impl<C> LaneBrokerSettings<C> {
    pub fn new(inner: Arc<C>, spec: &LaneSpec) -> Self {
        Self {
            inner,
            group: spec.group.clone(),
            deliver_from_new: spec.deliver_from_new,
        }
    }
}

impl<C: NatsConsumerConfig> NatsConsumerConfig for LaneBrokerSettings<C> {
    fn nats_url(&self) -> &str {
        NatsConsumerConfig::nats_url(self.inner.as_ref())
    }
    fn consumer_group(&self) -> &str {
        &self.group
    }
    fn enable_manual_ack(&self) -> bool {
        self.inner.enable_manual_ack()
    }
    fn batch_size(&self) -> usize {
        self.inner.batch_size()
    }
    fn batch_timeout_ms(&self) -> u64 {
        self.inner.batch_timeout_ms()
    }
    fn ack_wait_secs(&self) -> u64 {
        self.inner.ack_wait_secs()
    }
    fn max_deliver(&self) -> i64 {
        self.inner.max_deliver()
    }
    fn max_ack_pending(&self) -> i64 {
        self.inner.max_ack_pending()
    }
    fn enable_durable(&self) -> bool {
        self.inner.enable_durable()
    }
    fn deliver_from_new(&self) -> bool {
        self.deliver_from_new
    }
    fn stream_specs(&self) -> Vec<NatsStreamSpec> {
        NatsConsumerConfig::stream_specs(self.inner.as_ref())
    }
}

impl<C: NatsProducerConfig> NatsProducerConfig for LaneBrokerSettings<C> {
    fn nats_url(&self) -> &str {
        NatsProducerConfig::nats_url(self.inner.as_ref())
    }
    fn timeout_ms(&self) -> u64 {
        self.inner.timeout_ms()
    }
    fn retries(&self) -> u32 {
        self.inner.retries()
    }
    fn retry_backoff_ms(&self) -> u64 {
        self.inner.retry_backoff_ms()
    }
    fn stream_specs(&self) -> Vec<NatsStreamSpec> {
        NatsProducerConfig::stream_specs(self.inner.as_ref())
    }
}

impl<C: KafkaProducerConfig> KafkaProducerConfig for LaneBrokerSettings<C> {
    fn kafka_brokers(&self) -> Vec<String> {
        self.inner.kafka_brokers()
    }
    fn kafka_client_id(&self) -> &str {
        self.inner.kafka_client_id()
    }
    fn kafka_acks(&self) -> &str {
        self.inner.kafka_acks()
    }
    fn kafka_compression(&self) -> &str {
        self.inner.kafka_compression()
    }
    fn kafka_linger_ms(&self) -> u64 {
        self.inner.kafka_linger_ms()
    }
    fn kafka_batch_size_bytes(&self) -> usize {
        self.inner.kafka_batch_size_bytes()
    }
    fn kafka_message_timeout_ms(&self) -> u64 {
        self.inner.kafka_message_timeout_ms()
    }
    fn kafka_request_timeout_ms(&self) -> u64 {
        self.inner.kafka_request_timeout_ms()
    }
    fn kafka_enable_idempotence(&self) -> bool {
        self.inner.kafka_enable_idempotence()
    }
    fn kafka_max_in_flight_requests_per_connection(&self) -> u32 {
        self.inner.kafka_max_in_flight_requests_per_connection()
    }
    fn kafka_options(&self) -> HashMap<String, String> {
        self.inner.kafka_options()
    }
}

impl<C: KafkaConsumerConfig> KafkaConsumerConfig for LaneBrokerSettings<C> {
    fn kafka_consumer_group(&self) -> &str {
        &self.group
    }
    fn kafka_enable_auto_commit(&self) -> bool {
        self.inner.kafka_enable_auto_commit()
    }
    fn kafka_auto_offset_reset(&self) -> &str {
        self.inner.kafka_auto_offset_reset()
    }
}

/// 推送消费者的重试次数上限（四个消费者共用，各自只改并发）。
///
/// handler 遇到暂时性失败（Access Gateway 停机或重启、网关过载、离线推送后端暂时不可用）
/// 返回 Nack，交给 JetStream 按 [`push_delivery_retry_backoff`] 延迟重投：12 次重试的等待合计
/// 135 s，之后仍失败才进 `flare.im.dlq.push-delivery`。不设退避时 NAK 立即重投，连接被拒在
/// 毫秒内返回，默认的 3 次重试会在同一瞬间用完，停机或重启窗口里的推送照样进 DLQ（W6-S2 F4）。
///
/// 首投加全部重试不得超过 JetStream 的最大投递次数，否则 broker 先停止投递，消息既不送达
/// 也不进 DLQ；见 `retry_policy_tests` 的门禁。
pub const PUSH_DELIVERY_MAX_RETRIES: u32 = 12;

/// 推送重投的退避：1 s 起翻倍，封顶 15 s。网关恢复后，处于退避中的推送最迟 15 s 内重投。
pub fn push_delivery_retry_backoff() -> RetryBackoff {
    RetryBackoff::new(Duration::from_secs(1), Duration::from_secs(15))
}

/// 推送消费者的共同配置；每个消费者再按自己的并发设置覆盖 `concurrency`。
pub fn push_consumer_config(batch_size: usize, batch_timeout_ms: u64) -> ConsumerConfig {
    ConsumerConfig::default()
        .with_concurrency(128)
        .with_batch_size(batch_size)
        .with_batch_timeout_ms(batch_timeout_ms)
        .with_ordered(true)
        .with_max_retries(PUSH_DELIVERY_MAX_RETRIES)
        .with_retry_backoff(push_delivery_retry_backoff())
}

#[cfg(test)]
#[path = "lanes_tests.rs"]
mod lanes_tests;

#[cfg(test)]
mod tests {
    use super::{
        OfflineDeliveryBackend, PushVendorGovernance, PushWorkerVendors, mobile_providers,
        resolve_offline_delivery_backend, resolve_vendor_limits,
    };
    use crate::domain::aggregate::vendor_delivery::Vendor;
    use crate::domain::aggregate::vendor_policy::VendorLimits;

    /// 没写的厂商与字段用缺省值；容量缺省跟速率走，最少调用数随窗口收小；越界的值拒绝启动。
    #[test]
    fn vendor_governance_overrides_layer_on_the_defaults() {
        let defaults = resolve_vendor_limits(&PushWorkerVendors::default()).unwrap();
        for vendor in Vendor::ALL {
            assert_eq!(defaults[&vendor], VendorLimits::defaults(vendor));
        }
        let section = PushWorkerVendors {
            getui: Some(PushVendorGovernance {
                rate_per_sec: Some(50),
                window: Some(4),
                open_ms: Some(5_000),
                ..Default::default()
            }),
            ..Default::default()
        };
        let limits = resolve_vendor_limits(&section).unwrap();
        let getui = limits[&Vendor::Getui];
        assert_eq!((getui.rate_per_sec, getui.burst), (50, 50));
        assert_eq!(getui.max_concurrency, 64);
        assert_eq!((getui.breaker.window, getui.breaker.min_calls), (4, 4));
        assert_eq!(getui.breaker.open_for, std::time::Duration::from_secs(5));
        assert_eq!(limits[&Vendor::Apns], VendorLimits::defaults(Vendor::Apns));

        for bad in [
            PushVendorGovernance {
                failure_ratio: Some(1.5),
                ..Default::default()
            },
            PushVendorGovernance {
                max_concurrency: Some(0),
                ..Default::default()
            },
            PushVendorGovernance {
                window: Some(5),
                min_calls: Some(6),
                ..Default::default()
            },
        ] {
            let section = PushWorkerVendors {
                fcm: Some(bad),
                ..Default::default()
            };
            let error = resolve_vendor_limits(&section).unwrap_err();
            assert!(error.to_string().contains("vendors.fcm"), "{error}");
        }
    }

    #[test]
    fn offline_delivery_backend_is_explicit() {
        assert_eq!(
            mobile_providers(OfflineDeliveryBackend::Mobile, Some("fcm,apns")).unwrap(),
            vec![OfflineDeliveryBackend::Fcm, OfflineDeliveryBackend::Apns]
        );
        for raw in [
            None,
            Some(""),
            Some("fcm,fcm"),
            Some("outbox"),
            Some("mobile"),
            Some("getui,"),
        ] {
            assert!(mobile_providers(OfflineDeliveryBackend::Mobile, raw).is_err());
        }
        assert!(mobile_providers(OfflineDeliveryBackend::Fcm, Some("apns")).is_err());
        assert_eq!(
            OfflineDeliveryBackend::parse("getui").unwrap(),
            OfflineDeliveryBackend::Getui
        );
        assert_eq!(
            OfflineDeliveryBackend::parse("off").unwrap(),
            OfflineDeliveryBackend::Disabled
        );
    }

    /// 生产上漏配后端不能悄悄落回缺省的 `disabled`：那样进程照常运行，
    /// 每条离线任务却都进了死信。`outbox` 只落库不投递，同样拒绝。
    #[test]
    fn production_never_silently_parks_offline_notifications() {
        for raw in [None, Some("outbox")] {
            let error = resolve_offline_delivery_backend(raw, true)
                .expect_err("production needs an explicit, delivering backend");
            // 报错要让运维知道改哪个字段。
            assert!(error.to_string().contains("offline_delivery_backend"));
        }
        for (raw, backend) in [
            ("fcm", OfflineDeliveryBackend::Fcm),
            ("apns", OfflineDeliveryBackend::Apns),
            ("getui", OfflineDeliveryBackend::Getui),
            ("jpush", OfflineDeliveryBackend::Jpush),
            ("mobile", OfflineDeliveryBackend::Mobile),
        ] {
            assert_eq!(
                resolve_offline_delivery_backend(Some(raw), true).unwrap(),
                backend
            );
        }
        assert!(OfflineDeliveryBackend::parse("typo").is_err());
    }

    /// 显式写 `disabled` 是有意的选择：没有移动端的部署仍然要靠 worker 做在线推送，
    /// 生产上必须能启动。与「没配置」的区别只在于有人确实做了这个决定。
    #[test]
    fn an_explicit_disabled_backend_starts_in_production() {
        for raw in ["disabled", "off", "none", " Disabled "] {
            assert_eq!(
                resolve_offline_delivery_backend(Some(raw), true).unwrap(),
                OfflineDeliveryBackend::Disabled
            );
        }
        assert!(resolve_offline_delivery_backend(None, true).is_err());
    }

    /// 其他档位保持原有行为：没配置就是 `disabled`，开发栈也可以用 `outbox`。
    #[test]
    fn outside_production_an_unset_backend_defaults_to_disabled() {
        assert_eq!(
            resolve_offline_delivery_backend(None, false).unwrap(),
            OfflineDeliveryBackend::Disabled
        );
        assert_eq!(
            resolve_offline_delivery_backend(Some("disabled"), false).unwrap(),
            OfflineDeliveryBackend::Disabled
        );
        assert_eq!(
            resolve_offline_delivery_backend(Some("outbox"), false).unwrap(),
            OfflineDeliveryBackend::Outbox
        );
        // 写错的后端名在任何档位都是配置错误，不会被当成「没配置」而落回缺省。
        for production in [false, true] {
            assert!(resolve_offline_delivery_backend(Some("typo"), production).is_err());
        }
    }

    /// 每个后端的主名都能被 `parse` 认回来，启动行按固定格式带上它。
    #[test]
    fn every_backend_names_itself_in_its_startup_line() {
        for (backend, line) in [
            (
                OfflineDeliveryBackend::Outbox,
                "offline push outbox backend enabled",
            ),
            (
                OfflineDeliveryBackend::Getui,
                "offline push getui backend enabled",
            ),
            (
                OfflineDeliveryBackend::Fcm,
                "offline push fcm backend enabled",
            ),
            (
                OfflineDeliveryBackend::Apns,
                "offline push apns backend enabled",
            ),
            (
                OfflineDeliveryBackend::Mobile,
                "offline push mobile backend enabled",
            ),
        ] {
            assert_eq!(
                OfflineDeliveryBackend::parse(backend.name()).unwrap(),
                backend
            );
            assert_eq!(backend.enabled_line(), line);
        }
        assert_eq!(
            OfflineDeliveryBackend::parse(OfflineDeliveryBackend::Disabled.name()).unwrap(),
            OfflineDeliveryBackend::Disabled
        );
    }
}
