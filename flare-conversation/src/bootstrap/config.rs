//! `services.conversation`：会话服务的私有段与加载（设计 `flare-im-engineering/designs/server-configuration.md`）。

use std::collections::HashMap;
use std::net::SocketAddr;

use flare_im_core_contracts::constants::groups::CONVERSATION_READ_RECEIPT_GROUP_DEFAULT;
use flare_im_core_contracts::constants::topics::{TOPIC_CONVERSATION_ENSURE, TOPIC_MESSAGE_EVENTS};
use flare_im_core_service_kit::config::{
    self as kit, CoreProduct, PostgresInstanceConfig, ServiceMetrics,
};
use flare_im_server_runtime::config::{
    ConfigError, ConfigTree, Postgres, Problems, Redis, Registry, ResourceRef, Secret,
    ServiceSection, Validate, ValidateContext, collect,
};
use flare_im_server_runtime::mq::nats::{NatsStreamSpec, default_stream_specs};
use serde::Deserialize;
use url::Url;

use crate::domain::{ConflictResolutionPolicy, ConversationPolicy};
use crate::infrastructure::adapters::event_feed_mq::ConversationMqSettings;
use crate::infrastructure::postgres_write::PostgresConversationSettings;

/// 会话服务私有段。
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConversationSection {
    /// 缺省用服务目录的默认端口。
    #[serde(default)]
    pub listen: Option<SocketAddr>,
    #[serde(default)]
    pub metrics: Option<ServiceMetrics>,
    /// 会话元数据库（必需）。
    pub postgres: ResourceRef<Postgres>,
    /// 在线状态 Redis。
    pub redis: ResourceRef<Redis>,
    /// storage-reader 读的消息热缓存 Redis（与 `services.storage_reader.redis` 同一个资源）；
    /// 配了才在清除历史时失效被删的消息，不配表示 reader 不读缓存。
    #[serde(default)]
    pub message_cache_redis: Option<ResourceRef<Redis>>,
    #[serde(default = "default_presence_prefix")]
    pub presence_prefix: String,
    /// 大群精确未读写扩散阈值；成员数超过阈值时未读计数近似化，0 表示始终精确。
    #[serde(default = "default_precise_unread_threshold")]
    pub large_conversation_precise_unread_threshold: i32,
    #[serde(default = "default_recent_message_limit")]
    pub recent_message_limit: i32,
    #[serde(default)]
    pub default_policy: DefaultPolicySection,
    /// `product.mq.jetstream` profile 名；配了（或 mq 用 kafka）才启用已读回执与会话确保消费者。
    #[serde(default)]
    pub jetstream: Option<String>,
    /// `product.mq.kafka` profile 名，只在 `product.mq.default_backend = "kafka"` 时使用。
    #[serde(default = "default_kafka_profile")]
    pub kafka: String,
    /// 统一事件流 subject（ReadReceipt 等）。
    #[serde(default = "default_events_subject")]
    pub events_subject: String,
    /// 已读回执消费者 group（与 storage-writer 不同，避免抢消息）。
    #[serde(default = "default_consumer_group")]
    pub consumer_group: String,
    #[serde(default = "default_ensure_subject")]
    pub ensure_subject: String,
    #[serde(default = "default_ensure_group")]
    pub ensure_group: String,
    /// 外部业务系统的名册策略服务；不配时外部管理群的名册保持隐藏。
    #[serde(default)]
    pub roster_policy_endpoint: Option<Url>,
    /// 名册由 Core 之外的业务系统管理的会话业务类型。
    #[serde(default)]
    pub external_roster_business_types: Vec<String>,
    /// 部署信任的业务集成服务身份（签名 `Service` actor id）。
    #[serde(default)]
    pub trusted_integration_principals: Vec<String>,
    /// Cell 公钥：验 PurgeConversationHistory 的服务签名与管理员 Staff 上下文；不配则两者 fail closed。
    #[serde(default)]
    pub internal_ctx_public_key: Option<Secret>,
    /// Cell 公钥集（`kid` → 公钥的 JSON，或 `<kid>.pem` 目录）；配了优先于单把公钥验 Staff 上下文。
    #[serde(default)]
    pub internal_ctx_public_keys: Option<Secret>,
}

/// 会话默认策略。
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct DefaultPolicySection {
    /// exclusive | platform_exclusive | coexist | force_logout
    pub conflict_resolution: String,
    pub max_devices: i32,
    pub allow_anonymous: bool,
    pub allow_history_sync: bool,
    pub metadata: HashMap<String, String>,
}

impl Default for DefaultPolicySection {
    fn default() -> Self {
        Self {
            conflict_resolution: "coexist".into(),
            max_devices: 5,
            allow_anonymous: false,
            allow_history_sync: true,
            metadata: HashMap::new(),
        }
    }
}

fn default_presence_prefix() -> String {
    "presence:user".into()
}
fn default_precise_unread_threshold() -> i32 {
    500
}
fn default_recent_message_limit() -> i32 {
    20
}
fn default_kafka_profile() -> String {
    "message".into()
}
fn default_events_subject() -> String {
    TOPIC_MESSAGE_EVENTS.into()
}
fn default_consumer_group() -> String {
    CONVERSATION_READ_RECEIPT_GROUP_DEFAULT.into()
}
fn default_ensure_subject() -> String {
    TOPIC_CONVERSATION_ENSURE.into()
}
fn default_ensure_group() -> String {
    "conversation-ensure".into()
}

impl ServiceSection for ConversationSection {
    const KEY: &'static str = "conversation";
}

impl Validate for ConversationSection {
    fn validate(&self, _cx: &ValidateContext<'_>, out: &mut Problems) {
        if self.large_conversation_precise_unread_threshold < 0 {
            out.push(
                "large_conversation_precise_unread_threshold",
                "must be 0 or more",
            );
        }
        if self.recent_message_limit <= 0 {
            out.push("recent_message_limit", "must be positive");
        }
        if ConflictResolutionPolicy::parse_config_value(
            self.default_policy.conflict_resolution.trim(),
        )
        .is_none()
        {
            out.push(
                "default_policy.conflict_resolution",
                "expected exclusive, platform_exclusive, coexist or force_logout",
            );
        }
        if self.default_policy.max_devices <= 0 {
            out.push("default_policy.max_devices", "must be positive");
        }
        if let Some(url) = &self.roster_policy_endpoint
            && !matches!(url.scheme(), "http" | "https")
        {
            out.push(
                "roster_policy_endpoint",
                "must be an http:// or https:// URL",
            );
        }
    }
}

/// 加载好的会话服务配置。
pub struct ConversationConfig {
    pub registry: Registry,
    pub section: ConversationSection,
    pub postgres: PostgresInstanceConfig,
    pub redis_url: String,
    pub message_cache_redis_url: Option<String>,
    pub mq: ConversationMqSettings,
}

impl ConversationConfig {
    pub fn load(tree: &ConfigTree) -> Result<Self, ConfigError> {
        collect(|p| {
            let product = p.take(CoreProduct::load(tree));
            let section: ConversationSection = p.take(tree.service())?;
            let postgres = p.take(kit::postgres(tree, &section.postgres));
            let redis = p.take(kit::redis(tree, &section.redis));
            let message_cache_redis_url = match &section.message_cache_redis {
                Some(r) => Some(Some(p.take(kit::redis(tree, r))?.url)),
                None => Some(None),
            };
            let mq = p.take(mq_settings(&product?, &section))?;
            Some(Self {
                registry: tree.runtime().registry.clone(),
                postgres: postgres?,
                redis_url: redis?.url,
                message_cache_redis_url: message_cache_redis_url?,
                mq,
                section,
            })
        })
    }

    pub fn postgres_settings(&self) -> PostgresConversationSettings {
        let policy = &self.section.default_policy;
        PostgresConversationSettings {
            default_policy: ConversationPolicy {
                conflict_resolution: ConflictResolutionPolicy::parse_config_value(
                    policy.conflict_resolution.trim(),
                )
                .unwrap_or(ConflictResolutionPolicy::Coexist),
                max_devices: policy.max_devices,
                allow_anonymous: policy.allow_anonymous,
                allow_history_sync: policy.allow_history_sync,
                metadata: policy.metadata.clone(),
            },
            large_conversation_precise_unread_threshold: self
                .section
                .large_conversation_precise_unread_threshold,
        }
    }
}

const SECTION: &str = "services.conversation";

fn mq_settings(
    product: &CoreProduct,
    section: &ConversationSection,
) -> Result<ConversationMqSettings, ConfigError> {
    let jetstream_url = section
        .jetstream
        .as_deref()
        .map(|name| product.require_jetstream(&format!("{SECTION}.jetstream"), name))
        .transpose()?
        .map(|profile| profile.url.clone());
    let kafka = if product.mq_uses_kafka() {
        Some(product.require_kafka(&format!("{SECTION}.kafka"), &section.kafka)?)
    } else {
        None
    };
    let enabled = |value: &str| jetstream_url.as_ref().map(|_| value.to_string());
    Ok(ConversationMqSettings {
        mq_backend: product.mq_default_backend().to_string(),
        jetstream_events_subject: enabled(&section.events_subject),
        jetstream_group: enabled(&section.consumer_group),
        jetstream_ensure_subject: enabled(&section.ensure_subject),
        jetstream_ensure_group: enabled(&section.ensure_group),
        jetstream_url,
        jetstream_stream_specs: stream_specs(product),
        kafka_brokers: kafka.map(|k| k.brokers.clone()).unwrap_or_default(),
        kafka_client_id: kafka
            .and_then(|k| k.client_id.clone())
            .unwrap_or_else(|| "flare-im-conversation".into()),
    })
}

/// JetStream 拓扑；配置里没写就用默认流。
fn stream_specs(product: &CoreProduct) -> Vec<NatsStreamSpec> {
    let specs: Vec<_> = product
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
