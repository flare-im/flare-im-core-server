//! Core 的服务目录与 `product` 段（设计 `docs/design/server-config-loading.md` §2.1、§3.3）。
//!
//! 运行时段与资源类型在 `flare-im-server-runtime-config`；这里只放 Core 产品自己的东西：
//! 服务目录 [`PRODUCT`]、`product.mq`（JetStream / Kafka 拓扑）以及把资源规格解析成连接参数的小工具。

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;

use flare_im_server_runtime_config::{
    ConfigError, ConfigTree, Kafka, Nats, Postgres, Problems, Product, Redis, ResourceRef,
    ServiceEntry, Validate, ValidateContext, collect,
};
use serde::Deserialize;

use super::types::{
    JetStreamClusterConfig, JetStreamTopologySpec, KafkaClusterConfig, PostgresInstanceConfig,
    RedisPoolConfig,
};

const fn entry(key: &'static str, discovery_name: &'static str, default_port: u16) -> ServiceEntry {
    ServiceEntry {
        key,
        discovery_name,
        default_port,
    }
}

/// Core 服务目录：段键、发现名、默认端口只在这里写。端口 0 的是不监听 gRPC 的后台服务。
pub static PRODUCT: Product = Product {
    name: "core",
    env_prefix: "FLARE_CORE",
    services: &[
        entry("api_gateway", "flare-api-gateway", 50050),
        entry("admin_gateway", "flare-admin-gateway", 50051),
        entry("signaling_gateway", "flare-signaling-gateway", 60060),
        entry("signaling_online", "flare-signaling-online", 50061),
        entry("signaling_route", "flare-signaling-route", 50062),
        entry("push_proxy", "flare-push-proxy", 50091),
        entry("push_server", "flare-push-server", 0),
        entry("push_worker", "flare-push-worker", 0),
        entry("storage_writer", "flare-storage-writer", 0),
        entry("storage_reader", "flare-storage-reader", 60083),
        entry("conversation", "flare-conversation", 50090),
        entry("sync_orchestrator", "flare-sync-orchestrator", 60084),
        entry("message_ingest", "flare-message-ingest", 50182),
        entry("orchestrator", "flare-orchestrator", 50181),
        entry("capability", "flare-capability", 50110),
        entry("media", "flare-media", 60081),
    ],
};

/// 交给共享运行时（`KeySet::from_env`、发现调优、ops）的变量前缀；这些入口在 M5 改吃类型化配置后删除。
pub const CORE_ENV: crate::EnvPrefix = crate::EnvPrefix::new("FLARE_CORE");

/// 按发现名找服务目录条目。
pub fn catalog_entry(discovery_name: &str) -> Option<&'static ServiceEntry> {
    PRODUCT
        .services
        .iter()
        .find(|s| s.discovery_name == discovery_name)
}

/// MQ 后端。生产运行时二选一，不做同链路双写。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MqBackend {
    #[default]
    Nats,
    Kafka,
}

impl MqBackend {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Nats => "nats",
            Self::Kafka => "kafka",
        }
    }
}

/// `product.mq.jetstream.<profile>`：连接参数 + 本 profile 拥有的 stream。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JetStreamProfile {
    /// `resources.nats.<name>`。
    pub nats: ResourceRef<Nats>,
    #[serde(default)]
    pub client_id: Option<String>,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    #[serde(default)]
    pub retries: Option<u32>,
    #[serde(default)]
    pub retry_backoff_ms: Option<u64>,
    /// 不写 stream_name 的是只连接、不拥有 stream 的 profile。
    #[serde(default)]
    pub stream_name: Option<String>,
    #[serde(default)]
    pub subjects: Vec<String>,
    #[serde(default = "default_max_age_secs")]
    pub max_age_secs: u64,
    #[serde(default = "default_duplicate_window_secs")]
    pub duplicate_window_secs: u64,
    #[serde(default = "default_max_bytes")]
    pub max_bytes: u64,
    #[serde(default = "default_num_replicas")]
    pub num_replicas: u64,
}

// 与 flare-im-server-runtime 的 NatsStreamSpec::new 一致；base.toml 显式写全四项。
fn default_max_age_secs() -> u64 {
    7 * 24 * 3600
}
fn default_duplicate_window_secs() -> u64 {
    600
}
fn default_max_bytes() -> u64 {
    1024 * 1024 * 1024
}
fn default_num_replicas() -> u64 {
    1
}

/// `product.mq.kafka.<profile>`：生产者 / 主题参数。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KafkaProfile {
    /// `resources.kafka.<name>`。
    pub kafka: ResourceRef<Kafka>,
    #[serde(default)]
    pub client_id: Option<String>,
    #[serde(default)]
    pub acks: Option<String>,
    #[serde(default)]
    pub compression: Option<String>,
    #[serde(default)]
    pub linger_ms: Option<u64>,
    #[serde(default)]
    pub batch_size_bytes: Option<usize>,
    #[serde(default)]
    pub message_timeout_ms: Option<u64>,
    #[serde(default)]
    pub request_timeout_ms: Option<u64>,
    #[serde(default)]
    pub enable_idempotence: Option<bool>,
    #[serde(default)]
    pub max_in_flight_requests_per_connection: Option<u32>,
    #[serde(default)]
    pub replication_factor: Option<i16>,
    #[serde(default)]
    pub min_insync_replicas: Option<i16>,
    #[serde(default)]
    pub partitions: Option<i32>,
    #[serde(default)]
    pub retention_ms: Option<i64>,
    #[serde(default)]
    pub options: HashMap<String, String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MqSection {
    #[serde(default)]
    pub default_backend: MqBackend,
    #[serde(default)]
    pub jetstream: BTreeMap<String, JetStreamProfile>,
    #[serde(default)]
    pub kafka: BTreeMap<String, KafkaProfile>,
}

/// `product.metrics`：进程级指标策略。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProductMetrics {
    /// 是否把真实应用写进 `app_id` 标签：私有化默认开，云部署关闭（标签统一为 `_all`）。
    #[serde(default = "default_app_labels")]
    pub app_labels: bool,
}

impl Default for ProductMetrics {
    fn default() -> Self {
        Self {
            app_labels: default_app_labels(),
        }
    }
}

fn default_app_labels() -> bool {
    true
}

/// `product` 段。
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CoreProductSection {
    #[serde(default)]
    pub mq: MqSection,
    #[serde(default)]
    pub metrics: ProductMetrics,
}

impl Validate for CoreProductSection {
    fn validate(&self, _cx: &ValidateContext<'_>, out: &mut Problems) {
        let mut owners: BTreeMap<&str, &str> = BTreeMap::new();
        for (name, p) in &self.mq.jetstream {
            let path = format!("mq.jetstream.{name}");
            let Some(stream) = p.stream_name.as_deref().map(str::trim) else {
                if !p.subjects.is_empty() {
                    out.push(&path, "subjects need a stream_name");
                }
                continue;
            };
            if stream.is_empty() {
                out.push(format!("{path}.stream_name"), "must not be empty");
            }
            if p.subjects.is_empty() || p.subjects.iter().any(|s| s.trim().is_empty()) {
                out.push(
                    format!("{path}.subjects"),
                    "must contain non-empty subjects",
                );
            }
            for (key, value) in [
                ("max_age_secs", p.max_age_secs),
                ("duplicate_window_secs", p.duplicate_window_secs),
                ("max_bytes", p.max_bytes),
            ] {
                if value == 0 {
                    out.push(format!("{path}.{key}"), "must be positive");
                }
            }
            if i64::try_from(p.max_bytes).is_err() {
                out.push(format!("{path}.max_bytes"), "exceeds i64::MAX");
            }
            if !(1..=5).contains(&p.num_replicas) {
                out.push(format!("{path}.num_replicas"), "must be between 1 and 5");
            }
            if let Some(other) = owners.insert(stream, name) {
                out.push(
                    format!("{path}.stream_name"),
                    format!("stream {stream} is also declared by mq.jetstream.{other}"),
                );
            }
        }
    }
}

/// 解析好的 `product` 段：连接参数里的密钥已取值。服务的 `<Svc>Config` 持有它。
#[derive(Debug, Clone)]
pub struct CoreProduct {
    pub mq_backend: MqBackend,
    jetstream: BTreeMap<String, JetStreamClusterConfig>,
    kafka: BTreeMap<String, KafkaClusterConfig>,
    topology: Vec<JetStreamTopologySpec>,
}

impl CoreProduct {
    /// 同时按 `product.metrics.app_labels` 设置进程级指标标签策略。
    pub fn load(tree: &ConfigTree) -> Result<Self, ConfigError> {
        let section: CoreProductSection = tree.product()?;
        crate::metrics::set_app_labels(section.metrics.app_labels);
        collect(|p| {
            let mut jetstream = BTreeMap::new();
            let mut topology = Vec::new();
            for (name, profile) in &section.mq.jetstream {
                let Some(nats) = p.take(tree.resource(&profile.nats)) else {
                    continue;
                };
                if let Some(stream) = &profile.stream_name {
                    topology.push(JetStreamTopologySpec {
                        stream_name: stream.trim().to_string(),
                        subjects: profile.subjects.clone(),
                        max_age: Duration::from_secs(profile.max_age_secs),
                        duplicate_window: Duration::from_secs(profile.duplicate_window_secs),
                        num_replicas: profile.num_replicas as usize,
                        max_bytes: profile.max_bytes as i64,
                    });
                }
                jetstream.insert(
                    name.clone(),
                    JetStreamClusterConfig {
                        url: nats.url.expose().to_string(),
                        client_id: profile.client_id.clone(),
                        timeout_ms: profile.timeout_ms,
                        retries: profile.retries,
                        retry_backoff_ms: profile.retry_backoff_ms,
                        stream_name: profile.stream_name.clone(),
                        subjects: profile.subjects.clone(),
                        options: HashMap::new(),
                    },
                );
            }
            topology.sort_by(|a, b| a.stream_name.cmp(&b.stream_name));
            let mut kafka = BTreeMap::new();
            for (name, k) in &section.mq.kafka {
                let Some(brokers) = p.take(tree.resource(&k.kafka)) else {
                    continue;
                };
                kafka.insert(
                    name.clone(),
                    KafkaClusterConfig {
                        brokers: brokers.brokers,
                        client_id: k.client_id.clone(),
                        acks: k.acks.clone(),
                        compression: k.compression.clone(),
                        linger_ms: k.linger_ms,
                        batch_size_bytes: k.batch_size_bytes,
                        message_timeout_ms: k.message_timeout_ms,
                        request_timeout_ms: k.request_timeout_ms,
                        enable_idempotence: k.enable_idempotence,
                        max_in_flight_requests_per_connection: k
                            .max_in_flight_requests_per_connection,
                        replication_factor: k.replication_factor,
                        min_insync_replicas: k.min_insync_replicas,
                        partitions: k.partitions,
                        retention_ms: k.retention_ms,
                        options: k.options.clone(),
                    },
                );
            }
            Some(Self {
                mq_backend: section.mq.default_backend,
                jetstream,
                kafka,
                topology,
            })
        })
    }

    pub fn mq_default_backend(&self) -> &'static str {
        self.mq_backend.as_str()
    }

    pub fn mq_uses_kafka(&self) -> bool {
        self.mq_backend == MqBackend::Kafka
    }

    pub fn mq_uses_nats(&self) -> bool {
        self.mq_backend == MqBackend::Nats
    }

    pub fn jetstream_profile(&self, name: &str) -> Option<&JetStreamClusterConfig> {
        self.jetstream.get(name)
    }

    pub fn kafka_profile(&self, name: &str) -> Option<&KafkaClusterConfig> {
        self.kafka.get(name)
    }

    /// 全部 profile 拥有的 stream，按名字排序；已在加载时检查过。
    pub fn jetstream_topology(&self) -> &[JetStreamTopologySpec] {
        &self.topology
    }

    /// 服务私有段引用的 profile 名必须存在；`path` 是私有段里的字段路径。
    pub fn require_jetstream(
        &self,
        path: &str,
        name: &str,
    ) -> Result<&JetStreamClusterConfig, ConfigError> {
        self.jetstream_profile(name).ok_or_else(|| {
            problem(
                path,
                format!("unknown product.mq.jetstream profile `{name}`"),
            )
        })
    }

    pub fn require_kafka(
        &self,
        path: &str,
        name: &str,
    ) -> Result<&KafkaClusterConfig, ConfigError> {
        self.kafka_profile(name)
            .ok_or_else(|| problem(path, format!("unknown product.mq.kafka profile `{name}`")))
    }
}

/// 单条配置问题。
pub fn problem(path: impl Into<String>, message: impl Into<String>) -> ConfigError {
    ConfigError {
        problems: vec![flare_im_server_runtime_config::Problem {
            path: path.into(),
            message: message.into(),
            origin: None,
        }],
    }
}

/// `resources.postgres.<name>` → 连接池参数（超时用调用方的代码默认）。
pub fn postgres(
    tree: &ConfigTree,
    r: &ResourceRef<Postgres>,
) -> Result<PostgresInstanceConfig, ConfigError> {
    let spec = tree.resource(r)?;
    Ok(PostgresInstanceConfig {
        url: spec.url.expose().to_string(),
        max_connections: Some(spec.max_connections),
        min_connections: Some(spec.min_connections),
        acquire_timeout_seconds: None,
        idle_timeout_seconds: None,
        max_lifetime_seconds: None,
    })
}

/// `resources.redis.<name>` → 连接 URL；命名空间与 TTL 属于用它的服务的私有段。
pub fn redis(tree: &ConfigTree, r: &ResourceRef<Redis>) -> Result<RedisPoolConfig, ConfigError> {
    let spec = tree.resource(r)?;
    Ok(RedisPoolConfig {
        url: spec.url.expose().to_string(),
        namespace: None,
        database: None,
        ttl_seconds: None,
    })
}

/// `resources.nats.<name>` → URL。
pub fn nats_url(tree: &ConfigTree, r: &ResourceRef<Nats>) -> Result<String, ConfigError> {
    Ok(tree.resource(r)?.url.expose().to_string())
}

/// 私有段里的 Prometheus 出口：`metrics = { listen = "0.0.0.0:19190" }`；不写则不开。
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServiceMetrics {
    pub listen: SocketAddr,
    #[serde(default)]
    pub path: Option<String>,
}
