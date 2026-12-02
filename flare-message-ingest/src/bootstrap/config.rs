use std::{collections::HashMap, env};

use flare_im_core_contracts::constants::groups::MESSAGE_INGEST_MAIN_GROUP_DEFAULT;
use flare_im_core_contracts::constants::topics::{
    TOPIC_MESSAGE_MAIN_DLQ, TOPIC_MESSAGE_MAIN_RETRY_5S,
};
use flare_im_core_contracts::tenant::normalize_tenant_id;
use flare_im_core_service_kit::config::{
    FlareAppConfig, JetStreamClusterConfig, KafkaClusterConfig, MessageIngestServiceConfig,
    RedisPoolConfig,
};
use flare_im_core_service_kit::metrics::MetricsEndpointConfig;
use flare_im_server_runtime::mq::kafka::{KafkaConsumerConfig, KafkaProducerConfig};
use flare_im_server_runtime::mq::nats::{
    NatsConsumerConfig, NatsProducerConfig, NatsStreamSpec, default_stream_specs,
};

use crate::domain::aggregate::MessageDefaults;
use crate::domain::aggregate::SessionCreationMode;
use flare_im_core_message_pipeline::ConversationType;

#[derive(Clone, Debug, Default)]
pub struct MessageIngestConfig {
    pub mq_backend: String,
    pub jetstream_url: String,
    pub jetstream_timeout_ms: u64,
    pub jetstream_retries: u32,
    pub jetstream_retry_backoff_ms: u64,
    pub jetstream_stream_specs: Vec<NatsStreamSpec>,
    // 批量发送配置
    pub jetstream_batch_size: usize,      // 批量发送大小
    pub jetstream_flush_interval_ms: u64, // 刷新间隔（毫秒）
    pub kafka_brokers: Vec<String>,
    pub kafka_client_id: String,
    pub kafka_options: HashMap<String, String>,
    pub message_dlq_topic: String,
    pub message_retry_topic: String,
    pub message_retry_delay_ms: u64,
    pub redis_url: Option<String>,
    pub wal_hash_key: Option<String>,
    pub wal_ttl_seconds: u64,
    pub wal_replay_enabled: bool,
    pub wal_replay_interval_ms: u64,
    pub wal_replay_error_backoff_ms: u64,
    pub wal_replay_batch_limit: usize,
    pub wal_replay_claim_lease_ms: u64,
    pub default_tenant_id: Option<String>,
    pub default_business_type: String,
    pub default_conversation_type: i32,
    pub default_sender_type: String,
    pub reader_endpoint: Option<String>,
    pub hook_config: Option<String>,
    pub hook_config_dir: Option<String>,
    pub conversation_service_type: Option<String>,
    /// 会话生成模式：sync（默认，同步 gRPC）| async（发布 conversation.ensure 事件）
    pub session_creation_mode: SessionCreationMode,
    /// 高频单聊 conversation ensure 缓存容量。
    pub conversation_ensure_cache_capacity: u64,
    /// 高频单聊 conversation ensure 缓存 TTL（秒）。
    pub conversation_ensure_cache_ttl_seconds: u64,
    /// 服务器 ID（用于服务注册，标识服务实例）
    pub server_id: Option<String>,
    /// 业务系统标识符（SVID），用于服务发现时的过滤
    /// 例如："svid.im"、"svid.customer" 等
    pub svid: Option<String>,
    /// 一次发送的 PreSend Hook 总时限（毫秒）：每一步取单条超时和总时限剩余的较小值。
    pub extension_pre_send_timeout_ms: u64,
    /// 扩展执行租户白名单（逗号分隔，空表示全量）。
    pub extension_tenant_allowlist: Vec<String>,
    /// Hook 扩展允许的消息类型（逗号分隔 i32，空表示全量）。
    pub extension_hook_message_type_allowlist: Vec<i32>,
    /// Prometheus 指标出口配置。
    pub metrics: MetricsEndpointConfig,
    /// 发送入口限流开关。
    pub send_rate_limit_enabled: bool,
    /// tenant 维度每秒发送上限，0 表示不限制。
    pub send_rate_limit_tenant_per_second: u32,
    /// tenant+sender 维度每秒发送上限，0 表示不限制。
    pub send_rate_limit_tenant_sender_per_second: u32,
    /// tenant+conversation 维度每秒发送上限，0 表示不限制。
    pub send_rate_limit_tenant_conversation_per_second: u32,
    /// 发送限流 fixed-window 大小（毫秒）。
    pub send_rate_limit_window_ms: u64,
    /// 发送限流本地保留 key 上限。
    pub send_rate_limit_max_tracked_keys: usize,
    /// WAL 后 MQ publish 阶段超时（毫秒），0 表示不启用额外阶段超时。
    pub send_publish_timeout_ms: u64,
    /// 租户运行时投影库（`tenants` 表，读 `quota.core.send_qps`）；`None` = 配额回落全局限流配置。
    pub tenant_runtime_postgres_url: Option<String>,
}

fn stream_specs_from_app(app: Option<&FlareAppConfig>) -> Vec<NatsStreamSpec> {
    let specs = app
        .map(|cfg| cfg.jetstream_topology())
        .unwrap_or_default()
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
}

fn parse_csv_strings(raw: Option<String>) -> Vec<String> {
    raw.unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .collect()
}

fn parse_bool(raw: Option<String>) -> Option<bool> {
    raw.and_then(|value| match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "on" | "yes" => Some(true),
        "0" | "false" | "off" | "no" => Some(false),
        _ => None,
    })
}

fn kafka_brokers_from_env_or_profile(
    env_name: &str,
    profile: Option<&flare_im_core_service_kit::config::KafkaClusterConfig>,
) -> Vec<String> {
    parse_csv_strings(env::var(env_name).ok())
        .into_iter()
        .chain(profile.map(|p| p.brokers.clone()).unwrap_or_default())
        .collect::<Vec<_>>()
        .into_iter()
        .filter(|v| !v.trim().is_empty())
        .collect::<Vec<_>>()
}

fn parse_csv_i32(raw: Option<String>) -> Vec<i32> {
    raw.unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .filter_map(|s| s.parse::<i32>().ok())
        .collect()
}

impl MessageIngestConfig {
    pub fn from_sources(app: Option<&FlareAppConfig>) -> Self {
        let jetstream_stream_specs = stream_specs_from_app(app);
        let mq_backend = app
            .map(|cfg| cfg.mq_default_backend().to_string())
            .or_else(|| env::var("FLARE_CORE_MQ_DEFAULT_BACKEND").ok())
            .unwrap_or_else(|| "nats".to_string())
            .to_ascii_lowercase();

        let (service_config, jetstream_profile, kafka_profile, redis_profile) =
            if let Some(cfg) = app {
                let svc = cfg.message_ingest_service();
                let jetstream_profile = svc
                    .jetstream
                    .as_deref()
                    .and_then(|name| cfg.jetstream_profile(name))
                    .cloned();
                let kafka_profile = cfg.kafka_profile("message").cloned();
                let redis_profile = svc
                    .wal_store
                    .as_deref()
                    .and_then(|name| cfg.redis_profile(name))
                    .cloned();
                (Some(svc), jetstream_profile, kafka_profile, redis_profile)
            } else {
                (None, None, None, None)
            };

        let mut config = Self {
            mq_backend,
            jetstream_stream_specs,
            ..Self::default()
        };
        config.apply_jetstream_settings(&jetstream_profile);
        config.apply_kafka_and_topic_settings(&service_config, &kafka_profile);
        config.apply_wal_settings(&service_config, &redis_profile);
        config.apply_conversation_settings(&service_config);
        config.apply_extension_and_metrics_settings(&service_config);
        config.apply_send_limit_settings(app, &service_config);
        config
    }

    fn apply_jetstream_settings(&mut self, jetstream_profile: &Option<JetStreamClusterConfig>) {
        self.jetstream_url = env::var("FLARE_CORE_MESSAGE_INGEST_JETSTREAM_URL")
            .ok()
            .or_else(|| {
                jetstream_profile
                    .as_ref()
                    .map(|profile| profile.url.clone())
            })
            .unwrap_or_else(|| "nats://127.0.0.1:24222".to_string());

        self.jetstream_timeout_ms = env::var("FLARE_CORE_MESSAGE_INGEST_JETSTREAM_TIMEOUT_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .or_else(|| {
                jetstream_profile
                    .as_ref()
                    .and_then(|profile| profile.timeout_ms)
            })
            .unwrap_or(5000);
        self.jetstream_retries = env::var("FLARE_CORE_MESSAGE_INGEST_JETSTREAM_RETRIES")
            .ok()
            .and_then(|v| v.parse::<u32>().ok())
            .or_else(|| {
                jetstream_profile
                    .as_ref()
                    .and_then(|profile| profile.retries)
            })
            .unwrap_or(8);
        self.jetstream_retry_backoff_ms =
            env::var("FLARE_CORE_MESSAGE_INGEST_JETSTREAM_RETRY_BACKOFF_MS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .or_else(|| {
                    jetstream_profile
                        .as_ref()
                        .and_then(|profile| profile.retry_backoff_ms)
                })
                .unwrap_or(25);

        // 批量发送配置
        self.jetstream_batch_size = env::var("FLARE_CORE_MESSAGE_INGEST_JETSTREAM_BATCH_SIZE")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(100); // 默认批量大小：100

        self.jetstream_flush_interval_ms =
            env::var("FLARE_CORE_MESSAGE_INGEST_JETSTREAM_FLUSH_INTERVAL_MS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(50); // 默认刷新间隔：50ms
    }

    fn apply_kafka_and_topic_settings(
        &mut self,
        service_config: &Option<MessageIngestServiceConfig>,
        kafka_profile: &Option<KafkaClusterConfig>,
    ) {
        self.kafka_brokers = kafka_brokers_from_env_or_profile(
            "FLARE_CORE_MESSAGE_INGEST_KAFKA_BROKERS",
            kafka_profile.as_ref(),
        );
        if self.kafka_brokers.is_empty() {
            self.kafka_brokers = vec!["127.0.0.1:29092".to_string()];
        }
        self.kafka_client_id = env::var("FLARE_CORE_MESSAGE_INGEST_KAFKA_CLIENT_ID")
            .ok()
            .or_else(|| kafka_profile.as_ref().and_then(|p| p.client_id.clone()))
            .unwrap_or_else(|| "flare-im-message".to_string());
        self.kafka_options = kafka_profile
            .as_ref()
            .map(|p| p.options.clone())
            .unwrap_or_default();
        self.message_dlq_topic = env::var("FLARE_CORE_MESSAGE_INGEST_MESSAGE_DLQ_TOPIC")
            .ok()
            .or_else(|| {
                service_config
                    .as_ref()
                    .and_then(|service| service.message_dlq_topic.clone())
            })
            .unwrap_or_else(|| TOPIC_MESSAGE_MAIN_DLQ.to_string());
        self.message_retry_topic = env::var("FLARE_CORE_MESSAGE_INGEST_MESSAGE_RETRY_TOPIC")
            .ok()
            .or_else(|| {
                service_config
                    .as_ref()
                    .and_then(|service| service.message_retry_topic.clone())
            })
            .unwrap_or_else(|| TOPIC_MESSAGE_MAIN_RETRY_5S.to_string());
        self.message_retry_delay_ms = env::var("FLARE_CORE_MESSAGE_INGEST_MESSAGE_RETRY_DELAY_MS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .or_else(|| {
                service_config
                    .as_ref()
                    .and_then(|service| service.message_retry_delay_ms)
            })
            .unwrap_or(5000);
    }

    fn apply_wal_settings(
        &mut self,
        service_config: &Option<MessageIngestServiceConfig>,
        redis_profile: &Option<RedisPoolConfig>,
    ) {
        self.redis_url = env::var("FLARE_CORE_MESSAGE_INGEST_REDIS_URL")
            .ok()
            .or_else(|| redis_profile.as_ref().map(|profile| profile.url.clone()));

        self.wal_hash_key = env::var("FLARE_CORE_MESSAGE_INGEST_WAL_HASH_KEY")
            .ok()
            .or_else(|| {
                service_config
                    .as_ref()
                    .and_then(|service| service.wal_hash_key.clone())
            })
            .or_else(|| {
                self.redis_url
                    .as_ref()
                    .map(|_| "storage:wal:buffer".to_string())
            });

        self.wal_ttl_seconds = env::var("FLARE_CORE_MESSAGE_INGEST_WAL_TTL_SECONDS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .or_else(|| {
                service_config
                    .as_ref()
                    .and_then(|service| service.wal_ttl_seconds)
            })
            .or_else(|| {
                redis_profile
                    .as_ref()
                    .and_then(|profile| profile.ttl_seconds)
            })
            .unwrap_or(24 * 3600);

        self.wal_replay_enabled =
            parse_bool(env::var("FLARE_CORE_MESSAGE_INGEST_WAL_REPLAY_ENABLED").ok())
                .or_else(|| {
                    service_config
                        .as_ref()
                        .and_then(|service| service.wal_replay_enabled)
                })
                .unwrap_or(self.wal_hash_key.is_some());

        self.wal_replay_interval_ms = env::var("FLARE_CORE_MESSAGE_INGEST_WAL_REPLAY_INTERVAL_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .or_else(|| {
                service_config
                    .as_ref()
                    .and_then(|service| service.wal_replay_interval_ms)
            })
            .unwrap_or(1000);

        self.wal_replay_error_backoff_ms =
            env::var("FLARE_CORE_MESSAGE_INGEST_WAL_REPLAY_ERROR_BACKOFF_MS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .or_else(|| {
                    service_config
                        .as_ref()
                        .and_then(|service| service.wal_replay_error_backoff_ms)
                })
                .unwrap_or(5000);

        self.wal_replay_batch_limit = env::var("FLARE_CORE_MESSAGE_INGEST_WAL_REPLAY_BATCH_LIMIT")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .or_else(|| {
                service_config
                    .as_ref()
                    .and_then(|service| service.wal_replay_batch_limit)
            })
            .unwrap_or(256);

        self.wal_replay_claim_lease_ms =
            env::var("FLARE_CORE_MESSAGE_INGEST_WAL_REPLAY_CLAIM_LEASE_MS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .or_else(|| {
                    service_config
                        .as_ref()
                        .and_then(|service| service.wal_replay_claim_lease_ms)
                })
                .unwrap_or(30_000);
    }

    fn apply_conversation_settings(&mut self, service_config: &Option<MessageIngestServiceConfig>) {
        self.default_tenant_id = env::var("FLARE_CORE_MESSAGE_INGEST_DEFAULT_TENANT_ID")
            .ok()
            .map(normalize_tenant_id);

        self.default_business_type = env::var("FLARE_CORE_MESSAGE_INGEST_DEFAULT_BUSINESS_TYPE")
            .ok()
            .unwrap_or_else(|| "im".to_string());

        self.default_conversation_type = env::var("FLARE_CORE_MESSAGE_INGEST_DEFAULT_SESSION_TYPE")
            .ok()
            .and_then(|v| v.parse::<i32>().ok())
            .unwrap_or(flare_proto::common::ConversationType::Single as i32);

        self.default_sender_type = env::var("FLARE_CORE_MESSAGE_INGEST_DEFAULT_SENDER_TYPE")
            .ok()
            .unwrap_or_else(|| "user".to_string());

        self.reader_endpoint = env::var("FLARE_CORE_MESSAGE_INGEST_READER_ENDPOINT")
            .ok()
            .or_else(|| Some("http://127.0.0.1:60083".to_string()));

        self.hook_config = env::var("FLARE_CORE_MESSAGE_INGEST_HOOKS_CONFIG")
            .ok()
            .or_else(|| {
                service_config
                    .as_ref()
                    .and_then(|service| service.hook_config.clone())
            });

        self.hook_config_dir = env::var("FLARE_CORE_MESSAGE_INGEST_HOOKS_CONFIG_DIR")
            .ok()
            .or_else(|| {
                service_config
                    .as_ref()
                    .and_then(|service| service.hook_config_dir.clone())
            });

        // 从配置中获取 conversation_service_type
        self.conversation_service_type = service_config
            .as_ref()
            .and_then(|service| service.conversation_service_type.clone())
            .or_else(|| env::var("FLARE_CORE_MESSAGE_INGEST_SESSION_SERVICE_TYPE").ok());

        self.session_creation_mode = env::var("FLARE_CORE_MESSAGE_INGEST_SESSION_CREATION_MODE")
            .ok()
            .map(|s| SessionCreationMode::from_config_value(&s))
            .unwrap_or(SessionCreationMode::Async);

        self.conversation_ensure_cache_capacity =
            env::var("FLARE_CORE_MESSAGE_INGEST_CONVERSATION_ENSURE_CACHE_CAPACITY")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .or_else(|| {
                    service_config
                        .as_ref()
                        .and_then(|service| service.conversation_ensure_cache_capacity)
                })
                .unwrap_or(100_000);
        self.conversation_ensure_cache_ttl_seconds =
            env::var("FLARE_CORE_MESSAGE_INGEST_CONVERSATION_ENSURE_CACHE_TTL_SECONDS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .or_else(|| {
                    service_config
                        .as_ref()
                        .and_then(|service| service.conversation_ensure_cache_ttl_seconds)
                })
                .unwrap_or(30);

        // 从环境变量获取 server_id 和 svid
        self.server_id = env::var("FLARE_CORE_MESSAGE_INGEST_SERVER_ID").ok();

        self.svid = env::var("FLARE_CORE_MESSAGE_INGEST_SVID")
            .ok()
            .or_else(|| Some("svid.im".to_string())); // 默认为 self.svid.im
    }

    fn apply_extension_and_metrics_settings(
        &mut self,
        service_config: &Option<MessageIngestServiceConfig>,
    ) {
        self.extension_pre_send_timeout_ms =
            env::var("FLARE_CORE_MESSAGE_INGEST_EXTENSION_PRE_SEND_TIMEOUT_MS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(1500);
        self.extension_tenant_allowlist = parse_csv_strings(
            env::var("FLARE_CORE_MESSAGE_INGEST_EXTENSION_TENANT_ALLOWLIST").ok(),
        );
        self.extension_hook_message_type_allowlist = parse_csv_i32(
            env::var("FLARE_CORE_MESSAGE_INGEST_EXTENSION_HOOK_MESSAGE_TYPE_ALLOWLIST").ok(),
        );

        let metrics_enabled =
            parse_bool(env::var("FLARE_CORE_MESSAGE_INGEST_METRICS_ENABLED").ok())
                .or_else(|| {
                    service_config
                        .as_ref()
                        .and_then(|service| service.metrics_enabled)
                })
                .unwrap_or(true);
        let metrics_address = env::var("FLARE_CORE_MESSAGE_INGEST_METRICS_ADDRESS")
            .ok()
            .or_else(|| {
                service_config
                    .as_ref()
                    .and_then(|service| service.metrics_address.clone())
            })
            .unwrap_or_else(|| "0.0.0.0".to_string());
        let metrics_port = env::var("FLARE_CORE_MESSAGE_INGEST_METRICS_PORT")
            .ok()
            .and_then(|value| value.parse::<u16>().ok())
            .or_else(|| {
                service_config
                    .as_ref()
                    .and_then(|service| service.metrics_port)
            })
            .unwrap_or(19180);
        let metrics_path = env::var("FLARE_CORE_MESSAGE_INGEST_METRICS_PATH")
            .ok()
            .or_else(|| {
                service_config
                    .as_ref()
                    .and_then(|service| service.metrics_path.clone())
            })
            .unwrap_or_else(|| "/metrics".to_string());
        self.metrics =
            MetricsEndpointConfig::new(metrics_address, metrics_port).with_path(metrics_path);
        self.metrics.enabled = metrics_enabled;
    }

    fn apply_send_limit_settings(
        &mut self,
        app: Option<&FlareAppConfig>,
        service_config: &Option<MessageIngestServiceConfig>,
    ) {
        self.send_rate_limit_enabled =
            parse_bool(env::var("FLARE_CORE_MESSAGE_INGEST_SEND_RATE_LIMIT_ENABLED").ok())
                .or_else(|| {
                    service_config
                        .as_ref()
                        .and_then(|service| service.send_rate_limit_enabled)
                })
                .unwrap_or(false);
        self.send_rate_limit_tenant_per_second =
            env::var("FLARE_CORE_MESSAGE_INGEST_SEND_RATE_LIMIT_TENANT_PER_SECOND")
                .ok()
                .and_then(|value| value.parse::<u32>().ok())
                .or_else(|| {
                    service_config
                        .as_ref()
                        .and_then(|service| service.send_rate_limit_tenant_per_second)
                })
                .unwrap_or(0);
        self.send_rate_limit_tenant_sender_per_second =
            env::var("FLARE_CORE_MESSAGE_INGEST_SEND_RATE_LIMIT_TENANT_SENDER_PER_SECOND")
                .ok()
                .and_then(|value| value.parse::<u32>().ok())
                .or_else(|| {
                    service_config
                        .as_ref()
                        .and_then(|service| service.send_rate_limit_tenant_sender_per_second)
                })
                .unwrap_or(0);
        self.send_rate_limit_tenant_conversation_per_second =
            env::var("FLARE_CORE_MESSAGE_INGEST_SEND_RATE_LIMIT_TENANT_CONVERSATION_PER_SECOND")
                .ok()
                .and_then(|value| value.parse::<u32>().ok())
                .or_else(|| {
                    service_config
                        .as_ref()
                        .and_then(|service| service.send_rate_limit_tenant_conversation_per_second)
                })
                .unwrap_or(0);
        self.send_rate_limit_window_ms =
            env::var("FLARE_CORE_MESSAGE_INGEST_SEND_RATE_LIMIT_WINDOW_MS")
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .or_else(|| {
                    service_config
                        .as_ref()
                        .and_then(|service| service.send_rate_limit_window_ms)
                })
                .unwrap_or(1000);
        self.send_rate_limit_max_tracked_keys =
            env::var("FLARE_CORE_MESSAGE_INGEST_SEND_RATE_LIMIT_MAX_TRACKED_KEYS")
                .ok()
                .and_then(|value| value.parse::<usize>().ok())
                .or_else(|| {
                    service_config
                        .as_ref()
                        .and_then(|service| service.send_rate_limit_max_tracked_keys)
                })
                .unwrap_or(200_000);
        self.send_publish_timeout_ms =
            env::var("FLARE_CORE_MESSAGE_INGEST_SEND_PUBLISH_TIMEOUT_MS")
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .or_else(|| {
                    service_config
                        .as_ref()
                        .and_then(|service| service.send_publish_timeout_ms)
                })
                .unwrap_or(5000);
        self.tenant_runtime_postgres_url =
            env::var("FLARE_CORE_MESSAGE_INGEST_TENANT_RUNTIME_POSTGRES_URL")
                .ok()
                .filter(|value| !value.trim().is_empty())
                .or_else(|| {
                    let profile = service_config
                        .as_ref()
                        .and_then(|service| service.postgres.as_deref())?;
                    app.and_then(|cfg| cfg.postgres_profile(profile))
                        .map(|profile| profile.url.clone())
                });
    }

    /// 从应用配置加载（新方式，推荐）
    pub fn load(app: &FlareAppConfig) -> Self {
        Self::from_sources(Some(app))
    }

    pub fn defaults(&self) -> MessageDefaults {
        let default_conversation_type =
            ConversationType::from_proto(self.default_conversation_type);

        MessageDefaults {
            default_business_type: self.default_business_type.clone(),
            default_conversation_type,
            default_sender_type: self.default_sender_type.clone(),
            default_tenant_id: self.default_tenant_id.clone(),
        }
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
