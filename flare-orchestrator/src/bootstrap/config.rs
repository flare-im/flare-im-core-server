use std::{collections::HashMap, env};

use flare_im_core_contracts::constants::groups::ORCHESTRATOR_MAIN_GROUP_DEFAULT;
use flare_im_core_contracts::constants::topics::{
    TOPIC_MESSAGE_MAIN_DLQ, TOPIC_MESSAGE_MAIN_RETRY_5S,
};
use flare_im_core_contracts::tenant::normalize_tenant_id;
use flare_im_core_service_kit::config::{
    FlareAppConfig, JetStreamClusterConfig, KafkaClusterConfig, MessageOrchestratorServiceConfig,
    RedisPoolConfig,
};
use flare_im_core_service_kit::metrics::MetricsEndpointConfig;
use flare_im_server_runtime::mq::kafka::{KafkaConsumerConfig, KafkaProducerConfig};
use flare_im_server_runtime::mq::nats::{
    NatsConsumerConfig, NatsProducerConfig, NatsStreamSpec, default_stream_specs,
};

#[derive(Clone, Debug, Default)]
pub struct MessageOrchestratorConfig {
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
    pub user_sync_index_max_changes_per_user: usize,
    pub user_sync_index_ttl_seconds: u64,
    pub large_conversation_push_threshold: usize,
    pub inline_message_push_enabled: bool,
    pub default_tenant_id: Option<String>,
    pub conversation_service_type: Option<String>,
    /// 服务器 ID（用于服务注册，标识服务实例）
    pub server_id: Option<String>,
    /// 业务系统标识符（SVID），用于服务发现时的过滤
    /// 例如："svid.im"、"svid.customer" 等
    pub svid: Option<String>,
    /// Prometheus 指标出口配置。
    pub metrics: MetricsEndpointConfig,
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

impl MessageOrchestratorConfig {
    pub fn from_sources(app: Option<&FlareAppConfig>) -> Self {
        let jetstream_stream_specs = stream_specs_from_app(app);
        let mq_backend = app
            .map(|cfg| cfg.mq_default_backend().to_string())
            .or_else(|| env::var("FLARE_CORE_MQ_DEFAULT_BACKEND").ok())
            .unwrap_or_else(|| "nats".to_string())
            .to_ascii_lowercase();

        let (service_config, jetstream_profile, kafka_profile, redis_profile) =
            if let Some(cfg) = app {
                let svc = cfg.orchestrator_service();
                let jetstream_profile = svc
                    .jetstream
                    .as_deref()
                    .and_then(|name| cfg.jetstream_profile(name))
                    .cloned();
                let kafka_profile = cfg.kafka_profile("message").cloned();
                let redis_profile = svc
                    .redis_store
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
        config.apply_redis_and_fanout_settings(&service_config, &redis_profile);
        config.apply_identity_and_metrics_settings(&service_config);
        config
    }

    fn apply_jetstream_settings(&mut self, jetstream_profile: &Option<JetStreamClusterConfig>) {
        self.jetstream_url = env::var("FLARE_CORE_MESSAGE_ORCHESTRATOR_JETSTREAM_URL")
            .ok()
            .or_else(|| {
                jetstream_profile
                    .as_ref()
                    .map(|profile| profile.url.clone())
            })
            .unwrap_or_else(|| "nats://127.0.0.1:24222".to_string());

        self.jetstream_timeout_ms =
            env::var("FLARE_CORE_MESSAGE_ORCHESTRATOR_JETSTREAM_TIMEOUT_MS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .or_else(|| {
                    jetstream_profile
                        .as_ref()
                        .and_then(|profile| profile.timeout_ms)
                })
                .unwrap_or(5000);
        self.jetstream_retries = env::var("FLARE_CORE_MESSAGE_ORCHESTRATOR_JETSTREAM_RETRIES")
            .ok()
            .and_then(|v| v.parse::<u32>().ok())
            .or_else(|| {
                jetstream_profile
                    .as_ref()
                    .and_then(|profile| profile.retries)
            })
            .unwrap_or(8);
        self.jetstream_retry_backoff_ms =
            env::var("FLARE_CORE_MESSAGE_ORCHESTRATOR_JETSTREAM_RETRY_BACKOFF_MS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .or_else(|| {
                    jetstream_profile
                        .as_ref()
                        .and_then(|profile| profile.retry_backoff_ms)
                })
                .unwrap_or(25);

        // 批量发送配置
        self.jetstream_batch_size =
            env::var("FLARE_CORE_MESSAGE_ORCHESTRATOR_JETSTREAM_BATCH_SIZE")
                .ok()
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(100); // 默认批量大小：100

        self.jetstream_flush_interval_ms =
            env::var("FLARE_CORE_MESSAGE_ORCHESTRATOR_JETSTREAM_FLUSH_INTERVAL_MS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(50); // 默认刷新间隔：50ms
    }

    fn apply_kafka_and_topic_settings(
        &mut self,
        service_config: &Option<MessageOrchestratorServiceConfig>,
        kafka_profile: &Option<KafkaClusterConfig>,
    ) {
        self.kafka_brokers = kafka_brokers_from_env_or_profile(
            "FLARE_CORE_MESSAGE_ORCHESTRATOR_KAFKA_BROKERS",
            kafka_profile.as_ref(),
        );
        if self.kafka_brokers.is_empty() {
            self.kafka_brokers = vec!["127.0.0.1:29092".to_string()];
        }
        self.kafka_client_id = env::var("FLARE_CORE_MESSAGE_ORCHESTRATOR_KAFKA_CLIENT_ID")
            .ok()
            .or_else(|| kafka_profile.as_ref().and_then(|p| p.client_id.clone()))
            .unwrap_or_else(|| "flare-im-message".to_string());
        self.kafka_options = kafka_profile
            .as_ref()
            .map(|p| p.options.clone())
            .unwrap_or_default();
        self.message_dlq_topic = env::var("FLARE_CORE_MESSAGE_ORCHESTRATOR_MESSAGE_DLQ_TOPIC")
            .ok()
            .or_else(|| {
                service_config
                    .as_ref()
                    .and_then(|service| service.message_dlq_topic.clone())
            })
            .unwrap_or_else(|| TOPIC_MESSAGE_MAIN_DLQ.to_string());
        self.message_retry_topic = env::var("FLARE_CORE_MESSAGE_ORCHESTRATOR_MESSAGE_RETRY_TOPIC")
            .ok()
            .or_else(|| {
                service_config
                    .as_ref()
                    .and_then(|service| service.message_retry_topic.clone())
            })
            .unwrap_or_else(|| TOPIC_MESSAGE_MAIN_RETRY_5S.to_string());
        self.message_retry_delay_ms =
            env::var("FLARE_CORE_MESSAGE_ORCHESTRATOR_MESSAGE_RETRY_DELAY_MS")
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .or_else(|| {
                    service_config
                        .as_ref()
                        .and_then(|service| service.message_retry_delay_ms)
                })
                .unwrap_or(5000);
    }

    fn apply_redis_and_fanout_settings(
        &mut self,
        service_config: &Option<MessageOrchestratorServiceConfig>,
        redis_profile: &Option<RedisPoolConfig>,
    ) {
        self.redis_url = env::var("FLARE_CORE_MESSAGE_ORCHESTRATOR_REDIS_URL")
            .ok()
            .or_else(|| redis_profile.as_ref().map(|profile| profile.url.clone()));

        self.user_sync_index_max_changes_per_user =
            env::var("FLARE_CORE_MESSAGE_ORCHESTRATOR_USER_SYNC_INDEX_MAX_CHANGES_PER_USER")
                .ok()
                .and_then(|value| value.parse::<usize>().ok())
                .or_else(|| {
                    service_config
                        .as_ref()
                        .and_then(|service| service.user_sync_index_max_changes_per_user)
                })
                .unwrap_or(1000)
                .max(1);
        self.user_sync_index_ttl_seconds =
            env::var("FLARE_CORE_MESSAGE_ORCHESTRATOR_USER_SYNC_INDEX_TTL_SECONDS")
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .or_else(|| {
                    service_config
                        .as_ref()
                        .and_then(|service| service.user_sync_index_ttl_seconds)
                })
                .unwrap_or(7 * 24 * 60 * 60);
        self.large_conversation_push_threshold =
            env::var("FLARE_CORE_MESSAGE_ORCHESTRATOR_LARGE_CONVERSATION_PUSH_THRESHOLD")
                .ok()
                .and_then(|value| value.parse::<usize>().ok())
                .or_else(|| {
                    service_config
                        .as_ref()
                        .and_then(|service| service.large_conversation_push_threshold)
                })
                .unwrap_or(500);
        self.inline_message_push_enabled = parse_bool(
            env::var("FLARE_CORE_MESSAGE_ORCHESTRATOR_INLINE_MESSAGE_PUSH_ENABLED").ok(),
        )
        .or_else(|| {
            service_config
                .as_ref()
                .and_then(|service| service.inline_message_push_enabled)
        })
        .unwrap_or(true);
    }

    fn apply_identity_and_metrics_settings(
        &mut self,
        service_config: &Option<MessageOrchestratorServiceConfig>,
    ) {
        self.default_tenant_id = env::var("FLARE_CORE_MESSAGE_ORCHESTRATOR_DEFAULT_TENANT_ID")
            .ok()
            .map(normalize_tenant_id);

        // 从配置中获取 conversation_service_type
        self.conversation_service_type = service_config
            .as_ref()
            .and_then(|service| service.conversation_service_type.clone())
            .or_else(|| env::var("FLARE_CORE_MESSAGE_ORCHESTRATOR_SESSION_SERVICE_TYPE").ok());

        // 从环境变量获取 server_id 和 svid
        self.server_id = env::var("FLARE_CORE_MESSAGE_ORCHESTRATOR_SERVER_ID").ok();

        self.svid = env::var("FLARE_CORE_MESSAGE_ORCHESTRATOR_SVID")
            .ok()
            .or_else(|| Some("svid.im".to_string())); // 默认为 self.svid.im

        let metrics_enabled =
            parse_bool(env::var("FLARE_CORE_MESSAGE_ORCHESTRATOR_METRICS_ENABLED").ok())
                .or_else(|| {
                    service_config
                        .as_ref()
                        .and_then(|service| service.metrics_enabled)
                })
                .unwrap_or(true);
        let metrics_address = env::var("FLARE_CORE_MESSAGE_ORCHESTRATOR_METRICS_ADDRESS")
            .ok()
            .or_else(|| {
                service_config
                    .as_ref()
                    .and_then(|service| service.metrics_address.clone())
            })
            .unwrap_or_else(|| "0.0.0.0".to_string());
        let metrics_port = env::var("FLARE_CORE_MESSAGE_ORCHESTRATOR_METRICS_PORT")
            .ok()
            .and_then(|value| value.parse::<u16>().ok())
            .or_else(|| {
                service_config
                    .as_ref()
                    .and_then(|service| service.metrics_port)
            })
            .unwrap_or(19181);
        let metrics_path = env::var("FLARE_CORE_MESSAGE_ORCHESTRATOR_METRICS_PATH")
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

    /// 从应用配置加载（新方式，推荐）
    pub fn load(app: &FlareAppConfig) -> Self {
        Self::from_sources(Some(app))
    }
}

impl NatsProducerConfig for MessageOrchestratorConfig {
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

impl NatsConsumerConfig for MessageOrchestratorConfig {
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

impl KafkaProducerConfig for MessageOrchestratorConfig {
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

impl KafkaConsumerConfig for MessageOrchestratorConfig {
    fn kafka_consumer_group(&self) -> &str {
        ORCHESTRATOR_MAIN_GROUP_DEFAULT
    }
}
