//! 依赖装配：配置、JetStream 发布器、gRPC Handler

use std::sync::Arc;

use flare_im_core_service_kit::metrics::PushProxyMetrics;
use flare_im_core_service_kit::push_trace::PushTraceRecorder;
use flare_im_core_service_kit::redis_connection::{RedisConnectionLimits, SharedRedisConnection};
use flare_im_core_service_kit::staff_context::{
    RpcContextLayer, management_rpc_layer, management_rpc_verifier,
};
use flare_im_server_runtime::auth::KeySet;
use flare_im_server_runtime::error::Result;
use flare_im_server_runtime::mq::kafka::KafkaProducerBuilder;
use flare_im_server_runtime::mq::nats::NatsProducerBuilder;
use flare_im_server_runtime::mq::producer::Producer;

use crate::application::{PushProxyCommandHandler, PushProxyQueryHandler, TestPushHandler};
use crate::bootstrap::config::PushProxyConfig;
use crate::infrastructure::adapters::{
    PushHealthStore, PushProxyMqPublisher, PushProxyTopics, PushStatusFile, PushTraceStore,
    RedisDeviceTokenRegistry, RedisStateStore, TestPushRateRedis,
};
use crate::interface::grpc::{PushAdminHandler, PushServiceHandler};

pub struct ApplicationContext {
    pub handler: PushServiceHandler,
    /// 管理员查推送决策链与投递健康、发测试推送（`PushAdminService`）。
    pub admin_handler: PushAdminHandler,
    pub admin_context: RpcContextLayer,
}

/// 从应用配置构建应用上下文
pub async fn initialize(config: PushProxyConfig) -> Result<ApplicationContext> {
    let config = Arc::new(config);
    let delivery_refusal = delivery_refusal(&config);
    if let Some(reason) = &delivery_refusal {
        tracing::warn!(%reason, "Push enqueue refused until broker provenance is enforced");
    }
    let publisher = Arc::new(mq_publisher(&config).await?);
    let store = Arc::new(RedisStateStore::new(
        &config.redis_url,
        config.redis_key_prefix.clone(),
    )?);
    let device_tokens = Arc::new(RedisDeviceTokenRegistry::new(
        &config.device_token_redis_url,
        config.device_token_key_prefix.clone(),
    )?);
    // 推送决策链与设备绑定在同一个推送 Redis：到达回执写进去，管理员从这里读。
    let push_redis = Arc::new(SharedRedisConnection::new(
        redis::Client::open(config.device_token_redis_url.as_str())?,
        RedisConnectionLimits::default(),
    ));
    let trace = PushTraceRecorder::spawn(push_redis.clone(), config.trace.clone());
    if config.mobile_push_status_file.is_none() {
        tracing::info!(
            "services.push_proxy.mobile_push_status_file not set: every push channel reports deliverable=false"
        );
    }
    let channel_status = Arc::new(PushStatusFile::new(config.mobile_push_status_file.clone()));
    let traces = Arc::new(PushTraceStore::new(push_redis.clone()));
    // 测试推送：读设备绑定、按应用限频、入队，再从决策链里等厂商结果；健康桶与决策链同一个 Redis。
    let test_push = Arc::new(TestPushHandler::new(
        publisher.clone(),
        device_tokens.clone(),
        Arc::new(TestPushRateRedis::new(push_redis.clone())),
        traces.clone(),
    ));
    let command_handler = Arc::new(
        PushProxyCommandHandler::new(publisher, store.clone(), device_tokens, channel_status)
            .with_receipts(trace, Arc::new(PushProxyMetrics::new())),
    );
    let query_handler = Arc::new(PushProxyQueryHandler::new(
        store,
        traces,
        Arc::new(PushHealthStore::new(push_redis)),
    ));
    let handler = PushServiceHandler::new(
        command_handler,
        query_handler.clone(),
        delivery_refusal.clone(),
    );
    let admin_handler = PushAdminHandler::new(query_handler, test_push, delivery_refusal);
    let keys = KeySet::from_sources(
        config
            .internal_ctx_public_keys
            .as_ref()
            .map(|key| key.expose()),
        None,
    )
    .map_err(|error| {
        flare_im_server_runtime::flare_err!(
            flare_im_server_runtime::error::ErrorCode::ConfigurationError,
            format!("invalid Push Proxy management key set: {error}")
        )
    })?
    .unwrap_or_else(KeySet::empty);
    let admin_context = management_rpc_layer(
        "flare.push.v1.PushAdminService",
        management_rpc_verifier(keys),
    )?;
    Ok(ApplicationContext {
        handler,
        admin_handler,
        admin_context,
    })
}

const PROVENANCE_PATH: &str = "services.push_proxy.event_provenance_mode";

/// `None` when the configured broker satisfies the Push provenance mode.
fn delivery_refusal(config: &PushProxyConfig) -> Option<String> {
    flare_im_core_service_kit::push_delivery::require_push_delivery(
        "Push Proxy",
        PROVENANCE_PATH,
        config.event_provenance_mode.as_deref(),
        flare_im_core_service_kit::push_delivery::BrokerEndpoint {
            backend: &config.mq_backend,
            nats_url: &config.jetstream_url,
        },
    )
    .err()
    .map(|error| error.to_string())
}

/// 按配置的 MQ 后端建 Producer，交给发布器。
async fn mq_publisher(config: &PushProxyConfig) -> Result<PushProxyMqPublisher> {
    let producer: Arc<dyn Producer> = match config.mq_backend.as_str() {
        "kafka" => Arc::new(KafkaProducerBuilder::new().build(config).map_err(|e| {
            flare_im_server_runtime::error::FlareError::system(format!(
                "failed to build kafka producer: {}",
                e
            ))
        })?),
        "nats" => Arc::new(
            NatsProducerBuilder::new()
                .build(config)
                .await
                .map_err(|e| {
                    flare_im_server_runtime::error::FlareError::system(format!(
                        "failed to build jetstream producer: {}",
                        e
                    ))
                })?,
        ),
        other => {
            return Err(flare_im_server_runtime::error::FlareError::system(format!(
                "unsupported mq backend: {other}"
            )));
        }
    };
    let topics = PushProxyTopics {
        push_request: config.push_request_topic.clone(),
        push_envelope: config.push_envelope_topic.clone(),
    };
    Ok(PushProxyMqPublisher::with_producer(topics, producer))
}
