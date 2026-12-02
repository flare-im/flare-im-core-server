//! 会话事件的 MQ 接入（JetStream / Kafka）：建拉取端、消费循环、失败结算（退避重投、死信）。
//!
//! 两条订阅各一个 [`MqEventFeed`]：
//! - 已读回执：消费 TOPIC_MESSAGE_EVENTS（与 Orchestrator `publish_domain_event` 对齐）与
//!   TOPIC_MESSAGE_CREATED；
//! - 会话确保：消费 TOPIC_CONVERSATION_ENSURE（与 Orchestrator `publish_conversation_ensure` 对齐）。
//!
//! 载荷的解码与处理在 `interface::consumer`。

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use flare_im_server_runtime::error::{
    ErrorBuilder, ErrorCode, FlareError, Result, map_infra_error,
};
use flare_im_server_runtime::mq::consumer::{
    ConsumerConfig, DeadLetterPublisher, FailureAction, FailureContext, FailureTopic,
    Message as MqMessage, MessageAck, MessageFetcher, ProducerDeadLetterPublisher, RetryPolicy,
};
use flare_im_server_runtime::mq::kafka::{
    KafkaConsumerConfig, KafkaMessageFetcher, KafkaProducerConfig,
};
use flare_im_server_runtime::mq::nats::config::dlq_stream_spec;
use flare_im_server_runtime::mq::nats::{
    NatsConsumerConfig, NatsMessageFetcher, NatsProducer, NatsProducerConfig, NatsStreamSpec,
};
use tracing::{debug, error, info, warn};

use flare_im_core_contracts::constants::groups::CONVERSATION_READ_RECEIPT_GROUP_DEFAULT;
use flare_im_core_contracts::constants::topics::{
    TOPIC_CONVERSATION_ENSURE, TOPIC_MESSAGE_CREATED, TOPIC_MESSAGE_EVENTS,
};

/// 两个会话事件消费者用到的 MQ 配置项（由 bootstrap 从会话服务配置取出）。
#[derive(Clone, Debug)]
pub struct ConversationMqSettings {
    pub mq_backend: String,
    pub jetstream_url: Option<String>,
    pub jetstream_operation_subject: Option<String>,
    pub jetstream_events_subject: Option<String>,
    pub jetstream_group: Option<String>,
    pub jetstream_ensure_subject: Option<String>,
    pub jetstream_ensure_group: Option<String>,
    pub jetstream_stream_specs: Vec<NatsStreamSpec>,
    pub kafka_brokers: Vec<String>,
    pub kafka_client_id: String,
}

/// 一次取消息最多等多久；超时后回到循环顶部重新检查停机信号。
const FETCH_WAIT: Duration = Duration::from_secs(5);
/// 取消息出错后的退避。
const FETCH_ERROR_BACKOFF: Duration = Duration::from_millis(500);

/// 消费循环：取一条消息交给 `handle`，直到 `shutdown` 完成。
///
/// 停机信号在等消息、出错退避时立即生效；已经取到的消息先处理完（含 ack/nack）再退出，
/// 不在处理半途中打断。等消息时被打断的那次拉取没有交给处理，broker 按 ack 超时重投。
/// 此前两个消费者的循环都不看停机信号，每次停机都要等运行时 5 s 的任务停机超时后被 abort
/// （W6-S2 F6）。
pub(crate) async fn consume_until<F, Fut>(
    consumer: &str,
    fetcher: &tokio::sync::Mutex<Box<dyn MessageFetcher + Send>>,
    shutdown: impl Future<Output = ()>,
    mut handle: F,
) where
    F: FnMut(MqMessage) -> Fut,
    Fut: Future<Output = ()>,
{
    tokio::pin!(shutdown);
    loop {
        let next = tokio::select! {
            biased;
            _ = &mut shutdown => break,
            next = async {
                let mut fetcher = fetcher.lock().await;
                tokio::time::timeout(FETCH_WAIT, fetcher.fetch()).await
            } => next,
        };
        match next {
            Ok(Ok(Some(message))) => handle(message).await,
            Ok(Ok(None)) | Err(_) => {}
            Ok(Err(e)) => {
                error!(consumer, error = ?e, "JetStream recv error");
                tokio::select! {
                    biased;
                    _ = &mut shutdown => break,
                    _ = tokio::time::sleep(FETCH_ERROR_BACKOFF) => {}
                }
            }
        }
    }
    info!(consumer, "consumer loop stopped on shutdown");
}

/// 已读回执消费者的死信 subject：落在死信流 `flare.im.dlq.>` 内，不与任何消费者订阅的 subject 重叠。
const READ_RECEIPT_DLQ_SUBJECT: &str = "flare.im.dlq.conversation-read-receipt";
/// 会话确保消费者的死信 subject。
const CONVERSATION_ENSURE_DLQ_SUBJECT: &str = "flare.im.dlq.conversation-ensure";

/// 两个消费者的重投预算：与 push-server、编排、落库相同（service-kit `consumer_retry`：12 次
/// 重试，1 s 起翻倍、封顶 15 s，等待合计 135 s），首投加全部重试落在 JetStream 默认的
/// `max_deliver`（16）之内。
fn consumer_retry_config() -> ConsumerConfig {
    flare_im_core_service_kit::consumer_retry::with_downstream_outage_retry(
        ConsumerConfig::default(),
    )
}

/// 处理失败后的处置（见 [`settle_message`]）。
pub(crate) struct FailureSettlement {
    policy: RetryPolicy,
    dead_letter: Option<Arc<dyn DeadLetterPublisher>>,
}

impl FailureSettlement {
    fn new(dead_letter: Option<Arc<dyn DeadLetterPublisher>>) -> Self {
        Self {
            policy: RetryPolicy::from(&consumer_retry_config()),
            dead_letter,
        }
    }
}

/// 死信生产者的连接参数：地址沿用消费者的 NATS 地址，只确保死信流（`FLARE_DLQ`），不依赖服务
/// 自身的拓扑是否包含它（与 server-core `build_nats_consumer_tasks_with_dlq` 相同）。超时与重试
/// 取 `config/base.toml` 里 JetStream 档案的值。
struct DeadLetterProducerConfig {
    url: String,
}

impl NatsProducerConfig for DeadLetterProducerConfig {
    fn nats_url(&self) -> &str {
        &self.url
    }
    fn timeout_ms(&self) -> u64 {
        5_000
    }
    fn retries(&self) -> u32 {
        8
    }
    fn retry_backoff_ms(&self) -> u64 {
        25
    }
    fn stream_specs(&self) -> Vec<NatsStreamSpec> {
        vec![dlq_stream_spec()]
    }
}

/// NATS 后端的死信发布器。建不起来时消费者照常运行并记 ERROR：重试耗尽的消息退回 nack，
/// JetStream 达到 `max_deliver` 后停投（以前的行为）。Kafka 后端没有死信发布器，见 [`settle_message`]。
async fn dead_letter_publisher(
    mq_backend: &str,
    url: &str,
    subject: &'static str,
) -> Option<Arc<dyn DeadLetterPublisher>> {
    if mq_backend != "nats" {
        return None;
    }
    let config = DeadLetterProducerConfig {
        url: url.to_string(),
    };
    match NatsProducer::new(&config).await {
        Ok(producer) => Some(Arc::new(ProducerDeadLetterPublisher::new(
            Arc::new(producer),
            FailureTopic::fixed(subject),
        ))),
        Err(e) => {
            error!(
                dlq_subject = subject,
                error = %e,
                "Conversation DLQ producer unavailable; exhausted events stay unsettled"
            );
            None
        }
    }
}

/// 处理一条消息并结算。
///
/// - 成功：ack；这是一次重投（`retry_count > 0`）时记一行 INFO，说明此前失败的事件已经生效。
/// - 失败：按 [`consumer_retry_config`] 的退避延迟 NAK，由 broker 重投；重试耗尽，或重投也不会好
///   （载荷解不开、事件没有可用的租户，见 [`permanent_rejection`]）时投死信流再 term。死信投递
///   失败时按退避再 NAK，不丢消息。
///
/// 以前失败时立即 nack：下游（Postgres、Redis）重启期间 16 次重投在同一瞬间用完，JetStream 随即
/// 停投，事件既没有生效也不在 DLQ 里。
///
/// `process` 收到载荷与传输层消息头里的租户（NATS 与 Kafka 的拉取端都已把 `x-tenant-id` 解进
/// 消息上下文）。
///
/// Kafka 后端的确认句柄不支持重投（`nack` 不提交也不重投，后面的偏移一提交就跳过它），这里只记
/// ERROR，行为不变。
async fn settle_message<Fut>(
    kind: &str,
    message: MqMessage,
    failure: &FailureSettlement,
    process: impl FnOnce(Vec<u8>, Option<String>) -> Fut,
) where
    Fut: Future<Output = Result<()>>,
{
    let retry_count = message.context.retry_count;
    let transport_tenant = message.context.ctx.tenant_id().map(str::to_string);
    let outcome = process(message.payload.clone(), transport_tenant).await;
    let Some(ack) = message.ack_handle.clone() else {
        if let Err(e) = outcome {
            error!(error = %e, "Process {kind} event failed");
        }
        return;
    };
    let error = match outcome {
        Ok(()) => {
            if retry_count > 0 {
                info!(
                    kind,
                    retry_count, "{kind} event processed after broker redelivery"
                );
            }
            if let Err(err) = ack.ack().await {
                warn!(error = %err, "JetStream ack failed");
            }
            return;
        }
        Err(error) => error,
    };

    if !ack.supports_native_retry() {
        error!(
            kind,
            error = %error,
            "Process {kind} event failed; this backend cannot redeliver it and a later commit skips it"
        );
        if let Err(err) = ack.nack().await {
            debug!(error = %err, "nack without native redelivery");
        }
        return;
    }

    let permanent = permanent_rejection(&error);
    let action = if permanent.is_some() {
        failure.policy.action_for_dead_letter()
    } else {
        failure.policy.action_for_nack(retry_count)
    };
    match action {
        FailureAction::Retry => {
            let delay = failure.policy.retry_delay(retry_count);
            warn!(
                kind,
                retry_count,
                retry_in_ms = delay.map(|d| d.as_millis() as u64),
                error = %error,
                "Process {kind} event failed, redelivering after backoff"
            );
            redeliver(ack.as_ref(), delay).await;
        }
        FailureAction::DeadLetter => {
            let reason = permanent.unwrap_or("conversation event retries exhausted");
            dead_letter(
                kind,
                &message,
                ack.as_ref(),
                failure,
                FailureContext::new(reason, Some(error.to_string()), retry_count),
            )
            .await;
        }
    }
}

/// 事件没有可用租户时进死信的原因（租户由 `interface::consumer` 从事件的租户声明定出）。
const TENANT_REJECTION_REASON: &str = "conversation event without a single declared tenant";

/// 重投也不会好的失败：首投就进死信流，返回写进死信的原因；其余失败返回 `None`，按退避重投。
fn permanent_rejection(error: &FlareError) -> Option<&'static str> {
    match error.code() {
        Some(ErrorCode::DeserializationError) => Some("undecodable conversation event"),
        Some(ErrorCode::MessageFormatError) => Some(TENANT_REJECTION_REASON),
        _ => None,
    }
}

/// 交给 broker 在 `delay` 之后重投；没有延迟时立即重投。
async fn redeliver(ack: &dyn MessageAck, delay: Option<Duration>) {
    let result = match delay {
        Some(delay) if !delay.is_zero() => ack.nack_with_delay(delay).await,
        _ => ack.nack().await,
    };
    if let Err(err) = result {
        warn!(error = %err, "JetStream nack failed");
    }
}

/// 投死信流后 term；没有死信发布器或投递失败时按退避 NAK，消息留在原流里。
async fn dead_letter(
    kind: &str,
    message: &MqMessage,
    ack: &dyn MessageAck,
    failure: &FailureSettlement,
    context: FailureContext,
) {
    let retry_count = context.retry_count;
    let Some(publisher) = failure.dead_letter.as_ref() else {
        error!(
            kind,
            retry_count,
            reason = %context.reason,
            "Process {kind} event failed and no DLQ is configured; nacking"
        );
        redeliver(ack, failure.policy.retry_delay(retry_count)).await;
        return;
    };
    let reason = context.reason.clone();
    match publisher.publish_dead_letter(message, context).await {
        Ok(()) => {
            error!(
                kind,
                retry_count,
                reason = %reason,
                topic = %message.context.topic,
                "{kind} event moved to DLQ"
            );
            if let Err(err) = ack.term().await {
                warn!(error = %err, "JetStream term failed");
            }
        }
        Err(err) => {
            error!(
                kind,
                retry_count,
                error = %err,
                "{kind} event DLQ publish failed; redelivering"
            );
            redeliver(ack, failure.policy.retry_delay(retry_count)).await;
        }
    }
}

/// JetStream 消费者配置（实现 NatsConsumerConfig）
struct ReadReceiptConsumerConfig {
    url: String,
    group: String,
    #[allow(dead_code)]
    subject: String,
    stream_specs: Vec<NatsStreamSpec>,
    kafka_brokers: Vec<String>,
    kafka_client_id: String,
}

impl NatsConsumerConfig for ReadReceiptConsumerConfig {
    fn nats_url(&self) -> &str {
        &self.url
    }
    fn consumer_group(&self) -> &str {
        &self.group
    }
    fn enable_manual_ack(&self) -> bool {
        true
    }
    fn batch_size(&self) -> usize {
        64
    }
    fn batch_timeout_ms(&self) -> u64 {
        500
    }
    fn enable_durable(&self) -> bool {
        true
    }
    fn deliver_from_new(&self) -> bool {
        // 这个消费者订阅的 subject 从一条变成两条，durable 名字里含 subject 列表，
        // 于是会新建一个 durable。流里留着几十万条历史，DeliverAll 会把它们全部重放，
        // 而未读自增不是幂等的——会把未读数写坏。这里只关心新增量。
        true
    }
    fn stream_specs(&self) -> Vec<NatsStreamSpec> {
        self.stream_specs.clone()
    }
}

impl KafkaProducerConfig for ReadReceiptConsumerConfig {
    fn kafka_brokers(&self) -> Vec<String> {
        self.kafka_brokers.clone()
    }

    fn kafka_client_id(&self) -> &str {
        &self.kafka_client_id
    }
}

impl KafkaConsumerConfig for ReadReceiptConsumerConfig {
    fn kafka_consumer_group(&self) -> &str {
        &self.group
    }
}

struct ConversationEnsureConsumerConfig {
    url: String,
    group: String,
    #[allow(dead_code)]
    subject: String,
    stream_specs: Vec<NatsStreamSpec>,
    kafka_brokers: Vec<String>,
    kafka_client_id: String,
}

impl NatsConsumerConfig for ConversationEnsureConsumerConfig {
    fn nats_url(&self) -> &str {
        &self.url
    }
    fn consumer_group(&self) -> &str {
        &self.group
    }
    fn enable_manual_ack(&self) -> bool {
        true
    }
    fn batch_size(&self) -> usize {
        64
    }
    fn batch_timeout_ms(&self) -> u64 {
        500
    }
    fn enable_durable(&self) -> bool {
        true
    }
    fn stream_specs(&self) -> Vec<NatsStreamSpec> {
        self.stream_specs.clone()
    }
}

impl KafkaProducerConfig for ConversationEnsureConsumerConfig {
    fn kafka_brokers(&self) -> Vec<String> {
        self.kafka_brokers.clone()
    }

    fn kafka_client_id(&self) -> &str {
        &self.kafka_client_id
    }
}

impl KafkaConsumerConfig for ConversationEnsureConsumerConfig {
    fn kafka_consumer_group(&self) -> &str {
        &self.group
    }
}

/// 一条会话事件订阅：拉取端、失败结算与日志用的名字。
pub struct MqEventFeed {
    fetcher: tokio::sync::Mutex<Box<dyn MessageFetcher + Send>>,
    /// 消费循环与结算日志里的事件种类（`ReadReceipt`、`ConversationEnsure`）。
    kind: &'static str,
    /// 消费循环日志里的消费者名（`read-receipt`、`conversation-ensure`）。
    consumer: &'static str,
    subject: String,
    failure: FailureSettlement,
}

impl MqEventFeed {
    /// 已读回执订阅：已读事件与消息本体两个 subject，一个消费组。
    pub async fn read_receipt(config: &ConversationMqSettings) -> Result<Self> {
        let url = config
            .jetstream_url
            .as_deref()
            .unwrap_or("nats://127.0.0.1:24222");
        let subject = config
            .jetstream_events_subject
            .as_deref()
            .or(config.jetstream_operation_subject.as_deref())
            .unwrap_or(TOPIC_MESSAGE_EVENTS);
        let group = config
            .jetstream_group
            .as_deref()
            .unwrap_or(CONVERSATION_READ_RECEIPT_GROUP_DEFAULT);

        // 会话摘要（last_message_seq / 未读）要靠**消息**事件推进，而消息走的是
        // TOPIC_MESSAGE_CREATED；这里原本只订阅 TOPIC_MESSAGE_EVENTS，
        // 后者只承载已读/撤回/编辑这类"事件记录"，从来不带 Message 载荷。
        // 少订阅这一条的后果是 conversations.last_message_seq 永远为 NULL，
        // 客户端会话列表的预览永远慢一拍（线上实测）。
        //
        // 用"多订阅一条已有 subject"而不是"多发一份消息事件"：JetStream 里多个消费组
        // 共享同一份已存储的消息，不增加任何发布量。
        let subjects = vec![subject.to_string(), TOPIC_MESSAGE_CREATED.to_string()];

        let consumer_config = ReadReceiptConsumerConfig {
            url: url.to_string(),
            group: group.to_string(),
            subject: subject.to_string(),
            stream_specs: config.jetstream_stream_specs.clone(),
            kafka_brokers: config.kafka_brokers.clone(),
            kafka_client_id: config.kafka_client_id.clone(),
        };

        let fetcher: Box<dyn MessageFetcher + Send> = match config.mq_backend.as_str() {
            "kafka" => Box::new(
                KafkaMessageFetcher::new(&consumer_config, subjects.clone()).map_err(|e| {
                    map_infra_error(e, ErrorCode::ConfigurationError, "build Kafka consumer")
                })?,
            ),
            "nats" => Box::new(
                NatsMessageFetcher::new(&consumer_config, subjects.clone())
                    .await
                    .map_err(|e| {
                        map_infra_error(
                            e,
                            ErrorCode::ConfigurationError,
                            "build JetStream consumer",
                        )
                    })?,
            ),
            other => {
                return Err(ErrorBuilder::new(
                    ErrorCode::ConfigurationError,
                    format!("unsupported mq backend: {other}"),
                )
                .build_error());
            }
        };

        info!(
            subjects = ?subjects,
            group = %group,
            "Conversation event consumer subscribed"
        );
        let dead_letter =
            dead_letter_publisher(config.mq_backend.as_str(), url, READ_RECEIPT_DLQ_SUBJECT).await;

        Ok(Self {
            fetcher: tokio::sync::Mutex::new(fetcher),
            kind: "ReadReceipt",
            consumer: "read-receipt",
            subject: subject.to_string(),
            failure: FailureSettlement::new(dead_letter),
        })
    }

    /// 会话确保订阅。
    pub async fn conversation_ensure(config: &ConversationMqSettings) -> Result<Self> {
        let url = config
            .jetstream_url
            .as_deref()
            .unwrap_or("nats://127.0.0.1:24222");
        let subject = config
            .jetstream_ensure_subject
            .as_deref()
            .unwrap_or(TOPIC_CONVERSATION_ENSURE);
        let group = config
            .jetstream_ensure_group
            .as_deref()
            .unwrap_or("conversation-ensure");

        let consumer_config = ConversationEnsureConsumerConfig {
            url: url.to_string(),
            group: group.to_string(),
            subject: subject.to_string(),
            stream_specs: config.jetstream_stream_specs.clone(),
            kafka_brokers: config.kafka_brokers.clone(),
            kafka_client_id: config.kafka_client_id.clone(),
        };

        let fetcher: Box<dyn MessageFetcher + Send> = match config.mq_backend.as_str() {
            "kafka" => Box::new(
                KafkaMessageFetcher::new(&consumer_config, vec![subject.to_string()]).map_err(
                    |e| {
                        map_infra_error(
                            e,
                            ErrorCode::ConfigurationError,
                            "build Kafka consumer for ensure",
                        )
                    },
                )?,
            ),
            "nats" => Box::new(
                NatsMessageFetcher::new(&consumer_config, vec![subject.to_string()])
                    .await
                    .map_err(|e| {
                        map_infra_error(
                            e,
                            ErrorCode::ConfigurationError,
                            "build JetStream consumer for ensure",
                        )
                    })?,
            ),
            other => {
                return Err(ErrorBuilder::new(
                    ErrorCode::ConfigurationError,
                    format!("unsupported mq backend: {other}"),
                )
                .build_error());
            }
        };

        info!(
            subject = %subject,
            group = %group,
            "ConversationEnsure event consumer subscribed"
        );
        let dead_letter = dead_letter_publisher(
            config.mq_backend.as_str(),
            url,
            CONVERSATION_ENSURE_DLQ_SUBJECT,
        )
        .await;

        Ok(Self {
            fetcher: tokio::sync::Mutex::new(fetcher),
            kind: "ConversationEnsure",
            consumer: "conversation-ensure",
            subject: subject.to_string(),
            failure: FailureSettlement::new(dead_letter),
        })
    }

    /// 消费循环：每条消息的载荷与传输层租户交给 `process`，按结果结算；`shutdown` 完成即退出
    /// （见 [`consume_until`]、[`settle_message`]）。
    pub async fn run_until<F, Fut>(&self, shutdown: impl Future<Output = ()>, process: F)
    where
        F: Fn(Vec<u8>, Option<String>) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        info!(subject = %self.subject, "{} consumer loop started", self.kind);
        consume_until(self.consumer, &self.fetcher, shutdown, |message| {
            settle_message(self.kind, message, &self.failure, &process)
        })
        .await;
    }
}

#[cfg(test)]
mod shutdown_tests;

#[cfg(test)]
mod settle_tests;
