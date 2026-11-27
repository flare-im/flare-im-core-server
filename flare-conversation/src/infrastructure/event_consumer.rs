//! JetStream 事件消费者
//!
//! - ReadReceipt：消费 TOPIC_MESSAGE_EVENTS（与 Orchestrator `publish_domain_event` 对齐）
//! - ConversationEnsure：消费 TOPIC_CONVERSATION_ENSURE（与 Orchestrator `publish_conversation_ensure` 对齐）
//!
//! 注意：事件 topic 仅接受 **protobuf MqEnvelope**（`payload_kind=Event`）。
//!
//! 事件属于哪个租户只看生产方写进事件的租户声明（见 [`resolve_event_tenant`]），取不到就拒绝，
//! 不落到默认租户。

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use flare_im_core_contracts::tenant::normalize_tenant_id;
use flare_im_server_runtime::context::Context;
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
use flare_proto::common::event::Payload;
use flare_proto::common::{Event, EventType, MqEnvelope, MqPayloadKind, mq_envelope};
use prost::Message as _;
use tracing::{debug, error, info, warn};

use flare_im_core_contracts::constants::groups::CONVERSATION_READ_RECEIPT_GROUP_DEFAULT;
use flare_im_core_contracts::constants::topics::{
    TOPIC_CONVERSATION_ENSURE, TOPIC_MESSAGE_CREATED, TOPIC_MESSAGE_EVENTS,
};

use crate::domain::model::{ConversationParticipant, ConversationType, ConversationVisibility};
use crate::domain::service::ConversationDomainService;
use crate::infrastructure::persistence::PostgresConversationRepository;
use crate::infrastructure::persistence::redis_presence::RedisPresenceRepository;
use crate::infrastructure::rpc::StorageReaderClient;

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

/// The domain service the consumers apply events to: over the production stores.
type ConsumerDomainService = ConversationDomainService<
    PostgresConversationRepository,
    RedisPresenceRepository,
    StorageReaderClient,
>;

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

/// 事件没有可用租户时进死信的原因（见 [`resolve_event_tenant`]）。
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

const CONVERSATION_ENSURE_NAMESPACE: &str = "flare.core";
const CONVERSATION_ENSURE_EVENT_NAME: &str = "conversation.ensure";
const CONVERSATION_ENSURE_EVENT_VERSION: &str = "1";

/// 租户头。消息与事件的生产方（`MqPushRepository` 的 `build_headers_from_ctx`）从发送方已验证的
/// 上下文写入，信封头与传输层消息头各一份。
const TENANT_HEADER: &str = "x-tenant-id";
/// 会话确保事件的发布方（message-ingest）在信封头里用的租户键。
const ENSURE_TENANT_HEADER: &str = "tenant_id";

/// 从一条事件的各处租户声明定出它属于哪个租户。
///
/// 生产方把发送方已验证上下文里的租户同时写进信封头与传输层消息头（会话确保事件另有载荷字段）。
/// 这里取其中非空的几处，按 `normalize_tenant_id` 归一后必须一致；一处都没有或彼此不一致时返回
/// `MessageFormatError`，消费者据此直接投死信流并记 ERROR（见 [`permanent_rejection`]），不落到
/// 默认租户。错误里只写来源，不写租户取值。
///
/// 以前这里写死 `"0"`（会话确保在载荷缺租户时也落到 `"0"`）：非 0 租户的会话 seq 与持久化未读
/// 从不推进；单聊会话 ID 只由两名用户 id 推出、不含租户，同一 user_id 对出现在两个租户时，非 0
/// 租户的事件还会改写租户 0 中同 ID 会话的 seq、未读与已读游标（W9-S3 F1）。
fn resolve_event_tenant(declared: &[(&'static str, Option<&str>)]) -> Result<String> {
    let mut resolved: Option<(&'static str, String)> = None;
    for &(source, value) in declared {
        let Some(value) = value.map(str::trim).filter(|value| !value.is_empty()) else {
            continue;
        };
        let tenant = normalize_tenant_id(value);
        match &resolved {
            None => resolved = Some((source, tenant)),
            Some((first, existing)) if *existing != tenant => {
                return Err(ErrorBuilder::new(
                    ErrorCode::MessageFormatError,
                    "conversation event carries conflicting tenants",
                )
                .details(format!("{first} and {source} disagree"))
                .build_error());
            }
            Some(_) => {}
        }
    }
    resolved.map(|(_, tenant)| tenant).ok_or_else(|| {
        ErrorBuilder::new(
            ErrorCode::MessageFormatError,
            "conversation event carries no tenant",
        )
        .details("no tenant in envelope headers, transport headers or payload")
        .build_error()
    })
}

/// 消息与已读事件的租户：信封头与传输层消息头。
fn message_event_tenant(
    envelope_headers: &HashMap<String, String>,
    transport_tenant: Option<&str>,
) -> Result<String> {
    resolve_event_tenant(&[
        (
            "envelope x-tenant-id",
            envelope_headers.get(TENANT_HEADER).map(String::as_str),
        ),
        (
            "envelope tenant_id",
            envelope_headers
                .get(ENSURE_TENANT_HEADER)
                .map(String::as_str),
        ),
        ("transport x-tenant-id", transport_tenant),
    ])
}

/// 会话事件的处理：解码、定租户、交给领域服务。与 broker 无关，两个消费者共用，真库用例也直接
/// 驱动它。
pub struct ConversationEventHandler {
    domain_service: Arc<ConsumerDomainService>,
}

impl ConversationEventHandler {
    pub fn new(domain_service: Arc<ConsumerDomainService>) -> Self {
        Self { domain_service }
    }

    /// `TOPIC_MESSAGE_EVENTS` 上的已读事件与 `TOPIC_MESSAGE_CREATED` 上的消息本体：推进成员已读
    /// 游标、会话 `last_message_seq` 与成员未读。`transport_tenant` 是传输层消息头里的租户。
    ///
    /// 要写库的事件取不到租户或几处租户不一致时返回 `MessageFormatError`，不写任何租户；不处理的
    /// 事件（其他类型、缺会话 ID 或 seq）照旧跳过。
    pub async fn handle_message_event(
        &self,
        raw: &[u8],
        transport_tenant: Option<&str>,
    ) -> Result<()> {
        let Some(DecodedMessageEvent {
            event,
            envelope_headers,
        }) = decode_message_event(raw)?
        else {
            return Ok(());
        };

        match event.payload.as_ref() {
            Some(Payload::Read(read)) => {
                let conversation_id = event.conversation_id.as_str();
                if conversation_id.is_empty() {
                    debug!("ReadReceipt with empty conversation_id, skip");
                    return Ok(());
                }

                let user_id = read.user_id.as_str();
                if user_id.is_empty() {
                    debug!("ReadReceipt with empty user_id, skip");
                    return Ok(());
                }

                let Some(read_seq) = read_seq_for_conversation_cursor(read.read_seq) else {
                    debug!(
                        conversation_id = %conversation_id,
                        user_id = %user_id,
                        message_id_count = read.message_ids.len(),
                        "ReadReceipt without positive read_seq does not advance conversation read cursor"
                    );
                    return Ok(());
                };

                let tenant_id = message_event_tenant(&envelope_headers, transport_tenant)?;
                let ctx = Context::root()
                    .with_tenant_id(tenant_id)
                    .with_user_id(user_id);

                self.domain_service
                    .mark_as_read(&ctx, conversation_id, read_seq)
                    .await?;

                debug!(
                    conversation_id = %conversation_id,
                    user_id = %user_id,
                    read_seq = read_seq,
                    "Unread updated from ReadReceipt"
                );
            }
            Some(Payload::Message(msg)) => {
                let conversation_id = if event.conversation_id.is_empty() {
                    msg.conversation_id.as_str()
                } else {
                    event.conversation_id.as_str()
                };
                if conversation_id.is_empty() {
                    debug!("Message event with empty conversation_id, skip");
                    return Ok(());
                }
                let sender_id = msg.sender_id.as_str();
                if sender_id.is_empty() {
                    debug!("Message event with empty sender_id, skip");
                    return Ok(());
                }
                let seq = msg.conversation_seq as i64;
                if seq <= 0 {
                    debug!(conversation_id = %conversation_id, seq, "Message event with invalid seq, skip");
                    return Ok(());
                }

                let tenant_id = message_event_tenant(&envelope_headers, transport_tenant)?;
                let ctx = Context::root().with_tenant_id(tenant_id);
                self.domain_service
                    .apply_message_event(&ctx, conversation_id, sender_id, seq, msg.status)
                    .await?;
                debug!(
                    conversation_id = %conversation_id,
                    sender_id = %sender_id,
                    seq,
                    status = msg.status,
                    "Unread increment applied from message event"
                );
            }
            // A message recalled or deleted for everyone stops counting as unread: the members
            // who had not read it get their unread recomputed without it.
            Some(Payload::Recall(_)) | Some(Payload::Delete(_)) => {
                let Some(server_msg_id) = retracted_message(&event) else {
                    return Ok(());
                };
                let conversation_id = event.conversation_id.as_str();
                if conversation_id.is_empty() || server_msg_id.trim().is_empty() {
                    debug!("Retraction without conversation or message id, skip");
                    return Ok(());
                }
                let tenant_id = message_event_tenant(&envelope_headers, transport_tenant)?;
                let ctx = Context::root().with_tenant_id(tenant_id);
                self.domain_service
                    .retract_message_unread(&ctx, conversation_id, server_msg_id)
                    .await?;
                debug!(
                    conversation_id = %conversation_id,
                    server_msg_id = %server_msg_id,
                    "Unread recomputed after a retracted message"
                );
            }
            _ => {}
        }
        Ok(())
    }

    /// `TOPIC_CONVERSATION_ENSURE` 上的会话确保事件：幂等建会话。租户取载荷字段、信封头与传输层
    /// 消息头中一致的那个，取不到或不一致时返回 `MessageFormatError`，不建会话。
    pub async fn handle_conversation_ensure(
        &self,
        raw: &[u8],
        transport_tenant: Option<&str>,
    ) -> Result<()> {
        let Some(DecodedConversationEnsure {
            conversation_id,
            payload: ensure_payload,
            envelope_headers,
        }) = decode_conversation_ensure(raw)?
        else {
            return Ok(());
        };

        if conversation_id.is_empty() {
            debug!("ConversationEnsure with empty conversation_id, skip");
            return Ok(());
        }

        let tenant_id = resolve_event_tenant(&[
            ("payload tenant_id", Some(ensure_payload.tenant_id.as_str())),
            (
                "envelope tenant_id",
                envelope_headers
                    .get(ENSURE_TENANT_HEADER)
                    .map(String::as_str),
            ),
            (
                "envelope x-tenant-id",
                envelope_headers.get(TENANT_HEADER).map(String::as_str),
            ),
            ("transport x-tenant-id", transport_tenant),
        ])?;

        let participants: Vec<ConversationParticipant> = ensure_payload
            .participants
            .into_iter()
            .map(|user_id| ConversationParticipant {
                user_id,
                roles: vec![],
                muted: false,
                pinned: false,
                attributes: HashMap::new(),
                // 建会话时的初始成员无历史下限：他们本来就在场，没有「入群前」可言。
                visible_from_seq: 0,
                mention_only: false,
            })
            .collect();

        let mut attributes = HashMap::new();
        attributes.insert("conversation_id".to_string(), conversation_id.clone());

        let ctx = Context::root().with_tenant_id(tenant_id);

        self.domain_service
            .create_conversation(
                &ctx,
                ConversationType::from_int(ensure_payload.conversation_type),
                ensure_payload.business_type,
                participants,
                attributes,
                ConversationVisibility::Private,
                ensure_payload.channel_id,
            )
            .await?;

        debug!(
            conversation_id = %conversation_id,
            "Conversation ensured from event (async)"
        );
        Ok(())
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

/// ReadReceipt 事件消费者：仅处理 EVENT_READ_RECEIPT，调用 mark_as_read 更新未读数
pub struct ReadReceiptEventConsumer {
    fetcher: tokio::sync::Mutex<Box<dyn MessageFetcher + Send>>,
    handler: ConversationEventHandler,
    subject: String,
    failure: FailureSettlement,
}

impl ReadReceiptEventConsumer {
    pub async fn new(
        config: &ConversationMqSettings,
        domain_service: Arc<ConsumerDomainService>,
    ) -> Result<Self> {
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
            handler: ConversationEventHandler::new(domain_service),
            subject: subject.to_string(),
            failure: FailureSettlement::new(dead_letter),
        })
    }

    /// 消费循环：只处理 payload 为 Read 的事件，`shutdown` 完成即退出（见 [`consume_until`]）。
    pub async fn run_until(&self, shutdown: impl Future<Output = ()>) -> Result<()> {
        info!(subject = %self.subject, "ReadReceipt consumer loop started");
        consume_until("read-receipt", &self.fetcher, shutdown, |message| {
            settle_message(
                "ReadReceipt",
                message,
                &self.failure,
                |payload, transport_tenant| async move {
                    self.handler
                        .handle_message_event(&payload, transport_tenant.as_deref())
                        .await
                },
            )
        })
        .await;
        Ok(())
    }
}

fn read_seq_for_conversation_cursor(read_seq: u64) -> Option<i64> {
    if read_seq == 0 {
        None
    } else {
        Some(i64::try_from(read_seq).unwrap_or(i64::MAX))
    }
}

/// 解出的消息或已读事件，连同信封头（租户声明之一，见 [`message_event_tenant`]）。
struct DecodedMessageEvent {
    event: Event,
    envelope_headers: HashMap<String, String>,
}

fn decode_message_event(raw: &[u8]) -> Result<Option<DecodedMessageEvent>> {
    let mq = MqEnvelope::decode(raw)
        .map_err(|e| map_infra_error(e, ErrorCode::DeserializationError, "decode MqEnvelope"))?;
    let envelope_headers = mq.headers;

    let event = match mq.payload {
        // TOPIC_MESSAGE_EVENTS 上的"事件记录"（已读 / 撤回 / 编辑）。
        Some(mq_envelope::Payload::Event(event))
            if mq.payload_kind == MqPayloadKind::Event as i32 =>
        {
            matches_supported_event(&event).then_some(event)
        }
        // TOPIC_MESSAGE_CREATED 上的消息本体：信封直接装 Message，不套 Event。
        // 包成 Event 交给同一个处理分支，避免把处理逻辑写两遍。
        Some(mq_envelope::Payload::Message(message)) => Some(Event {
            conversation_id: message.conversation_id.clone(),
            conversation_seq: message.conversation_seq,
            payload: Some(Payload::Message(message)),
            ..Default::default()
        }),
        _ => None,
    };
    Ok(event.map(|event| DecodedMessageEvent {
        event,
        envelope_headers,
    }))
}

/// 解出的会话确保事件，连同信封头（租户声明之一）。
struct DecodedConversationEnsure {
    conversation_id: String,
    payload: ConversationEnsurePayload,
    envelope_headers: HashMap<String, String>,
}

fn decode_conversation_ensure(raw: &[u8]) -> Result<Option<DecodedConversationEnsure>> {
    let mq = MqEnvelope::decode(raw).map_err(|e| {
        map_infra_error(
            e,
            ErrorCode::DeserializationError,
            "decode ConversationEnsure MqEnvelope",
        )
    })?;

    if mq.payload_kind != MqPayloadKind::Event as i32 {
        return Ok(None);
    }

    let Some(mq_envelope::Payload::Event(event)) = mq.payload else {
        return Ok(None);
    };
    if event.r#type != EventType::EventCustom as i32 {
        return Ok(None);
    }

    let conversation_id = if event.conversation_id.trim().is_empty() {
        mq.conversation_id
    } else {
        event.conversation_id.clone()
    };

    let Some(Payload::Custom(custom)) = event.payload else {
        return Ok(None);
    };
    if custom.namespace != CONVERSATION_ENSURE_NAMESPACE
        || custom.name != CONVERSATION_ENSURE_EVENT_NAME
        || custom.version != CONVERSATION_ENSURE_EVENT_VERSION
    {
        return Ok(None);
    }

    let ensure_payload: ConversationEnsurePayload = serde_json::from_slice(&custom.payload)
        .map_err(|e| map_infra_error(e, ErrorCode::DeserializationError, "parse ensure"))?;

    Ok(Some(DecodedConversationEnsure {
        conversation_id,
        payload: ensure_payload,
        envelope_headers: mq.headers,
    }))
}

fn matches_supported_event(event: &Event) -> bool {
    event.r#type == EventType::EventReadReceipt as i32
        || event.r#type == EventType::EventMessage as i32
        || matches!(
            event.payload,
            Some(Payload::Read(_)) | Some(Payload::Message(_))
        )
        || retracted_message(event).is_some()
}

/// The message an event takes away from everyone: a recall, or a delete for the whole
/// conversation (a hard delete without a scope is one). A delete for one user's own view changes
/// nobody's unread and is not a retraction.
fn retracted_message(event: &Event) -> Option<&str> {
    use flare_proto::common::{DeleteScope, DeleteType};
    match event.payload.as_ref()? {
        Payload::Recall(recall) => Some(recall.server_msg_id.as_str()),
        Payload::Delete(delete) => {
            let hard = delete.delete_type == Some(DeleteType::Hard as i32);
            let global = match delete.scope {
                Some(scope) => scope == DeleteScope::ConversationGlobal as i32,
                None => hard,
            };
            global.then_some(delete.server_msg_id.as_str())
        }
        _ => None,
    }
}

// -----------------------------------------------------------------------------
// ConversationEnsure 消费者（Orchestrator 异步会话创建）
// -----------------------------------------------------------------------------

#[derive(serde::Deserialize, serde::Serialize)]
struct ConversationEnsurePayload {
    #[serde(default)]
    tenant_id: String,
    conversation_type: i32,
    business_type: String,
    participants: Vec<String>,
    /// 非单聊时与消息 channel_id 一致；单聊应为空（由读路径组装对端）
    #[serde(default)]
    channel_id: String,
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

/// 会话确保事件消费者：消费 conversation.ensure 事件，幂等创建会话
pub struct ConversationEnsureEventConsumer {
    fetcher: tokio::sync::Mutex<Box<dyn MessageFetcher + Send>>,
    handler: ConversationEventHandler,
    subject: String,
    failure: FailureSettlement,
}

impl ConversationEnsureEventConsumer {
    pub async fn new(
        config: &ConversationMqSettings,
        domain_service: Arc<ConsumerDomainService>,
    ) -> Result<Self> {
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
            handler: ConversationEventHandler::new(domain_service),
            subject: subject.to_string(),
            failure: FailureSettlement::new(dead_letter),
        })
    }

    /// 消费循环，`shutdown` 完成即退出（见 [`consume_until`]）。
    pub async fn run_until(&self, shutdown: impl Future<Output = ()>) -> Result<()> {
        info!(subject = %self.subject, "ConversationEnsure consumer loop started");
        consume_until("conversation-ensure", &self.fetcher, shutdown, |message| {
            settle_message(
                "ConversationEnsure",
                message,
                &self.failure,
                |payload, transport_tenant| async move {
                    self.handler
                        .handle_conversation_ensure(&payload, transport_tenant.as_deref())
                        .await
                },
            )
        })
        .await;
        Ok(())
    }
}

#[cfg(test)]
mod shutdown_tests;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod settle_tests;
