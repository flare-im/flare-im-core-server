//! 处理失败的结算：退避重投、耗尽或解不开时进 DLQ（W9 ②，与 W8-C 的消费者一致）。

use std::io::Write;
use std::sync::Mutex as StdMutex;

use flare_im_server_runtime::context::Context;
use flare_im_server_runtime::mq::consumer::{ConsumerError, ContentType, MessageContext};

use super::*;

#[derive(Debug, Clone, PartialEq, Eq)]
enum Settled {
    Ack,
    Nack,
    NackAfter(Duration),
    Term,
}

#[derive(Default)]
struct RecordingAck(StdMutex<Vec<Settled>>);

#[async_trait::async_trait]
impl MessageAck for RecordingAck {
    async fn ack(&self) -> std::result::Result<(), ConsumerError> {
        self.0.lock().unwrap().push(Settled::Ack);
        Ok(())
    }
    async fn nack(&self) -> std::result::Result<(), ConsumerError> {
        self.0.lock().unwrap().push(Settled::Nack);
        Ok(())
    }
    async fn term(&self) -> std::result::Result<(), ConsumerError> {
        self.0.lock().unwrap().push(Settled::Term);
        Ok(())
    }
    async fn nack_with_delay(&self, delay: Duration) -> std::result::Result<(), ConsumerError> {
        self.0.lock().unwrap().push(Settled::NackAfter(delay));
        Ok(())
    }
}

/// 记下投递的死信（原 topic、失败原因、重试次数）；`fail` 时投递失败。
#[derive(Default)]
struct RecordingDeadLetters {
    fail: bool,
    published: StdMutex<Vec<(String, String, u32)>>,
}

#[async_trait::async_trait]
impl DeadLetterPublisher for RecordingDeadLetters {
    async fn publish_dead_letter(
        &self,
        message: &MqMessage,
        failure: FailureContext,
    ) -> std::result::Result<(), ConsumerError> {
        if self.fail {
            return Err(ConsumerError::DeadLetter("dlq stream unavailable".into()));
        }
        self.published.lock().unwrap().push((
            message.context.topic.clone(),
            failure.reason,
            failure.retry_count,
        ));
        Ok(())
    }
}

fn delivery(retry_count: u32) -> (MqMessage, Arc<RecordingAck>) {
    let ack = Arc::new(RecordingAck::default());
    let mut context = MessageContext::new(
        Arc::new(Context::with_request_id("req-settle")),
        TOPIC_MESSAGE_EVENTS.to_string(),
    );
    context.retry_count = retry_count;
    let message = MqMessage::new(b"payload".to_vec(), ContentType::Protobuf, context)
        .with_ack_handle(ack.clone());
    (message, ack)
}

fn settlement(dlq: Arc<RecordingDeadLetters>) -> FailureSettlement {
    FailureSettlement::new(Some(dlq))
}

async fn settle(
    retry_count: u32,
    failure: &FailureSettlement,
    outcome: fn() -> Result<()>,
) -> Vec<Settled> {
    let (message, ack) = delivery(retry_count);
    settle_message(
        "Test",
        message,
        failure,
        |_payload, _transport_tenant| async move { outcome() },
    )
    .await;
    ack.0.lock().unwrap().clone()
}

fn database_down() -> Result<()> {
    Err(ErrorBuilder::new(ErrorCode::DatabaseError, "connection refused").build_error())
}

fn undecodable() -> Result<()> {
    Err(ErrorBuilder::new(ErrorCode::DeserializationError, "decode MqEnvelope").build_error())
}

/// 事件没有可用租户时 `interface::consumer` 的租户解析给出的错误（`MessageFormatError`）。
fn tenantless() -> Result<()> {
    Err(ErrorBuilder::new(
        ErrorCode::MessageFormatError,
        "conversation event carries no tenant",
    )
    .build_error())
}

fn ok() -> Result<()> {
    Ok(())
}

/// 下游暂时失败：按 1 s 起翻倍、封顶 15 s 的延迟 NAK，不立即重投、不进 DLQ。
#[tokio::test]
async fn a_failed_event_is_redelivered_after_backoff_not_immediately() {
    let dlq = Arc::new(RecordingDeadLetters::default());
    let failure = settlement(dlq.clone());
    for (retry_count, delay) in [(0, 1), (1, 2), (3, 8), (4, 15), (11, 15)] {
        assert_eq!(
            settle(retry_count, &failure, database_down).await,
            vec![Settled::NackAfter(Duration::from_secs(delay))],
            "retry_count {retry_count}"
        );
    }
    assert!(dlq.published.lock().unwrap().is_empty());
}

/// 12 次重试用完（第 13 次投递仍失败）：投死信流再 term，不再留在原流里等 JetStream 停投。
#[tokio::test]
async fn exhausted_retries_go_to_the_dlq_then_term() {
    let dlq = Arc::new(RecordingDeadLetters::default());
    let failure = settlement(dlq.clone());
    assert_eq!(
        settle(12, &failure, database_down).await,
        vec![Settled::Term]
    );
    assert_eq!(
        *dlq.published.lock().unwrap(),
        vec![(
            TOPIC_MESSAGE_EVENTS.to_string(),
            "conversation event retries exhausted".to_string(),
            12
        )]
    );
}

/// 载荷解不开，重投也不会好：首投失败就进 DLQ。
#[tokio::test]
async fn an_undecodable_event_goes_straight_to_the_dlq() {
    let dlq = Arc::new(RecordingDeadLetters::default());
    let failure = settlement(dlq.clone());
    assert_eq!(settle(0, &failure, undecodable).await, vec![Settled::Term]);
    assert_eq!(dlq.published.lock().unwrap().len(), 1);
    assert_eq!(
        dlq.published.lock().unwrap()[0].1,
        "undecodable conversation event"
    );
}

/// 没有租户的事件重投也不会有租户：首投就进 DLQ 并写明原因，不按退避重投 12 次，也不落到
/// 默认租户（W9-S3 F1）。
#[tokio::test]
async fn a_tenantless_event_goes_straight_to_the_dlq() {
    let dlq = Arc::new(RecordingDeadLetters::default());
    let failure = settlement(dlq.clone());
    assert_eq!(settle(0, &failure, tenantless).await, vec![Settled::Term]);
    assert_eq!(
        *dlq.published.lock().unwrap(),
        vec![(
            TOPIC_MESSAGE_EVENTS.to_string(),
            TENANT_REJECTION_REASON.to_string(),
            0
        )]
    );
}

/// 传输层消息头里的租户（拉取端已解进消息上下文）原样交给处理函数。
#[tokio::test]
async fn the_transport_tenant_reaches_the_processor() {
    let ack = Arc::new(RecordingAck::default());
    let context = MessageContext::new(
        Arc::new(Context::with_request_id("req-tenant").with_tenant_id("tenant-a")),
        TOPIC_MESSAGE_EVENTS.to_string(),
    );
    let message = MqMessage::new(b"payload".to_vec(), ContentType::Protobuf, context)
        .with_ack_handle(ack.clone());
    let seen = Arc::new(StdMutex::new(None));
    let record = Arc::clone(&seen);
    settle_message(
        "Test",
        message,
        &settlement(Arc::new(RecordingDeadLetters::default())),
        |_payload, transport_tenant| async move {
            *record.lock().unwrap() = transport_tenant;
            Ok(())
        },
    )
    .await;
    assert_eq!(seen.lock().unwrap().as_deref(), Some("tenant-a"));
    assert_eq!(*ack.0.lock().unwrap(), vec![Settled::Ack]);
}

/// 死信投递失败：按退避 NAK，消息留在原流里，不 term（否则就丢了）。
#[tokio::test]
async fn a_failed_dlq_publish_keeps_the_event_in_the_stream() {
    let dlq = Arc::new(RecordingDeadLetters {
        fail: true,
        ..Default::default()
    });
    let failure = settlement(dlq);
    assert_eq!(
        settle(12, &failure, database_down).await,
        vec![Settled::NackAfter(Duration::from_secs(15))]
    );
}

#[derive(Clone, Default)]
struct Captured(Arc<StdMutex<Vec<u8>>>);

impl Write for Captured {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buffer);
        Ok(buffer.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// 成功即 ack；重投后才成功的事件记一行 INFO（以前只看得出它没进 DLQ）。
#[tokio::test]
async fn success_acks_and_reports_a_redelivered_success() {
    let captured = Captured::default();
    let writer = captured.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .with_ansi(false)
        .with_max_level(tracing::Level::INFO)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let failure = settlement(Arc::new(RecordingDeadLetters::default()));
    assert_eq!(settle(0, &failure, ok).await, vec![Settled::Ack]);
    let first = String::from_utf8_lossy(&captured.0.lock().unwrap()).into_owned();
    assert!(!first.contains("after broker redelivery"), "{first}");

    assert_eq!(settle(3, &failure, ok).await, vec![Settled::Ack]);
    let logs = String::from_utf8_lossy(&captured.0.lock().unwrap()).into_owned();
    assert!(
        logs.contains("Test event processed after broker redelivery"),
        "{logs}"
    );
    assert!(logs.contains("retry_count=3"), "{logs}");
}

/// 门禁：两个消费者的重试预算覆盖下游停机与重启窗口，首投加全部重试落在各自 JetStream
/// 消费者的 `max_deliver` 之内；死信 subject 在死信流内、不被任何消费者重新订阅。
#[test]
fn retry_budget_spans_a_restart_window_inside_max_deliver() {
    let read_receipt = ReadReceiptConsumerConfig {
        url: String::new(),
        group: String::new(),
        subject: String::new(),
        stream_specs: Vec::new(),
        kafka_brokers: Vec::new(),
        kafka_client_id: String::new(),
    };
    let ensure = ConversationEnsureConsumerConfig {
        url: String::new(),
        group: String::new(),
        subject: String::new(),
        stream_specs: Vec::new(),
        kafka_brokers: Vec::new(),
        kafka_client_id: String::new(),
    };
    for max_deliver in [read_receipt.max_deliver(), ensure.max_deliver()] {
        let window = flare_im_core_service_kit::consumer_retry::check_downstream_outage_retry(
            &consumer_retry_config(),
            max_deliver,
        )
        .unwrap_or_else(|error| panic!("conversation retry budget: {error}"));
        assert_eq!(window, Duration::from_secs(135));
    }
    assert!(consumer_retry_config().enable_dlq);

    let dlq_stream = dlq_stream_spec();
    for subject in [READ_RECEIPT_DLQ_SUBJECT, CONVERSATION_ENSURE_DLQ_SUBJECT] {
        assert!(
            dlq_stream.subjects.iter().any(|pattern| {
                flare_im_server_runtime::mq::nats::subject_matches(pattern, subject)
            }),
            "{subject} must land in the DLQ stream"
        );
        for consumed in [
            TOPIC_MESSAGE_EVENTS,
            TOPIC_MESSAGE_CREATED,
            TOPIC_CONVERSATION_ENSURE,
        ] {
            assert_ne!(subject, consumed);
        }
    }
}
