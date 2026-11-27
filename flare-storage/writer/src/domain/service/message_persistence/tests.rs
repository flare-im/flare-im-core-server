use super::*;
use crate::domain::events::AckEvent;
use crate::domain::repository::{
    AckPublisher, ArchiveStoreRepository, EventStreamRepository, HotCacheRepository,
    MessageWriteLedgerRepository, MessageWriteStage, WalCleanupRepository,
};
use flare_im_core_contracts::message::Message;
use flare_im_core_contracts::timeline::TimelineMetadata;
use flare_im_server_runtime::context::Context;
use flare_im_server_runtime::error::Result as AnyhowResult;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

struct NoopRepository;

#[derive(Debug, Clone)]
struct RecordedLedgerStage {
    message_id: String,
    stage: MessageWriteStage,
    error: Option<String>,
}

struct RecordingWriteLedgerRepository {
    stages: Arc<Mutex<Vec<RecordedLedgerStage>>>,
}

impl MessageWriteLedgerRepository for RecordingWriteLedgerRepository {
    fn mark_stage<'a>(
        &'a self,
        _ctx: &'a Ctx,
        _tenant_id: &'a str,
        message_id: &'a str,
        stage: MessageWriteStage,
        error: Option<&'a str>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = AnyhowResult<()>> + Send + 'a>> {
        let stages = self.stages.clone();
        let message_id = message_id.to_string();
        let error = error.map(ToString::to_string);
        Box::pin(async move {
            stages
                .lock()
                .expect("recorded ledger lock")
                .push(RecordedLedgerStage {
                    message_id,
                    stage,
                    error,
                });
            Ok(())
        })
    }
}

impl HotCacheRepository for NoopRepository {
    async fn store_hot(&self, _ctx: &Ctx, _message: &Message) -> AnyhowResult<()> {
        Ok(())
    }
}

impl ArchiveStoreRepository for NoopRepository {
    async fn store_archive(&self, _ctx: &Ctx, _message: &Message) -> AnyhowResult<()> {
        Ok(())
    }
}

impl WalCleanupRepository for NoopRepository {
    async fn remove(&self, _ctx: &Ctx, _message_id: &str) -> AnyhowResult<()> {
        Ok(())
    }
}

impl AckPublisher for NoopRepository {
    async fn publish(&self, _ctx: &Ctx, _event: AckEvent<'_>) -> AnyhowResult<()> {
        Ok(())
    }
}

struct FailingEventStreamRepository;

impl EventStreamRepository for FailingEventStreamRepository {
    async fn append_event_to_stream(&self, _ctx: &Ctx, _event: &Event) -> AnyhowResult<()> {
        Err(flare_im_server_runtime::error::FlareError::system(
            "event stream unavailable".to_string(),
        ))
    }

    async fn match_stored_event(
        &self,
        _ctx: &Ctx,
        _event: &crate::domain::model::Event,
    ) -> AnyhowResult<crate::domain::repository::StoredEventMatch> {
        Ok(crate::domain::repository::StoredEventMatch::Absent)
    }
}

struct FailOnceEventStreamRepository {
    attempts: Arc<AtomicUsize>,
}

impl EventStreamRepository for FailOnceEventStreamRepository {
    async fn append_event_to_stream(&self, _ctx: &Ctx, _event: &Event) -> AnyhowResult<()> {
        if self.attempts.fetch_add(1, Ordering::SeqCst) == 0 {
            Err(flare_im_server_runtime::error::FlareError::system(
                "event stream unavailable on first attempt".to_string(),
            ))
        } else {
            Ok(())
        }
    }

    async fn match_stored_event(
        &self,
        _ctx: &Ctx,
        _event: &crate::domain::model::Event,
    ) -> AnyhowResult<crate::domain::repository::StoredEventMatch> {
        Ok(crate::domain::repository::StoredEventMatch::Absent)
    }
}

#[derive(Default)]
struct DurableArchiveRepository {
    stored: Mutex<std::collections::HashMap<String, Message>>,
    fail_once_on: Mutex<Option<String>>,
}
impl ArchiveStoreRepository for DurableArchiveRepository {
    async fn store_archive(&self, ctx: &Ctx, message: &Message) -> AnyhowResult<()> {
        self.archive_messages(ctx, std::slice::from_ref(message))
            .await
            .map(|_| ())
    }
    async fn archive_messages(
        &self,
        _ctx: &Ctx,
        messages: &[Message],
    ) -> AnyhowResult<ArchiveOutcome> {
        let mut stored = self.stored.lock().unwrap();
        let mut outcome = ArchiveOutcome::default();
        for message in messages {
            let mut failure = self.fail_once_on.lock().unwrap();
            if failure.as_deref() == Some(message.server_id.as_str()) {
                failure.take();
                return Err(flare_im_server_runtime::error::FlareError::system(
                    "partial archive failure",
                ));
            }
            if stored.contains_key(&message.server_id) {
                outcome.already_archived.push(message.server_id.clone());
            } else {
                stored.insert(message.server_id.clone(), message.clone());
            }
        }
        Ok(outcome)
    }
}

struct FailingHotCacheRepository;

impl HotCacheRepository for FailingHotCacheRepository {
    async fn store_hot(&self, _ctx: &Ctx, _message: &Message) -> AnyhowResult<()> {
        Err(flare_im_server_runtime::error::FlareError::system(
            "hot cache unavailable".to_string(),
        ))
    }
}

struct CountingHotCacheRepository {
    writes: Arc<AtomicUsize>,
}

impl HotCacheRepository for CountingHotCacheRepository {
    async fn store_hot(&self, _ctx: &Ctx, _message: &Message) -> AnyhowResult<()> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

struct CountingArchiveRepository {
    writes: Arc<AtomicUsize>,
}

impl ArchiveStoreRepository for CountingArchiveRepository {
    async fn store_archive(&self, _ctx: &Ctx, _message: &Message) -> AnyhowResult<()> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

struct FailingArchiveRepository;

impl ArchiveStoreRepository for FailingArchiveRepository {
    async fn store_archive(&self, _ctx: &Ctx, _message: &Message) -> AnyhowResult<()> {
        Err(flare_im_server_runtime::error::FlareError::system(
            "archive unavailable".to_string(),
        ))
    }
}

struct CountingEventStreamRepository {
    writes: Arc<AtomicUsize>,
}

impl EventStreamRepository for CountingEventStreamRepository {
    async fn append_event_to_stream(&self, _ctx: &Ctx, _event: &Event) -> AnyhowResult<()> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn match_stored_event(
        &self,
        _ctx: &Ctx,
        _event: &crate::domain::model::Event,
    ) -> AnyhowResult<crate::domain::repository::StoredEventMatch> {
        Ok(crate::domain::repository::StoredEventMatch::Absent)
    }
}

struct BatchCountingEventStreamRepository {
    batch_calls: Arc<AtomicUsize>,
    event_count: Arc<AtomicUsize>,
    single_writes: Arc<AtomicUsize>,
}

impl EventStreamRepository for BatchCountingEventStreamRepository {
    async fn append_event_to_stream(&self, _ctx: &Ctx, _event: &Event) -> AnyhowResult<()> {
        self.single_writes.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn append_events_to_stream(&self, _ctx: &Ctx, events: &[Event]) -> AnyhowResult<()> {
        self.batch_calls.fetch_add(1, Ordering::SeqCst);
        self.event_count.fetch_add(events.len(), Ordering::SeqCst);
        Ok(())
    }

    async fn match_stored_event(
        &self,
        _ctx: &Ctx,
        _event: &crate::domain::model::Event,
    ) -> AnyhowResult<crate::domain::repository::StoredEventMatch> {
        Ok(crate::domain::repository::StoredEventMatch::Absent)
    }
}

struct CountingAckPublisher {
    duplicate_acks: Arc<AtomicUsize>,
}

impl AckPublisher for CountingAckPublisher {
    async fn publish(&self, _ctx: &Ctx, event: AckEvent<'_>) -> AnyhowResult<()> {
        if event.deduplicated {
            self.duplicate_acks.fetch_add(1, Ordering::SeqCst);
        }
        Ok(())
    }
}

/// 第 `fail_at` 次（从 0 起）发布失败，其余成功。
struct FailNthAckPublisher {
    attempts: Arc<AtomicUsize>,
    fail_at: usize,
}

impl AckPublisher for FailNthAckPublisher {
    async fn publish(&self, _ctx: &Ctx, _event: AckEvent<'_>) -> AnyhowResult<()> {
        if self.attempts.fetch_add(1, Ordering::SeqCst) == self.fail_at {
            Err(flare_im_server_runtime::error::FlareError::system(
                "ack publisher unavailable".to_string(),
            ))
        } else {
            Ok(())
        }
    }
}

struct FailOnceAckPublisher {
    attempts: Arc<AtomicUsize>,
}

impl AckPublisher for FailOnceAckPublisher {
    async fn publish(&self, _ctx: &Ctx, _event: AckEvent<'_>) -> AnyhowResult<()> {
        if self.attempts.fetch_add(1, Ordering::SeqCst) == 0 {
            Err(flare_im_server_runtime::error::FlareError::system(
                "ack publisher unavailable on first attempt".to_string(),
            ))
        } else {
            Ok(())
        }
    }
}

type TestPersistenceService = MessagePersistenceDomainService<
    NoopRepository,
    NoopRepository,
    FailingEventStreamRepository,
    NoopRepository,
    NoopRepository,
>;

fn service_with_failing_event_stream() -> TestPersistenceService {
    MessagePersistenceDomainService::new(
        None,
        None,
        Some(Arc::new(FailingEventStreamRepository)),
        None,
        None,
    )
}

fn test_ctx() -> Ctx {
    Arc::new(Context::with_request_id("req-event-stream-test").with_tenant_id("tenant-a"))
}

fn prepared_message(message_id: &str, seq: u64) -> PreparedMessage {
    let mut extra = std::collections::HashMap::new();
    extra.insert("tenant_id".to_string(), "tenant-a".to_string());
    PreparedMessage {
        conversation_id: "conversation-a".to_string(),
        message_id: message_id.to_string(),
        message: Message {
            server_id: message_id.to_string(),
            conversation_id: "conversation-a".to_string(),
            sender_id: "sender-a".to_string(),
            conversation_seq: seq,
            extra,
            ..Message::default()
        },
        timeline: TimelineMetadata {
            ingestion_ts: 1,
            ..TimelineMetadata::default()
        },
        sync: true,
    }
}

fn store_command(
    tenant: Option<&str>,
    attributes: &[(&str, &str)],
) -> crate::application::commands::ProcessStoreMessageCommand {
    let extra = attributes
        .iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect();
    crate::application::commands::ProcessStoreMessageCommand {
        conversation_id: "conversation-a".to_string(),
        message: Some(Message {
            server_id: "message-a".to_string(),
            conversation_id: "conversation-a".to_string(),
            conversation_seq: 1,
            extra,
            ..Message::default()
        }),
        sync: false,
        context: None,
        tenant: tenant.map(|tenant_id| crate::domain::model::TenantContext {
            tenant_id: tenant_id.to_string(),
            user_id: None,
        }),
        tags: Default::default(),
        // 消费者把消息体 attributes 与消息头一起并进 metadata；这里不该再从中取租户。
        metadata: [("tenant_id".to_string(), "tenant-b".to_string())]
            .into_iter()
            .collect(),
    }
}

/// 落库租户只取命令租户（消息头），缺失即拒绝，不再兜底成 "0"；消息体里声明的
/// 租户字段被改成命令租户，事件流与写入台账随之一致（W11-T）。
#[test]
fn prepare_message_requires_the_command_tenant_and_pins_tenant_attributes() {
    let service = service_with_failing_event_stream();
    for tenant in [None, Some(""), Some("  ")] {
        let error = service
            .prepare_message(store_command(tenant, &[("tenant_id", "tenant-b")]))
            .expect_err("a message without a command tenant must not be prepared");
        assert_eq!(
            error.code(),
            Some(ErrorCode::InvalidParameter),
            "{tenant:?}"
        );
    }

    let prepared = service
        .prepare_message(store_command(
            Some("tenant-a"),
            &[("tenant_id", "tenant-b"), ("x-tenant-id", "tenant-c")],
        ))
        .expect("prepares");
    assert_eq!(prepared.message.extra["tenant_id"], "tenant-a");
    assert_eq!(prepared.message.extra["x-tenant-id"], "tenant-a");
    let event = build_event_message(&prepared.message).expect("event");
    assert_eq!(event.tenant_id, "tenant-a");
    assert_eq!(
        TestPersistenceService::ledger_tenant_id(&prepared).expect("ledger"),
        "tenant-a"
    );

    let zero = service
        .prepare_message(store_command(Some("0"), &[]))
        .expect("explicit tenant 0");
    assert_eq!(zero.message.extra["tenant_id"], "0");
    assert!(!zero.message.extra.contains_key("x-tenant-id"));

    let mut unprepared = prepared.message.clone();
    unprepared.extra.remove("tenant_id");
    assert!(build_event_message(&unprepared).is_err());
}

#[tokio::test]
async fn persist_message_returns_error_when_event_stream_append_fails() {
    let service = service_with_failing_event_stream();
    let err = service
        .persist_message(&test_ctx(), prepared_message("message-a", 1))
        .await
        .expect_err("event stream failure must fail the durable write path");

    assert!(
        err.to_string()
            .contains("Failed to append message events to durable event stream"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn persist_message_returns_error_when_event_stream_repository_is_missing() {
    let archive_writes = Arc::new(AtomicUsize::new(0));
    let service: MessagePersistenceDomainService<
        NoopRepository,
        CountingArchiveRepository,
        CountingEventStreamRepository,
        NoopRepository,
        NoopRepository,
    > = MessagePersistenceDomainService::new(
        None,
        Some(Arc::new(CountingArchiveRepository {
            writes: archive_writes.clone(),
        })),
        None,
        None,
        None,
    );

    let err = service
        .persist_message(&test_ctx(), prepared_message("message-a", 1))
        .await
        .expect_err("durable event stream must be required after archive write");

    assert!(
        err.to_string()
            .contains("Event stream repository not configured"),
        "unexpected error: {err}"
    );
    assert_eq!(archive_writes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn persist_batch_returns_error_when_event_stream_repository_is_missing() {
    let archive_writes = Arc::new(AtomicUsize::new(0));
    let service: MessagePersistenceDomainService<
        NoopRepository,
        CountingArchiveRepository,
        CountingEventStreamRepository,
        NoopRepository,
        NoopRepository,
    > = MessagePersistenceDomainService::new(
        None,
        Some(Arc::new(CountingArchiveRepository {
            writes: archive_writes.clone(),
        })),
        None,
        None,
        None,
    );

    let err = service
        .persist_batch(
            &test_ctx(),
            vec![
                prepared_message("message-a", 1),
                prepared_message("message-b", 2),
            ],
        )
        .await
        .expect_err("durable event stream must be required after archive batch write");

    assert!(
        err.to_string()
            .contains("Event stream repository not configured"),
        "unexpected error: {err}"
    );
    assert_eq!(archive_writes.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn persist_message_does_not_fail_when_hot_cache_write_fails_after_durable_write() {
    let archive_writes = Arc::new(AtomicUsize::new(0));
    let stream_writes = Arc::new(AtomicUsize::new(0));
    let service: MessagePersistenceDomainService<
        FailingHotCacheRepository,
        CountingArchiveRepository,
        CountingEventStreamRepository,
        NoopRepository,
        NoopRepository,
    > = MessagePersistenceDomainService::new(
        Some(Arc::new(FailingHotCacheRepository)),
        Some(Arc::new(CountingArchiveRepository {
            writes: archive_writes.clone(),
        })),
        Some(Arc::new(CountingEventStreamRepository {
            writes: stream_writes.clone(),
        })),
        None,
        None,
    );

    service
        .persist_message(&test_ctx(), prepared_message("message-a", 1))
        .await
        .expect("hot cache failures must not fail the durable write path");

    assert_eq!(archive_writes.load(Ordering::SeqCst), 1);
    assert_eq!(stream_writes.load(Ordering::SeqCst), 1);
}

/// Redis 不可达时持久写之后的确认不被热缓存卡住（W14-R (a)）：用真实的热缓存仓储指向关闭的
/// 端口，`persist_message` 在连接上限内返回成功，失败计入
/// `storage_writer_persist_total{path="hot_cache",result="error"}`。修复前每次写都新建连接、用
/// redis 的默认退避，这一步 60 s 仍未返回。
#[tokio::test]
async fn an_unreachable_redis_does_not_hold_the_ack_after_the_durable_write() {
    use crate::infrastructure::persistence::repository::redis_cache::RedisHotCacheRepository;
    use flare_im_core_service_kit::redis_connection::{
        RedisConnectionLimits, SharedRedisConnection,
    };

    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let closed = listener.local_addr().expect("address");
    drop(listener);
    let limits = RedisConnectionLimits::default();
    let redis = Arc::new(SharedRedisConnection::new(
        redis::Client::open(format!("redis://{closed}/")).expect("client"),
        limits,
    ));
    let metrics = Arc::new(StorageWriterMetrics::new());
    let failures = || {
        metrics
            .storage_persist_total
            .with_label_values(&["hot_cache", "error"])
            .get()
    };
    let before = failures();
    let stream_writes = Arc::new(AtomicUsize::new(0));
    let service: MessagePersistenceDomainService<
        RedisHotCacheRepository,
        NoopRepository,
        CountingEventStreamRepository,
        NoopRepository,
        NoopRepository,
    > = MessagePersistenceDomainService::new(
        Some(Arc::new(RedisHotCacheRepository::from_parts(redis, 60, 10))),
        Some(Arc::new(NoopRepository)),
        Some(Arc::new(CountingEventStreamRepository {
            writes: stream_writes.clone(),
        })),
        None,
        None,
    )
    .with_metrics(Some(metrics.clone()));

    tokio::time::timeout(
        limits.connect_budget() + std::time::Duration::from_secs(2),
        service.persist_message(&test_ctx(), prepared_message("message-a", 1)),
    )
    .await
    .expect("the hot cache projection must not hold the ack when Redis is unreachable")
    .expect("hot cache failures must not fail the durable write path");

    assert_eq!(stream_writes.load(Ordering::SeqCst), 1);
    assert_eq!(failures(), before + 1);
}

#[tokio::test]
async fn persist_message_does_not_write_hot_cache_when_archive_write_fails() {
    let cache_writes = Arc::new(AtomicUsize::new(0));
    let service: MessagePersistenceDomainService<
        CountingHotCacheRepository,
        FailingArchiveRepository,
        CountingEventStreamRepository,
        NoopRepository,
        NoopRepository,
    > = MessagePersistenceDomainService::new(
        Some(Arc::new(CountingHotCacheRepository {
            writes: cache_writes.clone(),
        })),
        Some(Arc::new(FailingArchiveRepository)),
        None,
        None,
        None,
    );

    let err = service
        .persist_message(&test_ctx(), prepared_message("message-a", 1))
        .await
        .expect_err("archive failures must fail the durable write path");

    assert!(
        err.to_string().contains("Failed to store archive"),
        "unexpected error: {err}"
    );
    assert_eq!(
        cache_writes.load(Ordering::SeqCst),
        0,
        "hot cache must not be written before archive is durable"
    );
}

#[tokio::test]
async fn persist_batch_does_not_fail_when_hot_cache_write_fails_after_durable_writes() {
    let archive_writes = Arc::new(AtomicUsize::new(0));
    let stream_writes = Arc::new(AtomicUsize::new(0));
    let service: MessagePersistenceDomainService<
        FailingHotCacheRepository,
        CountingArchiveRepository,
        CountingEventStreamRepository,
        NoopRepository,
        NoopRepository,
    > = MessagePersistenceDomainService::new(
        Some(Arc::new(FailingHotCacheRepository)),
        Some(Arc::new(CountingArchiveRepository {
            writes: archive_writes.clone(),
        })),
        Some(Arc::new(CountingEventStreamRepository {
            writes: stream_writes.clone(),
        })),
        None,
        None,
    );

    service
        .persist_batch(
            &test_ctx(),
            vec![
                prepared_message("message-a", 1),
                prepared_message("message-b", 2),
            ],
        )
        .await
        .expect("hot cache batch failures must not fail the durable write path");

    assert_eq!(archive_writes.load(Ordering::SeqCst), 2);
    assert_eq!(stream_writes.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn persist_batch_uses_batch_event_stream_append() {
    let archive_writes = Arc::new(AtomicUsize::new(0));
    let batch_calls = Arc::new(AtomicUsize::new(0));
    let event_count = Arc::new(AtomicUsize::new(0));
    let single_writes = Arc::new(AtomicUsize::new(0));
    let service: MessagePersistenceDomainService<
        NoopRepository,
        CountingArchiveRepository,
        BatchCountingEventStreamRepository,
        NoopRepository,
        NoopRepository,
    > = MessagePersistenceDomainService::new(
        None,
        Some(Arc::new(CountingArchiveRepository {
            writes: archive_writes.clone(),
        })),
        Some(Arc::new(BatchCountingEventStreamRepository {
            batch_calls: batch_calls.clone(),
            event_count: event_count.clone(),
            single_writes: single_writes.clone(),
        })),
        None,
        None,
    );

    service
        .persist_batch(
            &test_ctx(),
            vec![
                prepared_message("message-a", 1),
                prepared_message("message-b", 2),
                prepared_message("message-c", 3),
            ],
        )
        .await
        .expect("batch event stream append should succeed");

    assert_eq!(archive_writes.load(Ordering::SeqCst), 3);
    assert_eq!(batch_calls.load(Ordering::SeqCst), 1);
    assert_eq!(event_count.load(Ordering::SeqCst), 3);
    assert_eq!(
        single_writes.load(Ordering::SeqCst),
        0,
        "batch path must avoid per-event append calls"
    );
}

#[tokio::test]
async fn ensure_consistency_retries_event_stream_after_archive_commit() {
    let stream_attempts = Arc::new(AtomicUsize::new(0));
    let service: MessagePersistenceDomainService<
        NoopRepository,
        DurableArchiveRepository,
        FailOnceEventStreamRepository,
        NoopRepository,
        NoopRepository,
    > = MessagePersistenceDomainService::new(
        None,
        Some(Arc::new(DurableArchiveRepository::default())),
        Some(Arc::new(FailOnceEventStreamRepository {
            attempts: stream_attempts.clone(),
        })),
        None,
        Some(Arc::new(NoopRepository)),
    )
    .with_usage(flare_im_core_usage::UsageRecorder::unpublished(
        "storage-writer-test",
    ));
    let usage = service.usage.clone();
    let persisted = || {
        usage
            .live()
            .into_iter()
            .filter(|reading| reading.meter == "messages.persisted")
            .map(|reading| (reading.app, reading.value))
            .collect::<Vec<_>>()
    };
    let ctx = test_ctx();

    service
        .ensure_consistency(&ctx, prepared_message("message-a", 1))
        .await
        .expect_err("first attempt should fail at durable event stream append");
    // Archive commit is durable even when the subsequent event stream write fails.
    assert_eq!(persisted(), [("tenant-a".to_string(), 1)]);

    let retry = service
        .ensure_consistency(&ctx, prepared_message("message-a", 1))
        .await
        .expect("retry after a failed durable write must be allowed");

    assert!(
        retry.deduplicated,
        "archive retry is marked duplicate only after completing the event stream"
    );
    assert_eq!(
        stream_attempts.load(Ordering::SeqCst),
        2,
        "retry must re-enter durable event stream path"
    );
    assert_eq!(persisted(), [("tenant-a".to_string(), 1)]);
}

/// 批量路径：整批落库后第二条 ACK 失败，第三条已经归档，重投时由账本确认。用量仍按
/// 落库条数计，重投不再重复计。
#[tokio::test]
async fn ensure_batch_consistency_counts_every_persisted_message_when_an_ack_fails() {
    let ack_attempts = Arc::new(AtomicUsize::new(0));
    let batch_calls = Arc::new(AtomicUsize::new(0));
    let event_count = Arc::new(AtomicUsize::new(0));
    let service: MessagePersistenceDomainService<
        NoopRepository,
        DurableArchiveRepository,
        BatchCountingEventStreamRepository,
        NoopRepository,
        FailNthAckPublisher,
    > = MessagePersistenceDomainService::new(
        None,
        Some(Arc::new(DurableArchiveRepository::default())),
        Some(Arc::new(BatchCountingEventStreamRepository {
            batch_calls: batch_calls.clone(),
            event_count: event_count.clone(),
            single_writes: Arc::new(AtomicUsize::new(0)),
        })),
        None,
        Some(Arc::new(FailNthAckPublisher {
            attempts: ack_attempts.clone(),
            fail_at: 1,
        })),
    )
    .with_usage(flare_im_core_usage::UsageRecorder::unpublished(
        "storage-writer-test",
    ));
    let usage = service.usage.clone();
    let persisted = || {
        usage
            .live()
            .into_iter()
            .filter(|reading| reading.meter == "messages.persisted")
            .map(|reading| (reading.app, reading.value))
            .collect::<Vec<_>>()
    };
    let batch = || {
        vec![
            prepared_message("message-a", 1),
            prepared_message("message-b", 2),
            prepared_message("message-c", 3),
        ]
    };
    let ctx = test_ctx();

    service
        .ensure_batch_consistency(&ctx, batch())
        .await
        .expect_err("the second ACK fails");
    assert_eq!(batch_calls.load(Ordering::SeqCst), 1);
    assert_eq!(event_count.load(Ordering::SeqCst), 3);
    assert_eq!(ack_attempts.load(Ordering::SeqCst), 2);
    assert_eq!(persisted(), [("tenant-a".to_string(), 3)]);

    let redelivered = service
        .ensure_batch_consistency(&ctx, batch())
        .await
        .expect("redelivery acknowledges the stored messages");
    assert!(redelivered.iter().all(|result| result.deduplicated));
    assert_eq!(
        batch_calls.load(Ordering::SeqCst),
        2,
        "retry re-enters the idempotent event stream"
    );
    assert_eq!(persisted(), [("tenant-a".to_string(), 3)]);
}

#[tokio::test]
async fn ensure_consistency_skips_write_ledger_success_stages_on_hot_path() {
    let archive_writes = Arc::new(AtomicUsize::new(0));
    let stream_writes = Arc::new(AtomicUsize::new(0));
    let stages = Arc::new(Mutex::new(Vec::new()));
    let service: MessagePersistenceDomainService<
        NoopRepository,
        CountingArchiveRepository,
        CountingEventStreamRepository,
        NoopRepository,
        NoopRepository,
    > = MessagePersistenceDomainService::new(
        None,
        Some(Arc::new(CountingArchiveRepository {
            writes: archive_writes,
        })),
        Some(Arc::new(CountingEventStreamRepository {
            writes: stream_writes,
        })),
        Some(Arc::new(NoopRepository)),
        Some(Arc::new(NoopRepository)),
    )
    .with_write_ledger_repo(Some(Arc::new(RecordingWriteLedgerRepository {
        stages: stages.clone(),
    })));

    service
        .ensure_consistency(&test_ctx(), prepared_message("message-a", 1))
        .await
        .expect("message should persist and publish ack");

    let recorded = stages.lock().expect("recorded ledger lock").clone();
    assert!(
        recorded.is_empty(),
        "successful ledger stages must not write on the ACK hot path: {recorded:?}"
    );
}

#[tokio::test]
async fn ensure_consistency_publishes_ack_for_duplicate_message() {
    let service = ledger_fixture("message-duplicate").service;
    let result = service
        .ensure_consistency(&test_ctx(), prepared_message("message-duplicate", 1))
        .await
        .unwrap();
    assert!(result.deduplicated);
    assert!(service.usage.live().is_empty());
}

#[tokio::test]
async fn ensure_consistency_returns_error_when_ack_publisher_is_missing_after_durable_write() {
    let archive_writes = Arc::new(AtomicUsize::new(0));
    let stream_writes = Arc::new(AtomicUsize::new(0));
    let service: MessagePersistenceDomainService<
        NoopRepository,
        CountingArchiveRepository,
        CountingEventStreamRepository,
        NoopRepository,
        NoopRepository,
    > = MessagePersistenceDomainService::new(
        None,
        Some(Arc::new(CountingArchiveRepository {
            writes: archive_writes.clone(),
        })),
        Some(Arc::new(CountingEventStreamRepository {
            writes: stream_writes.clone(),
        })),
        None,
        None,
    );

    let err = service
        .ensure_consistency(&test_ctx(), prepared_message("message-a", 1))
        .await
        .expect_err("ACK publisher must be required after durable write");

    assert!(
        err.to_string().contains("ACK publisher not configured"),
        "unexpected error: {err}"
    );
    assert_eq!(archive_writes.load(Ordering::SeqCst), 1);
    assert_eq!(stream_writes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn ensure_consistency_returns_error_when_ack_publish_fails_and_retries_duplicate_ack() {
    let stream_writes = Arc::new(AtomicUsize::new(0));
    let ack_attempts = Arc::new(AtomicUsize::new(0));
    let service: MessagePersistenceDomainService<
        NoopRepository,
        DurableArchiveRepository,
        CountingEventStreamRepository,
        NoopRepository,
        FailOnceAckPublisher,
    > = MessagePersistenceDomainService::new(
        None,
        Some(Arc::new(DurableArchiveRepository::default())),
        Some(Arc::new(CountingEventStreamRepository {
            writes: stream_writes.clone(),
        })),
        None,
        Some(Arc::new(FailOnceAckPublisher {
            attempts: ack_attempts.clone(),
        })),
    );
    let ctx = test_ctx();

    service
        .ensure_consistency(&ctx, prepared_message("message-a", 1))
        .await
        .expect_err("ACK publish failure must ask the consumer to retry");

    let retry = service
        .ensure_consistency(&ctx, prepared_message("message-a", 1))
        .await
        .expect("retry should publish a duplicate ACK");

    assert!(retry.deduplicated);
    assert_eq!(
        stream_writes.load(Ordering::SeqCst),
        2,
        "ACK retry safely re-enters the event stream"
    );
    assert_eq!(ack_attempts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn ensure_consistency_records_write_ledger_ack_failure_stage() {
    let ack_attempts = Arc::new(AtomicUsize::new(0));
    let stages = Arc::new(Mutex::new(Vec::new()));
    let service: MessagePersistenceDomainService<
        NoopRepository,
        CountingArchiveRepository,
        CountingEventStreamRepository,
        NoopRepository,
        FailOnceAckPublisher,
    > = MessagePersistenceDomainService::new(
        None,
        Some(Arc::new(CountingArchiveRepository {
            writes: Arc::new(AtomicUsize::new(0)),
        })),
        Some(Arc::new(CountingEventStreamRepository {
            writes: Arc::new(AtomicUsize::new(0)),
        })),
        Some(Arc::new(NoopRepository)),
        Some(Arc::new(FailOnceAckPublisher {
            attempts: ack_attempts,
        })),
    )
    .with_write_ledger_repo(Some(Arc::new(RecordingWriteLedgerRepository {
        stages: stages.clone(),
    })));

    let err = service
        .ensure_consistency(&test_ctx(), prepared_message("message-a", 1))
        .await
        .expect_err("ACK publish failure must fail the consistency flow");

    assert!(
        err.to_string().contains("Failed to publish ACK"),
        "unexpected error: {err}"
    );

    let recorded = stages.lock().expect("recorded ledger lock").clone();
    let failed = recorded
        .iter()
        .find(|record| record.stage == MessageWriteStage::AckPublishFailed)
        .expect("ack failure stage should be recorded");

    assert_eq!(failed.message_id, "message-a");
    assert!(
        failed
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("Failed to publish ACK"),
        "unexpected ledger error: {:?}",
        failed.error
    );
}

/// 发送幂等账本的替身：把 `duplicate` 判为 `message-original` 的重复、不写入，其余逐条写入并记下。
struct LedgerArchiveRepository {
    duplicate: &'static str,
    stored: Arc<Mutex<Vec<String>>>,
}

impl ArchiveStoreRepository for LedgerArchiveRepository {
    async fn get_message(&self, _ctx: &Ctx, id: &str) -> AnyhowResult<Option<Message>> {
        Ok(Some(prepared_message(id, 1).message))
    }

    async fn store_archive(&self, _ctx: &Ctx, message: &Message) -> AnyhowResult<()> {
        self.stored
            .lock()
            .expect("stored lock")
            .push(message.server_id.clone());
        Ok(())
    }

    async fn archive_messages(
        &self,
        ctx: &Ctx,
        messages: &[Message],
    ) -> AnyhowResult<ArchiveOutcome> {
        let mut outcome = ArchiveOutcome::default();
        for message in messages {
            if message.server_id == self.duplicate {
                outcome
                    .duplicates
                    .push(crate::domain::repository::LedgerDuplicate {
                        server_id: message.server_id.clone(),
                        original_server_id: "message-original".to_string(),
                    });
            } else {
                self.store_archive(ctx, message).await?;
            }
        }
        Ok(outcome)
    }
}

type LedgerTestService = MessagePersistenceDomainService<
    CountingHotCacheRepository,
    LedgerArchiveRepository,
    BatchCountingEventStreamRepository,
    NoopRepository,
    CountingAckPublisher,
>;

struct LedgerTestFixture {
    service: LedgerTestService,
    stored: Arc<Mutex<Vec<String>>>,
    hot_writes: Arc<AtomicUsize>,
    event_count: Arc<AtomicUsize>,
    single_events: Arc<AtomicUsize>,
    duplicate_acks: Arc<AtomicUsize>,
    metrics: Arc<StorageWriterMetrics>,
}

fn ledger_fixture(duplicate: &'static str) -> LedgerTestFixture {
    let stored = Arc::new(Mutex::new(Vec::new()));
    let hot_writes = Arc::new(AtomicUsize::new(0));
    let event_count = Arc::new(AtomicUsize::new(0));
    let single_events = Arc::new(AtomicUsize::new(0));
    let duplicate_acks = Arc::new(AtomicUsize::new(0));
    let metrics = Arc::new(StorageWriterMetrics::new());
    let service = MessagePersistenceDomainService::new(
        Some(Arc::new(CountingHotCacheRepository {
            writes: hot_writes.clone(),
        })),
        Some(Arc::new(LedgerArchiveRepository {
            duplicate,
            stored: stored.clone(),
        })),
        Some(Arc::new(BatchCountingEventStreamRepository {
            batch_calls: Arc::new(AtomicUsize::new(0)),
            event_count: event_count.clone(),
            single_writes: single_events.clone(),
        })),
        Some(Arc::new(NoopRepository)),
        Some(Arc::new(CountingAckPublisher {
            duplicate_acks: duplicate_acks.clone(),
        })),
    )
    .with_metrics(Some(metrics.clone()))
    .with_usage(flare_im_core_usage::UsageRecorder::unpublished(
        "storage-writer-test",
    ));
    LedgerTestFixture {
        service,
        stored,
        hot_writes,
        event_count,
        single_events,
        duplicate_acks,
        metrics,
    }
}

fn persisted_usage(service: &LedgerTestService) -> Vec<(String, u64)> {
    service
        .usage
        .live()
        .into_iter()
        .filter(|reading| reading.meter == "messages.persisted")
        .map(|reading| (reading.app, reading.value))
        .collect()
}

fn duplicates_skipped(metrics: &StorageWriterMetrics) -> u64 {
    metrics
        .storage_persist_total
        .with_label_values(&["idempotency_ledger", "duplicate_skipped"])
        .get()
}

/// 重复发送不插入第二条归档或事件，也不再计入用量。
#[tokio::test]
async fn a_ledger_duplicate_in_a_batch_is_skipped_without_failing_the_others() {
    let fixture = ledger_fixture("message-dup");
    let before = duplicates_skipped(&fixture.metrics);

    let results = fixture
        .service
        .ensure_batch_consistency(
            &test_ctx(),
            vec![
                prepared_message("message-a", 1),
                prepared_message("message-dup", 2),
                prepared_message("message-c", 3),
            ],
        )
        .await
        .expect("the batch succeeds");

    let deduplicated: Vec<(String, bool)> = results
        .iter()
        .map(|result| (result.message_id.clone(), result.deduplicated))
        .collect();
    assert_eq!(
        deduplicated,
        [
            ("message-a".to_string(), false),
            ("message-dup".to_string(), true),
            ("message-c".to_string(), false),
        ]
    );
    assert_eq!(
        fixture.stored.lock().unwrap().as_slice(),
        ["message-a".to_string(), "message-c".to_string()]
    );
    assert_eq!(fixture.event_count.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.hot_writes.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.duplicate_acks.load(Ordering::SeqCst), 1);
    assert_eq!(
        persisted_usage(&fixture.service),
        [("tenant-a".to_string(), 2)]
    );
    assert_eq!(duplicates_skipped(&fixture.metrics) - before, 1);
}

/// 重复发送只有取得持久化账本结论后才确认，Sync 不会出现第二条发送。
#[tokio::test]
async fn a_single_ledger_duplicate_is_acknowledged_without_a_second_event() {
    let fixture = ledger_fixture("message-dup");

    let result = fixture
        .service
        .ensure_consistency(&test_ctx(), prepared_message("message-dup", 2))
        .await
        .expect("a duplicate is acknowledged, not failed");

    assert!(result.deduplicated);
    assert!(fixture.stored.lock().unwrap().is_empty());
    assert_eq!(fixture.single_events.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.event_count.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.hot_writes.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.duplicate_acks.load(Ordering::SeqCst), 1);
    assert!(persisted_usage(&fixture.service).is_empty());

    // 同一服务里的下一条新消息照常持久化。
    let next = fixture
        .service
        .ensure_consistency(&test_ctx(), prepared_message("message-b", 3))
        .await
        .expect("the next message persists");
    assert!(!next.deduplicated);
    assert_eq!(fixture.event_count.load(Ordering::SeqCst), 1);
}
struct PausedEventStream {
    calls: AtomicUsize,
    entered: tokio::sync::Notify,
}
impl EventStreamRepository for PausedEventStream {
    async fn append_event_to_stream(&self, _ctx: &Ctx, _event: &Event) -> AnyhowResult<()> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            self.entered.notify_one();
            std::future::pending::<()>().await;
        }
        Ok(())
    }
    async fn match_stored_event(
        &self,
        _ctx: &Ctx,
        _event: &Event,
    ) -> AnyhowResult<crate::domain::repository::StoredEventMatch> {
        Ok(crate::domain::repository::StoredEventMatch::Absent)
    }
}

#[tokio::test]
async fn cancellation_before_event_commit_has_no_ack_and_retries_the_archive() {
    let events = Arc::new(PausedEventStream {
        calls: AtomicUsize::new(0),
        entered: tokio::sync::Notify::new(),
    });
    let acknowledgements = Arc::new(AtomicUsize::new(0));
    let service = Arc::new(MessagePersistenceDomainService::<
        NoopRepository,
        _,
        _,
        NoopRepository,
        _,
    >::new(
        None,
        Some(Arc::new(DurableArchiveRepository::default())),
        Some(events.clone()),
        None,
        Some(Arc::new(FailNthAckPublisher {
            attempts: acknowledgements.clone(),
            fail_at: usize::MAX,
        })),
    ));
    let task_service = service.clone();
    let task = tokio::spawn(async move {
        task_service
            .ensure_consistency(&test_ctx(), prepared_message("cancelled", 1))
            .await
    });
    events.entered.notified().await;
    assert_eq!(acknowledgements.load(Ordering::SeqCst), 0);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let retry = service
        .ensure_consistency(&test_ctx(), prepared_message("cancelled", 1))
        .await
        .unwrap();
    assert!(retry.deduplicated);
    assert_eq!(events.calls.load(Ordering::SeqCst), 2);
    assert_eq!(acknowledgements.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn repeated_messages_in_a_failing_batch_never_publish_an_early_ack() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let service = MessagePersistenceDomainService::<
        NoopRepository,
        _,
        CountingEventStreamRepository,
        NoopRepository,
        _,
    >::new(
        None,
        Some(Arc::new(FailingArchiveRepository)),
        None,
        None,
        Some(Arc::new(FailNthAckPublisher {
            attempts: attempts.clone(),
            fail_at: usize::MAX,
        })),
    );
    assert!(
        service
            .ensure_batch_consistency(
                &test_ctx(),
                vec![prepared_message("same", 1), prepared_message("same", 1)]
            )
            .await
            .is_err()
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 0);
}
#[tokio::test]
async fn partial_batch_failure_retries_every_message_before_acknowledging() {
    let archive = Arc::new(DurableArchiveRepository::default());
    *archive.fail_once_on.lock().unwrap() = Some("second".into());
    let acknowledgements = Arc::new(AtomicUsize::new(0));
    let events = Arc::new(AtomicUsize::new(0));
    let service = MessagePersistenceDomainService::<NoopRepository, _, _, NoopRepository, _>::new(
        None,
        Some(archive.clone()),
        Some(Arc::new(CountingEventStreamRepository {
            writes: events.clone(),
        })),
        None,
        Some(Arc::new(FailNthAckPublisher {
            attempts: acknowledgements.clone(),
            fail_at: usize::MAX,
        })),
    );
    let batch = || vec![prepared_message("first", 1), prepared_message("second", 2)];
    assert!(
        service
            .ensure_batch_consistency(&test_ctx(), batch())
            .await
            .is_err()
    );
    assert_eq!(archive.stored.lock().unwrap().len(), 1);
    assert_eq!(acknowledgements.load(Ordering::SeqCst), 0);
    let results = service
        .ensure_batch_consistency(&test_ctx(), batch())
        .await
        .unwrap();
    assert_eq!(archive.stored.lock().unwrap().len(), 2);
    assert!(results[0].deduplicated);
    assert!(!results[1].deduplicated);
    assert_eq!(events.load(Ordering::SeqCst), 2);
    assert_eq!(acknowledgements.load(Ordering::SeqCst), 2);
}
