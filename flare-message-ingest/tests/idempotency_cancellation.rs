//! 发送处理被取消时，摄入幂等占位不能一直挂到 TTL（W6-S2 F3）。
//!
//! 停机时入口与 message-ingest 同时停止，进行中的发送在 `begin` 占位之后、提交或回滚之前被
//! 取消；此前占位要等 180 s 才过期，期间同一 `client_msg_id` 的重发都得到
//! `duplicate send in progress`。这里用 tokio 超时取消 `handle_send_message`：
//! - 取消发生在 WAL 之前（序列号分配挂起）：占位回滚，重发正常处理；
//! - 取消发生在 WAL 之后（发布挂起）：占位按已确定的结果提交，重发拿回同一个 server_id 与 seq，
//!   不再发布第二次。
//!
//! 用量 `messages.accepted` 随 broker 确认计一次：重放与发布挂起（回 WalAccepted、靠 WAL 重放）
//! 都不再计。

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use flare_im_core_contracts::Ctx;
use flare_im_core_hooks::hooks::{HookDispatcher, HookRegistry};
use flare_im_core_message_pipeline::ConversationType;
use flare_im_core_message_pipeline::HookExecutionService;
use flare_im_core_message_pipeline::MqPushRepository;
use flare_im_core_message_pipeline::RecipientRepository;
use flare_im_core_message_pipeline::{ExtensionOrchestrator, ExtensionRouting};
use flare_im_core_protocol::common::message_content::Content;
use flare_im_core_protocol::common::{MessageContent, TextContent};
use flare_im_core_seq::SequenceAllocator;
use flare_im_core_service_kit::metrics::MessageOrchestratorMetrics;
use flare_im_core_usage::UsageRecorder;
use flare_im_server_runtime::Context;
use flare_im_server_runtime::error::Result;
use flare_im_server_runtime::mq::producer::{Producer, ProducerError, ProducerMessage};
use flare_message_ingest::application::commands::SendMessageCommand;
use flare_message_ingest::application::handlers::command::MessageIngestHandler;
use flare_message_ingest::application::handlers::command::{
    ConversationEnsureService, MessageIngestService, MessageIngestServiceOptions,
};
use flare_message_ingest::domain::aggregate::MessageDefaults;
use flare_message_ingest::domain::aggregate::SendAckDurability;
use flare_message_ingest::domain::aggregate::SessionCreationMode;
use flare_message_ingest::domain::ports::{
    IdempotencyBegin, IdempotentRecord, IngestIdempotencyStore,
};
use flare_message_ingest::infrastructure::adapters::wal_redis::{
    RedisWalRepository, RedisWalSettings,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// 调用方等待一次发送的上限；到点即取消 `handle_send_message`。
const CALLER_TIMEOUT: Duration = Duration::from_millis(300);
/// 取消后等待占位被收尾的上限（远小于占位 TTL 180 s）。
const SETTLE_LIMIT: Duration = Duration::from_secs(2);

/// 内存版幂等存储，语义同 Redis 实现：占位中 → InFlight，已提交 → Replay，回滚即删除。
#[derive(Default)]
struct MemoryIdempotency {
    slots: Mutex<HashMap<String, Option<IdempotentRecord>>>,
    calls: Mutex<Vec<String>>,
}

impl MemoryIdempotency {
    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }

    async fn wait_for_call(&self, prefix: &str) -> Option<String> {
        let started = tokio::time::Instant::now();
        while started.elapsed() < SETTLE_LIMIT {
            if let Some(call) = self.calls().into_iter().find(|c| c.starts_with(prefix)) {
                return Some(call);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        None
    }
}

#[async_trait::async_trait]
impl IngestIdempotencyStore for MemoryIdempotency {
    async fn begin(&self, key: &str) -> Result<IdempotencyBegin> {
        self.calls.lock().unwrap().push("begin".into());
        let mut slots = self.slots.lock().unwrap();
        Ok(match slots.get(key) {
            None => {
                slots.insert(key.to_string(), None);
                IdempotencyBegin::Fresh
            }
            Some(None) => IdempotencyBegin::InFlight,
            Some(Some(record)) => IdempotencyBegin::Replay(record.clone()),
        })
    }

    async fn commit(&self, key: &str, record: &IdempotentRecord) -> Result<()> {
        self.calls.lock().unwrap().push(format!(
            "commit {} {}",
            record.server_id, record.conversation_seq
        ));
        self.slots
            .lock()
            .unwrap()
            .insert(key.to_string(), Some(record.clone()));
        Ok(())
    }

    async fn rollback(&self, key: &str) -> Result<()> {
        self.calls.lock().unwrap().push("rollback".into());
        self.slots.lock().unwrap().remove(key);
        Ok(())
    }
}

/// 发布到 broker：`hang` 为真时永不返回（模拟停机时发布被打断）。
#[derive(Default)]
struct GatedProducer {
    hang: AtomicBool,
    sends: AtomicUsize,
    published: Mutex<Vec<Vec<u8>>>,
}

#[async_trait::async_trait]
impl Producer for GatedProducer {
    async fn send(
        &self,
        _ctx: &Ctx,
        _topic: &str,
        _key: Option<&str>,
        _payload: Vec<u8>,
        _headers: Option<HashMap<String, String>>,
    ) -> std::result::Result<(), ProducerError> {
        self.sends.fetch_add(1, Ordering::SeqCst);
        self.published.lock().unwrap().push(_payload);
        if self.hang.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        Ok(())
    }

    async fn send_batch(
        &self,
        _ctx: &Ctx,
        _messages: Vec<ProducerMessage>,
    ) -> std::result::Result<(), ProducerError> {
        Ok(())
    }

    fn name(&self) -> &str {
        "gated-producer"
    }
}

struct TestRecipients;

type Recipients<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

impl RecipientRepository for TestRecipients {
    fn get_message_recipients<'a>(
        &'a self,
        _ctx: &'a Ctx,
        _conversation_id: &'a str,
        _conversation_type: ConversationType,
        _channel_id: Option<&'a str>,
        _sender_id: &'a str,
    ) -> Recipients<'a, Vec<String>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn get_event_recipients<'a>(
        &'a self,
        _ctx: &'a Ctx,
        _message_id: &'a str,
        _conversation_id: &'a str,
        _event_type: flare_im_core_protocol::common::EventType,
    ) -> Recipients<'a, Vec<String>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn get_conversation_members<'a>(
        &'a self,
        _ctx: &'a Ctx,
        _conversation_id: &'a str,
    ) -> Recipients<'a, Vec<String>> {
        Box::pin(async { Ok(vec!["alice".into(), "bob".into(), "carol".into()]) })
    }

    fn get_conversation_member_count<'a>(
        &'a self,
        _ctx: &'a Ctx,
        _conversation_id: &'a str,
    ) -> Recipients<'a, usize> {
        Box::pin(async { Ok(0) })
    }
}

/// 第一条完整 RESP 数组命令的（长度，命令名）。
fn next_command(buf: &[u8]) -> Option<(usize, String)> {
    fn line(buf: &[u8], from: usize) -> Option<(&[u8], usize)> {
        let end = buf.get(from..)?.windows(2).position(|w| w == b"\r\n")? + from;
        Some((&buf[from..end], end + 2))
    }
    let (header, mut pos) = line(buf, 0)?;
    let count: usize = std::str::from_utf8(header.strip_prefix(b"*")?)
        .ok()?
        .parse()
        .ok()?;
    let mut name = String::new();
    for index in 0..count {
        let (len_line, next) = line(buf, pos)?;
        let len: usize = std::str::from_utf8(len_line.strip_prefix(b"$")?)
            .ok()?
            .parse()
            .ok()?;
        if buf.len() < next + len + 2 {
            return None;
        }
        if index == 0 {
            name = String::from_utf8_lossy(&buf[next..next + len]).to_ascii_uppercase();
        }
        pos = next + len + 2;
    }
    Some((pos, name))
}

/// Record the actual WAL transaction and answer sequence allocation in process.
async fn spawn_fake_redis(
    exec_hangs: Arc<AtomicBool>,
    commands: Arc<Mutex<Vec<Vec<u8>>>>,
) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let seq = Arc::new(AtomicUsize::new(0));
    let retained_receipt = Arc::new(AtomicBool::new(false));
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let exec_hangs = Arc::clone(&exec_hangs);
            let seq = Arc::clone(&seq);
            let retained_receipt = retained_receipt.clone();
            let commands = commands.clone();
            tokio::spawn(async move {
                let mut queued = 0;
                let mut writes_receipt = false;
                let mut pending = Vec::new();
                let mut chunk = [0u8; 4096];
                loop {
                    match socket.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => pending.extend_from_slice(&chunk[..n]),
                    }
                    while let Some((consumed, name)) = next_command(&pending) {
                        commands
                            .lock()
                            .unwrap()
                            .push(pending.drain(..consumed).collect());
                        let reply = match name.as_str() {
                            "MULTI" => {
                                queued = 0;
                                "+OK\r\n".into()
                            }
                            "GET" if retained_receipt.load(Ordering::SeqCst) => {
                                "$8\r\naccepted\r\n".into()
                            }
                            "GET" => "$7\r\nPENDING\r\n".into(),
                            "SET" => {
                                writes_receipt = true;
                                queued += 1;
                                "+QUEUED\r\n".into()
                            }
                            "INCR" | "HSET" | "ZADD" | "EXPIRE" | "PEXPIREAT" | "HDEL" | "ZREM" => {
                                queued += 1;
                                "+QUEUED\r\n".into()
                            }
                            "EXEC" => {
                                if writes_receipt {
                                    retained_receipt.store(true, Ordering::SeqCst);
                                    writes_receipt = false;
                                }
                                format!("*{queued}\r\n{}", ":1\r\n".repeat(queued))
                            }
                            "EVALSHA" | "EVAL" => {
                                // 挂起期间不应答；同一连接上的应答有序，放开后再补上。
                                while exec_hangs.load(Ordering::SeqCst) {
                                    tokio::time::sleep(Duration::from_millis(10)).await;
                                }
                                let next = seq.fetch_add(1, Ordering::SeqCst) + 1;
                                format!(":{next}\r\n")
                            }
                            "PING" => "+PONG\r\n".to_string(),
                            _ => "+OK\r\n".to_string(),
                        };
                        if socket.write_all(reply.as_bytes()).await.is_err() {
                            return;
                        }
                    }
                }
            });
        }
    });
    format!("redis://{addr}")
}

struct Harness {
    commands: Arc<Mutex<Vec<Vec<u8>>>>,
    handler: MessageIngestHandler,
    store: Arc<MemoryIdempotency>,
    producer: Arc<GatedProducer>,
    exec_hangs: Arc<AtomicBool>,
    usage: UsageRecorder,
}

impl Harness {
    /// `messages.accepted` counted for app-a so far, as (category, value).
    fn accepted(&self) -> Vec<(&'static str, u64)> {
        self.usage
            .live()
            .into_iter()
            .filter(|reading| reading.app == "app-a" && reading.meter == "messages.accepted")
            .map(|reading| (reading.dims[0].1, reading.value))
            .collect()
    }
}

async fn harness() -> Harness {
    let commands = Arc::new(Mutex::new(Vec::new()));
    let exec_hangs = Arc::new(AtomicBool::new(false));
    let redis = Arc::new(
        redis::Client::open(spawn_fake_redis(Arc::clone(&exec_hangs), commands.clone()).await)
            .unwrap(),
    );
    let sequence_allocator = SequenceAllocator::new(redis.clone(), 100)
        .await
        .expect("fake redis handshake");
    let producer = Arc::new(GatedProducer::default());
    let message_ingest_service = Arc::new(MessageIngestService::new(
        MqPushRepository::new(producer.clone()),
        Arc::new(TestRecipients),
        Arc::new(RedisWalRepository::new(
            redis,
            RedisWalSettings {
                wal_hash_key: Some("test:wal".into()),
                wal_ttl_seconds: 86400,
                wal_replay_claim_lease_ms: 30000,
            },
        )),
        Arc::new(sequence_allocator),
        MessageDefaults {
            default_business_type: "im".to_string(),
            default_conversation_type: ConversationType::Group,
            default_sender_type: "user".to_string(),
            default_app_id: None,
        },
        MessageIngestServiceOptions::new(),
    ));
    let hooks = Arc::new(HookDispatcher::new(HookRegistry::new()));
    let extension_orchestrator = Arc::new(ExtensionOrchestrator::new(
        Arc::new(HookExecutionService::new(hooks, None)),
        ExtensionRouting::new(Vec::new(), Vec::new()),
    ));
    let store = Arc::new(MemoryIdempotency::default());
    let usage = UsageRecorder::unpublished("message-ingest-test");
    let handler = MessageIngestHandler::new(
        message_ingest_service,
        extension_orchestrator,
        Arc::new(ConversationEnsureService::new(
            None,
            SessionCreationMode::Async,
            None,
        )),
        Arc::new(MessageOrchestratorMetrics::new()),
    )
    .with_idempotency(store.clone())
    .with_usage(usage.clone());
    Harness {
        commands,
        handler,
        store,
        producer,
        exec_hangs,
        usage,
    }
}

fn ctx() -> Ctx {
    Arc::new(
        Context::with_request_id("req-1")
            .with_app_id("app-a")
            .with_user_id("alice")
            .with_device_id("device-a"),
    )
}

fn command() -> SendMessageCommand {
    let message = flare_im_core_protocol::common::Message {
        conversation_id: "group-1".to_string(),
        conversation_type: flare_im_core_protocol::common::ConversationType::Group as i32,
        sender_id: "alice".to_string(),
        client_msg_id: "client-1".to_string(),
        content: Some(MessageContent {
            content: Some(Content::Text(TextContent {
                text: "hello".to_string(),
                mentions: vec![],
            })),
        }),
        ..Default::default()
    };
    SendMessageCommand {
        conversation_id: message.conversation_id.clone(),
        message,
    }
}

#[tokio::test]
async fn retention_wal_separates_the_body_and_deduplicates_across_devices() {
    use flare_im_core_protocol::common::{ContentVisibility, MessageSource, MessageType};
    let h = harness().await;
    let mut send = command();
    send.message.message_type = MessageType::Text.into();
    send.message.source = MessageSource::User.into();
    let mut policy = flare_im_core_contracts::message::burn_after_read_policy(Some(10), None);
    policy.visibility_after_expiration = ContentVisibility::Purged.into();
    send.message.retention_policy = Some(policy);
    let first = h
        .handler
        .handle_send_message(&ctx(), send.clone())
        .await
        .unwrap();
    let another = Arc::new(
        Context::with_request_id("retry")
            .with_app_id("app-a")
            .with_user_id("alice")
            .with_device_id("device-b"),
    );
    let retry = h
        .handler
        .handle_send_message(&another, send.clone())
        .await
        .unwrap();
    assert_eq!(first.message_id, retry.message_id);
    // Simulate an ambiguous WAL acknowledgement and a stale in-process reservation.
    // Redis still has the accepted receipt and must deny a second write of the body.
    h.store.slots.lock().unwrap().clear();
    assert!(h.handler.handle_send_message(&another, send).await.is_err());
    assert_eq!(h.producer.sends.load(Ordering::SeqCst), 1);
    let commands = h.commands.lock().unwrap();
    let contains = |data: &[u8], token: &[u8]| data.windows(token.len()).any(|part| part == token);
    let write = commands
        .iter()
        .position(|cmd| contains(cmd, b"test:wal\r\n") && contains(cmd, b"HSET"))
        .unwrap();
    assert!(contains(&commands[write - 1], b"MULTI"));
    let transaction = &commands[write..];
    let retained = transaction
        .iter()
        .position(|cmd| contains(cmd, b"hello"))
        .unwrap();
    let key =
        flare_im_core_contracts::message::retention_key("app-a", "group-1", &first.message_id);
    let payload = &transaction[retained];
    assert!(contains(payload, key.as_bytes()));
    assert!(
        contains(payload, b"u:bob")
            && contains(payload, b"u:carol")
            && !contains(payload, b"u:alice")
    );
    assert!(contains(&transaction[retained + 1], b"PEXPIREAT"));
    assert!(contains(&transaction[retained + 1], key.as_bytes()));
    let receipt = transaction[retained + 2..]
        .iter()
        .take_while(|entry| !contains(entry, b"EXEC"))
        .find(|entry| contains(entry, b"PXAT"))
        .unwrap();
    assert!(contains(receipt, b"SET") && contains(receipt, b"PXAT"));
    assert!(contains(receipt, first.message_id.as_bytes()));
    assert!(contains(receipt, b"idem:app-a:alice:group-1:client-1"));
    assert!(
        commands[..write]
            .iter()
            .any(|entry| contains(entry, b"WATCH"))
    );
    assert!(
        transaction
            .iter()
            .position(|cmd| contains(cmd, b"EXEC"))
            .unwrap()
            > retained
    );
    assert_eq!(
        commands
            .iter()
            .filter(|cmd| contains(cmd, b"hello"))
            .count(),
        1
    );
    assert!(
        h.producer
            .published
            .lock()
            .unwrap()
            .iter()
            .all(|wire| !contains(wire, b"hello"))
    );
}

#[tokio::test]
async fn a_send_cancelled_before_the_wal_releases_its_reservation() {
    let harness = harness().await;
    let ctx = ctx();
    harness.exec_hangs.store(true, Ordering::SeqCst);
    let cancelled = tokio::time::timeout(
        CALLER_TIMEOUT,
        harness.handler.handle_send_message(&ctx, command()),
    )
    .await;
    assert!(cancelled.is_err(), "send should hang in seq allocation");

    let released = harness.store.wait_for_call("rollback").await;
    println!("calls after cancel: {:?}", harness.store.calls());
    assert!(released.is_some(), "reservation kept after cancellation");

    // 重发：正常处理，不再被占位挡住。
    harness.exec_hangs.store(false, Ordering::SeqCst);
    let retry = tokio::time::timeout(
        Duration::from_secs(5),
        harness.handler.handle_send_message(&ctx, command()),
    )
    .await
    .expect("retry finishes");
    let outcome = retry.expect("retry is processed, not rejected as in progress");
    assert!(!outcome.message_id.is_empty());
    assert_eq!(harness.producer.sends.load(Ordering::SeqCst), 1);
    assert_eq!(harness.accepted(), [("normal", 1)]);

    // 同一 client_msg_id 再发是重放：不再发布，也不再计用量。
    let replay = tokio::time::timeout(
        Duration::from_secs(5),
        harness.handler.handle_send_message(&ctx, command()),
    )
    .await
    .expect("replay finishes")
    .expect("replay answers the first outcome");
    assert_eq!(replay.message_id, outcome.message_id);
    assert_eq!(harness.accepted(), [("normal", 1)]);
}

#[tokio::test]
async fn a_send_cancelled_after_the_wal_commits_its_outcome() {
    let harness = harness().await;
    let ctx = ctx();
    harness.producer.hang.store(true, Ordering::SeqCst);
    let cancelled = tokio::time::timeout(
        CALLER_TIMEOUT,
        harness.handler.handle_send_message(&ctx, command()),
    )
    .await;
    assert!(cancelled.is_err(), "send should hang in publish");
    assert_eq!(harness.producer.sends.load(Ordering::SeqCst), 1);

    let committed = harness
        .store
        .wait_for_call("commit")
        .await
        .expect("accepted send cancelled without committing its outcome");
    println!("calls after cancel: {:?}", harness.store.calls());
    assert!(
        !harness.store.calls().iter().any(|c| c == "rollback"),
        "an accepted send must not release its reservation"
    );

    // 重发：拿回首发的 server_id 与 seq，不再发布。
    harness.producer.hang.store(false, Ordering::SeqCst);
    let outcome = tokio::time::timeout(
        Duration::from_secs(5),
        harness.handler.handle_send_message(&ctx, command()),
    )
    .await
    .expect("retry finishes")
    .expect("retry replays the first outcome");
    assert_eq!(
        committed,
        format!("commit {} {}", outcome.message_id, outcome.conversation_seq)
    );
    assert_eq!(outcome.conversation_seq, 1);
    assert_eq!(outcome.durability, SendAckDurability::WalAccepted);
    assert_eq!(harness.producer.sends.load(Ordering::SeqCst), 1);
    // broker 从未确认：不计 accepted（WAL 重放落库后由 writer 计 persisted）。
    assert!(harness.accepted().is_empty());
}
