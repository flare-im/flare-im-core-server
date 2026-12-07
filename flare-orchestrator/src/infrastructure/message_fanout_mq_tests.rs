//! `MessageFanoutService` against a capturing MQ producer: what reaches the storage and push
//! topics, decoded from the wire envelopes.
use crate::application::handlers::command::MessageFanoutService;
use crate::domain::ports::{
    UserSyncCompensationRepository, UserSyncCompensationTask, UserSyncIndexRepository,
};
use flare_im_core_contracts::Ctx;
use flare_im_core_contracts::constants::headers::{
    DELIVERY_MODE_PING, DELIVERY_MODE_PING_WITH_INLINE, HEADER_DELIVERY_MODE,
    HEADER_INLINE_EVENTS_TRUNCATED,
};
use flare_im_core_contracts::constants::topics::{TOPIC_MESSAGE_CREATED, TOPIC_PUSH_EVENTS};
use flare_im_core_message_pipeline::MqPushRepository;
use flare_im_core_protocol_grpc_types::common::Message;
use flare_im_core_protocol_grpc_types::common::{
    ConversationType as ProtoConversationType, EventType, MqEnvelope, MqPayloadKind, TextContent,
    message_content, mq_envelope,
};
use flare_im_server_runtime::Context;
use flare_im_server_runtime::error::Result as FlareResult;
use flare_im_server_runtime::mq::producer::{Producer, ProducerError, ProducerMessage};
use prost::Message as _;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;

#[derive(Clone)]
struct CapturedSend {
    topic: String,
    key: Option<String>,
    payload: Vec<u8>,
    headers: Option<HashMap<String, String>>,
}

#[derive(Default)]
struct CapturingProducer {
    sends: Mutex<Vec<CapturedSend>>,
    events: Option<Arc<Mutex<Vec<String>>>>,
}

#[async_trait::async_trait]
impl Producer for CapturingProducer {
    async fn send(
        &self,
        _ctx: &Ctx,
        topic: &str,
        key: Option<&str>,
        payload: Vec<u8>,
        headers: Option<HashMap<String, String>>,
    ) -> std::result::Result<(), ProducerError> {
        self.sends
            .lock()
            .expect("capture producer poisoned")
            .push(CapturedSend {
                topic: topic.to_string(),
                key: key.map(ToString::to_string),
                payload,
                headers,
            });
        if let Some(events) = &self.events {
            events
                .lock()
                .expect("events lock poisoned")
                .push(topic.to_string());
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
        "capturing-producer"
    }
}

struct RecordingUserSyncIndex {
    events: Arc<Mutex<Vec<String>>>,
    fail: bool,
}

impl RecordingUserSyncIndex {
    fn new(events: Arc<Mutex<Vec<String>>>) -> Self {
        Self {
            events,
            fail: false,
        }
    }

    fn failing(events: Arc<Mutex<Vec<String>>>) -> Self {
        Self { events, fail: true }
    }
}

#[async_trait::async_trait]
impl UserSyncIndexRepository for RecordingUserSyncIndex {
    async fn record_conversation_change(
        &self,
        _ctx: &Ctx,
        _user_ids: &[String],
        _conversation_id: &str,
        _max_conversation_seq: u64,
        _occurred_at_ms: i64,
    ) -> FlareResult<()> {
        if self.fail {
            return Err(flare_im_server_runtime::error::FlareError::system(
                "injected user sync failure".to_string(),
            ));
        }
        self.events
            .lock()
            .expect("events lock poisoned")
            .push("sync-index".to_string());
        Ok(())
    }

    async fn record_conversation_version_bump(
        &self,
        _ctx: &Ctx,
        _conversation_id: &str,
        _max_conversation_seq: u64,
        _occurred_at_ms: i64,
    ) -> FlareResult<u64> {
        if self.fail {
            return Err(flare_im_server_runtime::error::FlareError::system(
                "injected user sync failure".to_string(),
            ));
        }
        self.events
            .lock()
            .expect("events lock poisoned")
            .push("sync-conversation-version".to_string());
        Ok(1)
    }

    async fn diff_changed_conversations(
        &self,
        _ctx: &Ctx,
        _known: &[(String, u64)],
    ) -> FlareResult<Vec<crate::domain::ports::ConversationChange>> {
        Ok(Vec::new())
    }
}

#[derive(Default)]
struct RecordingUserSyncCompensation {
    tasks: Mutex<Vec<UserSyncCompensationTask>>,
}

#[async_trait::async_trait]
impl UserSyncCompensationRepository for RecordingUserSyncCompensation {
    async fn enqueue(&self, task: UserSyncCompensationTask) -> FlareResult<()> {
        self.tasks
            .lock()
            .expect("compensation tasks lock poisoned")
            .push(task);
        Ok(())
    }

    async fn claim_due(&self, _limit: usize) -> FlareResult<Vec<UserSyncCompensationTask>> {
        Ok(Vec::new())
    }

    async fn mark_completed(&self, _task_id: &str) -> FlareResult<()> {
        Ok(())
    }

    async fn mark_failed(
        &self,
        _task: UserSyncCompensationTask,
        _error: &str,
        _retry_after_ms: i64,
    ) -> FlareResult<()> {
        Ok(())
    }
}

#[tokio::test]
async fn persistent_message_fanout_writes_storage_before_push() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let producer = Arc::new(CapturingProducer {
        sends: Mutex::new(Vec::new()),
        events: Some(events.clone()),
    });
    let repository = MqPushRepository::new(producer.clone());
    let service = MessageFanoutService::new(repository)
        .with_user_sync_index(Arc::new(RecordingUserSyncIndex::new(events.clone())));
    let ctx: Ctx = Arc::new(
        Context::with_request_id("req-mainline-contract")
            .with_trace_id("trace-mainline-contract")
            .with_app_id("app-a")
            .with_user_id("sender-a"),
    );
    let message = Message {
        server_id: "message-a".to_string(),
        conversation_id: "conversation-a".to_string(),
        conversation_type: ProtoConversationType::Single as i32,
        channel_id: "stale-peer".to_string(),
        sender_id: "sender-a".to_string(),
        conversation_seq: 42,
        created_at: 1_700_000_000_000,
        ..Message::default()
    };

    service
        .persist_and_push_with_recipients(
            &ctx,
            message,
            vec!["sender-a".to_string(), "peer-b".to_string()],
            false,
            0,
        )
        .await
        .expect("fanout should succeed");

    let captured = producer
        .sends
        .lock()
        .expect("capture producer poisoned")
        .clone();
    assert_eq!(
        captured.len(),
        2,
        "persistent messages must fan out to storage and push topics"
    );
    assert_eq!(
        events.lock().expect("events lock poisoned").as_slice(),
        [TOPIC_MESSAGE_CREATED, "sync-index", TOPIC_PUSH_EVENTS],
        "user sync index must be updated after storage publish and before inline event push publish"
    );

    let storage = &captured[0];
    assert_eq!(storage.topic, TOPIC_MESSAGE_CREATED);
    assert_eq!(storage.key.as_deref(), Some("conversation-a"));
    let storage_headers = storage.headers.as_ref().expect("storage headers");
    assert_eq!(
        storage_headers.get("x-app-id").map(String::as_str),
        Some("app-a")
    );
    assert_eq!(
        storage_headers.get("x-trace-id").map(String::as_str),
        Some("trace-mainline-contract")
    );
    assert_eq!(
        storage_headers.get("persistence-only").map(String::as_str),
        Some("true")
    );
    let storage_envelope =
        MqEnvelope::decode(storage.payload.as_slice()).expect("decode storage envelope");
    assert!(storage_envelope.persistence_only);
    assert!(!storage_envelope.push_only);
    assert!(storage_envelope.recipient_user_ids.is_empty());

    let Some(mq_envelope::Payload::Message(storage_message)) = storage_envelope.payload else {
        panic!("storage envelope must carry message payload");
    };
    assert_eq!(storage_message.server_id, "message-a");
    assert_eq!(
        storage_message.channel_id, "peer-b",
        "single-chat channel_id must be normalized before storage fanout"
    );

    let push = &captured[1];
    assert_eq!(push.topic, TOPIC_PUSH_EVENTS);
    assert_eq!(push.key.as_deref(), Some("conversation-a"));
    let push_headers = push.headers.as_ref().expect("push headers");
    assert_eq!(
        push_headers.get("push-only").map(String::as_str),
        Some("true")
    );
    assert_eq!(
        push_headers.get(HEADER_DELIVERY_MODE).map(String::as_str),
        Some(DELIVERY_MODE_PING_WITH_INLINE)
    );
    assert_eq!(
        push_headers
            .get(HEADER_INLINE_EVENTS_TRUNCATED)
            .map(String::as_str),
        Some("false")
    );
    let push_envelope =
        MqEnvelope::decode(push.payload.as_slice()).expect("decode inline event envelope");
    assert!(push_envelope.push_only);
    assert!(!push_envelope.persistence_only);
    assert_eq!(push_envelope.payload_kind, MqPayloadKind::Event as i32);
    assert_eq!(
        push_envelope.recipient_user_ids,
        vec!["sender-a".to_string(), "peer-b".to_string()]
    );

    let Some(mq_envelope::Payload::Event(push_event)) = push_envelope.payload else {
        panic!("push envelope must carry inline message event payload");
    };
    assert_eq!(push_event.event_id, "message-inline:message-a");
    assert_eq!(push_event.r#type, EventType::EventMessage as i32);
    let Some(flare_im_core_protocol_grpc_types::common::event::Payload::Message(push_message)) =
        push_event.payload
    else {
        panic!("inline event must carry message payload");
    };
    assert_eq!(push_message.server_id, "message-a");
    assert_eq!(push_message.channel_id, "peer-b");
}

#[tokio::test]
async fn large_conversation_fanout_uses_inline_event() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let producer = Arc::new(CapturingProducer {
        sends: Mutex::new(Vec::new()),
        events: Some(events.clone()),
    });
    let repository = MqPushRepository::new(producer.clone());
    let service = MessageFanoutService::new(repository)
        .with_user_sync_index(Arc::new(RecordingUserSyncIndex::new(events.clone())));
    let ctx: Ctx = Arc::new(
        Context::with_request_id("req-large-conversation-ping")
            .with_trace_id("trace-large-conversation-ping")
            .with_app_id("app-a")
            .with_user_id("sender-a"),
    );
    let message = Message {
        server_id: "message-large-a".to_string(),
        conversation_id: "conversation-large-a".to_string(),
        conversation_type: ProtoConversationType::Group as i32,
        channel_id: "conversation-large-a".to_string(),
        sender_id: "sender-a".to_string(),
        conversation_seq: 777,
        created_at: 1_700_000_000_777,
        content: Some(flare_im_core_protocol_grpc_types::common::MessageContent {
            content: Some(message_content::Content::Text(TextContent {
                text: "large room payload should stay off push ping".to_string(),
                mentions: vec![],
            })),
        }),
        ..Message::default()
    };

    service
        .persist_and_push_with_recipients(&ctx, message, Vec::new(), true, 0)
        .await
        .expect("fanout should succeed");

    let captured = producer
        .sends
        .lock()
        .expect("capture producer poisoned")
        .clone();
    assert_eq!(captured.len(), 2);
    assert_eq!(
        events.lock().expect("events lock poisoned").as_slice(),
        [
            TOPIC_MESSAGE_CREATED,
            "sync-conversation-version",
            TOPIC_PUSH_EVENTS
        ],
        "large conversation fanout must persist, bump conversation version, then publish inline event"
    );

    let push = &captured[1];
    assert_eq!(push.topic, TOPIC_PUSH_EVENTS);
    assert_eq!(push.key.as_deref(), Some("conversation-large-a"));
    let push_headers = push.headers.as_ref().expect("push headers");
    assert_eq!(
        push_headers.get("push-only").map(String::as_str),
        Some("true")
    );
    // 统一读扩散：大群也内联 event 投递（PingWithInline），经会话级 publish + 网关在线订阅广播。
    assert_eq!(
        push_headers.get(HEADER_DELIVERY_MODE).map(String::as_str),
        Some(DELIVERY_MODE_PING_WITH_INLINE)
    );
    assert_eq!(
        push_headers
            .get(HEADER_INLINE_EVENTS_TRUNCATED)
            .map(String::as_str),
        Some("false")
    );

    let push_envelope =
        MqEnvelope::decode(push.payload.as_slice()).expect("decode inline event envelope");
    assert!(push_envelope.push_only);
    assert!(!push_envelope.persistence_only);
    assert_eq!(push_envelope.payload_kind, MqPayloadKind::Event as i32);
    assert_eq!(push_envelope.conversation_id, "conversation-large-a");
    assert_eq!(push_envelope.seq, 777);
    assert_eq!(
        push_envelope.recipient_user_ids,
        Vec::<String>::new(),
        "large conversation inline event must not carry materialized push recipients"
    );

    let Some(mq_envelope::Payload::Event(event)) = push_envelope.payload else {
        panic!("inline event envelope must carry event");
    };
    assert_eq!(event.event_id, "message-inline:message-large-a");
    assert_eq!(event.conversation_id, "conversation-large-a");
    assert_eq!(event.conversation_seq, 777);
    assert_eq!(event.r#type, EventType::EventMessage as i32);
    assert!(
        event.payload.is_some(),
        "inline event must carry message payload for read-fanout broadcast"
    );
}

/// 大会话即使**带着**收件人名单，内联事件也不能把名单塞进去。
///
/// 上面那条用例传的是空名单，覆盖不到真正出事的路径：ping 分支早就按
/// large_conversation 丢弃名单了，inline 分支却无条件透传，两条路径对同一个
/// 阈值处理不一致。
///
/// 线上后果：2 万人会话的一条消息产生一条 1.6MB 的 push.events 信封；
/// push-server 处理它的工作量与群规模成正比，超过 ack_wait(30s) 就被重投，
/// 重投再生成一遍 —— 自我放大。表现为恒定满核、内存爬升、日志静默、
/// 消费者 30 秒确认 0 条却落后几十万条，清空队列能好但一有大群消息就复发。
#[tokio::test]
async fn large_conversation_inline_event_drops_materialized_recipients() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let producer = Arc::new(CapturingProducer {
        sends: Mutex::new(Vec::new()),
        events: Some(events.clone()),
    });
    let repository = MqPushRepository::new(producer.clone());
    let service = MessageFanoutService::new(repository)
        .with_user_sync_index(Arc::new(RecordingUserSyncIndex::new(events.clone())));
    let ctx: Ctx = Arc::new(
        Context::with_request_id("req-large-inline-recipients")
            .with_trace_id("trace-large-inline-recipients")
            .with_app_id("app-a")
            .with_user_id("sender-a"),
    );
    let message = Message {
        server_id: "message-large-b".to_string(),
        conversation_id: "conversation-large-b".to_string(),
        conversation_type: ProtoConversationType::Group as i32,
        channel_id: "conversation-large-b".to_string(),
        sender_id: "sender-a".to_string(),
        conversation_seq: 888,
        created_at: 1_700_000_000_888,
        content: Some(flare_im_core_protocol_grpc_types::common::MessageContent {
            content: Some(message_content::Content::Text(TextContent {
                text: "roster must not ride along".to_string(),
                mentions: vec![],
            })),
        }),
        ..Message::default()
    };

    // 物化了一整份收件人名单 —— 正是大群会出现的形态
    let recipients: Vec<String> = (0..2_000).map(|i| format!("loaduser{i:06}")).collect();

    service
        .persist_and_push_with_recipients(&ctx, message, recipients, true, 0)
        .await
        .expect("fanout should succeed");

    let captured = producer
        .sends
        .lock()
        .expect("capture producer poisoned")
        .clone();
    let push = captured
        .iter()
        .find(|send| send.topic == TOPIC_PUSH_EVENTS)
        .expect("inline event must be published");
    let push_envelope =
        MqEnvelope::decode(push.payload.as_slice()).expect("decode inline event envelope");
    assert_eq!(
        push_envelope.recipient_user_ids,
        Vec::<String>::new(),
        "大会话的内联事件不得携带物化收件人：整份名单会让单条信封涨到 MB 级，\
         push-server 处理不完就被重投，进而自我放大"
    );
    assert!(
        push.payload.len() < 64 * 1024,
        "单条信封必须与群规模脱钩，实际 {} 字节",
        push.payload.len()
    );
}

#[tokio::test]
async fn inline_push_kill_switch_uses_notify_pull_ping_for_small_conversation() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let producer = Arc::new(CapturingProducer {
        sends: Mutex::new(Vec::new()),
        events: Some(events.clone()),
    });
    let repository = MqPushRepository::new(producer.clone());
    let service = MessageFanoutService::new(repository)
        .with_inline_message_push_enabled(false)
        .with_user_sync_index(Arc::new(RecordingUserSyncIndex::new(events.clone())));
    let ctx: Ctx = Arc::new(
        Context::with_request_id("req-inline-kill-switch")
            .with_trace_id("trace-inline-kill-switch")
            .with_app_id("app-a")
            .with_user_id("sender-a"),
    );
    let message = Message {
        server_id: "message-inline-off".to_string(),
        conversation_id: "conversation-inline-off".to_string(),
        conversation_type: ProtoConversationType::Single as i32,
        channel_id: "peer-b".to_string(),
        sender_id: "sender-a".to_string(),
        conversation_seq: 9,
        created_at: 1_700_000_000_009,
        ..Message::default()
    };

    service
        .persist_and_push_with_recipients(
            &ctx,
            message,
            vec!["sender-a".to_string(), "peer-b".to_string()],
            false,
            0,
        )
        .await
        .expect("fanout should succeed");

    let captured = producer
        .sends
        .lock()
        .expect("capture producer poisoned")
        .clone();
    assert_eq!(captured.len(), 2);
    assert_eq!(
        events.lock().expect("events lock poisoned").as_slice(),
        [TOPIC_MESSAGE_CREATED, "sync-index", TOPIC_PUSH_EVENTS],
        "kill switch must preserve storage and sync index ordering before ping"
    );

    let push = &captured[1];
    let push_headers = push.headers.as_ref().expect("push headers");
    assert_eq!(
        push_headers.get(HEADER_DELIVERY_MODE).map(String::as_str),
        Some(DELIVERY_MODE_PING)
    );
    let push_envelope = MqEnvelope::decode(push.payload.as_slice()).expect("decode ping envelope");
    assert!(!push_envelope.large_conversation);
    assert_eq!(
        push_envelope.recipient_user_ids,
        vec!["sender-a".to_string(), "peer-b".to_string()]
    );
    let Some(mq_envelope::Payload::Event(event)) = push_envelope.payload else {
        panic!("ping envelope must carry event watermark");
    };
    assert_eq!(event.event_id, "message-ping:message-inline-off");
    assert!(event.payload.is_none());
}

#[tokio::test]
async fn user_sync_failure_does_not_block_large_conversation_fanout() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let producer = Arc::new(CapturingProducer {
        sends: Mutex::new(Vec::new()),
        events: Some(events.clone()),
    });
    let repository = MqPushRepository::new(producer.clone());
    let compensation = Arc::new(RecordingUserSyncCompensation::default());
    let service = MessageFanoutService::new(repository)
        .with_user_sync_index(Arc::new(RecordingUserSyncIndex::failing(events.clone())))
        .with_user_sync_compensation(compensation.clone());
    let ctx: Ctx = Arc::new(
        Context::with_request_id("req-user-sync-failure")
            .with_trace_id("trace-user-sync-failure")
            .with_app_id("app-a")
            .with_user_id("sender-a"),
    );
    let message = Message {
        server_id: "message-sync-failure".to_string(),
        conversation_id: "conversation-sync-failure".to_string(),
        conversation_type: ProtoConversationType::Group as i32,
        channel_id: "conversation-sync-failure".to_string(),
        sender_id: "sender-a".to_string(),
        conversation_seq: 1001,
        created_at: 1_700_000_001_001,
        ..Message::default()
    };

    service
        .persist_and_push_with_recipients(&ctx, message, Vec::new(), true, 0)
        .await
        .expect("fanout should continue when user sync is deferred");

    assert_eq!(
        events.lock().expect("events lock poisoned").as_slice(),
        [TOPIC_MESSAGE_CREATED, TOPIC_PUSH_EVENTS],
        "user_sync failure must not block push publication"
    );
    let captured = producer.sends.lock().expect("capture producer poisoned");
    assert_eq!(captured.len(), 2);
    let push = &captured[1];
    let push_envelope =
        MqEnvelope::decode(push.payload.as_slice()).expect("decode inline event envelope");
    assert_eq!(push_envelope.conversation_id, "conversation-sync-failure");
    // 统一读扩散：大群内联 event（不再设置 envelope.large_conversation ping 标记）。
    assert!(!push_envelope.large_conversation);
    assert_eq!(push_envelope.recipient_user_ids, Vec::<String>::new());
    let compensation_tasks = compensation
        .tasks
        .lock()
        .expect("compensation tasks lock poisoned");
    assert_eq!(compensation_tasks.len(), 1);
    assert_eq!(
        compensation_tasks[0].kind,
        crate::domain::ports::UserSyncCompensationKind::ConversationVersionBump
    );
    assert_eq!(
        compensation_tasks[0].conversation_id,
        "conversation-sync-failure"
    );
    assert_eq!(compensation_tasks[0].max_conversation_seq, 1001);
    assert!(
        compensation_tasks[0].user_ids.is_empty(),
        "large conversation compensation must not retain materialized recipients"
    );
}
