use std::sync::Arc;

use flare_im_core_contracts::Ctx;
use flare_im_core_message_pipeline::{MqPushRepository, PushRepository};
use flare_im_server_runtime::error::Result;
use flare_proto::common::Message;
use tracing::instrument;

use crate::domain::repository::{
    UserSyncCompensationRepository, UserSyncCompensationTask, UserSyncIndexRepository,
};

/// 主消息流 fanout 服务。
///
/// 输入消息已经由 `flare-message-ingest` 完成校验、seq 分配、conversation ensure、WAL 和 Hook。
/// 本服务只负责把主流中的持久消息拆到存储流与推送流。
pub struct MessageFanoutService {
    push_repository: Arc<MqPushRepository>,
    user_sync_index: Option<Arc<dyn UserSyncIndexRepository>>,
    user_sync_compensation: Option<Arc<dyn UserSyncCompensationRepository>>,
    inline_message_push_enabled: bool,
    /// 扇出耗时指标。全程服务端时钟，见 observe_fanout_latency 的说明。
    metrics: flare_im_core_service_kit::metrics::MessageOrchestratorMetrics,
}

/// 取消息的**服务端**摄入时刻（毫秒），取不到返回 0（调用方据此跳过统计）。
///
/// 注意不能用 `message.created_at`：那一列存的是**客户端**时钟，
/// 客户端时钟偏了服务端就跟着偏（实测有客户端慢 34 秒），
/// 拿它算服务端耗时会得出负数或荒谬的值。
pub fn ingestion_ts_from_headers(headers: &std::collections::HashMap<String, String>) -> i64 {
    flare_im_core_contracts::timeline::extract_timeline_from_extra(headers, 0).ingestion_ts
}

struct UserSyncCompensationRequest<'a> {
    ctx: &'a Ctx,
    recipient_user_ids: &'a [String],
    conversation_id: &'a str,
    max_conversation_seq: u64,
    occurred_at_ms: i64,
    large_conversation: bool,
    source_error: &'a str,
}

impl MessageFanoutService {
    pub fn new(push_repository: Arc<MqPushRepository>) -> Self {
        Self {
            push_repository,
            user_sync_index: None,
            user_sync_compensation: None,
            inline_message_push_enabled: true,
            metrics: flare_im_core_service_kit::metrics::MessageOrchestratorMetrics::default(),
        }
    }

    pub fn with_user_sync_index(
        mut self,
        user_sync_index: Arc<dyn UserSyncIndexRepository>,
    ) -> Self {
        self.user_sync_index = Some(user_sync_index);
        self
    }

    pub fn with_user_sync_compensation(
        mut self,
        user_sync_compensation: Arc<dyn UserSyncCompensationRepository>,
    ) -> Self {
        self.user_sync_compensation = Some(user_sync_compensation);
        self
    }

    pub fn with_inline_message_push_enabled(mut self, enabled: bool) -> Self {
        self.inline_message_push_enabled = enabled;
        self
    }

    fn normalize_single_chat_routing(
        &self,
        mut message: Message,
        recipient_user_ids: &[String],
    ) -> Message {
        use crate::domain::model::ConversationType;

        if ConversationType::from_proto(message.conversation_type) != ConversationType::Single {
            return message;
        }

        let sender_id = message.sender_id.trim();
        let Some(peer_id) = recipient_user_ids
            .iter()
            .map(|id| id.trim())
            .find(|id| !id.is_empty() && *id != sender_id)
        else {
            return message;
        };

        if message.channel_id.trim() != peer_id {
            tracing::warn!(
                conversation_id = %message.conversation_id,
                message_id = %message.server_id,
                sender_id = %message.sender_id,
                old_channel_id = %message.channel_id,
                normalized_channel_id = %peer_id,
                "Normalized single chat message channel_id from resolved recipient"
            );
            message.channel_id = peer_id.to_string();
        }

        message
    }

    #[instrument(skip(self, recipient_user_ids), fields(
        conversation_id = %message.conversation_id,
        message_id = %message.server_id,
        recipient_count = recipient_user_ids.len(),
        large_conversation,
    ))]
    pub async fn persist_and_push_with_recipients(
        &self,
        ctx: &Ctx,
        message: Message,
        recipient_user_ids: Vec<String>,
        large_conversation: bool,
        // 服务端摄入时刻（毫秒），来自 MQ 信封的 timeline header。
        // 传 0 表示取不到，指标会跳过这一条。
        ingestion_ts_ms: i64,
    ) -> Result<()> {
        tracing::trace!(
            conversation_id = %message.conversation_id,
            message_id = %message.server_id,
            recipient_count = recipient_user_ids.len(),
            large_conversation,
            "Fanout persistent message to storage and push topics"
        );

        let message = if large_conversation {
            message
        } else {
            self.normalize_single_chat_routing(message, &recipient_user_ids)
        };
        let conversation_id = message.conversation_id.clone();
        let recipient_count = recipient_user_ids.len();
        // 统一读扩散：大群也始终内联 event 投递（经会话级 publish + 网关在线订阅广播），不再发空收件人 ping。
        // 仅当显式关闭内联推送时才回退 notify+pull ping。
        let use_notify_pull_ping = !self.inline_message_push_enabled;
        // 分段计时：单条扇出实测约 143ms（在途 36 ÷ 排空 252/s），而 Redis 只占
        // 0.073ms，必须知道时间具体花在哪一段，否则优化只能靠猜。
        // 复用既有的 send_stage 直方图，不新增指标面。
        self.publish_to_storage(ctx, &message, &conversation_id)
            .await?;
        let t_sync = std::time::Instant::now();
        self.record_user_sync(
            ctx,
            &message,
            &recipient_user_ids,
            &conversation_id,
            large_conversation,
        )
        .await;
        self.metrics
            .observe_send_stage("orch_sync_index", "ok", t_sync.elapsed());
        let t_push = std::time::Instant::now();
        if use_notify_pull_ping {
            tracing::info!(
                conversation_id = %conversation_id,
                message_id = %message.server_id,
                recipient_count,
                large_conversation,
                inline_message_push_enabled = self.inline_message_push_enabled,
                "Persistent message fanout uses notify+pull ping"
            );
            let ping_recipient_user_ids = if large_conversation {
                Vec::new()
            } else {
                recipient_user_ids
            };
            self.metrics
                .observe_fanout_latency("ping", recipient_count, ingestion_ts_ms);
            let r = self
                .push_repository
                .push_only_message_ping(
                    ctx,
                    &message,
                    ping_recipient_user_ids,
                    conversation_id,
                    large_conversation,
                )
                .await;
            self.metrics
                .observe_send_stage("orch_push_ping", "ok", t_push.elapsed());
            r
        } else {
            // 投出去的这一刻记扇出耗时：ingestion_ts 是摄入时写进 timeline 的服务端时刻，
            // 与此处的 now 同源，所以这个数字不掺客户端时钟偏差，也不含跨网 RTT。
            self.metrics
                .observe_fanout_latency("inline", recipient_count, ingestion_ts_ms);
            // 大会话同样不能把整份收件人名单塞进一条内联事件 —— 上面的 ping 路径
            // 早就这么做了，inline 这条却漏了，两条路径对同一个阈值处理不一致。
            //
            // 后果实测：2 万人的会话一条消息就产生一条 1.6MB 的
            // flare.im.push.events 信封；push-server 处理它的工作量与群规模成正比，
            // 超过 ack_wait(30s) 就被重投，重投又再生成一遍 —— 自我放大，
            // 表现为 push-server 恒定满核、内存持续爬升、日志完全静默、
            // 消费者 30 秒确认 0 条却落后几十万条。清空队列能好，一有大群消息就复发。
            //
            // 收件人为空时 push-server 走 publish_event_broadcast_task：发**一条**
            // 按会话广播的任务，各网关节点用本地订阅表过滤投递，
            // 代价 O(在线/节点)，与群人数无关。离线成员靠会话版本号增量拉兜底。
            let inline_recipient_user_ids = if large_conversation {
                Vec::new()
            } else {
                recipient_user_ids
            };
            let r = self
                .push_repository
                .push_only_message_inline_event(
                    ctx,
                    &message,
                    inline_recipient_user_ids,
                    conversation_id,
                )
                .await;
            self.metrics.observe_send_stage(
                "orch_push_publish",
                if r.is_ok() { "ok" } else { "err" },
                t_push.elapsed(),
            );
            r
        }
    }

    /// 投递到存储流，并按结果记 `orch_persist_publish` 阶段耗时。
    async fn publish_to_storage(
        &self,
        ctx: &Ctx,
        message: &Message,
        conversation_id: &str,
    ) -> Result<()> {
        let t_persist = std::time::Instant::now();
        let persist_result = self
            .push_repository
            .persistence_only_message(ctx, message.clone(), conversation_id.to_string())
            .await;
        self.metrics.observe_send_stage(
            "orch_persist_publish",
            if persist_result.is_ok() { "ok" } else { "err" },
            t_persist.elapsed(),
        );
        persist_result
    }

    /// 记录用户同步索引；失败不阻断扇出，转入补偿队列。
    async fn record_user_sync(
        &self,
        ctx: &Ctx,
        message: &Message,
        recipient_user_ids: &[String],
        conversation_id: &str,
        large_conversation: bool,
    ) {
        let recipient_count = recipient_user_ids.len();
        if let Some(user_sync_index) = &self.user_sync_index {
            let sync_result = if large_conversation {
                user_sync_index
                    .record_conversation_version_bump(
                        ctx,
                        conversation_id,
                        message.conversation_seq,
                        message.created_at,
                    )
                    .await
                    .map(|version| {
                        tracing::trace!(
                            conversation_id = %conversation_id,
                            conversation_seq = message.conversation_seq,
                            conversation_version = version,
                            "Recorded large conversation sync version"
                        );
                    })
            } else {
                user_sync_index
                    .record_conversation_change(
                        ctx,
                        recipient_user_ids,
                        conversation_id,
                        message.conversation_seq,
                        message.created_at,
                    )
                    .await
            };
            if let Err(error) = sync_result {
                tracing::warn!(
                    error = %error,
                    conversation_id = %conversation_id,
                    message_id = %message.server_id,
                    conversation_seq = message.conversation_seq,
                    recipient_count,
                    large_conversation,
                    "User sync index update deferred; fanout continues"
                );
                let source_error = error.to_string();
                self.enqueue_user_sync_compensation(UserSyncCompensationRequest {
                    ctx,
                    recipient_user_ids,
                    conversation_id,
                    max_conversation_seq: message.conversation_seq,
                    occurred_at_ms: message.created_at,
                    large_conversation,
                    source_error: &source_error,
                })
                .await;
            }
        }
    }

    async fn enqueue_user_sync_compensation(&self, request: UserSyncCompensationRequest<'_>) {
        let Some(repository) = &self.user_sync_compensation else {
            return;
        };
        let due_at_ms = UserSyncCompensationTask::due_now_ms();
        let task = if request.large_conversation {
            UserSyncCompensationTask::conversation_version_bump(
                request.ctx,
                request.conversation_id,
                request.max_conversation_seq,
                request.occurred_at_ms,
                due_at_ms,
            )
        } else {
            UserSyncCompensationTask::eager_user_changes(
                request.ctx,
                request.recipient_user_ids,
                request.conversation_id,
                request.max_conversation_seq,
                request.occurred_at_ms,
                due_at_ms,
            )
        };

        let Some(task) = task else {
            return;
        };
        if let Err(error) = repository.enqueue(task.clone()).await {
            tracing::warn!(
                error = %error,
                source_error = %request.source_error,
                task_id = %task.task_id,
                conversation_id = %request.conversation_id,
                "failed to enqueue user_sync compensation task"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flare_im_core_contracts::constants::headers::{
        DELIVERY_MODE_PING, DELIVERY_MODE_PING_WITH_INLINE, HEADER_DELIVERY_MODE,
        HEADER_INLINE_EVENTS_TRUNCATED,
    };
    use flare_im_core_contracts::constants::topics::{TOPIC_MESSAGE_CREATED, TOPIC_PUSH_EVENTS};
    use flare_im_server_runtime::Context;
    use flare_im_server_runtime::error::Result as FlareResult;
    use flare_im_server_runtime::mq::producer::{Producer, ProducerError, ProducerMessage};
    use flare_proto::common::{
        ConversationType as ProtoConversationType, EventType, MqEnvelope, MqPayloadKind,
        TextContent, message_content, mq_envelope,
    };
    use prost::Message as _;
    use std::collections::HashMap;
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
        ) -> FlareResult<Vec<crate::domain::repository::ConversationChange>> {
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
                .with_tenant_id("tenant-a")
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
            storage_headers.get("x-tenant-id").map(String::as_str),
            Some("tenant-a")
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
        let Some(flare_proto::common::event::Payload::Message(push_message)) = push_event.payload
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
                .with_tenant_id("tenant-a")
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
            content: Some(flare_proto::common::MessageContent {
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
                .with_tenant_id("tenant-a")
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
            content: Some(flare_proto::common::MessageContent {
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
                .with_tenant_id("tenant-a")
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
        let push_envelope =
            MqEnvelope::decode(push.payload.as_slice()).expect("decode ping envelope");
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
                .with_tenant_id("tenant-a")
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
            crate::domain::repository::UserSyncCompensationKind::ConversationVersionBump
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
}
