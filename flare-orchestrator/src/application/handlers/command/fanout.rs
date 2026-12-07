use std::sync::Arc;

use flare_im_core_contracts::Ctx;
use flare_im_core_message_pipeline::{MqPushRepository, PushRepository};
use flare_im_core_protocol_grpc_types::common::Message;
use flare_im_server_runtime::error::Result;
use tracing::instrument;

use crate::domain::ports::{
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
        use flare_im_core_message_pipeline::ConversationType;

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
