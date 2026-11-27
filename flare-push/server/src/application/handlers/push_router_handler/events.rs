//! 事件扇出：按用户、按在线索引、按会话广播，以及纯会话 ping 的合并路径。

use super::*;
use flare_im_core_contracts::domain::push_task::{PushTask, PushTaskPayloadKind};

impl PushRouterHandler {
    /// 整批事件都是已读回执时，只推在线、绝不生成离线任务。
    ///
    /// 离线用户拿到别人的已读回执毫无用处：它不该弹通知，读状态下次同步自然会带到。
    /// 但它走的是和普通消息一样的扇出，于是在大群里按成员数放大——
    /// 线上实测：一次登录客户端标记已读产生 11 条回执事件，在 10 万人的会话里
    /// 被展开成 25,613 条离线信封；push-server 随后满核空转，perf 显示时间全花在
    /// 反复 decode PushEventRequest 的 user_ids 重复字段上。
    ///
    /// 必须**整批**都是回执才成立：一批里混着真实消息事件时照常走离线推送，
    /// 否则会把该弹的通知一起吞掉。
    pub(super) fn events_are_read_receipts_only(req: &access_gateway::PushEventRequest) -> bool {
        !req.events.is_empty()
            && req
                .events
                .iter()
                .all(|event| EventType::try_from(event.r#type) == Ok(EventType::EventReadReceipt))
    }

    pub(super) fn pure_conversation_ping(
        req: &access_gateway::PushEventRequest,
    ) -> Option<(String, u64)> {
        if !req.events.is_empty() {
            return None;
        }
        if req.conversation_id.trim().is_empty() || req.max_conversation_seq == 0 {
            return None;
        }
        let mode = EventEnvelopeDeliveryMode::try_from(req.delivery_mode).ok()?;
        matches!(mode, EventEnvelopeDeliveryMode::Ping)
            .then(|| (req.conversation_id.clone(), req.max_conversation_seq))
    }

    pub(super) fn event_conversation_id(req: &access_gateway::PushEventRequest) -> String {
        if !req.conversation_id.trim().is_empty() {
            return req.conversation_id.clone();
        }
        req.events
            .first()
            .map(|event| event.conversation_id.clone())
            .unwrap_or_default()
    }

    pub(super) fn event_message_id(req: &access_gateway::PushEventRequest) -> String {
        if let Some(event) = req.events.first() {
            return if event.event_id.is_empty() {
                format!("event-{}", uuid::Uuid::new_v4())
            } else {
                event.event_id.clone()
            };
        }
        if let Some((conversation_id, max_seq)) = Self::pure_conversation_ping(req) {
            return format!("conversation-ping:{conversation_id}:{max_seq}");
        }
        format!("event-{}", uuid::Uuid::new_v4())
    }

    pub(super) async fn publish_event_to_user_batch(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        req: &access_gateway::PushEventRequest,
        user_ids: &[String],
        online_only: bool,
    ) -> Result<()> {
        if user_ids.is_empty() {
            return Ok(());
        }

        let priority = req.options.as_ref().map(|o| o.priority).unwrap_or(5);
        let expire_at = req
            .options
            .as_ref()
            .map(|o| o.expire_at_ms)
            .filter(|expire_at| *expire_at > 0);
        let conversation_id = Self::event_conversation_id(req);
        let message_id = Self::event_message_id(req);

        let mut push_req = req.clone();
        push_req.user_ids = user_ids.to_vec();
        let push_payload = push_req.encode_to_vec();
        let metadata = HashMap::new();
        let tenant_id = self.request_tenant_id(ctx)?.to_string();
        // 设备可达状态必须查：把所有收件人的设备都当成活跃会让 `publish_targeted_tasks`
        // 一个离线任务都建不出来——群消息走的正是这条内联事件路径，于是不在线的群成员
        // 收不到任何推送通知，只能等下次自己打开 app 拉。
        //
        // 但**在线投递不能因此收窄**：内联事件本身就是实时投递的载体，只按在线状态
        // 二选一的话，任何被误判成离线的连接（在线索引有滞后）都会当场丢掉实时消息。
        // 所以下面用 `OnlineLeg::Everyone`：所有人照发在线任务（没连上的天然丢弃），
        // 不活跃的已绑定设备**另外**再补离线推送任务。宁可多一条推送，不能少一条消息。
        //
        // 只推在线的载荷（纯 ping、已读回执）用不到可达状态，不为它多读一次。
        let reachability = if online_only {
            HashMap::new()
        } else {
            self.load_reachability(ctx, user_ids).await?
        };
        self.publish_targeted_tasks_inner(
            ctx,
            user_ids,
            &reachability,
            PushTaskTemplate {
                message_id: &message_id,
                conversation_id: &conversation_id,
                tenant_id: &tenant_id,
                priority,
                expire_at,
                push_payload: &push_payload,
                headers: &metadata,
                payload_kind: PushTaskPayloadKind::Event,
            },
            online_only,
            // 内联事件：在线照发、离线补推，两者不互斥
            OnlineLeg::Everyone,
            None,
        )
        .await
    }

    pub(super) async fn publish_event_to_online_index_batch(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        req: &access_gateway::PushEventRequest,
        user_ids: &[String],
    ) -> Result<()> {
        if user_ids.is_empty() {
            return Ok(());
        }

        let priority = req.options.as_ref().map(|o| o.priority).unwrap_or(5);
        let expire_at = req
            .options
            .as_ref()
            .map(|o| o.expire_at_ms)
            .filter(|expire_at| *expire_at > 0);
        let conversation_id = Self::event_conversation_id(req);
        let message_id = Self::event_message_id(req);

        let mut push_req = req.clone();
        push_req.user_ids = user_ids.to_vec();
        let push_payload = push_req.encode_to_vec();
        let metadata = HashMap::new();
        let tenant_id = self.request_tenant_id(ctx)?.to_string();
        // 名单本身来自会话在线索引：全员发在线任务，只推在线，用不到设备可达状态。
        self.publish_targeted_tasks_inner(
            ctx,
            user_ids,
            &HashMap::new(),
            PushTaskTemplate {
                message_id: &message_id,
                conversation_id: &conversation_id,
                tenant_id: &tenant_id,
                priority,
                expire_at,
                push_payload: &push_payload,
                headers: &metadata,
                payload_kind: PushTaskPayloadKind::Event,
            },
            true,
            OnlineLeg::Everyone,
            None,
        )
        .await
    }

    /// 统一读扩散：成员制会话内联事件（ingest 不物化收件人 → user_ids 空）→ 发**一个**在线任务按会话广播。
    /// push-worker 解码后经 `broadcast_deliver_to_conversation` 扇给所有网关节点，各节点用本地会话订阅表
    /// 过滤投递（O(在线/节点)，与群人数无关）。离线成员靠 conversation 版本号增量拉兜底（orchestrator 已 bump）。
    pub(super) async fn publish_event_broadcast_task(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        req: access_gateway::PushEventRequest,
        conversation_id: String,
    ) -> Result<()> {
        let priority = req.options.as_ref().map(|o| o.priority).unwrap_or(5);
        let expire_at = req
            .options
            .as_ref()
            .map(|o| o.expire_at_ms)
            .filter(|expire_at| *expire_at > 0);
        let message_id = Self::event_message_id(&req);
        let tenant_id = self.request_tenant_id(ctx)?.to_string();

        // user_ids 在读扩散下不再使用（网关按会话订阅投递）；保持为空避免误导下游。
        let push_payload = req.encode_to_vec();
        let message_id_for_offline = message_id.clone();
        let push_payload_for_offline = push_payload.clone();
        let task = PushTask {
            user_id: String::new(),
            message_id,
            conversation_id: conversation_id.clone(),
            tenant_id,
            priority,
            expire_at,
            push_payload,
            headers: HashMap::new(),
            payload_kind: PushTaskPayloadKind::Event,
            ..Default::default()
        };
        self.publisher
            .publish_online_task(ctx, Some(&conversation_id), task)
            .await
            .map_err(|e| {
                map_infra_error(
                    e,
                    ErrorCode::ServiceUnavailable,
                    "Failed to publish conversation broadcast push task",
                )
            })?;

        // 上面的广播只到连着的设备（网关按会话订阅投递）。不活跃的设备靠离线推送：
        // 被点名的人直接推，其余进会话的波次，按会话限频枚举接收者。
        self.conversation_offline_alerts(
            ctx,
            &conversation_id,
            OfflineFanoutTemplate {
                message_id: &message_id_for_offline,
                priority,
                expire_at,
                push_payload: &push_payload_for_offline,
            },
        )
        .await;
        Ok(())
    }

    pub(super) async fn handle_conversation_ping_without_recipients(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        req: access_gateway::PushEventRequest,
        conversation_id: String,
    ) -> Result<()> {
        let online_user_ids = self
            .conversation_online_index
            .online_user_ids(ctx, &conversation_id)
            .await
            .map_err(|e| {
                map_infra_error(
                    e,
                    ErrorCode::ServiceUnavailable,
                    "Failed to query conversation online index",
                )
            })?;
        if online_user_ids.is_empty() {
            tracing::trace!(
                conversation_id = %conversation_id,
                "Recipient-less conversation ping has no online users"
            );
            return Ok(());
        }
        self.publish_event_to_online_index_batch(ctx, &req, &online_user_ids)
            .await?;

        tracing::trace!(
            conversation_id = %conversation_id,
            online_user_count = online_user_ids.len(),
            "Resolved recipient-less conversation ping through online index"
        );
        Ok(())
    }

    pub(super) async fn handle_coalesced_conversation_ping_without_recipients(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        req: access_gateway::PushEventRequest,
        conversation_id: String,
        max_conversation_seq: u64,
    ) -> Result<()> {
        let Some(coalescer) = &self.conversation_ping_coalescer else {
            return self
                .handle_conversation_ping_without_recipients(ctx, req, conversation_id)
                .await;
        };

        let tenant_id = self.request_tenant_id(ctx)?.to_string();
        let key = ConversationPingCoalesceKey::new(tenant_id, conversation_id.clone());
        let pending =
            pending_conversation_ping_request(&req, &conversation_id, max_conversation_seq);

        match coalescer.observe(key.clone(), pending).await {
            ConversationPingCoalesceDecision::SendNow => {
                self.handle_conversation_ping_without_recipients(ctx, req, conversation_id)
                    .await
            }
            ConversationPingCoalesceDecision::ScheduleAfter(delay) => {
                self.spawn_coalesced_conversation_ping(ctx.clone(), coalescer.clone(), key, delay);
                Ok(())
            }
            ConversationPingCoalesceDecision::Suppressed => {
                tracing::trace!(
                    conversation_id = %conversation_id,
                    max_conversation_seq,
                    "Suppressed duplicate recipient-less conversation ping inside coalesce window"
                );
                Ok(())
            }
        }
    }

    pub(super) fn spawn_coalesced_conversation_ping(
        &self,
        ctx: flare_im_server_runtime::context::Ctx,
        coalescer: Arc<ConversationPingCoalescer>,
        key: ConversationPingCoalesceKey,
        delay: Duration,
    ) {
        let handler = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            let Some(pending) = coalescer.take_pending(&key).await else {
                return;
            };
            let Some((conversation_id, max_conversation_seq)) =
                PushRouterHandler::pure_conversation_ping(&pending)
            else {
                tracing::warn!(
                    tenant_id = %key.tenant_id,
                    conversation_id = %key.conversation_id,
                    "Coalesced conversation ping lost pure-ping contract"
                );
                return;
            };

            if let Err(error) = handler
                .handle_conversation_ping_without_recipients(&ctx, pending, conversation_id.clone())
                .await
            {
                tracing::warn!(
                    tenant_id = %key.tenant_id,
                    conversation_id = %conversation_id,
                    max_conversation_seq,
                    error = %error,
                    "Failed to dispatch trailing coalesced conversation ping"
                );
            }
        });
    }
}
