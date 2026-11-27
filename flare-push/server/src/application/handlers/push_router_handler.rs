use flare_im_core_contracts::domain::push_task::{PushDisposition, PushTask, PushTaskPayloadKind};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use flare_grpc_proto::access_gateway;
use flare_im_core_service_kit::metrics::PushServerMetrics;
use flare_im_core_service_kit::push_trace::PushTraceRecorder;
use flare_im_notify_rules::{ConversationKind, Mentioned};
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result, map_infra_error};
use flare_proto::common::EventEnvelopeDeliveryMode;
use flare_proto::common::{
    Ack, AckPayload, CustomData, CustomPayload, EventType, NotificationKind, NotificationMessage,
    NotificationPayload, NotificationPriority, PushAck, PushEnvelope, SystemPayload, ack,
    notification_message, push_envelope,
};
use futures::stream::{self, StreamExt};
use prost::Message as _;
use tokio::sync::Mutex as AsyncMutex;

use crate::application::handlers::notify_gate::NotifyGate;
use crate::application::handlers::notify_wave::NotifyWaves;
use crate::domain::model::{OfflineLane, UserReachability};
use crate::domain::notify_inputs::conversation_kind;
use crate::domain::ports::{ConversationOnlineIndexReader, OnlineStatusReader, PushTaskPublisher};
use crate::domain::repository::{
    BoundDevices, DeviceBindingRepository, MessageLookupRepository, NotifyPolicyRepository,
    NotifyPreference, RecentConversationRepository,
};

mod alert_facts;
use alert_facts::*;
mod coalescer;
use coalescer::*;
mod task_shape;
use task_shape::*;
mod events;

#[derive(Clone)]
pub struct PushRouterHandler {
    online_status: Arc<dyn OnlineStatusReader>,
    conversation_online_index: Arc<dyn ConversationOnlineIndexReader>,
    /// 设备推送绑定。离线任务按设备发，没有绑定就没有可推的设备。
    device_bindings: Arc<dyn DeviceBindingRepository>,
    publisher: Arc<dyn PushTaskPublisher>,
    conversation_ping_coalescer: Option<Arc<ConversationPingCoalescer>>,
    /// 免打扰读取。未接线时不做任何过滤——保持既有行为，而不是把推送全挡掉。
    notify_policy: Option<Arc<dyn NotifyPolicyRepository>>,
    /// 补提示时读回消息。未接线或读不到时补提示用通用文案，不因此不提示。
    message_lookup: Option<Arc<dyn MessageLookupRepository>>,
    /// 网关失联的交接靠它问出窗口内有新未读的会话。未接线时这类交接无从补提示，只记日志。
    recent_conversations: Option<Arc<dyn RecentConversationRepository>>,
    /// 路由指标。未接线时不计数。
    metrics: Option<Arc<PushServerMetrics>>,
    /// 防打扰闸门。接线后每台候选设备按提示规则决定响铃、静默更新、合并、推迟还是只更新角标，
    /// 并处理已读、撤回的修正；未接线时每条消息直接给每台设备发一条任务。
    notify_gate: Option<Arc<NotifyGate>>,
    /// 群会话的波次，与闸门一起接线。未接线时群里每条消息都当场枚举接收者。
    notify_waves: Option<Arc<NotifyWaves>>,
    /// 群会话的接收者（成员与偏好，或大群的订阅者），按会话在进程内缓存 15 秒：一个波次只查一次。
    audience_cache: waves::AudienceCache,
    /// 群的成员上限。不超过它的群，波次枚举全体成员；超过它的只枚举开启了「全部消息通知」的
    /// 订阅者，被点名的人另行按人推送。
    offline_fanout_member_cap: usize,
    /// 推送决策链的写入端。未接线时什么都不记。
    trace: PushTraceRecorder,
}

struct PushTaskTemplate<'a> {
    message_id: &'a str,
    conversation_id: &'a str,
    tenant_id: &'a str,
    priority: i32,
    expire_at: Option<i64>,
    push_payload: &'a [u8],
    headers: &'a HashMap<String, String>,
    payload_kind: PushTaskPayloadKind,
}

/// 一条消息提到了谁。
///
/// 只用于「只接收@我」的推送判定：拿不准时一律按「提到了」处理（fail-open），
/// 宁可多响一声，也别把真正点名叫人的消息吞掉。
#[derive(Debug, Default)]
struct MentionTargets {
    all: bool,
    users: HashSet<String>,
    /// 解析不出内容（纯 ping、非文本、解码失败）——此时不做抑制。
    unknown: bool,
}

impl MentionTargets {
    fn unknown() -> Self {
        Self {
            unknown: true,
            ..Default::default()
        }
    }

    fn mentions(&self, user_id: &str) -> bool {
        self.unknown || self.all || self.names(user_id)
    }

    /// 确实点到了这个人（或 @所有人）。解析不出时不算：`mentions` 的放行是为了不吞推送，
    /// 而提示等级升到「点名」会绕过响铃节制，拿不准就不能升。
    fn names(&self, user_id: &str) -> bool {
        self.all || self.users.contains(user_id)
    }

    /// 交给提示规则的点名状态：点到了、没点到，或解析不出。
    fn mention_state(&self, user_id: &str) -> Mentioned {
        if self.names(user_id) {
            Mentioned::Yes
        } else if self.unknown {
            Mentioned::Unknown
        } else {
            Mentioned::No
        }
    }
}

fn collect_mentions(content: &flare_proto::common::MessageContent, out: &mut MentionTargets) {
    use flare_proto::common::message_content::Content;
    let mentions = match content.content.as_ref() {
        Some(Content::Text(text)) => &text.mentions,
        Some(Content::RichText(rich)) => {
            // 富文本的提及在结构化文档里，这里不解析——拿不准就不抑制，
            // 让它照常推送，而不是把一条可能点名叫人的消息静默吞掉。
            let _ = rich;
            out.unknown = true;
            return;
        }
        Some(Content::Quote(quote)) => {
            if let Some(inner) = quote.current_content.as_ref() {
                collect_mentions(inner, out);
            }
            return;
        }
        _ => return,
    };
    for mention in mentions {
        if mention.r#type == flare_proto::common::MentionType::All as i32 {
            out.all = true;
        }
        if !mention.user_id.is_empty() {
            out.users.insert(mention.user_id.clone());
        }
        out.users.extend(mention.user_ids.iter().cloned());
    }
}

/// 一条消息提到了谁。没有内容的消息按解析不出处理。
fn mentions_of_message(message: &flare_proto::common::Message) -> MentionTargets {
    let Some(content) = message.content.as_ref() else {
        return MentionTargets::unknown();
    };
    let mut out = MentionTargets::default();
    collect_mentions(content, &mut out);
    out
}

impl PushRouterHandler {
    pub fn new(
        online_status: Arc<dyn OnlineStatusReader>,
        conversation_online_index: Arc<dyn ConversationOnlineIndexReader>,
        device_bindings: Arc<dyn DeviceBindingRepository>,
        publisher: Arc<dyn PushTaskPublisher>,
    ) -> Self {
        Self {
            online_status,
            conversation_online_index,
            device_bindings,
            publisher,
            conversation_ping_coalescer: None,
            notify_policy: None,
            message_lookup: None,
            recent_conversations: None,
            metrics: None,
            notify_gate: None,
            notify_waves: None,
            audience_cache: waves::audience_cache(),
            offline_fanout_member_cap: std::env::var(
                "FLARE_CORE_PUSH_SERVER_OFFLINE_FANOUT_MEMBER_CAP",
            )
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|cap: &usize| *cap > 0)
            .unwrap_or(DEFAULT_OFFLINE_FANOUT_MEMBER_CAP),
            trace: PushTraceRecorder::disabled(),
        }
    }

    /// 接入免打扰读取。不接线时行为与接入前完全一致（不过滤任何推送）。
    pub fn with_notify_policy(mut self, policy: Arc<dyn NotifyPolicyRepository>) -> Self {
        self.notify_policy = Some(policy);
        self
    }

    /// 接入补提示的消息读取。不接线时补提示用通用文案。
    pub fn with_message_lookup(mut self, lookup: Arc<dyn MessageLookupRepository>) -> Self {
        self.message_lookup = Some(lookup);
        self
    }

    /// 接入「有新未读的会话」读取，供网关失联的交接找出要补提示的会话。
    pub fn with_recent_conversations(
        mut self,
        reader: Arc<dyn RecentConversationRepository>,
    ) -> Self {
        self.recent_conversations = Some(reader);
        self
    }

    /// 接入路由指标。
    pub fn with_metrics(mut self, metrics: Arc<PushServerMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// 接入防打扰闸门。
    pub fn with_notify_gate(mut self, gate: Arc<NotifyGate>) -> Self {
        self.notify_gate = Some(gate);
        self
    }

    /// 接入群会话的波次。它的到期条目由闸门的到期循环领取，所以要与闸门一起接。
    pub fn with_notify_waves(mut self, waves: Arc<NotifyWaves>) -> Self {
        self.notify_waves = Some(waves);
        self
    }

    pub fn with_conversation_ping_coalesce_window(mut self, window: Duration) -> Self {
        if !window.is_zero() {
            self.conversation_ping_coalescer =
                Some(Arc::new(ConversationPingCoalescer::new(window)));
        }
        self
    }

    fn gateway_options(
        options: &Option<flare_proto::common::PushOptions>,
        device_ids: &[String],
    ) -> Option<access_gateway::PushOptions> {
        if options.is_none() && device_ids.is_empty() {
            return None;
        }

        let common = options.as_ref();
        Some(access_gateway::PushOptions {
            require_ack: common.map(|o| o.require_ack).unwrap_or(false),
            priority: common.map(|o| o.priority).unwrap_or(5),
            expire_at_ms: common.and_then(|o| o.expire_at).unwrap_or_default(),
            offline_push: false,
            device_ids: device_ids.to_vec(),
            platforms: Vec::new(),
            delivery_mode: 0,
            allow_duplicate: false,
            enforce_order: false,
            shard_key: String::new(),
        })
    }

    fn ack_from_payload(envelope_id: &str, payload: AckPayload) -> Ack {
        let mut metadata = HashMap::new();
        metadata.insert("conversation_id".to_string(), payload.conversation_id);
        metadata.insert("ack_type".to_string(), payload.ack_type);

        Ack {
            ack_id: Some(envelope_id.to_string()),
            ack_at: Some(payload.ack_at),
            payload: Some(ack::Payload::Push(PushAck {
                window_id: payload.message_id,
                ack_seq: payload.seq,
                ack_id: Some(envelope_id.to_string()),
                ack_at: Some(payload.ack_at),
                device_id: None,
                attributes: metadata,
            })),
        }
    }

    fn notification_from_payload(payload: NotificationPayload) -> NotificationMessage {
        let mut attributes = payload.attributes;
        if !payload.icon.is_empty() {
            attributes.insert("icon".to_string(), payload.icon);
        }
        if !payload.sound.is_empty() {
            attributes.insert("sound".to_string(), payload.sound);
        }
        if !payload.click_action.is_empty() {
            attributes.insert("click_action".to_string(), payload.click_action);
        }

        NotificationMessage {
            kind: NotificationKind::Custom as i32,
            notification_id: payload.notification_id,
            title: payload.title,
            body: payload.body,
            priority: NotificationPriority::Normal as i32,
            expire_at: None,
            created_at: payload.created_at,
            attributes,
            action: None,
            payload: None,
        }
    }

    fn notification_from_system(payload: SystemPayload) -> NotificationMessage {
        NotificationMessage {
            kind: NotificationKind::System as i32,
            notification_id: format!("system-{}", uuid::Uuid::new_v4()),
            title: payload.title,
            body: payload.content,
            priority: NotificationPriority::Normal as i32,
            expire_at: None,
            created_at: payload.created_at,
            attributes: payload.attributes,
            action: None,
            payload: Some(notification_message::Payload::System(Default::default())),
        }
    }

    fn custom_from_payload(payload: CustomPayload) -> CustomData {
        CustomData {
            r#type: payload.custom_type,
            payload: payload.custom_data,
            attributes: payload.attributes,
        }
    }

    fn push_task_payload(
        envelope: &PushEnvelope,
        target_user_ids: Vec<String>,
    ) -> Result<(PushTaskPayloadKind, Vec<u8>, String)> {
        let options = Self::gateway_options(&envelope.options, &envelope.target_device_ids);
        let payload = envelope.payload.clone().ok_or_else(|| {
            ErrorBuilder::new(ErrorCode::InvalidParameter, "push envelope payload missing")
                .build_error()
        })?;

        match payload {
            push_envelope::Payload::Ack(ack) => {
                let req = access_gateway::PushAckRequest {
                    user_ids: target_user_ids,
                    ack: Some(Self::ack_from_payload(&envelope.envelope_id, ack)),
                    options,
                };
                Ok((
                    PushTaskPayloadKind::Ack,
                    req.encode_to_vec(),
                    envelope.envelope_id.clone(),
                ))
            }
            push_envelope::Payload::Notification(notification) => {
                let message_id = if notification.notification_id.is_empty() {
                    envelope.envelope_id.clone()
                } else {
                    notification.notification_id.clone()
                };
                let req = access_gateway::PushNotificationRequest {
                    user_ids: target_user_ids,
                    notification: Some(Self::notification_from_payload(notification)),
                    options,
                };
                Ok((
                    PushTaskPayloadKind::Notification,
                    req.encode_to_vec(),
                    message_id,
                ))
            }
            push_envelope::Payload::Custom(custom) => {
                let message_id = if custom.custom_type.is_empty() {
                    envelope.envelope_id.clone()
                } else {
                    format!("{}:{}", envelope.envelope_id, custom.custom_type)
                };
                let req = access_gateway::PushCustomRequest {
                    user_ids: target_user_ids,
                    custom_data: Some(Self::custom_from_payload(custom)),
                    options,
                };
                Ok((PushTaskPayloadKind::Custom, req.encode_to_vec(), message_id))
            }
            push_envelope::Payload::Capability(packet) => {
                // Online only: alert_facts gives this kind no alert class, so no offline
                // task is ever made, and the gateway writes it as DataPacket.capability.
                let message_id = packet
                    .correlation_id
                    .clone()
                    .filter(|id| !id.is_empty())
                    .unwrap_or_else(|| envelope.envelope_id.clone());
                let req = access_gateway::PushCapabilityRequest {
                    user_ids: target_user_ids,
                    packet: Some(packet),
                    options,
                };
                Ok((
                    PushTaskPayloadKind::Capability,
                    req.encode_to_vec(),
                    message_id,
                ))
            }
            push_envelope::Payload::System(system) => {
                let req = access_gateway::PushNotificationRequest {
                    user_ids: target_user_ids,
                    notification: Some(Self::notification_from_system(system)),
                    options,
                };
                Ok((
                    PushTaskPayloadKind::Notification,
                    req.encode_to_vec(),
                    envelope.envelope_id.clone(),
                ))
            }
        }
    }

    async fn load_reachability(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        user_ids: &[String],
    ) -> Result<HashMap<String, UserReachability>> {
        self.online_status
            .device_reachability(ctx, user_ids)
            .await
            .map_err(|e| {
                map_infra_error(
                    e,
                    ErrorCode::ServiceUnavailable,
                    "Failed to query device reachability",
                )
            })
    }

    /// 取这批人在该会话里的通知偏好；只针对**即将收到离线推送**的那批人查询。
    ///
    /// 这是通知偏好唯一的查询入口。查询失败、没接线、载荷不属于任何会话时结果是
    /// `Unavailable`，调用方据此放行（fail-open）：通知偏好是偏好不是安全边界，
    /// 「该静音的响了一声」远好过「该到的推送没到」。
    async fn notify_preferences(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        conversation_id: &str,
        user_ids: &[String],
    ) -> PreferenceLookup {
        let Some(policy) = self.notify_policy.as_ref() else {
            return PreferenceLookup::Unavailable;
        };
        if conversation_id.trim().is_empty() {
            return PreferenceLookup::Unavailable;
        }
        if user_ids.is_empty() {
            return PreferenceLookup::Resolved(HashMap::new());
        }
        match policy.preferences_for(ctx, conversation_id, user_ids).await {
            Ok(prefs) => PreferenceLookup::Resolved(prefs),
            Err(error) => {
                tracing::warn!(
                    error = %error,
                    conversation_id = %conversation_id,
                    "query notify preferences failed; sending offline push anyway"
                );
                PreferenceLookup::Unavailable
            }
        }
    }

    /// 每个收件人要推送的设备，按收件人顺序。没有可推设备的人不出现在结果里。
    ///
    /// 发送者本人不在其中：自己发的消息不该让自己的另一台设备响。
    ///
    /// 绑定读不到时返回空表，只告警不报错：在线任务不依赖绑定，不能因为绑定所在的 Redis
    /// 抖了一下就把整条记录判成失败、连在线投递一起丢进死信。这一次没推出去的提示，
    /// 设备回来后由同步补齐内容。
    ///
    /// 给了 `route` 时，每位接收者的每台设备在决策链里记一条 `route`（绑定读不到时不记）。
    async fn push_target_devices(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        tenant_id: &str,
        user_ids: &[String],
        reachability: &HashMap<String, UserReachability>,
        sender_id: &str,
        route: Option<&trace::RouteTrace<'_>>,
    ) -> Vec<(String, Vec<String>)> {
        let mut seen = HashSet::with_capacity(user_ids.len());
        let recipients: Vec<String> = user_ids
            .iter()
            .filter(|user_id| user_id.as_str() != sender_id && seen.insert(user_id.as_str()))
            .cloned()
            .collect();
        if recipients.is_empty() {
            return Vec::new();
        }
        let bound = match self
            .device_bindings
            .bound_devices(ctx, tenant_id, &recipients)
            .await
        {
            Ok(bound) => bound,
            Err(error) => {
                if let Some(metrics) = &self.metrics {
                    metrics.record_binding_lookup_failure();
                }
                tracing::warn!(
                    error = %error,
                    recipients = recipients.len(),
                    "device push bindings unavailable; skipping offline push for this record"
                );
                return Vec::new();
            }
        };
        recipients
            .into_iter()
            .filter_map(|user_id| {
                let bound_devices = bound.get(&user_id);
                if let Some(route) = route {
                    self.trace_route(
                        tenant_id,
                        route,
                        &user_id,
                        bound_devices.map_or(&[][..], |devices| &devices[..]),
                        reachability.get(&user_id),
                    );
                }
                let devices = devices_to_push(bound_devices?, reachability.get(&user_id));
                (!devices.is_empty()).then_some((user_id, devices))
            })
            .collect()
    }

    /// 按在线状态发在线任务，另给每个收件人不活跃的已绑定设备发离线任务。
    async fn publish_targeted_tasks(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        user_ids: &[String],
        reachability: &HashMap<String, UserReachability>,
        template: PushTaskTemplate<'_>,
        online_only: bool,
    ) -> Result<()> {
        self.publish_targeted_tasks_inner(
            ctx,
            user_ids,
            reachability,
            template,
            online_only,
            OnlineLeg::Connected,
            None,
        )
        .await
    }

    /// 在线与离线是两条互不相干的路：
    /// - 在线任务发给谁由 `online_leg` 与连接决定（见 [`online_task_recipients`]）。
    /// - 离线任务按设备发：每个收件人「有推送绑定、且不是活跃设备」的每台设备一条。
    ///   电脑在线的人，已托管的手机照样收到推送；连着、却在后台不能自己提示的手机同样当场
    ///   收到，不等送达确认超时再交接；没有任何绑定的人一条也没有。
    ///
    /// 免打扰、「只接收@我」、发送者本人这些过滤只作用于离线这一路。
    #[allow(clippy::too_many_arguments)]
    async fn publish_targeted_tasks_inner(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        user_ids: &[String],
        reachability: &HashMap<String, UserReachability>,
        template: PushTaskTemplate<'_>,
        online_only: bool,
        online_leg: OnlineLeg,
        // 已经取到的通知偏好。大群路径枚举成员时顺带拿到了，别再查一遍。
        prefetched_preferences: Option<&HashMap<String, NotifyPreference>>,
    ) -> Result<()> {
        let facts = alert_facts(template.payload_kind, template.push_payload);
        // 不提示的载荷只走在线一路。
        let online_only = online_only || !class_alerts(facts.class);

        // 在线一路先定下来。下面针对推送目标的过滤都碰不到这份名单。
        let online_user_ids = online_task_recipients(user_ids, reachability, online_leg);
        let trace_key = trace::alert_trace_key(&template, &facts);

        // 先算出哪些人有设备要推，再一次性查通知偏好——没有可推设备的人不查：
        // 他们的事件走长连接，提不提示由客户端决定。
        let offline_candidates: Vec<(String, Vec<String>)> = if online_only {
            Vec::new()
        } else {
            self.push_target_devices(
                ctx,
                template.tenant_id,
                user_ids,
                reachability,
                &facts.sender_id,
                Some(&trace::RouteTrace {
                    trace_key: &trace_key,
                    conversation_id: template.conversation_id,
                    path: trace::PATH_DIRECT,
                }),
            )
            .await
        };
        // 一次取回全部偏好：免打扰与「只接收@我」读的是同一批参与者行，
        // 分两次查会让每条消息的 RPC 直接翻倍。
        let preferences = match prefetched_preferences {
            Some(prefs) => PreferenceLookup::Resolved(prefs.clone()),
            None => {
                let candidate_ids: Vec<String> = offline_candidates
                    .iter()
                    .map(|(user_id, _)| user_id.clone())
                    .collect();
                self.notify_preferences(ctx, template.conversation_id, &candidate_ids)
                    .await
            }
        };

        let now_ms = now_millis();
        let (mut offline_tasks, gated) = self.route_offline_candidates(
            &template,
            &facts,
            &trace_key,
            &offline_candidates,
            &preferences,
            now_ms,
        )?;
        if !gated.is_empty() {
            offline_tasks.extend(
                self.gated_offline_tasks(ctx, &template, &facts, reachability, gated, now_ms)
                    .await,
            );
        }

        let tasks = with_online_fanout_tasks(&template, &online_user_ids, offline_tasks)?;
        self.publish_pending_tasks(ctx, tasks).await
    }

    /// 离线一路逐个候选人过偏好过滤，按设备出任务；闸门接线时交给提示规则的接收者另列。
    fn route_offline_candidates(
        &self,
        template: &PushTaskTemplate<'_>,
        facts: &AlertFacts,
        trace_key: &str,
        offline_candidates: &[(String, Vec<String>)],
        preferences: &PreferenceLookup,
        now_ms: i64,
    ) -> Result<(Vec<PendingPushTask>, Vec<alerting::GatedRecipient>)> {
        let mut offline_tasks = Vec::new();
        // 闸门接线时，过了下面这些过滤的接收者交给提示规则逐设备处理。
        let mut gated: Vec<alerting::GatedRecipient> = Vec::new();
        for (user_id, devices) in offline_candidates {
            let preference = preferences.preference_of(user_id);
            if let Some(reason) =
                push_suppressed_by_preference(preference, facts.mentions.mentions(user_id))
            {
                tracing::debug!(
                    user_id = %user_id,
                    conversation_id = %template.conversation_id,
                    reason,
                    "Skipping offline push"
                );
                self.trace_suppressed(
                    template.tenant_id,
                    user_id,
                    trace_key,
                    template.conversation_id,
                    devices,
                    recipient_alert_class(facts.class, facts.mentions.names(user_id)),
                    preference,
                );
                continue;
            }
            // 离线任务的载荷必须收敛成"只含本人"。
            //
            // 原本直接复制 template.push_payload，而该 payload 里带着全量收件人
            // 名单：10 万人的群就是 10 万份、每份各含 10 万个用户 ID 的副本。
            // 线上实测 flare:im:push:offline:outbox 里 12,902 条占了 1.18GB
            // （约 91KB/条），把 Redis 顶满后 volatile-lru 又淘汰不掉 stream，
            // 于是所有写入被拒（OOM command not allowed），整个 IM 瘫痪。
            //
            // 收件人就是本人，名单里留别人既无用又是纯开销。
            let push_payload = rewrite_push_payload_user_ids(
                template.payload_kind,
                template.push_payload,
                std::slice::from_ref(user_id),
            )?;
            let alert_class = recipient_alert_class(facts.class, facts.mentions.names(user_id));
            let lane = route_lane(
                template.conversation_id,
                facts.conversation_kind,
                alert_class,
            );
            if self.notify_gate.is_some() {
                gated.push(alerting::GatedRecipient {
                    user_id: user_id.clone(),
                    devices: devices.clone(),
                    push_payload,
                    alert_class,
                    mentioned: facts.mentions.mention_state(user_id),
                    preference,
                    times: 1,
                    lane,
                });
                continue;
            }
            let spec = OfflineTaskSpec {
                tenant_id: template.tenant_id,
                user_id: user_id.as_str(),
                conversation_id: template.conversation_id,
                message_id: template.message_id,
                alert_message_id: facts.message_id.as_str(),
                priority: template.priority,
                expire_at: template.expire_at,
                push_payload: push_payload.as_slice(),
                headers: template.headers,
                payload_kind: template.payload_kind,
                alert_class,
                conversation_seq: facts.conversation_seq,
            };
            // 每台设备一条：同一个人的手机和平板各自有各自的通知槽位与送达结果。
            for device_id in devices {
                let envelope = offline_task(&spec, device_id, now_ms);
                offline_tasks.push(PendingPushTask {
                    user_id: user_id.clone(),
                    trace: Some(trace::TaskTrace::of(
                        &envelope,
                        template.conversation_id,
                        trace_key,
                    )),
                    task: envelope,
                    online: false,
                    disposition: disposition_of(spec.alert_class),
                    lane,
                });
            }
        }
        Ok((offline_tasks, gated))
    }

    /// 并发发出一批任务：在线任务进在线主题，离线任务进各自优先级通道的主题。任何一条失败整批报错
    /// （已经发出的那些靠幂等键在重投时去重）。
    async fn publish_pending_tasks(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        tasks: Vec<PendingPushTask>,
    ) -> Result<()> {
        let publisher = self.publisher.clone();
        let metrics = self.metrics.clone();
        let results = stream::iter(tasks)
            .map(|task| {
                let publisher = publisher.clone();
                let metrics = metrics.clone();
                let traced = task
                    .trace
                    .clone()
                    .map(|trace| (trace, task.user_id.clone(), task.disposition, task.lane));
                async move {
                    if task.online {
                        publisher
                            .publish_online_task(ctx, Some(task.user_id.as_str()), task.task)
                            .await
                            .map(|()| None)
                            .map_err(|e| {
                                map_infra_error(
                                    e,
                                    ErrorCode::ServiceUnavailable,
                                    "Failed to publish online push task",
                                )
                            })
                    } else {
                        publisher
                            .publish_offline_task(
                                ctx,
                                task.lane,
                                Some(task.user_id.as_str()),
                                task.task,
                            )
                            .await
                            .map_err(|e| {
                                map_infra_error(
                                    e,
                                    ErrorCode::ServiceUnavailable,
                                    "Failed to publish offline push task",
                                )
                            })?;
                        if let Some(metrics) = &metrics {
                            metrics.record_offline_task(disposition_label(task.disposition));
                            metrics.record_offline_lane(task.lane.label());
                        }
                        // 决策链在收齐之后再记：并发的发布块里不借用 `self`，Future 才能跨线程。
                        Ok(traced)
                    }
                }
            })
            .buffer_unordered(PUSH_TASK_PUBLISH_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;

        let mut failure = None;
        for result in results {
            match result {
                Ok(Some((trace, user_id, disposition, lane))) => {
                    self.trace_task(&user_id, &trace, disposition, lane);
                }
                Ok(None) => {}
                Err(error) => {
                    failure.get_or_insert(error);
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }

    // A broker header is not authenticated, but a missing or noncanonical tenant
    // must never silently become the deployment default before provenance exists.
    fn request_tenant_id<'a>(
        &self,
        ctx: &'a flare_im_server_runtime::context::Ctx,
    ) -> Result<&'a str> {
        ctx.tenant_id()
            .filter(|tenant_id| {
                flare_im_core_contracts::domain::tenant::is_valid_tenant_id(tenant_id)
                    && flare_im_core_contracts::utils::normalize_tenant_id(tenant_id) == *tenant_id
            })
            .ok_or_else(|| {
                ErrorBuilder::new(
                    ErrorCode::PermissionDenied,
                    "canonical tenant is required for push task routing",
                )
                .build_error()
            })
    }

    pub async fn handle_message(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        req: access_gateway::PushMessageRequest,
    ) -> Result<()> {
        if req.user_ids.is_empty() {
            return Ok(());
        }

        let message = req.messages.first().cloned().unwrap_or_default();
        let conversation_id = message.conversation_id.clone();
        let message_id = message.server_id.clone();
        let priority = 5;
        let expire_at = None;

        let push_payload = req.encode_to_vec();
        let metadata = HashMap::new();
        let tenant_id = self.request_tenant_id(ctx)?.to_string();
        let reachability = self.load_reachability(ctx, &req.user_ids).await?;
        self.publish_targeted_tasks(
            ctx,
            &req.user_ids,
            &reachability,
            PushTaskTemplate {
                message_id: &message_id,
                conversation_id: &conversation_id,
                tenant_id: &tenant_id,
                priority,
                expire_at,
                push_payload: &push_payload,
                headers: &metadata,
                payload_kind: PushTaskPayloadKind::Message,
            },
            false,
        )
        .await?;

        Ok(())
    }

    pub async fn handle_event(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        req: access_gateway::PushEventRequest,
    ) -> Result<()> {
        // 已读与撤回是对已发出通知的修正，只在闸门接线时做。修正失败只记日志：
        // 它们不影响投递，事件本身照常路由。
        let corrections = self
            .notify_gate
            .is_some()
            .then(|| alerting::EventCorrections::of(&req))
            .filter(|corrections| !corrections.is_empty());
        let routed = self.route_event(ctx, req).await;
        if let Some(corrections) = corrections {
            self.apply_event_corrections(ctx, corrections).await;
        }
        routed
    }

    async fn route_event(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        req: access_gateway::PushEventRequest,
    ) -> Result<()> {
        if req.user_ids.is_empty() {
            if let Some((conversation_id, max_conversation_seq)) =
                Self::pure_conversation_ping(&req)
            {
                return self
                    .handle_coalesced_conversation_ping_without_recipients(
                        ctx,
                        req,
                        conversation_id,
                        max_conversation_seq,
                    )
                    .await;
            }
            // 统一读扩散：成员制会话内联事件（无收件人物化）→ 按会话广播，不再丢弃。
            if !req.events.is_empty() {
                let conversation_id = Self::event_conversation_id(&req);
                if !conversation_id.trim().is_empty() {
                    return self
                        .publish_event_broadcast_task(ctx, req, conversation_id)
                        .await;
                }
                tracing::warn!(
                    "handle_event: recipient-less inline event has empty conversation_id; dropping"
                );
            }
            return Ok(());
        }

        let online_only = Self::pure_conversation_ping(&req).is_some()
            || Self::events_are_read_receipts_only(&req);
        self.publish_event_to_user_batch(ctx, &req, &req.user_ids, online_only)
            .await
    }

    /// 处理统一推送信封
    ///
    /// ## 设计
    /// - 统一处理 ACK、通知、CustomData、系统消息
    /// - 支持全量推送、用户列表推送、设备列表推送
    pub async fn handle_push_envelope(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        envelope: PushEnvelope,
    ) -> Result<()> {
        let tenant_id = self.request_tenant_id(ctx)?;
        if envelope.tenant_id != tenant_id {
            return Err(ErrorBuilder::new(
                ErrorCode::PermissionDenied,
                "push envelope tenant does not match routing context",
            )
            .build_error());
        }
        // 提取推送选项
        let priority = envelope.options.as_ref().map(|o| o.priority).unwrap_or(5);
        let expire_at = envelope.options.as_ref().and_then(|o| o.expire_at);

        // 根据目标类型处理
        let target_user_ids = match flare_proto::PushTargetType::try_from(envelope.target_type) {
            Ok(flare_proto::PushTargetType::All) => return unsupported_push_target("all"),
            Ok(flare_proto::PushTargetType::Users) => envelope.target_user_ids.clone(),
            Ok(flare_proto::PushTargetType::Devices) => return unsupported_push_target("devices"),
            Ok(flare_proto::PushTargetType::Unspecified) | Err(_) => {
                return unsupported_push_target("unspecified");
            }
        };

        if target_user_ids.is_empty() {
            return Ok(());
        }

        let (payload_kind, push_payload, message_id) =
            Self::push_task_payload(&envelope, target_user_ids.clone())?;
        let conversation_id = String::new();
        let template = PushTaskTemplate {
            message_id: &message_id,
            conversation_id: &conversation_id,
            tenant_id,
            priority,
            expire_at,
            push_payload: &push_payload,
            headers: &envelope.headers,
            payload_kind,
        };

        // A plugin realtime packet skips the online index: every gateway writes it to the
        // recipients' own connections or drops it, so an index that lags behind a fresh connection
        // cannot lose it, and the lookup is not on the latency path. No offline task is made.
        if payload_kind == PushTaskPayloadKind::Capability {
            return self
                .publish_targeted_tasks_inner(
                    ctx,
                    &target_user_ids,
                    &HashMap::new(),
                    template,
                    true,
                    OnlineLeg::Everyone,
                    None,
                )
                .await;
        }

        let reachability = self.load_reachability(ctx, &target_user_ids).await?;
        self.publish_targeted_tasks(ctx, &target_user_ids, &reachability, template, false)
            .await?;

        Ok(())
    }
}

/// 设备交接的补提示。它是同一个路由器的另一个入口：复用上面唯一的通知偏好查询与离线任务
/// 的构造，放在子模块里只是为了不让这个文件继续变长。
mod handoff;

/// 防打扰：候选设备逐台过提示规则与闸门，已读与撤回的修正，到期的尾部刷新与推迟提示。
mod alerting;

/// 群会话的离线提示：热会话波次、大群订阅者、@所有人 配额，点名的成员直接推。
mod waves;

/// 推送决策链：各环节在做出结论的地方记一条。
mod trace;

fn unsupported_push_target<T>(target: &str) -> Result<T> {
    Err(ErrorBuilder::new(
        ErrorCode::InvalidParameter,
        format!("push target type `{target}` is not supported"),
    )
    .build_error())
}

/// 在线任务按分片排在离线任务前面。
fn with_online_fanout_tasks(
    template: &PushTaskTemplate<'_>,
    online_user_ids: &[String],
    offline_tasks: Vec<PendingPushTask>,
) -> Result<Vec<PendingPushTask>> {
    // 在线推送按 ONLINE_FANOUT_CHUNK 分片，不把整份在线名单塞进一条信封。
    //
    // 原实现是 `request.user_ids = online_user_ids` —— 一条消息带走全群在线
    // 用户 ID。10 万人的群单条就是 1.6MB；线上实测 FLARE_PUSH 里 12,503 条
    // 占了 1.07GB（平均 86KB/条），既把 NATS 的 1GB 配额顶穿，也让
    // push-server 反复 OOM。
    //
    // 分片后每条信封只带一批用户，单条大小与群规模脱钩。分区键仍用
    // conversation_id，同一条消息的各分片落在同一主题上，保持投递顺序。
    let online_chunks = online_user_ids.chunks(ONLINE_FANOUT_CHUNK).len();
    let mut tasks = Vec::with_capacity(offline_tasks.len() + online_chunks);
    for chunk in online_user_ids.chunks(ONLINE_FANOUT_CHUNK) {
        let push_payload =
            rewrite_push_payload_user_ids(template.payload_kind, template.push_payload, chunk)?;
        // 在线任务不填按设备的字段：它按会话或按用户广播，由网关落到各条连接上。
        let task = PushTask {
            user_id: String::new(),
            message_id: template.message_id.to_string(),
            conversation_id: template.conversation_id.to_string(),
            tenant_id: template.tenant_id.to_string(),
            priority: template.priority,
            expire_at: template.expire_at,
            push_payload,
            headers: template.headers.clone(),
            payload_kind: template.payload_kind,
            ..Default::default()
        };
        tasks.push(PendingPushTask {
            user_id: template.conversation_id.to_string(),
            task: task,
            online: true,
            disposition: PushDisposition::Unspecified,
            lane: OfflineLane::Direct,
            trace: None,
        });
    }
    tasks.extend(offline_tasks);
    Ok(tasks)
}

#[cfg(test)]
mod coalescer_gc_tests;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod online_fanout_chunking_tests;

#[cfg(test)]
mod read_receipt_online_only_tests;

#[cfg(test)]
mod offline_payload_scoping_tests;
