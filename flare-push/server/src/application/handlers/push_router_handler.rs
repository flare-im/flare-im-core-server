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
    Ack, AckPayload, AlertClass, CustomData, CustomPayload, EventType, NotificationKind,
    NotificationMessage, NotificationPayload, NotificationPreview, NotificationPriority, PushAck,
    PushDisposition, PushEnvelope, PushTaskEnvelope, PushTaskPayloadKind, SystemPayload, ack,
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

/// 这个等级要不要在设备上产生提示。不提示的载荷（已读回执、能力包、只供同步的事实）
/// 只走在线一路，永远不建离线任务。
fn class_alerts(class: AlertClass) -> bool {
    !matches!(class, AlertClass::Unspecified | AlertClass::None)
}

/// 一份推送载荷里与提示有关的事实，解码一次得出。
#[derive(Debug)]
struct AlertFacts {
    /// 对没被点名的普通接收者的提示等级。
    class: AlertClass,
    /// 载荷里那条要提示的消息提到了谁。
    mentions: MentionTargets,
    /// 所代表的最新消息的会话 seq；载荷不属于会话时为 0。
    conversation_seq: u64,
    /// 要提示的那条消息的服务端 ID；载荷里没有消息时为空。
    message_id: String,
    /// 要提示的那条消息的发送者；载荷里没有消息时为空。
    sender_id: String,
    /// 会话类型，决定闸门用哪一条响铃阶梯。
    conversation_kind: ConversationKind,
}

impl AlertFacts {
    /// 不提示的载荷：解不出来的、以及本来就只走在线一路的类型。
    fn silent() -> Self {
        Self {
            class: AlertClass::None,
            mentions: MentionTargets::unknown(),
            conversation_seq: 0,
            message_id: String::new(),
            sender_id: String::new(),
            conversation_kind: ConversationKind::Group,
        }
    }

    /// 由一条要提示的消息得出。`class` 是整份载荷的等级，`conversation_seq` 是它所在事件或
    /// 请求给出的 seq，为 0 时取消息自己的。
    fn of_message(
        class: AlertClass,
        message: &flare_proto::common::Message,
        conversation_seq: u64,
    ) -> Self {
        Self {
            class,
            mentions: mentions_of_message(message),
            conversation_seq: if conversation_seq == 0 {
                message.conversation_seq
            } else {
                conversation_seq
            },
            message_id: message.server_id.clone(),
            sender_id: message.sender_id.clone(),
            conversation_kind: conversation_kind(
                message.conversation_type,
                &message.conversation_id,
            ),
        }
    }
}

/// 解出一份载荷的提示事实。
///
/// 等级取载荷里各条消息的最高等级；提及、seq、消息标识与发送者取第一条要提示的消息——
/// 设备上最终展示的也是这一条。
fn alert_facts(payload_kind: i32, push_payload: &[u8]) -> AlertFacts {
    use flare_im_core_contracts::domain::push_policy::{event_alert_class, message_alert_class};
    match PushTaskPayloadKind::try_from(payload_kind).unwrap_or(PushTaskPayloadKind::Unspecified) {
        PushTaskPayloadKind::Message => {
            let Ok(request) = access_gateway::PushMessageRequest::decode(push_payload) else {
                return AlertFacts::silent();
            };
            let class = request
                .messages
                .iter()
                .map(message_alert_class)
                .fold(AlertClass::None, AlertClass::max);
            match request
                .messages
                .iter()
                .find(|message| class_alerts(message_alert_class(message)))
            {
                Some(message) => AlertFacts::of_message(class, message, 0),
                None => AlertFacts::silent(),
            }
        }
        PushTaskPayloadKind::Event => {
            let Ok(request) = access_gateway::PushEventRequest::decode(push_payload) else {
                return AlertFacts::silent();
            };
            let class = request
                .events
                .iter()
                .map(event_alert_class)
                .fold(AlertClass::None, AlertClass::max);
            let alerting = request
                .events
                .iter()
                .filter(|event| class_alerts(event_alert_class(event)))
                .find_map(|event| match &event.payload {
                    Some(flare_proto::common::event::Payload::Message(message)) => {
                        Some((event, message))
                    }
                    _ => None,
                });
            match alerting {
                Some((event, message)) => {
                    AlertFacts::of_message(class, message, event.conversation_seq)
                }
                None => AlertFacts::silent(),
            }
        }
        // 通知与自定义推送没有消息体：按普通消息提示，提及无从解析，也不属于任何会话。
        PushTaskPayloadKind::Notification | PushTaskPayloadKind::Custom => AlertFacts {
            class: AlertClass::Normal,
            ..AlertFacts::silent()
        },
        _ => AlertFacts::silent(),
    }
}

#[cfg(test)]
fn mobile_message_payload_fixture() -> Vec<u8> {
    access_gateway::PushMessageRequest {
        messages: vec![flare_proto::common::Message::default()],
        ..Default::default()
    }
    .encode_to_vec()
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ConversationPingCoalesceKey {
    tenant_id: String,
    conversation_id: String,
}

impl ConversationPingCoalesceKey {
    fn new(tenant_id: impl Into<String>, conversation_id: impl Into<String>) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            conversation_id: conversation_id.into(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConversationPingCoalesceDecision {
    SendNow,
    ScheduleAfter(Duration),
    Suppressed,
}

struct ConversationPingCoalescer {
    window: Duration,
    /// 空闲条目的清理间隔。取窗口的 10 倍并兜底 30s：清理本身要遍历整张表，
    /// 每次 observe 都扫会把 O(1) 变成 O(n)。
    sweep_interval: Duration,
    state: AsyncMutex<ConversationPingCoalesceState>,
}

/// 合流状态：条目表 + 上次清理时刻。
///
/// 两者必须在同一把锁下，否则清理与 observe 之间会出现窗口，让刚写入的
/// pending 被当成空闲条目清掉。
struct ConversationPingCoalesceState {
    entries: HashMap<ConversationPingCoalesceKey, ConversationPingCoalesceEntry>,
    last_sweep: Instant,
}

struct ConversationPingCoalesceEntry {
    last_sent: Instant,
    scheduled: bool,
    pending: Option<access_gateway::PushEventRequest>,
}

impl ConversationPingCoalesceEntry {
    /// 条目是否已经和"不存在"等价。
    ///
    /// observe 对缺失的键返回 SendNow；对 elapsed >= window 且没有挂起 ping 的
    /// 条目同样返回 SendNow。两者决策完全一致，所以这种条目可以安全丢弃——
    /// 清理不会改变任何行为，只是不再无限占着内存。
    fn is_idle(&self, now: Instant, window: Duration) -> bool {
        !self.scheduled && self.pending.is_none() && now.duration_since(self.last_sent) >= window
    }
}

impl ConversationPingCoalescer {
    fn new(window: Duration) -> Self {
        Self {
            window,
            sweep_interval: (window * 10).max(Duration::from_secs(30)),
            state: AsyncMutex::new(ConversationPingCoalesceState {
                entries: HashMap::new(),
                last_sweep: Instant::now(),
            }),
        }
    }

    async fn observe(
        &self,
        key: ConversationPingCoalesceKey,
        pending: access_gateway::PushEventRequest,
    ) -> ConversationPingCoalesceDecision {
        if self.window.is_zero() {
            return ConversationPingCoalesceDecision::SendNow;
        }

        let now = Instant::now();
        let mut state = self.state.lock().await;

        // 摊销清理：条目只增不减的话，每个出现过的会话都会永久占一条，
        // 进程活多久就涨多久。空闲条目与缺失键决策相同，丢掉不改变行为。
        if now.duration_since(state.last_sweep) >= self.sweep_interval {
            let window = self.window;
            state.entries.retain(|_, entry| !entry.is_idle(now, window));
            state.last_sweep = now;
        }

        let Some(entry) = state.entries.get_mut(&key) else {
            state.entries.insert(
                key,
                ConversationPingCoalesceEntry {
                    last_sent: now,
                    scheduled: false,
                    pending: None,
                },
            );
            return ConversationPingCoalesceDecision::SendNow;
        };

        let elapsed = now.duration_since(entry.last_sent);
        if elapsed >= self.window {
            entry.last_sent = now;
            entry.scheduled = false;
            entry.pending = None;
            return ConversationPingCoalesceDecision::SendNow;
        }

        entry.pending = Some(match entry.pending.take() {
            Some(existing) => merge_pending_conversation_ping(existing, pending),
            None => pending,
        });
        if entry.scheduled {
            ConversationPingCoalesceDecision::Suppressed
        } else {
            entry.scheduled = true;
            ConversationPingCoalesceDecision::ScheduleAfter(self.window - elapsed)
        }
    }

    async fn take_pending(
        &self,
        key: &ConversationPingCoalesceKey,
    ) -> Option<access_gateway::PushEventRequest> {
        let mut state = self.state.lock().await;
        let entry = state.entries.get_mut(key)?;
        entry.scheduled = false;
        let pending = entry.pending.take();
        if pending.is_some() {
            entry.last_sent = Instant::now();
        }
        pending
    }
}

fn pending_conversation_ping_request(
    req: &access_gateway::PushEventRequest,
    conversation_id: &str,
    max_conversation_seq: u64,
) -> access_gateway::PushEventRequest {
    let mut pending = req.clone();
    pending.user_ids.clear();
    pending.events.clear();
    pending.conversation_id = conversation_id.to_string();
    pending.max_conversation_seq = max_conversation_seq;
    pending.delivery_mode = EventEnvelopeDeliveryMode::Ping as i32;
    pending.inline_events_truncated = true;
    pending
}

fn merge_pending_conversation_ping(
    mut existing: access_gateway::PushEventRequest,
    incoming: access_gateway::PushEventRequest,
) -> access_gateway::PushEventRequest {
    existing.max_conversation_seq = existing
        .max_conversation_seq
        .max(incoming.max_conversation_seq);
    existing.options = incoming.options.or(existing.options);
    existing.user_ids.clear();
    existing.events.clear();
    existing.delivery_mode = EventEnvelopeDeliveryMode::Ping as i32;
    existing.inline_events_truncated = true;
    existing
}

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
    payload_kind: i32,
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

/// 会话广播之后给离线成员补推所需的最小信息。
struct OfflineFanoutTemplate<'a> {
    message_id: &'a str,
    priority: i32,
    expire_at: Option<i64>,
    push_payload: &'a [u8],
}

struct PendingPushTask {
    user_id: String,
    payload: Vec<u8>,
    online: bool,
    /// 离线任务的处置，只用于指标标签；在线任务没有处置。
    disposition: PushDisposition,
    /// 离线任务的优先级通道；在线任务不用。
    lane: OfflineLane,
    /// 发出后在决策链里记一条 `task`；在线任务与不属于任何一条消息的任务没有。
    trace: Option<trace::TaskTrace>,
}

/// 一条离线任务走哪条优先级通道：不属于会话的推送走单聊通道，其余按会话类型与这个接收者的提示等级。
fn route_lane(conversation_id: &str, kind: ConversationKind, class: AlertClass) -> OfflineLane {
    if conversation_id.trim().is_empty() {
        OfflineLane::Direct
    } else {
        OfflineLane::of_alert(kind, class)
    }
}

/// 在线任务发给谁。只看连接，不看通知偏好、提及或设备的应用状态。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OnlineLeg {
    /// 有会话的收件人。
    Connected,
    /// 全体收件人，没连上的由网关丢弃。用于本身就是实时投递载体的载荷：在线索引有滞后，
    /// 只发给「看起来在线」的人会让刚连上的设备当场丢消息。
    Everyone,
    /// 不发：在线一路已由会话广播承担，再发一遍在线成员会收到重复消息。
    AlreadyBroadcast,
}

/// 在线任务的收件人。
///
/// 单独成函数、参数里没有通知偏好：免打扰、「只接收@我」、设备的提示归链路还是归推送通道，
/// 这些过滤只作用于推送目标，从类型上就碰不到这份名单。曾经有一次改动让在线投递与离线推送二选一，
/// 被误判离线的设备当场丢了实时消息。
fn online_task_recipients(
    user_ids: &[String],
    reachability: &HashMap<String, UserReachability>,
    leg: OnlineLeg,
) -> Vec<String> {
    match leg {
        OnlineLeg::Everyone => user_ids.to_vec(),
        OnlineLeg::Connected => user_ids
            .iter()
            .filter(|user_id| {
                reachability
                    .get(*user_id)
                    .is_some_and(|reach| reach.has_session)
            })
            .cloned()
            .collect(),
        OnlineLeg::AlreadyBroadcast => Vec::new(),
    }
}

/// 一个用户要推送的设备：有推送绑定、且不是活跃设备。
///
/// 电脑在线、手机已托管的用户，手机在这里；连着、却在后台不能自己提示的手机也在这里，
/// 它的提示从路由这一刻起就归推送通道。没有任何绑定的用户这里是空的。
fn devices_to_push(bound: &BoundDevices, reach: Option<&UserReachability>) -> Vec<String> {
    bound
        .iter()
        .filter(|device_id| !reach.is_some_and(|reach| reach.is_live(device_id)))
        .cloned()
        .collect()
}

/// 通知偏好是否压掉这个人的离线推送，返回压掉的原因。
///
/// 只回答推不推送，不回答投不投递：调用方只有离线任务这一路。
fn push_suppressed_by_preference(
    preference: NotifyPreference,
    mentioned: bool,
) -> Option<&'static str> {
    if preference.muted {
        return Some("muted conversation");
    }
    if preference.mention_only && !mentioned {
        return Some("mention-only and this message does not mention the user");
    }
    None
}

/// 一次通知偏好查询的结果。
#[derive(Debug)]
enum PreferenceLookup {
    /// 查到了。表里没有的人确定不是该会话的成员。
    Resolved(HashMap<String, NotifyPreference>),
    /// 没接线、载荷不属于任何会话、或查询失败：偏好未知，一律放行（fail-open）。
    Unavailable,
}

impl PreferenceLookup {
    /// 这个人的偏好。未知或表里没有时是默认偏好，即不抑制。
    fn preference_of(&self, user_id: &str) -> NotifyPreference {
        match self {
            Self::Resolved(preferences) => preferences.get(user_id).copied().unwrap_or_default(),
            Self::Unavailable => NotifyPreference::default(),
        }
    }

    /// 确定不是成员：查询成功而表里没有这个人。查询失败时下不了这个结论。
    fn is_known_non_member(&self, user_id: &str) -> bool {
        matches!(self, Self::Resolved(preferences) if !preferences.contains_key(user_id))
    }
}

/// 接收者各自的提示等级：被点到名的升到「点名」，其余用载荷的等级。
fn recipient_alert_class(class: AlertClass, named: bool) -> AlertClass {
    if named {
        class.max(AlertClass::Mention)
    } else {
        class
    }
}

/// 提示等级对应的处置：静默等级只更新通知与角标，其余展示并响铃。
fn disposition_of(class: AlertClass) -> PushDisposition {
    if class == AlertClass::Silent {
        PushDisposition::Quiet
    } else {
        PushDisposition::Loud
    }
}

/// 上游没给过期时间时，要响铃的离线任务（响铃、摘要）活多久。离线的设备可能几小时后才回来，
/// 但隔天才弹出的「新消息」只是噪声。
const LOUD_TASK_TTL_MS: i64 = 24 * 60 * 60 * 1000;

/// 上游没给过期时间时，不响铃的离线任务（静默更新、清除、仅角标、撤回替换）活多久。
/// 它们修正的是设备上已有的那条通知或角标：十分钟还没送到，后面多半已有更新的一条盖过它，
/// 迟到的修正只会把通知改回旧样子。
const QUIET_TASK_TTL_MS: i64 = 10 * 60 * 1000;

/// 上游没给过期时间时，这种处置的离线任务活多久。
fn default_task_ttl_ms(disposition: PushDisposition) -> i64 {
    match disposition {
        PushDisposition::Quiet
        | PushDisposition::Clear
        | PushDisposition::BadgeOnly
        | PushDisposition::RecallReplace => QUIET_TASK_TTL_MS,
        // 没有处置的任务不该出现；按最长的算，宁可晚到，不可早丢。
        PushDisposition::Loud | PushDisposition::Digest | PushDisposition::Unspecified => {
            LOUD_TASK_TTL_MS
        }
    }
}

/// 处置在指标里的标签：固定的小写名字，不随 proto 枚举名的写法变。
fn disposition_label(disposition: PushDisposition) -> &'static str {
    match disposition {
        PushDisposition::Loud => "loud",
        PushDisposition::Quiet => "quiet",
        PushDisposition::Clear => "clear",
        PushDisposition::BadgeOnly => "badge_only",
        PushDisposition::RecallReplace => "recall_replace",
        PushDisposition::Digest => "digest",
        PushDisposition::Unspecified => "unspecified",
    }
}

/// 离线任务的幂等键：同一台设备上同一条消息的同一种处置只有一个键。
///
/// 它同时是 broker 的消息标识。同一条提示可能被算出不止一次——源记录被重投、
/// 正常路由与设备交接各产出一次——靠它在落盘前去重，设备上才不会为同一条消息响两声。
/// 各段之间用 0 字节分隔，("a", "bc") 与 ("ab", "c") 不会撞；处置与 seq 取十进制文本。
fn offline_idempotency_key(
    tenant_id: &str,
    user_id: &str,
    device_id: &str,
    collapse_key: &str,
    disposition: PushDisposition,
    conversation_seq: u64,
    message_id: &str,
) -> String {
    use sha2::{Digest, Sha256};
    use std::fmt::Write as _;

    let disposition = (disposition as i32).to_string();
    let conversation_seq = conversation_seq.to_string();
    let mut hasher = Sha256::new();
    for part in [
        tenant_id,
        user_id,
        device_id,
        collapse_key,
        disposition.as_str(),
        conversation_seq.as_str(),
    ] {
        hasher.update(part.as_bytes());
        hasher.update([0u8]);
    }
    hasher.update(message_id.as_bytes());
    let digest = hasher.finalize();
    let mut key = String::with_capacity(64);
    for byte in digest.iter() {
        let _ = write!(key, "{byte:02x}");
    }
    key
}

/// 一条离线任务里与目标设备无关的部分：同一个用户的每台设备各发一条，内容相同。
struct OfflineTaskSpec<'a> {
    tenant_id: &'a str,
    user_id: &'a str,
    conversation_id: &'a str,
    /// 任务的消息标识（事件路径上是事件标识）。
    message_id: &'a str,
    /// 要提示的那条消息的服务端 ID，用于幂等键与信封的 `message_id`；为空时退回 `message_id`。
    /// 正常路由与设备交接对同一条消息必须算出同一个键，而两条路径的任务标识并不相同；
    /// 设备拿到的 `message_id`（点开定位、到达回执）与推送决策链的键也都是它。
    alert_message_id: &'a str,
    priority: i32,
    expire_at: Option<i64>,
    /// 已收敛成只含本人的载荷。
    push_payload: &'a [u8],
    headers: &'a HashMap<String, String>,
    payload_kind: i32,
    alert_class: AlertClass,
    conversation_seq: u64,
}

/// 一条离线任务除内容以外的形状：处置、条数、预览与角标。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TaskShape {
    disposition: PushDisposition,
    /// 这条通知代表的消息数。
    count: u32,
    preview: NotificationPreview,
    /// 角标绝对值；`None` 表示不改设备上的角标。
    badge: Option<u32>,
}

impl TaskShape {
    /// 不经过闸门时的形状：处置按提示等级，一条任务代表一条消息，不带预览设置与角标。
    fn per_message(alert_class: AlertClass) -> Self {
        Self {
            disposition: disposition_of(alert_class),
            count: 1,
            preview: NotificationPreview::Unspecified,
            badge: None,
        }
    }
}

/// 给一台设备建离线任务。`now_ms` 只用于补过期时间。
fn offline_task(spec: &OfflineTaskSpec<'_>, device_id: &str, now_ms: i64) -> PushTaskEnvelope {
    offline_task_shaped(
        spec,
        device_id,
        now_ms,
        TaskShape::per_message(spec.alert_class),
    )
}

/// 按给定形状给一台设备建离线任务。幂等键带着处置：同一条消息的响铃与之后的静默更新、撤回替换
/// 是不同的任务。
fn offline_task_shaped(
    spec: &OfflineTaskSpec<'_>,
    device_id: &str,
    now_ms: i64,
    shape: TaskShape,
) -> PushTaskEnvelope {
    use flare_im_core_contracts::domain::push_policy::conversation_collapse_key;

    // 合并键按会话取。不属于任何会话的推送（系统通知、自定义推送）不合并：
    // 它们共用一个键的话，互不相干的通知会在设备上互相覆盖。
    let collapse_key = if spec.conversation_id.trim().is_empty() {
        String::new()
    } else {
        conversation_collapse_key(spec.tenant_id, spec.conversation_id)
    };
    let disposition = shape.disposition;
    let alert_message_id = if spec.alert_message_id.is_empty() {
        spec.message_id
    } else {
        spec.alert_message_id
    };
    PushTaskEnvelope {
        user_id: spec.user_id.to_string(),
        // 离线任务带的是要提示的那条消息的 ID，不是事件标识：设备按它定位消息、报到达回执，
        // Worker 与回执按它记推送决策链，三者与路由记的是同一条链。
        message_id: alert_message_id.to_string(),
        conversation_id: spec.conversation_id.to_string(),
        tenant_id: spec.tenant_id.to_string(),
        priority: spec.priority,
        expire_at: spec
            .expire_at
            .filter(|expire_at| *expire_at > 0)
            .or(Some(now_ms + default_task_ttl_ms(disposition))),
        push_payload: spec.push_payload.to_vec(),
        headers: spec.headers.clone(),
        payload_kind: spec.payload_kind,
        device_id: device_id.to_string(),
        idempotency_key: offline_idempotency_key(
            spec.tenant_id,
            spec.user_id,
            device_id,
            &collapse_key,
            disposition,
            spec.conversation_seq,
            alert_message_id,
        ),
        thread_key: collapse_key.clone(),
        collapse_key,
        disposition: disposition as i32,
        alert_class: spec.alert_class as i32,
        count: shape.count,
        badge: shape.badge,
        conversation_seq: spec.conversation_seq,
        preview: shape.preview as i32,
        digest_conversations: 0,
    }
}

/// 当前时间，Unix epoch 毫秒。
fn now_millis() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// 单条在线推送信封最多携带多少个用户 ID。
///
/// 决定"单条消息大小"与"群规模"是否解耦。1000 个 ID 约 16–24KB，远低于 NATS
/// 的 max_payload，也不会让 push-server 的内存随群规模线性膨胀。
const ONLINE_FANOUT_CHUNK: usize = 1000;

const PUSH_TASK_PUBLISH_CONCURRENCY: usize = 64;

/// 群的成员上限（可用 `FLARE_CORE_PUSH_SERVER_OFFLINE_FANOUT_MEMBER_CAP` 覆盖）：超过它的群只枚举订阅者。
const DEFAULT_OFFLINE_FANOUT_MEMBER_CAP: usize = 1000;

fn rewrite_push_payload_user_ids(
    payload_kind: i32,
    payload: &[u8],
    user_ids: &[String],
) -> Result<Vec<u8>> {
    let kind =
        PushTaskPayloadKind::try_from(payload_kind).unwrap_or(PushTaskPayloadKind::Unspecified);
    match kind {
        PushTaskPayloadKind::Message => {
            let mut request = access_gateway::PushMessageRequest::decode(payload).map_err(|e| {
                ErrorBuilder::new(
                    ErrorCode::InvalidParameter,
                    "decode PushMessageRequest failed",
                )
                .details(e.to_string())
                .build_error()
            })?;
            request.user_ids = user_ids.to_vec();
            Ok(request.encode_to_vec())
        }
        PushTaskPayloadKind::Event => {
            let mut request = access_gateway::PushEventRequest::decode(payload).map_err(|e| {
                ErrorBuilder::new(
                    ErrorCode::InvalidParameter,
                    "decode PushEventRequest failed",
                )
                .details(e.to_string())
                .build_error()
            })?;
            request.user_ids = user_ids.to_vec();
            Ok(request.encode_to_vec())
        }
        PushTaskPayloadKind::Notification => {
            let mut request =
                access_gateway::PushNotificationRequest::decode(payload).map_err(|e| {
                    ErrorBuilder::new(
                        ErrorCode::InvalidParameter,
                        "decode PushNotificationRequest failed",
                    )
                    .details(e.to_string())
                    .build_error()
                })?;
            request.user_ids = user_ids.to_vec();
            Ok(request.encode_to_vec())
        }
        PushTaskPayloadKind::Ack => {
            let mut request = access_gateway::PushAckRequest::decode(payload).map_err(|e| {
                ErrorBuilder::new(ErrorCode::InvalidParameter, "decode PushAckRequest failed")
                    .details(e.to_string())
                    .build_error()
            })?;
            request.user_ids = user_ids.to_vec();
            Ok(request.encode_to_vec())
        }
        PushTaskPayloadKind::Custom => {
            let mut request = access_gateway::PushCustomRequest::decode(payload).map_err(|e| {
                ErrorBuilder::new(
                    ErrorCode::InvalidParameter,
                    "decode PushCustomRequest failed",
                )
                .details(e.to_string())
                .build_error()
            })?;
            request.user_ids = user_ids.to_vec();
            Ok(request.encode_to_vec())
        }
        PushTaskPayloadKind::Capability => {
            let mut request =
                access_gateway::PushCapabilityRequest::decode(payload).map_err(|e| {
                    ErrorBuilder::new(
                        ErrorCode::InvalidParameter,
                        "decode PushCapabilityRequest failed",
                    )
                    .details(e.to_string())
                    .build_error()
                })?;
            request.user_ids = user_ids.to_vec();
            Ok(request.encode_to_vec())
        }
        PushTaskPayloadKind::Unspecified => Err(ErrorBuilder::new(
            ErrorCode::InvalidParameter,
            "PushTaskPayloadKind unspecified",
        )
        .build_error()),
    }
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
        let mut offline_tasks = Vec::new();
        // 闸门接线时，过了下面这些过滤的接收者交给提示规则逐设备处理。
        let mut gated: Vec<alerting::GatedRecipient> = Vec::new();
        for (user_id, devices) in &offline_candidates {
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
                    &trace_key,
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
                        &trace_key,
                    )),
                    payload: envelope.encode_to_vec(),
                    online: false,
                    disposition: disposition_of(spec.alert_class),
                    lane,
                });
            }
        }
        if !gated.is_empty() {
            offline_tasks.extend(
                self.gated_offline_tasks(ctx, &template, &facts, reachability, gated, now_ms)
                    .await,
            );
        }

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
            let task = PushTaskEnvelope {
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
                payload: task.encode_to_vec(),
                online: true,
                disposition: PushDisposition::Unspecified,
                lane: OfflineLane::Direct,
                trace: None,
            });
        }
        tasks.extend(offline_tasks);
        self.publish_pending_tasks(ctx, tasks).await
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
                            .publish_online_task(ctx, Some(task.user_id.as_str()), task.payload)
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
                                task.payload,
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
    fn events_are_read_receipts_only(req: &access_gateway::PushEventRequest) -> bool {
        !req.events.is_empty()
            && req
                .events
                .iter()
                .all(|event| EventType::try_from(event.r#type) == Ok(EventType::EventReadReceipt))
    }

    fn pure_conversation_ping(req: &access_gateway::PushEventRequest) -> Option<(String, u64)> {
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

    fn event_conversation_id(req: &access_gateway::PushEventRequest) -> String {
        if !req.conversation_id.trim().is_empty() {
            return req.conversation_id.clone();
        }
        req.events
            .first()
            .map(|event| event.conversation_id.clone())
            .unwrap_or_default()
    }

    fn event_message_id(req: &access_gateway::PushEventRequest) -> String {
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

    async fn publish_event_to_user_batch(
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
                payload_kind: PushTaskPayloadKind::Event as i32,
            },
            online_only,
            // 内联事件：在线照发、离线补推，两者不互斥
            OnlineLeg::Everyone,
            None,
        )
        .await
    }

    async fn publish_event_to_online_index_batch(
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
                payload_kind: PushTaskPayloadKind::Event as i32,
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
    async fn publish_event_broadcast_task(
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
        let task = PushTaskEnvelope {
            user_id: String::new(),
            message_id,
            conversation_id: conversation_id.clone(),
            tenant_id,
            priority,
            expire_at,
            push_payload,
            headers: HashMap::new(),
            payload_kind: PushTaskPayloadKind::Event as i32,
            ..Default::default()
        };
        self.publisher
            .publish_online_task(ctx, Some(&conversation_id), task.encode_to_vec())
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

    async fn handle_conversation_ping_without_recipients(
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

    async fn handle_coalesced_conversation_ping_without_recipients(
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

    fn spawn_coalesced_conversation_ping(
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
                payload_kind: PushTaskPayloadKind::Message as i32,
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
            payload_kind: payload_kind as i32,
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
