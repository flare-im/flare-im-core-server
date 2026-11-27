//! 推送任务的形状：离线任务的处置、TTL、幂等键、优先级通道，以及在线一路的接收者。

use super::*;
use flare_im_core_contracts::domain::push_task::{
    AlertClass, NotificationPreview, PushDisposition, PushTask, PushTaskPayloadKind,
};

/// 会话广播之后给离线成员补推所需的最小信息。
pub(super) struct OfflineFanoutTemplate<'a> {
    pub(super) message_id: &'a str,
    pub(super) priority: i32,
    pub(super) expire_at: Option<i64>,
    pub(super) push_payload: &'a [u8],
}

pub(super) struct PendingPushTask {
    pub(super) user_id: String,
    pub(super) task: PushTask,
    pub(super) online: bool,
    /// 离线任务的处置，只用于指标标签；在线任务没有处置。
    pub(super) disposition: PushDisposition,
    /// 离线任务的优先级通道；在线任务不用。
    pub(super) lane: OfflineLane,
    /// 发出后在决策链里记一条 `task`；在线任务与不属于任何一条消息的任务没有。
    pub(super) trace: Option<trace::TaskTrace>,
}

/// 一条离线任务走哪条优先级通道：不属于会话的推送走单聊通道，其余按会话类型与这个接收者的提示等级。
pub(super) fn route_lane(
    conversation_id: &str,
    kind: ConversationKind,
    class: AlertClass,
) -> OfflineLane {
    if conversation_id.trim().is_empty() {
        OfflineLane::Direct
    } else {
        OfflineLane::of_alert(kind, class)
    }
}

/// 在线任务发给谁。只看连接，不看通知偏好、提及或设备的应用状态。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OnlineLeg {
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
pub(super) fn online_task_recipients(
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
pub(super) fn devices_to_push(
    bound: &BoundDevices,
    reach: Option<&UserReachability>,
) -> Vec<String> {
    bound
        .iter()
        .filter(|device_id| !reach.is_some_and(|reach| reach.is_live(device_id)))
        .cloned()
        .collect()
}

/// 通知偏好是否压掉这个人的离线推送，返回压掉的原因。
///
/// 只回答推不推送，不回答投不投递：调用方只有离线任务这一路。
pub(super) fn push_suppressed_by_preference(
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
pub(super) enum PreferenceLookup {
    /// 查到了。表里没有的人确定不是该会话的成员。
    Resolved(HashMap<String, NotifyPreference>),
    /// 没接线、载荷不属于任何会话、或查询失败：偏好未知，一律放行（fail-open）。
    Unavailable,
}

impl PreferenceLookup {
    /// 这个人的偏好。未知或表里没有时是默认偏好，即不抑制。
    pub(super) fn preference_of(&self, user_id: &str) -> NotifyPreference {
        match self {
            Self::Resolved(preferences) => preferences.get(user_id).copied().unwrap_or_default(),
            Self::Unavailable => NotifyPreference::default(),
        }
    }

    /// 确定不是成员：查询成功而表里没有这个人。查询失败时下不了这个结论。
    pub(super) fn is_known_non_member(&self, user_id: &str) -> bool {
        matches!(self, Self::Resolved(preferences) if !preferences.contains_key(user_id))
    }
}

/// 接收者各自的提示等级：被点到名的升到「点名」，其余用载荷的等级。
pub(super) fn recipient_alert_class(class: AlertClass, named: bool) -> AlertClass {
    if named {
        class.max(AlertClass::Mention)
    } else {
        class
    }
}

/// 提示等级对应的处置：静默等级只更新通知与角标，其余展示并响铃。
pub(super) fn disposition_of(class: AlertClass) -> PushDisposition {
    if class == AlertClass::Silent {
        PushDisposition::Quiet
    } else {
        PushDisposition::Loud
    }
}

/// 上游没给过期时间时，要响铃的离线任务（响铃、摘要）活多久。离线的设备可能几小时后才回来，
/// 但隔天才弹出的「新消息」只是噪声。
pub(super) const LOUD_TASK_TTL_MS: i64 = 24 * 60 * 60 * 1000;

/// 上游没给过期时间时，不响铃的离线任务（静默更新、清除、仅角标、撤回替换）活多久。
/// 它们修正的是设备上已有的那条通知或角标：十分钟还没送到，后面多半已有更新的一条盖过它，
/// 迟到的修正只会把通知改回旧样子。
pub(super) const QUIET_TASK_TTL_MS: i64 = 10 * 60 * 1000;

/// 上游没给过期时间时，这种处置的离线任务活多久。
pub(super) fn default_task_ttl_ms(disposition: PushDisposition) -> i64 {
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
pub(super) fn disposition_label(disposition: PushDisposition) -> &'static str {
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
pub(super) fn offline_idempotency_key(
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

    let disposition = disposition.wire().to_string();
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
pub(super) struct OfflineTaskSpec<'a> {
    pub(super) tenant_id: &'a str,
    pub(super) user_id: &'a str,
    pub(super) conversation_id: &'a str,
    /// 任务的消息标识（事件路径上是事件标识）。
    pub(super) message_id: &'a str,
    /// 要提示的那条消息的服务端 ID，用于幂等键与信封的 `message_id`；为空时退回 `message_id`。
    /// 正常路由与设备交接对同一条消息必须算出同一个键，而两条路径的任务标识并不相同；
    /// 设备拿到的 `message_id`（点开定位、到达回执）与推送决策链的键也都是它。
    pub(super) alert_message_id: &'a str,
    pub(super) priority: i32,
    pub(super) expire_at: Option<i64>,
    /// 已收敛成只含本人的载荷。
    pub(super) push_payload: &'a [u8],
    pub(super) headers: &'a HashMap<String, String>,
    pub(super) payload_kind: PushTaskPayloadKind,
    pub(super) alert_class: AlertClass,
    pub(super) conversation_seq: u64,
}

/// 一条离线任务除内容以外的形状：处置、条数、预览与角标。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct TaskShape {
    pub(super) disposition: PushDisposition,
    /// 这条通知代表的消息数。
    pub(super) count: u32,
    pub(super) preview: NotificationPreview,
    /// 角标绝对值；`None` 表示不改设备上的角标。
    pub(super) badge: Option<u32>,
}

impl TaskShape {
    /// 不经过闸门时的形状：处置按提示等级，一条任务代表一条消息，不带预览设置与角标。
    pub(super) fn per_message(alert_class: AlertClass) -> Self {
        Self {
            disposition: disposition_of(alert_class),
            count: 1,
            preview: NotificationPreview::Unspecified,
            badge: None,
        }
    }
}

/// 给一台设备建离线任务。`now_ms` 只用于补过期时间。
pub(super) fn offline_task(spec: &OfflineTaskSpec<'_>, device_id: &str, now_ms: i64) -> PushTask {
    offline_task_shaped(
        spec,
        device_id,
        now_ms,
        TaskShape::per_message(spec.alert_class),
    )
}

/// 按给定形状给一台设备建离线任务。幂等键带着处置：同一条消息的响铃与之后的静默更新、撤回替换
/// 是不同的任务。
pub(super) fn offline_task_shaped(
    spec: &OfflineTaskSpec<'_>,
    device_id: &str,
    now_ms: i64,
    shape: TaskShape,
) -> PushTask {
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
    PushTask {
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
        disposition: disposition,
        alert_class: spec.alert_class,
        count: shape.count,
        badge: shape.badge,
        conversation_seq: spec.conversation_seq,
        preview: shape.preview,
        digest_conversations: 0,
    }
}

/// 当前时间，Unix epoch 毫秒。
pub(super) fn now_millis() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// 单条在线推送信封最多携带多少个用户 ID。
///
/// 决定"单条消息大小"与"群规模"是否解耦。1000 个 ID 约 16–24KB，远低于 NATS
/// 的 max_payload，也不会让 push-server 的内存随群规模线性膨胀。
pub(super) const ONLINE_FANOUT_CHUNK: usize = 1000;

pub(super) const PUSH_TASK_PUBLISH_CONCURRENCY: usize = 64;

/// 群的成员上限（可用 `FLARE_CORE_PUSH_SERVER_OFFLINE_FANOUT_MEMBER_CAP` 覆盖）：超过它的群只枚举订阅者。
pub(super) const DEFAULT_OFFLINE_FANOUT_MEMBER_CAP: usize = 1000;

pub(super) fn rewrite_push_payload_user_ids(
    payload_kind: PushTaskPayloadKind,
    payload: &[u8],
    user_ids: &[String],
) -> Result<Vec<u8>> {
    let kind = payload_kind;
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
