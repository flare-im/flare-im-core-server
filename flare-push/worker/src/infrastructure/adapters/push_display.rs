//! 厂商无关的投递计划与通知文案。
//!
//! 把 `PushTask` 解成「标题 + 正文」是所有厂商通道共用的一步。三家对「消息被撤回、
//! 内容不可见、接收者不想露出内容时该显示什么」的判断只在这里做一次，否则会各自漂移 ——
//! 而那正是最容易泄露内容的地方。
//!
//! 路由给每条离线任务定了处置（响铃、静默覆盖、清除、仅角标、撤回替换、摘要）与接收者的预览设置。
//! 「该不该响、该不该发、文案露出多少」在 [`push_plan`] 里判一次；文案用哪种语言要到投递时按
//! 目标绑定登记的语言定（[`PushAlert::text`]）。厂商适配器只负责把结论翻译成各自的字段。
//!
//! 文案的规则：
//! - 发送端的 `offline_push_info` 与从消息里取的文字（文本、富文本的纯文本、系统消息的展示文案、
//!   通知的标题正文）都先经 [`push_text`](crate::infrastructure::adapters::push_text) 清理与截断，
//!   清理后为空当作没有；
//! - `offline_push_info` 只定文案，对所有内容类型同一规则：给了的字段优先，没给的按内容补。
//!   它的 `sound` 空着表示按用户设置，不表示静音；响不响只看处置、内容自己的声明与用户设置；
//! - 没有可用的正文时按内容类型用占位（`[图片]`），没有标题时用通用标题；多人会话里按内容渲染的
//!   正文前带发送者（`小明: [图片]`），标题留给业务给的会话名；
//! - 点名到接收者时正文前加点名标记，文案自己已经写了就不重复；
//! - 预览设置：完整（缺省）照常；只显示发送者时保留标题，正文换成「发来一条消息」，点名标记保留；
//!   隐藏时标题正文都换成通用文案。内容不可见、已清除或是 E2EE 占位时不论预览设置一律用通用文案；
//! - 一条通知代表多条未读时标题前带条数；摘要通知的文案只由条数与会话数生成。

use flare_im_core_contracts::domain::push_policy::{
    event_has_mobile_alert, message_has_mobile_alert,
};
use flare_im_core_contracts::domain::push_task::{
    AlertClass, NotificationPreview, PushDisposition, PushTask, PushTaskPayloadKind,
};
use flare_im_core_protocol_grpc::access_gateway::{
    PushEventRequest, PushMessageRequest, PushNotificationRequest,
};
// 文案模板与引擎共用一份，见 flare-im-notify-rules 的 text 模块。
use flare_im_core_protocol::common::event::Payload as EventPayload;
use flare_im_core_protocol::common::message_content::Content;
use flare_im_notify_rules::{AlertEffects, UserPrefs};

/// Apple 平台（APNs、FCM Apple、极光 iOS、个推 iOS）统一使用的应用内置提示音文件名。
pub(crate) const APPLE_ALERT_SOUND: &str = "flare_message_tone.caf";
use flare_im_core_protocol::common::{ConversationType, MessageSource};
use flare_im_notify_rules::text::{
    Lang, Phrase, count_prefix, digest_text, mentions_already, phrase, sender_line,
};
use flare_im_server_runtime::error::{ErrorCode, FlareError};
use prost::Message as _;
use serde_json::{Map, Value};

use crate::domain::aggregate::offline_delivery::task_disposition;
use crate::infrastructure::adapters::push_text::{clean_body, clean_title, fit_body, fit_title};
use content::{content_body, message_requires_generic_push_display};

/// 合并键要进 HTTP 头部（`apns-collapse-id`），APNs 的上限是 64 字节。
const COLLAPSE_KEY_MAX_BYTES: usize = 64;

/// route 原样下发，只挡住会撑爆载荷或带控制字符的：APNs 整个载荷上限 4 KiB。
const ROUTE_MAX_BYTES: usize = 512;

/// 通知打断用户的程度，取值与 APNs 的 `interruption-level` 一一对应。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Interruption {
    /// 紧急消息：穿透专注模式与定时摘要。
    TimeSensitive,
    /// 正常提示：亮屏、可响铃。
    Active,
    /// 只进通知中心：不亮屏、不响铃。
    Passive,
}

impl Interruption {
    pub fn apns_level(self) -> &'static str {
        match self {
            Self::TimeSensitive => "time-sensitive",
            Self::Active => "active",
            Self::Passive => "passive",
        }
    }
}

/// 一条要展示（或覆盖同一合并键）的通知，文案来源与提示方式都已定好。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PushAlert {
    /// 还没定语言的文案，见 [`PushAlert::text`]。
    pub copy: AlertCopy,
    /// 处置、消息与接收者偏好同时允许的提醒效果。
    pub play_sound: bool,
    pub vibrate: bool,
    pub show_badge: bool,
    /// 走厂商的高优先级投递（APNs 10、FCM high）；静默覆盖用普通优先级，由系统择机送达。
    pub high_priority: bool,
    pub interruption: Interruption,
    /// 这条通知代表谁发的、哪一类会话：端上键 `sender_id`、`sender_name`、`kind`。
    pub origin: Origin,
    /// 点击目标：业务经 `offline_push_info.payload` 给的不透明 route，端上键 `route`。
    pub route: Option<String>,
}

/// 通知所属会话的类别，端上键 `kind` 的取值。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChatKind {
    Direct,
    Group,
    /// 系统通知、业务通知、不属于任何会话的推送。
    Notice,
}

impl ChatKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::Group => "group",
            Self::Notice => "notice",
        }
    }

    /// 消息带了会话类型就按类型；没带时按会话标识的首位数字（协议约定的前缀，与 Push Server 的
    /// 判断一致）；没有会话的是通知。认不出的按群聊。
    fn of_conversation(conversation_type: i32, conversation_id: &str) -> Self {
        match ConversationType::try_from(conversation_type) {
            Ok(
                ConversationType::Group | ConversationType::Channel | ConversationType::Broadcast,
            ) => Self::Group,
            Ok(
                ConversationType::Single
                | ConversationType::Ai
                | ConversationType::Customer
                | ConversationType::Temp,
            ) => Self::Direct,
            Ok(ConversationType::System) => Self::Notice,
            Ok(ConversationType::Unspecified) | Err(_) => {
                match conversation_id.trim().as_bytes().first() {
                    None => Self::Notice,
                    Some(b'1' | b'3' | b'5' | b'6') => Self::Direct,
                    Some(b'4') => Self::Notice,
                    Some(_) => Self::Group,
                }
            }
        }
    }
}

/// 通知代表的发送者与会话类别。端上能运行代码时（iOS 通知扩展、Android 数据消息）据此把正文里的
/// 发送者名字换成本地的显示名（备注优先）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Origin {
    /// 所代表的最新一条消息的发送者；摘要、通知类内容与系统消息为空。
    pub sender_id: String,
    /// 服务端渲染的正文里出现的发送者名字，原样（端上据此替换）；正文里没有发送者名字时为空。
    pub sender_name: String,
    pub kind: ChatKind,
}

impl Origin {
    /// 没有发送者的来源：只知道会话类别。
    fn anonymous(kind: ChatKind) -> Self {
        Self {
            sender_id: String::new(),
            sender_name: String::new(),
            kind,
        }
    }
}

impl PushAlert {
    /// 按目标绑定登记的语言渲染标题正文：`Lang::from_locale(&binding.locale)`。
    pub fn text(&self, lang: Lang) -> AlertText {
        self.copy.render(lang)
    }
}

/// 渲染好的标题与正文，都在 [`push_text`](crate::infrastructure::adapters::push_text) 的长度上限内。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlertText {
    pub title: String,
    pub body: String,
}

/// 一条通知的文案，还没定语言。标题正文从哪来已经按处置、预览设置与内容可见性定好，
/// 用户给的文字已经清理截断；剩下的只是模板取哪种语言。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlertCopy {
    title: TitleCopy,
    body: BodyCopy,
    /// 正文前加点名标记。
    mention: bool,
    /// 正文前带的发送者（多人会话里由内容渲染的正文）。
    sender: Option<String>,
    /// 标题前带的条数；0 与 1 不带。
    count: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TitleCopy {
    Text(String),
    Generic,
    /// 员工测试推送的固定标题。
    Test,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum BodyCopy {
    Text(String),
    /// 按内容类型的占位（`Phrase::Image` 到 `Phrase::Message`）。
    Placeholder(Phrase),
    /// 「发来一条消息」。
    SentMessage,
    Generic(CopyKind),
    Recalled,
    Digest {
        messages: u32,
        conversations: u32,
    },
    /// 员工测试推送的固定正文。
    Test,
}

/// 文案代表的是消息还是通知类内容（好友申请、业务通知）：两者拿不到内容时的通用正文不同，
/// 「发来一条消息」与点名标记只对消息有意义。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CopyKind {
    Message,
    Notice,
}

impl AlertCopy {
    /// 标题与正文都是通用文案：既不露发送者，也不露内容（预览设为隐藏、内容不可见或是 E2EE
    /// 占位、读不出可展示的内容）。厂商对这种「主副标题都模糊」的通知另有要求时，适配器据此
    /// 换一种说法（见个推适配器里的小米模板）。
    pub fn is_generic(&self) -> bool {
        matches!(self.title, TitleCopy::Generic) && matches!(self.body, BodyCopy::Generic(_))
    }

    /// 正文是否原样带着这个名字：来自发送端的文字，或者正文前带的发送者。
    fn body_names(&self, name: &str) -> bool {
        !name.is_empty()
            && (self.sender.as_deref() == Some(name)
                || matches!(&self.body, BodyCopy::Text(text) if text.contains(name)))
    }

    /// 不露出任何内容的文案：通用标题与通用正文。
    fn generic(kind: CopyKind, count: u32) -> Self {
        Self {
            title: TitleCopy::Generic,
            body: BodyCopy::Generic(kind),
            mention: false,
            sender: None,
            count,
        }
    }

    fn render(&self, lang: Lang) -> AlertText {
        let title = match &self.title {
            TitleCopy::Text(text) => text.as_str(),
            TitleCopy::Generic => phrase(lang, Phrase::GenericTitle),
            TitleCopy::Test => test_copy::title(lang),
        };
        let body = match &self.body {
            BodyCopy::Text(text) => text.clone(),
            BodyCopy::Placeholder(placeholder) => phrase(lang, *placeholder).to_string(),
            BodyCopy::SentMessage => phrase(lang, Phrase::SentMessage).to_string(),
            BodyCopy::Generic(CopyKind::Message) => phrase(lang, Phrase::GenericBody).to_string(),
            BodyCopy::Generic(CopyKind::Notice) => phrase(lang, Phrase::NoticeBody).to_string(),
            BodyCopy::Recalled => phrase(lang, Phrase::Recalled).to_string(),
            BodyCopy::Digest {
                messages,
                conversations,
            } => digest_text(lang, *conversations, *messages),
            BodyCopy::Test => test_copy::body(lang).to_string(),
        };
        let body = match &self.sender {
            Some(sender) => sender_line(sender, &body),
            None => body,
        };
        let body = if self.mention {
            format!("{} {body}", phrase(lang, Phrase::MentionMarker))
        } else {
            body
        };
        // 前缀与标记加在已经截过的文字前面，拼好后再截一次：上限对最终文案成立。
        let prefix = count_prefix(lang, self.count).unwrap_or_default();
        AlertText {
            title: fit_title(&format!("{prefix}{title}")),
            body: fit_body(&body),
        }
    }
}

/// 一条离线任务在目标设备上要做的事。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PushPlan {
    Alert(PushAlert),
    /// 只把角标改成信封里的绝对值，不展示、不响铃。
    BadgeOnly,
    /// 清除同一合并键的通知；信封带了角标就一并更新。各通道的清除能力不同，由适配器取舍。
    Clear,
    /// 没有可做的事，任务直接确认。
    Nothing,
}

/// 下发给端上代码的值的形态。APNs 顶层的自定义键可以是数字；FCM 的 data 与个推透传
/// 只收字符串（FCM 对非字符串值回 400）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueShape {
    Native,
    Strings,
}

/// 标题与正文是否随结构化字段一起下发，下发时用哪种语言。端上代码自己渲染的通道（FCM 数据消息、
/// 个推透传）要带；APNs 的标题正文已经在 `aps.alert` 里，不重复一份占 4 KiB 的载荷上限。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientText {
    Included(Lang),
    Omitted,
}

/// 三家厂商下发给端上代码的同一套键（蛇形命名）：端上代码能运行时据此判断是不是当前账号的
/// 推送、覆盖同一会话的通知、丢弃过期的更新、点击后直达会话。
///
/// - `uid`、`app_id`：接收者，端上据此丢弃发给别的账号的推送。
/// - `conversation_id`、`message_id`、`seq`：所代表的最新一条消息；补提示读不到消息时
///   `message_id` 为空。
/// - `collapse_id`：信封里的合并键（摘要是路由给的设备级摘要键）。不叫 `collapse_key`：那是
///   FCM 的保留数据键，Android SDK 会把它从应用可见的 data 里剔掉。`thread_id` 是分组键。
/// - `disposition`、`alert_class`：小写蛇形的处置与提示等级。
/// - `count`：这条通知代表的未读条数，至少为 1；`badge` 只在知道角标绝对值时带。
/// - `title`、`body`：服务端渲染好的文案，见 [`ClientText`]。
/// - `sound` 和 `vibrate`：分别表示声音与振动，`1` 开启、`0` 关闭。
/// - `sender_id`、`sender_name`、`kind`：见 [`Origin`]；值总是字符串，不知道时为空串
///   （`kind` 总有取值）。
/// - `route`：业务给的点击目标（不透明，Core 不解析），没有时为空串。
pub fn client_payload(
    envelope: &PushTask,
    plan: &PushPlan,
    shape: ValueShape,
    text: ClientText,
) -> Map<String, Value> {
    let number = |value: u64| match shape {
        ValueShape::Native => Value::from(value),
        ValueShape::Strings => Value::from(value.to_string()),
    };
    let disposition = envelope.disposition;
    let class = envelope.alert_class;
    let alert = match plan {
        PushPlan::Alert(alert) => Some(alert),
        PushPlan::BadgeOnly | PushPlan::Clear | PushPlan::Nothing => None,
    };
    let mut payload = Map::new();
    for (key, value) in [
        ("uid", &envelope.user_id),
        ("app_id", &envelope.app_id),
        ("conversation_id", &envelope.conversation_id),
        ("message_id", &envelope.message_id),
        ("collapse_id", &envelope.collapse_key),
        ("thread_id", &envelope.thread_key),
    ] {
        payload.insert(key.into(), Value::from(value.as_str()));
    }
    payload.insert("seq".into(), number(envelope.conversation_seq));
    payload.insert("disposition".into(), disposition_name(disposition).into());
    payload.insert("alert_class".into(), alert_class_name(class).into());
    payload.insert("count".into(), number(u64::from(envelope.count.max(1))));
    if let Some(badge) = envelope.badge {
        payload.insert("badge".into(), number(u64::from(badge)));
    }
    if let (ClientText::Included(lang), Some(alert)) = (text, alert) {
        let AlertText { title, body } = alert.text(lang);
        payload.insert("title".into(), Value::from(title));
        payload.insert("body".into(), Value::from(body));
    }
    payload.insert(
        "sound".into(),
        number(u64::from(alert.is_some_and(|alert| alert.play_sound))),
    );
    payload.insert(
        "vibrate".into(),
        number(u64::from(alert.is_some_and(|alert| alert.vibrate))),
    );
    let origin = alert.map_or_else(
        || Origin::anonymous(task_chat_kind(envelope)),
        |alert| alert.origin.clone(),
    );
    payload.insert("sender_id".into(), Value::from(origin.sender_id));
    payload.insert("sender_name".into(), Value::from(origin.sender_name));
    payload.insert("kind".into(), Value::from(origin.kind.as_str()));
    let route = alert
        .and_then(|alert| alert.route.as_deref())
        .unwrap_or_default();
    payload.insert("route".into(), Value::from(route));
    payload
}

/// 不展示内容的任务（仅角标、清除）只看任务本身：业务通知与自定义推送是通知，其余按会话判断。
fn task_chat_kind(envelope: &PushTask) -> ChatKind {
    match envelope.payload_kind {
        PushTaskPayloadKind::Notification | PushTaskPayloadKind::Custom => ChatKind::Notice,
        _ => ChatKind::of_conversation(
            ConversationType::Unspecified as i32,
            &envelope.conversation_id,
        ),
    }
}

fn disposition_name(disposition: PushDisposition) -> &'static str {
    match disposition {
        PushDisposition::Unspecified => "unspecified",
        PushDisposition::Loud => "loud",
        PushDisposition::Quiet => "quiet",
        PushDisposition::Clear => "clear",
        PushDisposition::BadgeOnly => "badge_only",
        PushDisposition::RecallReplace => "recall_replace",
        PushDisposition::Digest => "digest",
    }
}

fn alert_class_name(class: AlertClass) -> &'static str {
    match class {
        AlertClass::Unspecified => "unspecified",
        AlertClass::None => "none",
        AlertClass::Silent => "silent",
        AlertClass::Normal => "normal",
        AlertClass::Mention => "mention",
        AlertClass::Urgent => "urgent",
    }
}

/// 把路由给的处置落成厂商无关的投递计划。
///
/// 没有处置、或合并键进不了 HTTP 头部的任务返回终态错误：这类任务重试多少次都不会变好，
/// 该进死信而不是占着重投预算。
pub fn push_plan(envelope: &PushTask) -> Result<PushPlan, FlareError> {
    let Some(disposition) = task_disposition(envelope) else {
        return Err(FlareError::localized(
            ErrorCode::InvalidParameter,
            "offline push task has no disposition",
        ));
    };
    if envelope.collapse_key.len() > COLLAPSE_KEY_MAX_BYTES
        || !envelope.collapse_key.bytes().all(|b| b.is_ascii_graphic())
    {
        return Err(FlareError::localized(
            ErrorCode::InvalidParameter,
            "offline push collapse key rejected",
        ));
    }
    if envelope.is_test() {
        return Ok(test_copy::plan(envelope, disposition));
    }
    Ok(match disposition {
        // 仅角标却没带角标：没有任何可见效果，不值得占一次厂商调用。
        PushDisposition::BadgeOnly if envelope.badge.is_none() => PushPlan::Nothing,
        PushDisposition::BadgeOnly => PushPlan::BadgeOnly,
        PushDisposition::Clear => PushPlan::Clear,
        PushDisposition::RecallReplace => {
            // 被撤回的消息不再满足「可提示」的条件，这里不能套用下面的可提示性检查；
            // 标题沿用原通知的来源，正文换成撤回文案。
            let shown = shown_content(envelope);
            let copy = recall_copy(envelope, &shown);
            PushPlan::Alert(alert(envelope, disposition, copy, &shown))
        }
        // 摘要代表一批会话，文案只由条数与会话数生成，不看载荷里有没有可展示的内容；
        // 载荷能解出消息时，消息自己「不响铃」的设置照样生效。
        PushDisposition::Digest => {
            let shown = shown_content(envelope);
            let copy = digest_copy(envelope);
            PushPlan::Alert(alert(envelope, disposition, copy, &shown))
        }
        // `task_disposition` 已把未指明的处置挡在前面，这里只会是响铃与静默覆盖。
        PushDisposition::Loud | PushDisposition::Quiet | PushDisposition::Unspecified => {
            if mobile_alert_eligible(envelope) {
                let shown = shown_content(envelope);
                let copy = content_copy(envelope, &shown);
                PushPlan::Alert(alert(envelope, disposition, copy, &shown))
            } else {
                PushPlan::Nothing
            }
        }
    })
}

fn alert(
    envelope: &PushTask,
    disposition: PushDisposition,
    copy: AlertCopy,
    shown: &Shown,
) -> PushAlert {
    let loud = matches!(disposition, PushDisposition::Loud | PushDisposition::Digest);
    let urgent = envelope.alert_class == AlertClass::Urgent;
    // 摘要跨会话、不代表某一个发送者；名字只在正文原样带着它时才给，端上替换的就是这一段。
    let origin = if disposition == PushDisposition::Digest {
        Origin::anonymous(shown.chat)
    } else {
        Origin {
            sender_id: shown.sender_id.clone(),
            sender_name: shown
                .sender_name
                .as_deref()
                .filter(|name| copy.body_names(name))
                .unwrap_or_default()
                .to_string(),
            kind: shown.chat,
        }
    };
    let effects = AlertEffects::resolve(
        loud && shown.play_sound,
        &UserPrefs {
            sound: envelope.sound.unwrap_or(true),
            vibration: envelope.vibration.unwrap_or(true),
            ..UserPrefs::default()
        },
    );
    PushAlert {
        copy,
        play_sound: effects.sound,
        vibrate: effects.vibration,
        show_badge: shown.show_badge,
        high_priority: loud,
        interruption: match disposition {
            // 摘要代表一批普通消息，即使其中夹着紧急消息也不升级。
            PushDisposition::Loud if urgent => Interruption::TimeSensitive,
            PushDisposition::Loud | PushDisposition::Digest => Interruption::Active,
            _ => Interruption::Passive,
        },
        origin,
        // 摘要跨会话，没有单一的点击目标。
        route: (disposition != PushDisposition::Digest)
            .then(|| shown.route.clone())
            .flatten(),
    }
}

/// 接收者的预览设置能露出多少。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Preview {
    Full,
    SenderOnly,
    Hidden,
}

/// 未指明按完整处理；不认识的取值按隐藏：宁可少露，不可多露。
fn preview_of(envelope: &PushTask) -> Preview {
    match envelope.preview {
        NotificationPreview::Unspecified | NotificationPreview::Full => Preview::Full,
        NotificationPreview::SenderOnly => Preview::SenderOnly,
        NotificationPreview::Hidden => Preview::Hidden,
    }
}

/// 一条消息或通知的文案，按预览设置露出。
fn content_copy(envelope: &PushTask, shown: &Shown) -> AlertCopy {
    let count = envelope.count;
    if shown.withheld {
        return AlertCopy::generic(shown.kind, count);
    }
    let title = shown
        .title
        .clone()
        .map_or(TitleCopy::Generic, TitleCopy::Text);
    let mention = shown.kind == CopyKind::Message
        && envelope.alert_class == AlertClass::Mention
        && !shown.says_mentioned();
    match preview_of(envelope) {
        Preview::Hidden => AlertCopy::generic(shown.kind, count),
        Preview::SenderOnly => AlertCopy {
            // 「发来一条消息」要接在发送者后面读；没有标题时只能说通用的那句。
            body: match (shown.kind, &shown.title) {
                (CopyKind::Message, Some(_)) => BodyCopy::SentMessage,
                (kind, _) => BodyCopy::Generic(kind),
            },
            title,
            mention,
            sender: None,
            count,
        },
        Preview::Full => AlertCopy {
            title,
            body: shown.body.clone(),
            mention,
            sender: shown.said_by.clone(),
            count,
        },
    }
}

/// 撤回替换：正文换成撤回文案，标题按预览设置与内容可见性取原通知的来源或通用标题。
fn recall_copy(envelope: &PushTask, shown: &Shown) -> AlertCopy {
    let title = match (&shown.title, shown.withheld, preview_of(envelope)) {
        (Some(title), false, Preview::Full | Preview::SenderOnly) => TitleCopy::Text(title.clone()),
        _ => TitleCopy::Generic,
    };
    AlertCopy {
        title,
        body: BodyCopy::Recalled,
        mention: false,
        sender: None,
        count: envelope.count,
    }
}

/// 摘要：通用标题，正文是「N 个会话有 M 条新消息」。条数已经写在正文里，标题不再带。
fn digest_copy(envelope: &PushTask) -> AlertCopy {
    AlertCopy {
        title: TitleCopy::Generic,
        body: BodyCopy::Digest {
            messages: envelope.count,
            conversations: envelope.digest_conversations,
        },
        mention: false,
        sender: None,
        count: 0,
    }
}

/// Defense for queued tasks made before routing policy was corrected. No business event names.
pub fn mobile_alert_eligible(envelope: &PushTask) -> bool {
    match envelope.payload_kind {
        PushTaskPayloadKind::Message => {
            PushMessageRequest::decode(envelope.push_payload.as_slice())
                .ok()
                .is_some_and(|req| req.messages.iter().any(message_has_mobile_alert))
        }
        PushTaskPayloadKind::Event => PushEventRequest::decode(envelope.push_payload.as_slice())
            .ok()
            .is_some_and(|req| req.events.iter().any(event_has_mobile_alert)),
        PushTaskPayloadKind::Notification | PushTaskPayloadKind::Custom => true,
        _ => false,
    }
}

/// 载荷里能拿来展示的内容。文字都已清理截断。
#[derive(Debug, Clone, PartialEq, Eq)]
struct Shown {
    kind: CopyKind,
    title: Option<String>,
    /// 完整预览时的正文：文字、按内容类型的占位，或通用正文。
    body: BodyCopy,
    play_sound: bool,
    show_badge: bool,
    /// 内容不可见、已清除或是 E2EE 占位：不管预览设置，只能用通用文案。
    withheld: bool,
    /// 发送者；通知类内容与系统消息没有。
    sender_id: String,
    /// 消息带的发送者昵称（已清理），用来认出正文里的发送者名字。
    sender_name: Option<String>,
    /// 完整预览时正文前带的发送者：多人会话里业务没给正文、正文由内容渲染时才有。
    said_by: Option<String>,
    chat: ChatKind,
    /// 业务给的点击目标，见 [`clean_route`]。
    route: Option<String>,
}

impl Shown {
    fn generic(kind: CopyKind) -> Self {
        Self {
            kind,
            title: None,
            body: BodyCopy::Generic(kind),
            play_sound: true,
            show_badge: false,
            withheld: false,
            sender_id: String::new(),
            sender_name: None,
            said_by: None,
            chat: match kind {
                CopyKind::Message => ChatKind::Group,
                CopyKind::Notice => ChatKind::Notice,
            },
            route: None,
        }
    }

    /// 读不出消息时的展示：会话类别按任务的会话判断。
    fn generic_in(kind: CopyKind, envelope: &PushTask) -> Self {
        Self {
            chat: match kind {
                CopyKind::Message => task_chat_kind(envelope),
                CopyKind::Notice => ChatKind::Notice,
            },
            ..Self::generic(kind)
        }
    }

    fn says_mentioned(&self) -> bool {
        self.title.as_deref().is_some_and(mentions_already)
            || matches!(&self.body, BodyCopy::Text(text) if mentions_already(text))
    }
}

fn shown_content(envelope: &PushTask) -> Shown {
    match envelope.payload_kind {
        PushTaskPayloadKind::Notification => {
            PushNotificationRequest::decode(envelope.push_payload.as_slice())
                .ok()
                .and_then(|request| request.notification)
                .map(|notice| Shown {
                    title: clean_title(&notice.title),
                    body: clean_body(&notice.body)
                        .map_or(BodyCopy::Generic(CopyKind::Notice), BodyCopy::Text),
                    ..Shown::generic(CopyKind::Notice)
                })
                .unwrap_or_else(|| Shown::generic(CopyKind::Notice))
        }
        PushTaskPayloadKind::Message => {
            PushMessageRequest::decode(envelope.push_payload.as_slice())
                .ok()
                .and_then(|request| request.messages.into_iter().find(message_has_mobile_alert))
                .map(|message| message_shown(&message, envelope))
                .unwrap_or_else(|| Shown::generic_in(CopyKind::Message, envelope))
        }
        PushTaskPayloadKind::Event => PushEventRequest::decode(envelope.push_payload.as_slice())
            .ok()
            .and_then(|request| {
                request
                    .events
                    .into_iter()
                    .filter(event_has_mobile_alert)
                    .find_map(|event| match event.payload {
                        Some(EventPayload::Message(message)) => Some(message),
                        _ => None,
                    })
            })
            .map(|message| message_shown(&message, envelope))
            .unwrap_or_else(|| Shown::generic_in(CopyKind::Message, envelope)),
        // 业务自定义的推送：服务端不知道它说的是什么，只能说「你收到一条通知」。
        PushTaskPayloadKind::Custom => Shown::generic(CopyKind::Notice),
        _ => Shown::generic_in(CopyKind::Message, envelope),
    }
}

fn message_shown(message: &flare_im_core_protocol::common::Message, envelope: &PushTask) -> Shown {
    let content = message.content.as_ref().and_then(|c| c.content.as_ref());
    let kind = match content {
        Some(Content::Notification(_)) => CopyKind::Notice,
        _ => CopyKind::Message,
    };
    let chat = match kind {
        CopyKind::Notice => ChatKind::Notice,
        CopyKind::Message => {
            let conversation_id = if message.conversation_id.trim().is_empty() {
                envelope.conversation_id.as_str()
            } else {
                message.conversation_id.as_str()
            };
            ChatKind::of_conversation(message.conversation_type, conversation_id)
        }
    };
    // 系统消息与通知类内容不代表某个人说的话。
    let personal = kind == CopyKind::Message
        && !matches!(content, Some(Content::System(_)))
        && message.source != MessageSource::System as i32
        && chat != ChatKind::Notice;
    let (sender_id, sender_name) = if personal {
        (
            message.sender_id.trim().to_string(),
            clean_title(&message.sender_name),
        )
    } else {
        (String::new(), None)
    };
    // I4：业务经 offline_push_info 给的文案优先，没给的字段按内容补。它不决定响不响：`sound` 空着
    // 表示按用户设置，各通道一律用系统默认音；响铃只看内容自己的声明（通知类与系统消息的
    // play_sound，系统消息没声明按响铃），其余内容类型同一规则。
    let info = message.offline_push_info.as_ref();
    let (content_title, play_sound, content_badge) = match content {
        Some(Content::Notification(notice)) => (
            clean_title(&notice.title),
            notice.play_sound,
            notice.show_badge,
        ),
        Some(Content::System(system)) => (
            None,
            system.play_sound != Some(false),
            system.show_badge == Some(true),
        ),
        _ => (None, true, false),
    };
    let supplied_body = info.and_then(|info| clean_body(&info.body));
    let rendered = supplied_body.is_none();
    let body = supplied_body.map_or_else(|| content_body(content), BodyCopy::Text);
    let said_by = sender_name.clone().filter(|_| {
        rendered
            && chat == ChatKind::Group
            && matches!(body, BodyCopy::Text(_) | BodyCopy::Placeholder(_))
    });
    Shown {
        kind,
        title: info
            .and_then(|info| clean_title(&info.title))
            .or(content_title),
        body,
        play_sound,
        show_badge: content_badge || info.is_some_and(|info| info.badge),
        withheld: message_requires_generic_push_display(message),
        sender_id,
        sender_name,
        said_by,
        chat,
        route: info.and_then(|info| clean_route(&info.payload)),
    }
}

/// route 原样下发；空白、超长或带控制字符的丢掉（不报错，点开就回到应用首页）。
fn clean_route(raw: &str) -> Option<String> {
    let route = raw.trim();
    (!route.is_empty() && route.len() <= ROUTE_MAX_BYTES && !route.chars().any(char::is_control))
        .then(|| route.to_owned())
}

mod content;
mod test_copy;

#[cfg(test)]
mod tests;
