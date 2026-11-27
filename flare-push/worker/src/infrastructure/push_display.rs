//! 厂商无关的投递计划与通知文案。
//!
//! 把 `PushTaskEnvelope` 解成「标题 + 正文」是所有厂商通道共用的一步。三家对「消息被撤回、
//! 内容不可见、接收者不想露出内容时该显示什么」的判断只在这里做一次，否则会各自漂移 ——
//! 而那正是最容易泄露内容的地方。
//!
//! 路由给每条离线任务定了处置（响铃、静默覆盖、清除、仅角标、撤回替换、摘要）与接收者的预览设置。
//! 「该不该响、该不该发、文案露出多少」在 [`push_plan`] 里判一次；文案用哪种语言要到投递时按
//! 目标绑定登记的语言定（[`PushAlert::text`]）。厂商适配器只负责把结论翻译成各自的字段。
//!
//! 文案的规则：
//! - 发送端的 `offline_push_info` 与从消息里取的文字（文本、富文本的纯文本、系统消息的展示文案、
//!   通知的标题正文）都先经 [`push_text`](crate::infrastructure::push_text) 清理与截断，
//!   清理后为空当作没有；
//! - 没有可用的正文时按内容类型用占位（`[图片]`），没有标题时用通用标题；
//! - 点名到接收者时正文前加点名标记，文案自己已经写了就不重复；
//! - 预览设置：完整（缺省）照常；只显示发送者时保留标题，正文换成「发来一条消息」，点名标记保留；
//!   隐藏时标题正文都换成通用文案。内容不可见、已清除或是 E2EE 占位时不论预览设置一律用通用文案；
//! - 一条通知代表多条未读时标题前带条数；摘要通知的文案只由条数与会话数生成。

use flare_grpc_proto::access_gateway::{
    PushEventRequest, PushMessageRequest, PushNotificationRequest,
};
use flare_im_core_contracts::domain::push_policy::{
    event_has_mobile_alert, message_has_mobile_alert,
};
// 文案模板与引擎共用一份，见 flare-im-notify-rules 的 text 模块。
use flare_im_notify_rules::text::{
    Lang, Phrase, count_prefix, digest_text, mentions_already, phrase,
};
use flare_im_server_runtime::error::{ErrorCode, FlareError};
use flare_proto::PushTaskEnvelope;
use flare_proto::common::event::Payload as EventPayload;
use flare_proto::common::message_content::Content;
use flare_proto::common::{
    AlertClass, ContentVisibility, ConversationType, MessageSource, NotificationPreview,
    PushDisposition, PushTaskPayloadKind,
};
use prost::Message as _;
use serde_json::{Map, Value};

use crate::domain::offline_delivery::task_disposition;
// E2EE 占位符判定与个推实现共用：内容加密时不能把密文当正文推出去。
use crate::infrastructure::getui_push::message_has_e2ee_placeholder;
use crate::infrastructure::push_text::{clean_body, clean_title, fit_body, fit_title};

/// 合并键要进 HTTP 头部（`apns-collapse-id`），APNs 的上限是 64 字节。
const COLLAPSE_KEY_MAX_BYTES: usize = 64;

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
    /// 处置允许响铃，且消息自身的展示设置要求响铃。
    pub play_sound: bool,
    pub show_badge: bool,
    /// 走厂商的高优先级投递（APNs 10、FCM high）；静默覆盖用普通优先级，由系统择机送达。
    pub high_priority: bool,
    pub interruption: Interruption,
    /// 这条通知代表谁发的、哪一类会话：端上键 `sender_id`、`sender_name`、`kind`。
    pub origin: Origin,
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

/// 渲染好的标题与正文，都在 [`push_text`](crate::infrastructure::push_text) 的长度上限内。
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
    /// 标题前带的条数；0 与 1 不带。
    count: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TitleCopy {
    Text(String),
    Generic,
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

    /// 正文是否原样带着这个名字。只有来自发送端的文字可能带：模板文案里没有名字。
    fn body_names(&self, name: &str) -> bool {
        !name.is_empty() && matches!(&self.body, BodyCopy::Text(text) if text.contains(name))
    }

    /// 不露出任何内容的文案：通用标题与通用正文。
    fn generic(kind: CopyKind, count: u32) -> Self {
        Self {
            title: TitleCopy::Generic,
            body: BodyCopy::Generic(kind),
            mention: false,
            count,
        }
    }

    fn render(&self, lang: Lang) -> AlertText {
        let title = match &self.title {
            TitleCopy::Text(text) => text.as_str(),
            TitleCopy::Generic => phrase(lang, Phrase::GenericTitle),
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
/// - `uid`、`tenant_id`：接收者，端上据此丢弃发给别的账号的推送。
/// - `conversation_id`、`message_id`、`seq`：所代表的最新一条消息；补提示读不到消息时
///   `message_id` 为空。
/// - `collapse_id`：信封里的合并键（摘要是路由给的设备级摘要键）。不叫 `collapse_key`：那是
///   FCM 的保留数据键，Android SDK 会把它从应用可见的 data 里剔掉。`thread_id` 是分组键。
/// - `disposition`、`alert_class`：小写蛇形的处置与提示等级。
/// - `count`：这条通知代表的未读条数，至少为 1；`badge` 只在知道角标绝对值时带。
/// - `title`、`body`：服务端渲染好的文案，见 [`ClientText`]。
/// - `sound`：`1` 响铃、`0` 不响。
/// - `sender_id`、`sender_name`、`kind`：见 [`Origin`]；值总是字符串，不知道时为空串
///   （`kind` 总有取值）。
pub fn client_payload(
    envelope: &PushTaskEnvelope,
    plan: &PushPlan,
    shape: ValueShape,
    text: ClientText,
) -> Map<String, Value> {
    let number = |value: u64| match shape {
        ValueShape::Native => Value::from(value),
        ValueShape::Strings => Value::from(value.to_string()),
    };
    let disposition =
        PushDisposition::try_from(envelope.disposition).unwrap_or(PushDisposition::Unspecified);
    let class = AlertClass::try_from(envelope.alert_class).unwrap_or(AlertClass::Unspecified);
    let alert = match plan {
        PushPlan::Alert(alert) => Some(alert),
        PushPlan::BadgeOnly | PushPlan::Clear | PushPlan::Nothing => None,
    };
    let mut payload = Map::new();
    for (key, value) in [
        ("uid", &envelope.user_id),
        ("tenant_id", &envelope.tenant_id),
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
    let origin = alert.map_or_else(
        || Origin::anonymous(task_chat_kind(envelope)),
        |alert| alert.origin.clone(),
    );
    payload.insert("sender_id".into(), Value::from(origin.sender_id));
    payload.insert("sender_name".into(), Value::from(origin.sender_name));
    payload.insert("kind".into(), Value::from(origin.kind.as_str()));
    payload
}

/// 不展示内容的任务（仅角标、清除）只看任务本身：业务通知与自定义推送是通知，其余按会话判断。
fn task_chat_kind(envelope: &PushTaskEnvelope) -> ChatKind {
    match PushTaskPayloadKind::try_from(envelope.payload_kind) {
        Ok(PushTaskPayloadKind::Notification | PushTaskPayloadKind::Custom) => ChatKind::Notice,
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
pub fn push_plan(envelope: &PushTaskEnvelope) -> Result<PushPlan, FlareError> {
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
    envelope: &PushTaskEnvelope,
    disposition: PushDisposition,
    copy: AlertCopy,
    shown: &Shown,
) -> PushAlert {
    let loud = matches!(disposition, PushDisposition::Loud | PushDisposition::Digest);
    let urgent = envelope.alert_class == AlertClass::Urgent as i32;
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
    PushAlert {
        copy,
        play_sound: loud && shown.play_sound,
        show_badge: shown.show_badge,
        high_priority: loud,
        interruption: match disposition {
            // 摘要代表一批普通消息，即使其中夹着紧急消息也不升级。
            PushDisposition::Loud if urgent => Interruption::TimeSensitive,
            PushDisposition::Loud | PushDisposition::Digest => Interruption::Active,
            _ => Interruption::Passive,
        },
        origin,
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
fn preview_of(envelope: &PushTaskEnvelope) -> Preview {
    match NotificationPreview::try_from(envelope.preview) {
        Ok(NotificationPreview::Unspecified | NotificationPreview::Full) => Preview::Full,
        Ok(NotificationPreview::SenderOnly) => Preview::SenderOnly,
        Ok(NotificationPreview::Hidden) | Err(_) => Preview::Hidden,
    }
}

/// 一条消息或通知的文案，按预览设置露出。
fn content_copy(envelope: &PushTaskEnvelope, shown: &Shown) -> AlertCopy {
    let count = envelope.count;
    if shown.withheld {
        return AlertCopy::generic(shown.kind, count);
    }
    let title = shown
        .title
        .clone()
        .map_or(TitleCopy::Generic, TitleCopy::Text);
    let mention = shown.kind == CopyKind::Message
        && envelope.alert_class == AlertClass::Mention as i32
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
            count,
        },
        Preview::Full => AlertCopy {
            title,
            body: shown.body.clone(),
            mention,
            count,
        },
    }
}

/// 撤回替换：正文换成撤回文案，标题按预览设置与内容可见性取原通知的来源或通用标题。
fn recall_copy(envelope: &PushTaskEnvelope, shown: &Shown) -> AlertCopy {
    let title = match (&shown.title, shown.withheld, preview_of(envelope)) {
        (Some(title), false, Preview::Full | Preview::SenderOnly) => TitleCopy::Text(title.clone()),
        _ => TitleCopy::Generic,
    };
    AlertCopy {
        title,
        body: BodyCopy::Recalled,
        mention: false,
        count: envelope.count,
    }
}

/// 摘要：通用标题，正文是「N 个会话有 M 条新消息」。条数已经写在正文里，标题不再带。
fn digest_copy(envelope: &PushTaskEnvelope) -> AlertCopy {
    AlertCopy {
        title: TitleCopy::Generic,
        body: BodyCopy::Digest {
            messages: envelope.count,
            conversations: envelope.digest_conversations,
        },
        mention: false,
        count: 0,
    }
}

/// Defense for queued tasks made before routing policy was corrected. No business event names.
pub fn mobile_alert_eligible(envelope: &PushTaskEnvelope) -> bool {
    match PushTaskPayloadKind::try_from(envelope.payload_kind) {
        Ok(PushTaskPayloadKind::Message) => {
            PushMessageRequest::decode(envelope.push_payload.as_slice())
                .ok()
                .is_some_and(|req| req.messages.iter().any(message_has_mobile_alert))
        }
        Ok(PushTaskPayloadKind::Event) => {
            PushEventRequest::decode(envelope.push_payload.as_slice())
                .ok()
                .is_some_and(|req| req.events.iter().any(event_has_mobile_alert))
        }
        Ok(PushTaskPayloadKind::Notification | PushTaskPayloadKind::Custom) => true,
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
    chat: ChatKind,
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
            chat: match kind {
                CopyKind::Message => ChatKind::Group,
                CopyKind::Notice => ChatKind::Notice,
            },
        }
    }

    /// 读不出消息时的展示：会话类别按任务的会话判断。
    fn generic_in(kind: CopyKind, envelope: &PushTaskEnvelope) -> Self {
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

fn shown_content(envelope: &PushTaskEnvelope) -> Shown {
    match PushTaskPayloadKind::try_from(envelope.payload_kind)
        .unwrap_or(PushTaskPayloadKind::Unspecified)
    {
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

fn message_shown(message: &flare_proto::common::Message, envelope: &PushTaskEnvelope) -> Shown {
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
    // 发送端给了推送文案就用它（IM Server 可以在发送前钩子里盖写）；正文空着时退回消息自己的内容。
    let (title, body, play_sound, show_badge) = if let Some(info) = &message.offline_push_info {
        (
            clean_title(&info.title),
            clean_body(&info.body).map(BodyCopy::Text),
            !info.sound.trim().is_empty(),
            info.badge,
        )
    } else if let Some(Content::Notification(notice)) = content {
        (
            clean_title(&notice.title),
            None,
            notice.play_sound,
            notice.show_badge,
        )
    } else {
        (None, None, true, false)
    };
    Shown {
        kind,
        title,
        body: body.unwrap_or_else(|| content_body(content)),
        play_sound,
        show_badge,
        withheld: message_requires_generic_push_display(message),
        sender_id,
        sender_name,
        chat,
    }
}

/// 消息内容本身能给出的正文：带文字的类型取文字，其余按类型用占位。
fn content_body(content: Option<&Content>) -> BodyCopy {
    let text_or = |raw: &str, placeholder| {
        clean_body(raw).map_or(BodyCopy::Placeholder(placeholder), BodyCopy::Text)
    };
    match content {
        None => BodyCopy::Generic(CopyKind::Message),
        Some(Content::Text(text)) => text_or(&text.text, Phrase::Message),
        Some(Content::RichText(rich)) => text_or(&rich.plain_text, Phrase::RichText),
        // 系统消息的展示文案由服务端渲染。
        Some(Content::System(system)) => text_or(&system.body, Phrase::Message),
        Some(Content::Notification(notice)) => {
            clean_body(&notice.body).map_or(BodyCopy::Generic(CopyKind::Notice), BodyCopy::Text)
        }
        Some(Content::Image(_) | Content::ImageGroup(_)) => BodyCopy::Placeholder(Phrase::Image),
        Some(Content::Video(_)) => BodyCopy::Placeholder(Phrase::Video),
        Some(Content::Audio(_)) => BodyCopy::Placeholder(Phrase::Voice),
        Some(Content::File(_)) => BodyCopy::Placeholder(Phrase::File),
        Some(Content::Location(_)) => BodyCopy::Placeholder(Phrase::Location),
        Some(Content::Card(_)) => BodyCopy::Placeholder(Phrase::Contact),
        Some(Content::LinkCard(_)) => BodyCopy::Placeholder(Phrase::Link),
        Some(Content::Sticker(_)) => BodyCopy::Placeholder(Phrase::Sticker),
        Some(Content::Emoji(_)) => BodyCopy::Placeholder(Phrase::Emoji),
        // 引用回复说的是回复本身；协议禁止引用里再套引用，这里也只看一层。
        Some(Content::Quote(quote)) => {
            match quote
                .current_content
                .as_ref()
                .and_then(|c| c.content.as_ref())
            {
                None | Some(Content::Quote(_)) => BodyCopy::Placeholder(Phrase::Message),
                current => content_body(current),
            }
        }
        Some(_) => BodyCopy::Placeholder(Phrase::Message),
    }
}

fn message_requires_generic_push_display(message: &flare_proto::common::Message) -> bool {
    let content_hidden = message
        .retention_state
        .as_ref()
        .and_then(|state| ContentVisibility::try_from(state.content_visibility).ok())
        .is_some_and(|visibility| {
            matches!(
                visibility,
                ContentVisibility::Hidden | ContentVisibility::Redacted | ContentVisibility::Purged
            )
        });
    content_hidden || message_has_e2ee_placeholder(message)
}

#[cfg(test)]
mod tests;
