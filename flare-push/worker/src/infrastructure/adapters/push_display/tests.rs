use super::*;
use flare_im_core_contracts::domain::push_task::{
    AlertClass, NotificationPreview, PushDisposition, PushTask, PushTaskPayloadKind,
};
use flare_im_core_protocol::common::{
    ContentVisibility, Event, ImageContent, Message, MessageContent, MessageRetentionState,
    NotificationContent, OfflinePushInfo, PlaceholderContent, QuoteContent, RichTextContent,
    TextContent,
};

fn event_task(message: Message) -> PushTask {
    let req = PushEventRequest {
        events: vec![Event {
            r#type: flare_im_core_protocol::common::EventType::EventMessage as i32,
            payload: Some(EventPayload::Message(message)),
            ..Default::default()
        }],
        ..Default::default()
    };
    PushTask {
        payload_kind: PushTaskPayloadKind::Event,
        push_payload: req.encode_to_vec(),
        disposition: PushDisposition::Loud,
        ..Default::default()
    }
}

fn message_with_push_info(title: &str, body: &str) -> Message {
    Message {
        offline_push_info: Some(OfflinePushInfo {
            title: title.to_string(),
            body: body.to_string(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn message_with_content(content: Content) -> Message {
    Message {
        content: Some(MessageContent {
            content: Some(content),
        }),
        ..Default::default()
    }
}

fn with_disposition(mut task: PushTask, disposition: PushDisposition) -> PushTask {
    task.disposition = disposition;
    task
}

fn with_preview(mut task: PushTask, preview: NotificationPreview) -> PushTask {
    task.preview = preview;
    task
}

/// 事件里只有一个空事件：没有任何可展示的内容。
fn bare_event_task(disposition: PushDisposition) -> PushTask {
    let req = PushEventRequest {
        events: vec![Event::default()],
        ..Default::default()
    };
    PushTask {
        payload_kind: PushTaskPayloadKind::Event,
        push_payload: req.encode_to_vec(),
        disposition,
        ..Default::default()
    }
}

fn alert_of(task: &PushTask) -> PushAlert {
    match push_plan(task).expect("plan") {
        PushPlan::Alert(alert) => alert,
        other => panic!("expected an alert, got {other:?}"),
    }
}

/// 中文渲染的 (标题, 正文)。
fn zh(task: &PushTask) -> (String, String) {
    let text = alert_of(task).text(Lang::Zh);
    (text.title, text.body)
}

/// 英文渲染的 (标题, 正文)。
fn en(task: &PushTask) -> (String, String) {
    let text = alert_of(task).text(Lang::En);
    (text.title, text.body)
}

fn pair(title: &str, body: &str) -> (String, String) {
    (title.to_string(), body.to_string())
}

/// 群消息走内联事件，事件里带着整条消息——离线推送该显示真实文案，
/// 而不是每条都「你收到一条新消息」。
#[test]
fn inline_event_renders_the_message_push_info() {
    let task = event_task(message_with_push_info("项目群", "小明: 今天几点开会"));
    assert_eq!(zh(&task), pair("项目群", "小明: 今天几点开会"));
    // 用户给的文字不翻译，只有模板随语言变。
    assert_eq!(en(&task), pair("项目群", "小明: 今天几点开会"));
    // I4：推送文案只管文字；`sound` 空着表示按用户设置，照样响铃。
    assert!(alert_of(&task).play_sound);
}

/// 发送端的文字进通知之前要清理：控制字符与双向覆盖字符去掉、空白收拢、超长截断。
#[test]
fn push_info_is_sanitized_and_truncated() {
    let task = event_task(message_with_push_info(
        &format!("项目群\u{202E}\n{}", "长".repeat(100)),
        &format!("小明:\r\n今天\u{0}几点开会{}", "啊".repeat(300)),
    ));
    let (title, body) = zh(&task);
    assert!(title.starts_with("项目群 长"), "{title}");
    assert!(!title.contains('\u{202E}') && !title.contains('\n'));
    assert_eq!(title.chars().count(), 64);
    assert!(title.ends_with('…'));
    assert!(body.starts_with("小明: 今天几点开会啊"), "{body}");
    assert_eq!(body.chars().count(), 180);
    assert!(body.ends_with('…'));

    // 清理后为空的标题与正文当作没有。
    let blank = event_task(message_with_push_info("\u{200B} \u{202E}", "\n\t"));
    assert_eq!(zh(&blank), pair("新消息", "你收到一条新消息"));
    assert_eq!(en(&blank), pair("New message", "You have a new message"));
}

/// 没有推送文案时正文取消息自己的内容：文字取文字，其余按类型占位，两种语言各一套。
#[test]
fn content_without_push_info_renders_text_or_a_typed_placeholder() {
    use flare_im_core_protocol::common::{
        AudioContent, CardContent, EmojiContent, FileContent, ForwardContent, ImageGroupContent,
        LinkCardContent, LocationContent, StickerContent, SystemContent, VideoContent,
    };
    let text = |text: &str| {
        Content::Text(TextContent {
            text: text.into(),
            ..Default::default()
        })
    };
    let rich = |plain: &str| {
        Content::RichText(RichTextContent {
            plain_text: plain.into(),
            ..Default::default()
        })
    };
    let quote = |current: Content| {
        Content::Quote(Box::new(QuoteContent {
            current_content: Some(Box::new(MessageContent {
                content: Some(current),
            })),
            ..Default::default()
        }))
    };
    for (content, zh_body, en_body) in [
        (text("明天见"), "明天见", "明天见"),
        (text(" \n "), "[消息]", "[Message]"),
        (rich("周报已发出"), "周报已发出", "周报已发出"),
        (rich(""), "[富文本]", "[Rich text]"),
        (Content::Image(ImageContent::default()), "[图片]", "[Image]"),
        (
            Content::ImageGroup(ImageGroupContent::default()),
            "[图片]",
            "[Image]",
        ),
        (Content::Video(VideoContent::default()), "[视频]", "[Video]"),
        (Content::Audio(AudioContent::default()), "[语音]", "[Voice]"),
        (Content::File(FileContent::default()), "[文件]", "[File]"),
        (
            Content::Location(LocationContent::default()),
            "[位置]",
            "[Location]",
        ),
        (Content::Card(CardContent::default()), "[名片]", "[Contact]"),
        (
            Content::LinkCard(LinkCardContent::default()),
            "[链接]",
            "[Link]",
        ),
        (
            Content::Sticker(StickerContent::default()),
            "[贴纸]",
            "[Sticker]",
        ),
        (Content::Emoji(EmojiContent::default()), "[表情]", "[Emoji]"),
        (
            Content::Forward(ForwardContent::default()),
            "[消息]",
            "[Message]",
        ),
        (
            Content::System(SystemContent {
                body: "小明加入了群聊".into(),
                ..Default::default()
            }),
            "小明加入了群聊",
            "小明加入了群聊",
        ),
        (quote(text("收到")), "收到", "收到"),
        (
            quote(Content::Image(ImageContent::default())),
            "[图片]",
            "[Image]",
        ),
        (quote(quote(text("套娃"))), "[消息]", "[Message]"),
    ] {
        let task = event_task(message_with_content(content.clone()));
        assert_eq!(zh(&task), pair("新消息", zh_body), "{content:?}");
        assert_eq!(en(&task), pair("New message", en_body), "{content:?}");
    }

    // 推送文案只给了标题时，正文同样退回内容。
    let mut message = message_with_content(Content::Image(ImageContent::default()));
    message.offline_push_info = Some(OfflinePushInfo {
        title: "小明".into(),
        ..Default::default()
    });
    assert_eq!(zh(&event_task(message)), pair("小明", "[图片]"));

    // 消息里什么都没有：通用文案。
    assert_eq!(
        zh(&event_task(Message::default())),
        pair("新消息", "你收到一条新消息")
    );
}

/// 内容不可见（撤回/清除）时必须退回通用文案：推送是内容最容易漏出去的地方。
#[test]
fn hidden_content_falls_back_to_generic_display() {
    let mut message = message_with_push_info("项目群", "不该出现的正文");
    message.retention_state = Some(MessageRetentionState {
        content_visibility: ContentVisibility::Hidden as i32,
        ..Default::default()
    });
    let task = event_task(message);
    assert_eq!(zh(&task), pair("新消息", "你收到一条新消息"));
    assert_eq!(en(&task), pair("New message", "You have a new message"));
}

/// 内容不可见、E2EE 占位的通用文案不受预览设置影响：设成完整预览也不露。
#[test]
fn withheld_content_stays_generic_under_every_preview() {
    let mut purged = message_with_push_info("项目群", "清除了的正文");
    purged.retention_state = Some(MessageRetentionState {
        content_visibility: ContentVisibility::Purged as i32,
        ..Default::default()
    });
    let mut e2ee = message_with_content(Content::Placeholder(PlaceholderContent {
        reason: "e2e_ciphertext".into(),
        payload: vec![1, 2, 3],
        fallback_text: "[加密消息]".into(),
        ..Default::default()
    }));
    e2ee.offline_push_info = Some(OfflinePushInfo {
        title: "密聊".into(),
        body: "密文旁边的明文".into(),
        ..Default::default()
    });
    for message in [purged, e2ee] {
        for preview in [
            NotificationPreview::Unspecified,
            NotificationPreview::Full,
            NotificationPreview::SenderOnly,
            NotificationPreview::Hidden,
        ] {
            let mut task = with_preview(event_task(message.clone()), preview);
            task.alert_class = AlertClass::Mention;
            assert_eq!(zh(&task), pair("新消息", "你收到一条新消息"), "{preview:?}");
        }
    }
}

/// 预览设置决定露出多少：完整照常；只显示发送者保留标题、正文换成「发来一条消息」；
/// 隐藏时标题正文都是通用文案。不认识的取值按隐藏处理。
#[test]
fn preview_setting_decides_how_much_is_shown() {
    let message = message_with_push_info("小明", "今晚的方案我改好了");
    for (preview, zh_text, en_text) in [
        (
            NotificationPreview::Unspecified,
            pair("小明", "今晚的方案我改好了"),
            pair("小明", "今晚的方案我改好了"),
        ),
        (
            NotificationPreview::Full,
            pair("小明", "今晚的方案我改好了"),
            pair("小明", "今晚的方案我改好了"),
        ),
        (
            NotificationPreview::SenderOnly,
            pair("小明", "发来一条消息"),
            pair("小明", "sent you a message"),
        ),
        (
            NotificationPreview::Hidden,
            pair("新消息", "你收到一条新消息"),
            pair("New message", "You have a new message"),
        ),
    ] {
        let task = with_preview(event_task(message.clone()), preview);
        assert_eq!(zh(&task), zh_text, "{preview:?}");
        assert_eq!(en(&task), en_text, "{preview:?}");
    }

    // 只显示发送者却没有标题：「发来一条消息」没有主语，说通用的那句。
    let untitled = with_preview(
        event_task(message_with_content(Content::Text(TextContent {
            text: "内容".into(),
            ..Default::default()
        }))),
        NotificationPreview::SenderOnly,
    );
    assert_eq!(zh(&untitled), pair("新消息", "你收到一条新消息"));

    // 条数前缀在各种预览下都在：它不泄露内容。
    let mut counted = with_preview(event_task(message), NotificationPreview::Hidden);
    counted.count = 3;
    assert_eq!(zh(&counted), pair("[3条] 新消息", "你收到一条新消息"));
    assert_eq!(
        en(&counted),
        pair("[3 messages] New message", "You have a new message")
    );
}

/// 点名到接收者时正文前加标记；只显示发送者时保留，隐藏时不加；文案自己写了就不重复。
#[test]
fn mention_marker_is_prepended_once() {
    let mut task = event_task(message_with_push_info("项目群", "小明: @你 看下这个"));
    task.alert_class = AlertClass::Mention;
    assert_eq!(zh(&task), pair("项目群", "[有人@你] 小明: @你 看下这个"));
    assert_eq!(
        en(&task),
        pair("项目群", "[Mentioned you] 小明: @你 看下这个")
    );

    let sender_only = with_preview(task.clone(), NotificationPreview::SenderOnly);
    assert_eq!(zh(&sender_only), pair("项目群", "[有人@你] 发来一条消息"));
    assert_eq!(
        en(&sender_only),
        pair("项目群", "[Mentioned you] sent you a message")
    );
    let hidden = with_preview(task.clone(), NotificationPreview::Hidden);
    assert_eq!(zh(&hidden), pair("新消息", "你收到一条新消息"));

    // IM Server 盖写的文案已经带了标记。
    for already in ["[有人@你] 小明: 看下这个", "[Mentioned you] Alice: look"] {
        let mut said = event_task(message_with_push_info("项目群", already));
        said.alert_class = AlertClass::Mention;
        assert_eq!(zh(&said), pair("项目群", already));
    }

    // 占位与通用正文前同样加标记；不是点名的等级不加。
    let mut image = event_task(message_with_content(
        Content::Image(ImageContent::default()),
    ));
    image.alert_class = AlertClass::Mention;
    assert_eq!(en(&image), pair("New message", "[Mentioned you] [Image]"));
    image.alert_class = AlertClass::Urgent;
    assert_eq!(en(&image), pair("New message", "[Image]"));

    // 正文被截到上限时标记仍在开头，总长仍在上限内。
    let mut long = event_task(message_with_push_info("项目群", &"长".repeat(400)));
    long.alert_class = AlertClass::Mention;
    let (_, body) = zh(&long);
    assert!(body.starts_with("[有人@你] 长"));
    assert_eq!(body.chars().count(), 180);
}

/// 通知类内容：只显示发送者与隐藏时说「你收到一条通知」，不加点名标记。
#[test]
fn notices_use_the_notice_wording() {
    let notice = message_with_content(Content::Notification(NotificationContent {
        title: "好友申请".into(),
        body: "小明请求添加你为好友".into(),
        play_sound: true,
        ..Default::default()
    }));
    let mut task = event_task(notice);
    task.alert_class = AlertClass::Mention;
    assert_eq!(zh(&task), pair("好友申请", "小明请求添加你为好友"));
    let sender_only = with_preview(task.clone(), NotificationPreview::SenderOnly);
    assert_eq!(zh(&sender_only), pair("好友申请", "你收到一条通知"));
    assert_eq!(
        en(&sender_only),
        pair("好友申请", "You have a new notification")
    );
    let hidden = with_preview(task, NotificationPreview::Hidden);
    assert_eq!(
        en(&hidden),
        pair("New message", "You have a new notification")
    );

    // 推送请求里的通知与业务自定义推送。
    let request = PushNotificationRequest {
        notification: Some(Default::default()),
        ..Default::default()
    };
    let notification_task = PushTask {
        payload_kind: PushTaskPayloadKind::Notification,
        push_payload: request.encode_to_vec(),
        disposition: PushDisposition::Loud,
        ..Default::default()
    };
    assert_eq!(zh(&notification_task), pair("新消息", "你收到一条通知"));
    let custom = PushTask {
        payload_kind: PushTaskPayloadKind::Custom,
        disposition: PushDisposition::Loud,
        ..Default::default()
    };
    assert_eq!(
        en(&custom),
        pair("New message", "You have a new notification")
    );
}

#[test]
fn fact_only_notification_does_not_alert_or_mutate_its_client_carrier() {
    let mut task = event_task(message_with_content(Content::Notification(
        NotificationContent::default(),
    )));
    let original = task.push_payload.clone();
    assert!(!mobile_alert_eligible(&task));
    assert_eq!(task.push_payload, original);
    task.push_payload =
        event_task(message_with_push_info("Visible", "Optional notification")).push_payload;
    assert!(mobile_alert_eligible(&task));
}

/// 事件里没有消息（纯 ping）时不该崩，也不该显示空白。
#[test]
fn ping_without_message_uses_generic_display() {
    let task = bare_event_task(PushDisposition::Loud);
    let shown = shown_content(&task);
    assert_eq!(shown, Shown::generic_in(CopyKind::Message, &task));
    // 没有会话可判断时不当成某个人的聊天。
    assert_eq!(shown.chat, ChatKind::Notice);
}

/// I5：业务给的点击目标原样下发（键 `route`），撤回替换沿用；摘要没有单一目标；坏值丢掉不报错。
#[test]
fn the_tap_route_rides_along_untouched() {
    let routed = |route: &str| {
        let mut message = message_with_push_info("", "");
        if let Some(info) = message.offline_push_info.as_mut() {
            info.payload = route.into();
        }
        event_task(message)
    };
    let payload_of = |task: &PushTask| {
        client_payload(
            task,
            &push_plan(task).unwrap(),
            ValueShape::Strings,
            ClientText::Omitted,
        )
    };
    let route = "acme:approvals?groupId=g%201";
    let task = routed(route);
    assert_eq!(payload_of(&task)["route"], route);
    let recall = with_disposition(task.clone(), PushDisposition::RecallReplace);
    assert_eq!(payload_of(&recall)["route"], route);
    let mut digest = with_disposition(task, PushDisposition::Digest);
    digest.collapse_key = "d:device-digest".into();
    assert_eq!(payload_of(&digest)["route"], "");
    for bad in ["  ", "im:x\u{0}", &"a".repeat(513)] {
        assert_eq!(payload_of(&routed(bad))["route"], "", "{bad:?}");
    }
    assert_eq!(
        payload_of(&routed(&"a".repeat(512)))["route"],
        "a".repeat(512)
    );
    // 没给 route 的任务也带这个键（空串），端上不用区分有没有。
    assert_eq!(
        payload_of(&bare_event_task(PushDisposition::Loud))["route"],
        ""
    );
}

/// 响铃与摘要走高优先级并响铃；静默覆盖与撤回替换是对已有通知的修正，永远不再打扰一次。
#[test]
fn disposition_decides_sound_priority_and_interruption() {
    let mut message = message_with_push_info("项目群", "小明: 今天几点开会");
    if let Some(info) = message.offline_push_info.as_mut() {
        info.sound = "default".into();
    }
    for (sound, vibration) in [(true, true), (true, false), (false, true), (false, false)] {
        let mut task = event_task(message.clone());
        task.sound = Some(sound);
        task.vibration = Some(vibration);
        for disposition in [
            PushDisposition::Loud,
            PushDisposition::Digest,
            PushDisposition::Quiet,
            PushDisposition::RecallReplace,
        ] {
            task.disposition = disposition;
            let plan = push_plan(&task).unwrap();
            let payload = client_payload(
                &task,
                &plan,
                ValueShape::Strings,
                ClientText::Included(Lang::Zh),
            );
            let loud = matches!(disposition, PushDisposition::Loud | PushDisposition::Digest);
            assert_eq!(payload["sound"], if loud && sound { "1" } else { "0" });
            assert_eq!(
                payload["vibrate"],
                if loud && vibration { "1" } else { "0" }
            );
        }
    }
    for (disposition, sound, high_priority, interruption) in [
        (PushDisposition::Loud, true, true, Interruption::Active),
        (PushDisposition::Digest, true, true, Interruption::Active),
        (PushDisposition::Quiet, false, false, Interruption::Passive),
        (
            PushDisposition::RecallReplace,
            false,
            false,
            Interruption::Passive,
        ),
    ] {
        let alert = alert_of(&with_disposition(event_task(message.clone()), disposition));
        assert_eq!(
            (alert.play_sound, alert.high_priority, alert.interruption),
            (sound, high_priority, interruption),
            "{disposition:?}"
        );
    }
}

/// 处置只能收紧响铃，不能放宽：消息自己声明不响的，响铃处置也不硬塞铃声；推送文案也不能把它变响。
#[test]
fn a_loud_task_still_honours_the_message_sound_setting() {
    let mut message = message_with_content(Content::Notification(NotificationContent {
        title: "审批".into(),
        body: "你有一条待审批".into(),
        show_badge: true,
        play_sound: false,
        ..Default::default()
    }));
    message.offline_push_info = Some(OfflinePushInfo {
        title: "审批中心".into(),
        sound: "default".into(),
        ..Default::default()
    });
    let task = event_task(message);
    let alert = alert_of(&task);
    assert!(!alert.play_sound);
    assert!(!alert.vibrate);
    assert!(alert.high_priority);
    assert_eq!(alert.interruption, Interruption::Active);
    // 业务给了标题、没给正文：标题用它的，正文按内容补。
    assert_eq!(zh(&task), pair("审批中心", "你有一条待审批"));
}

#[test]
fn only_an_urgent_loud_task_is_time_sensitive() {
    let mut task = event_task(message_with_push_info("值班群", "线上告警"));
    task.alert_class = AlertClass::Urgent;
    assert_eq!(alert_of(&task).interruption, Interruption::TimeSensitive);
    task.alert_class = AlertClass::Mention;
    assert_eq!(alert_of(&task).interruption, Interruption::Active);
    task.alert_class = AlertClass::Urgent;
    for (disposition, interruption) in [
        (PushDisposition::Digest, Interruption::Active),
        (PushDisposition::Quiet, Interruption::Passive),
        (PushDisposition::RecallReplace, Interruption::Passive),
    ] {
        task.disposition = disposition;
        assert_eq!(
            alert_of(&task).interruption,
            interruption,
            "{disposition:?}"
        );
    }
}

/// 撤回替换要把通知栏里那条正文盖掉。撤回之后消息本身不再可提示，
/// 计划不能因此变成「什么都不做」，否则旧正文一直留在通知栏里。
#[test]
fn recall_replacement_keeps_the_title_and_replaces_the_body() {
    let task = with_disposition(
        event_task(message_with_push_info("项目群", "小明: 发错了的内容")),
        PushDisposition::RecallReplace,
    );
    assert_eq!(zh(&task), pair("项目群", "撤回了一条消息"));
    assert_eq!(en(&task), pair("项目群", "Message recalled"));
    // 只显示发送者时标题照旧；隐藏时标题也换成通用的。
    let sender_only = with_preview(task.clone(), NotificationPreview::SenderOnly);
    assert_eq!(zh(&sender_only), pair("项目群", "撤回了一条消息"));
    let hidden = with_preview(task.clone(), NotificationPreview::Hidden);
    assert_eq!(zh(&hidden), pair("新消息", "撤回了一条消息"));
    // 点名的消息被撤回：正文只是撤回文案，不带标记。
    let mut mention = task;
    mention.alert_class = AlertClass::Mention;
    assert_eq!(zh(&mention), pair("项目群", "撤回了一条消息"));

    let bare = bare_event_task(PushDisposition::RecallReplace);
    assert!(!mobile_alert_eligible(&bare));
    let alert = alert_of(&bare);
    assert_eq!(
        alert.text(Lang::Zh),
        AlertText {
            title: "新消息".into(),
            body: "撤回了一条消息".into()
        }
    );
    assert!(!alert.play_sound);

    // 已清除的内容被撤回：标题也不露。
    let mut purged = message_with_push_info("项目群", "清除了的正文");
    purged.retention_state = Some(MessageRetentionState {
        content_visibility: ContentVisibility::Purged as i32,
        ..Default::default()
    });
    let recalled = with_disposition(event_task(purged), PushDisposition::RecallReplace);
    assert_eq!(zh(&recalled), pair("新消息", "撤回了一条消息"));
}

#[test]
fn title_carries_the_unread_count_capped_at_99() {
    let mut task = with_disposition(
        event_task(message_with_push_info("项目群", "小明: 今天几点开会")),
        PushDisposition::Quiet,
    );
    for (count, zh_title, en_title) in [
        (0, "项目群", "项目群"),
        (1, "项目群", "项目群"),
        (2, "[2条] 项目群", "[2 messages] 项目群"),
        (99, "[99条] 项目群", "[99 messages] 项目群"),
        (100, "[99+条] 项目群", "[99+ messages] 项目群"),
        (u32::MAX, "[99+条] 项目群", "[99+ messages] 项目群"),
    ] {
        task.count = count;
        assert_eq!(zh(&task).0, zh_title);
        assert_eq!(en(&task).0, en_title);
    }
    // 前缀算在标题的上限里。
    task.count = 5;
    task.push_payload = event_task(message_with_push_info(&"长".repeat(100), "正文")).push_payload;
    let (title, _) = zh(&task);
    assert!(title.starts_with("[5条] 长"));
    assert_eq!(title.chars().count(), 64);
}

/// 摘要的文案只由条数与会话数生成：载荷为空也照常展示，标题不再带条数，合并键原样取自任务。
#[test]
fn digest_is_rendered_from_counts_alone() {
    let mut digest = PushTask {
        disposition: PushDisposition::Digest,
        collapse_key: "d:device-digest".into(),
        thread_key: "d:device-digest".into(),
        count: 42,
        digest_conversations: 7,
        ..Default::default()
    };
    assert!(!mobile_alert_eligible(&digest));
    assert_eq!(zh(&digest), pair("新消息", "7 个会话有 42 条新消息"));
    assert_eq!(
        en(&digest),
        pair("New message", "42 new messages in 7 chats")
    );
    let alert = alert_of(&digest);
    assert!(alert.play_sound && alert.high_priority);
    let payload = client_payload(
        &digest,
        &PushPlan::Alert(alert),
        ValueShape::Strings,
        ClientText::Included(Lang::En),
    );
    assert_eq!(payload["collapse_id"], "d:device-digest");
    assert_eq!(payload["disposition"], "digest");
    assert_eq!(payload["count"], "42");
    assert_eq!(payload["body"], "42 new messages in 7 chats");

    // 预览设置与点名都不改摘要；会话数缺省时只说条数。
    digest.preview = NotificationPreview::Hidden;
    digest.alert_class = AlertClass::Mention;
    digest.digest_conversations = 0;
    assert_eq!(zh(&digest), pair("新消息", "42 条新消息"));

    // 载荷里的消息自己不响铃时摘要也不响。
    let mut quiet = with_disposition(
        event_task(message_with_content(Content::Notification(
            NotificationContent {
                body: "正文".into(),
                show_badge: true,
                ..Default::default()
            },
        ))),
        PushDisposition::Digest,
    );
    quiet.count = 3;
    quiet.digest_conversations = 2;
    assert!(!alert_of(&quiet).play_sound);
    assert_eq!(zh(&quiet), pair("新消息", "2 个会话有 3 条新消息"));
}

/// 仅角标与清除不展示任何内容，不能要求载荷可渲染。
#[test]
fn badge_and_clear_plans_do_not_depend_on_the_payload() {
    let mut task = PushTask {
        disposition: PushDisposition::BadgeOnly,
        ..Default::default()
    };
    assert_eq!(push_plan(&task).unwrap(), PushPlan::Nothing);
    task.badge = Some(0);
    assert_eq!(push_plan(&task).unwrap(), PushPlan::BadgeOnly);
    task.disposition = PushDisposition::Clear;
    assert_eq!(push_plan(&task).unwrap(), PushPlan::Clear);
    task.badge = None;
    assert_eq!(push_plan(&task).unwrap(), PushPlan::Clear);
}

#[test]
fn a_task_without_displayable_content_plans_nothing() {
    for disposition in [PushDisposition::Loud, PushDisposition::Quiet] {
        assert_eq!(
            push_plan(&bare_event_task(disposition)).unwrap(),
            PushPlan::Nothing,
            "{disposition:?}"
        );
    }
}

/// 这两类任务重试多少次都不会变好，必须是终态错误才会进死信。
#[test]
fn a_missing_disposition_or_unusable_collapse_key_is_terminal() {
    let unspecified = with_disposition(
        event_task(message_with_push_info("项目群", "正文")),
        PushDisposition::Unspecified,
    );
    assert!(!push_plan(&unspecified).unwrap_err().is_retryable());

    let mut task = with_disposition(unspecified, PushDisposition::Loud);
    task.collapse_key = "c:0123456789abcdef0123456789abcdef".into();
    assert!(push_plan(&task).is_ok());
    for collapse_key in [
        format!("c:{}", "a".repeat(63)),
        "会话".to_string(),
        "a b".to_string(),
        "a\nb".to_string(),
    ] {
        task.collapse_key = collapse_key;
        assert!(!push_plan(&task).unwrap_err().is_retryable());
    }
}

mod payload;

/// r18（X1）：普通聊天推送的标题是发送者或会话，不是通用的「新消息」。业务把标题填进
/// `offline_push_info`、`sound` 留空；按 I4，空 `sound` 表示「按用户设置」，消息照样响铃。
#[test]
fn a_chat_push_titled_by_its_sender_still_rings() {
    let mut message = message_with_content(Content::Text(TextContent {
        text: "明天见".into(),
        ..Default::default()
    }));
    message.sender_id = "u-1".into();
    message.sender_name = "小明".into();
    message.offline_push_info = Some(OfflinePushInfo {
        title: "小明".into(),
        ..Default::default()
    });
    let task = event_task(message);
    let (title, body) = zh(&task);
    assert_ne!(
        title, "新消息",
        "X1: the chat push fell back to the generic title"
    );
    assert_eq!((title.as_str(), body.as_str()), ("小明", "明天见"));
    assert!(
        alert_of(&task).play_sound,
        "X1: a push title supplied by the business muted the alert; an empty sound must mean the user's setting"
    );
}

/// 群聊里业务只给标题（群名）：正文由 Core 按内容与绑定语言渲染，前面带发送者；名字原样在正文里，
/// 端上可以换成本地显示名。业务自己给了正文就不再加；预览设置照样盖过业务文案。
#[test]
fn a_group_push_titled_by_its_conversation_names_the_sender_in_the_body() {
    let group = |content: Content, info: OfflinePushInfo| Message {
        sender_id: "u-2".into(),
        sender_name: "小明".into(),
        conversation_type: flare_im_core_protocol::common::ConversationType::Group as i32,
        offline_push_info: Some(info),
        ..message_with_content(content)
    };
    let titled = |title: &str| OfflinePushInfo {
        title: title.into(),
        ..Default::default()
    };
    let text = Content::Text(TextContent {
        text: "明天见".into(),
        ..Default::default()
    });

    let task = event_task(group(text.clone(), titled("项目群")));
    assert_eq!(zh(&task), pair("项目群", "小明: 明天见"));
    assert!(alert_of(&task).play_sound);
    assert_eq!(alert_of(&task).origin.sender_name, "小明");
    let image = event_task(group(
        Content::Image(ImageContent::default()),
        titled("项目群"),
    ));
    assert_eq!(zh(&image), pair("项目群", "小明: [图片]"));
    assert_eq!(en(&image), pair("项目群", "小明: [Image]"));
    let mut mention = task.clone();
    mention.alert_class = AlertClass::Mention;
    assert_eq!(zh(&mention), pair("项目群", "[有人@你] 小明: 明天见"));

    // 业务给了正文：原样用，不再加发送者。
    let supplied = event_task(group(
        text.clone(),
        OfflinePushInfo {
            body: "有新消息".into(),
            ..titled("项目群")
        },
    ));
    assert_eq!(zh(&supplied), pair("项目群", "有新消息"));
    assert_eq!(alert_of(&supplied).origin.sender_name, "");

    // 预览设置盖过业务文案。
    let sender_only = with_preview(task.clone(), NotificationPreview::SenderOnly);
    assert_eq!(zh(&sender_only), pair("项目群", "发来一条消息"));
    assert_eq!(alert_of(&sender_only).origin.sender_name, "");
    let hidden = with_preview(task, NotificationPreview::Hidden);
    assert_eq!(zh(&hidden), pair("新消息", "你收到一条新消息"));

    // 单聊的标题已经是发送者，正文不再重复。
    let direct = event_task(Message {
        conversation_type: flare_im_core_protocol::common::ConversationType::Single as i32,
        ..group(text, titled("小明"))
    });
    assert_eq!(zh(&direct), pair("小明", "明天见"));
}
