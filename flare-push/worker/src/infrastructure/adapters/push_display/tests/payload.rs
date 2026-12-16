use super::*;

/// 三家共用的那套键：蛇形命名、小写取值、条数至少为 1；值的形态按通道选数字或字符串，
/// 文案按给定的语言渲染。
#[test]
fn client_payload_carries_the_shared_keys_in_either_shape() {
    let mut task = PushTask {
        user_id: "u1".into(),
        app_id: "t1".into(),
        conversation_id: "c1".into(),
        message_id: "m1".into(),
        collapse_key: "c:abc".into(),
        thread_key: "c:abc".into(),
        conversation_seq: 42,
        disposition: PushDisposition::BadgeOnly,
        alert_class: AlertClass::Mention,
        badge: Some(5),
        ..Default::default()
    };
    let plan = push_plan(&task).unwrap();
    assert_eq!(
        Value::Object(client_payload(
            &task,
            &plan,
            ValueShape::Native,
            ClientText::Included(Lang::Zh)
        )),
        serde_json::json!({
            "uid": "u1",
            "app_id": "t1",
            "conversation_id": "c1",
            "message_id": "m1",
            "seq": 42,
            "collapse_id": "c:abc",
            "thread_id": "c:abc",
            "disposition": "badge_only",
            "alert_class": "mention",
            "count": 1,
            "badge": 5,
            "sound": 0,
            "vibrate": 0,
            // 不展示内容的计划没有发送者；会话标识不是协议前缀时按群聊。
            "sender_id": "",
            "sender_name": "",
            "kind": "group",
            "route": "",
        }),
        "没有展示内容的计划不带标题正文"
    );
    task.count = 7;
    let strings = client_payload(
        &task,
        &plan,
        ValueShape::Strings,
        ClientText::Included(Lang::Zh),
    );
    assert_eq!(strings["count"], "7");
    assert_eq!(strings["seq"], "42");
    assert_eq!(strings["badge"], "5");
    assert_eq!(strings["sound"], "0");
    assert!(strings.values().all(Value::is_string), "{strings:?}");
    for legacy in ["collapse_key", "show_badge", "play_sound", "collapseId"] {
        assert!(!strings.contains_key(legacy), "{legacy}");
    }
}

#[test]
fn alert_payload_carries_effects_and_text() {
    // 要展示的通知：端上渲染的通道带文案，响铃与否写成 1 / 0。
    let mut muted = event_task(message_with_push_info("项目群", "小明: 今天几点开会"));
    muted.sound = Some(false);
    let plan = push_plan(&muted).unwrap();
    let rendered = client_payload(
        &muted,
        &plan,
        ValueShape::Strings,
        ClientText::Included(Lang::Zh),
    );
    assert_eq!(rendered["title"], "项目群");
    assert_eq!(rendered["body"], "小明: 今天几点开会");
    assert_eq!(rendered["sound"], "0", "接收者关了声音");
    assert!(!rendered.contains_key("badge"));
    // 推送文案的 `sound` 空着表示按用户设置（I4）。
    let loud = event_task(message_with_push_info("项目群", "小明: 今天几点开会"));
    let plan = push_plan(&loud).unwrap();
    let rendered = client_payload(
        &loud,
        &plan,
        ValueShape::Strings,
        ClientText::Included(Lang::Zh),
    );
    assert_eq!(rendered["sound"], "1");
    let apns = client_payload(&loud, &plan, ValueShape::Native, ClientText::Omitted);
    assert!(!apns.contains_key("title"));
    assert!(!apns.contains_key("body"));
    assert_eq!(apns["count"], 1);
    assert_eq!(apns["sound"], 1);

    // 模板随语言变：同一条没有文案的图片消息，中英文各是各的。
    let image = event_task(message_with_content(
        Content::Image(ImageContent::default()),
    ));
    let plan = push_plan(&image).unwrap();
    let english = client_payload(
        &image,
        &plan,
        ValueShape::Strings,
        ClientText::Included(Lang::En),
    );
    assert_eq!(english["title"], "New message");
    assert_eq!(english["body"], "[Image]");
    let chinese = client_payload(
        &image,
        &plan,
        ValueShape::Strings,
        ClientText::Included(Lang::Zh),
    );
    assert_eq!(chinese["title"], "新消息");
    assert_eq!(chinese["body"], "[图片]");

    assert_eq!(
        [
            PushDisposition::Loud,
            PushDisposition::Quiet,
            PushDisposition::Clear,
            PushDisposition::BadgeOnly,
            PushDisposition::RecallReplace,
            PushDisposition::Digest,
        ]
        .map(disposition_name),
        [
            "loud",
            "quiet",
            "clear",
            "badge_only",
            "recall_replace",
            "digest"
        ]
    );
    assert_eq!(
        [
            AlertClass::None,
            AlertClass::Silent,
            AlertClass::Normal,
            AlertClass::Mention,
            AlertClass::Urgent,
        ]
        .map(alert_class_name),
        ["none", "silent", "normal", "mention", "urgent"]
    );
}

/// 端上替换显示名用的三个键：发送者、正文里原样出现的发送者名字、会话类别。
#[test]
fn origin_keys_name_the_sender_only_where_the_body_does() {
    let group_message = |body: &str| Message {
        sender_id: "u-2".into(),
        sender_name: "小明".into(),
        conversation_type: ConversationType::Group as i32,
        ..message_with_push_info("项目群", body)
    };
    let origin = |task: &PushTask| match push_plan(task).unwrap() {
        PushPlan::Alert(alert) => alert.origin,
        other => panic!("{other:?}"),
    };

    let task = event_task(group_message("小明: 今天几点开会"));
    assert_eq!(
        origin(&task),
        Origin {
            sender_id: "u-2".into(),
            sender_name: "小明".into(),
            kind: ChatKind::Group,
        }
    );
    let payload = client_payload(
        &task,
        &push_plan(&task).unwrap(),
        ValueShape::Native,
        ClientText::Omitted,
    );
    assert_eq!(payload["sender_id"], "u-2");
    assert_eq!(payload["sender_name"], "小明");
    assert_eq!(payload["kind"], "group");

    // 正文里没有名字（或预览设置把正文换掉了）就不给名字，发送者照给。
    let task = event_task(group_message("今天几点开会"));
    assert_eq!(origin(&task).sender_name, "");
    assert_eq!(origin(&task).sender_id, "u-2");
    let hidden = with_preview(
        event_task(group_message("小明: 今天几点开会")),
        NotificationPreview::SenderOnly,
    );
    assert_eq!(origin(&hidden).sender_name, "");

    // 单聊、系统消息、通知与摘要。
    let direct = event_task(Message {
        conversation_type: ConversationType::Single as i32,
        ..group_message("在吗")
    });
    assert_eq!(origin(&direct).kind, ChatKind::Direct);
    let system = event_task(Message {
        sender_id: "u-2".into(),
        conversation_id: "2-group".into(),
        ..message_with_content(Content::System(Default::default()))
    });
    assert_eq!(origin(&system).sender_id, "");
    assert_eq!(origin(&system).kind, ChatKind::Group);
    let notice = event_task(Message {
        sender_id: "u-2".into(),
        ..message_with_content(Content::Notification(NotificationContent {
            title: "审批".into(),
            body: "你有一条待审批".into(),
            play_sound: true,
            ..Default::default()
        }))
    });
    assert_eq!(origin(&notice), Origin::anonymous(ChatKind::Notice));
    let digest = with_disposition(
        event_task(group_message("小明: 今天几点开会")),
        PushDisposition::Digest,
    );
    assert_eq!(origin(&digest).sender_id, "");
    assert_eq!(origin(&digest).sender_name, "");

    // 没有消息可读的补提示：类别按会话标识的前缀。
    assert_eq!(
        ChatKind::of_conversation(ConversationType::Unspecified as i32, "1-abc"),
        ChatKind::Direct
    );
    assert_eq!(
        ChatKind::of_conversation(ConversationType::Unspecified as i32, "4-abc"),
        ChatKind::Notice
    );
    assert_eq!(
        ChatKind::of_conversation(ConversationType::Unspecified as i32, ""),
        ChatKind::Notice
    );
    assert_eq!(
        ChatKind::of_conversation(ConversationType::System as i32, "2-abc"),
        ChatKind::Notice
    );
}

/// r19（X2）worker 一侧：系统消息声明不响、不计角标时不出提示；只关声音的不带声音；没声明的照旧响铃。
#[test]
fn a_system_message_alert_follows_its_declared_sound_and_badge() {
    use flare_im_core_protocol::common::SystemContent;

    let system = |play_sound, show_badge| {
        event_task(message_with_content(Content::System(SystemContent {
            event_kind: "x.y".into(),
            body: "notice".into(),
            play_sound,
            show_badge,
            ..Default::default()
        })))
    };
    assert!(matches!(
        push_plan(&system(Some(false), Some(false))).expect("plan"),
        PushPlan::Nothing
    ));
    let badged = alert_of(&system(Some(false), Some(true)));
    assert!(!badged.play_sound && badged.show_badge);
    let plain = alert_of(&system(None, None));
    assert!(plain.play_sound && !plain.show_badge);
}
