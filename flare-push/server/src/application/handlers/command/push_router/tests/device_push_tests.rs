//! 按设备判定在线、按设备发离线任务，以及提示事实与偏好的单元判定。

use super::*;

fn pair(user_id: &str, device_id: &str) -> (String, String) {
    (user_id.to_string(), device_id.to_string())
}

/// 这次改动要修的那个缺陷：电脑在线时，同一个人已托管的手机收不到离线推送。
/// 在线任务照发给这个人（电脑要收），手机另外得到一条离线任务。
#[tokio::test]
async fn a_live_desktop_does_not_suppress_the_push_to_a_parked_phone() {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability::of(&[(
            "alice",
            "alice-desktop",
            "alice-phone",
        )])),
        // 电脑没有推送绑定，手机有。
        Arc::new(MockDeviceBindings::of(&[("alice", "alice-phone")])),
        publisher.clone(),
    );

    handler
        .handle_message(
            &app_ctx(),
            message_request(&["alice"], text_message("conv-1", "m-1", 1, "bob")),
        )
        .await
        .expect("handle_message");

    assert_eq!(
        offline_targets(&publisher),
        vec![pair("alice", "alice-phone")],
        "已托管的手机必须收到离线任务，哪怕电脑在线"
    );
    assert_eq!(
        online_recipients(&publisher),
        vec![vec!["alice".to_string()]]
    );
    // 在线任务不填按设备的字段。
    let online = publisher.online.lock().unwrap();
    let task = &online[0].1;
    assert!(task.device_id.is_empty() && task.collapse_key.is_empty());
    assert!(task.idempotency_key.is_empty());
    assert_eq!(task.alert_class, AlertClass::Unspecified);
    assert_eq!(task.disposition, PushDisposition::Unspecified);
}

/// 在后台、链路保留、却不能自己提示的手机（会话记录里是 `deferred`），而且是这个人唯一的
/// 会话：连接还在，在线任务照发，消息经链路送到；同时路由当场给这台手机发一条离线任务，
/// 不必每条消息都等送达确认超时再交接。可达视图由真实的会话记录解析得出。
#[tokio::test]
async fn a_deferred_phone_gets_the_online_task_and_its_own_offline_task() {
    use crate::infrastructure::adapters::online_status_grpc::reachability_from_session_records;

    let record = br#"{"device_id":"alice-phone","device_platform":"ios","gateway_id":"g1","app_state":"deferred"}"#;
    let reachability = DeviceReachability {
        users: HashMap::from([(
            "alice".to_string(),
            reachability_from_session_records(&[record.to_vec()]),
        )]),
        ..Default::default()
    };
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(reachability),
        Arc::new(MockDeviceBindings::of(&[("alice", "alice-phone")])),
        publisher.clone(),
    );

    handler
        .handle_message(
            &app_ctx(),
            message_request(&["alice"], text_message("conv-1", "m-1", 1, "bob")),
        )
        .await
        .expect("handle_message");

    assert_eq!(
        online_recipients(&publisher),
        vec![vec!["alice".to_string()]],
        "连接还在，消息照常经链路下发"
    );
    let tasks = offline_tasks(&publisher);
    assert_eq!(tasks.len(), 1, "提示归推送通道，路由时直接推");
    assert_eq!(tasks[0].user_id, "alice");
    assert_eq!(tasks[0].device_id, "alice-phone");
    assert_eq!(tasks[0].disposition, PushDisposition::Loud);
}

/// 同一台手机回到前台（`active`）或换成能自己提示的后台（`standby`）之后由链路负责提示，
/// 不再推。
#[tokio::test]
async fn an_active_or_standby_phone_is_not_pushed() {
    use crate::infrastructure::adapters::online_status_grpc::reachability_from_session_records;

    for state in ["active", "standby"] {
        let record = format!(r#"{{"device_id":"alice-phone","app_state":"{state}"}}"#);
        let reachability = DeviceReachability {
            users: HashMap::from([(
                "alice".to_string(),
                reachability_from_session_records(&[record.into_bytes()]),
            )]),
            ..Default::default()
        };
        let publisher = Arc::new(MockPushTaskPublisher::default());
        let handler = device_router(
            Arc::new(reachability),
            Arc::new(MockDeviceBindings::of(&[("alice", "alice-phone")])),
            publisher.clone(),
        );

        handler
            .handle_message(
                &app_ctx(),
                message_request(&["alice"], text_message("conv-1", "m-1", 1, "bob")),
            )
            .await
            .expect("handle_message");

        assert_eq!(
            online_recipients(&publisher),
            vec![vec!["alice".to_string()]],
            "{state}"
        );
        assert!(offline_tasks(&publisher).is_empty(), "{state}");
    }
}

/// 活跃的那台设备不推，同一个人另一台没连上的设备照推。
#[tokio::test]
async fn only_the_inactive_devices_of_a_user_are_pushed() {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability::of(&[("alice", "phone-a", "")])),
        Arc::new(MockDeviceBindings::of(&[("alice", "phone-a phone-b")])),
        publisher.clone(),
    );

    handler
        .handle_message(
            &app_ctx(),
            message_request(&["alice"], text_message("conv-1", "m-1", 1, "bob")),
        )
        .await
        .expect("handle_message");

    assert_eq!(offline_targets(&publisher), vec![pair("alice", "phone-b")]);
}

/// 没有任何推送绑定的人（只用桌面与 Web）一条离线任务都没有：没有通道可推。
#[tokio::test]
async fn a_user_without_push_bindings_gets_no_offline_task() {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability::default()),
        Arc::new(MockDeviceBindings::of(&[])),
        publisher.clone(),
    );

    handler
        .handle_message(
            &app_ctx(),
            message_request(&["alice"], text_message("conv-1", "m-1", 1, "bob")),
        )
        .await
        .expect("handle_message");

    assert!(offline_targets(&publisher).is_empty());
    assert!(publisher.online.lock().unwrap().is_empty());
}

/// 一台设备一条任务：各有各的设备标识与幂等键，分区键仍是用户。
#[tokio::test]
async fn every_inactive_bound_device_gets_its_own_task() {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability::default()),
        Arc::new(MockDeviceBindings::of(&[("carol", "phone tablet")])),
        publisher.clone(),
    );

    handler
        .handle_message(
            &app_ctx(),
            message_request(&["carol"], text_message("conv-1", "m-1", 1, "bob")),
        )
        .await
        .expect("handle_message");

    let tasks = offline_tasks(&publisher);
    assert_eq!(
        offline_targets(&publisher),
        vec![pair("carol", "phone"), pair("carol", "tablet")]
    );
    assert_ne!(tasks[0].idempotency_key, tasks[1].idempotency_key);
    assert_eq!(tasks[0].collapse_key, tasks[1].collapse_key);
    assert!(
        publisher
            .offline
            .lock()
            .unwrap()
            .iter()
            .all(|(key, _)| key.as_deref() == Some("carol"))
    );
}

/// 历史事故的回归：过滤只能收窄推送目标，不能收窄在线任务。
/// 设了免打扰的人电脑在线、手机已托管——手机不推，电脑照收。
#[tokio::test]
async fn mute_narrows_the_push_target_but_never_the_online_task() {
    for route in ["message", "event"] {
        let publisher = Arc::new(MockPushTaskPublisher::default());
        let handler = device_router(
            Arc::new(DeviceReachability::of(&[(
                "alice",
                "alice-desktop",
                "alice-phone",
            )])),
            Arc::new(MockDeviceBindings::of(&[("alice", "alice-phone")])),
            publisher.clone(),
        )
        .with_notify_policy(Arc::new(MockNotifyPolicy {
            muted: vec!["alice".to_string()],
            mention_only: Vec::new(),
            participants: None,
            subscribers: Vec::new(),
            fail: false,
            calls: Arc::new(AtomicUsize::new(0)),
        }));
        let message = text_message("conv-1", "m-1", 1, "bob");

        match route {
            "message" => handler
                .handle_message(&app_ctx(), message_request(&["alice"], message))
                .await
                .expect("handle_message"),
            _ => handler
                .handle_event(&app_ctx(), message_event_request(&["alice"], message))
                .await
                .expect("handle_event"),
        }

        assert!(offline_targets(&publisher).is_empty(), "{route}");
        assert_eq!(
            publisher.online.lock().unwrap().len(),
            1,
            "{route}: 免打扰不得影响在线投递"
        );
    }
}

/// 离线任务带齐按设备投递要用的字段。
#[tokio::test]
async fn offline_tasks_carry_the_per_device_fields() {
    use flare_im_core_contracts::domain::push_policy::conversation_collapse_key;

    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability::default()),
        Arc::new(MockDeviceBindings::of(&[("alice", "alice-phone")])),
        publisher.clone(),
    );

    let before = now_millis();
    handler
        .handle_message(
            &app_ctx(),
            message_request(&["alice", "bob"], text_message("conv-1", "m-7", 7, "bob")),
        )
        .await
        .expect("handle_message");
    let after = now_millis();

    let tasks = offline_tasks(&publisher);
    assert_eq!(tasks.len(), 1);
    let task = &tasks[0];
    let collapse_key = conversation_collapse_key("app-a", "conv-1");
    assert_eq!(task.app_id, "app-a");
    assert_eq!(task.user_id, "alice");
    assert_eq!(task.device_id, "alice-phone");
    assert_eq!(task.message_id, "m-7");
    assert_eq!(task.conversation_id, "conv-1");
    assert_eq!(task.collapse_key, collapse_key);
    assert_eq!(task.thread_key, collapse_key);
    assert_eq!(task.alert_class, AlertClass::Normal);
    assert_eq!(task.disposition, PushDisposition::Loud);
    assert_eq!(task.count, 1);
    assert_eq!(task.badge, None, "不带角标：缺省表示不改设备上的角标");
    assert_eq!(task.conversation_seq, 7);
    assert_eq!(
        task.idempotency_key,
        offline_idempotency_key(
            "app-a",
            "alice",
            "alice-phone",
            &collapse_key,
            PushDisposition::Loud,
            7,
            "m-7",
        )
    );
    // 上游没给过期时间：响铃的任务 24 小时后过期。
    let expire_at = task.expire_at.expect("offline tasks always expire");
    assert!(
        (before + LOUD_TASK_TTL_MS..=after + LOUD_TASK_TTL_MS).contains(&expire_at),
        "{expire_at}"
    );
    // 载荷已收敛成只含本人。
    let payload = GatewayPushPayloadCodec
        .decode_message(task.push_payload.as_slice())
        .expect("payload decodes");
    assert_eq!(payload.user_ids, vec!["alice".to_string()]);
}

/// 上游给了过期时间就用上游的。
#[tokio::test]
async fn an_upstream_expiry_is_kept() {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability::default()),
        Arc::new(MockDeviceBindings::of(&[("alice", "alice-phone")])),
        publisher.clone(),
    );
    let mut request = message_event_request(&["alice"], text_message("conv-1", "m-7", 7, "bob"));
    request.options = Some(PushOptions {
        priority: 8,
        expire_at_ms: 1_999_000_000_000,
        ..Default::default()
    });

    handler
        .handle_event(&app_ctx(), request)
        .await
        .expect("handle_event");

    let tasks = offline_tasks(&publisher);
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].expire_at, Some(1_999_000_000_000));
    assert_eq!(tasks[0].priority, 8);
}

/// 同一条消息无论经消息路径还是事件路径路由，同一台设备上算出同一个幂等键：
/// broker 靠它去重，两条路径各推一次设备就会为一条消息响两声。
#[tokio::test]
async fn the_idempotency_key_is_the_same_on_every_route() {
    let mut keys = Vec::new();
    for route in ["message", "event"] {
        let publisher = Arc::new(MockPushTaskPublisher::default());
        let handler = device_router(
            Arc::new(DeviceReachability::default()),
            Arc::new(MockDeviceBindings::of(&[("alice", "alice-phone")])),
            publisher.clone(),
        );
        let message = text_message("conv-1", "m-7", 7, "bob");
        match route {
            "message" => handler
                .handle_message(&app_ctx(), message_request(&["alice"], message))
                .await
                .expect("handle_message"),
            _ => handler
                .handle_event(&app_ctx(), message_event_request(&["alice"], message))
                .await
                .expect("handle_event"),
        }
        let tasks = offline_tasks(&publisher);
        assert_eq!(tasks.len(), 1, "{route}");
        keys.push(tasks[0].idempotency_key.clone());
    }
    assert_eq!(keys[0], keys[1]);
}

#[test]
fn idempotency_keys_are_stable_hex_digests_of_every_part() {
    let key = |app: &str, user: &str, device: &str, disposition, seq, message: &str| {
        offline_idempotency_key(app, user, device, "c:key", disposition, seq, message)
    };
    let base = key("t", "u", "d", PushDisposition::Loud, 7, "m");
    assert_eq!(base.len(), 64);
    assert!(
        base.bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
        "{base}"
    );
    assert_eq!(base, key("t", "u", "d", PushDisposition::Loud, 7, "m"));
    for other in [
        key("t2", "u", "d", PushDisposition::Loud, 7, "m"),
        key("t", "u2", "d", PushDisposition::Loud, 7, "m"),
        key("t", "u", "d2", PushDisposition::Loud, 7, "m"),
        key("t", "u", "d", PushDisposition::Quiet, 7, "m"),
        key("t", "u", "d", PushDisposition::Loud, 8, "m"),
        key("t", "u", "d", PushDisposition::Loud, 7, "m2"),
        offline_idempotency_key("t", "u", "d", "c:other", PushDisposition::Loud, 7, "m"),
    ] {
        assert_ne!(base, other);
    }
    // 分隔符参与摘要：相邻两段怎么切都不会撞。
    assert_ne!(
        key("t", "ab", "c", PushDisposition::Loud, 7, "m"),
        key("t", "a", "bc", PushDisposition::Loud, 7, "m")
    );
}

/// 被点到名的人按「点名」提示，其他人按普通消息；两者都响铃。
#[tokio::test]
async fn a_named_recipient_is_alerted_as_a_mention() {
    use flare_im_core_protocol_grpc_types::common::{
        MessageContent, TextContent, message_content::Content,
    };

    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability::default()),
        Arc::new(MockDeviceBindings::default()),
        publisher.clone(),
    );
    let mut message = text_message("conv-1", "m-1", 1, "bob");
    message.content = Some(MessageContent {
        content: Some(Content::Text(TextContent {
            text: "@alice 看一下".to_string(),
            mentions: vec![flare_im_core_protocol_grpc_types::common::Mention {
                r#type: flare_im_core_protocol_grpc_types::common::MentionType::User as i32,
                user_id: "alice".to_string(),
                ..Default::default()
            }],
        })),
    });

    handler
        .handle_event(
            &app_ctx(),
            message_event_request(&["alice", "dave"], message),
        )
        .await
        .expect("handle_event");

    let tasks = offline_tasks(&publisher);
    assert_eq!(tasks.len(), 2);
    assert_eq!(tasks[0].user_id, "alice");
    assert_eq!(tasks[0].alert_class, AlertClass::Mention);
    assert_eq!(tasks[1].user_id, "dave");
    assert_eq!(tasks[1].alert_class, AlertClass::Normal);
    assert!(
        tasks
            .iter()
            .all(|task| task.disposition == PushDisposition::Loud)
    );
}

/// 富文本的提及解析不出来：推送照发（不吞），但等级不升到「点名」——
/// 点名会绕过响铃节制，拿不准不能升。
#[tokio::test]
async fn an_unparsed_mention_does_not_raise_the_alert_class() {
    use flare_im_core_protocol_grpc_types::common::{MessageContent, message_content::Content};

    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability::default()),
        Arc::new(MockDeviceBindings::default()),
        publisher.clone(),
    )
    .with_notify_policy(Arc::new(MockNotifyPolicy {
        muted: Vec::new(),
        mention_only: vec!["alice".to_string()],
        participants: None,
        subscribers: Vec::new(),
        fail: false,
        calls: Arc::new(AtomicUsize::new(0)),
    }));
    let mut message = text_message("conv-1", "m-1", 1, "bob");
    message.content = Some(MessageContent {
        content: Some(Content::RichText(Default::default())),
    });

    handler
        .handle_event(&app_ctx(), message_event_request(&["alice"], message))
        .await
        .expect("handle_event");

    let tasks = offline_tasks(&publisher);
    assert_eq!(tasks.len(), 1, "拿不准是否点名时「只接收@我」照常放行");
    assert_eq!(tasks[0].alert_class, AlertClass::Normal);
}

/// 只计角标、不响铃的通知类消息：静默等级，处置是静默更新。
#[tokio::test]
async fn a_silent_notice_is_delivered_quietly() {
    use flare_im_core_protocol_grpc_types::common::{
        MessageContent, NotificationContent, message_content::Content,
    };

    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability::default()),
        Arc::new(MockDeviceBindings::default()),
        publisher.clone(),
    );
    let mut message = text_message("conv-1", "m-1", 1, "system");
    message.content = Some(MessageContent {
        content: Some(Content::Notification(NotificationContent {
            show_badge: true,
            play_sound: false,
            ..Default::default()
        })),
    });

    let before = now_millis();
    handler
        .handle_message(&app_ctx(), message_request(&["alice"], message))
        .await
        .expect("handle_message");
    let after = now_millis();

    let tasks = offline_tasks(&publisher);
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].alert_class, AlertClass::Silent);
    assert_eq!(tasks[0].disposition, PushDisposition::Quiet);
    // 上游没给过期时间：不响铃的任务十分钟后过期。
    let expire_at = tasks[0].expire_at.expect("offline tasks always expire");
    assert!(
        (before + QUIET_TASK_TTL_MS..=after + QUIET_TASK_TTL_MS).contains(&expire_at),
        "{expire_at}"
    );
}

/// 上游没给过期时间时，响铃与摘要活 24 小时；修正设备上已有通知或角标的那几种只活十分钟。
#[test]
fn the_default_expiry_follows_the_disposition() {
    for disposition in [PushDisposition::Loud, PushDisposition::Digest] {
        assert_eq!(
            default_task_ttl_ms(disposition),
            24 * 60 * 60 * 1000,
            "{disposition:?}"
        );
    }
    for disposition in [
        PushDisposition::Quiet,
        PushDisposition::Clear,
        PushDisposition::BadgeOnly,
        PushDisposition::RecallReplace,
    ] {
        assert_eq!(
            default_task_ttl_ms(disposition),
            10 * 60 * 1000,
            "{disposition:?}"
        );
    }
}

fn counted(metrics: &PushServerMetrics, disposition: PushDisposition) -> u64 {
    metrics
        .offline_tasks_total
        .with_label_values(&[disposition_label(disposition)])
        .get()
}

/// 发出去的离线任务按处置计数，一台设备一条；没发出去的不计。
#[tokio::test]
async fn emitted_offline_tasks_are_counted_by_disposition() {
    use flare_im_core_protocol_grpc_types::common::{
        MessageContent, NotificationContent, message_content::Content,
    };

    let metrics = Arc::new(PushServerMetrics::new());
    let bindings = || {
        Arc::new(MockDeviceBindings::of(&[
            ("alice", "alice-phone alice-tablet"),
            ("bob", "bob-phone"),
        ]))
    };
    let handler = device_router(
        Arc::new(DeviceReachability::default()),
        bindings(),
        Arc::new(MockPushTaskPublisher::default()),
    )
    .with_metrics(metrics.clone());

    handler
        .handle_message(
            &app_ctx(),
            message_request(&["alice", "bob"], text_message("conv-1", "m-1", 1, "carol")),
        )
        .await
        .expect("handle_message");
    let mut notice = text_message("conv-1", "m-2", 2, "system");
    notice.content = Some(MessageContent {
        content: Some(Content::Notification(NotificationContent {
            show_badge: true,
            play_sound: false,
            ..Default::default()
        })),
    });
    handler
        .handle_message(&app_ctx(), message_request(&["alice"], notice))
        .await
        .expect("handle_message");

    assert_eq!(counted(&metrics, PushDisposition::Loud), 3);
    assert_eq!(counted(&metrics, PushDisposition::Quiet), 2);

    let unpublished = Arc::new(PushServerMetrics::new());
    device_router(
        Arc::new(DeviceReachability::default()),
        bindings(),
        Arc::new(MockPushTaskPublisher {
            fail_offline: true,
            ..Default::default()
        }),
    )
    .with_metrics(unpublished.clone())
    .handle_message(
        &app_ctx(),
        message_request(&["bob"], text_message("conv-1", "m-3", 3, "carol")),
    )
    .await
    .expect_err("broker outage");
    assert_eq!(counted(&unpublished, PushDisposition::Loud), 0);
}

/// 自己发的消息不该让自己的另一台设备响：以前靠「发送者此刻在线」隐含地挡住，
/// 按设备判定之后得明说。在线任务照发给发送者，他的其他设备靠它同步。
#[tokio::test]
async fn the_sender_is_not_pushed_their_own_message() {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability::of(&[(
            "alice",
            "alice-desktop",
            "alice-phone",
        )])),
        Arc::new(MockDeviceBindings::of(&[
            ("alice", "alice-phone"),
            ("bob", "bob-phone"),
        ])),
        publisher.clone(),
    );

    handler
        .handle_message(
            &app_ctx(),
            message_request(&["alice", "bob"], text_message("conv-1", "m-1", 1, "alice")),
        )
        .await
        .expect("handle_message");

    assert_eq!(offline_targets(&publisher), vec![pair("bob", "bob-phone")]);
    assert_eq!(
        online_recipients(&publisher),
        vec![vec!["alice".to_string()]]
    );
}

/// 绑定所在的 Redis 不可用：这次不推，但在线任务照发、整条记录不算失败。
/// 绑定只是推送这一路的依赖，不能因为它把在线投递一起拖下水。
#[tokio::test]
async fn an_unavailable_binding_registry_never_blocks_the_online_task() {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let metrics = Arc::new(PushServerMetrics::new());
    let handler = device_router(
        Arc::new(DeviceReachability::of(&[("alice", "alice-desktop", "")])),
        Arc::new(MockDeviceBindings {
            fail: true,
            ..Default::default()
        }),
        publisher.clone(),
    )
    .with_metrics(metrics.clone());

    handler
        .handle_message(
            &app_ctx(),
            message_request(&["alice", "bob"], text_message("conv-1", "m-1", 1, "carol")),
        )
        .await
        .expect("binding failure must not fail the record");

    assert!(offline_targets(&publisher).is_empty());
    assert_eq!(
        online_recipients(&publisher),
        vec![vec!["alice".to_string()]]
    );
    assert_eq!(metrics.binding_lookup_failures_total.get(), 1);
}

/// 设备可达状态查不到时整条记录报可重试错误，什么都不发：按连接发在线任务的路径
/// 不知道谁连着，发一半比不发更难收拾。
#[tokio::test]
async fn a_failed_reachability_lookup_fails_the_record_before_anything_is_published() {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability {
            fail: true,
            ..Default::default()
        }),
        Arc::new(MockDeviceBindings::default()),
        publisher.clone(),
    );

    let error = handler
        .handle_message(
            &app_ctx(),
            message_request(&["alice"], text_message("conv-1", "m-1", 1, "bob")),
        )
        .await
        .expect_err("reachability failure fails the record");

    assert!(error.is_retryable());
    assert!(publisher.online.lock().unwrap().is_empty());
    assert!(publisher.offline.lock().unwrap().is_empty());
}

/// 只推在线的载荷（已读回执、纯 ping）既不读设备可达状态也不读绑定。
#[tokio::test]
async fn online_only_events_read_neither_reachability_nor_bindings() {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let reachability = Arc::new(DeviceReachability::default());
    let bindings = Arc::new(MockDeviceBindings::default());
    let handler = device_router(reachability.clone(), bindings.clone(), publisher.clone());
    let receipt = EventPushRequest {
        user_ids: vec!["alice".to_string()],
        events: vec![flare_im_core_protocol_grpc_types::common::Event {
            r#type: EventType::EventReadReceipt as i32,
            conversation_id: "conv-1".to_string(),
            ..Default::default()
        }],
        ..Default::default()
    };

    handler
        .handle_event(&app_ctx(), receipt)
        .await
        .expect("handle_event");

    assert_eq!(publisher.online.lock().unwrap().len(), 1);
    assert!(publisher.offline.lock().unwrap().is_empty());
    assert_eq!(reachability.reads.load(Ordering::SeqCst), 0);
    assert_eq!(bindings.batch_reads.load(Ordering::SeqCst), 0);
}

/// 会话广播之后的补推同样按设备：连着的成员若有一台已托管的手机，手机照推；
/// 在线任务只有那一条广播，不会因为把全体成员交下去而重复。
#[tokio::test]
async fn the_conversation_broadcast_pushes_the_parked_phone_of_a_connected_member() {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability::of(&[(
            "alice",
            "alice-desktop",
            "alice-phone",
        )])),
        Arc::new(MockDeviceBindings::of(&[
            ("alice", "alice-phone"),
            ("bob", "bob-phone"),
        ])),
        publisher.clone(),
    )
    .with_notify_policy(Arc::new(MockNotifyPolicy {
        muted: Vec::new(),
        mention_only: Vec::new(),
        participants: Some(HashMap::from([
            ("alice".to_string(), NotifyPreference::default()),
            ("bob".to_string(), NotifyPreference::default()),
            ("carol".to_string(), NotifyPreference::default()),
        ])),
        subscribers: Vec::new(),
        fail: false,
        calls: Arc::new(AtomicUsize::new(0)),
    }));

    // 读扩散：收件人为空，只带会话。carol 是发送者。
    handler
        .handle_event(
            &app_ctx(),
            message_event_request(&[], text_message("conv-big", "m-3", 3, "carol")),
        )
        .await
        .expect("handle_event");

    assert_eq!(
        offline_targets(&publisher),
        vec![pair("alice", "alice-phone"), pair("bob", "bob-phone")]
    );
    assert_eq!(
        publisher.online.lock().unwrap().len(),
        1,
        "在线侧只应有那条会话广播任务"
    );
}

/// 不属于任何会话的推送（系统通知）不带合并键：共用一个键的话互不相干的通知会互相覆盖。
#[tokio::test]
async fn a_conversationless_push_is_not_collapsed() {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability::default()),
        Arc::new(MockDeviceBindings::default()),
        publisher.clone(),
    );
    let gateway_request = fixtures::notification_request(&["alice"]);
    let envelope = PushEnvelope {
        envelope_id: "env-9".into(),
        app_id: "app-a".into(),
        target_type: PushTargetType::Users,
        target_user_ids: vec!["alice".into()],
        priority: 5,
        content: Some(PushEnvelopeContent {
            kind: PushTaskPayloadKind::Notification,
            message_id: "n-1".into(),
            gateway_request: gateway_request.clone(),
        }),
        ..Default::default()
    };

    handler
        .handle_push_envelope(&app_ctx(), envelope)
        .await
        .expect("handle_push_envelope");

    let tasks = offline_tasks(&publisher);
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].device_id, phone("alice"));
    assert!(tasks[0].collapse_key.is_empty() && tasks[0].thread_key.is_empty());
    assert_eq!(tasks[0].alert_class, AlertClass::Normal);
    assert_eq!(tasks[0].disposition, PushDisposition::Loud);
    assert_eq!(tasks[0].conversation_seq, 0);
    assert_eq!(tasks[0].idempotency_key.len(), 64);
}

/// 在线任务的名单只由连接决定。这个函数的参数里没有通知偏好，这里把三种发法各走一遍。
#[test]
fn online_recipients_depend_on_sessions_only() {
    let users = vec!["live".to_string(), "parked".to_string(), "gone".to_string()];
    let reachability = HashMap::from([
        ("live".to_string(), {
            let mut reach = UserReachability::offline();
            reach.record_session("desktop", false);
            reach
        }),
        ("parked".to_string(), {
            let mut reach = UserReachability::offline();
            reach.record_session("phone", true);
            reach
        }),
    ]);

    assert_eq!(
        online_task_recipients(&users, &reachability, OnlineLeg::Connected),
        vec!["live".to_string(), "parked".to_string()],
        "已托管但连接还在的设备仍然收在线任务"
    );
    assert_eq!(
        online_task_recipients(&users, &reachability, OnlineLeg::Everyone),
        users
    );
    assert!(online_task_recipients(&users, &reachability, OnlineLeg::AlreadyBroadcast).is_empty());
}

#[test]
fn push_devices_are_the_bound_devices_that_are_not_live() {
    let bound: BoundDevices = vec!["phone".to_string(), "tablet".to_string()].into();
    let mut reach = UserReachability::offline();
    reach.record_session("phone", false);
    reach.record_session("tablet", true);
    reach.record_session("desktop", false);

    assert_eq!(devices_to_push(&bound, Some(&reach)), vec!["tablet"]);
    assert_eq!(devices_to_push(&bound, None), vec!["phone", "tablet"]);
    let none: BoundDevices = Vec::new().into();
    assert!(devices_to_push(&none, Some(&reach)).is_empty());
}

#[test]
fn preferences_suppress_only_when_known() {
    let muted = NotifyPreference {
        muted: true,
        mention_only: false,
    };
    let mention_only = NotifyPreference {
        muted: false,
        mention_only: true,
    };
    assert!(push_suppressed_by_preference(muted, true).is_some());
    assert!(push_suppressed_by_preference(mention_only, false).is_some());
    assert!(push_suppressed_by_preference(mention_only, true).is_none());
    assert!(push_suppressed_by_preference(NotifyPreference::default(), false).is_none());

    let resolved = PreferenceLookup::Resolved(HashMap::from([("member".to_string(), muted)]));
    assert_eq!(resolved.preference_of("member"), muted);
    assert_eq!(
        resolved.preference_of("stranger"),
        NotifyPreference::default()
    );
    assert!(!resolved.is_known_non_member("member"));
    assert!(resolved.is_known_non_member("stranger"));
    // 查询失败时什么都不知道：既不抑制，也不能断定谁不是成员。
    assert_eq!(
        PreferenceLookup::Unavailable.preference_of("member"),
        NotifyPreference::default()
    );
    assert!(!PreferenceLookup::Unavailable.is_known_non_member("stranger"));
}

#[test]
fn alert_facts_describe_the_message_that_will_be_shown() {
    let message = text_message("conv-1", "m-7", 7, "bob");
    let facts = alert_facts(
        &GatewayPushPayloadCodec,
        PushTaskPayloadKind::Message,
        &GatewayPushPayloadCodec.encode_message(&message_request(&["alice"], message.clone())),
    );
    assert_eq!(facts.class, AlertClass::Normal);
    assert_eq!(facts.conversation_seq, 7);
    assert_eq!(facts.message_id, "m-7");
    assert_eq!(facts.sender_id, "bob");
    assert!(!facts.mentions.names("alice"));

    // 事件路径：seq 取事件的，消息标识仍是消息自己的。
    let mut request = message_event_request(&["alice"], message);
    request.events[0].conversation_seq = 9;
    let facts = alert_facts(
        &GatewayPushPayloadCodec,
        PushTaskPayloadKind::Event,
        &GatewayPushPayloadCodec.encode_event(&request),
    );
    assert_eq!(facts.class, AlertClass::Normal);
    assert_eq!(facts.conversation_seq, 9);
    assert_eq!(facts.message_id, "m-7");
}

#[test]
fn payloads_that_do_not_alert_have_no_alert_class() {
    let receipt = EventPushRequest {
        events: vec![flare_im_core_protocol_grpc_types::common::Event {
            r#type: EventType::EventReadReceipt as i32,
            payload: Some(
                flare_im_core_protocol_grpc_types::common::event::Payload::Message(text_message(
                    "conv-1", "m-1", 1, "bob",
                )),
            ),
            ..Default::default()
        }],
        ..Default::default()
    };
    for (kind, payload) in [
        (
            PushTaskPayloadKind::Event,
            GatewayPushPayloadCodec.encode_event(&receipt),
        ),
        (PushTaskPayloadKind::Event, vec![0xff, 0xff, 0xff]),
        (PushTaskPayloadKind::Message, vec![0xff, 0xff, 0xff]),
        (PushTaskPayloadKind::Message, Vec::new()),
        (PushTaskPayloadKind::Ack, Vec::new()),
        (PushTaskPayloadKind::Capability, Vec::new()),
        (PushTaskPayloadKind::Unspecified, Vec::new()),
    ] {
        assert!(
            !class_alerts(alert_facts(&GatewayPushPayloadCodec, kind, &payload).class),
            "{kind:?}"
        );
    }
    // 通知与自定义推送没有消息体，按普通消息提示。
    for kind in [
        PushTaskPayloadKind::Notification,
        PushTaskPayloadKind::Custom,
    ] {
        let facts = alert_facts(&GatewayPushPayloadCodec, kind, &[]);
        assert_eq!(facts.class, AlertClass::Normal, "{kind:?}");
        assert_eq!(facts.conversation_seq, 0);
        assert!(facts.sender_id.is_empty() && facts.message_id.is_empty());
    }
}
