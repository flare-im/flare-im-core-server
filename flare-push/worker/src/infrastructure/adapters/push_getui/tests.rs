use super::*;
use flare_im_core_contracts::domain::push_task::{
    AlertClass, NotificationPreview, PushDisposition, PushTask, PushTaskPayloadKind,
};
use flare_im_core_protocol::common::ContentVisibility;
use flare_im_core_protocol::common::{
    Message, MessageContent, MessageRetentionState, OfflinePushInfo, PlaceholderContent,
};
use flare_im_core_protocol_grpc::access_gateway::PushMessageRequest;
use prost::Message as _;
use std::sync::atomic::{AtomicUsize, Ordering};

const COLLAPSE_KEY: &str = "c:0123456789abcdef0123456789abcdef";

/// A loud task for the device `token()` is bound to, carrying `push_payload`.
fn task(push_payload: Vec<u8>) -> PushTask {
    PushTask {
        app_id: "app-a".to_string(),
        user_id: "user-1".to_string(),
        message_id: "msg-1".to_string(),
        conversation_id: "conv-1".to_string(),
        priority: 5,
        push_payload,
        payload_kind: PushTaskPayloadKind::Message,
        device_id: "ios-1".to_string(),
        disposition: PushDisposition::Loud,
        ..Default::default()
    }
}

/// The request Getui would receive; `None` means no vendor call.
fn request_for(envelope: &PushTask) -> Option<GetuiPushRequest> {
    let plan = push_plan(envelope).expect("plan");
    build_getui_push_request(
        envelope,
        &plan,
        &token(),
        &GetuiAndroidVendor::default(),
        7_200_000,
    )
}

/// A request with nothing but the fields a test sets.
fn bare_request() -> GetuiPushRequest {
    GetuiPushRequest {
        cid: "cid".into(),
        request_id: "id".into(),
        title: "test".into(),
        body: "test".into(),
        payload: Map::new(),
        ttl_ms: 1000,
        play_sound: false,
        show_badge: false,
        collapse_key: String::new(),
        thread_key: String::new(),
        badge: None,
        vendor_notification: false,
        app_bundle: String::new(),
        vendor_options: Map::new(),
    }
}

/// Delivers `task` the way the worker does: the device's bindings listed once, the
/// governed binding selection, Getui the only vendor.
async fn deliver(
    executor: &Arc<GetuiOfflinePushExecutor>,
    task: &PushTask,
) -> Result<(), FlareError> {
    crate::infrastructure::adapters::push_test_support::deliver_governed(
        crate::domain::aggregate::vendor_delivery::Vendor::Getui,
        executor.clone(),
        executor.tokens.as_ref(),
        task,
    )
    .await
}

#[tokio::test]
async fn structured_provider_rate_limit_is_retryable_and_non_200_is_not_acceptance() {
    use crate::infrastructure::adapters::push_test_support::http_peer;
    let (endpoint, peer) = http_peer(vec![
        (401, r#"{"code":10005,"msg":"PRIVATE rate body"}"#.into()),
        (500, r#"{"code":0,"msg":"PRIVATE fake success"}"#.into()),
    ])
    .await;
    let config = GetuiConfig {
        app_id: "app".into(),
        app_key: "key".into(),
        master_secret: "secret".into(),
        base_url: endpoint,
        default_ttl_ms: 1000,
        request_timeout_ms: 1000,
    };
    let client = GetuiClient {
        http: vendor_http::client().unwrap(),
        config,
        access_token: Mutex::new(Some(GetuiAccessToken {
            token: "controlled".into(),
            expire_time_ms: i64::MAX,
        })),
    };
    let request = bare_request();
    // The call-frequency code is throttling, whatever the HTTP status.
    assert_eq!(
        client.push_single_cid(&request).await.unwrap(),
        GetuiPushOutcome::Throttled {
            retry_after: None,
            code: 10005
        }
    );
    let error = client.push_single_cid(&request).await.unwrap_err();
    assert!(error.is_retryable());
    assert!(!error.to_string().contains("PRIVATE"));
    peer.await.unwrap();
}

/// Getui "业务返回码说明": 10003 refuses the authentication for frequency, 30009 the push for
/// the daily total. Both are throttling, not failures: no breaker, no dead letter.
#[tokio::test]
async fn auth_frequency_and_daily_quota_are_throttling() {
    use crate::infrastructure::adapters::push_test_support::http_peer;
    let (endpoint, peer) = http_peer(vec![
        (401, r#"{"code":10003,"msg":"PRIVATE auth body"}"#.into()),
        (403, r#"{"code":30009,"msg":"PRIVATE quota body"}"#.into()),
    ])
    .await;
    let config = GetuiConfig {
        app_id: "app".into(),
        app_key: "key".into(),
        master_secret: "secret".into(),
        base_url: endpoint,
        default_ttl_ms: 1000,
        request_timeout_ms: 1000,
    };
    let client = GetuiClient {
        http: vendor_http::client().unwrap(),
        config,
        access_token: Mutex::new(None),
    };
    let request = bare_request();
    assert_eq!(
        client.push_single_cid(&request).await.unwrap(),
        GetuiPushOutcome::Throttled {
            retry_after: None,
            code: 10003
        }
    );
    *client.access_token.lock().await = Some(GetuiAccessToken {
        token: "controlled".into(),
        expire_time_ms: i64::MAX,
    });
    assert_eq!(
        client.push_single_cid(&request).await.unwrap(),
        GetuiPushOutcome::Throttled {
            retry_after: Some(GETUI_DAILY_QUOTA_RETRY),
            code: 30009
        }
    );
    peer.await.unwrap();
}

/// `settings.ttl` never exceeds Getui's three days.
#[test]
fn the_ttl_stays_within_getui_bounds() {
    let request = GetuiPushRequest {
        ttl_ms: 30 * 24 * 3_600_000,
        ..bare_request()
    };
    assert_eq!(
        build_getui_single_cid_body(&request)["settings"]["ttl"],
        GETUI_MAX_TTL_MS
    );
}

fn token() -> DevicePushToken {
    DevicePushToken {
        app_id: "app-a".to_string(),
        user_id: "user-1".to_string(),
        device_id: "ios-1".to_string(),
        platform: "ios".to_string(),
        provider: "getui".to_string(),
        token: "cid-1".to_string(),
        registration_id: "r1".to_string(),
        registered_at_ms: 1,
        app_bundle: "com.example.app".to_string(),
        ..Default::default()
    }
}

/// An Android device bound through Getui.
fn android_token() -> DevicePushToken {
    DevicePushToken {
        device_id: "android-1".to_string(),
        platform: "android".to_string(),
        ..token()
    }
}

struct FakeTokenRepository {
    removed: AtomicUsize,
}

#[async_trait::async_trait]
impl DeviceTokenRepository for FakeTokenRepository {
    async fn is_current(&self, _: &DevicePushToken) -> Result<bool, FlareError> {
        Ok(true)
    }
    async fn was_accepted(&self, _: &DevicePushToken, _: &PushTask) -> Result<bool, FlareError> {
        Ok(false)
    }
    async fn record_accepted(&self, _: &DevicePushToken, _: &PushTask) -> Result<(), FlareError> {
        Ok(())
    }
    async fn list_device_tokens(
        &self,
        _ctx: &Ctx,
        _app_id: &str,
        _user_id: &str,
        device_id: &str,
    ) -> Result<Vec<DevicePushToken>, FlareError> {
        Ok(vec![token()]
            .into_iter()
            .filter(|row| row.device_id == device_id)
            .collect())
    }

    async fn remove_device_token(
        &self,
        _ctx: &Ctx,
        _token: &DevicePushToken,
    ) -> Result<(), FlareError> {
        self.removed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

struct InvalidTargetPusher;

#[async_trait::async_trait]
impl GetuiPusher for InvalidTargetPusher {
    async fn push_single_cid(
        &self,
        _request: &GetuiPushRequest,
    ) -> Result<GetuiPushOutcome, FlareError> {
        Ok(GetuiPushOutcome::InvalidTarget)
    }
}

#[derive(Default)]
struct RecordingPusher {
    requests: std::sync::Mutex<Vec<GetuiPushRequest>>,
}

#[async_trait::async_trait]
impl GetuiPusher for RecordingPusher {
    async fn push_single_cid(
        &self,
        request: &GetuiPushRequest,
    ) -> Result<GetuiPushOutcome, FlareError> {
        self.requests.lock().unwrap().push(request.clone());
        Ok(GetuiPushOutcome::Delivered)
    }
}

fn recording_executor() -> (Arc<GetuiOfflinePushExecutor>, Arc<RecordingPusher>) {
    let pusher = Arc::new(RecordingPusher::default());
    let repo = Arc::new(FakeTokenRepository {
        removed: AtomicUsize::new(0),
    });
    (
        Arc::new(GetuiOfflinePushExecutor::new(
            repo,
            pusher.clone(),
            7_200_000,
            GetuiAndroidVendor::default(),
        )),
        pusher,
    )
}

#[tokio::test]
async fn a_task_only_reaches_the_getui_binding_of_its_device() {
    use crate::infrastructure::adapters::push_test_support::alert_payload;
    let (executor, pusher) = recording_executor();
    // Another device of the same user: its own task covers it, this one must not.
    let mut other = task(alert_payload());
    other.device_id = "android-2".to_string();
    deliver(&executor, &other).await.expect("deliver");
    assert!(pusher.requests.lock().unwrap().is_empty());

    deliver(&executor, &task(alert_payload()))
        .await
        .expect("deliver");
    let requests = pusher.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].cid, "cid-1");
}

#[tokio::test]
async fn tasks_with_nothing_to_show_are_acknowledged_without_calling_getui() {
    use crate::infrastructure::adapters::push_test_support::alert_payload;
    let (executor, pusher) = recording_executor();
    for (disposition, badge) in [
        (PushDisposition::BadgeOnly, Some(3)),
        (PushDisposition::BadgeOnly, None),
        (PushDisposition::Clear, Some(0)),
        (PushDisposition::Clear, None),
    ] {
        let mut envelope = task(alert_payload());
        envelope.disposition = disposition;
        envelope.badge = badge;
        deliver(&executor, &envelope).await.expect("deliver");
        assert!(request_for(&envelope).is_none());
    }
    assert!(pusher.requests.lock().unwrap().is_empty());

    let mut unspecified = task(alert_payload());
    unspecified.disposition = PushDisposition::Unspecified;
    let error = deliver(&executor, &unspecified).await.unwrap_err();
    assert!(!error.is_retryable());
}

/// A loud task: the transmission carries every client key with string values, the iOS
/// channel replaces by collapse id, and the Android vendor notification replaces by notify id.
#[test]
fn loud_request_carries_the_client_keys_and_the_override_identifiers() {
    let mut envelope = task(crate::infrastructure::adapters::push_test_support::alert_payload());
    envelope.collapse_key = COLLAPSE_KEY.to_string();
    envelope.thread_key = COLLAPSE_KEY.to_string();
    envelope.conversation_seq = 42;
    envelope.alert_class = AlertClass::Mention;
    let request = request_for(&envelope).expect("request");
    assert_eq!(
        Value::Object(request.payload.clone()),
        json!({
            "uid": "user-1",
            "app_id": "app-a",
            "conversation_id": "conv-1",
            "message_id": "msg-1",
            "seq": "42",
            "collapse_id": COLLAPSE_KEY,
            "thread_id": COLLAPSE_KEY,
            "disposition": "loud",
            "alert_class": "mention",
            "count": "1",
            "title": "新消息",
            "body": "[有人@你] 你收到一条新消息",
            "sound": "1",
            "vibrate": "1",
            "sender_id": "",
            "sender_name": "",
            "kind": "group",
            "route": "",
        })
    );
    assert!(request.vendor_notification);

    let body = build_getui_single_cid_body(&request);
    // The transmission is the same keys, as a JSON string; there is no notification message.
    let transmission: Value = serde_json::from_str(
        body["push_message"]["transmission"]
            .as_str()
            .expect("transmission string"),
    )
    .expect("transmission json");
    assert_eq!(transmission, Value::Object(request.payload.clone()));
    assert!(body["push_message"].get("notification").is_none());
    assert_eq!(
        body["push_channel"]["ios"]["payload"],
        body["push_message"]["transmission"]
    );
    assert_eq!(
        body["push_channel"]["ios"]["apns-collapse-id"],
        COLLAPSE_KEY
    );
    assert_eq!(
        body["push_channel"]["ios"]["aps"]["thread-id"],
        COLLAPSE_KEY
    );
    assert_eq!(
        body["push_channel"]["ios"]["aps"]["sound"],
        "flare_message_tone.caf"
    );
    let notify_id = getui_notify_id(COLLAPSE_KEY).expect("notify id");
    assert_eq!(
        body["push_channel"]["android"]["ups"]["notification"]["notify_id"],
        notify_id
    );
}

/// Reverses [`uri_encode`] the way Android's `Uri.decode` does.
fn uri_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap();
            decoded.push(u8::from_str_radix(hex, 16).unwrap());
            i += 3;
        } else {
            decoded.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(decoded).unwrap()
}

/// The Android vendor notification: title and body, a tap that opens the platform module's
/// open activity in the binding's package with the client keys as one JSON extra, and only
/// the configured options.
#[test]
fn android_vendor_notification_opens_the_app_with_the_payload() {
    let mut envelope = task(crate::infrastructure::adapters::push_test_support::alert_payload());
    envelope.device_id = "android-1".to_string();
    envelope.collapse_key = COLLAPSE_KEY.to_string();
    envelope.thread_key = COLLAPSE_KEY.to_string();
    envelope.conversation_seq = 7;
    let plan = push_plan(&envelope).expect("plan");
    let vendor = GetuiAndroidVendor {
        huawei_category: Some("IM".into()),
        xiaomi_channel_id: Some("100001".into()),
        xiaomi_template_id: Some("xm-direct".into()),
        vivo_category: Some("IM".into()),
        ..Default::default()
    };
    let request = build_getui_push_request(&envelope, &plan, &android_token(), &vendor, 7_200_000)
        .expect("request");
    let body = build_getui_single_cid_body(&request);
    let ups = &body["push_channel"]["android"]["ups"];
    assert_eq!(ups["notification"]["title"], "新消息");
    assert_eq!(ups["notification"]["body"], "你收到一条新消息");
    assert_eq!(ups["notification"]["click_type"], "intent");
    let mut options = ups["options"].clone();
    let xiaomi = options["XM"]
        .as_object_mut()
        .expect("xiaomi options")
        .remove("/extra.template_param")
        .expect("template variables");
    assert_eq!(
        options,
        json!({
            "HW": { "/message/android/category": "IM" },
            // A group chat without a group channel uses the direct one.
            "XM": { "/extra.channel_id": "100001", "/extra.template_id": "xm-direct" },
            "VV": { "/category": "IM" },
        })
    );
    // Neither sender nor content: Xiaomi gets the chat kind and the count, not the vague
    // phrase it lists as a violation.
    let xiaomi: Value = serde_json::from_str(xiaomi.as_str().expect("a JSON string"))
        .expect("template variables json");
    assert_eq!(
        xiaomi,
        json!({ "title": "群聊消息", "content": "1 条新消息，打开应用查看" })
    );
    let intent = ups["notification"]["intent"].as_str().expect("intent");
    let prefix = "intent://open#Intent;scheme=flarepush;launchFlags=0x14000000;\
                  component=com.example.app/com.flare.im.push.FlarePushOpenActivity;\
                  S.flare_push=";
    let extra = intent
        .strip_prefix(prefix)
        .and_then(|rest| rest.strip_suffix(";end"))
        .unwrap_or_else(|| panic!("{intent}"));
    // The extra is URI-encoded: no separator of the intent syntax leaks out of it.
    assert!(!extra.contains(';') && !extra.contains('='), "{extra}");
    let keys: Value = serde_json::from_str(&uri_decode(extra)).expect("payload json");
    let mut expected = Value::Object(request.payload.clone());
    let object = expected.as_object_mut().unwrap();
    // Routing does not need the text, and it would only lengthen the intent.
    object.remove("title");
    object.remove("body");
    assert_eq!(keys, expected);
    assert_eq!(keys["conversation_id"], "conv-1");
    assert_eq!(keys["seq"], "7");
    assert_eq!(keys["collapse_id"], COLLAPSE_KEY);

    // Without options none are sent.
    let request = build_getui_push_request(
        &envelope,
        &plan,
        &android_token(),
        &GetuiAndroidVendor::default(),
        7_200_000,
    )
    .expect("request");
    let body = build_getui_single_cid_body(&request);
    assert!(
        body["push_channel"]["android"]["ups"]
            .get("options")
            .is_none()
    );
}

/// The open activity lives in the binding's package, so a Getui binding without an app
/// bundle cannot be addressed: a terminal error, and Getui is not called.
#[tokio::test]
async fn a_getui_binding_without_an_app_bundle_is_terminal() {
    struct Bare(FakeTokenRepository);
    #[async_trait::async_trait]
    impl DeviceTokenRepository for Bare {
        async fn is_current(&self, token: &DevicePushToken) -> Result<bool, FlareError> {
            self.0.is_current(token).await
        }
        async fn was_accepted(
            &self,
            token: &DevicePushToken,
            task: &PushTask,
        ) -> Result<bool, FlareError> {
            self.0.was_accepted(token, task).await
        }
        async fn record_accepted(
            &self,
            token: &DevicePushToken,
            task: &PushTask,
        ) -> Result<(), FlareError> {
            self.0.record_accepted(token, task).await
        }
        async fn list_device_tokens(
            &self,
            ctx: &Ctx,
            app_id: &str,
            user_id: &str,
            device_id: &str,
        ) -> Result<Vec<DevicePushToken>, FlareError> {
            let mut rows = self
                .0
                .list_device_tokens(ctx, app_id, user_id, device_id)
                .await?;
            for row in &mut rows {
                row.app_bundle.clear();
            }
            Ok(rows)
        }
        async fn remove_device_token(
            &self,
            ctx: &Ctx,
            token: &DevicePushToken,
        ) -> Result<(), FlareError> {
            self.0.remove_device_token(ctx, token).await
        }
    }
    let pusher = Arc::new(RecordingPusher::default());
    let executor = Arc::new(GetuiOfflinePushExecutor::new(
        Arc::new(Bare(FakeTokenRepository {
            removed: AtomicUsize::new(0),
        })),
        pusher.clone(),
        7_200_000,
        GetuiAndroidVendor::default(),
    ));
    let error = deliver(
        &executor,
        &task(crate::infrastructure::adapters::push_test_support::alert_payload()),
    )
    .await
    .unwrap_err();
    assert!(!error.is_retryable());
    assert!(pusher.requests.lock().unwrap().is_empty());
}

#[test]
fn intent_extras_are_uri_encoded() {
    assert_eq!(uri_encode("c:ab-_.~"), "c%3Aab-_.~");
    assert_eq!(uri_encode("a;b=c d"), "a%3Bb%3Dc%20d");
    assert_eq!(uri_encode("群"), "%E7%BE%A4");
}

/// Android vendor options are short identifiers that come in the pairs the makers need;
/// anything else is a configuration error.
#[test]
fn android_vendor_options_are_validated() {
    assert!(GetuiAndroidVendor::default().validate().is_ok());
    for bad in ["", "I M", "x".repeat(65).as_str()] {
        for vendor in [
            GetuiAndroidVendor {
                oppo_channel_id: Some(bad.to_string()),
                ..Default::default()
            },
            GetuiAndroidVendor {
                oppo_private_template_id: Some(bad.to_string()),
                ..Default::default()
            },
            GetuiAndroidVendor {
                xiaomi_channel_id: Some("100001".into()),
                xiaomi_template_id: Some(bad.to_string()),
                ..Default::default()
            },
        ] {
            assert!(vendor.validate().is_err(), "{bad:?} {vendor:?}");
        }
    }
    let xiaomi = GetuiAndroidVendor {
        xiaomi_channel_id: Some("100001".into()),
        xiaomi_template_id: Some("xm-direct".into()),
        ..Default::default()
    };
    assert!(xiaomi.validate().is_ok());
    let group = GetuiAndroidVendor {
        xiaomi_group_channel_id: Some("100002".into()),
        xiaomi_group_template_id: Some("xm-group".into()),
        ..xiaomi.clone()
    };
    assert!(group.validate().is_ok());
    let oppo = GetuiAndroidVendor {
        oppo_private_template_id: Some("op-im".into()),
        oppo_notify_level: Some(16),
        ..Default::default()
    };
    assert!(oppo.validate().is_ok());
    for bad in [
        // A Xiaomi channel without its template, or a template without a channel.
        GetuiAndroidVendor {
            xiaomi_template_id: None,
            ..xiaomi.clone()
        },
        GetuiAndroidVendor {
            xiaomi_channel_id: None,
            ..xiaomi.clone()
        },
        // Group values need the direct ones they fall back to.
        GetuiAndroidVendor {
            xiaomi_group_channel_id: Some("100002".into()),
            ..Default::default()
        },
        GetuiAndroidVendor {
            xiaomi_group_template_id: Some("xm-group".into()),
            ..Default::default()
        },
        // A level OPPO does not know, or one without the template it applies to.
        GetuiAndroidVendor {
            oppo_notify_level: Some(3),
            ..oppo.clone()
        },
        GetuiAndroidVendor {
            oppo_notify_level: Some(2),
            ..Default::default()
        },
    ] {
        assert!(bad.validate().is_err(), "{bad:?}");
    }
    assert!(
        serde_json::from_value::<GetuiAndroidVendor>(json!({ "meizu_category": "IM" })).is_err()
    );
    assert!(
        serde_json::from_value::<GetuiAndroidVendor>(json!({ "oppo_notify_level": "2" })).is_err(),
        "the level is an integer"
    );
    let entry = GetuiAndroidVendor {
        badge_class: Some("com.flare.flare_im_flutter_app.MainActivity".into()),
        ..Default::default()
    };
    assert!(entry.validate().is_ok());
    let long = format!("com.example.{}", "a".repeat(244));
    for bad in [
        "MainActivity",
        "com.example.1Main",
        "com..Main",
        "com.example.Main Activity",
        "com.example.Main-Activity",
        long.as_str(),
    ] {
        let vendor = GetuiAndroidVendor {
            badge_class: Some(bad.to_string()),
            ..Default::default()
        };
        assert!(vendor.validate().is_err(), "{bad:?}");
    }
}

/// A chat with a sender and content: the conversation kind picks Xiaomi's channel and
/// template, the rendered text fills the Xiaomi and OPPO template variables (each cut to
/// its maker's limit), and the shared notification keeps within the smallest limits.
#[test]
fn chat_pushes_use_the_private_message_channels_and_templates_of_their_kind() {
    let vendor = GetuiAndroidVendor {
        xiaomi_channel_id: Some("100001".into()),
        xiaomi_template_id: Some("xm-direct".into()),
        xiaomi_group_channel_id: Some("100002".into()),
        xiaomi_group_template_id: Some("xm-group".into()),
        oppo_channel_id: Some("flare.messages.v2".into()),
        oppo_private_template_id: Some("op-im".into()),
        ..Default::default()
    };
    let long_title = "项".repeat(70);
    let long_body = "正".repeat(250);
    let options_for = |conversation_id: &str, title: &str, text: &str| {
        let mut envelope = task(
            crate::infrastructure::adapters::push_test_support::push_info_payload(title, text),
        );
        envelope.device_id = "android-1".to_string();
        envelope.conversation_id = conversation_id.to_string();
        let plan = push_plan(&envelope).expect("plan");
        let request =
            build_getui_push_request(&envelope, &plan, &android_token(), &vendor, 7_200_000)
                .expect("request");
        (request.clone(), build_getui_single_cid_body(&request))
    };
    let template_param = |body: &Value| -> Value {
        serde_json::from_str(
            body["push_channel"]["android"]["ups"]["options"]["XM"]["/extra.template_param"]
                .as_str()
                .expect("a JSON string"),
        )
        .expect("template variables json")
    };

    // A direct chat (conversation ids starting with 1 are direct).
    let (request, body) = options_for("1-conv", "小明", "今晚的方案我改好了");
    let options = &body["push_channel"]["android"]["ups"]["options"];
    assert_eq!(options["XM"]["/extra.channel_id"], "100001");
    assert_eq!(options["XM"]["/extra.template_id"], "xm-direct");
    assert_eq!(
        template_param(&body),
        json!({ "title": "小明", "content": "今晚的方案我改好了" })
    );
    assert_eq!(
        options["OP"],
        json!({
            "/channel_id": "flare.messages.v2",
            "/category": "IM",
            "/notify_level": 2,
            "/private_msg_template_id": "op-im",
            "/private_title_parameters": { "title": "小明" },
            "/private_content_parameters": { "content": "今晚的方案我改好了" },
            "/app_message_id": request.request_id,
        })
    );

    // A group chat uses the group channel and template.
    let (_, body) = options_for("conv-9", &long_title, &long_body);
    let options = &body["push_channel"]["android"]["ups"]["options"];
    assert_eq!(options["XM"]["/extra.channel_id"], "100002");
    assert_eq!(options["XM"]["/extra.template_id"], "xm-group");
    // Each maker's field is cut to its own limit, the ellipsis included; the shared
    // notification to the smallest one (vivo: title 40, body 100).
    let chars = |value: &Value| value.as_str().expect("text").chars().count();
    let xiaomi = template_param(&body);
    assert_eq!(
        (chars(&xiaomi["title"]), chars(&xiaomi["content"])),
        (50, 128)
    );
    assert!(xiaomi["title"].as_str().unwrap().ends_with('…'));
    assert_eq!(
        chars(&options["OP"]["/private_title_parameters"]["title"]),
        50
    );
    // OPPO takes 200: the server's own body limit (180) is lower.
    assert_eq!(
        chars(&options["OP"]["/private_content_parameters"]["content"]),
        180
    );
    let notification = &body["push_channel"]["android"]["ups"]["notification"];
    assert_eq!(
        (chars(&notification["title"]), chars(&notification["body"])),
        (40, 100)
    );
    assert_eq!((SHARED_TITLE_MAX, SHARED_BODY_MAX), (40, 100));
    // The transmission and the iOS channel keep the server's own limits (64 and 180).
    let alert = &body["push_channel"]["ios"]["aps"]["alert"];
    assert_eq!((chars(&alert["title"]), chars(&alert["body"])), (64, 180));
    assert_eq!(
        serde_json::from_str::<Value>(
            body["push_message"]["transmission"]
                .as_str()
                .expect("transmission")
        )
        .expect("transmission json")["title"],
        alert["title"]
    );

    // A notice (conversation ids starting with 4) is not chat: no private-message options.
    let (_, body) = options_for("4-system", "系统通知", "服务将于今晚升级");
    assert!(
        body["push_channel"]["android"]["ups"]
            .get("options")
            .is_none()
    );
}

/// X3: with sound turned off the vendor notification is filed as silent where the maker takes
/// it per push (Huawei and Honor importance LOW, OPPO notify_level 1); with sound on the
/// configured values go out unchanged. vivo's category stays as configured either way.
#[test]
fn a_sound_off_push_files_the_vendor_notification_as_silent() {
    let vendor = GetuiAndroidVendor {
        huawei_category: Some("IM".into()),
        honor_importance: Some("NORMAL".into()),
        oppo_private_template_id: Some("op-im".into()),
        oppo_notify_level: Some(16),
        vivo_category: Some("IM".into()),
        ..Default::default()
    };
    let options = |sound: bool| {
        let mut envelope = task(
            crate::infrastructure::adapters::push_test_support::push_info_payload("小明", "明天见"),
        );
        envelope.device_id = "android-1".to_string();
        envelope.conversation_id = "1-conv".to_string();
        envelope.sound = Some(sound);
        let plan = push_plan(&envelope).expect("plan");
        let request =
            build_getui_push_request(&envelope, &plan, &android_token(), &vendor, 7_200_000)
                .expect("request");
        assert_eq!(request.play_sound, sound);
        build_getui_single_cid_body(&request)["push_channel"]["android"]["ups"]["options"].clone()
    };

    let loud = options(true);
    assert_eq!(loud["HW"], json!({ "/message/android/category": "IM" }));
    assert_eq!(
        loud["HO"],
        json!({ "/android/notification/importance": "NORMAL" })
    );
    assert_eq!(loud["OP"]["/notify_level"], 16);

    let silent = options(false);
    assert_eq!(
        silent["HW"],
        json!({
            "/message/android/category": "IM",
            "/message/android/notification/importance": "LOW",
        })
    );
    assert_eq!(
        silent["HO"],
        json!({ "/android/notification/importance": "LOW" })
    );
    assert_eq!(silent["OP"]["/notify_level"], 1);
    assert_eq!(silent["OP"]["/category"], "IM");
    assert_eq!(silent["VV"], loud["VV"]);
}

/// Huawei and Honor get the router's absolute badge on the entry Activity (`set_num`, `setNum`),
/// capped at 99. Without a number, with 0, or without the class neither goes out: the class
/// alone would add one.
#[test]
fn huawei_and_honor_set_the_badge_number_on_the_entry_activity() {
    let class = "com.flare.flare_im_flutter_app.MainActivity";
    let options = |badge_class: Option<&str>, badge: Option<u32>| {
        let vendor = GetuiAndroidVendor {
            badge_class: badge_class.map(str::to_string),
            ..Default::default()
        };
        let mut envelope = task(
            crate::infrastructure::adapters::push_test_support::push_info_payload("小明", "明天见"),
        );
        envelope.device_id = "android-1".to_string();
        envelope.conversation_id = "1-conv".to_string();
        envelope.badge = badge;
        let plan = push_plan(&envelope).expect("plan");
        let request =
            build_getui_push_request(&envelope, &plan, &android_token(), &vendor, 7_200_000)
                .expect("request");
        build_getui_single_cid_body(&request)["push_channel"]["android"]["ups"]["options"].clone()
    };

    let five = options(Some(class), Some(5));
    assert_eq!(
        five["HW"],
        json!({
            "/message/android/notification/badge/class": class,
            "/message/android/notification/badge/set_num": 5,
        })
    );
    assert_eq!(
        five["HO"],
        json!({
            "/android/notification/badge/badgeClass": class,
            "/android/notification/badge/setNum": 5,
        })
    );
    let many = options(Some(class), Some(150));
    assert_eq!(
        many["HW"]["/message/android/notification/badge/set_num"],
        99
    );
    assert_eq!(many["HO"]["/android/notification/badge/setNum"], 99);
    for (badge_class, badge) in [(Some(class), None), (Some(class), Some(0)), (None, Some(5))] {
        let options = options(badge_class, badge);
        assert!(
            options.get("HW").is_none() && options.get("HO").is_none(),
            "{badge_class:?} {badge:?}: {options}"
        );
    }
}

/// Xiaomi refuses emoji and other `\p{So}` symbols in template variables: they are dropped
/// whole (with the joiners, selectors and modifiers of their sequences), whitespace is
/// collapsed, and a value left empty takes the fallback. Other text is kept.
#[test]
fn xiaomi_template_values_drop_emoji_and_symbols() {
    assert_eq!(xiaomi_param("好的👍 明天见", "x", 128), "好的 明天见");
    assert_eq!(
        xiaomi_param("小明 👨\u{200D}👩\u{200D}👧 ❤\u{FE0F} ok", "x", 128),
        "小明 ok"
    );
    assert_eq!(xiaomi_param("1\u{FE0F}\u{20E3} 🇨🇳 ©", "x", 128), "x");
    assert_eq!(
        xiaomi_param("👍🏽", "2 条新消息，打开应用查看", 128),
        "2 条新消息，打开应用查看"
    );
    assert_eq!(
        xiaomi_param("[有人@你] 今晚 7:30 开会…", "x", 128),
        "[有人@你] 今晚 7:30 开会…"
    );
    let long = format!("{}😀{}", "字".repeat(30), "字".repeat(30));
    let cut = xiaomi_param(&long, "x", 50);
    assert_eq!(cut, format!("{}…", "字".repeat(49)));
    assert!(!XIAOMI_REFUSED.is_match(&cut));

    // Through the request: only Xiaomi's parameters lose the emoji.
    let vendor = GetuiAndroidVendor {
        xiaomi_channel_id: Some("100001".into()),
        xiaomi_template_id: Some("xm-direct".into()),
        oppo_private_template_id: Some("op-im".into()),
        ..Default::default()
    };
    let mut envelope = task(
        crate::infrastructure::adapters::push_test_support::push_info_payload("小明🌸", "好的👍"),
    );
    envelope.conversation_id = "1-conv".into();
    let plan = push_plan(&envelope).expect("plan");
    let request = build_getui_push_request(&envelope, &plan, &android_token(), &vendor, 7_200_000)
        .expect("request");
    let xiaomi: Value = serde_json::from_str(
        request.vendor_options["XM"]["/extra.template_param"]
            .as_str()
            .expect("a JSON string"),
    )
    .expect("template variables json");
    assert_eq!(xiaomi, json!({ "title": "小明", "content": "好的" }));
    assert_eq!(
        request.vendor_options["OP"]["/private_content_parameters"]["content"],
        "好的👍"
    );
    assert_eq!(request.body, "好的👍");
}

/// The Xiaomi wording for alerts that show neither sender nor content names the chat kind
/// and the count, in the binding's language; the other makers keep the generic text.
#[test]
fn xiaomi_gets_a_specific_wording_when_nothing_can_be_shown() {
    assert_eq!(
        xiaomi_concealed_text(Lang::Zh, ChatKind::Direct, 3),
        AlertText {
            title: "私聊消息".into(),
            body: "3 条新消息，打开应用查看".into(),
        }
    );
    assert_eq!(
        xiaomi_concealed_text(Lang::Zh, ChatKind::Group, 120).body,
        "99+ 条新消息，打开应用查看"
    );
    assert_eq!(
        xiaomi_concealed_text(Lang::En, ChatKind::Group, 0),
        AlertText {
            title: "Group message".into(),
            body: "1 new message, open the app to read it".into(),
        }
    );
    assert_eq!(
        xiaomi_concealed_text(Lang::En, ChatKind::Direct, 4).body,
        "4 new messages, open the app to read them"
    );

    let vendor = GetuiAndroidVendor {
        xiaomi_channel_id: Some("100001".into()),
        xiaomi_template_id: Some("xm-direct".into()),
        oppo_private_template_id: Some("op-im".into()),
        ..Default::default()
    };
    let mut envelope = mention_task(NotificationPreview::Hidden);
    envelope.conversation_id = "1-conv".into();
    envelope.count = 2;
    let plan = push_plan(&envelope).expect("plan");
    let request = build_getui_push_request(&envelope, &plan, &token_in("en"), &vendor, 7_200_000)
        .expect("request");
    assert_eq!(request.title, "[2 messages] New message");
    let options = &request.vendor_options;
    let xiaomi: Value = serde_json::from_str(
        options["XM"]["/extra.template_param"]
            .as_str()
            .expect("a JSON string"),
    )
    .expect("template variables json");
    assert_eq!(
        xiaomi,
        json!({
            "title": "Direct message",
            "content": "2 new messages, open the app to read them",
        })
    );
    assert_eq!(
        options["OP"]["/private_content_parameters"]["content"],
        "You have a new message"
    );
    // Sender only shows the sender: not generic, Xiaomi gets the rendered text.
    let mut envelope = mention_task(NotificationPreview::SenderOnly);
    envelope.conversation_id = "1-conv".into();
    let plan = push_plan(&envelope).expect("plan");
    let request =
        build_getui_push_request(&envelope, &plan, &token_in("zh-CN"), &vendor, 7_200_000)
            .expect("request");
    let xiaomi: Value = serde_json::from_str(
        request.vendor_options["XM"]["/extra.template_param"]
            .as_str()
            .expect("a JSON string"),
    )
    .expect("template variables json");
    assert_eq!(
        xiaomi,
        json!({ "title": "小明", "content": "[有人@你] 发来一条消息" })
    );
    // Quiet updates carry no vendor notification, so no options either.
    let mut quiet = mention_task(NotificationPreview::Full);
    quiet.disposition = PushDisposition::Quiet;
    let plan = push_plan(&quiet).expect("plan");
    let request = build_getui_push_request(&quiet, &plan, &token_in("zh-CN"), &vendor, 7_200_000)
        .expect("request");
    assert!(request.vendor_options.is_empty());
}

/// A quiet update must land on the notification it refreshes and must not ring again.
/// It reaches Android through the transmission alone: most makers cannot replace a
/// notification silently.
#[test]
fn quiet_and_recall_updates_override_the_same_notification_without_sound() {
    let loud = {
        let mut envelope =
            task(crate::infrastructure::adapters::push_test_support::alert_payload());
        envelope.collapse_key = COLLAPSE_KEY.to_string();
        envelope
    };
    let loud_body = build_getui_single_cid_body(&request_for(&loud).expect("request"));
    for (disposition, name) in [
        (PushDisposition::Quiet, "quiet"),
        (PushDisposition::RecallReplace, "recall_replace"),
    ] {
        let mut envelope = loud.clone();
        envelope.disposition = disposition;
        envelope.count = 4;
        envelope.badge = Some(11);
        let request = request_for(&envelope).expect("request");
        assert_eq!(request.title, "[4条] 新消息");
        assert_eq!(request.payload["disposition"], name);
        assert_eq!(request.payload["count"], "4");
        assert_eq!(request.payload["badge"], "11");
        assert_eq!(request.payload["sound"], "0");
        assert_eq!(request.payload["vibrate"], "0");
        assert!(!request.vendor_notification);
        let body = build_getui_single_cid_body(&request);
        assert!(body["push_channel"].get("android").is_none());
        assert_eq!(
            body["push_channel"]["ios"]["apns-collapse-id"],
            loud_body["push_channel"]["ios"]["apns-collapse-id"]
        );
        assert!(body["push_channel"]["ios"]["aps"]["sound"].is_null());
        // The router's absolute badge replaces the per-message increment.
        assert_eq!(body["push_channel"]["ios"]["auto_badge"], "11");
    }
    let mut recalled = loud.clone();
    recalled.disposition = PushDisposition::RecallReplace;
    assert_eq!(
        request_for(&recalled).expect("request").body,
        "撤回了一条消息"
    );
    let mut digest = loud.clone();
    digest.disposition = PushDisposition::Digest;
    assert!(request_for(&digest).expect("request").vendor_notification);
}

#[test]
fn notify_id_is_a_stable_positive_i32() {
    assert_eq!(getui_notify_id(""), None);
    let id = getui_notify_id(COLLAPSE_KEY).expect("notify id");
    assert!(id > 0);
    assert_eq!(Some(id), getui_notify_id(COLLAPSE_KEY));
    assert_ne!(
        Some(id),
        getui_notify_id("c:fedcba9876543210fedcba9876543210")
    );
    // No collapse key, no override identifier: unrelated notifications must not replace
    // each other.
    let body = build_getui_single_cid_body(
        &request_for(&task(
            crate::infrastructure::adapters::push_test_support::alert_payload(),
        ))
        .expect("request"),
    );
    assert!(
        body["push_channel"]["android"]["ups"]["notification"]
            .get("notify_id")
            .is_none()
    );
    assert!(
        body["push_channel"]["ios"]
            .get("apns-collapse-id")
            .is_none()
    );
    assert!(
        body["push_channel"]["ios"]["aps"]
            .get("thread-id")
            .is_none()
    );
}

#[test]
fn auth_sign_matches_getui_formula() {
    let sign = getui_auth_sign("app-key", "1710000000000", "secret");
    let mut hasher = Sha256::new();
    hasher.update(b"app-key1710000000000secret");
    assert_eq!(sign, hex::encode(hasher.finalize()));
}

#[test]
fn request_id_is_stable_and_getui_sized() {
    let envelope = task(Vec::new());

    let id = getui_request_id(&envelope, &token());

    assert_eq!(id.len(), 32);
    assert_eq!(id, getui_request_id(&envelope, &token()));

    // Getui drops a repeated request_id: a later task about the same message needs its own.
    let mut refreshed = envelope.clone();
    refreshed.disposition = PushDisposition::Quiet;
    refreshed.count = 2;
    let mut recalled = envelope.clone();
    recalled.disposition = PushDisposition::RecallReplace;
    let mut keyed = envelope.clone();
    keyed.idempotency_key = "key-1".to_string();
    for other in [&refreshed, &recalled, &keyed] {
        let other_id = getui_request_id(other, &token());
        assert_eq!(other_id.len(), 32);
        assert_ne!(id, other_id);
    }
}

#[test]
fn single_cid_body_uses_official_shape() {
    let mut payload = Map::new();
    payload.insert("conversation_id".into(), json!("conv-1"));
    let request = GetuiPushRequest {
        cid: "cid-1".to_string(),
        request_id: "flare-request-1".to_string(),
        title: "Flare IM".to_string(),
        body: "你收到一条新消息".to_string(),
        payload,
        ttl_ms: 7_200_000,
        play_sound: true,
        show_badge: true,
        ..bare_request()
    };

    let body = build_getui_single_cid_body(&request);

    assert_eq!(body["request_id"], "flare-request-1");
    assert_eq!(body["settings"]["ttl"], 7_200_000);
    assert_eq!(body["audience"]["cid"][0], "cid-1");
    assert_eq!(
        body["push_message"]["transmission"],
        r#"{"conversation_id":"conv-1"}"#
    );
    assert_eq!(body["push_channel"]["ios"]["type"], "notify");
    assert_eq!(body["push_channel"]["ios"]["auto_badge"], "+1");
    assert_eq!(
        body["push_channel"]["harmony"]["notification"]["title"],
        "Flare IM"
    );
}

#[test]
fn invalid_target_business_error_is_cleanup_signal() {
    assert!(is_invalid_target_business_error(
        20_001,
        "target user is invalid"
    ));
    assert!(!is_invalid_target_business_error(
        20_001,
        "appid not match cid"
    ));
    assert!(!is_invalid_target_business_error(
        20_001,
        "title can not be empty"
    ));
    assert!(!is_invalid_target_business_error(10_001, "token错误/失效"));
}

#[tokio::test]
async fn invalid_getui_target_removes_device_token_and_acks_task() {
    let repo = Arc::new(FakeTokenRepository {
        removed: AtomicUsize::new(0),
    });
    let executor = Arc::new(GetuiOfflinePushExecutor::new(
        repo.clone(),
        Arc::new(InvalidTargetPusher),
        7_200_000,
        GetuiAndroidVendor::default(),
    ));
    let envelope = task(crate::infrastructure::adapters::push_test_support::alert_payload());

    deliver(&executor, &envelope).await.expect("deliver");

    assert_eq!(repo.removed.load(Ordering::SeqCst), 1);
}

#[test]
fn message_offline_push_info_drives_display() {
    let push = PushMessageRequest {
        user_ids: vec!["user-1".to_string()],
        messages: vec![Message {
            offline_push_info: Some(OfflinePushInfo {
                title: "标题".to_string(),
                body: "正文".to_string(),
                sound: "default".to_string(),
                badge: true,
                payload: String::new(),
            }),
            ..Default::default()
        }],
        options: None,
    };
    let request = request_for(&task(push.encode_to_vec())).expect("request");

    assert_eq!(request.title, "标题");
    assert_eq!(request.body, "正文");
    assert!(request.play_sound);
    // No absolute badge from the router: a message that counts toward the badge adds one.
    let body = build_getui_single_cid_body(&request);
    assert_eq!(body["push_channel"]["ios"]["auto_badge"], "+1");
}

#[test]
fn e2ee_message_ignores_plain_offline_push_info() {
    let push = PushMessageRequest {
        user_ids: vec!["user-1".to_string()],
        messages: vec![Message {
            content: Some(MessageContent {
                content: Some(MessageContentVariant::Placeholder(PlaceholderContent {
                    reason: E2EE_PLACEHOLDER_REASON.to_string(),
                    payload: vec![1, 2, 3],
                    fallback_text: "[Encrypted message]".to_string(),
                    attributes: Default::default(),
                })),
            }),
            offline_push_info: Some(OfflinePushInfo {
                title: "secret-title".to_string(),
                body: "secret-body".to_string(),
                sound: "default".to_string(),
                badge: true,
                payload: String::new(),
            }),
            ..Default::default()
        }],
        options: None,
    };

    let request = request_for(&task(push.encode_to_vec())).expect("request");

    assert_eq!(request.title, "新消息");
    assert_eq!(request.body, "你收到一条新消息");
}

#[test]
fn redacted_message_ignores_plain_offline_push_info() {
    let push = PushMessageRequest {
        user_ids: vec!["user-1".to_string()],
        messages: vec![Message {
            retention_state: Some(MessageRetentionState {
                content_visibility: ContentVisibility::Redacted as i32,
                ..Default::default()
            }),
            offline_push_info: Some(OfflinePushInfo {
                title: "redacted-title".to_string(),
                body: "redacted-body".to_string(),
                sound: "default".to_string(),
                badge: true,
                payload: String::new(),
            }),
            ..Default::default()
        }],
        options: None,
    };

    let request = request_for(&task(push.encode_to_vec())).expect("request");

    assert_eq!(request.title, "新消息");
    assert_eq!(request.body, "你收到一条新消息");

    // A recall replacement of hidden content keeps the generic title as well.
    let mut recalled = task(push.encode_to_vec());
    recalled.disposition = PushDisposition::RecallReplace;
    let request = request_for(&recalled).expect("request");
    assert_eq!(request.title, "新消息");
    assert_eq!(request.body, "撤回了一条消息");
}

/// A message whose sender filled in a title and a body, mentioning the recipient.
fn mention_task(preview: NotificationPreview) -> PushTask {
    PushTask {
        alert_class: AlertClass::Mention,
        preview,
        ..task(
            crate::infrastructure::adapters::push_test_support::push_info_payload(
                "小明",
                "今晚的方案我改好了",
            ),
        )
    }
}

fn token_in(locale: &str) -> DevicePushToken {
    DevicePushToken {
        locale: locale.to_string(),
        ..android_token()
    }
}

/// Every rendering of the text (the request, the transmission, the Android vendor
/// notification, the iOS channel) follows the binding's language and the preview setting.
#[test]
fn text_follows_the_binding_language_and_the_preview_setting() {
    for (preview, locale, title, text) in [
        (
            NotificationPreview::Unspecified,
            "",
            "小明",
            "[有人@你] 今晚的方案我改好了",
        ),
        (
            NotificationPreview::Full,
            "en-US",
            "小明",
            "[Mentioned you] 今晚的方案我改好了",
        ),
        (
            NotificationPreview::SenderOnly,
            "zh_CN",
            "小明",
            "[有人@你] 发来一条消息",
        ),
        (
            NotificationPreview::SenderOnly,
            "fr-FR",
            "小明",
            "[Mentioned you] sent you a message",
        ),
        (
            NotificationPreview::Hidden,
            "zh-Hant",
            "新消息",
            "你收到一条新消息",
        ),
        (
            NotificationPreview::Hidden,
            "en",
            "New message",
            "You have a new message",
        ),
    ] {
        let envelope = mention_task(preview);
        let plan = push_plan(&envelope).expect("plan");
        let request = build_getui_push_request(
            &envelope,
            &plan,
            &token_in(locale),
            &GetuiAndroidVendor::default(),
            7_200_000,
        )
        .expect("request");
        let context = format!("{preview:?} {locale:?}");
        assert_eq!(
            (request.title.as_str(), request.body.as_str()),
            (title, text),
            "{context}"
        );
        assert_eq!(request.payload["title"], title, "{context}");
        assert_eq!(request.payload["body"], text, "{context}");
        let body = build_getui_single_cid_body(&request);
        let ups = &body["push_channel"]["android"]["ups"]["notification"];
        assert_eq!(
            (ups["title"].as_str(), ups["body"].as_str()),
            (Some(title), Some(text))
        );
        let alert = &body["push_channel"]["ios"]["aps"]["alert"];
        assert_eq!(alert, &json!({ "title": title, "body": text }), "{context}");
    }

    // Recall replacements and digests use the binding's language too.
    let mut recalled = mention_task(NotificationPreview::Full);
    recalled.disposition = PushDisposition::RecallReplace;
    let plan = push_plan(&recalled).expect("plan");
    let request = build_getui_push_request(
        &recalled,
        &plan,
        &token_in("en"),
        &GetuiAndroidVendor::default(),
        7_200_000,
    )
    .expect("request");
    assert_eq!(
        (request.title.as_str(), request.body.as_str()),
        ("小明", "Message recalled")
    );
    let mut digest = task(Vec::new());
    digest.disposition = PushDisposition::Digest;
    digest.count = 30;
    digest.digest_conversations = 6;
    let plan = push_plan(&digest).expect("plan");
    let request = build_getui_push_request(
        &digest,
        &plan,
        &token_in("zh-CN"),
        &GetuiAndroidVendor::default(),
        7_200_000,
    )
    .expect("request");
    assert_eq!(request.title, "新消息");
    assert_eq!(request.body, "6 个会话有 30 条新消息");
    assert!(request.vendor_notification);
}

/// The executor renders with the language of the binding it delivers to.
#[tokio::test]
async fn delivery_renders_in_the_language_of_the_binding() {
    struct English(FakeTokenRepository);
    #[async_trait::async_trait]
    impl DeviceTokenRepository for English {
        async fn is_current(&self, token: &DevicePushToken) -> Result<bool, FlareError> {
            self.0.is_current(token).await
        }
        async fn was_accepted(
            &self,
            token: &DevicePushToken,
            task: &PushTask,
        ) -> Result<bool, FlareError> {
            self.0.was_accepted(token, task).await
        }
        async fn record_accepted(
            &self,
            token: &DevicePushToken,
            task: &PushTask,
        ) -> Result<(), FlareError> {
            self.0.record_accepted(token, task).await
        }
        async fn list_device_tokens(
            &self,
            ctx: &Ctx,
            app_id: &str,
            user_id: &str,
            device_id: &str,
        ) -> Result<Vec<DevicePushToken>, FlareError> {
            let mut rows = self
                .0
                .list_device_tokens(ctx, app_id, user_id, device_id)
                .await?;
            for row in &mut rows {
                row.locale = "en-US".to_string();
            }
            Ok(rows)
        }
        async fn remove_device_token(
            &self,
            ctx: &Ctx,
            token: &DevicePushToken,
        ) -> Result<(), FlareError> {
            self.0.remove_device_token(ctx, token).await
        }
    }
    let pusher = Arc::new(RecordingPusher::default());
    let executor = Arc::new(GetuiOfflinePushExecutor::new(
        Arc::new(English(FakeTokenRepository {
            removed: AtomicUsize::new(0),
        })),
        pusher.clone(),
        7_200_000,
        GetuiAndroidVendor::default(),
    ));
    deliver(&executor, &mention_task(NotificationPreview::SenderOnly))
        .await
        .expect("deliver");
    let requests = pusher.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].title, "小明");
    assert_eq!(requests[0].body, "[Mentioned you] sent you a message");
}

/// Real push to the Getui sandbox. `cargo test -- --ignored` fails when the
/// variables below are missing instead of counting as passed.
#[tokio::test]
#[ignore = "requires FLARE_CORE_PUSH_WORKER_GETUI_APP_ID/APP_KEY/MASTER_SECRET/SANDBOX_CID for the Getui sandbox"]
async fn getui_sandbox_push() {
    let app_id = required_env("FLARE_CORE_PUSH_WORKER_GETUI_APP_ID");
    let app_key = required_env("FLARE_CORE_PUSH_WORKER_GETUI_APP_KEY");
    let master_secret = required_env("FLARE_CORE_PUSH_WORKER_GETUI_MASTER_SECRET");
    let cid = required_env("FLARE_CORE_PUSH_WORKER_GETUI_SANDBOX_CID");
    let base_url = std::env::var("FLARE_CORE_PUSH_WORKER_GETUI_BASE_URL").ok();
    let client = GetuiClient::new(
        GetuiConfig::new(app_id, app_key, master_secret, base_url, 7_200_000, 5_000)
            .expect("getui config"),
    )
    .expect("getui client");
    let mut payload = Map::new();
    payload.insert("kind".into(), json!("getui_sandbox_verification"));
    let optional = |name: &str| std::env::var(name).ok().filter(|v| !v.trim().is_empty());
    let vendor = GetuiAndroidVendor {
        huawei_category: Some("IM".into()),
        honor_importance: Some("NORMAL".into()),
        vivo_category: Some("IM".into()),
        // The private-message channels and templates are the app's own: set them to
        // exercise the Xiaomi and OPPO options as well.
        xiaomi_channel_id: optional("FLARE_CORE_PUSH_WORKER_GETUI_SANDBOX_XIAOMI_CHANNEL_ID"),
        xiaomi_template_id: optional("FLARE_CORE_PUSH_WORKER_GETUI_SANDBOX_XIAOMI_TEMPLATE_ID"),
        oppo_private_template_id: optional("FLARE_CORE_PUSH_WORKER_GETUI_SANDBOX_OPPO_TEMPLATE_ID"),
        ..Default::default()
    };
    vendor.validate().expect("sandbox vendor options");
    let request_id = sandbox_request_id();
    let text = AlertText {
        title: "Flare IM".to_string(),
        body: "Getui sandbox push verification".to_string(),
    };
    let request = GetuiPushRequest {
        cid,
        vendor_options: vendor_options(
            &vendor,
            ChatKind::Direct,
            true,
            &text,
            &text,
            &text,
            &request_id,
        ),
        request_id,
        title: text.title.clone(),
        body: text.body.clone(),
        payload,
        ttl_ms: 7_200_000,
        play_sound: true,
        show_badge: true,
        // Exercises the override, grouping and Android vendor-channel fields against the
        // real API: a field name Getui does not accept fails here instead of in production.
        collapse_key: "c:getui-sandbox-verification".to_string(),
        thread_key: "c:getui-sandbox-verification".to_string(),
        badge: Some(1),
        vendor_notification: true,
        app_bundle: std::env::var("FLARE_CORE_PUSH_WORKER_GETUI_SANDBOX_APP_BUNDLE")
            .unwrap_or_default(),
    };

    let outcome = client.push_single_cid(&request).await.expect("push");

    assert_eq!(outcome, GetuiPushOutcome::Delivered);
}

fn required_env(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is required"))
}

fn sandbox_request_id() -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"flare-getui-sandbox");
    hasher.update(now_ms().to_string().as_bytes());
    let digest = hex::encode(hasher.finalize());
    format!("f{}", &digest[..31])
}
