//! 员工测试推送的规划。

use super::*;
use crate::domain::aggregate::TestPushTarget;
use flare_im_core_contracts::domain::push_task::TEST_TASK_HEADER;

fn test_envelope(users: &[&str], device_ids: &[&str]) -> PushEnvelope {
    PushEnvelope {
        envelope_id: "push-test-1".into(),
        app_id: "app-a".into(),
        target_type: PushTargetType::Users,
        target_user_ids: users.iter().map(|user| user.to_string()).collect(),
        priority: 9,
        content: Some(PushEnvelopeContent {
            kind: PushTaskPayloadKind::Notification,
            message_id: "push-test-1".into(),
            gateway_request: fixtures::notification_request(users),
        }),
        test: Some(TestPushTarget {
            device_ids: device_ids.iter().map(|device| device.to_string()).collect(),
        }),
        ..Default::default()
    }
}

/// 电脑在线、手机和平板都有绑定：两台各得一条带测试标记的离线任务，电脑在线也不发在线任务。
#[tokio::test]
async fn a_test_push_plans_one_task_per_binding_regardless_of_presence() {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability::of(&[(
            "alice",
            "alice-desktop alice-phone",
            "",
        )])),
        Arc::new(MockDeviceBindings::of(&[(
            "alice",
            "alice-phone alice-tablet",
        )])),
        publisher.clone(),
    );
    let before = now_millis();
    handler
        .handle_push_envelope(&app_ctx(), test_envelope(&["alice"], &[]))
        .await
        .expect("planned");

    assert!(publisher.online.lock().unwrap().is_empty());
    let tasks = publisher.offline_with_lanes();
    let mut devices: Vec<_> = tasks
        .iter()
        .map(|(task, _)| task.device_id.clone())
        .collect();
    devices.sort();
    assert_eq!(devices, vec!["alice-phone", "alice-tablet"]);
    for (task, lane) in &tasks {
        assert!(task.is_test(), "{task:?}");
        assert_eq!(
            task.headers.get(TEST_TASK_HEADER).map(String::as_str),
            Some("1")
        );
        assert_eq!(task.message_id, "push-test-1");
        assert_eq!(task.disposition, PushDisposition::Loud);
        assert_eq!(task.alert_class, AlertClass::Normal);
        assert!(task.collapse_key.is_empty());
        assert_eq!(*lane, OfflineLane::Direct);
        let expire_at = task.expire_at.expect("expiry");
        assert!(expire_at > before && expire_at <= now_millis() + 60_000);
    }
    assert_ne!(tasks[0].0.idempotency_key, tasks[1].0.idempotency_key);
}

/// 点名一台设备时只给它规划；点名的设备没有绑定时什么都不发。
#[tokio::test]
async fn a_named_device_gets_the_only_task() {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability::default()),
        Arc::new(MockDeviceBindings::of(&[(
            "alice",
            "alice-phone alice-tablet",
        )])),
        publisher.clone(),
    );
    handler
        .handle_push_envelope(&app_ctx(), test_envelope(&["alice"], &["alice-tablet"]))
        .await
        .expect("planned");
    let tasks = offline_tasks(&publisher);
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].device_id, "alice-tablet");

    handler
        .handle_push_envelope(&app_ctx(), test_envelope(&["alice"], &["someone-else"]))
        .await
        .expect("nothing to plan");
    assert_eq!(offline_tasks(&publisher).len(), 1);
}

/// 测试推送只给一个用户。
#[tokio::test]
async fn a_test_push_to_several_users_is_rejected() {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability::default()),
        Arc::new(MockDeviceBindings::default()),
        publisher.clone(),
    );
    let error = handler
        .handle_push_envelope(&app_ctx(), test_envelope(&["alice", "bob"], &[]))
        .await
        .expect_err("rejected");
    assert_eq!(error.code(), Some(ErrorCode::InvalidParameter));
    assert!(offline_tasks(&publisher).is_empty());
}
