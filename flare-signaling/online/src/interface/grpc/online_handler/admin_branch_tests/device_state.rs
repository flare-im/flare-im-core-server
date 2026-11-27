//! 设备状态上报与设备列表。

use super::*;

/// 网关替 `user` 签的用户上下文（`request_id` 是物理连接 ID）。
pub(super) fn user_ctx<T>(payload: T, tenant: &str, user: &str, connection: &str) -> Request<T> {
    let identity = SignedContextIdentity::new(SignedActorType::User, user, tenant, connection)
        .with_credential_id("signaling-gateway");
    let token = SignedContextSigner::from_private_key(&pem(GATEWAY_KEY).0)
        .unwrap()
        .sign(&identity)
        .unwrap();
    with_ctx(payload, &token)
}

pub(super) fn device_state_handler(repo: Arc<TenantSessions>) -> Handler {
    let verifier = SignedContextVerifier::from_public_key(&pem(GATEWAY_KEY).1).unwrap();
    handler(repo, true).with_identity_verifier(Some(verifier))
}

pub(super) fn state_report(
    user: &str,
    session: &str,
    app_state: ProtoAppState,
    attention: ProtoAttention,
    badge: u32,
) -> ReportDeviceStateRequest {
    ReportDeviceStateRequest {
        user_id: user.to_string(),
        conversation_id: session.to_string(),
        app_state: app_state as i32,
        attention: attention as i32,
        badge,
    }
}

/// 以 `state` 建连，返回会话 ID。
pub(super) async fn login_with_state(
    online: &Handler,
    tenant: &str,
    user: &str,
    app_state: ProtoAppState,
    attention: ProtoAttention,
) -> String {
    let login = online
        .handle_login(user_ctx(
            LoginRequest {
                user_id: user.to_string(),
                device_id: "phone".to_string(),
                device_platform: "ios".to_string(),
                desired_conflict_strategy: DeviceConflictStrategy::Coexist as i32,
                metadata: HashMap::from([("connection_id".to_string(), "physical-1".to_string())]),
                app_state: app_state as i32,
                attention: attention as i32,
                ..Default::default()
            },
            tenant,
            user,
            "physical-1",
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(login.success);
    login.conversation_id
}

pub(super) async fn only_device(online: &Handler, tenant: &str, user: &str) -> DeviceInfo {
    let mut devices = online
        .handle_list_user_devices(user_ctx(
            ListUserDevicesRequest {
                user_id: user.to_string(),
            },
            tenant,
            user,
            "physical-1",
        ))
        .await
        .unwrap()
        .into_inner()
        .devices;
    assert_eq!(devices.len(), 1);
    devices.remove(0)
}

pub(super) fn since(device: &DeviceInfo) -> (i64, i32) {
    let at = device.state_since.as_ref().unwrap();
    (at.seconds, at.nanos)
}

/// 建连带来的状态是初始状态；之后的上报整体覆盖应用状态、注意力与角标，设备列表读到的就是
/// 最近一次上报。进入当前应用状态的时刻只在应用状态变化时前移。
#[tokio::test]
pub(super) async fn a_device_state_report_is_what_the_device_list_shows() {
    let online = device_state_handler(Arc::new(TenantSessions::default()));
    let session = login_with_state(
        &online,
        "tenant-a",
        "u1",
        ProtoAppState::Standby,
        ProtoAttention::Idle,
    )
    .await;

    let connected = only_device(&online, "tenant-a", "u1").await;
    assert_eq!(connected.conversation_id, session);
    assert_eq!(connected.app_state, ProtoAppState::Standby as i32);
    assert_eq!(connected.attention, ProtoAttention::Idle as i32);
    assert_eq!(connected.badge, 0);

    let report = |app_state, attention, badge| {
        user_ctx(
            state_report("u1", &session, app_state, attention, badge),
            "tenant-a",
            "u1",
            "physical-1",
        )
    };
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    // 同一应用状态下只改注意力与角标：不重新计时。
    assert!(
        online
            .handle_report_device_state(report(
                ProtoAppState::Standby,
                ProtoAttention::Attentive,
                3
            ))
            .await
            .unwrap()
            .into_inner()
            .success
    );
    let refreshed = only_device(&online, "tenant-a", "u1").await;
    assert_eq!(refreshed.app_state, ProtoAppState::Standby as i32);
    assert_eq!(refreshed.attention, ProtoAttention::Attentive as i32);
    assert_eq!(refreshed.badge, 3);
    assert_eq!(since(&refreshed), since(&connected));

    // 托管：应用状态变了，重新计时。
    assert!(
        online
            .handle_report_device_state(report(
                ProtoAppState::Parking,
                ProtoAttention::Unspecified,
                5
            ))
            .await
            .unwrap()
            .into_inner()
            .success
    );
    let parked = only_device(&online, "tenant-a", "u1").await;
    assert_eq!(parked.app_state, ProtoAppState::Parking as i32);
    assert_eq!(parked.attention, ProtoAttention::Unspecified as i32);
    assert_eq!(parked.badge, 5);
    assert!(since(&parked) > since(&connected));
}

/// 没带应用状态的建连与上报都按前台处理。
#[tokio::test]
pub(super) async fn an_unspecified_app_state_counts_as_active() {
    let online = device_state_handler(Arc::new(TenantSessions::default()));
    let session = login_with_state(
        &online,
        "tenant-a",
        "u1",
        ProtoAppState::Unspecified,
        ProtoAttention::Unspecified,
    )
    .await;
    let connected = only_device(&online, "tenant-a", "u1").await;
    assert_eq!(connected.app_state, ProtoAppState::Active as i32);
    assert_eq!(connected.attention, ProtoAttention::Unspecified as i32);

    let parked = state_report(
        "u1",
        &session,
        ProtoAppState::Parking,
        ProtoAttention::Idle,
        1,
    );
    online
        .handle_report_device_state(user_ctx(parked, "tenant-a", "u1", "physical-1"))
        .await
        .unwrap();
    let back = state_report(
        "u1",
        &session,
        ProtoAppState::Unspecified,
        ProtoAttention::Idle,
        1,
    );
    online
        .handle_report_device_state(user_ctx(back, "tenant-a", "u1", "physical-1"))
        .await
        .unwrap();
    assert_eq!(
        only_device(&online, "tenant-a", "u1").await.app_state,
        ProtoAppState::Active as i32
    );
}

/// 「后台、保着链路、不能自己提示」在建连与上报时都被接受，设备列表原样带出。
#[tokio::test]
pub(super) async fn a_deferred_device_is_accepted_on_login_and_report_and_exposed() {
    let online = device_state_handler(Arc::new(TenantSessions::default()));
    let session = login_with_state(
        &online,
        "tenant-a",
        "u1",
        ProtoAppState::Deferred,
        ProtoAttention::Unspecified,
    )
    .await;
    let connected = only_device(&online, "tenant-a", "u1").await;
    assert_eq!(connected.app_state, ProtoAppState::Deferred as i32);

    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    for (app_state, badge) in [(ProtoAppState::Active, 0), (ProtoAppState::Deferred, 2)] {
        let report = state_report("u1", &session, app_state, ProtoAttention::Idle, badge);
        assert!(
            online
                .handle_report_device_state(user_ctx(report, "tenant-a", "u1", "physical-1"))
                .await
                .unwrap()
                .into_inner()
                .success
        );
    }
    let deferred = only_device(&online, "tenant-a", "u1").await;
    assert_eq!(deferred.app_state, ProtoAppState::Deferred as i32);
    assert_eq!(deferred.badge, 2);
    // 回到前台再进后台：进入当前状态的时刻重新计。
    assert!(since(&deferred) > since(&connected));
}

/// 上报与心跳同一个边界：必须是网关替这位用户签的上下文，租户取自签名。会话不在签名租户下
/// （已断开，或属于别的租户）时 `success = false`，别的租户的记录不受影响。
#[tokio::test]
pub(super) async fn a_device_state_report_is_bound_to_the_signed_user_and_tenant() {
    let online = device_state_handler(Arc::new(TenantSessions::default()));
    let session = login_with_state(
        &online,
        "tenant-a",
        "u1",
        ProtoAppState::Active,
        ProtoAttention::Attentive,
    )
    .await;
    let parking = || {
        state_report(
            "u1",
            &session,
            ProtoAppState::Parking,
            ProtoAttention::Idle,
            9,
        )
    };

    // 没有签名上下文。
    assert_eq!(
        online
            .handle_report_device_state(Request::new(parking()))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    // 别的用户的上下文替 u1 上报。
    assert_eq!(
        online
            .handle_report_device_state(user_ctx(parking(), "tenant-a", "u2", "physical-2"))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    // 同一个用户 ID 在另一个租户：找不到这条会话。
    assert!(
        !online
            .handle_report_device_state(user_ctx(parking(), "tenant-b", "u1", "physical-1"))
            .await
            .unwrap()
            .into_inner()
            .success
    );
    // 会话已经不在。
    let gone = state_report(
        "u1",
        &uuid::Uuid::new_v4().to_string(),
        ProtoAppState::Parking,
        ProtoAttention::Idle,
        9,
    );
    assert!(
        !online
            .handle_report_device_state(user_ctx(gone, "tenant-a", "u1", "physical-1"))
            .await
            .unwrap()
            .into_inner()
            .success
    );

    let untouched = only_device(&online, "tenant-a", "u1").await;
    assert_eq!(untouched.app_state, ProtoAppState::Active as i32);
    assert_eq!(untouched.attention, ProtoAttention::Attentive as i32);
    assert_eq!(untouched.badge, 0);
}

/// 一条吊销请求针对谁：`(租户, 用户, 设备, 原因)`；设备为 `None` 是全部设备。
pub(super) type RevocationTarget = (String, String, Option<String>, BindingRevocationReason);
