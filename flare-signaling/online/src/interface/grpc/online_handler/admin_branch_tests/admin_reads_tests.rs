//! 管理读接口：转发的员工上下文、权限码与租户范围。

use super::*;

#[tokio::test]
pub(super) async fn admin_reads_require_the_forwarded_staff_context() {
    fn code<T>(result: Result<T, Status>) -> Code {
        result.map(|_| ()).unwrap_err().code()
    }
    let online = handler(seeded(), true);
    assert_eq!(
        code(
            online
                .handle_admin_list_user_devices(Request::new(devices_req("u1")))
                .await
        ),
        Code::Unauthenticated
    );
    assert_eq!(
        code(
            online
                .handle_admin_get_user_presence(Request::new(presence_req("u1")))
                .await
        ),
        Code::Unauthenticated
    );
    // 平台断言（旧 admin 受众或 control 受众）放在 authorization 里不是身份。
    for (token_use, aud) in [
        ("admin", "flare-core-admin"),
        ("control", CORE_PROJECTION_AUDIENCE),
    ] {
        let request = signed(devices_req("u1"), "employee-1", "tenant-a", token_use, aud);
        assert_eq!(
            code(online.handle_admin_list_user_devices(request).await),
            Code::Unauthenticated,
            "{token_use}/{aud}"
        );
    }
    // 没配 Cell 公钥集时 fail closed。
    let unkeyed = handler(seeded(), false);
    assert_eq!(
        code(
            unkeyed
                .handle_admin_list_user_devices(admin(devices_req("u1"), "tenant-a"))
                .await
        ),
        Code::Unauthenticated
    );
}

#[tokio::test]
pub(super) async fn admin_reads_reject_wrong_kid_permission_and_non_staff_contexts() {
    let online = handler(seeded(), true);
    // hook 钥签的 Staff 上下文：Staff 钉死 gateway。
    let forged = staff_token(HOOK_KEY, kid::HOOK, "tenant-a", USERS_READ);
    assert_eq!(
        online
            .handle_admin_list_user_devices(with_ctx(devices_req("u1"), &forged))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    // 别的权限码（含踢线码调只读）。
    for permission in [USERS_KICK, "core:conversations:read"] {
        assert_eq!(
            online
                .handle_admin_get_user_presence(staff(presence_req("u1"), "tenant-a", permission))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied,
            "{permission}"
        );
    }
    // 没有应用（平台范围）或通配租户的 Staff 上下文。
    for tenant in ["", "*"] {
        assert_eq!(
            online
                .handle_admin_get_user_presence(staff(presence_req("u1"), tenant, USERS_READ))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied,
            "{tenant:?}"
        );
    }
    assert_eq!(
        online
            .handle_admin_list_user_devices(admin(devices_req(""), "tenant-a"))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
}

#[tokio::test]
pub(super) async fn device_listing_also_admits_the_whole_user_kick_code() {
    // POST /users/{user_id}/kick 带 `core:users:kick`：admin-gateway 用同一个上下文先列设备。
    let online = handler(seeded(), true);
    let listed = online
        .handle_admin_list_user_devices(staff(devices_req("u1"), "tenant-b", USERS_KICK))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(device_ids(listed), vec!["b1", "b2"]);
    // 在场状态仍只认只读码；其它码（含租户踢线码）列设备也不行。
    assert_eq!(
        online
            .handle_admin_get_user_presence(staff(presence_req("u1"), "tenant-b", USERS_KICK))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    for permission in [TENANT_KICK, "core:conversations:read"] {
        assert_eq!(
            online
                .handle_admin_list_user_devices(staff(devices_req("u1"), "tenant-b", permission))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied,
            "{permission}"
        );
    }
    // 没有权限码的 Staff 上下文：两个码都对不上。
    let codeless = SignedContextSigner::from_private_key(&pem(GATEWAY_KEY).0)
        .unwrap()
        .with_kid(kid::GATEWAY)
        .unwrap()
        .sign(
            &SignedContextIdentity::new(SignedActorType::Staff, "employee-1", "tenant-b", "r")
                .with_staff_grant(Some("org-1".into()), None, 2),
        )
        .unwrap();
    assert_eq!(
        online
            .handle_admin_list_user_devices(with_ctx(devices_req("u1"), &codeless))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
}

#[tokio::test]
pub(super) async fn admin_reads_are_scoped_to_the_token_tenant() {
    let online = handler(seeded(), true);
    let a = online
        .handle_admin_list_user_devices(admin(devices_req("u1"), "tenant-a"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(device_ids(a), vec!["a1"]);
    let b = online
        .handle_admin_list_user_devices(admin(devices_req("u1"), "tenant-b"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(device_ids(b), vec!["b1", "b2"]);

    // 跨租户：u9 只在 tenant-b 在线，tenant-a 的管理员看不到。
    let cross = online
        .handle_admin_list_user_devices(admin(devices_req("u9"), "tenant-a"))
        .await
        .unwrap()
        .into_inner();
    assert!(cross.devices.is_empty());
    let presence = online
        .handle_admin_get_user_presence(admin(presence_req("u9"), "tenant-a"))
        .await
        .unwrap()
        .into_inner()
        .presence
        .unwrap();
    assert!(!presence.is_online);
    assert!(presence.devices.is_empty());
    let presence = online
        .handle_admin_get_user_presence(admin(presence_req("u9"), "tenant-b"))
        .await
        .unwrap()
        .into_inner()
        .presence
        .unwrap();
    assert!(presence.is_online);
}
