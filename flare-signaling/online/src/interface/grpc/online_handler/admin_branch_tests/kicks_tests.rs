//! 踢设备、踢应用与身份吊销的鉴权。

use super::*;

pub(super) fn kick_device_req(user: &str, device: &str) -> KickDeviceRequest {
    KickDeviceRequest {
        user_id: user.to_string(),
        device_id: device.to_string(),
        reason: "admin".to_string(),
    }
}

pub(super) fn admin_kick_device_req(user_id: &str, device_id: &str) -> AdminKickDeviceRequest {
    AdminKickDeviceRequest {
        user_id: user_id.into(),
        device_id: device_id.into(),
    }
}

#[tokio::test]
pub(super) async fn kick_device_accepts_the_staff_kick_permission_within_the_signed_app() {
    let repo = seeded();
    let online = handler(repo.clone(), true);
    assert_eq!(
        online
            .handle_admin_kick_device(Request::new(admin_kick_device_req("u1", "a1")))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    // 平台断言（调度器也好、员工主体也好）不能踢设备。
    for subject in [SCHEDULER_SUBJECT, "employee-1"] {
        assert_eq!(
            online
                .handle_admin_kick_device(signed(
                    admin_kick_device_req("u1", "a1"),
                    subject,
                    "app-a",
                    "control",
                    CORE_PROJECTION_AUDIENCE,
                ))
                .await
                .unwrap_err()
                .code(),
            Code::Unauthenticated,
            "{subject}"
        );
    }
    // 只读码不能踢。
    assert_eq!(
        online
            .handle_admin_kick_device(staff(
                admin_kick_device_req("u1", "a1"),
                "app-a",
                USERS_READ
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );

    // 跨应用：b9 只在 app-b，app-a 的员工踢不到，会话原样保留。
    assert!(
        online
            .handle_admin_kick_device(staff(
                admin_kick_device_req("u9", "b9"),
                "app-a",
                USERS_KICK
            ))
            .await
            .is_err()
    );
    assert_eq!(repo.devices("app-b", "u9"), vec!["b9"]);

    assert!(
        online
            .handle_admin_kick_device(staff(
                admin_kick_device_req("u1", "a1"),
                "app-a",
                USERS_KICK
            ))
            .await
            .unwrap()
            .into_inner()
            .kicked
    );
    assert!(repo.devices("app-a", "u1").is_empty());
    assert_eq!(repo.devices("app-b", "u1"), vec!["b1", "b2"]);
}

pub(super) fn kick_app_req(app: &str) -> KickAppRequest {
    KickAppRequest {
        app_id: app.to_string(),
        reason: "admin".to_string(),
        expected_app_version: None,
    }
}

#[tokio::test]
pub(super) async fn kick_app_separates_employee_and_scheduler_requests() {
    let repo = seeded();
    let online = handler(repo.clone(), true);
    assert_eq!(
        online
            .handle_kick_app(Request::new(kick_app_req("app-a")))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    // 旧 admin 断言与员工主体的 control 断言都不是身份。
    for (subject, token_use, aud) in [
        ("employee-1", "admin", "flare-core-admin"),
        ("employee-1", "control", CORE_PROJECTION_AUDIENCE),
        (SCHEDULER_SUBJECT, "admin", "flare-core-admin"),
    ] {
        assert_eq!(
            online
                .handle_kick_app(signed(
                    kick_app_req("app-a"),
                    subject,
                    "app-a",
                    token_use,
                    aud,
                ))
                .await
                .unwrap_err()
                .code(),
            Code::Unauthenticated,
            "{subject}/{token_use}/{aud}"
        );
    }
    // 投影 worker 不能踢应用。
    assert_eq!(
        online
            .handle_kick_app(signed(
                kick_app_req("app-a"),
                TEST_PROJECTOR,
                "app-a",
                "control",
                CORE_PROJECTION_AUDIENCE,
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        online
            .handle_admin_kick_app(staff(AdminKickAppRequest {}, "app-a", USERS_KICK))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        online
            .handle_kick_app(staff(kick_app_req("app-b"), "app-a", APP_KICK))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    assert_eq!(repo.devices("app-b", "u1"), vec!["b1", "b2"]);

    let kicked = online
        .handle_admin_kick_app(staff(AdminKickAppRequest {}, "app-a", APP_KICK))
        .await
        .unwrap()
        .into_inner()
        .kicked;
    assert_eq!(kicked, 1);
    assert!(repo.devices("app-a", "u1").is_empty());
    assert_eq!(repo.devices("app-b", "u9"), vec!["b9"]);

    // Scheduler cannot issue an unconditional kick, even with a valid assertion.
    let denied = online
        .handle_kick_app(signed(
            kick_app_req("app-b"),
            SCHEDULER_SUBJECT,
            "app-b",
            "control",
            CORE_PROJECTION_AUDIENCE,
        ))
        .await
        .unwrap_err();
    assert_eq!(denied.code(), Code::InvalidArgument);
    assert_eq!(repo.devices("app-b", "u1"), vec!["b1", "b2"]);
    assert!(
        repo.kicked
            .lock()
            .unwrap()
            .iter()
            .all(|(app, _)| app == "app-a" || app == "app-b")
    );
}

#[tokio::test]
pub(super) async fn identity_revocation_is_owner_only_and_uses_the_verified_app() {
    use flare_im_core_protocol_grpc::auth_revoke::RevokeIdentitySessionsRequest;
    let repo = seeded();
    let verifier = SignedContextVerifier::from_public_key(&pem(GATEWAY_KEY).1).unwrap();
    let online = handler(repo.clone(), true).with_identity_verifier(Some(verifier));
    let input = RevokeIdentitySessionsRequest {
        user_id: "u1".into(),
        revocation_id: uuid::Uuid::new_v4().to_string(),
        cutoff_ms: chrono::Utc::now().timestamp_millis(),
        session_ids: vec![uuid::Uuid::new_v4().to_string()],
    };
    assert_eq!(
        online
            .handle_revoke_identity_sessions(Request::new(input.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    let call = |kind, actor: &str, roles: Vec<String>, app: &str, input| {
        let identity =
            SignedContextIdentity::new(kind, actor, app, "owned-revocation").with_roles(roles);
        let identity = if kind == SignedActorType::Staff {
            identity.with_staff_grant(
                Some("tenant-a".into()),
                Some("im:users:reset-password".into()),
                1,
            )
        } else {
            identity
        };
        let token = SignedContextSigner::from_private_key(&pem(GATEWAY_KEY).0)
            .unwrap()
            .sign(&identity)
            .unwrap();
        with_ctx(input, &token)
    };
    for (kind, actor, roles) in [
        (
            SignedActorType::Staff,
            "employee",
            vec!["identity.revoke".into()],
        ),
        (SignedActorType::User, "u1", vec!["identity.revoke".into()]),
        (
            SignedActorType::Service,
            "another-service",
            vec!["identity.revoke".into()],
        ),
        (SignedActorType::Service, INTEGRATION, vec![]),
    ] {
        assert!(
            online
                .handle_revoke_identity_sessions(call(kind, actor, roles, "app-a", input.clone()))
                .await
                .is_err()
        );
    }
    assert!(repo.kicked.lock().unwrap().is_empty());
    let result = online
        .handle_revoke_identity_sessions(call(
            SignedActorType::Service,
            INTEGRATION,
            vec!["identity.revoke".into()],
            "app-b",
            input.clone(),
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(result.kicked, 1);
    assert_eq!(
        repo.kicked.lock().unwrap().as_slice(),
        &[("app-b".into(), "u1".into())]
    );
    let mut malformed = input;
    malformed.session_ids.push("untrusted-session".into());
    assert_eq!(
        online
            .handle_revoke_identity_sessions(call(
                SignedActorType::Service,
                INTEGRATION,
                vec!["identity.revoke".into()],
                "app-a",
                malformed
            ))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    assert_eq!(repo.kicked.lock().unwrap().len(), 1);
}

#[tokio::test]
pub(super) async fn identity_revocation_projects_before_ending_sessions() {
    use flare_im_core_protocol_grpc::auth_revoke::RevokeIdentitySessionsRequest;
    let identity = SignedContextIdentity::new(SignedActorType::Service, INTEGRATION, "app-b", "r1")
        .with_roles(vec!["identity.revoke".into()]);
    let token = SignedContextSigner::from_private_key(&pem(GATEWAY_KEY).0)
        .unwrap()
        .sign(&identity)
        .unwrap();
    let input = RevokeIdentitySessionsRequest {
        user_id: "u1".into(),
        revocation_id: uuid::Uuid::new_v4().to_string(),
        cutoff_ms: chrono::Utc::now().timestamp_millis(),
        session_ids: vec![uuid::Uuid::new_v4().to_string()],
    };
    let verifier = || SignedContextVerifier::from_public_key(&pem(GATEWAY_KEY).1).unwrap();

    // Capability 记不下投影：一条会话也不结束。
    let repo = seeded();
    let refusing = Arc::new(Projections {
        refuse: true,
        ..Default::default()
    });
    let online = handler_projecting(repo.clone(), true, None, refusing)
        .with_identity_verifier(Some(verifier()));
    let refused = online
        .handle_revoke_identity_sessions(with_ctx(input.clone(), &token))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::Unavailable);
    assert!(repo.kicked.lock().unwrap().is_empty());

    // 投影成功后才结束会话；投影带签名应用与签名上下文原文。
    let projections = Arc::new(Projections::default());
    let online = handler_projecting(repo.clone(), true, None, projections.clone())
        .with_identity_verifier(Some(verifier()));
    online
        .handle_revoke_identity_sessions(with_ctx(input.clone(), &token))
        .await
        .unwrap();
    let recorded = projections.recorded.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].app_id, "app-b");
    assert_eq!(recorded[0].revocation_id, input.revocation_id);
    assert_eq!(recorded[0].signed_context, token);
    assert_eq!(
        repo.kicked.lock().unwrap().as_slice(),
        &[("app-b".into(), "u1".into())]
    );
}

#[tokio::test]
pub(super) async fn login_rejects_unbound_or_tampered_identity_sid_metadata() {
    let verifier = SignedContextVerifier::from_public_key(&pem(GATEWAY_KEY).1).unwrap();
    let online = handler(seeded(), true).with_identity_verifier(Some(verifier));
    let sid = uuid::Uuid::new_v4().to_string();
    let different = uuid::Uuid::new_v4().to_string();
    for (claim, body) in [
        (None, Some(sid.as_str())),
        (Some(sid.as_str()), Some(different.as_str())),
        (Some(sid.as_str()), None),
    ] {
        let identity =
            SignedContextIdentity::new(SignedActorType::User, "u1", "app-a", "physical-owned")
                .with_credential_id("signaling-gateway");
        let identity = if let Some(sid) = claim {
            identity.with_session_id(sid)
        } else {
            identity
        };
        let token = SignedContextSigner::from_private_key(&pem(GATEWAY_KEY).0)
            .unwrap()
            .sign(&identity)
            .unwrap();
        let mut metadata = HashMap::from([("connection_id".into(), "physical-owned".into())]);
        if let Some(sid) = body {
            metadata.insert("identity_session_id".into(), sid.into());
        }
        let request = LoginRequest {
            user_id: "u1".into(),
            device_id: "owned-device".into(),
            metadata,
            ..Default::default()
        };
        assert_eq!(
            online
                .handle_login(with_ctx(request, &token))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
    }
}
