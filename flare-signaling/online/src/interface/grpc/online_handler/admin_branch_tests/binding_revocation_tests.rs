//! 踢出与吊销时撤销推送绑定。

use super::device_state_tests::{RevocationTarget, user_ctx};
use super::kicks_tests::{admin_kick_device_req, kick_device_req};
use super::*;

pub(super) fn revocation_target(
    app: &str,
    user: &str,
    device: Option<&str>,
    reason: BindingRevocationReason,
) -> RevocationTarget {
    (
        app.to_string(),
        user.to_string(),
        device.map(str::to_string),
        reason,
    )
}

/// 记下提交的推送绑定吊销请求。
#[derive(Default)]
pub(super) struct RecordedRevocations(Mutex<Vec<BindingRevocation>>);

impl RecordedRevocations {
    /// 各条请求针对谁，按 (应用, 用户, 设备) 排序。
    pub(super) fn targets(&self) -> Vec<RevocationTarget> {
        let mut targets: Vec<RevocationTarget> = self
            .0
            .lock()
            .unwrap()
            .iter()
            .map(|r| {
                (
                    r.app_id.clone(),
                    r.user_id.clone(),
                    r.device_id.clone(),
                    r.reason,
                )
            })
            .collect();
        targets.sort_by(|a, b| (&a.0, &a.1, &a.2).cmp(&(&b.0, &b.1, &b.2)));
        targets
    }

    /// 各条请求的登记时刻上限。
    pub(super) fn cutoffs(&self) -> Vec<i64> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .map(|r| r.registered_before_ms)
            .collect()
    }
}

impl BindingRevocationSink for RecordedRevocations {
    fn submit(&self, revocation: BindingRevocation) {
        self.0.lock().unwrap().push(revocation);
    }
}

/// 带吊销出口与用户上下文验证的 handler。
pub(super) fn revoking_handler(
    repo: Arc<AppSessions>,
    revocations: &Arc<RecordedRevocations>,
) -> Handler {
    let verifier = SignedContextVerifier::from_public_key(&pem(GATEWAY_KEY).1).unwrap();
    handler_revoking(
        repo,
        true,
        Some(revocations.clone() as Arc<dyn BindingRevocationSink>),
    )
    .with_identity_verifier(Some(verifier))
    .with_trusted_integrations(TrustedIntegrationPrincipals::parse(INTEGRATION))
}

/// 运维踢设备与用户踢自己的设备：被踢设备的推送绑定吊销，只吊销踢线那一刻之前登记的。正常
/// 登出不吊销。
#[tokio::test]
pub(super) async fn kick_rpcs_revoke_the_push_bindings_of_the_kicked_device() {
    let repo = seeded();
    let revocations = Arc::new(RecordedRevocations::default());
    let online = revoking_handler(repo.clone(), &revocations);

    let before_ms = chrono::Utc::now().timestamp_millis();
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
    assert!(
        online
            .handle_self_kick_device(user_ctx(
                kick_device_req("u1", "b1"),
                "app-b",
                "u1",
                "physical-b2"
            ))
            .await
            .unwrap()
            .into_inner()
            .success
    );
    let after_ms = chrono::Utc::now().timestamp_millis();
    // u1 在 app-b 的另一台设备自己登出。
    let session = repo
        .sessions
        .lock()
        .unwrap()
        .get(&("app-b".to_string(), "u1".to_string()))
        .and_then(|list| list.iter().find(|c| c.device_id().as_str() == "b2"))
        .map(|c| c.id().as_str().to_string())
        .unwrap();
    assert!(
        online
            .handle_logout(user_ctx(
                LogoutRequest {
                    user_id: "u1".to_string(),
                    conversation_id: session,
                },
                "app-b",
                "u1",
                "physical-b2"
            ))
            .await
            .unwrap()
            .into_inner()
            .success
    );
    assert!(repo.devices("app-b", "u1").is_empty());

    assert_eq!(
        revocations.targets(),
        vec![
            revocation_target("app-a", "u1", Some("a1"), BindingRevocationReason::Kicked),
            revocation_target("app-b", "u1", Some("b1"), BindingRevocationReason::Kicked),
        ]
    );
    assert!(
        revocations
            .cutoffs()
            .iter()
            .all(|cutoff| (before_ms..=after_ms).contains(cutoff))
    );
}

/// 点名踢一台没有在线会话的设备（已托管的手机）：两个入口照旧回「设备不存在」，那台设备的
/// 推送绑定仍然吊销。
#[tokio::test]
pub(super) async fn kick_rpcs_revoke_the_bindings_of_a_named_device_that_is_not_online() {
    let revocations = Arc::new(RecordedRevocations::default());
    let online = revoking_handler(seeded(), &revocations);

    assert!(
        online
            .handle_admin_kick_device(staff(
                admin_kick_device_req("u1", "parked-a"),
                "app-a",
                USERS_KICK
            ))
            .await
            .is_err()
    );
    assert!(
        online
            .handle_self_kick_device(user_ctx(
                kick_device_req("u1", "parked-b"),
                "app-b",
                "u1",
                "physical-b2"
            ))
            .await
            .is_err()
    );

    assert_eq!(
        revocations.targets(),
        vec![
            revocation_target(
                "app-a",
                "u1",
                Some("parked-a"),
                BindingRevocationReason::Kicked
            ),
            revocation_target(
                "app-b",
                "u1",
                Some("parked-b"),
                BindingRevocationReason::Kicked
            ),
        ]
    );
}

/// 身份会话吊销：点名会话时吊销被结束的在线会话所属设备的绑定，没点名时一次吊销该用户在
/// 签名应用下的全部设备。应用取自已验证的上下文，登记时刻的上限是请求的截止时刻。
#[tokio::test]
pub(super) async fn identity_revocation_rpc_revokes_push_bindings_within_the_signed_app() {
    use flare_im_core_protocol_grpc::auth_revoke::RevokeIdentitySessionsRequest;

    let revocations = Arc::new(RecordedRevocations::default());
    let online = revoking_handler(seeded(), &revocations);
    let cutoff_ms = chrono::Utc::now().timestamp_millis();
    let revoke = |app: &str, session_ids: Vec<String>| {
        let identity = SignedContextIdentity::new(
            SignedActorType::Service,
            INTEGRATION,
            app,
            "owned-revocation",
        )
        .with_roles(vec!["identity.revoke".into()]);
        let token = SignedContextSigner::from_private_key(&pem(GATEWAY_KEY).0)
            .unwrap()
            .sign(&identity)
            .unwrap();
        with_ctx(
            RevokeIdentitySessionsRequest {
                user_id: "u1".into(),
                revocation_id: uuid::Uuid::new_v4().to_string(),
                cutoff_ms,
                session_ids,
            },
            &token,
        )
    };

    // 点名了会话：app-b 下 u1 的两条连接都早于截止时刻、没有身份会话 ID，被这次吊销结束。
    online
        .handle_revoke_identity_sessions(revoke("app-b", vec![uuid::Uuid::new_v4().to_string()]))
        .await
        .unwrap();
    let identity_revoked = |device: &str| {
        revocation_target(
            "app-b",
            "u1",
            Some(device),
            BindingRevocationReason::IdentityRevoked,
        )
    };
    assert_eq!(
        revocations.targets(),
        vec![identity_revoked("b1"), identity_revoked("b2")]
    );
    assert_eq!(revocations.cutoffs(), vec![cutoff_ms; 2]);

    // 没点名会话：一次吊销全部设备，只在签名应用内。
    revocations.0.lock().unwrap().clear();
    online
        .handle_revoke_identity_sessions(revoke("app-a", Vec::new()))
        .await
        .unwrap();
    assert_eq!(
        revocations.targets(),
        vec![revocation_target(
            "app-a",
            "u1",
            None,
            BindingRevocationReason::IdentityRevoked
        )]
    );
    assert_eq!(revocations.cutoffs(), vec![cutoff_ms]);
}

/// r15（R2）：吊销跟身份走（I3）。运维踢用户时，这个用户在该应用下的推送绑定全部吊销，含已托管、
/// 没有在线会话的设备（iOS 进后台即托管，正是最常见的状态）。现在只吊销有在线会话的设备，被踢的
/// 手机照收推送，还带预览。
#[tokio::test]
#[ignore = "B0 red test (R2): enable in B1"]
pub(super) async fn kicking_a_user_revokes_every_binding_including_parked_devices() {
    let revocations = Arc::new(RecordedRevocations::default());
    let online = revoking_handler(seeded(), &revocations);

    // app-a 下 u1 只有 a1 在线；他已托管的手机只剩推送绑定，Online 里没有它的会话。
    online
        .handle_admin_kick_user(staff(
            AdminKickUserRequest {
                user_id: "u1".to_string(),
            },
            "app-a",
            USERS_KICK,
        ))
        .await
        .unwrap();

    let targets = revocations.targets();
    assert!(
        targets.contains(&revocation_target(
            "app-a",
            "u1",
            None,
            BindingRevocationReason::Kicked
        )),
        "R2: kicking a user revoked only the devices with an online session ({targets:?}); \
         a parked phone keeps its binding and still gets pushes"
    );
}
