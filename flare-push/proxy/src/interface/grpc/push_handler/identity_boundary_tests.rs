use std::collections::HashMap;

use flare_im_core_contracts::service_names::{ACCESS_GATEWAY, SIGNALING_ONLINE};
use flare_im_core_protocol::common::{DeviceHandoff, DeviceHandoffCause};
use flare_im_server_runtime::auth::SignedContextClaims;

use flare_im_core_protocol_grpc::push::revoke_device_bindings_request::{
    App as RevokeApp, Device as RevokeDevice, IdentitySessions as RevokeIdentitySessions, Scope,
    User as RevokeUser,
};

use super::super::convert::device_binding::{
    BINDING_REVOCATION_REASONS, validate_binding_revocation,
};
use super::super::convert::push::MAX_HANDOFF_PENDING;
use super::identity::{
    identity_session_of, validate_actor_claims, validate_binding_revoker, validate_handoff_reporter,
};
use super::*;
use crate::domain::aggregate::device_binding::RevocationScope;

#[test]
fn capability_pushes_need_a_packet_and_one_to_thirty_two_unique_users() {
    let packet = flare_im_core_protocol::common::CapabilityPacket {
        capability_id: "plugin.call".into(),
        packet_type: "call.snapshot".into(),
        version: "1".into(),
        payload: b"{}".to_vec(),
        ..Default::default()
    };
    let request =
        |users: Vec<&str>, packet: Option<flare_im_core_protocol::common::CapabilityPacket>| {
            PushCapabilityRequest {
                user_ids: users.into_iter().map(String::from).collect(),
                packet,
                expire_at_ms: 0,
            }
        };
    assert!(validate_capability_request(&request(vec!["u1", "u2"], Some(packet.clone()))).is_ok());
    let many: Vec<String> = (0..33).map(|i| format!("u{i}")).collect();
    for bad in [
        request(vec![], Some(packet.clone())),
        request(vec!["u1", "u1"], Some(packet.clone())),
        request(vec!["u1"], None),
        PushCapabilityRequest {
            user_ids: many,
            packet: Some(packet.clone()),
            expire_at_ms: 0,
        },
        request(
            vec!["u1"],
            Some(flare_im_core_protocol::common::CapabilityPacket {
                payload: vec![b'x'; 9 * 1024],
                ..packet.clone()
            }),
        ),
    ] {
        assert_eq!(
            validate_capability_request(&bad).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }
}

fn claims(actor_type: SignedActorType, app_id: &str) -> SignedContextClaims {
    SignedContextClaims {
        sub: "producer".into(),
        iss: "flare-cell".into(),
        aud: "flare-cell-internal".into(),
        token_use: "internal_context".into(),
        iat: 1,
        exp: 2,
        jti: "test".into(),
        actor_type,
        actor_id: "producer".into(),
        app_id: app_id.into(),
        roles: Vec::new(),
        credential_id: None,
        request_id: "req-1".into(),
        tenant_id: None,
        tenant_scope: None,
        permission: None,
        additional_staff_permissions: Vec::new(),
        reason: None,
        perm_version: None,
        trace_id: None,
        session_id: None,
        device_id: None,
        kid: flare_im_server_runtime::auth::LEGACY_KID.to_owned(),
    }
}

#[test]
fn service_push_and_user_device_roles_are_separate() {
    let service = claims(SignedActorType::Service, "t1");
    let user = claims(SignedActorType::User, "t1");
    assert!(validate_actor_claims(&service, SignedActorType::Service).is_ok());
    assert!(validate_actor_claims(&user, SignedActorType::User).is_ok());
    assert_eq!(
        validate_actor_claims(&user, SignedActorType::Service)
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    assert_eq!(
        validate_actor_claims(&service, SignedActorType::User)
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
}

#[test]
fn canonical_app_and_body_metadata_must_match_signed_claims() {
    for app in ["", "default", " t1", "t1:other", "*"] {
        assert_eq!(
            validate_actor_claims(
                &claims(SignedActorType::Service, app),
                SignedActorType::Service
            )
            .unwrap_err()
            .code(),
            tonic::Code::PermissionDenied
        );
    }
    let forged = HashMap::from([("app_id".into(), "t2".into())]);
    assert_eq!(
        require_metadata_app(&forged, "t1").unwrap_err().code(),
        tonic::Code::PermissionDenied
    );
    let matching = HashMap::from([("x-app-id".into(), "t1".into())]);
    assert!(require_metadata_app(&matching, "t1").is_ok());
}

#[test]
fn bare_legacy_metadata_cannot_authenticate_push_proxy() {
    let mut request = Request::new(PushMessageRequest::default());
    request
        .metadata_mut()
        .insert("x-app-id", "t1".parse().unwrap());
    request
        .metadata_mut()
        .insert("x-actor-type", "2".parse().unwrap());
    assert_eq!(
        require_verified_actor(&request, SignedActorType::Service)
            .unwrap_err()
            .code(),
        tonic::Code::Unauthenticated
    );
}

fn service_claims(actor_id: &str) -> SignedContextClaims {
    SignedContextClaims {
        actor_id: actor_id.into(),
        ..claims(SignedActorType::Service, "t1")
    }
}

/// 交接只收接入网关与 Online 的服务身份：别的服务、以及任何用户身份（哪怕 actor_id 撞名）
/// 都不行。
#[test]
fn only_the_gateway_and_online_services_may_report_a_device_handoff() {
    for reporter in [ACCESS_GATEWAY, SIGNALING_ONLINE] {
        assert!(validate_handoff_reporter(&service_claims(reporter)).is_ok());
    }
    for other in [
        "flare-push-worker",
        "flare-push-server",
        "flare-api-gateway",
        "flare-orchestrator",
        "producer",
        "",
    ] {
        assert_eq!(
            validate_handoff_reporter(&service_claims(other))
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied,
            "{other}"
        );
    }
    let user_named_like_the_gateway = SignedContextClaims {
        actor_id: ACCESS_GATEWAY.into(),
        ..claims(SignedActorType::User, "t1")
    };
    assert_eq!(
        validate_handoff_reporter(&user_named_like_the_gateway)
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
}

fn handoff() -> DeviceHandoff {
    DeviceHandoff {
        app_id: "t1".into(),
        user_id: "u1".into(),
        device_id: "d1".into(),
        connection_id: "c1".into(),
        gateway_id: "g1".into(),
        cause: DeviceHandoffCause::LinkLost as i32,
        since: 0,
        occurred_at: 1,
        pending: vec![flare_im_core_protocol::common::DeviceHandoffItem {
            conversation_id: "conv".into(),
            seq: 3,
            message_id: "m3".into(),
        }],
    }
}

#[test]
fn a_device_handoff_needs_its_targets_a_cause_and_a_bounded_pending_list() {
    assert!(validate_device_handoff(&handoff(), Some("t1")).is_ok());
    // 网关失联没有 pending，补提示范围由 since 决定。
    let gateway_lost = DeviceHandoff {
        cause: DeviceHandoffCause::GatewayLost as i32,
        since: 1_760_000_000_000,
        pending: Vec::new(),
        ..handoff()
    };
    assert!(validate_device_handoff(&gateway_lost, Some("t1")).is_ok());

    let full = DeviceHandoff {
        pending: vec![Default::default(); MAX_HANDOFF_PENDING],
        ..handoff()
    };
    assert!(validate_device_handoff(&full, Some("t1")).is_ok());

    for invalid in [
        DeviceHandoff {
            app_id: String::new(),
            ..handoff()
        },
        DeviceHandoff {
            user_id: "  ".into(),
            ..handoff()
        },
        DeviceHandoff {
            device_id: String::new(),
            ..handoff()
        },
        DeviceHandoff {
            cause: DeviceHandoffCause::Unspecified as i32,
            ..handoff()
        },
        DeviceHandoff {
            cause: 99,
            ..handoff()
        },
        DeviceHandoff {
            pending: vec![Default::default(); MAX_HANDOFF_PENDING + 1],
            ..handoff()
        },
    ] {
        assert_eq!(
            validate_device_handoff(&invalid, Some("t1"))
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
    }
}

/// 上下文带应用时交接必须属于它；不带时只做交接体自身的校验。
#[test]
fn a_device_handoff_must_belong_to_the_signed_app() {
    assert_eq!(
        validate_device_handoff(&handoff(), Some("t2"))
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    assert!(validate_device_handoff(&handoff(), None).is_ok());
}

/// 吊销绑定只收 Online 的服务身份：接入网关能上报交接，但不能吊销绑定；别的服务、
/// 以及任何用户身份（哪怕 actor_id 撞名）都不行。
#[test]
fn only_the_online_service_may_revoke_device_bindings() {
    assert!(validate_binding_revoker(&service_claims(SIGNALING_ONLINE)).is_ok());
    for other in [
        ACCESS_GATEWAY,
        "flare-push-worker",
        "flare-push-server",
        "flare-api-gateway",
        "producer",
        "",
    ] {
        assert_eq!(
            validate_binding_revoker(&service_claims(other))
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied,
            "{other}"
        );
    }
    let user_named_like_online = SignedContextClaims {
        actor_id: SIGNALING_ONLINE.into(),
        ..claims(SignedActorType::User, "t1")
    };
    assert_eq!(
        validate_binding_revoker(&user_named_like_online)
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
}

fn revocation() -> RevokeDeviceBindingsRequest {
    RevokeDeviceBindingsRequest {
        app_id: "t1".into(),
        reason: "kicked".into(),
        registered_before: 1_760_000_000_000,
        scope: Some(Scope::Device(RevokeDevice {
            user_id: "u1".into(),
            device_id: "d1".into(),
        })),
    }
}

fn scoped(scope: Scope) -> RevokeDeviceBindingsRequest {
    RevokeDeviceBindingsRequest {
        scope: Some(scope),
        ..revocation()
    }
}

fn sessions(user_id: &str, session_ids: Vec<String>) -> Scope {
    Scope::IdentitySessions(RevokeIdentitySessions {
        user_id: user_id.into(),
        session_ids,
    })
}

/// 四种原因都收；四种范围都收：一台设备、一个用户、整个应用、点名的身份会话。
#[test]
fn a_binding_revocation_names_a_scope_a_known_reason_and_a_time_bound() {
    for reason in BINDING_REVOCATION_REASONS {
        let request = RevokeDeviceBindingsRequest {
            reason: reason.into(),
            ..revocation()
        };
        assert!(
            validate_binding_revocation(&request, "t1").is_ok(),
            "{reason}"
        );
    }
    let sid = uuid::Uuid::new_v4().to_string();
    for scope in [
        Scope::User(RevokeUser {
            user_id: "u1".into(),
        }),
        Scope::App(RevokeApp {}),
        sessions("u1", vec![sid.clone()]),
        sessions("u1", vec![sid.clone(); 100]),
    ] {
        assert!(
            validate_binding_revocation(&scoped(scope.clone()), "t1").is_ok(),
            "{scope:?}"
        );
    }

    let device = |user_id: &str, device_id: &str| {
        scoped(Scope::Device(RevokeDevice {
            user_id: user_id.into(),
            device_id: device_id.into(),
        }))
    };
    for invalid in [
        RevokeDeviceBindingsRequest {
            scope: None,
            ..revocation()
        },
        device("", "d1"),
        device("  ", "d1"),
        // 点名一台设备却没有设备：不会放大成这个用户的全部设备。
        device("u1", ""),
        device("u1", "  "),
        scoped(Scope::User(RevokeUser {
            user_id: " ".into(),
        })),
        scoped(sessions("", vec![sid.clone()])),
        // 没有点名会话：不会退化成按登记时间吊销这个用户的全部绑定。
        scoped(sessions("u1", Vec::new())),
        scoped(sessions("u1", vec!["session-a".into()])),
        scoped(sessions("u1", vec![sid.clone(); 101])),
        RevokeDeviceBindingsRequest {
            registered_before: 0,
            ..revocation()
        },
        RevokeDeviceBindingsRequest {
            registered_before: -1,
            ..revocation()
        },
        RevokeDeviceBindingsRequest {
            reason: String::new(),
            ..revocation()
        },
        RevokeDeviceBindingsRequest {
            reason: "KICKED".into(),
            ..revocation()
        },
        RevokeDeviceBindingsRequest {
            reason: "logout".into(),
            ..revocation()
        },
    ] {
        assert_eq!(
            validate_binding_revocation(&invalid, "t1")
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument,
            "{invalid:?}"
        );
    }
}

/// 命令里的用户与设备去掉首尾空白、会话 ID 用规范写法，与登记时一致；范围原样转成领域范围。
#[test]
fn a_binding_revocation_becomes_a_trimmed_scope() {
    let sid = uuid::Uuid::new_v4().to_string();
    let cases = [
        (
            Scope::Device(RevokeDevice {
                user_id: " u1 ".into(),
                device_id: " d1 ".into(),
            }),
            RevocationScope::Device {
                user_id: "u1".into(),
                device_id: "d1".into(),
            },
        ),
        (
            Scope::User(RevokeUser {
                user_id: " u1".into(),
            }),
            RevocationScope::User {
                user_id: "u1".into(),
            },
        ),
        (Scope::App(RevokeApp {}), RevocationScope::App),
        // 会话 ID 换成登记时记下的规范 UUID 写法。
        (
            sessions("u1 ", vec![sid.to_uppercase()]),
            RevocationScope::IdentitySessions {
                user_id: "u1".into(),
                session_ids: vec![sid.clone()],
            },
        ),
    ];
    for (wire, expected) in cases {
        let command = revoke_bindings_command(scoped(wire), "t1").unwrap();
        assert_eq!(command.scope, expected);
        assert_eq!(command.app_id, "t1");
        assert_eq!(command.registered_before, 1_760_000_000_000);
    }
}

/// 绑定记下的身份会话 ID 只取签名：没有就为空，不是 UUID 的拒绝（接入网关建连也这样拒）。
#[test]
fn the_binding_identity_session_comes_from_the_signed_user_context() {
    let user = claims(SignedActorType::User, "t1");
    assert_eq!(identity_session_of(&user).unwrap(), "");
    let sid = uuid::Uuid::new_v4().to_string();
    let signed = SignedContextClaims {
        session_id: Some(sid.clone()),
        ..user.clone()
    };
    assert_eq!(identity_session_of(&signed).unwrap(), sid);
    let upper = SignedContextClaims {
        session_id: Some(sid.to_uppercase()),
        ..user.clone()
    };
    assert_eq!(identity_session_of(&upper).unwrap(), sid, "canonical form");
    let malformed = SignedContextClaims {
        session_id: Some("session-a".into()),
        ..user
    };
    assert_eq!(
        identity_session_of(&malformed).unwrap_err().code(),
        tonic::Code::PermissionDenied
    );
}

/// 请求体里的应用必须就是签名里的应用：别的应用、没写应用都拒绝，而且先于其余校验。
#[test]
fn a_binding_revocation_must_belong_to_the_signed_app() {
    assert_eq!(
        validate_binding_revocation(&revocation(), "t2")
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    let no_app = RevokeDeviceBindingsRequest {
        app_id: String::new(),
        ..revocation()
    };
    assert_eq!(
        validate_binding_revocation(&no_app, "t1")
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    let foreign_and_malformed = RevokeDeviceBindingsRequest {
        app_id: "t2".into(),
        reason: "logout".into(),
        ..revocation()
    };
    assert_eq!(
        validate_binding_revocation(&foreign_and_malformed, "t1")
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
}
