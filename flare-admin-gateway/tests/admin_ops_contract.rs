//! ADM-01 路由契约：每条路由的缺上下文 401、权限码不符 403、写操作审计头 403，以及经回环
//! 替身 tonic 服务验证的成功响应形状与下游请求。
mod common;

use axum::http::StatusCode;
use common::descriptor::{assert_descriptor_context, descriptor_permission};
use common::*;

fn reason(body: &serde_json::Value) -> &str {
    body["reason"].as_str().unwrap_or_default()
}

fn write_extra(method: &str, path: &str) -> &'static [(&'static str, &'static str)] {
    if is_write(method, path) {
        WRITE_HEADERS
    } else {
        &[]
    }
}

#[tokio::test]
async fn every_ops_route_requires_a_staff_context() {
    let h = harness(true).await;
    for (method, path) in OPS_ROUTES {
        let extra = write_extra(method, path);
        let (status, body) = send(&h.router, request(method, path, None, extra)).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{method} {path}");
        let missing = if descriptor_permission(method, path).is_some() {
            "UNAUTHENTICATED"
        } else {
            "UNAUTHORIZED"
        };
        assert_eq!(reason(&body), missing, "{method} {path}");

        // 格式不对的上下文与别的 Cell 密钥签的上下文同样是 401。
        let foreign = Gateway::new_with_seed(11).token_for(method, path);
        for token in ["not-a-jwt", foreign.as_str()] {
            let (status, body) = send(&h.router, request(method, path, Some(token), extra)).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{method} {path}");
            assert_eq!(
                reason(&body),
                if descriptor_permission(method, path).is_some() {
                    "UNAUTHENTICATED"
                } else {
                    "ADMIN_STAFF_CONTEXT_INVALID"
                },
                "{method} {path}"
            );
        }
    }
    assert!(h.recorder.calls().is_empty(), "{:?}", h.recorder.calls());
}

#[tokio::test]
async fn every_ops_route_rejects_another_routes_permission_code() {
    let h = harness(true).await;
    for (method, path) in OPS_ROUTES {
        let extra = write_extra(method, path);
        // 另一条路由的权限码，以及没有权限码的 Staff 上下文。
        if let Some(permission) = descriptor_permission(method, path) {
            let wrong = h
                .gateway
                .conversation_token(method, path, APP, "core:gateway:read");
            let (status, response) =
                send(&h.router, request(method, path, Some(&wrong), extra)).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{method} {path}");
            assert_eq!(reason(&response), "PERMISSION_DENIED", "{method} {path}");
            let other_app = h
                .gateway
                .conversation_token(method, path, OTHER_APP, &permission);
            let (status, response) =
                send(&h.router, request(method, path, Some(&other_app), extra)).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{method} {path}");
            assert_eq!(reason(&response), "ISSUER_SCOPE_DENIED", "{method} {path}");
            continue;
        }
        let other = h.gateway.staff_token(EMPLOYEE, APP, "core:gateway:read");
        let codeless = h.gateway.staff_token_without_permission(EMPLOYEE, APP);
        for token in [other, codeless] {
            let (status, body) = send(&h.router, request(method, path, Some(&token), extra)).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{method} {path}");
            assert_eq!(reason(&body), "ADMIN_PERMISSION_DENIED", "{method} {path}");
        }
    }
    assert!(h.recorder.calls().is_empty(), "{:?}", h.recorder.calls());
}

#[tokio::test]
async fn write_routes_require_audit_reason_and_idempotency() {
    let h = harness(true).await;
    let writes: Vec<_> = OPS_ROUTES
        .iter()
        .filter(|(method, path)| is_write(method, path))
        .collect();
    assert_eq!(writes.len(), 4);
    for (method, path) in &writes {
        let token = h.gateway.token_for(method, path);
        for (header, error) in [
            ("x-audit-reason", "AUDIT_REASON_REQUIRED"),
            ("idempotency-key", "IDEMPOTENCY_KEY_REQUIRED"),
        ] {
            let mut headers: Vec<_> = WRITE_HEADERS
                .iter()
                .copied()
                .filter(|(name, _)| *name != header)
                .collect();
            headers.push(("x-request-id", "cannot-replace-idempotency-key"));
            let (status, body) =
                send(&h.router, request(method, path, Some(&token), &headers)).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{path}: {body}");
            assert_eq!(reason(&body), error, "{path}");
        }
    }
    assert!(h.recorder.calls().is_empty());
    for (method, path) in writes {
        let (status, body) = send(&h.router, admin_request(method, path, &h.gateway)).await;
        assert_eq!(status, StatusCode::OK, "{path}: {body}");
    }
}

#[tokio::test]
async fn read_routes_need_no_audit_headers() {
    let h = harness(true).await;
    for (method, path) in OPS_ROUTES.iter().filter(|(method, _)| *method == "GET") {
        let token = h.gateway.token_for(method, path);
        let (status, body) = send(&h.router, request(method, path, Some(&token), &[])).await;
        assert_eq!(status, StatusCode::OK, "{path}: {body}");
    }
}

#[tokio::test]
async fn forged_identity_headers_never_reach_downstream() {
    let h = harness(true).await;
    for (method, path) in OPS_ROUTES {
        let mut extra: Vec<(&str, &str)> = write_extra(method, path).to_vec();
        extra.extend([
            ("x-user-id", "victim-user"),
            ("x-app-id", OTHER_APP),
            ("x-actor-id", "attacker"),
            ("x-actor-type", "system"),
            ("authorization", "Bearer forged.platform.assertion"),
        ]);
        let token = h.gateway.token_for(method, path);
        let (status, body) = send(&h.router, request(method, path, Some(&token), &extra)).await;
        assert_eq!(status, StatusCode::OK, "{method} {path}: {body}");
        for call in h.recorder.calls() {
            if let Some(permission) = descriptor_permission(method, path) {
                assert_descriptor_context(&call, &token, &permission);
            } else {
                assert_eq!(call.signed_context, vec![token.clone()], "{method} {path}");
                assert_forwarded_for_route(&call, &h.gateway, method, path);
            }
        }
        h.recorder.clear();
    }
}

#[tokio::test]
async fn list_conversations_shape_and_paging() {
    let h = harness(true).await;
    let (status, body) = send(
        &h.router,
        admin_request(
            "GET",
            "/api/v1/admin/conversations?cursor=c1:prev&limit=20&include_deleted=true",
            &h.gateway,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let data = &body["data"];
    assert_eq!(
        keys(data),
        sorted(&["conversations", "next_cursor", "has_more", "limit"])
    );
    assert_eq!(data["limit"], 20);
    assert_eq!(data["has_more"], true);
    assert_eq!(data["next_cursor"], "c1:next");
    let conversation = &data["conversations"][0];
    assert_eq!(conversation["visibility"], "CONVERSATION_VISIBILITY_APP");
    assert_eq!(
        conversation["lifecycle_state"],
        "CONVERSATION_LIFECYCLE_ACTIVE"
    );
    assert_eq!(conversation["updated_at"], 1_700_000_100_000_i64);
    let calls = h.recorder.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].method, "AdminListConversations");
    assert_eq!(
        calls[0].request,
        "cursor=c1:prev limit=20 include_deleted=true"
    );
    assert_descriptor_context(
        &calls[0],
        &h.gateway.token_for("GET", "/api/v1/admin/conversations"),
        "core:conversations:read",
    );

    // 服务应用缺省值和页大小上限，并拒绝负数。
    h.recorder.clear();
    for (query, limit) in [("", 50), ("?limit=9999", 200)] {
        let path = format!("/api/v1/admin/conversations{query}");
        let (status, body) = send(&h.router, admin_request("GET", &path, &h.gateway)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["data"]["limit"], limit);
    }
    let requests: Vec<_> = h.recorder.calls().into_iter().map(|c| c.request).collect();
    assert_eq!(
        requests,
        [
            "cursor= limit=0 include_deleted=false",
            "cursor= limit=9999 include_deleted=false"
        ]
    );
    h.recorder.clear();
    let (status, body) = send(
        &h.router,
        admin_request("GET", "/api/v1/admin/conversations?limit=-1", &h.gateway),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(reason(&body), "INVALID_ARGUMENT");
    h.recorder.clear();

    // 类型不对的查询参数：网关自己的 400 信封 `ADMIN_INVALID_QUERY`，不回显取值，不调用下游。
    for query in ["limit=leak-marker-77", "include_deleted=leak-marker-77"] {
        let path = format!("/api/v1/admin/conversations?{query}");
        let (status, body) = send(&h.router, admin_request("GET", &path, &h.gateway)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}: {body}");
        assert_eq!(body["code"], 400, "{query}: {body}");
        assert!(
            matches!(reason(&body), "INVALID_PROTO_JSON" | "INVALID_BOOLEAN"),
            "{query}: {body}"
        );
        assert!(!body.to_string().contains("leak-marker-77"), "{body}");
    }
    assert!(h.recorder.calls().is_empty());
}

#[tokio::test]
async fn get_conversation_shape_and_downstream_rejections() {
    let h = harness(true).await;
    let (status, body) = send(
        &h.router,
        admin_request("GET", "/api/v1/admin/conversations/c1", &h.gateway),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(keys(&body["data"]), sorted(&["detail"]));
    assert_eq!(body["data"]["detail"]["conversation_id"], "c1");
    assert_eq!(body["data"]["detail"]["member_count"], 3);
    assert_eq!(h.recorder.calls()[0].request, "conversation_id=c1");

    for (id, expected, expected_reason) in [
        ("missing", StatusCode::NOT_FOUND, "NOT_FOUND"),
        ("denied", StatusCode::FORBIDDEN, "PERMISSION_DENIED"),
        ("down", StatusCode::SERVICE_UNAVAILABLE, "UNAVAILABLE"),
        ("slow", StatusCode::GATEWAY_TIMEOUT, "DEADLINE_EXCEEDED"),
    ] {
        let path = format!("/api/v1/admin/conversations/{id}");
        let (status, body) = send(&h.router, admin_request("GET", &path, &h.gateway)).await;
        assert_eq!(status, expected, "{id}");
        assert_eq!(reason(&body), expected_reason, "{id}");
        // 下游文案（可能含别的标识）不回显。
        assert!(!body.to_string().contains("id-secret-1"), "{body}");
    }
}

#[tokio::test]
async fn list_participants_shape() {
    let h = harness(true).await;
    let (status, body) = send(
        &h.router,
        admin_request(
            "GET",
            "/api/v1/admin/conversations/c1/participants?include_removed=true&limit=1000",
            &h.gateway,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let data = &body["data"];
    assert_eq!(data["limit"], 500);
    assert_eq!(data["next_cursor"], serde_json::Value::Null);
    let participant = &data["participants"][0];
    assert_eq!(participant["visible_from_seq"], i64::MAX.to_string());
    for flag in ["muted", "pinned", "mention_only", "archived"] {
        assert!(participant[flag].is_null(), "{flag}: {participant}");
    }
    assert_eq!(
        h.recorder.calls()[0].request,
        "conversation_id=c1 cursor= limit=1000 include_removed=true"
    );
    let (status, _) = send(
        &h.router,
        admin_request(
            "GET",
            "/api/v1/admin/conversations/missing/participants",
            &h.gateway,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

const DEVICE_FIELDS: &[&str] = &[
    "device_id",
    "platform",
    "model",
    "os_version",
    "priority",
    "token_version",
    "last_active_at",
    "gateway_id",
    "server_id",
];

#[tokio::test]
async fn list_user_devices_shape() {
    let h = harness(true).await;
    let (status, body) = send(
        &h.router,
        admin_request("GET", "/api/v1/admin/users/u1/devices", &h.gateway),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let data = &body["data"];
    assert_eq!(keys(data), sorted(&["user_id", "devices"]));
    assert_eq!(data["user_id"], "u1");
    let device = &data["devices"][0];
    assert_eq!(keys(device), sorted(DEVICE_FIELDS));
    assert_eq!(device["priority"], "high");
    assert_eq!(device["last_active_at"], 1_700_000_000_250_i64);
    assert_eq!(h.recorder.calls()[0].method, "AdminListUserDevices");
    assert_eq!(h.recorder.calls()[0].request, "user_id=u1");
}

#[tokio::test]
async fn get_user_presence_shape() {
    let h = harness(true).await;
    let (status, body) = send(
        &h.router,
        admin_request("GET", "/api/v1/admin/users/u1/presence", &h.gateway),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let data = &body["data"];
    assert_eq!(
        keys(data),
        sorted(&["user_id", "online", "last_seen_at", "devices"])
    );
    assert_eq!(data["online"], true);
    assert_eq!(data["last_seen_at"], 1_700_000_000_000_i64);
    assert_eq!(keys(&data["devices"][0]), sorted(DEVICE_FIELDS));

    // 从未上线：Online 不回 presence，读作离线。
    let (status, body) = send(
        &h.router,
        admin_request("GET", "/api/v1/admin/users/never/presence", &h.gateway),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["online"], false);
    assert_eq!(body["data"]["last_seen_at"], serde_json::Value::Null);
}

#[tokio::test]
async fn list_user_push_traces_shape() {
    let h = harness(true).await;
    let (status, body) = send(
        &h.router,
        admin_request("GET", "/api/v1/admin/users/u1/push-traces", &h.gateway),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let data = &body["data"];
    assert_eq!(keys(data), sorted(&["user_id", "traces"]));
    assert_eq!(data["user_id"], "u1");
    let trace = &data["traces"][0];
    assert_eq!(
        keys(trace),
        sorted(&["trace_key", "conversation_id", "first_at_ms", "entries"])
    );
    assert_eq!(trace["trace_key"], "m-9");
    assert_eq!(trace["conversation_id"], "c1");
    assert_eq!(trace["first_at_ms"], 1_700_000_000_000_i64);
    let entry = &trace["entries"][0];
    assert_eq!(
        keys(entry),
        sorted(&["at_ms", "stage", "device_id", "fields"])
    );
    assert_eq!(entry["stage"], "route");
    assert_eq!(entry["fields"]["state"], "parked");
    assert_eq!(trace["entries"][1]["stage"], "receipt");
    let calls = h.recorder.calls();
    assert_eq!(calls[0].method, "AdminQueryPushTrace");
    assert_eq!(calls[0].request, "user_id=u1 message_id=- limit=-");

    // 按消息查：消息 ID 原样（去空白）到达 Push Proxy；过期或不存在的消息是空列表。
    h.recorder.clear();
    let (status, body) = send(
        &h.router,
        admin_request(
            "GET",
            "/api/v1/admin/users/u1/push-traces?message_id=m-8&limit=500",
            &h.gateway,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body["data"]["traces"].is_null());
    assert_eq!(
        h.recorder.calls()[0].request,
        "user_id=u1 message_id=m-8 limit=500"
    );

    // Push Proxy 拒绝显式的零条限制。
    h.recorder.clear();
    let (status, body) = send(
        &h.router,
        admin_request(
            "GET",
            "/api/v1/admin/users/u1/push-traces?limit=0",
            &h.gateway,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(reason(&body), "INVALID_ARGUMENT");
    assert_eq!(h.recorder.calls().len(), 1);

    // 下游不可用：503，不回显下游文案。
    let (status, body) = send(
        &h.router,
        admin_request("GET", "/api/v1/admin/users/down/push-traces", &h.gateway),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(reason(&body), "UNAVAILABLE");
    assert!(!body.to_string().contains("id-secret-1"));
}

/// 投递健康：`core:push:read`，按厂商一行，计数为零照样有字段。
#[tokio::test]
async fn push_health_shape() {
    let h = harness(true).await;
    assert_eq!(
        descriptor_permission("GET", "/api/v1/admin/push/health").as_deref(),
        Some("core:push:read")
    );
    let (status, body) = send(
        &h.router,
        admin_request("GET", "/api/v1/admin/push/health", &h.gateway),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let providers = body["data"]["providers"].as_array().expect("providers");
    assert_eq!(providers.len(), 4);
    let fcm = &providers[1];
    assert_eq!(
        keys(fcm),
        sorted(&[
            "provider",
            "last_hour",
            "last_day",
            "last_error_code",
            "last_error_at_ms"
        ])
    );
    assert_eq!(fcm["provider"], "fcm");
    assert_eq!(fcm["last_hour"]["failure"], 1);
    assert_eq!(fcm["last_day"]["dead_tokens"], 1);
    assert_eq!(fcm["last_error_code"], "UNREGISTERED");
    assert_eq!(h.recorder.calls()[0].method, "AdminQueryPushHealth");
}

/// 测试推送：`core:push:write`，命令要审计原因与幂等键；请求体原样到 Push Proxy，类型化的拒绝原因
/// （没有绑定 404、限频 429）原样回给控制台。
#[tokio::test]
async fn send_test_push_shape_and_refusals() {
    let h = harness(true).await;
    let path = "/api/v1/admin/push/tests";
    assert_eq!(
        descriptor_permission("POST", path).as_deref(),
        Some("core:push:write")
    );
    let token = h.gateway.token_for("POST", path);
    let (status, body) = send(
        &h.router,
        request_with_body(
            "POST",
            path,
            Some(&token),
            WRITE_HEADERS,
            Some(r#"{"user_id":"u1","device_id":"d1"}"#),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let result = &body["data"]["results"][0];
    assert_eq!(keys(result), sorted(&["device_id", "provider", "outcome"]));
    assert_eq!(result["outcome"], "accepted");
    let calls = h.recorder.calls();
    assert_eq!(calls[0].method, "AdminSendTestPush");
    assert_eq!(calls[0].request, "user_id=u1 device_id=d1");

    for (user, http, expected) in [
        ("u-none", StatusCode::NOT_FOUND, "PUSH_TEST_NO_BINDING"),
        (
            "u-busy",
            StatusCode::TOO_MANY_REQUESTS,
            "PUSH_TEST_RATE_LIMITED",
        ),
    ] {
        let (status, body) = send(
            &h.router,
            request_with_body(
                "POST",
                path,
                Some(&token),
                WRITE_HEADERS,
                Some(&format!(r#"{{"user_id":"{user}"}}"#)),
            ),
        )
        .await;
        assert_eq!(status, http, "{body}");
        assert_eq!(reason(&body), expected);
    }
}

#[tokio::test]
async fn kick_user_dispatches_one_command_in_the_signed_app() {
    let h = harness(true).await;
    let path = "/api/v1/admin/users/u1/kick";
    let token = h.gateway.token_for("POST", path);
    let (status, body) = send(
        &h.router,
        request("POST", path, Some(&token), WRITE_HEADERS),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["kicked"], serde_json::json!(["d1"]));
    let calls = h.recorder.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].method, "AdminKickUser");
    assert_eq!(
        calls[0].request,
        "user_id=u1 reason=incident-42 containment"
    );
    assert_descriptor_context(&calls[0], &token, "core:users:kick");

    // The forwarded command assertion cannot read Online presence.
    use flare_im_core_protocol_grpc::signaling::online::{
        AdminGetUserPresenceRequest, online_admin_service_client::OnlineAdminServiceClient,
    };
    let channel = tonic::transport::Channel::from_shared(format!("http://{}", h.downstream))
        .unwrap()
        .connect_lazy();
    let mut forbidden_read = tonic::Request::new(AdminGetUserPresenceRequest {
        user_id: "u1".into(),
    });
    forbidden_read
        .metadata_mut()
        .insert("x-flare-ctx", calls[0].signed_context[0].parse().unwrap());
    let error = OnlineAdminServiceClient::new(channel)
        .admin_get_user_presence(forbidden_read)
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::PermissionDenied);
}

#[tokio::test]
async fn kick_device_shape_and_rejections() {
    let h = harness(true).await;
    let (status, body) = send(
        &h.router,
        admin_request("POST", "/api/v1/admin/users/u1/devices/d1/kick", &h.gateway),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let data = &body["data"];
    assert_eq!(keys(data), sorted(&["user_id", "device_id", "kicked"]));
    assert_eq!(data["kicked"], true);
    assert_eq!(
        h.recorder.calls()[0].request,
        "user_id=u1 device_id=d1 reason=incident-42 containment"
    );
    for (device, expected) in [
        ("d-gone", StatusCode::NOT_FOUND),
        ("d-foreign", StatusCode::FORBIDDEN),
        ("d-down", StatusCode::SERVICE_UNAVAILABLE),
    ] {
        let path = format!("/api/v1/admin/users/u1/devices/{device}/kick");
        let (status, body) = send(&h.router, admin_request("POST", &path, &h.gateway)).await;
        assert_eq!(status, expected, "{device}: {body}");
    }
}

#[tokio::test]
async fn kick_all_targets_only_the_signed_application() {
    let h = harness(true).await;
    let (status, body) = send(
        &h.router,
        admin_request("POST", "/api/v1/admin/app/kick-all", &h.gateway),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let data = &body["data"];
    assert_eq!(keys(data), sorted(&["app_id", "kicked"]));
    assert_eq!(data["app_id"], APP);
    assert_eq!(data["kicked"], 3);
    let calls = h.recorder.calls();
    assert_eq!(calls[0].method, "AdminKickApp");
    assert_eq!(
        calls[0].request,
        format!("app_id={APP} reason=incident-42 containment")
    );

    h.recorder.clear();
    let path = "/api/v1/admin/app/kick-all";
    let other = h.gateway.token_for_app("POST", path, OTHER_APP);
    let (status, body) = send(
        &h.router,
        request("POST", path, Some(&other), WRITE_HEADERS),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(h.recorder.calls().is_empty());
}

#[tokio::test]
async fn app_runtime_shape() {
    let h = harness(true).await;
    let (status, body) = send(
        &h.router,
        admin_request("GET", "/api/v1/admin/app/runtime", &h.gateway),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let data = &body["data"];
    assert_eq!(
        keys(data),
        sorted(&[
            "app_id",
            "projected",
            "name",
            "status",
            "quota",
            "settings_json",
            "version",
            "projected_at",
            "updated_at",
        ])
    );
    assert_eq!(data["status"], "suspended");
    assert_eq!(data["version"], "9");
    assert_eq!(data["settings_json"], r#"{"locale":"zh-CN"}"#);
    assert_eq!(
        keys(&data["quota"]),
        sorted(&[
            "max_users",
            "max_groups",
            "max_group_members",
            "send_qps",
            "sync_pull_qps",
            "max_online_devices_per_user",
        ])
    );
    assert_eq!(data["quota"]["max_online_devices_per_user"], 3);
    assert_eq!(data["projected_at"], 1_700_000_000_000_i64);
    assert_eq!(h.recorder.calls()[0].method, "GetAppRuntime");
}

#[tokio::test]
async fn app_capabilities_shape() {
    let h = harness(true).await;
    let (status, body) = send(
        &h.router,
        admin_request("GET", "/api/v1/admin/capabilities/app", &h.gateway),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let data = &body["data"];
    assert_eq!(keys(data), sorted(&["app_id", "switches"]));
    assert_eq!(
        keys(&data["switches"][0]),
        sorted(&["capability_id", "enabled", "updated_at"])
    );
    assert_eq!(data["switches"][1]["enabled"], false);
    assert_eq!(data["switches"][1]["updated_at"], serde_json::Value::Null);
    assert_eq!(h.recorder.calls()[0].method, "ListAppCapabilitySwitches");
}

#[tokio::test]
async fn plugins_shape_and_filter() {
    let h = harness(true).await;
    let (status, body) = send(
        &h.router,
        admin_request(
            "GET",
            "/api/v1/admin/plugins?capability_id=example.poll",
            &h.gateway,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let data = &body["data"];
    assert_eq!(keys(data), sorted(&["app_id", "plugins"]));
    assert_eq!(data["app_id"], APP);
    let ids: Vec<_> = data["plugins"]
        .as_array()
        .unwrap()
        .iter()
        .map(|plugin| plugin["plugin_id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(ids, ["plugin-a", "plugin-b"]);
    assert_eq!(
        keys(&data["plugins"][0]),
        sorted(&[
            "plugin_id",
            "capability_id",
            "grpc_authority",
            "plugin_version",
            "api_version",
            "manifest_sha256",
            "declared_operations",
            "unverified",
        ])
    );
    // 请求里的应用取自签名，不取自任何头或查询参数。
    let call = &h.recorder.calls()[0];
    assert_eq!(call.method, "ListRegisteredPlugins");
    assert_eq!(
        call.request,
        format!("app_id={APP} capability_id=example.poll")
    );
    assert_forwarded_for_route(call, &h.gateway, "GET", "/api/v1/admin/plugins");
}

#[tokio::test]
async fn capability_routes_answer_503_when_the_downstream_is_disabled() {
    let h = harness(false).await;
    for path in [
        "/api/v1/admin/app/runtime",
        "/api/v1/admin/capabilities/app",
        "/api/v1/admin/capabilities/catalog",
        "/api/v1/admin/plugins",
        "/api/v1/admin/hooks",
    ] {
        let (status, body) = send(&h.router, admin_request("GET", path, &h.gateway)).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{path}");
        assert_eq!(reason(&body), "UNAVAILABLE", "{path}");
    }
    // 其他 ADM-01 路由不受影响。
    let (status, _) = send(
        &h.router,
        admin_request("GET", "/api/v1/admin/conversations", &h.gateway),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(h.recorder.calls().len(), 1);
}

/// 进审计日志的三个请求头有长度上限：原因解码后 512 字节（原始头值 1536 字节），请求号与幂等键
/// 各 128 字节。超长回 400 `ADMIN_AUDIT_HEADER_TOO_LONG`，写与敏感读都一样，请求到不了下游；
/// 恰好在上限上的照常执行。
#[tokio::test]
async fn over_long_audit_headers_are_400_and_never_reach_downstream() {
    let h = harness(false).await;
    let reason_at_limit = "r".repeat(512);
    let id_at_limit = "i".repeat(128);
    let cases = [
        ("POST", "/api/v1/admin/users/u1/kick", "x-audit-reason", 512),
        (
            "POST",
            "/api/v1/admin/users/u1/kick",
            "idempotency-key",
            128,
        ),
        (
            "GET",
            "/api/v1/admin/users/u1/devices",
            "x-audit-reason",
            512,
        ),
    ];
    for (method, path, name, max) in cases {
        let too_long = "x".repeat(max + 1);
        let mut extra: Vec<(&str, &str)> = if method == "POST" {
            WRITE_HEADERS
                .iter()
                .copied()
                .filter(|(header, _)| *header != name)
                .collect()
        } else {
            Vec::new()
        };
        extra.push((name, &too_long));
        let token = h.gateway.token_for(method, path);
        let (status, body) = send(&h.router, request(method, path, Some(&token), &extra)).await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "{method} {path} {name}: {body}"
        );
        let error = if name == "idempotency-key" {
            "INVALID_IDEMPOTENCY_KEY"
        } else {
            "INVALID_AUDIT_REASON"
        };
        assert_eq!(reason(&body), error, "{name}");
        assert!(h.recorder.calls().is_empty(), "{method} {path} {name}");
    }

    let at_limit = [
        ("x-audit-reason", reason_at_limit.as_str()),
        ("idempotency-key", id_at_limit.as_str()),
        ("x-request-id", id_at_limit.as_str()),
    ];
    let token = h.gateway.token_for("POST", "/api/v1/admin/users/u1/kick");
    let (status, body) = send(
        &h.router,
        request(
            "POST",
            "/api/v1/admin/users/u1/kick",
            Some(&token),
            &at_limit,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(!h.recorder.calls().is_empty());
}

/// `x-audit-reason` 是百分号编码的 UTF-8（控制台用 `encodeURIComponent`）：中文原因解码后交给
/// Online 作踢线原因；坏的编码、解码后不是 UTF-8、重复的头回 400 `ADMIN_AUDIT_REASON_INVALID`，
/// 解码后超过 512 字节或原始值超过 1536 字节回 400 `ADMIN_AUDIT_HEADER_TOO_LONG`；读写都一样，
/// 被拒的请求到不了下游。
#[tokio::test]
async fn the_audit_reason_is_percent_encoded_utf8() {
    let h = harness(false).await;
    let kick = "/api/v1/admin/users/u1/devices/d1/kick";
    let devices = "/api/v1/admin/users/u1/devices";
    let with_reason = |reason: &str| -> Vec<(String, String)> {
        vec![
            ("x-audit-reason".to_string(), reason.to_string()),
            ("idempotency-key".to_string(), "idem-9".to_string()),
        ]
    };
    let send_with = |method: &'static str, path: &'static str, headers: Vec<(String, String)>| {
        let token = h.gateway.token_for(method, path);
        let router = h.router.clone();
        async move {
            let extra: Vec<(&str, &str)> = headers
                .iter()
                .map(|(name, value)| (name.as_str(), value.as_str()))
                .collect();
            send(&router, request(method, path, Some(&token), &extra)).await
        }
    };

    // encodeURIComponent("清理违规 spam")
    let encoded = "%E6%B8%85%E7%90%86%E8%BF%9D%E8%A7%84%20spam";
    let (status, body) = send_with("POST", kick, with_reason(encoded)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        h.recorder.calls()[0].request,
        "user_id=u1 device_id=d1 reason=清理违规 spam"
    );
    h.recorder.clear();

    // 512 bytes once decoded pass; 513 do not, though the raw value is within 1536 bytes.
    let at_limit = "%E4%B8%AD".repeat(170) + "ab";
    let (status, body) = send_with("POST", kick, with_reason(&at_limit)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        h.recorder.calls()[0]
            .request
            .ends_with(&format!("{}ab", "中".repeat(170)))
    );
    h.recorder.clear();

    let over_decoded = "%E4%B8%AD".repeat(170) + "abc";
    let over_raw = "%41".repeat(512) + "A";
    assert!(over_decoded.len() <= 1536 && over_raw.len() > 1536);
    for (method, path) in [("POST", kick), ("GET", devices)] {
        for value in [over_decoded.as_str(), over_raw.as_str()] {
            let (status, body) = send_with(method, path, with_reason(value)).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{method} {path}: {body}");
            assert_eq!(reason(&body), "INVALID_AUDIT_REASON", "{method} {path}");
        }
        for malformed in ["%ZZ", "50%", "%E6%B8", "%FF%FE"] {
            let (status, body) = send_with(method, path, with_reason(malformed)).await;
            assert_eq!(
                status,
                StatusCode::BAD_REQUEST,
                "{method} {path} {malformed}: {body}"
            );
            assert_eq!(
                reason(&body),
                "INVALID_AUDIT_REASON",
                "{method} {path} {malformed}"
            );
        }
        let mut repeated = with_reason("first");
        repeated.push(("x-audit-reason".to_string(), "second".to_string()));
        let (status, body) = send_with(method, path, repeated).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{method} {path}: {body}");
        assert_eq!(reason(&body), "DUPLICATE_HEADER");
    }
    assert!(h.recorder.calls().is_empty(), "{:?}", h.recorder.calls());

    // Blank once decoded is no reason: a write is refused as without one.
    let (status, body) = send_with("POST", kick, with_reason("%20%20")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(h.recorder.calls().is_empty());
}

/// 路径参数由共享网关的描述符绑定校验：百分号编码、空格、超过 128 字节或带 `/` 的
/// 参数不是管理路由的参数，回类型化 404 `NOT_FOUND`，不回显取值，不调用下游。网关 admin 分区
/// 用同一张表解析，这些请求在那一侧就已经是 404。
#[tokio::test]
async fn invalid_path_parameters_are_typed_not_found_without_echo() {
    let h = harness(true).await;
    let long = "a".repeat(129);
    let cases = [
        (
            "GET",
            "/api/v1/admin/conversations/leak-marker-77%FF".to_string(),
        ),
        (
            "GET",
            "/api/v1/admin/conversations/leak-marker-77%FF/participants".to_string(),
        ),
        (
            "GET",
            "/api/v1/admin/users/leak-marker-77%FF/devices".to_string(),
        ),
        (
            "GET",
            "/api/v1/admin/users/leak-marker-77%20x/presence".to_string(),
        ),
        (
            "POST",
            "/api/v1/admin/users/leak-marker-77%FF/kick".to_string(),
        ),
        (
            "POST",
            "/api/v1/admin/users/u1/devices/leak-marker-77%FF/kick".to_string(),
        ),
        ("GET", format!("/api/v1/admin/users/{long}/presence")),
    ];
    for (method, path) in cases {
        // The permission is the route's; only the parameter is invalid.
        let pattern = path
            .replace("leak-marker-77%FF", "x")
            .replace("leak-marker-77%20x", "x");
        let pattern = pattern.replace(&long, "x");
        let token = h.gateway.token_for(method, &pattern);
        let extra = if method == "POST" { WRITE_HEADERS } else { &[] };
        let (status, body) = send(&h.router, request(method, &path, Some(&token), extra)).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method} {path}: {body}");
        assert_eq!(body["code"], 404, "{method} {path}: {body}");
        let expected = if descriptor_permission(method, &pattern).is_some() {
            "ROUTE_NOT_FOUND"
        } else {
            "NOT_FOUND"
        };
        assert_eq!(reason(&body), expected, "{method} {path}: {body}");
        assert!(!body.to_string().contains("leak-marker-77"), "{body}");
    }
    assert!(h.recorder.calls().is_empty());
}
