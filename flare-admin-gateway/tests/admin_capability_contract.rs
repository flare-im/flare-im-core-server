//! Generated Capability management contract.
mod common;

use axum::http::StatusCode;
use common::*;

fn reason(body: &serde_json::Value) -> &str {
    body["reason"].as_str().unwrap_or_default()
}

#[tokio::test]
async fn capability_catalog_shape() {
    let h = harness(true).await;
    let (status, body) = send(
        &h.router,
        admin_request("GET", "/api/v1/admin/capabilities/catalog", &h.gateway),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let data = &body["data"];
    assert_eq!(keys(data), sorted(&["capabilities"]));
    let ids: Vec<_> = data["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["capability_id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(ids, ["ai.summary", "example.poll"]);
    assert_eq!(
        keys(&data["capabilities"][0]),
        sorted(&[
            "capability_id",
            "plugin_id",
            "version",
            "scope",
            "visibility",
            "permissions",
            "timeout_ms",
            "description",
        ])
    );
    assert_eq!(h.recorder.calls()[0].method, "ListCapabilities");
}

#[tokio::test]
async fn app_capability_switch_targets_the_signed_application() {
    let h = harness(true).await;
    let (status, body) = send(
        &h.router,
        admin_request_with_body(
            "PUT",
            "/api/v1/admin/capabilities/app/example.poll",
            &h.gateway,
            Some(r#"{"enabled":false}"#),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let data = &body["data"];
    assert_eq!(
        keys(data),
        sorted(&["app_id", "capability_id", "enabled", "message"])
    );
    assert_eq!(data["app_id"], APP);
    assert_eq!(data["capability_id"], "example.poll");
    assert_eq!(data["enabled"], false);
    let call = &h.recorder.calls()[0];
    assert_eq!(call.method, "SetAppCapabilitySwitch");
    assert_eq!(
        call.request,
        format!("app_id={APP} capability_id=example.poll enabled=false")
    );

    h.recorder.clear();
    let path = "/api/v1/admin/capabilities/app/example.poll";
    let other = h.gateway.token_for_app("PUT", path, OTHER_APP);
    let (status, _) = send(
        &h.router,
        request_with_body(
            "PUT",
            path,
            Some(&other),
            WRITE_HEADERS,
            Some(r#"{"enabled":true}"#),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert!(h.recorder.calls().is_empty());

    // 下游拒绝与请求体错误。
    for (capability, expected) in [
        ("denied", StatusCode::FORBIDDEN),
        ("down", StatusCode::SERVICE_UNAVAILABLE),
    ] {
        let path = format!("/api/v1/admin/capabilities/app/{capability}");
        let (status, body) = send(
            &h.router,
            admin_request_with_body("PUT", &path, &h.gateway, Some(r#"{"enabled":true}"#)),
        )
        .await;
        assert_eq!(status, expected, "{capability}: {body}");
        assert!(!body.to_string().contains("id-secret-1"), "{body}");
    }
    let (status, body) = send(
        &h.router,
        admin_request_with_body(
            "PUT",
            "/api/v1/admin/capabilities/app/example.poll",
            &h.gateway,
            Some(r#"{"enabled":"leak-marker-77"}"#),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(reason(&body), "INVALID_PROTO_JSON");
    assert!(!body.to_string().contains("leak-marker-77"));
}
