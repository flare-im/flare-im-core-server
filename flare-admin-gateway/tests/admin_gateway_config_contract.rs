//! `GET /api/v1/admin/gateway/config` 的认证与限流两节：如实报告 Admin Gateway 只验网关签的
//! Staff 上下文（Cell Ed25519 公钥集）、不做请求限流，不转述快照里的认证与限流设置。
//!
//! 平台原样转发这份快照并登记了它的结构，所以这里同时钉住响应里 `auth` 的字段集与 OpenAPI 的
//! `AdminAuthConfigSnapshot` 字段集。
mod common;

use axum::http::StatusCode;
use common::*;
use flare_im_core_service_kit::gateway::{
    GatewayGrpcSettings, GatewayScope, GatewaySettings, RateLimitConfig,
};
use flare_im_server_runtime::auth::{AuthProviderConfig, AuthProviderMode};
use serde_json::json;

const HOOK_URL: &str = "https://admin-auth.example.com/validate";
const HOOK_SECRET_MARKER: &str = "hook-secret-marker-not-a-real-key";

/// 快照里的设置带着一套 http_hook 认证（URL 与 hook 密钥）和开着的限流：Admin Gateway 从不使用它们。
fn settings_with_unused_hook() -> GatewaySettings {
    let registry: flare_im_server_runtime_config::Registry =
        serde_json::from_value(json!({})).unwrap();
    GatewaySettings::new(
        GatewayScope::Admin,
        "127.0.0.1:50051".parse().unwrap(),
        None,
        GatewayGrpcSettings::default().downstream(GatewayScope::Admin, &registry),
        AuthProviderConfig {
            mode: AuthProviderMode::HttpHook,
            hook_url: Some(HOOK_URL.to_string()),
            hook_secret: Some(HOOK_SECRET_MARKER.to_string()),
            hook_secret_header: "x-custom-hook".to_string(),
            ..AuthProviderConfig::default()
        },
        RateLimitConfig::default(),
    )
}

#[tokio::test]
async fn gateway_config_reports_staff_context_ed25519_and_no_hook() {
    let h = harness(true).await;
    let router = h
        .router
        .clone()
        .layer(axum::Extension(settings_with_unused_hook()));

    let (status, body) = send(
        &router,
        admin_request("GET", "/api/v1/admin/gateway/config", &h.gateway),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let data = &body["data"];
    assert_eq!(
        keys(data),
        sorted(&[
            "server",
            "grpc",
            "auth",
            "rate_limit",
            "tracing",
            "redacted_fields"
        ])
    );
    assert_eq!(
        data["auth"],
        json!({
            "mode": "staff_context_ed25519",
            "hook_url": null,
            "hook_timeout_ms": 0,
            "hook_secret_header": "",
            "hook_secret_configured": null,
        })
    );
    assert_eq!(
        data["rate_limit"],
        json!({
            "enabled": false,
            "requests_per_second": 0,
            "burst_capacity": 0,
        })
    );
    // 快照里没有密钥材料，也就没有打码字段。
    assert_eq!(data["redacted_fields"], json!([]));
    let rendered = body.to_string();
    for unused in [
        HOOK_URL,
        HOOK_SECRET_MARKER,
        "x-custom-hook",
        "http_hook",
        "core_jwt",
    ] {
        assert!(!rendered.contains(unused), "{unused} leaked: {rendered}");
    }

    // 未经 Staff 认证仍是 401：快照本身也只对已验过的 Staff 上下文开放。
    let (status, _) = send(
        &router,
        request("GET", "/api/v1/admin/gateway/config", None, &[]),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn openapi_pins_the_auth_snapshot_fields() {
    let h = harness(true).await;
    let (status, doc) = send(
        &h.router,
        request("GET", "/api-doc/openapi.json", None, &[]),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let schema = &doc["components"]["schemas"]["AdminAuthConfigSnapshot"];
    assert_eq!(
        keys(&schema["properties"]),
        sorted(&[
            "mode",
            "hook_url",
            "hook_timeout_ms",
            "hook_secret_header",
            "hook_secret_configured",
        ]),
        "{schema}"
    );
    let description = schema["properties"]["mode"]["description"]
        .as_str()
        .unwrap_or_default();
    assert!(description.contains("staff_context_ed25519"), "{schema}");
}
