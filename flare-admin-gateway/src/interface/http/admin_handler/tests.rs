use super::super::admin_contract::{
    EnterprisePolicyAuthority, EnterprisePolicyStatus, EnterpriseProtectedOperation,
    RetentionEnforcementAnchor,
};
use super::*;
use flare_im_core_service_kit::gateway::{
    GatewayGrpcConfig, GatewaySettings, RateLimitConfig, ServerConfig, TracingConfig,
};
use flare_im_server_runtime::auth::{AuthProviderConfig, AuthProviderMode};
use flare_im_server_runtime_base::context::keys;

#[test]
fn admin_capabilities_expose_api_boundaries_without_admin_console() {
    let capabilities = build_admin_capabilities();

    assert_eq!(capabilities.service, "flare-admin-gateway");
    assert!(
        capabilities
            .required_scopes
            .iter()
            .any(|scope| scope == "admin_gateway:admin")
    );
    assert!(
        capabilities
            .endpoints
            .iter()
            .any(|endpoint| endpoint.path == "/api/v1/admin/auth/check")
    );
    assert_eq!(
        capabilities.organization_policy.status,
        EnterprisePolicyStatus::ExternalPolicyRequired
    );
    assert_eq!(
        capabilities.organization_policy.authority,
        EnterprisePolicyAuthority::BusinessAdminIdentityProvider
    );
    assert_eq!(
        capabilities.data_residency_policy.tenant_routing_key,
        keys::TENANT_ID
    );
    assert!(
        capabilities
            .retention_legal_policy
            .enforcement_anchors
            .contains(&RetentionEnforcementAnchor::CapabilityAuditLog)
    );
    assert!(
        capabilities
            .data_residency_policy
            .protected_operations
            .contains(&EnterpriseProtectedOperation::MessageExport)
    );
}

#[test]
fn admin_upstreams_are_built_from_gateway_grpc_config() {
    let settings = test_settings();

    let response = build_gateway_upstreams(&settings, None);

    // Only the downstreams the gateway connects: no Message Ingest, no Orchestrator.
    let names: Vec<_> = response
        .upstreams
        .iter()
        .map(|upstream| upstream.name.as_str())
        .collect();
    assert_eq!(
        names,
        [
            "media",
            "conversation",
            "signaling-online",
            "storage-reader",
            "push-proxy"
        ]
    );
    assert!(
        response
            .upstreams
            .iter()
            .any(|upstream| upstream.name == "conversation"
                && upstream.route == "discovery://flare-conversation")
    );
    let snapshot = serde_json::to_string(&build_gateway_config_snapshot(&settings, None)).unwrap();
    assert!(!snapshot.contains("message_ingest"));
    assert!(!snapshot.contains("message_orchestrator"));
}

#[test]
fn admin_config_snapshot_reports_staff_context_whatever_the_unused_auth_settings() {
    // 网关设置里的 auth 是 API Gateway 那套（这里故意配成 http_hook 带 URL 与密钥），
    // Admin Gateway 不用它，快照也不能转述它。
    let hook = test_settings();
    let mut core_jwt = test_settings();
    core_jwt.auth = AuthProviderConfig::default();
    assert_eq!(core_jwt.auth.mode, AuthProviderMode::CoreJwt);

    for settings in [&hook, &core_jwt] {
        let snapshot = build_gateway_config_snapshot(settings, None);
        assert_eq!(snapshot.auth.mode, "staff_context_ed25519");
        assert_eq!(snapshot.auth.hook_url, None);
        assert_eq!(snapshot.auth.hook_timeout_ms, 0);
        assert_eq!(snapshot.auth.hook_secret_header, "");
        assert_eq!(snapshot.auth.hook_secret_configured, None);
        assert!(snapshot.redacted_fields.is_empty());
    }
}

#[test]
fn admin_config_snapshot_reports_no_rate_limit_whatever_the_settings() {
    // Admin Gateway 没有限流层：设置里开着 1000/2000 也不能报成在限流。
    let settings = test_settings();
    assert!(settings.rate_limit.enabled);
    let snapshot = build_gateway_config_snapshot(&settings, None);
    assert!(!snapshot.rate_limit.enabled);
    assert_eq!(snapshot.rate_limit.requests_per_second, 0);
    assert_eq!(snapshot.rate_limit.burst_capacity, 0);
}

#[test]
fn capability_upstream_is_listed_only_when_enabled() {
    let settings = test_settings();
    let capability = CapabilityDownstreamConfig {
        service_url: "discovery://flare-capability".to_string(),
        static_fallback: "http://127.0.0.1:50110".to_string(),
    };

    let response = build_gateway_upstreams(&settings, Some(&capability));
    assert_eq!(response.upstreams.len(), 6);
    let upstream = response.upstreams.last().unwrap();
    assert_eq!(upstream.name, "capability");
    assert_eq!(
        upstream.static_fallback.as_deref(),
        Some("http://127.0.0.1:50110")
    );
    assert_eq!(build_gateway_health(Some(&capability)).upstream_count, 6);
    assert_eq!(build_gateway_health(None).upstream_count, 5);
    let snapshot = build_gateway_config_snapshot(&settings, Some(&capability));
    assert_eq!(
        snapshot.grpc.capability_service_url.as_deref(),
        Some("discovery://flare-capability")
    );
    assert_eq!(
        build_gateway_config_snapshot(&settings, None)
            .grpc
            .capability_service_url,
        None
    );
}

#[test]
fn admin_routes_mark_management_routes_as_admin_only() {
    let response = build_gateway_routes();

    assert!(
        response
            .routes
            .iter()
            .any(|route| route.path == "/api/v1/admin/gateway/config"
                && route.admin_required
                && !route.write)
    );
}

/// The route inventory is the shared Core admin route table, one entry each, with the
/// same write flags.
#[test]
fn admin_route_inventory_matches_the_shared_core_admin_route_table() {
    use flare_im_server_runtime::auth::core_admin::{ADMIN_ROOT, ROUTES};
    let inventory = build_gateway_routes().routes;
    assert_eq!(inventory.len(), ROUTES.len());
    for route in ROUTES {
        let listed = inventory
            .iter()
            .find(|listed| {
                listed.method == route.method
                    && listed.path == format!("{ADMIN_ROOT}{}", route.pattern)
            })
            .unwrap_or_else(|| panic!("{} {} is not listed", route.method, route.pattern));
        assert_eq!(
            listed.write, route.write,
            "{} {}",
            route.method, route.pattern
        );
    }
}

fn test_settings() -> GatewaySettings {
    GatewaySettings {
        server: ServerConfig {
            bind: "0.0.0.0".to_string(),
            port: 50050,
            timeout_secs: 30,
            max_body_size: 16 * 1024 * 1024,
        },
        grpc: GatewayGrpcConfig {
            media_service_url: "discovery://flare-media".to_string(),
            message_ingest_service_url: "discovery://flare-message-ingest".to_string(),
            message_orchestrator_service_url: "discovery://flare-orchestrator".to_string(),
            conversation_service_url: "discovery://flare-conversation".to_string(),
            online_service_url: "discovery://flare-signaling-online".to_string(),
            storage_reader_service_url: "discovery://flare-storage-reader".to_string(),
            push_proxy_service_url: "discovery://flare-push-proxy".to_string(),
            media_static_fallback: "http://127.0.0.1:60081".to_string(),
            message_ingest_static_fallback: "http://127.0.0.1:50182".to_string(),
            message_orchestrator_static_fallback: "http://127.0.0.1:50181".to_string(),
            conversation_static_fallback: "http://127.0.0.1:50090".to_string(),
            online_static_fallback: "http://127.0.0.1:50061".to_string(),
            storage_reader_static_fallback: "http://127.0.0.1:60083".to_string(),
            push_proxy_static_fallback: "http://127.0.0.1:50091".to_string(),
            connect_timeout_secs: 5,
            request_timeout_secs: 10,
        },
        auth: AuthProviderConfig {
            mode: AuthProviderMode::HttpHook,
            hook_url: Some("https://auth.example.com/validate".to_string()),
            hook_timeout_ms: 800,
            hook_secret_header: "x-flare-auth-hook-secret".to_string(),
            hook_secret: Some("secret-value".to_string()),
            ..AuthProviderConfig::default()
        },
        rate_limit: RateLimitConfig {
            enabled: true,
            requests_per_second: 1000,
            burst_capacity: 2000,
        },
        tracing: TracingConfig {
            enabled: true,
            service_name: "flare-gateway".to_string(),
            sample_rate: 1.0,
        },
    }
}
