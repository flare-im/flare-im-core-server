const CARGO_TOML: &str = include_str!("../Cargo.toml");
const MAIN_RS: &str = include_str!("../src/main.rs");
const SERVICE_RS: &str = include_str!("../src/bootstrap/mod.rs");
const ROUTER_RS: &str = include_str!("../src/interface/http/router.rs");
const MESSAGE_HANDLER_RS: &str = include_str!("../src/interface/http/message_handler.rs");

#[test]
fn crate_surface_and_runtime_service_contract_are_api_gateway() {
    assert!(CARGO_TOML.contains("name = \"flare-api-gateway\""));
    assert!(CARGO_TOML.contains("name = \"flare_api_gateway\""));
    assert!(MAIN_RS.contains("flare_api_gateway::bootstrap::run().await"));

    assert!(SERVICE_RS.contains("create_public_router"));
    assert!(SERVICE_RS.contains("GatewayEnvScope::Api"));
    assert!(SERVICE_RS.contains("API_GATEWAY"));
    assert!(SERVICE_RS.contains("config/services/flare-api-gateway.toml"));

    let old_service_const = ["CORE", "GATEWAY"].join("_");
    let old_config_path = ["config/services/core", "gateway.toml"].join("_");
    assert!(!SERVICE_RS.contains(&old_service_const));
    assert!(!SERVICE_RS.contains(&old_config_path));
}

#[test]
fn public_router_exposes_bff_routes_and_keeps_admin_out() {
    for route in [
        ".nest(\"/api/v1/auth\"",
        ".nest(\"/api/v1/medias\"",
        ".nest(\"/api/v1/messages\"",
        ".nest(\"/api/v1/conversations\"",
        ".nest(\"/api/v1/presence\"",
        ".nest(\"/api/v1/devices\"",
        ".route(\"/api-doc/openapi.json\"",
        ".route(\"/swagger-ui\"",
        ".route(\"/health\"",
    ] {
        assert!(ROUTER_RS.contains(route), "missing public route: {route}");
    }

    assert!(
        !ROUTER_RS.contains("/api/v1/admin"),
        "admin routes belong to flare-admin-gateway, not flare-api-gateway"
    );
}

#[test]
fn protected_api_groups_are_wrapped_by_gateway_auth() {
    assert!(ROUTER_RS.contains("gateway_auth_middleware"));
    // Each group is a `let` binding or a builder function that ends at the next blank line.
    for group in [
        "fn media_routes(",
        "let message_router = ",
        "let conversation_router = ",
        "fn presence_routes(",
        "let device_router = ",
        "let capability_router = ",
    ] {
        let start = ROUTER_RS
            .find(group)
            .unwrap_or_else(|| panic!("{group} missing"));
        let rest = &ROUTER_RS[start..];
        let body = &rest[..rest.find("\n\n").unwrap_or(rest.len())];
        assert!(
            body.contains(".route_layer(middleware::from_fn(gateway_auth_middleware))"),
            "{group} is not protected by gateway auth"
        );
    }
}

/// `api.calls` 由鉴权中间件按请求里的记录器计数，记录器靠启动层的 Extension 注入：少了这一层，
/// 计数会悄悄停掉而请求照常成功。flush 循环也必须挂进运行时。
#[test]
fn usage_recorder_is_wired_into_the_public_app() {
    assert!(SERVICE_RS.contains("UsageReporter::from_env(\"flare-api-gateway\")"));
    assert!(SERVICE_RS.contains(".layer(axum::Extension(usage.recorder()))"));
    assert!(SERVICE_RS.contains("usage.run(shutdown_rx)"));
}

/// 签发/刷新接口在拿到 token 之前调用，不能套 bearer 中间件；生命周期实现必须在 server-core。
#[test]
fn auth_token_routes_are_public_and_delegate_lifecycle_to_server_core() {
    // 只看 `let auth_router = ...;` 这一条语句：它没有花括号，按函数体截取会一直读到后面别的路由。
    let start = ROUTER_RS
        .find("let auth_router = Router::new()")
        .expect("auth router");
    let statement = &ROUTER_RS[start..];
    let auth_router = &statement[..statement.find(';').expect("statement end")];
    assert!(auth_router.contains("/tokens"));
    assert!(auth_router.contains("/tokens/refresh"));
    assert!(!auth_router.contains("gateway_auth_middleware"));
    // 只看生产代码:文件末尾的单元测试模块自己会 new 一个 TokenService 当夹具,不算网关签发。
    let handler = include_str!("../src/interface/http/auth_handler.rs")
        .split("#[cfg(test)]")
        .next()
        .unwrap();
    assert!(handler.contains("TokenIssuer"));
    assert!(
        !handler.contains("TokenService::"),
        "网关不得自己签发，只能调 TokenIssuer"
    );
    assert!(handler.contains("settings.auth.dev_issue"));
    assert!(handler.contains("constant_time_eq"));
}

#[test]
fn message_send_event_and_action_paths_keep_single_owners() {
    // 入口只负责把实际使用的 client_msg_id 放进每个应答，发送本身在 send_message_with_id。
    let send_entry = function_body(MESSAGE_HANDLER_RS, "pub async fn send_message(");
    assert!(send_entry.contains("send_message_with_id("));
    assert!(!send_entry.contains("clients."));
    let send_message = function_body(MESSAGE_HANDLER_RS, "async fn send_message_with_id(");
    assert!(send_message.contains("clients.message_ingest_send"));
    assert!(!send_message.contains("clients.message_event"));
    assert!(!send_message.contains("clients.message_action"));

    let execute_event = function_body(MESSAGE_HANDLER_RS, "pub async fn execute_custom_event");
    assert!(execute_event.contains("clients.message_event"));
    assert!(!execute_event.contains("clients.message_ingest_send"));

    let recall_message = function_body(MESSAGE_HANDLER_RS, "pub async fn recall_message");
    assert!(recall_message.contains("clients.message_action"));
    assert!(!recall_message.contains("clients.message_ingest_send"));
}

fn function_body(source: &str, signature: &str) -> String {
    let start = source
        .find(signature)
        .unwrap_or_else(|| panic!("missing function signature: {signature}"));
    let mut depth = 0usize;
    let mut saw_open = false;
    let mut end = source.len();

    for (offset, ch) in source[start..].char_indices() {
        match ch {
            '{' => {
                saw_open = true;
                depth += 1;
            }
            '}' if saw_open => {
                depth -= 1;
                if depth == 0 {
                    end = start + offset + ch.len_utf8();
                    break;
                }
            }
            _ => {}
        }
    }

    assert!(saw_open, "function has no body: {signature}");
    source[start..end].to_string()
}
