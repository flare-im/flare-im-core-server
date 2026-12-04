use axum::{
    Json, Router,
    http::header,
    middleware,
    response::{Html, IntoResponse, Response},
    routing::{get, post, put},
};
use std::sync::Arc;
use utoipa::{
    Modify, OpenApi,
    openapi::{
        RefOr,
        path::{Operation, ParameterIn},
        response::ResponseBuilder,
    },
};

use super::admin_auth_middleware::admin_auth_middleware;
use super::admin_handler;
use super::hooks_handler;
use super::media_handler;
use super::media_upload_handler;
use super::ops_handler::{self, AdminCapability, AdminCapabilityDownstream};
use super::platform_hooks_handler;
use super::plugin_registry_handler;
use flare_im_core_service_kit::clients::AdminGrpcClients;

#[allow(dead_code)]
#[derive(OpenApi)]
#[openapi(
    paths(
        admin_handler::admin_auth_check,
        admin_handler::admin_capabilities,
        admin_handler::admin_gateway_health,
        admin_handler::admin_gateway_upstreams,
        admin_handler::admin_gateway_routes,
        admin_handler::admin_gateway_config,
        admin_handler::admin_query_messages,
        admin_handler::admin_get_message,
        admin_handler::admin_query_message_events,
        admin_handler::admin_query_message_write_ledger,
        admin_handler::admin_export_messages,
        media_handler::cleanup_orphaned_assets,
        media_handler::set_object_acl,
        media_handler::list_objects,
        media_handler::describe_bucket,
        media_upload_handler::upload_policy,
        media_upload_handler::initiate_upload,
        media_upload_handler::upload_status,
        media_upload_handler::presign_parts,
        media_upload_handler::commit_parts,
        media_upload_handler::complete_upload,
        media_upload_handler::abort_upload,
        media_upload_handler::resolve_media,
        ops_handler::list_conversations,
        ops_handler::get_conversation,
        ops_handler::list_participants,
        ops_handler::list_user_devices,
        ops_handler::get_user_presence,
        ops_handler::list_user_push_traces,
        ops_handler::kick_user,
        ops_handler::kick_device,
        ops_handler::kick_app,
        ops_handler::get_app_runtime,
        ops_handler::list_capability_catalog,
        ops_handler::list_app_capabilities,
        ops_handler::set_app_capability_switch,
        ops_handler::list_plugins,
        hooks_handler::list_hooks,
        hooks_handler::create_hook,
        hooks_handler::get_hook,
        hooks_handler::update_hook,
        hooks_handler::delete_hook,
        hooks_handler::set_hook_status,
        hooks_handler::get_hook_statistics,
        hooks_handler::query_hook_executions,
        platform_hooks_handler::list_platform_hooks,
        platform_hooks_handler::create_platform_hook,
        platform_hooks_handler::list_hook_points,
        platform_hooks_handler::list_hook_profiles,
        platform_hooks_handler::test_hook,
        platform_hooks_handler::get_platform_hook,
        platform_hooks_handler::update_platform_hook,
        platform_hooks_handler::delete_platform_hook,
        platform_hooks_handler::set_platform_hook_status,
        platform_hooks_handler::get_platform_hook_statistics,
        platform_hooks_handler::query_platform_hook_executions,
        plugin_registry_handler::list_versions,
        plugin_registry_handler::get_version,
        plugin_registry_handler::set_version_state,
        plugin_registry_handler::list_deployments,
        plugin_registry_handler::register_deployment,
        plugin_registry_handler::app_status,
        plugin_registry_handler::get_config,
        plugin_registry_handler::put_config,
        plugin_registry_handler::register_development,
        plugin_registry_handler::flag_development_app,
    ),
    components(
        schemas(
            plugin_registry_handler::AdminPluginRegistryHttp,
            plugin_registry_handler::AdminPluginVersionStateHttpRequest,
            plugin_registry_handler::AdminPluginDeploymentHttpRequest,
            plugin_registry_handler::AdminPluginConfigHttpRequest,
        plugin_registry_handler::AdminPluginDevHttpRequest,
        plugin_registry_handler::AdminPluginDevAppHttpRequest,
            media_handler::ListObjectsQuery,
            media_handler::AdminMediaObjects,
            media_handler::AdminMediaObject,
            media_handler::AdminMediaCleanupRequest,
            media_handler::AdminMediaCleanupResponse,
            media_handler::AdminMediaAclEntry,
            media_handler::AdminMediaAclRequest,
            media_handler::AdminMediaBucketResponse,
            media_upload_handler::AdminImagePurpose,
            media_upload_handler::AdminUploadPolicy,
            media_upload_handler::AdminImageUploadRequest,
            media_upload_handler::AdminImageUploadSession,
            media_upload_handler::AdminUploadTransport,
            media_upload_handler::AdminUploadStatus,
            media_upload_handler::AdminUploadedPart,
            media_upload_handler::AdminUploadId,
            media_upload_handler::AdminPresignPartsRequest,
            media_upload_handler::AdminPresignedPart,
            media_upload_handler::AdminPresignedParts,
            media_upload_handler::AdminCommitPartsRequest,
            media_upload_handler::AdminCommittedParts,
            media_upload_handler::AdminUploadedImage,
            media_upload_handler::AdminMediaAccess,
            super::admin_contract::AdminCapabilitiesResponse,
            super::admin_contract::AdminRequiredHeaders,
            super::admin_contract::AdminEndpointDescriptor,
            super::admin_contract::EnterprisePolicyStatus,
            super::admin_contract::AdminTenantPolicyDescriptor,
            super::admin_contract::AdminDataResidencyPolicyDescriptor,
            super::admin_contract::AdminRetentionLegalPolicyDescriptor,
            super::admin_contract::EnterprisePolicyAuthority,
            super::admin_contract::TenantRoleSource,
            super::admin_contract::EnterpriseProtectedOperation,
            super::admin_contract::RetentionEnforcementAnchor,
            super::admin_handler::AdminAuthCheckResponse,
            super::admin_handler::AdminGatewayHealthResponse,
            super::admin_handler::AdminGatewayUpstreamsResponse,
            super::admin_handler::AdminGatewayUpstream,
            super::admin_handler::AdminGatewayRoutesResponse,
            super::admin_handler::AdminGatewayRoute,
            super::admin_handler::AdminGatewayConfigSnapshot,
            super::admin_handler::AdminServerConfigSnapshot,
            super::admin_handler::AdminGrpcConfigSnapshot,
            super::admin_handler::AdminAuthConfigSnapshot,
            super::admin_handler::AdminRateLimitConfigSnapshot,
            super::admin_handler::AdminTracingConfigSnapshot,
            crate::interface::http::convert::admin_messages::AdminMessageQueryHttpRequest,
            crate::interface::http::convert::admin_messages::AdminMessageQueryHttpResponse,
            crate::interface::http::convert::admin_messages::AdminMessageEventsQueryHttpRequest,
            crate::interface::http::convert::admin_messages::AdminMessageExportHttpRequest,
            crate::interface::http::convert::admin_messages::AdminMessageWriteLedgerQueryHttpRequest,
            crate::interface::http::convert::admin_messages::AdminMessageDetailHttpResponse,
            crate::interface::http::convert::message_body::AdminMessageBodyHttp,
            crate::interface::http::convert::message_body::AdminMessageAttachmentHttp,
            crate::interface::http::convert::message_body::AdminMessageAttachmentAccessHttp,
            crate::interface::http::convert::admin_messages::AdminMessageEventsHttpResponse,
            crate::interface::http::convert::admin_messages::AdminMessageEventHttp,
            crate::interface::http::convert::admin_messages::AdminMessageExportHttpResponse,
            crate::interface::http::convert::admin_messages::AdminMessageWriteLedgerHttpResponse,
            crate::interface::http::convert::admin_messages::AdminMessageWriteLedgerEntryHttp,
            crate::interface::http::convert::admin_messages::AdminMessageHttp,
            crate::interface::http::convert::admin_ops::AdminConversationHttp,
            crate::interface::http::convert::admin_ops::AdminConversationPageHttp,
            crate::interface::http::convert::admin_ops::AdminConversationDetailHttp,
            crate::interface::http::convert::admin_ops::AdminParticipantHttp,
            crate::interface::http::convert::admin_ops::AdminParticipantPageHttp,
            crate::interface::http::convert::admin_ops::AdminDeviceHttp,
            crate::interface::http::convert::admin_ops::AdminUserDevicesHttp,
            crate::interface::http::convert::admin_ops::AdminUserPresenceHttp,
            crate::interface::http::convert::admin_ops::AdminPushTraceQuery,
            crate::interface::http::convert::admin_ops::AdminPushTraceEntryHttp,
            crate::interface::http::convert::admin_ops::AdminPushTraceHttp,
            crate::interface::http::convert::admin_ops::AdminPushTracesHttp,
            crate::interface::http::convert::admin_ops::AdminUserKickHttp,
            crate::interface::http::convert::admin_ops::AdminDeviceKickHttp,
            crate::interface::http::convert::admin_ops::AdminAppKickHttp,
            crate::interface::http::convert::admin_ops::AdminAppQuotaHttp,
            crate::interface::http::convert::admin_ops::AdminAppRuntimeHttp,
            crate::interface::http::convert::admin_ops::AdminCapabilitySwitchHttp,
            crate::interface::http::convert::admin_ops::AdminAppCapabilitiesHttp,
            crate::interface::http::convert::admin_ops::AdminCapabilityDescriptorHttp,
            crate::interface::http::convert::admin_ops::AdminCapabilityCatalogHttp,
            crate::interface::http::convert::admin_ops::AdminAppCapabilitySwitchHttpRequest,
            crate::interface::http::convert::admin_ops::AdminCapabilitySwitchUpdateHttp,
            crate::interface::http::convert::admin_ops::AdminPluginHttp,
            crate::interface::http::convert::admin_ops::AdminPluginsHttp,
            crate::interface::http::convert::admin_hooks::AdminHookTransportHttp,
            crate::interface::http::convert::admin_hooks::AdminHookSelectorHttp,
            crate::interface::http::convert::admin_hooks::AdminHookHttp,
            crate::interface::http::convert::admin_hooks::AdminHookDetailHttp,
            crate::interface::http::convert::admin_hooks::AdminHooksPageHttp,
            crate::interface::http::convert::admin_hooks::AdminHookCreateHttpRequest,
            crate::interface::http::convert::admin_hooks::AdminHookUpdateHttpRequest,
            crate::interface::http::convert::admin_hooks::AdminHookStatusHttpRequest,
            crate::interface::http::convert::admin_hooks::AdminHookStatusHttp,
            crate::interface::http::convert::admin_hooks::AdminHookDeleteHttp,
            crate::interface::http::convert::admin_hooks::AdminHookStatisticsHttp,
            crate::interface::http::convert::admin_hooks::AdminHookExecutionHttp,
            crate::interface::http::convert::admin_hooks::AdminHookExecutionsPageHttp,
            crate::interface::http::convert::admin_hooks::AdminHookPointHttp,
            crate::interface::http::convert::admin_hooks::AdminHookPointsHttp,
            crate::interface::http::convert::admin_hooks::AdminDeploymentHookHttp,
            crate::interface::http::convert::admin_hooks::AdminHookProfileHttp,
            crate::interface::http::convert::admin_hooks::AdminHookProfilesHttp,
            crate::interface::http::convert::admin_hooks::AdminHookTestHttpRequest,
            crate::interface::http::convert::admin_hooks::AdminHookTestHttp,
        )
    ),
    tags(
        (name = "Admin", description = "内网管理面 API 认证、安全入口和 typed facade"),
    ),
    modifiers(&AdminRequestRejections)
)]
struct AdminApiDoc;

/// 每条管理路由都可能在调用下游之前回的 400：中间件的审计头上限（读写都查），带请求体的
/// 路由的请求体解析，带查询参数的路由的查询串解析，带路径参数的路由的路径参数解析。由文档
/// 生成时统一补进各操作的 400 说明，新路由不会漏写；路由自己的 400 原因仍写在各自的
/// `responses` 里。
struct AdminRequestRejections;

const AUDIT_HEADER_REJECTION: &str = "ADMIN_AUDIT_HEADER_TOO_LONG: x-audit-reason is longer than 512 bytes once percent-decoded or 1536 bytes as sent, or x-request-id or idempotency-key is longer than 128 bytes (checked on reads too). ADMIN_AUDIT_REASON_INVALID: x-audit-reason is repeated, is not percent-encoded UTF-8, or holds a control, format (bidirectional, zero-width) or separator character once decoded (checked on reads too)";
const JSON_BODY_REJECTION: &str = "ADMIN_INVALID_JSON_BODY: the body is not JSON sent as application/json, or a field is missing or of the wrong type; ADMIN_REQUEST_BODY_TOO_LARGE: the body exceeds the gateway size limit";
const QUERY_REJECTION: &str =
    "ADMIN_INVALID_QUERY: a query parameter is missing or of the wrong type";
const PATH_REJECTION: &str =
    "ADMIN_INVALID_PATH: a path parameter is not valid percent-encoded UTF-8";

impl Modify for AdminRequestRejections {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        for (path, item) in openapi.paths.paths.iter_mut() {
            if !path.starts_with("/api/v1/admin/") {
                continue;
            }
            for operation in item.operations.values_mut() {
                let mut reasons = Vec::new();
                if operation.request_body.is_some() {
                    reasons.push(JSON_BODY_REJECTION);
                }
                if has_query_parameters(operation) {
                    reasons.push(QUERY_REJECTION);
                }
                if has_parameters_in(operation, ParameterIn::Path) {
                    reasons.push(PATH_REJECTION);
                }
                reasons.push(AUDIT_HEADER_REJECTION);
                add_bad_request_reasons(operation, &reasons);
            }
        }
    }
}

fn has_query_parameters(operation: &Operation) -> bool {
    has_parameters_in(operation, ParameterIn::Query)
}

fn has_parameters_in(operation: &Operation, location: ParameterIn) -> bool {
    operation.parameters.as_ref().is_some_and(|parameters| {
        parameters
            .iter()
            .any(|parameter| parameter.parameter_in == location)
    })
}

/// 把 `reasons` 接在操作已有的 400 说明之后；没有 400 时新建一条。
fn add_bad_request_reasons(operation: &mut Operation, reasons: &[&str]) {
    let added = reasons.join(". ");
    let responses = &mut operation.responses.responses;
    match responses.get_mut("400") {
        Some(RefOr::T(response)) => {
            let own = response.description.trim_end_matches('.');
            response.description = format!("{own}. {added}");
        }
        Some(RefOr::Ref(_)) => {}
        None => {
            responses.insert(
                "400".to_string(),
                RefOr::T(ResponseBuilder::new().description(added).build()),
            );
        }
    }
}

async fn openapi_json() -> Json<serde_json::Value> {
    Json(admin_openapi())
}

/// The owning serializer's API document, usable by offline AdminClient code generation.
/// No router, authentication fixture, downstream connection or database is started.
pub fn admin_openapi() -> serde_json::Value {
    static DOCUMENT: std::sync::LazyLock<serde_json::Value> =
        std::sync::LazyLock::new(build_admin_openapi);
    DOCUMENT.clone()
}

fn build_admin_openapi() -> serde_json::Value {
    let routes = crate::bootstrap::management_routes().expect("valid built-in route descriptors");
    let catalog = flare_im_server_runtime_gateway::catalog::Catalog::new(
        &routes,
        &[flare_grpc_proto::flare::gateway::v1::route::Audience::Staff],
    )
    .expect("valid built-in staff routes");
    let generated = catalog.openapi();
    let mut document =
        serde_json::to_value(AdminApiDoc::openapi()).expect("serializable admin OpenAPI document");
    for pointer in [
        "/paths",
        "/components/schemas",
        "/components/securitySchemes",
    ] {
        let (parent, field) = pointer.rsplit_once('/').expect("OpenAPI path");
        let entries = document
            .pointer_mut(parent)
            .and_then(serde_json::Value::as_object_mut)
            .expect("admin OpenAPI section")
            .entry(field)
            .or_insert_with(|| serde_json::json!({}))
            .as_object_mut()
            .expect("admin OpenAPI entries");
        let additions = generated
            .pointer(pointer)
            .and_then(serde_json::Value::as_object)
            .expect("generated OpenAPI entries");
        for (name, entry) in additions {
            assert!(
                entries.insert(name.clone(), entry.clone()).is_none(),
                "duplicate OpenAPI entry {name}"
            );
        }
    }
    document["x-descriptor-sha256"] = generated["x-descriptor-sha256"].clone();
    document
}

// Swagger UI 5.3.1 的静态资源随二进制内嵌（Apache-2.0，许可与 NOTICE 见
// assets/swagger-ui/，取自 swagger-ui 官方发行包 dist/，未改动）。Admin Gateway
// 按约定部署在内网/VPN 之后，文档页不能依赖公网 CDN：离线环境会白屏，联网环境也会
// 把内网访问行为暴露给第三方。
const SWAGGER_UI_CSS: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/assets/swagger-ui/swagger-ui.css"
));
const SWAGGER_UI_BUNDLE_JS: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/assets/swagger-ui/swagger-ui-bundle.js"
));

async fn swagger_ui_html() -> Html<&'static str> {
    // validatorUrl 置空：Swagger UI 默认会让浏览器去 validator.swagger.io 取校验徽章，
    // 并把 OpenAPI 地址一并带出去。
    Html(
        r#"<!doctype html>
<html>
  <head>
    <meta charset="utf-8" />
    <meta name="viewport" content="width=device-width,initial-scale=1" />
    <title>Flare Admin Gateway API Docs</title>
    <link rel="stylesheet" href="/swagger-ui/swagger-ui.css" />
  </head>
  <body>
    <div id="swagger-ui"></div>
    <script src="/swagger-ui/swagger-ui-bundle.js"></script>
    <script>
      window.ui = SwaggerUIBundle({
        url: '/api-doc/openapi.json',
        dom_id: '#swagger-ui',
        validatorUrl: null
      });
    </script>
  </body>
</html>
"#,
    )
}

fn embedded_asset(content_type: &'static str, body: &'static [u8]) -> Response {
    (
        [
            (header::CONTENT_TYPE, content_type),
            (header::CACHE_CONTROL, "public, max-age=3600"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        body,
    )
        .into_response()
}

async fn swagger_ui_css() -> Response {
    embedded_asset("text/css; charset=utf-8", SWAGGER_UI_CSS)
}

async fn swagger_ui_bundle_js() -> Response {
    embedded_asset("text/javascript; charset=utf-8", SWAGGER_UI_BUNDLE_JS)
}

/// OpenAPI 文档与 Swagger UI 路由；全部资源来自本进程，不引用任何外部源。
fn api_docs_router() -> Router {
    Router::new()
        .route("/api-doc/openapi.json", get(openapi_json))
        .route("/swagger-ui", get(swagger_ui_html))
        .route("/swagger-ui/", get(swagger_ui_html))
        .route("/swagger-ui/swagger-ui.css", get(swagger_ui_css))
        .route(
            "/swagger-ui/swagger-ui-bundle.js",
            get(swagger_ui_bundle_js),
        )
}

/// `capability` 为 `None` 时（下游被显式关闭），应用运行时、能力目录与开关、插件、Hook 治理
/// 的路由回 503。Staff 验签器与审计观察由调用方以 `Extension` 挂在外层；不持员工签名私钥。
pub fn create_admin_router(
    clients: Arc<AdminGrpcClients>,
    capability: Option<AdminCapabilityDownstream>,
) -> Router {
    let admin_router =
        plugin_hook_admin_routes(ops_admin_routes(media_admin_routes(Router::new())))
            .layer(axum::Extension(clients))
            .layer(axum::Extension(AdminCapability::new(capability)))
            .route_layer(middleware::from_fn(admin_auth_middleware));

    compose_router(admin_router)
}

/// Media bucket, object and upload routes.
fn media_admin_routes(router: Router) -> Router {
    router
        .route(
            "/medias/cleanup-orphaned-assets",
            post(media_handler::cleanup_orphaned_assets),
        )
        .route("/medias/object-acl", post(media_handler::set_object_acl))
        .route("/medias/objects", get(media_handler::list_objects))
        .route("/medias/bucket", get(media_handler::describe_bucket))
        .route(
            "/medias/upload-policy",
            get(media_upload_handler::upload_policy),
        )
        .route(
            "/medias/uploads/initiate",
            post(media_upload_handler::initiate_upload),
        )
        .route(
            "/medias/uploads/{upload_id}",
            get(media_upload_handler::upload_status),
        )
        .route(
            "/medias/uploads/presign-parts",
            post(media_upload_handler::presign_parts),
        )
        .route(
            "/medias/uploads/commit-parts",
            post(media_upload_handler::commit_parts),
        )
        .route(
            "/medias/uploads/complete",
            post(media_upload_handler::complete_upload),
        )
        .route(
            "/medias/uploads/abort",
            post(media_upload_handler::abort_upload),
        )
        .route(
            "/medias/files/{file_id}/url",
            get(media_upload_handler::resolve_media),
        )
}

/// Gateway, message, conversation, user, app and capability routes.
fn ops_admin_routes(router: Router) -> Router {
    router
        .route("/auth/check", get(admin_handler::admin_auth_check))
        .route("/capabilities", get(admin_handler::admin_capabilities))
        .route("/gateway/health", get(admin_handler::admin_gateway_health))
        .route(
            "/gateway/upstreams",
            get(admin_handler::admin_gateway_upstreams),
        )
        .route("/gateway/routes", get(admin_handler::admin_gateway_routes))
        .route("/gateway/config", get(admin_handler::admin_gateway_config))
        .route("/messages/query", post(admin_handler::admin_query_messages))
        .route(
            "/messages/export",
            post(admin_handler::admin_export_messages),
        )
        .route(
            "/messages/write-ledger/query",
            post(admin_handler::admin_query_message_write_ledger),
        )
        .route(
            "/messages/{message_id}",
            get(admin_handler::admin_get_message),
        )
        .route(
            "/messages/{message_id}/events",
            get(admin_handler::admin_query_message_events),
        )
        .route("/conversations", get(ops_handler::list_conversations))
        .route(
            "/conversations/{conversation_id}",
            get(ops_handler::get_conversation),
        )
        .route(
            "/conversations/{conversation_id}/participants",
            get(ops_handler::list_participants),
        )
        .route(
            "/users/{user_id}/devices",
            get(ops_handler::list_user_devices),
        )
        .route(
            "/users/{user_id}/presence",
            get(ops_handler::get_user_presence),
        )
        .route(
            "/users/{user_id}/push-traces",
            get(ops_handler::list_user_push_traces),
        )
        .route("/users/{user_id}/kick", post(ops_handler::kick_user))
        .route(
            "/users/{user_id}/devices/{device_id}/kick",
            post(ops_handler::kick_device),
        )
        .route("/app/kick-all", post(ops_handler::kick_app))
        .route("/app/runtime", get(ops_handler::get_app_runtime))
        .route(
            "/capabilities/catalog",
            get(ops_handler::list_capability_catalog),
        )
        .route("/capabilities/app", get(ops_handler::list_app_capabilities))
        .route(
            "/capabilities/app/{capability_id}",
            put(ops_handler::set_app_capability_switch),
        )
        .route("/plugins", get(ops_handler::list_plugins))
}

/// Hook, platform hook, plugin admin and plugin registry routes.
fn plugin_hook_admin_routes(router: Router) -> Router {
    router
        .route(
            "/hooks",
            get(hooks_handler::list_hooks).post(hooks_handler::create_hook),
        )
        .route(
            "/hooks/{hook_id}",
            get(hooks_handler::get_hook)
                .put(hooks_handler::update_hook)
                .delete(hooks_handler::delete_hook),
        )
        .route(
            "/hooks/{hook_id}/status",
            put(hooks_handler::set_hook_status),
        )
        .route(
            "/hooks/{hook_id}/statistics",
            get(hooks_handler::get_hook_statistics),
        )
        .route(
            "/hooks/{hook_id}/executions",
            get(hooks_handler::query_hook_executions),
        )
        .route(
            "/platform/hooks",
            get(platform_hooks_handler::list_platform_hooks)
                .post(platform_hooks_handler::create_platform_hook),
        )
        .route(
            "/platform/hooks/points",
            get(platform_hooks_handler::list_hook_points),
        )
        .route(
            "/platform/hooks/profiles",
            get(platform_hooks_handler::list_hook_profiles),
        )
        .route(
            "/platform/hooks/test",
            post(platform_hooks_handler::test_hook),
        )
        .route(
            "/platform/hooks/{hook_id}",
            get(platform_hooks_handler::get_platform_hook)
                .put(platform_hooks_handler::update_platform_hook)
                .delete(platform_hooks_handler::delete_platform_hook),
        )
        .route(
            "/platform/hooks/{hook_id}/status",
            put(platform_hooks_handler::set_platform_hook_status),
        )
        .route(
            "/platform/hooks/{hook_id}/statistics",
            get(platform_hooks_handler::get_platform_hook_statistics),
        )
        .route(
            "/platform/hooks/{hook_id}/executions",
            get(platform_hooks_handler::query_platform_hook_executions),
        )
        .route(
            "/platform/plugin-registry/versions",
            get(plugin_registry_handler::list_versions),
        )
        .route(
            "/platform/plugin-registry/versions/{plugin_id}/{version}",
            get(plugin_registry_handler::get_version),
        )
        .route(
            "/platform/plugin-registry/versions/{plugin_id}/{version}/state",
            put(plugin_registry_handler::set_version_state),
        )
        .route(
            "/platform/plugin-registry/deployments",
            get(plugin_registry_handler::list_deployments)
                .post(plugin_registry_handler::register_deployment),
        )
        .route(
            "/platform/plugin-registry/dev-apps/{app_id}",
            put(plugin_registry_handler::flag_development_app),
        )
        .route(
            "/plugin-registry/dev",
            post(plugin_registry_handler::register_development).layer(
                axum::extract::DefaultBodyLimit::max(
                    plugin_registry_handler::MAX_DEV_REGISTRATION_BYTES,
                ),
            ),
        )
        .route(
            "/plugin-registry/status",
            get(plugin_registry_handler::app_status),
        )
        .route(
            "/plugin-registry/bindings/{binding_id}/config",
            get(plugin_registry_handler::get_config).put(plugin_registry_handler::put_config),
        )
}

/// 顶层路由装配；与下游 gRPC 客户端无关，单测可直接用它验证文档页与健康检查。
fn compose_router(admin_router: Router) -> Router {
    Router::new()
        .nest("/api/v1/admin", admin_router)
        .merge(api_docs_router())
        .route("/health", get(|| async { "OK" }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::{Body, to_bytes};
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    async fn get_path(path: &str) -> (StatusCode, Option<String>, Vec<u8>) {
        let admin_stub = Router::new().route("/auth/check", get(|| async { "stub" }));
        let response = compose_router(admin_stub)
            .oneshot(Request::get(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let content_type = response
            .headers()
            .get(header::CONTENT_TYPE)
            .map(|value| value.to_str().unwrap().to_owned());
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (status, content_type, body.to_vec())
    }

    /// 取出 HTML 中所有 `src="..."` / `href="..."` 的取值。
    fn referenced_urls(html: &str) -> Vec<String> {
        let mut urls = Vec::new();
        for attr in ["src=\"", "href=\""] {
            let mut rest = html;
            while let Some(start) = rest.find(attr) {
                rest = &rest[start + attr.len()..];
                let end = rest.find('"').unwrap();
                urls.push(rest[..end].to_owned());
                rest = &rest[end..];
            }
        }
        urls
    }

    #[tokio::test]
    async fn swagger_ui_bundle_is_served_from_embedded_asset() {
        let (status, content_type, body) = get_path("/swagger-ui/swagger-ui-bundle.js").await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            content_type.as_deref(),
            Some("text/javascript; charset=utf-8")
        );
        assert_eq!(body, SWAGGER_UI_BUNDLE_JS);
        assert!(String::from_utf8_lossy(&body).contains("SwaggerUIBundle"));
    }

    #[tokio::test]
    async fn swagger_ui_css_is_served_from_embedded_asset() {
        let (status, content_type, body) = get_path("/swagger-ui/swagger-ui.css").await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(content_type.as_deref(), Some("text/css; charset=utf-8"));
        assert!(!body.is_empty());
        assert_eq!(body, SWAGGER_UI_CSS);
    }

    #[tokio::test]
    async fn swagger_ui_html_references_only_local_resources() {
        for page in ["/swagger-ui", "/swagger-ui/"] {
            let (status, _, body) = get_path(page).await;
            assert_eq!(status, StatusCode::OK);
            let html = String::from_utf8(body).unwrap();

            assert!(!html.contains("unpkg.com"), "{page} still loads from unpkg");
            assert!(
                !html.contains("://"),
                "{page} references an external origin"
            );

            let urls = referenced_urls(&html);
            assert_eq!(
                urls.len(),
                2,
                "{page} should reference exactly the css and bundle: {urls:?}"
            );
            for url in urls {
                let (status, _, body) = get_path(&url).await;
                assert_eq!(status, StatusCode::OK, "{page} references missing {url}");
                assert!(!body.is_empty(), "{url} is empty");
            }
        }
    }

    #[tokio::test]
    async fn openapi_json_and_health_stay_reachable_next_to_swagger_ui() {
        let (status, content_type, _) = get_path("/api-doc/openapi.json").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(content_type.as_deref(), Some("application/json"));

        let (status, _, body) = get_path("/health").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, b"OK");
    }
}
