use axum::{Json, extract::Extension, http::HeaderMap};
use flare_im_server_runtime::{
    AuthenticatedPrincipal,
    http::{ApiResponse, HttpApiError as GatewayError, Result},
};
use serde::Serialize;

use super::admin_auth_middleware::VerifiedStaffContext;
use super::admin_contract::{APP_ID_HEADER, AdminCapabilitiesResponse, build_admin_capabilities};
use super::admin_extract::{AdminJson, AdminPath, AdminQuery};
use super::audit_target::AuditTarget;
use super::ops_handler::{AdminCapability, admin_rpc_error, audit_write};
use crate::interface::http::convert::admin_messages::{
    AdminMessageDetailHttpResponse, AdminMessageDetailQuery, AdminMessageEventsHttpResponse,
    AdminMessageEventsQueryHttpRequest, AdminMessageExportHttpRequest,
    AdminMessageExportHttpResponse, AdminMessageQueryHttpRequest, AdminMessageQueryHttpResponse,
    AdminMessageWriteLedgerHttpResponse, AdminMessageWriteLedgerQueryHttpRequest,
    admin_message_detail_response, admin_message_events_response, admin_message_export_response,
    admin_message_query_response, admin_message_write_ledger_response,
    build_storage_get_message_request, build_storage_message_events_request,
    build_storage_message_export_request, build_storage_search_request,
    build_storage_write_ledger_request,
};
use flare_im_core_service_kit::{
    clients::{AdminGrpcClients, CapabilityDownstreamConfig},
    gateway::GatewaySettings,
};
use std::sync::Arc;

/// What the verified staff context says about the caller.
#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct AdminAuthCheckResponse {
    /// The employee id (the signed actor).
    pub user_id: String,
    /// The application the context administers.
    pub tenant_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub app_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actor_id: Option<String>,
    /// The organization of the staff member; absent for platform staff.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub org_id: Option<String>,
    /// The permission code signed for this request (`core:gateway:read` here).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub permission: Option<String>,
    pub request_id: String,
    pub trace_id: String,
    pub scopes: Vec<String>,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct AdminGatewayHealthResponse {
    pub service: String,
    pub status: String,
    pub boundary: String,
    pub admin_api_version: String,
    pub route_count: usize,
    pub upstream_count: usize,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct AdminGatewayUpstreamsResponse {
    pub upstreams: Vec<AdminGatewayUpstream>,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct AdminGatewayUpstream {
    pub name: String,
    pub route: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub static_fallback: Option<String>,
    pub connect_timeout_secs: u64,
    pub request_timeout_secs: u64,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct AdminGatewayRoutesResponse {
    pub routes: Vec<AdminGatewayRoute>,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct AdminGatewayRoute {
    pub method: String,
    pub path: String,
    pub category: String,
    pub auth_required: bool,
    pub admin_required: bool,
    pub write: bool,
    pub downstream: String,
    pub status: String,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct AdminGatewayConfigSnapshot {
    pub server: AdminServerConfigSnapshot,
    pub grpc: AdminGrpcConfigSnapshot,
    pub auth: AdminAuthConfigSnapshot,
    pub rate_limit: AdminRateLimitConfigSnapshot,
    pub tracing: AdminTracingConfigSnapshot,
    pub redacted_fields: Vec<String>,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct AdminServerConfigSnapshot {
    pub bind: String,
    pub port: u16,
    pub timeout_secs: u64,
    pub max_body_size: usize,
}

/// The downstreams Admin Gateway connects: Media, Conversation, Online, the Storage Reader,
/// the Push Proxy and the optional Capability. It opens no channel to Message Ingest or the
/// Orchestrator.
#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct AdminGrpcConfigSnapshot {
    pub media_service_url: String,
    pub conversation_service_url: String,
    pub online_service_url: String,
    pub storage_reader_service_url: String,
    pub push_proxy_service_url: String,
    pub media_static_fallback: Option<String>,
    pub conversation_static_fallback: Option<String>,
    pub online_static_fallback: Option<String>,
    pub storage_reader_static_fallback: Option<String>,
    pub push_proxy_static_fallback: Option<String>,
    /// Admin Gateway 专用的可选下游；关闭时为 `null`。
    pub capability_service_url: Option<String>,
    pub capability_static_fallback: Option<String>,
    pub connect_timeout_secs: u64,
    pub request_timeout_secs: u64,
}

/// Admin Gateway 实际使用的认证方式。
///
/// 管理请求只验网关 admin 分区签的 Staff `x-flare-ctx`（EdDSA，Cell 公钥集，Staff 钉死
/// `kid=gateway`，有效期不超过 60 秒，权限码按共享路由表核对）。
/// `FLARE_CORE_ADMIN_GATEWAY_AUTH_*`（`core_jwt` / `http_hook`）在 Admin 作用域下不读取（出现时启动
/// 日志 WARN），快照也不转述它们。四个 `hook_*` 字段只为保持平台已登记的响应结构，
/// 取值固定为「没有认证 hook」。
#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct AdminAuthConfigSnapshot {
    /// 固定为 `staff_context_ed25519`。
    pub mode: String,
    /// 不调用认证 hook，固定为 `null`。
    pub hook_url: Option<String>,
    /// 不调用认证 hook，固定为 `0`。
    pub hook_timeout_ms: u64,
    /// 不调用认证 hook，固定为空串。
    pub hook_secret_header: String,
    /// 不调用认证 hook，固定为 `null`。
    pub hook_secret_configured: Option<String>,
}

/// `gateway/config` 报告的认证方式：网关签的 Staff 上下文，Cell Ed25519 公钥集验签。
const ADMIN_AUTH_MODE: &str = "staff_context_ed25519";

/// Admin Gateway 的请求限流：它不做限流，所以固定报告关闭。
///
/// `FLARE_CORE_ADMIN_GATEWAY_RATE_LIMIT_*` 在 Admin 作用域下不读取（出现时启动日志 WARN）；三个
/// 字段只为保持 Control 已登记的响应结构。
#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct AdminRateLimitConfigSnapshot {
    /// 固定为 `false`。
    pub enabled: bool,
    /// 不限流，固定为 `0`。
    pub requests_per_second: u32,
    /// 不限流，固定为 `0`。
    pub burst_capacity: u32,
}

#[derive(Debug, Serialize, utoipa::ToSchema)]
pub struct AdminTracingConfigSnapshot {
    pub enabled: bool,
    pub service_name: String,
    pub sample_rate: f64,
}

#[utoipa::path(
    get,
    path = "/api/v1/admin/auth/check",
    tag = "Admin",
    responses(
        (status = 200, description = "Staff context is valid for core:gateway:read; echoes what it signs", body = ApiResponse<AdminAuthCheckResponse>),
        (status = 401, description = "Staff context is missing or invalid"),
        (status = 403, description = "Signed permission is not core:gateway:read (ADMIN_PERMISSION_DENIED)"),
    ),
)]
pub async fn admin_auth_check(
    headers: HeaderMap,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Extension(staff): Extension<VerifiedStaffContext>,
) -> Json<ApiResponse<AdminAuthCheckResponse>> {
    let ctx = staff.ctx();
    let response = AdminAuthCheckResponse {
        user_id: principal.user_id,
        tenant_id: staff.tenant_id().to_string(),
        app_id: header_value(&headers, APP_ID_HEADER).or(principal.app_id),
        actor_id: Some(staff.actor_id().to_string()),
        org_id: staff.staff().org_id.clone(),
        permission: staff.staff().permission.clone(),
        request_id: ctx.request_id().to_string(),
        trace_id: ctx.trace_id().to_string(),
        scopes: principal.scopes,
    };

    Json(ApiResponse::success(response))
}

#[utoipa::path(
    get,
    path = "/api/v1/admin/capabilities",
    tag = "Admin",
    responses(
        (status = 200, description = "Admin API capabilities", body = ApiResponse<AdminCapabilitiesResponse>),
        (status = 401, description = "Token is missing or invalid"),
        (status = 403, description = "Admin scope or admin context is missing"),
    ),
)]
pub async fn admin_capabilities() -> Json<ApiResponse<AdminCapabilitiesResponse>> {
    Json(ApiResponse::success(build_admin_capabilities()))
}

#[utoipa::path(
    get,
    path = "/api/v1/admin/gateway/health",
    tag = "Admin",
    responses(
        (status = 200, description = "Gateway management health", body = ApiResponse<AdminGatewayHealthResponse>),
        (status = 401, description = "Token is missing or invalid"),
        (status = 403, description = "Admin scope or admin context is missing"),
    ),
)]
pub async fn admin_gateway_health(
    Extension(capability): Extension<AdminCapability>,
) -> Json<ApiResponse<AdminGatewayHealthResponse>> {
    Json(ApiResponse::success(build_gateway_health(
        capability.config.as_ref(),
    )))
}

#[utoipa::path(
    get,
    path = "/api/v1/admin/gateway/upstreams",
    tag = "Admin",
    responses(
        (status = 200, description = "Configured downstream gRPC upstreams", body = ApiResponse<AdminGatewayUpstreamsResponse>),
        (status = 401, description = "Token is missing or invalid"),
        (status = 403, description = "Admin scope or admin context is missing"),
    ),
)]
pub async fn admin_gateway_upstreams(
    Extension(settings): Extension<GatewaySettings>,
    Extension(capability): Extension<AdminCapability>,
) -> Json<ApiResponse<AdminGatewayUpstreamsResponse>> {
    Json(ApiResponse::success(build_gateway_upstreams(
        &settings,
        capability.config.as_ref(),
    )))
}

#[utoipa::path(
    get,
    path = "/api/v1/admin/gateway/routes",
    tag = "Admin",
    responses(
        (status = 200, description = "Gateway route inventory", body = ApiResponse<AdminGatewayRoutesResponse>),
        (status = 401, description = "Token is missing or invalid"),
        (status = 403, description = "Admin scope or admin context is missing"),
    ),
)]
pub async fn admin_gateway_routes() -> Json<ApiResponse<AdminGatewayRoutesResponse>> {
    Json(ApiResponse::success(build_gateway_routes()))
}

#[utoipa::path(
    get,
    path = "/api/v1/admin/gateway/config",
    tag = "Admin",
    responses(
        (status = 200, description = "Redacted gateway configuration snapshot", body = ApiResponse<AdminGatewayConfigSnapshot>),
        (status = 401, description = "Token is missing or invalid"),
        (status = 403, description = "Admin scope or admin context is missing"),
    ),
)]
pub async fn admin_gateway_config(
    Extension(settings): Extension<GatewaySettings>,
    Extension(capability): Extension<AdminCapability>,
) -> Json<ApiResponse<AdminGatewayConfigSnapshot>> {
    Json(ApiResponse::success(build_gateway_config_snapshot(
        &settings,
        capability.config.as_ref(),
    )))
}

#[utoipa::path(
    post,
    path = "/api/v1/admin/messages/query",
    tag = "Admin",
    request_body = AdminMessageQueryHttpRequest,
    responses(
        (status = 200, description = "Admin message query result", body = ApiResponse<AdminMessageQueryHttpResponse>),
        (status = 400, description = "No indexed filter and no time range (ADMIN_MESSAGE_QUERY_FILTER_REQUIRED), or the storage reader refused an argument (BAD_REQUEST)"),
        (status = 401, description = "Token is missing or invalid"),
        (status = 403, description = "Admin scope or admin context is missing (FORBIDDEN), or the storage reader refused the tenant scope (FORBIDDEN)"),
        (status = 500, description = "Storage reader failed (ADMIN_MESSAGE_QUERY_FAILED); its error text is not returned"),
        (status = 502, description = "Storage reader refused the gateway as unauthenticated, a deployment error (ADMIN_UPSTREAM_REJECTED_ASSERTION)"),
        (status = 503, description = "Storage reader is unavailable (ADMIN_UPSTREAM_UNAVAILABLE)"),
        (status = 504, description = "Storage reader did not answer in time (ADMIN_UPSTREAM_TIMEOUT)"),
    ),
)]
pub async fn admin_query_messages(
    Extension(clients): Extension<Arc<AdminGrpcClients>>,
    Extension(staff): Extension<VerifiedStaffContext>,
    AdminJson(req): AdminJson<AdminMessageQueryHttpRequest>,
) -> Result<Json<ApiResponse<AdminMessageQueryHttpResponse>>> {
    let storage_request = build_storage_search_request(&req)
        .map_err(|err| GatewayError::bad_request(err.code, err.message))?;
    let requested_limit = storage_request
        .pagination
        .as_ref()
        .map(|pagination| pagination.limit)
        .unwrap_or_default();

    let storage_response = clients
        .bounded(async {
            storage_reader(&clients)
                .await
                .search_messages_as_admin(staff.token(), staff.ctx(), storage_request)
                .await
        })
        .await
        .map_err(|err| admin_rpc_error(err, "ADMIN_MESSAGE_QUERY_FAILED"))?;

    Ok(Json(ApiResponse::success(admin_message_query_response(
        storage_response,
        requested_limit,
    ))))
}

#[utoipa::path(
    get,
    path = "/api/v1/admin/messages/{message_id}",
    tag = "Admin",
    params(
        ("message_id" = String, Path, description = "Server message id"),
        ("attachment_id" = Option<String>, Query, description = "Resolve only a persisted attachment of this readable message; URL expires within 60 seconds"),
    ),
    responses(
        (status = 200, description = "Admin message detail", body = ApiResponse<AdminMessageDetailHttpResponse>),
        (status = 400, description = "Message id is blank (ADMIN_MESSAGE_ID_REQUIRED), or the storage reader refused it (BAD_REQUEST)"),
        (status = 401, description = "Token is missing or invalid"),
        (status = 403, description = "Admin scope or admin context is missing (FORBIDDEN), or the storage reader refused the tenant scope (FORBIDDEN)"),
        (status = 404, description = "Message is not found in the token tenant (NOT_FOUND)"),
        (status = 500, description = "Storage reader failed (ADMIN_MESSAGE_DETAIL_FAILED); its error text is not returned"),
        (status = 502, description = "Storage reader refused the gateway as unauthenticated, a deployment error (ADMIN_UPSTREAM_REJECTED_ASSERTION)"),
        (status = 503, description = "Storage reader is unavailable (ADMIN_UPSTREAM_UNAVAILABLE)"),
        (status = 504, description = "Storage reader did not answer in time (ADMIN_UPSTREAM_TIMEOUT)"),
    ),
)]
pub async fn admin_get_message(
    Extension(clients): Extension<Arc<AdminGrpcClients>>,
    Extension(staff): Extension<VerifiedStaffContext>,
    AdminPath(message_id): AdminPath<String>,
    AdminQuery(query): AdminQuery<AdminMessageDetailQuery>,
) -> Result<Json<ApiResponse<AdminMessageDetailHttpResponse>>> {
    let storage_request = build_storage_get_message_request(&message_id)
        .map_err(|err| GatewayError::bad_request(err.code, err.message))?;

    let storage_response = clients
        .bounded(async {
            storage_reader(&clients)
                .await
                .get_message_as_admin(staff.token(), staff.ctx(), storage_request)
                .await
        })
        .await
        .map_err(|err| admin_rpc_error(err, "ADMIN_MESSAGE_DETAIL_FAILED"))?;
    let mut response = admin_message_detail_response(storage_response)
        .ok_or_else(|| GatewayError::not_found("message not found"))?;

    if let Some(file_id) = query.attachment_id {
        if !response
            .message
            .content
            .as_ref()
            .is_some_and(|body| body.attachments.iter().any(|file| file.file_id == file_id))
        {
            return Err(GatewayError::not_found("message attachment not found"));
        }
        let sequence = i64::try_from(response.message.conversation_seq).map_err(|_| {
            GatewayError::bad_request("ADMIN_MESSAGE_SEQUENCE_INVALID", "invalid message sequence")
        })?;
        let caller = flare_im_core_service_kit::clients::MediaCaller::staff(staff.ctx().clone())
            .map_err(|_| {
                GatewayError(
                    flare_im_server_runtime::error::ErrorBuilder::new(
                        flare_im_server_runtime::error::ErrorCode::HttpForbidden,
                        "ADMIN_IDENTITY_REQUIRED",
                    )
                    .build_error(),
                )
            })?;
        let access = clients
            .bounded(async {
                clients
                    .media
                    .lock()
                    .await
                    .get_file_url(
                        &caller,
                        flare_grpc_proto::media::GetFileUrlRequest {
                            file_id: file_id.clone(),
                            expires_in: 60,
                            conversation_id: response.message.conversation_id.clone(),
                            message_seq: sequence,
                            ..Default::default()
                        },
                    )
                    .await
            })
            .await
            .map_err(|err| admin_rpc_error(err, "ADMIN_MESSAGE_ATTACHMENT_FAILED"))?;
        if !access.success || !access.url.starts_with("https://") {
            return Err(GatewayError::bad_request(
                "ADMIN_MESSAGE_ATTACHMENT_UNAVAILABLE",
                "secure attachment URL unavailable",
            ));
        }
        response.attachment = Some(
            crate::interface::http::convert::message_body::AdminMessageAttachmentAccessHttp {
                file_id,
                url: access.url,
                expires_at: access
                    .expires_at
                    .map(|time| {
                        time.seconds.saturating_mul(1000) + i64::from(time.nanos) / 1_000_000
                    })
                    .unwrap_or_default(),
            },
        );
    }

    Ok(Json(ApiResponse::success(response)))
}

#[utoipa::path(
    get,
    path = "/api/v1/admin/messages/{message_id}/events",
    tag = "Admin",
    params(
        ("message_id" = String, Path, description = "Server message id"),
        ("event_types" = Option<String>, Query, description = "Comma-separated event type integers"),
        ("cursor" = Option<String>, Query, description = "Pagination cursor"),
        ("limit" = Option<i32>, Query, description = "Page size, capped by gateway"),
    ),
    responses(
        (status = 200, description = "Admin message event chain", body = ApiResponse<AdminMessageEventsHttpResponse>),
        (status = 400, description = "Message id is blank (ADMIN_MESSAGE_ID_REQUIRED), an event_types item is not a positive integer (ADMIN_MESSAGE_EVENT_TYPE_INVALID), or the storage reader refused an argument (BAD_REQUEST)"),
        (status = 401, description = "Token is missing or invalid"),
        (status = 403, description = "Admin scope or admin context is missing (FORBIDDEN), or the storage reader refused the tenant scope (FORBIDDEN)"),
        (status = 500, description = "Storage reader failed (ADMIN_MESSAGE_EVENTS_FAILED); its error text is not returned"),
        (status = 502, description = "Storage reader refused the gateway as unauthenticated, a deployment error (ADMIN_UPSTREAM_REJECTED_ASSERTION)"),
        (status = 503, description = "Storage reader is unavailable (ADMIN_UPSTREAM_UNAVAILABLE)"),
        (status = 504, description = "Storage reader did not answer in time (ADMIN_UPSTREAM_TIMEOUT)"),
    ),
)]
pub async fn admin_query_message_events(
    Extension(clients): Extension<Arc<AdminGrpcClients>>,
    Extension(staff): Extension<VerifiedStaffContext>,
    AdminPath(message_id): AdminPath<String>,
    AdminQuery(query): AdminQuery<AdminMessageEventsQueryHttpRequest>,
) -> Result<Json<ApiResponse<AdminMessageEventsHttpResponse>>> {
    let storage_request = build_storage_message_events_request(&message_id, &query)
        .map_err(|err| GatewayError::bad_request(err.code, err.message))?;
    let requested_limit = storage_request
        .pagination
        .as_ref()
        .map(|pagination| pagination.limit)
        .unwrap_or_default();

    let storage_response = clients
        .bounded(async {
            storage_reader(&clients)
                .await
                .query_message_events_as_admin(staff.token(), staff.ctx(), storage_request)
                .await
        })
        .await
        .map_err(|err| admin_rpc_error(err, "ADMIN_MESSAGE_EVENTS_FAILED"))?;

    Ok(Json(ApiResponse::success(admin_message_events_response(
        storage_response,
        requested_limit,
    ))))
}

#[utoipa::path(
    post,
    path = "/api/v1/admin/messages/write-ledger/query",
    tag = "Admin",
    request_body = AdminMessageWriteLedgerQueryHttpRequest,
    responses(
        (status = 200, description = "Admin message write ledger query result", body = ApiResponse<AdminMessageWriteLedgerHttpResponse>),
        (status = 400, description = "No filter and no updated time range (ADMIN_MESSAGE_WRITE_LEDGER_FILTER_REQUIRED), updated_before earlier than updated_after (ADMIN_MESSAGE_WRITE_LEDGER_TIME_RANGE_INVALID), or the storage reader refused an argument (BAD_REQUEST)"),
        (status = 401, description = "Token is missing or invalid"),
        (status = 403, description = "Admin scope or admin context is missing (FORBIDDEN), or the storage reader refused the tenant scope (FORBIDDEN)"),
        (status = 500, description = "Storage reader failed (ADMIN_MESSAGE_WRITE_LEDGER_QUERY_FAILED); its error text is not returned"),
        (status = 502, description = "Storage reader refused the gateway as unauthenticated, a deployment error (ADMIN_UPSTREAM_REJECTED_ASSERTION)"),
        (status = 503, description = "Storage reader is unavailable (ADMIN_UPSTREAM_UNAVAILABLE)"),
        (status = 504, description = "Storage reader did not answer in time (ADMIN_UPSTREAM_TIMEOUT)"),
    ),
)]
pub async fn admin_query_message_write_ledger(
    Extension(clients): Extension<Arc<AdminGrpcClients>>,
    Extension(staff): Extension<VerifiedStaffContext>,
    AdminJson(req): AdminJson<AdminMessageWriteLedgerQueryHttpRequest>,
) -> Result<Json<ApiResponse<AdminMessageWriteLedgerHttpResponse>>> {
    let storage_request = build_storage_write_ledger_request(&req)
        .map_err(|err| GatewayError::bad_request(err.code, err.message))?;
    let requested_limit = storage_request
        .pagination
        .as_ref()
        .map(|pagination| pagination.limit)
        .unwrap_or_default();

    let storage_response = clients
        .bounded(async {
            storage_reader(&clients)
                .await
                .query_message_write_ledger_as_admin(staff.token(), staff.ctx(), storage_request)
                .await
        })
        .await
        .map_err(|err| admin_rpc_error(err, "ADMIN_MESSAGE_WRITE_LEDGER_QUERY_FAILED"))?;

    Ok(Json(ApiResponse::success(
        admin_message_write_ledger_response(storage_response, requested_limit),
    )))
}

#[utoipa::path(
    post,
    path = "/api/v1/admin/messages/export",
    tag = "Admin",
    request_body = AdminMessageExportHttpRequest,
    responses(
        (status = 200, description = "Admin message export task accepted", body = ApiResponse<AdminMessageExportHttpResponse>),
        (status = 400, description = "Blank conversation_id (ADMIN_MESSAGE_EXPORT_CONVERSATION_REQUIRED), start_time or end_time missing (ADMIN_MESSAGE_EXPORT_TIME_RANGE_REQUIRED), end_time not after start_time (ADMIN_MESSAGE_EXPORT_TIME_RANGE_INVALID), or the storage reader refused an argument (BAD_REQUEST)"),
        (status = 401, description = "Token is missing or invalid"),
        (status = 403, description = "Admin scope or admin context is missing (FORBIDDEN), or the storage reader refused the tenant scope (FORBIDDEN)"),
        (status = 500, description = "Storage reader failed (ADMIN_MESSAGE_EXPORT_FAILED); its error text is not returned"),
        (status = 502, description = "Storage reader refused the gateway as unauthenticated, a deployment error (ADMIN_UPSTREAM_REJECTED_ASSERTION)"),
        (status = 503, description = "Storage reader is unavailable (ADMIN_UPSTREAM_UNAVAILABLE)"),
        (status = 504, description = "Storage reader did not answer in time (ADMIN_UPSTREAM_TIMEOUT)"),
    ),
)]
pub async fn admin_export_messages(
    headers: HeaderMap,
    Extension(clients): Extension<Arc<AdminGrpcClients>>,
    Extension(staff): Extension<VerifiedStaffContext>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    AdminJson(req): AdminJson<AdminMessageExportHttpRequest>,
) -> Result<Json<ApiResponse<AdminMessageExportHttpResponse>>> {
    let storage_request = build_storage_message_export_request(&req)
        .map_err(|err| GatewayError::bad_request(err.code, err.message))?;
    audit_write(
        "messages.export",
        &principal,
        &headers,
        &AuditTarget::id(&storage_request.conversation_id),
    );

    let storage_response = clients
        .bounded(async {
            storage_reader(&clients)
                .await
                .export_messages_as_admin(staff.token(), staff.ctx(), storage_request)
                .await
        })
        .await
        .map_err(|err| admin_rpc_error(err, "ADMIN_MESSAGE_EXPORT_FAILED"))?;

    Ok(Json(ApiResponse::success(admin_message_export_response(
        storage_response,
    ))))
}

/// Storage Reader 客户端的一份克隆：只在取克隆时占锁，调用期间不占，一次慢检索不会让其他
/// 管理检索排队等它。下游只认转发的 Staff 上下文（Storage Reader 按签名租户检索），不带未签名
/// 的身份元数据。
async fn storage_reader(
    clients: &AdminGrpcClients,
) -> flare_im_core_service_kit::clients::StorageReaderServiceClientWrapper {
    clients.storage_reader.lock().await.clone()
}

fn header_value(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
}

/// 5 个固定下游（Media、Conversation、Online、Storage Reader、Push Proxy），外加启用时的 Capability。
fn build_gateway_health(
    capability: Option<&CapabilityDownstreamConfig>,
) -> AdminGatewayHealthResponse {
    AdminGatewayHealthResponse {
        service: "flare-admin-gateway".to_string(),
        status: "ok".to_string(),
        boundary: "internal_admin_api_only_no_admin_console".to_string(),
        admin_api_version: "v1".to_string(),
        route_count: build_gateway_routes().routes.len(),
        upstream_count: 5 + usize::from(capability.is_some()),
    }
}

fn build_gateway_upstreams(
    settings: &GatewaySettings,
    capability: Option<&CapabilityDownstreamConfig>,
) -> AdminGatewayUpstreamsResponse {
    let grpc = &settings.grpc;
    let mut upstreams = vec![
        gateway_upstream(
            "media",
            &grpc.media_service_url,
            &grpc.media_static_fallback,
            grpc.connect_timeout_secs,
            grpc.request_timeout_secs,
        ),
        gateway_upstream(
            "conversation",
            &grpc.conversation_service_url,
            &grpc.conversation_static_fallback,
            grpc.connect_timeout_secs,
            grpc.request_timeout_secs,
        ),
        gateway_upstream(
            "signaling-online",
            &grpc.online_service_url,
            &grpc.online_static_fallback,
            grpc.connect_timeout_secs,
            grpc.request_timeout_secs,
        ),
        gateway_upstream(
            "storage-reader",
            &grpc.storage_reader_service_url,
            &grpc.storage_reader_static_fallback,
            grpc.connect_timeout_secs,
            grpc.request_timeout_secs,
        ),
        gateway_upstream(
            "push-proxy",
            &grpc.push_proxy_service_url,
            &grpc.push_proxy_static_fallback,
            grpc.connect_timeout_secs,
            grpc.request_timeout_secs,
        ),
    ];
    if let Some(capability) = capability {
        upstreams.push(gateway_upstream(
            "capability",
            &capability.service_url,
            &capability.static_fallback,
            grpc.connect_timeout_secs,
            grpc.request_timeout_secs,
        ));
    }
    AdminGatewayUpstreamsResponse { upstreams }
}

fn gateway_upstream(
    name: &str,
    route: &str,
    fallback: &str,
    connect_timeout_secs: u64,
    request_timeout_secs: u64,
) -> AdminGatewayUpstream {
    AdminGatewayUpstream {
        name: name.to_string(),
        route: route.to_string(),
        static_fallback: optional_string(fallback),
        connect_timeout_secs,
        request_timeout_secs,
    }
}

fn build_gateway_routes() -> AdminGatewayRoutesResponse {
    AdminGatewayRoutesResponse {
        routes: vec![
            route(
                "GET",
                "/api/v1/admin/auth/check",
                "admin",
                true,
                true,
                false,
                "gateway",
                "available",
            ),
            route(
                "GET",
                "/api/v1/admin/capabilities",
                "admin",
                true,
                true,
                false,
                "gateway",
                "available",
            ),
            route(
                "GET",
                "/api/v1/admin/gateway/health",
                "admin",
                true,
                true,
                false,
                "gateway",
                "available",
            ),
            route(
                "GET",
                "/api/v1/admin/gateway/upstreams",
                "admin",
                true,
                true,
                false,
                "gateway",
                "available",
            ),
            route(
                "GET",
                "/api/v1/admin/gateway/routes",
                "admin",
                true,
                true,
                false,
                "gateway",
                "available",
            ),
            route(
                "GET",
                "/api/v1/admin/gateway/config",
                "admin",
                true,
                true,
                false,
                "gateway",
                "available",
            ),
            route(
                "POST",
                "/api/v1/admin/messages/query",
                "admin-message-query",
                true,
                true,
                false,
                "storage-reader",
                "available",
            ),
            route(
                "GET",
                "/api/v1/admin/messages/{message_id}",
                "admin-message-detail",
                true,
                true,
                false,
                "storage-reader",
                "available",
            ),
            route(
                "GET",
                "/api/v1/admin/messages/{message_id}/events",
                "admin-message-events",
                true,
                true,
                false,
                "storage-reader",
                "available",
            ),
            route(
                "POST",
                "/api/v1/admin/messages/write-ledger/query",
                "admin-message-write-ledger",
                true,
                true,
                false,
                "storage-reader",
                "available",
            ),
            route(
                "POST",
                "/api/v1/admin/messages/export",
                "admin-message-export",
                true,
                true,
                true,
                "storage-reader",
                "available",
            ),
            route(
                "GET",
                "/api/v1/admin/medias/bucket",
                "admin-media",
                true,
                true,
                false,
                "media",
                "available",
            ),
            route(
                "GET",
                "/api/v1/admin/medias/upload-policy",
                "admin-media-upload",
                true,
                true,
                false,
                "media",
                "available",
            ),
            route(
                "POST",
                "/api/v1/admin/medias/uploads/initiate",
                "admin-media-upload",
                true,
                true,
                true,
                "media",
                "available",
            ),
            route(
                "GET",
                "/api/v1/admin/medias/uploads/{upload_id}",
                "admin-media-upload",
                true,
                true,
                false,
                "media",
                "available",
            ),
            route(
                "POST",
                "/api/v1/admin/medias/uploads/presign-parts",
                "admin-media-upload",
                true,
                true,
                true,
                "media",
                "available",
            ),
            route(
                "POST",
                "/api/v1/admin/medias/uploads/commit-parts",
                "admin-media-upload",
                true,
                true,
                true,
                "media",
                "available",
            ),
            route(
                "POST",
                "/api/v1/admin/medias/uploads/complete",
                "admin-media-upload",
                true,
                true,
                true,
                "media",
                "available",
            ),
            route(
                "POST",
                "/api/v1/admin/medias/uploads/abort",
                "admin-media-upload",
                true,
                true,
                true,
                "media",
                "available",
            ),
            route(
                "GET",
                "/api/v1/admin/medias/files/{file_id}/url",
                "admin-media-upload",
                true,
                true,
                false,
                "media",
                "available",
            ),
            route(
                "POST",
                "/api/v1/admin/medias/cleanup-orphaned-assets",
                "admin-media",
                true,
                true,
                true,
                "media",
                "available",
            ),
            route(
                "GET",
                "/api/v1/admin/medias/objects",
                "admin-media",
                true,
                true,
                false,
                "media",
                "not_implemented",
            ),
            route(
                "POST",
                "/api/v1/admin/medias/object-acl",
                "admin-media",
                true,
                true,
                true,
                "media",
                "not_implemented",
            ),
            ops_route(
                "GET",
                "/api/v1/admin/conversations",
                "admin-conversation",
                "conversation",
            ),
            ops_route(
                "GET",
                "/api/v1/admin/conversations/{conversation_id}",
                "admin-conversation",
                "conversation",
            ),
            ops_route(
                "GET",
                "/api/v1/admin/conversations/{conversation_id}/participants",
                "admin-conversation",
                "conversation",
            ),
            ops_route(
                "GET",
                "/api/v1/admin/users/{user_id}/devices",
                "admin-session",
                "signaling-online",
            ),
            ops_route(
                "GET",
                "/api/v1/admin/users/{user_id}/presence",
                "admin-session",
                "signaling-online",
            ),
            ops_route(
                "GET",
                "/api/v1/admin/users/{user_id}/push-traces",
                "admin-session",
                "push-proxy",
            ),
            ops_route(
                "POST",
                "/api/v1/admin/users/{user_id}/kick",
                "admin-session",
                "signaling-online",
            ),
            ops_route(
                "POST",
                "/api/v1/admin/users/{user_id}/devices/{device_id}/kick",
                "admin-session",
                "signaling-online",
            ),
            ops_route(
                "POST",
                "/api/v1/admin/tenant/kick-all",
                "admin-session",
                "signaling-online",
            ),
            ops_route(
                "GET",
                "/api/v1/admin/tenant/runtime",
                "admin-tenant",
                "capability",
            ),
            ops_route(
                "GET",
                "/api/v1/admin/capabilities/catalog",
                "admin-capability",
                "capability",
            ),
            ops_route(
                "GET",
                "/api/v1/admin/capabilities/tenant",
                "admin-capability",
                "capability",
            ),
            ops_route(
                "PUT",
                "/api/v1/admin/capabilities/tenant/{capability_id}",
                "admin-capability",
                "capability",
            ),
            ops_route(
                "GET",
                "/api/v1/admin/plugins",
                "admin-capability",
                "capability",
            ),
            ops_route(
                "GET",
                "/api/v1/admin/platform/plugin-registry/versions",
                "admin-plugin",
                "capability",
            ),
            ops_route(
                "POST",
                "/api/v1/admin/platform/plugin-registry/versions",
                "admin-plugin",
                "capability",
            ),
            ops_route(
                "GET",
                "/api/v1/admin/platform/plugin-registry/versions/{plugin_id}/{version}",
                "admin-plugin",
                "capability",
            ),
            ops_route(
                "PUT",
                "/api/v1/admin/platform/plugin-registry/versions/{plugin_id}/{version}/state",
                "admin-plugin",
                "capability",
            ),
            ops_route(
                "GET",
                "/api/v1/admin/platform/plugin-registry/deployments",
                "admin-plugin",
                "capability",
            ),
            ops_route(
                "POST",
                "/api/v1/admin/platform/plugin-registry/deployments",
                "admin-plugin",
                "capability",
            ),
            ops_route(
                "PUT",
                "/api/v1/admin/platform/plugin-registry/dev-apps/{app_id}",
                "admin-plugin",
                "capability",
            ),
            ops_route(
                "POST",
                "/api/v1/admin/plugin-registry/dev",
                "admin-plugin",
                "capability",
            ),
            ops_route(
                "GET",
                "/api/v1/admin/plugin-registry/status",
                "admin-plugin",
                "capability",
            ),
            ops_route(
                "GET",
                "/api/v1/admin/plugin-registry/bindings/{binding_id}/config",
                "admin-plugin",
                "capability",
            ),
            ops_route(
                "PUT",
                "/api/v1/admin/plugin-registry/bindings/{binding_id}/config",
                "admin-plugin",
                "capability",
            ),
            ops_route("GET", "/api/v1/admin/hooks", "admin-hook", "capability"),
            ops_route("POST", "/api/v1/admin/hooks", "admin-hook", "capability"),
            ops_route(
                "GET",
                "/api/v1/admin/hooks/{hook_id}",
                "admin-hook",
                "capability",
            ),
            ops_route(
                "PUT",
                "/api/v1/admin/hooks/{hook_id}",
                "admin-hook",
                "capability",
            ),
            ops_route(
                "DELETE",
                "/api/v1/admin/hooks/{hook_id}",
                "admin-hook",
                "capability",
            ),
            ops_route(
                "PUT",
                "/api/v1/admin/hooks/{hook_id}/status",
                "admin-hook",
                "capability",
            ),
            ops_route(
                "GET",
                "/api/v1/admin/hooks/{hook_id}/statistics",
                "admin-hook",
                "capability",
            ),
            ops_route(
                "GET",
                "/api/v1/admin/hooks/{hook_id}/executions",
                "admin-hook",
                "capability",
            ),
            ops_route(
                "GET",
                "/api/v1/admin/platform/hooks",
                "admin-hook",
                "capability",
            ),
            ops_route(
                "POST",
                "/api/v1/admin/platform/hooks",
                "admin-hook",
                "capability",
            ),
            ops_route(
                "GET",
                "/api/v1/admin/platform/hooks/points",
                "admin-hook",
                "capability",
            ),
            ops_route(
                "GET",
                "/api/v1/admin/platform/hooks/profiles",
                "admin-hook",
                "capability",
            ),
            ops_route(
                "POST",
                "/api/v1/admin/platform/hooks/test",
                "admin-hook",
                "capability",
            ),
            ops_route(
                "GET",
                "/api/v1/admin/platform/hooks/{hook_id}",
                "admin-hook",
                "capability",
            ),
            ops_route(
                "PUT",
                "/api/v1/admin/platform/hooks/{hook_id}",
                "admin-hook",
                "capability",
            ),
            ops_route(
                "DELETE",
                "/api/v1/admin/platform/hooks/{hook_id}",
                "admin-hook",
                "capability",
            ),
            ops_route(
                "PUT",
                "/api/v1/admin/platform/hooks/{hook_id}/status",
                "admin-hook",
                "capability",
            ),
            ops_route(
                "GET",
                "/api/v1/admin/platform/hooks/{hook_id}/statistics",
                "admin-hook",
                "capability",
            ),
            ops_route(
                "GET",
                "/api/v1/admin/platform/hooks/{hook_id}/executions",
                "admin-hook",
                "capability",
            ),
            // Plugin admin operations: the query POST is a read by contract.
            route(
                "POST",
                "/api/v1/admin/plugin-admin/{plugin_id}/{permission}/query",
                "admin-plugin",
                true,
                true,
                false,
                "capability",
                "available",
            ),
            ops_route(
                "POST",
                "/api/v1/admin/plugin-admin/{plugin_id}/{permission}/dispatch",
                "admin-plugin",
                "capability",
            ),
        ],
    }
}

/// 管理路由：写标记按共享路由表 `core_admin::ROUTES`（GET 只读；POST/PUT/DELETE 为写，两个只读
/// 查询 POST 不在这里）。
fn ops_route(method: &str, path: &str, category: &str, downstream: &str) -> AdminGatewayRoute {
    route(
        method,
        path,
        category,
        true,
        true,
        method != "GET",
        downstream,
        "available",
    )
}

#[allow(clippy::too_many_arguments)]
fn route(
    method: &str,
    path: &str,
    category: &str,
    auth_required: bool,
    admin_required: bool,
    write: bool,
    downstream: &str,
    status: &str,
) -> AdminGatewayRoute {
    AdminGatewayRoute {
        method: method.to_string(),
        path: path.to_string(),
        category: category.to_string(),
        auth_required,
        admin_required,
        write,
        downstream: downstream.to_string(),
        status: status.to_string(),
    }
}

fn build_gateway_config_snapshot(
    settings: &GatewaySettings,
    capability: Option<&CapabilityDownstreamConfig>,
) -> AdminGatewayConfigSnapshot {
    AdminGatewayConfigSnapshot {
        server: AdminServerConfigSnapshot {
            bind: settings.server.bind.clone(),
            port: settings.server.port,
            timeout_secs: settings.server.timeout_secs,
            max_body_size: settings.server.max_body_size,
        },
        grpc: AdminGrpcConfigSnapshot {
            media_service_url: settings.grpc.media_service_url.clone(),
            conversation_service_url: settings.grpc.conversation_service_url.clone(),
            online_service_url: settings.grpc.online_service_url.clone(),
            storage_reader_service_url: settings.grpc.storage_reader_service_url.clone(),
            push_proxy_service_url: settings.grpc.push_proxy_service_url.clone(),
            media_static_fallback: optional_string(&settings.grpc.media_static_fallback),
            conversation_static_fallback: optional_string(
                &settings.grpc.conversation_static_fallback,
            ),
            online_static_fallback: optional_string(&settings.grpc.online_static_fallback),
            storage_reader_static_fallback: optional_string(
                &settings.grpc.storage_reader_static_fallback,
            ),
            push_proxy_static_fallback: optional_string(&settings.grpc.push_proxy_static_fallback),
            capability_service_url: capability.map(|c| c.service_url.clone()),
            capability_static_fallback: capability
                .and_then(|c| optional_string(&c.static_fallback)),
            connect_timeout_secs: settings.grpc.connect_timeout_secs,
            request_timeout_secs: settings.grpc.request_timeout_secs,
        },
        // 认证方式由 admin_auth_middleware 决定，与 settings.auth 无关。
        auth: AdminAuthConfigSnapshot {
            mode: ADMIN_AUTH_MODE.to_string(),
            hook_url: None,
            hook_timeout_ms: 0,
            hook_secret_header: String::new(),
            hook_secret_configured: None,
        },
        // 网关没有限流层：不论设置如何都如实报告「未限流」。
        rate_limit: AdminRateLimitConfigSnapshot {
            enabled: false,
            requests_per_second: 0,
            burst_capacity: 0,
        },
        tracing: AdminTracingConfigSnapshot {
            enabled: settings.tracing.enabled,
            service_name: settings.tracing.service_name.clone(),
            sample_rate: settings.tracing.sample_rate,
        },
        // 快照不含任何密钥材料，没有需要打码的字段。
        redacted_fields: Vec::new(),
    }
}

fn optional_string(value: &str) -> Option<String> {
    let value = value.trim();
    if value.is_empty() {
        None
    } else {
        Some(value.to_string())
    }
}

#[cfg(test)]
mod tests;
