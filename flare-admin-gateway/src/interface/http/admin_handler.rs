use axum::{Json, extract::Extension, http::HeaderMap};
use flare_im_server_runtime::{
    AuthenticatedPrincipal,
    http::{ApiResponse, HttpApiError as GatewayError, Result},
};

use super::admin_auth_middleware::VerifiedStaffContext;
use super::admin_extract::{AdminJson, AdminPath, AdminQuery};
use super::audit_target::AuditTarget;
use super::ops_handler::{admin_rpc_error, audit_write};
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
use flare_im_core_service_kit::clients::AdminGrpcClients;
use std::sync::Arc;

#[utoipa::path(
    post,
    path = "/api/v1/admin/messages/query",
    tag = "Admin",
    request_body = AdminMessageQueryHttpRequest,
    responses(
        (status = 200, description = "Admin message query result", body = ApiResponse<AdminMessageQueryHttpResponse>),
        (status = 400, description = "No indexed filter and no time range (ADMIN_MESSAGE_QUERY_FILTER_REQUIRED), or the storage reader refused an argument (BAD_REQUEST)"),
        (status = 401, description = "Token is missing or invalid"),
        (status = 403, description = "Admin scope or admin context is missing (FORBIDDEN), or the storage reader refused the app scope (FORBIDDEN)"),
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
        (status = 403, description = "Admin scope or admin context is missing (FORBIDDEN), or the storage reader refused the app scope (FORBIDDEN)"),
        (status = 404, description = "Message is not found in the token app (NOT_FOUND)"),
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
        (status = 403, description = "Admin scope or admin context is missing (FORBIDDEN), or the storage reader refused the app scope (FORBIDDEN)"),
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
        (status = 403, description = "Admin scope or admin context is missing (FORBIDDEN), or the storage reader refused the app scope (FORBIDDEN)"),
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
        (status = 403, description = "Admin scope or admin context is missing (FORBIDDEN), or the storage reader refused the app scope (FORBIDDEN)"),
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
/// 管理检索排队等它。下游只认转发的 Staff 上下文（Storage Reader 按签名应用检索），不带未签名
/// 的身份元数据。
async fn storage_reader(
    clients: &AdminGrpcClients,
) -> flare_im_core_service_kit::clients::StorageReaderServiceClientWrapper {
    clients.storage_reader.lock().await.clone()
}
