//! 消息检索 5 条路由（Storage Reader）的下游失败映射：与 ADM-01、媒资路由同一口径，经
//! `admin_rpc_error` 类型化为 400/403/404/502/503/504，其余为各路由固定 reason 的 500；
//! 响应里不出现 Storage Reader 的错误文案。替身 Storage Reader 只绑 127.0.0.1。
mod common;

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use common::*;
use flare_admin_gateway::interface::http::create_admin_router;
use flare_grpc_proto::storage::storage_reader_service_server::{
    StorageReaderService, StorageReaderServiceServer,
};
use flare_grpc_proto::storage::*;
use flare_im_core_service_kit::audit_effects::AuditEffects;
use flare_im_core_service_kit::clients::{
    AdminGrpcClients, ConversationReadServiceClientWrapper, MediaServiceClientWrapper,
    OnlineServiceClientWrapper, StorageReaderServiceClientWrapper,
};
use flare_im_core_service_kit::staff_context::require_staff;
use flare_im_server_runtime::SignedContextVerifier;
use flare_im_server_runtime::auth::core_admin::permission::{MESSAGES_EXPORT, MESSAGES_READ};
use tonic::transport::Channel;
use tonic::{Request as GrpcRequest, Response as GrpcResponse, Status};

/// 下游错误文案里的标记：网关响应里出现即算回显。
const DOWNSTREAM_DETAIL: &str = "id-secret-1 at 10.0.0.7:5432";

/// 请求里带哪个键，替身就回哪种失败；`ok` 正常回答。
const FAILURES: &[(&str, tonic::Code, StatusCode, &str)] = &[
    (
        "k-denied",
        tonic::Code::PermissionDenied,
        StatusCode::FORBIDDEN,
        "FORBIDDEN",
    ),
    (
        "k-missing",
        tonic::Code::NotFound,
        StatusCode::NOT_FOUND,
        "NOT_FOUND",
    ),
    (
        "k-invalid",
        tonic::Code::InvalidArgument,
        StatusCode::BAD_REQUEST,
        "BAD_REQUEST",
    ),
    (
        "k-down",
        tonic::Code::Unavailable,
        StatusCode::SERVICE_UNAVAILABLE,
        "ADMIN_UPSTREAM_UNAVAILABLE",
    ),
    (
        "k-slow",
        tonic::Code::DeadlineExceeded,
        StatusCode::GATEWAY_TIMEOUT,
        "ADMIN_UPSTREAM_TIMEOUT",
    ),
    (
        "k-unauth",
        tonic::Code::Unauthenticated,
        StatusCode::BAD_GATEWAY,
        "ADMIN_UPSTREAM_REJECTED_ASSERTION",
    ),
];

/// Storage Reader 自己的内部错误（例如数据库失败）：500，reason 是各路由固定的。
const INTERNAL_KEY: &str = "k-internal";

fn failure_for(summary: &str) -> Option<Status> {
    if summary.contains(INTERNAL_KEY) {
        return Some(Status::internal(format!("db error {DOWNSTREAM_DETAIL}")));
    }
    FAILURES
        .iter()
        .find(|(key, ..)| summary.contains(key))
        .map(|(_, code, ..)| Status::new(*code, format!("downstream {DOWNSTREAM_DETAIL}")))
}

/// 请求里带这个键的检索停在替身里，直到测试放行（模拟一次慢查询）。
const HOLD_KEY: &str = "k-hold";

/// 替身收到的一次调用：`x-flare-ctx`、`authorization`、全部 `x-*` 元数据键（不含 `x-flare-ctx`）
/// 与 `x-request-id` / `x-trace-id` 的取值。
#[derive(Debug, Clone)]
struct Observed {
    signed_context: Vec<String>,
    authorization: Vec<String>,
    x_metadata: Vec<String>,
    request_id: Option<String>,
    trace_id: Option<String>,
}

/// 替身收到的调用与慢查询的闸门，以及真实 Storage Reader 持有的 Cell 公钥集（网关同一份）。
#[derive(Default)]
struct FakeState {
    calls: std::sync::Mutex<Vec<Observed>>,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    verifier: Option<SignedContextVerifier>,
}

#[derive(Clone, Default)]
struct FakeStorageReader(Arc<FakeState>);

impl FakeStorageReader {
    /// 真实 Storage Reader 的管理闸门：转发来的 Staff 上下文，检索四条认 `core:messages:read`，
    /// 导出认 `core:messages:export`；码不对是 PERMISSION_DENIED。
    fn gate<T>(&self, request: &GrpcRequest<T>, permission: &str) -> Result<(), Status> {
        let verifier = self
            .0
            .verifier
            .as_ref()
            .ok_or_else(|| Status::unauthenticated("staff context verifier not configured"))?;
        require_staff(request, verifier, permission).map(|_| ())
    }

    async fn observe<T>(&self, request: &GrpcRequest<T>, key: &str) {
        let metadata = request.metadata();
        let values = |name: &str| -> Vec<String> {
            metadata
                .get_all(name)
                .iter()
                .map(|value| value.to_str().unwrap_or("<non-ascii>").to_string())
                .collect()
        };
        let mut x_metadata: Vec<String> = metadata
            .keys()
            .map(|key| match key {
                tonic::metadata::KeyRef::Ascii(key) => key.as_str().to_string(),
                tonic::metadata::KeyRef::Binary(key) => key.as_str().to_string(),
            })
            .filter(|key| key.starts_with("x-") && key != "x-flare-ctx")
            .collect();
        x_metadata.sort();
        self.0.calls.lock().unwrap().push(Observed {
            signed_context: values("x-flare-ctx"),
            authorization: values("authorization"),
            x_metadata,
            request_id: values("x-request-id").into_iter().next(),
            trace_id: values("x-trace-id").into_iter().next(),
        });
        if key.contains(HOLD_KEY) {
            self.0.entered.notify_one();
            self.0.release.notified().await;
        }
    }
}

fn unused<T>() -> Result<GrpcResponse<T>, Status> {
    Err(Status::unimplemented("not used by admin-gateway"))
}

#[tonic::async_trait]
impl StorageReaderService for FakeStorageReader {
    async fn search_messages(
        &self,
        request: GrpcRequest<SearchMessagesRequest>,
    ) -> Result<GrpcResponse<SearchMessagesResponse>, Status> {
        let summary = format!("{:?}", request.get_ref());
        self.observe(&request, &summary).await;
        self.gate(&request, MESSAGES_READ)?;
        if let Some(status) = failure_for(&summary) {
            return Err(status);
        }
        Ok(GrpcResponse::new(SearchMessagesResponse::default()))
    }

    async fn get_message(
        &self,
        request: GrpcRequest<GetMessageRequest>,
    ) -> Result<GrpcResponse<GetMessageResponse>, Status> {
        self.observe(&request, &request.get_ref().message_id).await;
        self.gate(&request, MESSAGES_READ)?;
        if let Some(status) = failure_for(&request.get_ref().message_id) {
            return Err(status);
        }
        Ok(GrpcResponse::new(GetMessageResponse {
            message: Some(flare_proto::Message {
                server_id: request.get_ref().message_id.clone(),
                ..Default::default()
            }),
        }))
    }

    async fn query_message_events(
        &self,
        request: GrpcRequest<QueryMessageEventsRequest>,
    ) -> Result<GrpcResponse<QueryMessageEventsResponse>, Status> {
        self.observe(&request, &request.get_ref().message_id).await;
        self.gate(&request, MESSAGES_READ)?;
        if let Some(status) = failure_for(&request.get_ref().message_id) {
            return Err(status);
        }
        Ok(GrpcResponse::new(QueryMessageEventsResponse::default()))
    }

    async fn query_message_write_ledger(
        &self,
        request: GrpcRequest<QueryMessageWriteLedgerRequest>,
    ) -> Result<GrpcResponse<QueryMessageWriteLedgerResponse>, Status> {
        self.observe(&request, &request.get_ref().conversation_id)
            .await;
        self.gate(&request, MESSAGES_READ)?;
        if let Some(status) = failure_for(&request.get_ref().conversation_id) {
            return Err(status);
        }
        Ok(GrpcResponse::new(QueryMessageWriteLedgerResponse::default()))
    }

    async fn export_messages(
        &self,
        request: GrpcRequest<ExportMessagesRequest>,
    ) -> Result<GrpcResponse<ExportMessagesResponse>, Status> {
        self.observe(&request, &request.get_ref().conversation_id)
            .await;
        self.gate(&request, MESSAGES_EXPORT)?;
        if let Some(status) = failure_for(&request.get_ref().conversation_id) {
            return Err(status);
        }
        Ok(GrpcResponse::new(ExportMessagesResponse {
            export_task_id: "export-1".to_string(),
        }))
    }

    async fn query_messages(
        &self,
        _: GrpcRequest<QueryMessagesRequest>,
    ) -> Result<GrpcResponse<QueryMessagesResponse>, Status> {
        unused()
    }
    async fn query_messages_by_seq(
        &self,
        _: GrpcRequest<QueryMessagesBySeqRequest>,
    ) -> Result<GrpcResponse<QueryMessagesBySeqResponse>, Status> {
        unused()
    }
    async fn query_conversations_message_windows(
        &self,
        _: GrpcRequest<QueryConversationsMessageWindowsRequest>,
    ) -> Result<GrpcResponse<QueryConversationsMessageWindowsResponse>, Status> {
        unused()
    }
    async fn query_message_edit_history(
        &self,
        _: GrpcRequest<QueryMessageEditHistoryRequest>,
    ) -> Result<GrpcResponse<QueryMessageEditHistoryResponse>, Status> {
        unused()
    }
    async fn query_message_read_list(
        &self,
        _: GrpcRequest<QueryMessageReadListRequest>,
    ) -> Result<GrpcResponse<QueryMessageReadListResponse>, Status> {
        unused()
    }
    async fn query_message_marks(
        &self,
        _: GrpcRequest<QueryMessageMarksRequest>,
    ) -> Result<GrpcResponse<QueryMessageMarksResponse>, Status> {
        unused()
    }
    async fn query_message_reactions(
        &self,
        _: GrpcRequest<QueryMessageReactionsRequest>,
    ) -> Result<GrpcResponse<QueryMessageReactionsResponse>, Status> {
        unused()
    }
    async fn list_message_tags(
        &self,
        _: GrpcRequest<ListMessageTagsRequest>,
    ) -> Result<GrpcResponse<ListMessageTagsResponse>, Status> {
        unused()
    }
    async fn query_conversation_events(
        &self,
        _: GrpcRequest<QueryConversationEventsRequest>,
    ) -> Result<GrpcResponse<QueryConversationEventsResponse>, Status> {
        unused()
    }
    async fn get_conversation_message_head(
        &self,
        _: GrpcRequest<GetConversationMessageHeadRequest>,
    ) -> Result<GrpcResponse<GetConversationMessageHeadResponse>, Status> {
        unused()
    }
}

struct MessagesHarness {
    router: axum::Router,
    gateway: Gateway,
    fake: FakeStorageReader,
}

async fn messages_harness() -> MessagesHarness {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    assert!(address.ip().is_loopback());
    let gateway = Gateway::new();
    let fake = FakeStorageReader(Arc::new(FakeState {
        verifier: Some(gateway.verifier.clone()),
        ..FakeState::default()
    }));
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(StorageReaderServiceServer::new(fake.clone()))
            .serve_with_incoming(tonic::transport::server::TcpIncoming::from(listener)),
    );
    let storage = Channel::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_lazy();
    // 其余下游指向一个不会被调用的环回端口。
    let unused = Channel::from_static("http://127.0.0.1:9").connect_lazy();
    let unused_push = unused.clone();
    let clients = AdminGrpcClients {
        media: Arc::new(tokio::sync::Mutex::new(
            MediaServiceClientWrapper::from_channel(unused.clone(), None),
        )),
        conversation_read: Arc::new(tokio::sync::Mutex::new(
            ConversationReadServiceClientWrapper::from_channel(unused.clone()),
        )),
        online: Arc::new(tokio::sync::Mutex::new(
            OnlineServiceClientWrapper::from_channel(unused),
        )),
        storage_reader: Arc::new(tokio::sync::Mutex::new(
            StorageReaderServiceClientWrapper::from_channel(storage),
        )),
        push: Arc::new(tokio::sync::Mutex::new(
            flare_im_core_service_kit::clients::PushAdminClientWrapper::from_channel(unused_push),
        )),
        request_timeout: None,
    };
    let router = create_admin_router(Arc::new(clients), None)
        .layer(axum::Extension(Arc::new(gateway.verifier.clone())))
        .layer(axum::Extension(Arc::new(AuditEffects::disabled(
            "admin-gateway",
        ))));
    MessagesHarness {
        router,
        gateway,
        fake,
    }
}

/// 5 条路由各自的请求：键放在替身据以判定失败的字段里。导出是写操作，带齐审计头。按路由签
/// 对应权限码的 Staff 上下文（检索四条 `core:messages:read`，导出 `core:messages:export`）。
fn message_request(route: usize, key: &str, gateway: &Gateway) -> Request<Body> {
    let (method, path, body, write) = match route {
        0 => (
            "POST",
            "/api/v1/admin/messages/query".to_string(),
            Some(format!(r#"{{"conversation_id":"{key}"}}"#)),
            false,
        ),
        1 => ("GET", format!("/api/v1/admin/messages/{key}"), None, false),
        2 => (
            "GET",
            format!("/api/v1/admin/messages/{key}/events"),
            None,
            false,
        ),
        3 => (
            "POST",
            "/api/v1/admin/messages/write-ledger/query".to_string(),
            Some(format!(r#"{{"conversation_id":"{key}"}}"#)),
            false,
        ),
        4 => (
            "POST",
            "/api/v1/admin/messages/export".to_string(),
            Some(format!(
                r#"{{"conversation_id":"{key}","start_time":1700000000000,"end_time":1700000600000}}"#
            )),
            true,
        ),
        _ => unreachable!(),
    };
    let token = gateway.token_for(method, &path);
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header("x-flare-ctx", token);
    if write {
        for (name, value) in WRITE_HEADERS {
            builder = builder.header(*name, *value);
        }
    }
    match body {
        Some(body) => builder
            .header("content-type", "application/json")
            .body(Body::from(body))
            .unwrap(),
        None => builder.body(Body::empty()).unwrap(),
    }
}

/// 每条路由失败时的固定 reason（Storage Reader 内部错误时用）。
const INTERNAL_REASONS: [&str; 5] = [
    "ADMIN_MESSAGE_QUERY_FAILED",
    "ADMIN_MESSAGE_DETAIL_FAILED",
    "ADMIN_MESSAGE_EVENTS_FAILED",
    "ADMIN_MESSAGE_WRITE_LEDGER_QUERY_FAILED",
    "ADMIN_MESSAGE_EXPORT_FAILED",
];

#[tokio::test]
async fn message_routes_reach_the_storage_reader_fake() {
    let h = messages_harness().await;
    for route in 0..INTERNAL_REASONS.len() {
        let (status, body) = send(&h.router, message_request(route, "ok", &h.gateway)).await;
        assert_eq!(status, StatusCode::OK, "route {route}: {body}");
    }
}

#[tokio::test]
async fn storage_reader_failures_are_typed_and_never_echoed() {
    let h = messages_harness().await;
    for (route, internal_reason) in INTERNAL_REASONS.iter().enumerate() {
        let cases = FAILURES
            .iter()
            .map(|(key, _, status, reason)| (*key, *status, *reason))
            .chain([(
                INTERNAL_KEY,
                StatusCode::INTERNAL_SERVER_ERROR,
                *internal_reason,
            )]);
        for (key, expected_status, expected_reason) in cases {
            let (status, body) = send(&h.router, message_request(route, key, &h.gateway)).await;
            assert_eq!(status, expected_status, "route {route} {key}: {body}");
            assert_eq!(
                body["reason"].as_str().unwrap_or_default(),
                expected_reason,
                "route {route} {key}: {body}"
            );
            let rendered = body.to_string();
            for leaked in ["id-secret-1", "10.0.0.7", "db error"] {
                assert!(
                    !rendered.contains(leaked),
                    "route {route} {key} echoed {leaked}: {rendered}"
                );
            }
        }
    }
}

/// Storage Reader 只认转发的 Staff 上下文：5 条路由都只带这个上下文，外加签名里的请求号与
/// 追踪号作关联元数据，不带 `authorization`，也不带未签名的租户、用户或操作人元数据。
#[tokio::test]
async fn message_routes_forward_only_the_staff_context_and_correlation_ids() {
    let h = messages_harness().await;
    for route in 0..INTERNAL_REASONS.len() {
        let (status, body) = send(&h.router, message_request(route, "ok", &h.gateway)).await;
        assert_eq!(status, StatusCode::OK, "route {route}: {body}");
    }
    let calls = h.fake.0.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), INTERNAL_REASONS.len());
    for (route, call) in calls.iter().enumerate() {
        let expected = if route == 4 {
            "core:messages:export"
        } else {
            "core:messages:read"
        };
        assert_eq!(call.signed_context.len(), 1, "route {route}");
        let claims = h.gateway.verifier.verify(&call.signed_context[0]).unwrap();
        assert_eq!(claims.actor_id, EMPLOYEE, "route {route}");
        assert_eq!(claims.tenant_id, TENANT, "route {route}");
        assert_eq!(
            claims.permission.as_deref(),
            Some(expected),
            "route {route}"
        );
        assert!(call.authorization.is_empty(), "route {route}");
        assert_eq!(
            call.x_metadata,
            vec!["x-request-id".to_string(), "x-trace-id".to_string()],
            "route {route} sent unsigned metadata {:?}",
            call.x_metadata
        );
        assert_eq!(
            call.request_id.as_deref(),
            Some("req-staff-1"),
            "route {route}"
        );
        assert_eq!(
            call.trace_id.as_deref(),
            Some("trace-staff-1"),
            "route {route}"
        );
    }
}

/// 一次慢检索不会挡住其他管理检索：客户端在锁里只取一份克隆，调用期间不占锁。修复前网关在
/// 锁里等整个 RPC，第二条检索要排在慢查询之后。
#[tokio::test]
async fn a_slow_storage_query_does_not_hold_up_other_admin_searches() {
    let h = messages_harness().await;
    let slow = tokio::spawn({
        let router = h.router.clone();
        let request = message_request(0, HOLD_KEY, &h.gateway);
        async move { send(&router, request).await }
    });
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        h.fake.0.entered.notified(),
    )
    .await
    .expect("the slow search reached the storage reader");

    for route in 1..INTERNAL_REASONS.len() {
        let (status, body) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            send(&h.router, message_request(route, "ok", &h.gateway)),
        )
        .await
        .unwrap_or_else(|_| panic!("route {route} waited for the slow search"));
        assert_eq!(status, StatusCode::OK, "route {route}: {body}");
    }
    assert!(!slow.is_finished());
    h.fake.0.release.notify_one();
    let (status, body) = slow.await.unwrap();
    assert_eq!(status, StatusCode::OK, "{body}");
}

/// 带请求体的检索路由（检索、写入台账、导出）在请求体解析失败时的请求：`content_type` 为
/// `None` 时不带这个头。导出是写操作，带齐审计头。
fn raw_body_request(
    route: usize,
    content_type: Option<&str>,
    body: &str,
    gateway: &Gateway,
) -> Request<Body> {
    let (path, write) = match route {
        0 => ("/api/v1/admin/messages/query", false),
        3 => ("/api/v1/admin/messages/write-ledger/query", false),
        4 => ("/api/v1/admin/messages/export", true),
        _ => unreachable!(),
    };
    let token = gateway.token_for("POST", path);
    let mut builder = Request::builder()
        .method("POST")
        .uri(path)
        .header("x-flare-ctx", token);
    if write {
        for (name, value) in WRITE_HEADERS {
            builder = builder.header(*name, *value);
        }
    }
    if let Some(content_type) = content_type {
        builder = builder.header("content-type", content_type);
    }
    builder.body(Body::from(body.to_string())).unwrap()
}

/// 请求里的取值：网关答复里出现即算回显。
const BODY_MARKER: &str = "leak-marker-77";

/// 字段类型不对（W8-S2 F1：检索字段写成数字）、JSON 写坏、顶层是字符串、空请求体、没声明
/// `application/json`：三条带请求体的路由都回网关自己的 400 信封 `ADMIN_INVALID_JSON_BODY`，
/// 不回 axum 默认的纯文本 422/400/415，不回显请求里的取值与解析器的说明，也不调用 Storage
/// Reader。修复前字段类型不对是 422，Control 只认 400/403/504，把它当成 Core 故障报 503。
#[tokio::test]
async fn malformed_message_bodies_are_typed_bad_requests_without_echo() {
    let h = messages_harness().await;
    let json = Some("application/json");
    let cases = [
        (json, r#"{"conversation_id":770077}"#.to_string()),
        (json, format!(r#"{{"conversation_id":["{BODY_MARKER}"]}}"#)),
        (json, format!(r#"{{"conversation_id":"{BODY_MARKER}""#)),
        (json, format!(r#""{BODY_MARKER}""#)),
        (json, String::new()),
        (
            Some("text/plain"),
            format!(r#"{{"conversation_id":"{BODY_MARKER}"}}"#),
        ),
        (None, format!(r#"{{"conversation_id":"{BODY_MARKER}"}}"#)),
    ];
    for route in [0, 3, 4] {
        for (content_type, body) in &cases {
            let (status, answer) = send(
                &h.router,
                raw_body_request(route, *content_type, body, &h.gateway),
            )
            .await;
            assert_eq!(
                status,
                StatusCode::BAD_REQUEST,
                "route {route} {content_type:?} {body}: {answer}"
            );
            assert_eq!(answer["code"], 400, "route {route} {body}: {answer}");
            assert_eq!(
                answer["reason"], "ADMIN_INVALID_JSON_BODY",
                "route {route} {body}: {answer}"
            );
            let rendered = answer.to_string();
            for leaked in [BODY_MARKER, "770077", "invalid type", "line 1", "column"] {
                assert!(
                    !rendered.contains(leaked),
                    "route {route} {body} echoed {leaked}: {rendered}"
                );
            }
        }
    }
    assert!(h.fake.0.calls.lock().unwrap().is_empty());
}

/// 事件链的查询串类型不对：400 `ADMIN_INVALID_QUERY` 信封，不回显取值，不调用 Storage
/// Reader。修复前是 axum 的纯文本 400，带着解析器说明与取值。
#[tokio::test]
async fn malformed_event_query_strings_are_typed_bad_requests_without_echo() {
    let h = messages_harness().await;
    let request = Request::builder()
        .method("GET")
        .uri(format!(
            "/api/v1/admin/messages/ok/events?limit={BODY_MARKER}"
        ))
        .header(
            "x-flare-ctx",
            h.gateway
                .token_for("GET", "/api/v1/admin/messages/ok/events"),
        )
        .body(Body::empty())
        .unwrap();
    let (status, answer) = send(&h.router, request).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{answer}");
    assert_eq!(answer["code"], 400, "{answer}");
    assert_eq!(answer["reason"], "ADMIN_INVALID_QUERY", "{answer}");
    assert!(!answer.to_string().contains(BODY_MARKER), "{answer}");
    assert!(h.fake.0.calls.lock().unwrap().is_empty());
}

/// 消息 id 带百分号编码：共享路由表 `core_admin::resolve` 不认这样的参数，回类型化 404
/// `NOT_FOUND` 信封，不回显取值，不调用 Storage Reader。
#[tokio::test]
async fn percent_encoded_message_ids_are_typed_not_found_without_echo() {
    let h = messages_harness().await;
    for (uri, pattern) in [
        (
            format!("/api/v1/admin/messages/{BODY_MARKER}%FF"),
            "/api/v1/admin/messages/x",
        ),
        (
            format!("/api/v1/admin/messages/{BODY_MARKER}%FF/events"),
            "/api/v1/admin/messages/x/events",
        ),
    ] {
        let request = Request::builder()
            .method("GET")
            .uri(&uri)
            .header("x-flare-ctx", h.gateway.token_for("GET", pattern))
            .body(Body::empty())
            .unwrap();
        let (status, answer) = send(&h.router, request).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{uri}: {answer}");
        assert_eq!(answer["code"], 404, "{uri}: {answer}");
        assert_eq!(answer["reason"], "NOT_FOUND", "{uri}: {answer}");
        assert!(!answer.to_string().contains(BODY_MARKER), "{answer}");
    }
    assert!(h.fake.0.calls.lock().unwrap().is_empty());
}

/// 请求体超过网关上限（`FLARE_CORE_ADMIN_GATEWAY_SERVER_MAX_BODY_SIZE`，即 `DefaultBodyLimit`）：
/// 400 `ADMIN_REQUEST_BODY_TOO_LARGE` 信封，而不是 axum 的纯文本 413。
#[tokio::test]
async fn an_oversized_message_body_is_a_typed_bad_request() {
    let h = messages_harness().await;
    let router = h
        .router
        .clone()
        .layer(axum::extract::DefaultBodyLimit::max(64));
    let body = format!(r#"{{"conversation_id":"{}"}}"#, "c".repeat(128));
    let (status, answer) = send(
        &router,
        raw_body_request(0, Some("application/json"), &body, &h.gateway),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{answer}");
    assert_eq!(answer["reason"], "ADMIN_REQUEST_BODY_TOO_LARGE", "{answer}");
    assert!(h.fake.0.calls.lock().unwrap().is_empty());
}
