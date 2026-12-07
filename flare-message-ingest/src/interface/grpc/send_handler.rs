//! `MessageSendService` gRPC 实现：发送、批量发送、系统消息等。

use std::sync::Arc;
use std::time::Instant;

use crate::application::commands::SendMessageOutcome;
use crate::application::handlers::command::MessageIngestHandler;
use flare_im_core_contracts::app::normalize_app_id;
use flare_im_core_hooks::is_pre_send_rejection;
use flare_im_core_protocol_grpc::message::message_send_service_server::MessageSendService;
use flare_im_core_protocol_grpc::message::{
    BatchSendMessageRequest, BatchSendMessageResponse, FailedMessage, SendAckRequest,
    SendAckResponse, SendCustomDataRequest, SendCustomDataResponse, SendMessageRequest,
    SendMessageResponse, SendSystemMessageRequest, SendSystemMessageResponse,
};
use flare_im_core_protocol_grpc_types::common::{Message, MessageSource, MessageType};
use flare_im_core_service_kit::metrics::MessageOrchestratorMetrics;
use flare_im_core_service_kit::plugin_platform;
use flare_im_core_service_kit::trusted_integration::TrustedIntegrationPrincipals;
use flare_im_server_runtime::auth::{SignedActorType, SignedContextClaims, SignedContextVerifier};
use flare_im_server_runtime::error::grpc::IntoGrpc;
use flare_im_server_runtime::grpc::middleware::signed_context::verify_signed_context_metadata;
use flare_im_server_runtime::require_ctx_from_request;
use prost_types;
use tonic::{Request, Response, Status};
use tracing::instrument;

mod gateway_routes;

/// 上行发送 gRPC：`SendMessage` / `BatchSendMessage` / `SendSystemMessage` 等。
#[derive(Clone)]
pub struct MessageSendGrpcHandler {
    pub(super) message_ingest_handler: Arc<MessageIngestHandler>,
    metrics: Arc<MessageOrchestratorMetrics>,
    message_verifier: Option<SignedContextVerifier>,
    /// 部署信任的业务集成服务身份：可以发系统消息与通知。
    pub(super) trusted_integrations: TrustedIntegrationPrincipals,
}

impl MessageSendGrpcHandler {
    pub fn new(
        message_ingest_handler: Arc<MessageIngestHandler>,
        metrics: Arc<MessageOrchestratorMetrics>,
        message_verifier: Option<SignedContextVerifier>,
    ) -> Self {
        Self {
            message_ingest_handler,
            metrics,
            message_verifier,
            trusted_integrations: TrustedIntegrationPrincipals::default(),
        }
    }

    pub fn with_trusted_integrations(mut self, trusted: TrustedIntegrationPrincipals) -> Self {
        self.trusted_integrations = trusted;
        self
    }

    pub(super) fn verified_send_ctx<T>(
        &self,
        request: &Request<T>,
    ) -> Result<flare_im_server_runtime::context::Ctx, Status> {
        if let Some(ctx) = request
            .extensions()
            .get::<flare_im_server_runtime::context::Ctx>()
            && ctx
                .get_data::<flare_im_server_runtime::VerifiedContext>()
                .and_then(flare_im_server_runtime::VerifiedContext::claims)
                .is_some()
        {
            return Ok(ctx.clone());
        }
        let verifier = self
            .message_verifier
            .as_ref()
            .ok_or_else(|| Status::unavailable("message identity verifier not configured"))?;
        verify_signed_context_metadata(request.metadata(), verifier)
    }

    pub(crate) fn gateway_verifier(&self) -> SignedContextVerifier {
        self.message_verifier.clone().unwrap_or_else(|| {
            SignedContextVerifier::from_key_set(flare_im_server_runtime::auth::KeySet::empty())
        })
    }
}

/// The message envelope is untrusted data. Only a signed, source-bound actor
/// may send it; legacy message attributes never confer internal privileges.
pub(super) fn authorize_message(
    ctx: &flare_im_server_runtime::context::Ctx,
    message: &Message,
    system_only: bool,
    trusted: &TrustedIntegrationPrincipals,
) -> Result<(), Status> {
    use flare_im_server_runtime::grpc::middleware::signed_context::VerifiedContext;
    let claims = ctx
        .get_data::<VerifiedContext>()
        .and_then(|verified| verified.claims())
        .ok_or_else(|| Status::unauthenticated("signed message identity required"))?;
    authorize_message_claims(claims, message, system_only, trusted)
}

fn authorize_message_claims(
    claims: &SignedContextClaims,
    message: &Message,
    system_only: bool,
    trusted: &TrustedIntegrationPrincipals,
) -> Result<(), Status> {
    if claims.app_id != normalize_app_id(&claims.app_id) {
        return Err(Status::permission_denied("non-canonical app identity"));
    }
    // `app_id` 与 `x-app-id` 同样是应用声明：Storage Writer 曾按 `app_id` 选择落库应用，
    // 只拦 `x-app-id` 时客户端换个键就能把消息写进别的应用（W11-T）。
    for (key, expected) in [
        ("x-app-id", claims.app_id.as_str()),
        ("app_id", claims.app_id.as_str()),
        ("x-request-id", claims.request_id.as_str()),
    ] {
        if message
            .attributes
            .get(key)
            .is_some_and(|actual| actual != expected)
        {
            return Err(Status::permission_denied(
                "message identity attribute mismatch",
            ));
        }
    }
    // Plugin cards come from the platform only: Capability's card post context authorizes exactly
    // the card it was signed for and nothing else; nobody else may send a top-level plugin card.
    if plugin_platform::is_card_post_context(claims) {
        if system_only {
            return Err(Status::permission_denied("invalid platform plugin card"));
        }
        return plugin_platform::verify_card_post(claims, message)
            .map_err(|_| Status::permission_denied("invalid platform plugin card"));
    }
    // A wire Custom of the plugin card type renders as a card too, and case or white-space
    // variants of either type are refused with it.
    if plugin_platform::message_claims_plugin_card(message) {
        return Err(platform_only(
            "plugin cards are posted by the platform from the plugin's result",
        ));
    }
    // The card post namespace is the platform's: a sender occupying the client message id of a
    // card would make Ingest and Storage Writer deduplicate the real card into its message.
    if plugin_platform::is_reserved_client_msg_id(&message.client_msg_id) {
        return Err(platform_only(
            "client message ids starting with pcard- belong to platform plugin cards",
        ));
    }
    match claims.actor_type {
        SignedActorType::User if !system_only => {
            if message.sender_id != claims.actor_id
                || message.source != MessageSource::User as i32
                || matches!(
                    MessageType::try_from(message.message_type),
                    Ok(MessageType::System | MessageType::Notification)
                )
                || matches!(
                    message.attributes.get("message_type").map(String::as_str),
                    Some("system" | "notification")
                )
                || message
                    .attributes
                    .get("x-user-id")
                    .is_some_and(|actual| actual != &claims.actor_id)
            {
                return Err(Status::permission_denied(
                    "message sender does not match signed user",
                ));
            }
        }
        SignedActorType::Service
            if flare_im_core_service_kit::platform_send::is_platform_system_sender(claims) =>
        {
            let content_ok = matches!(&message.content,Some(flare_im_core_protocol_grpc_types::common::MessageContent{content:Some(flare_im_core_protocol_grpc_types::common::message_content::Content::System(content))})
                if content.event_kind.strip_prefix("platform.").is_some_and(|kind|!kind.is_empty()&&kind.len()<=64&&kind.bytes().all(|b|b.is_ascii_alphanumeric()||matches!(b,b'_'|b'-')))
                && !content.body.trim().is_empty()&&content.body.len()<=8192&&content.attributes.is_empty()&&content.payload.is_empty());
            if !system_only
                || message.source != MessageSource::System as i32
                || message.message_type != MessageType::System as i32
                || message.sender_id != claims.actor_id
                || !message.attributes.is_empty()
                || !content_ok
            {
                return Err(Status::permission_denied("invalid platform system message"));
            }
        }
        SignedActorType::Service if trusted.contains(&claims.actor_id) => {
            let expected_type = if system_only {
                MessageType::System
            } else {
                match MessageType::try_from(message.message_type) {
                    Ok(MessageType::System) => MessageType::System,
                    Ok(MessageType::Notification) => MessageType::Notification,
                    _ => {
                        return Err(Status::permission_denied(
                            "service may only send internal messages",
                        ));
                    }
                }
            };
            if message.source != MessageSource::System as i32
                || message.message_type != expected_type as i32
                || message.sender_id.trim().is_empty()
                || message.attributes.contains_key("x-user-id")
            {
                return Err(Status::permission_denied(
                    "invalid signed integration message",
                ));
            }
        }
        _ => {
            return Err(Status::permission_denied(
                "actor not permitted to send message",
            ));
        }
    }
    Ok(())
}

/// `PERMISSION_DENIED` with reason [`plugin_platform::PLUGIN_CARD_PLATFORM_ONLY`].
fn platform_only(details: &str) -> Status {
    Status::from(
        flare_im_server_runtime::error::ErrorBuilder::new(
            flare_im_server_runtime::error::ErrorCode::PermissionDenied,
            plugin_platform::PLUGIN_CARD_PLATFORM_ONLY,
        )
        .details(details)
        .build_error(),
    )
}

/// A card post is signed for the message's conversation; the request-level conversation may only
/// repeat it, so a card cannot be rerouted to another conversation.
fn request_conversation_matches(
    ctx: &flare_im_server_runtime::context::Ctx,
    request_conversation_id: &str,
    message: &Message,
) -> Result<(), Status> {
    use flare_im_server_runtime::grpc::middleware::signed_context::VerifiedContext;
    let card_post = ctx
        .get_data::<VerifiedContext>()
        .and_then(|verified| verified.claims())
        .is_some_and(plugin_platform::is_card_post_context);
    if card_post
        && !request_conversation_id.is_empty()
        && request_conversation_id != message.conversation_id
    {
        return Err(Status::permission_denied("invalid platform plugin card"));
    }
    Ok(())
}

/// 发送失败转成 gRPC `Status`，`details` 带结构化的 `ErrorDetail`。
///
/// PreSend 扩展明确拒绝（策略拒绝，见 [`is_pre_send_rejection`]）回 `FAILED_PRECONDITION`：它是
/// 发送方可预期的业务结果，不是下游故障。以前按错误码 `OPERATION_FAILED` 映射为 `UNKNOWN`，
/// signaling-route 把它当成故障记 ERROR。`ErrorDetail` 不变，网关与客户端看到的错误码、原因
/// 与说明都照旧；details 里 `google.rpc.Status` 的 code 随状态码一起换（不一致时 grpc-go 等
/// 客户端只给 Internal）。扩展不可用、超时等其余失败仍按错误码映射。
fn send_failure_status(err: flare_im_server_runtime::error::FlareError) -> Status {
    let policy_rejection = is_pre_send_rejection(&err);
    let status = Status::from(err);
    if !policy_rejection {
        return status;
    }
    flare_im_server_runtime::error::grpc::with_code(status, tonic::Code::FailedPrecondition)
}

/// `sync=true`（落库后才应答）不提供：消息经 WAL 与 JetStream 异步落库，成功应答的 `durability`
/// 说明已跨过的可靠性边界，要等落库的调用方等存储侧的持久化事件。显式以 `INVALID_ARGUMENT`
/// 拒绝，不悄悄当异步发送；批量发送里这一条进 `failures`。
fn sync_send_unsupported() -> flare_im_server_runtime::error::FlareError {
    flare_im_server_runtime::error::ErrorBuilder::new(
        flare_im_server_runtime::error::ErrorCode::InvalidParameter,
        "sync persisted send is not supported; send asynchronously and read durability from the response",
    )
    .build_error()
}

#[tonic::async_trait]
impl MessageSendService for MessageSendGrpcHandler {
    #[instrument(skip(self, request))]
    async fn send_message(
        &self,
        request: Request<SendMessageRequest>,
    ) -> Result<Response<SendMessageResponse>, Status> {
        let decode_start = Instant::now();
        let ctx = match self.verified_send_ctx(&request) {
            Ok(ctx) => ctx,
            Err(status) => {
                self.metrics.observe_send_stage(
                    "grpc_request_decode",
                    "error",
                    decode_start.elapsed(),
                );
                return Err(status);
            }
        };

        let req = request.into_inner();
        if req.sync {
            self.metrics
                .observe_send_stage("grpc_request_decode", "error", decode_start.elapsed());
            return Err(Status::from(sync_send_unsupported()));
        }
        let message = req.message.clone().ok_or_else(|| {
            self.metrics
                .observe_send_stage("grpc_request_decode", "error", decode_start.elapsed());
            Status::invalid_argument("message required")
        })?;
        authorize_message(&ctx, &message, false, &self.trusted_integrations)?;
        request_conversation_matches(&ctx, &req.conversation_id, &message)?;
        self.metrics
            .observe_send_stage("grpc_request_decode", "success", decode_start.elapsed());

        let cmd = crate::application::commands::SendMessageCommand {
            burn_enabled: false,
            burn_after_read_seconds: None,
            message,
            conversation_id: req.conversation_id.clone(),
        };

        match self
            .message_ingest_handler
            .handle_send_message(&ctx, cmd)
            .await
        {
            Ok(outcome) => {
                let response_start = Instant::now();
                let response = send_response_from_outcome(outcome);
                self.metrics.observe_send_stage(
                    "grpc_response_build",
                    "success",
                    response_start.elapsed(),
                );
                Ok(Response::new(response))
            }
            Err(err) => Err(send_failure_status(err)),
        }
    }

    #[instrument(skip(self, request))]
    async fn batch_send_message(
        &self,
        request: Request<BatchSendMessageRequest>,
    ) -> Result<Response<BatchSendMessageResponse>, Status> {
        let decode_start = Instant::now();
        let ctx = match self.verified_send_ctx(&request) {
            Ok(ctx) => ctx,
            Err(status) => {
                self.metrics.observe_send_stage(
                    "grpc_batch_request_decode",
                    "error",
                    decode_start.elapsed(),
                );
                return Err(status);
            }
        };
        let req = request.into_inner();
        if req.messages.len() > 100 {
            self.metrics.observe_send_stage(
                "grpc_batch_request_decode",
                "error",
                decode_start.elapsed(),
            );
            return Err(Status::invalid_argument(
                "batch send supports at most 100 messages",
            ));
        }

        // 构建批量发送命令；缺失 message 的请求显式进入 failures，不静默丢弃。
        let mut messages = Vec::with_capacity(req.messages.len());
        let mut failures = Vec::new();
        for m in req.messages {
            if m.sync {
                let error = sync_send_unsupported();
                failures.push(FailedMessage {
                    message_id: String::new(),
                    code: error.code().map(|code| code.as_u32() as i32).unwrap_or(1),
                    error_message: error.to_string(),
                });
                continue;
            }
            match m.message {
                Some(msg) => {
                    authorize_message(&ctx, &msg, false, &self.trusted_integrations)?;
                    request_conversation_matches(&ctx, &m.conversation_id, &msg)?;
                    messages.push(crate::application::commands::SendMessageCommand {
                        burn_enabled: false,
                        burn_after_read_seconds: None,
                        message: msg,
                        conversation_id: m.conversation_id,
                    })
                }
                None => failures.push(FailedMessage {
                    message_id: String::new(),
                    code: 400,
                    error_message: "message required".to_string(),
                }),
            }
        }
        self.metrics.observe_send_stage(
            "grpc_batch_request_decode",
            "success",
            decode_start.elapsed(),
        );

        // 调用 application 层的批量发送方法
        let results = self
            .message_ingest_handler
            .batch_send_message(&ctx, messages)
            .await
            .into_grpc()?;

        // 统计成功和失败数量，构建响应
        let mut successes = Vec::new();

        for result in results {
            match result {
                Ok(outcome) => successes.push(send_response_from_outcome(outcome)),
                Err(e) => failures.push(FailedMessage {
                    message_id: String::new(),
                    code: e.code().map(|code| code.as_u32() as i32).unwrap_or(1),
                    error_message: e.to_string(),
                }),
            }
        }

        let success_count = successes.len() as i32;
        let fail_count = failures.len() as i32;

        let response_start = Instant::now();
        let response = BatchSendMessageResponse {
            success_count,
            fail_count,
            successes,
            failures,
        };
        self.metrics.observe_send_stage(
            "grpc_batch_response_build",
            "success",
            response_start.elapsed(),
        );

        Ok(Response::new(response))
    }

    #[instrument(skip(self, request))]
    async fn send_system_message(
        &self,
        request: Request<SendSystemMessageRequest>,
    ) -> Result<Response<SendSystemMessageResponse>, Status> {
        let ctx = self.verified_send_ctx(&request)?;
        let req = request.into_inner();
        let message = req.message.unwrap_or_default();
        authorize_message(&ctx, &message, true, &self.trusted_integrations)?;

        let cmd = crate::application::commands::SendSystemMessageCommand {
            conversation_id: req.conversation_id,
            message,
            system_message_type: req.system_message_type,
        };

        match self
            .message_ingest_handler
            .send_system_message(&ctx, cmd)
            .await
        {
            Ok(message_id) => Ok(Response::new(SendSystemMessageResponse {
                success: true,
                message_id,
            })),
            Err(err) => {
                // 使用 IntoGrpc trait 将 FlareError 转换为包含 ErrorDetail 的 Status
                Err(Status::from(err))
            }
        }
    }

    #[instrument(skip(self, request))]
    async fn send_ack(
        &self,
        request: Request<SendAckRequest>,
    ) -> Result<Response<SendAckResponse>, Status> {
        let ctx = require_ctx_from_request(&request)?;
        let req = request.into_inner();

        // 从 Ack 中提取 ack_id (作为 message_id 使用)
        let ack = req
            .ack
            .ok_or_else(|| Status::invalid_argument("ack required"))?;
        let message_id = ack.ack_id.clone().unwrap_or_default();

        // 调用 application 层的 ACK 方法
        self.message_ingest_handler
            .send_ack(&ctx, &message_id)
            .await
            .into_grpc()?;

        Ok(Response::new(SendAckResponse {
            routed_endpoint: String::new(), // 可选字段，用于监控/调试
        }))
    }

    #[instrument(skip(self, request))]
    async fn send_custom_data(
        &self,
        request: Request<SendCustomDataRequest>,
    ) -> Result<Response<SendCustomDataResponse>, Status> {
        let ctx = require_ctx_from_request(&request)?;
        let req = request.into_inner();

        // 从 CustomData 中提取数据
        let custom_data = req
            .data
            .ok_or_else(|| Status::invalid_argument("data required"))?;

        // 调用 application 层的自定义数据发送方法
        self.message_ingest_handler
            .send_custom_data(&ctx, custom_data.payload)
            .await
            .into_grpc()?;

        Ok(Response::new(SendCustomDataResponse {
            response_data: vec![], // 可选：下游返回的扩展载荷
            routed_endpoint: String::new(),
        }))
    }
}

fn send_response_from_outcome(outcome: SendMessageOutcome) -> SendMessageResponse {
    let now = chrono::Utc::now();
    SendMessageResponse {
        success: true,
        server_msg_id: outcome.message_id,
        conversation_seq: outcome.conversation_seq,
        sent_at: Some(prost_types::Timestamp {
            seconds: now.timestamp(),
            nanos: now.timestamp_subsec_nanos() as i32,
        }),
        timeline: Some(flare_im_core_protocol_grpc_types::common::MessageTimeline {
            created_at: now.timestamp_millis(),
            persisted_at: None,
            delivered_at: None,
            read_at: None,
        }),
        durability: outcome.durability.code(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::aggregate::SendAckDurability;

    /// 测试部署信任的业务集成服务身份。
    const INTEGRATION: &str = "business-integration";

    fn authorize_message(
        ctx: &flare_im_server_runtime::context::Ctx,
        message: &Message,
        system_only: bool,
    ) -> Result<(), Status> {
        super::authorize_message(
            ctx,
            message,
            system_only,
            &TrustedIntegrationPrincipals::parse(INTEGRATION),
        )
    }

    fn authorize_message_claims(
        claims: &SignedContextClaims,
        message: &Message,
        system_only: bool,
    ) -> Result<(), Status> {
        super::authorize_message_claims(
            claims,
            message,
            system_only,
            &TrustedIntegrationPrincipals::parse(INTEGRATION),
        )
    }

    /// PreSend 扩展的策略拒绝回 `FAILED_PRECONDITION`，`ErrorDetail`（网关据此给客户端的错误码、
    /// 原因与说明）不变；扩展不可用仍是 `UNAVAILABLE`，其余未标记的 `OPERATION_FAILED` 仍是
    /// `UNKNOWN`。
    /// The code `grpc-status-details-bin` (a `google.rpc.Status`) carries: grpc-go and grpc-java
    /// clients refuse a status whose details disagree with it.
    fn details_code(status: &Status) -> i32 {
        #[derive(Clone, PartialEq, prost::Message)]
        struct RpcStatusCode {
            #[prost(int32, tag = "1")]
            code: i32,
        }
        <RpcStatusCode as prost::Message>::decode(status.details())
            .expect("google.rpc.Status details")
            .code
    }

    #[test]
    fn pre_send_policy_rejection_is_failed_precondition_with_the_same_error_detail() {
        use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode};

        let rejection = flare_im_core_hooks::pre_send_rejection(
            ErrorBuilder::new(ErrorCode::OperationFailed, "pre-send hook rejected")
                .details("allow=false"),
        );
        let status = send_failure_status(rejection);
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            details_code(&status),
            tonic::Code::FailedPrecondition as i32
        );
        let detail =
            flare_im_server_runtime::error::grpc::decode_error_detail(&status).expect("detail");
        assert_eq!(detail.code, ErrorCode::OperationFailed.as_u32() as i32);
        assert_eq!(detail.reason, "pre-send hook rejected");
        assert_eq!(detail.message, "allow=false");

        let unmarked =
            ErrorBuilder::new(ErrorCode::OperationFailed, "extension failed").build_error();
        let unmarked = send_failure_status(unmarked);
        assert_eq!(unmarked.code(), tonic::Code::Unknown);
        assert_eq!(details_code(&unmarked), tonic::Code::Unknown as i32);

        let unavailable = ErrorBuilder::new(ErrorCode::ServiceUnavailable, "pre-send hook failed")
            .details("transport error")
            .build_error();
        assert_eq!(
            send_failure_status(unavailable).code(),
            tonic::Code::Unavailable
        );
    }

    /// `sync=true` 显式以 `INVALID_ARGUMENT` 拒绝，details 与状态码一致，网关回 400。
    #[test]
    fn sync_send_is_refused_as_an_invalid_argument() {
        let status = Status::from(sync_send_unsupported());
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(details_code(&status), tonic::Code::InvalidArgument as i32);
        let detail =
            flare_im_server_runtime::error::grpc::decode_error_detail(&status).expect("detail");
        assert_eq!(
            detail.code,
            flare_im_server_runtime::error::ErrorCode::InvalidParameter.as_u32() as i32
        );
        assert!(
            detail
                .reason
                .starts_with("sync persisted send is not supported")
        );
    }

    /// 必需的 PreSend Hook 超时，不论先到的是 Hook 自身的超时还是总时限，经本服务的
    /// 错误转换都回 `UNAVAILABLE`：网关据此回可重试的 503 `SERVICE_UNAVAILABLE`，与 Hook 不可达相同。
    /// 以前分别是 `DEADLINE_EXCEEDED` 与 `UNKNOWN`，网关都回 500 `MESSAGE_SEND_FAILED`。
    #[tokio::test]
    async fn required_pre_send_hook_timeouts_answer_unavailable() {
        use flare_im_core_contracts::Ctx;
        use flare_im_core_hooks::hooks::{
            HookDispatcher, HookMetadata, HookRegistry, HookSelector, MessageDraft,
            PreSendDecision, PreSendHook,
        };
        use flare_im_core_message_pipeline::HookExecutionService;
        use flare_im_core_message_pipeline::{ExtensionOrchestrator, ExtensionRouting};
        use std::time::Duration;

        struct HangingPreSend;

        #[async_trait::async_trait]
        impl PreSendHook for HangingPreSend {
            async fn handle(&self, _ctx: &Ctx, _draft: &mut MessageDraft) -> PreSendDecision {
                std::future::pending().await
            }
        }

        let cases = [
            (
                "hook timeout first",
                Duration::from_millis(5),
                Duration::from_secs(60),
            ),
            (
                "budget first",
                Duration::from_secs(60),
                Duration::from_millis(5),
            ),
        ];
        for (case, hook_timeout, budget) in cases {
            let registry = HookRegistry::new();
            registry.register_pre_send(
                HookMetadata::default()
                    .with_name("hanging-policy")
                    .with_require_success(true)
                    .with_timeout(hook_timeout),
                HookSelector::default(),
                Arc::new(HangingPreSend),
            );
            let orchestrator = ExtensionOrchestrator::new(
                Arc::new(HookExecutionService::new(
                    Arc::new(HookDispatcher::new(registry).with_budget(budget)),
                    None,
                )),
                ExtensionRouting::default(),
            );
            let ctx: Ctx = Arc::new(
                flare_im_server_runtime::context::Context::with_request_id("req")
                    .with_app_id("app-a"),
            );
            let error = match tokio::time::timeout(
                Duration::from_secs(10),
                orchestrator.execute_pre_send(&ctx, Message::default(), true),
            )
            .await
            .unwrap_or_else(|_| panic!("{case}: a pre-send timeout fires"))
            {
                Ok(_) => panic!("{case}: a hanging required hook let the message through"),
                Err(error) => error,
            };
            let status = send_failure_status(error);
            assert_eq!(
                status.code(),
                tonic::Code::Unavailable,
                "{case}: {status:?}"
            );
        }
    }

    fn claims(actor_type: SignedActorType, actor_id: &str) -> SignedContextClaims {
        SignedContextClaims {
            sub: actor_id.into(),
            iss: "flare".into(),
            aud: "internal".into(),
            token_use: "internal_context".into(),
            iat: 1,
            exp: 2,
            jti: "test".into(),
            actor_type,
            actor_id: actor_id.into(),
            app_id: "app-a".into(),
            roles: Vec::new(),
            credential_id: None,
            request_id: "req-1".into(),
            tenant_id: None,
            tenant_scope: None,
            permission: None,
            additional_staff_permissions: Vec::new(),
            perm_version: None,
            trace_id: None,
            session_id: None,
            device_id: None,
            reason: None,
            kid: flare_im_server_runtime::auth::LEGACY_KID.to_owned(),
        }
    }

    fn message(sender: &str, source: MessageSource, kind: MessageType) -> Message {
        Message {
            sender_id: sender.into(),
            source: source as i32,
            message_type: kind as i32,
            ..Default::default()
        }
    }

    #[test]
    fn user_sender_and_internal_source_cannot_be_spoofed() {
        let user = claims(SignedActorType::User, "alice");
        assert!(
            authorize_message_claims(
                &user,
                &message("alice", MessageSource::User, MessageType::Text),
                false
            )
            .is_ok()
        );
        assert_eq!(
            authorize_message_claims(
                &user,
                &message("bob", MessageSource::User, MessageType::Text),
                false
            )
            .unwrap_err()
            .code(),
            tonic::Code::PermissionDenied
        );
        assert_eq!(
            authorize_message_claims(
                &user,
                &message("alice", MessageSource::System, MessageType::Notification),
                false
            )
            .unwrap_err()
            .code(),
            tonic::Code::PermissionDenied
        );
        assert!(
            authorize_message_claims(
                &user,
                &message("alice", MessageSource::User, MessageType::Notification),
                false,
            )
            .is_err()
        );
        assert_eq!(
            authorize_message_claims(
                &user,
                &message("alice", MessageSource::User, MessageType::Text),
                true
            )
            .unwrap_err()
            .code(),
            tonic::Code::PermissionDenied
        );
    }

    #[test]
    fn only_a_trusted_integration_identity_can_send_internal_message() {
        let bridge = claims(SignedActorType::Service, INTEGRATION);
        assert!(
            authorize_message_claims(
                &bridge,
                &message("alice", MessageSource::System, MessageType::Notification),
                false
            )
            .is_ok()
        );
        assert!(
            authorize_message_claims(
                &bridge,
                &message("alice", MessageSource::System, MessageType::System),
                true
            )
            .is_ok()
        );
        assert!(
            authorize_message_claims(
                &claims(SignedActorType::Service, "other"),
                &message("alice", MessageSource::System, MessageType::System),
                true
            )
            .is_err()
        );
        assert!(
            authorize_message_claims(
                &bridge,
                &message("alice", MessageSource::System, MessageType::Text),
                false
            )
            .is_err()
        );
        assert!(
            authorize_message_claims(
                &bridge,
                &message("alice", MessageSource::User, MessageType::System),
                true
            )
            .is_err()
        );
        assert!(
            authorize_message_claims(
                &bridge,
                &message("alice", MessageSource::System, MessageType::Notification),
                true
            )
            .is_err()
        );
    }

    #[test]
    fn platform_system_send_requires_api_gateway_key_scope_credential_and_fixed_envelope() {
        use flare_im_core_service_kit::platform_send::SYSTEM_MESSAGE_SCOPE;
        let mut caller = claims(SignedActorType::Service, "sa-platform");
        caller.kid = flare_im_core_service_kit::platform_send::PLATFORM_API_KID.into();
        caller.roles = vec![SYSTEM_MESSAGE_SCOPE.into()];
        caller.credential_id = Some("AAAAAAAAAAAA".into());
        let mut msg = message("sa-platform", MessageSource::System, MessageType::System);
        msg.attributes.clear();
        msg.content = Some(flare_im_core_protocol_grpc_types::common::MessageContent {
            content: Some(
                flare_im_core_protocol_grpc_types::common::message_content::Content::System(
                    flare_im_core_protocol_grpc_types::common::SystemContent {
                        event_kind: "platform.maintenance".into(),
                        body: "Notice".into(),
                        ..Default::default()
                    },
                ),
            ),
        });
        assert!(authorize_message_claims(&caller, &msg, true).is_ok());
        assert!(authorize_message_claims(&caller, &msg, false).is_err());
        for key in ["legacy", "hook", "bridge", "gateway"] {
            let mut c = caller.clone();
            c.kid = key.into();
            assert!(authorize_message_claims(&c, &msg, true).is_err());
        }
        let mut c = caller.clone();
        c.roles = vec!["platform.users.read".into()];
        assert!(authorize_message_claims(&c, &msg, true).is_err());
        c = caller.clone();
        c.credential_id = None;
        assert!(authorize_message_claims(&c, &msg, true).is_err());
        let mut forged = msg.clone();
        forged.sender_id = "end-user".into();
        assert!(authorize_message_claims(&caller, &forged, true).is_err());
        if let Some(flare_im_core_protocol_grpc_types::common::MessageContent {
            content:
                Some(flare_im_core_protocol_grpc_types::common::message_content::Content::System(s)),
        }) = &mut forged.content
        {
            s.event_kind = "im.group.member_muted".into();
        }
        forged.sender_id = caller.actor_id.clone();
        assert!(authorize_message_claims(&caller, &forged, true).is_err());
    }

    fn plugin_card_message(sender: &str) -> Message {
        let mut msg = message(sender, MessageSource::User, MessageType::AppCard);
        msg.conversation_id = "2-group-a".into();
        msg.client_msg_id = "pcard-1".into();
        msg.content = Some(flare_im_core_protocol_grpc_types::common::MessageContent {
            content: Some(
                flare_im_core_protocol_grpc_types::common::message_content::Content::AppCard(
                    flare_im_core_protocol_grpc_types::common::AppCardContent {
                        app_id: "example.poll".into(),
                        card_type: plugin_platform::PLUGIN_CARD_TYPE.into(),
                        payload_schema: plugin_platform::PLUGIN_CARD_PAYLOAD_SCHEMA.into(),
                        payload: br#"{"pluginId":"example.poll"}"#.to_vec(),
                        ..Default::default()
                    },
                ),
            ),
        });
        msg
    }

    /// Capability's card post context for exactly `msg`.
    fn card_poster(msg: &Message) -> SignedContextClaims {
        let mut caller = claims(SignedActorType::User, &msg.sender_id);
        caller.kid = plugin_platform::CARD_POST_KID.into();
        caller.roles = vec![plugin_platform::CARD_POST_ROLE.into()];
        caller.request_id = plugin_platform::card_post_request_id(&caller.app_id, msg).unwrap();
        caller
    }

    #[test]
    fn a_user_cannot_send_a_top_level_plugin_card() {
        let user = claims(SignedActorType::User, "alice");
        let status = authorize_message_claims(&user, &plugin_card_message("alice"), false)
            .expect_err("a user-assembled plugin card must not pass");
        assert_eq!(status.code(), tonic::Code::PermissionDenied);
        let detail =
            flare_im_server_runtime::error::grpc::decode_error_detail(&status).expect("detail");
        assert_eq!(detail.reason, plugin_platform::PLUGIN_CARD_PLATFORM_ONLY);
        // Neither may the bridge, as a notification.
        let bridge = claims(SignedActorType::Service, INTEGRATION);
        let mut notice = plugin_card_message("alice");
        notice.source = MessageSource::System as i32;
        notice.message_type = MessageType::Notification as i32;
        assert!(authorize_message_claims(&bridge, &notice, false).is_err());
        // Forwarding a card puts it among the items: not a top-level card.
        let mut forward = message("alice", MessageSource::User, MessageType::Forward);
        forward.content = Some(flare_im_core_protocol_grpc_types::common::MessageContent {
            content: Some(
                flare_im_core_protocol_grpc_types::common::message_content::Content::Forward(
                    flare_im_core_protocol_grpc_types::common::ForwardContent {
                        items: vec![flare_im_core_protocol_grpc_types::common::ForwardItem {
                            content: plugin_card_message("bob").content,
                            ..Default::default()
                        }],
                        ..Default::default()
                    },
                ),
            ),
        });
        assert!(authorize_message_claims(&user, &forward, false).is_ok());
    }

    /// The core SDK renders a wire Custom of the plugin card type as a card, so a user
    /// sending one is refused like an APP_CARD, and so are case and white-space variants.
    #[test]
    fn a_user_cannot_send_a_custom_or_variant_plugin_card() {
        let user = claims(SignedActorType::User, "alice");
        let custom = |kind: &str| {
            let mut msg = message("alice", MessageSource::User, MessageType::Custom);
            msg.client_msg_id = "cm-1".into();
            msg.content = Some(flare_im_core_protocol_grpc_types::common::MessageContent {
                content: Some(
                    flare_im_core_protocol_grpc_types::common::message_content::Content::Custom(
                        flare_im_core_protocol_grpc_types::common::CustomContent {
                            r#type: kind.into(),
                            payload: br#"{"pluginId":"example.poll","contributionId":"x"}"#
                                .to_vec(),
                            ..Default::default()
                        },
                    ),
                ),
            });
            msg
        };
        for kind in [
            plugin_platform::PLUGIN_CARD_TYPE,
            "FLARE.PLUGIN.MESSAGE.V1",
            " flare.plugin.message.v1 ",
        ] {
            let status = authorize_message_claims(&user, &custom(kind), false)
                .expect_err("a forged custom plugin card must not pass");
            assert_eq!(status.code(), tonic::Code::PermissionDenied, "{kind:?}");
            let detail =
                flare_im_server_runtime::error::grpc::decode_error_detail(&status).expect("detail");
            assert_eq!(detail.reason, plugin_platform::PLUGIN_CARD_PLATFORM_ONLY);
            let mut app_card = plugin_card_message("alice");
            app_card.client_msg_id = "cm-1".into();
            if let Some(flare_im_core_protocol_grpc_types::common::MessageContent {
                content:
                    Some(flare_im_core_protocol_grpc_types::common::message_content::Content::AppCard(
                        card,
                    )),
            }) = app_card.content.as_mut()
            {
                card.card_type = kind.into();
            }
            assert!(
                authorize_message_claims(&user, &app_card, false).is_err(),
                "{kind:?}"
            );
        }
        // Ordinary custom messages are untouched.
        assert!(authorize_message_claims(&user, &custom("example_card"), false).is_ok());
    }

    /// Nobody but the platform may use the card post client id namespace, so a creator
    /// cannot occupy the id of a card before the platform posts it.
    #[test]
    fn the_card_client_id_namespace_is_the_platforms() {
        let user = claims(SignedActorType::User, "alice");
        for id in ["pcard-0123456789abcdef", "PCARD-x", " pcard-1"] {
            let mut text = message("alice", MessageSource::User, MessageType::Text);
            text.client_msg_id = id.into();
            let status = authorize_message_claims(&user, &text, false)
                .expect_err("a reserved client id must not pass");
            assert_eq!(status.code(), tonic::Code::PermissionDenied, "{id:?}");
        }
        let mut text = message("alice", MessageSource::User, MessageType::Text);
        text.client_msg_id = "cm-pcard-1".into();
        assert!(authorize_message_claims(&user, &text, false).is_ok());
    }

    /// A card post's request-level conversation can only repeat the signed one.
    #[test]
    fn a_card_post_request_names_only_its_signed_conversation() {
        use flare_im_server_runtime::grpc::middleware::signed_context::verify_signed_context_metadata;
        let key = ed25519_dalek::SigningKey::from_bytes(&[61; 32]);
        let signer = flare_im_server_runtime::SignedContextSigner::from_private_key(
            &ed25519_dalek::pkcs8::EncodePrivateKey::to_pkcs8_pem(&key, Default::default())
                .unwrap(),
        )
        .unwrap()
        .with_kid(plugin_platform::CARD_POST_KID)
        .unwrap();
        let mut keys = flare_im_server_runtime::auth::KeySet::empty();
        keys.insert(
            plugin_platform::CARD_POST_KID,
            &ed25519_dalek::pkcs8::EncodePublicKey::to_public_key_pem(
                &key.verifying_key(),
                Default::default(),
            )
            .unwrap(),
        )
        .unwrap();
        let verifier = SignedContextVerifier::from_key_set(keys);
        let msg = plugin_card_message("alice");
        let token = signer
            .sign(
                &flare_im_server_runtime::SignedContextIdentity::new(
                    SignedActorType::User,
                    "alice",
                    "app-a",
                    plugin_platform::card_post_request_id("app-a", &msg).unwrap(),
                )
                .with_roles(vec![plugin_platform::CARD_POST_ROLE.into()]),
            )
            .unwrap();
        let mut request = tonic::Request::new(());
        request
            .metadata_mut()
            .insert("x-flare-ctx", token.parse().unwrap());
        let ctx = verify_signed_context_metadata(request.metadata(), &verifier).unwrap();
        assert!(authorize_message(&ctx, &msg, false).is_ok());
        assert!(request_conversation_matches(&ctx, "", &msg).is_ok());
        assert!(request_conversation_matches(&ctx, &msg.conversation_id, &msg).is_ok());
        assert!(request_conversation_matches(&ctx, "2-group-b", &msg).is_err());
    }

    /// The verifier the service is wired with reads the component key set over the Cell key: a
    /// card post Capability signs with `kid=capability` verifies and passes, a token naming a kid
    /// the set does not hold is refused. With only the Cell key (what the service loaded before)
    /// every card post fails verification.
    #[test]
    fn the_wired_verifier_admits_capability_card_posts_from_the_key_set() {
        use ed25519_dalek::pkcs8::{EncodePrivateKey, EncodePublicKey};
        use flare_im_server_runtime::grpc::middleware::signed_context::verify_signed_context_metadata;
        let pem = |seed: u8| {
            let key = ed25519_dalek::SigningKey::from_bytes(&[seed; 32]);
            (
                key.to_pkcs8_pem(Default::default()).unwrap().to_string(),
                key.verifying_key()
                    .to_public_key_pem(Default::default())
                    .unwrap(),
            )
        };
        let (cell_private, cell_public) = pem(71);
        let (capability_private, capability_public) = pem(72);
        let (rogue_private, _) = pem(73);
        let msg = plugin_card_message("alice");
        let post = flare_im_server_runtime::SignedContextIdentity::new(
            SignedActorType::User,
            "alice",
            "app-a",
            plugin_platform::card_post_request_id("app-a", &msg).unwrap(),
        )
        .with_roles(vec![plugin_platform::CARD_POST_ROLE.into()]);
        let signed = |private: &str, kid: Option<&str>| {
            let signer =
                flare_im_server_runtime::SignedContextSigner::from_private_key(private).unwrap();
            let signer = match kid {
                Some(kid) => signer.with_kid(kid).unwrap(),
                None => signer,
            };
            let mut request = tonic::Request::new(());
            request
                .metadata_mut()
                .insert("x-flare-ctx", signer.sign(&post).unwrap().parse().unwrap());
            request
        };
        let key_set =
            serde_json::json!({ plugin_platform::CARD_POST_KID: capability_public }).to_string();
        let verifier = crate::bootstrap::wire::send_verifier(Some(&key_set), Some(&cell_public))
            .unwrap()
            .expect("configured");

        let card_post = signed(&capability_private, Some(plugin_platform::CARD_POST_KID));
        let ctx = verify_signed_context_metadata(card_post.metadata(), &verifier).unwrap();
        assert!(authorize_message(&ctx, &msg, false).is_ok());
        // Cell-signed contexts keep verifying through the layered legacy key.
        let cell = signed(&cell_private, None);
        assert!(verify_signed_context_metadata(cell.metadata(), &verifier).is_ok());
        // A kid the set does not hold, and the card post kid signed by another key.
        let rogue = signed(&rogue_private, Some("rogue"));
        assert!(verify_signed_context_metadata(rogue.metadata(), &verifier).is_err());
        let forged = signed(&rogue_private, Some(plugin_platform::CARD_POST_KID));
        assert!(verify_signed_context_metadata(forged.metadata(), &verifier).is_err());

        // The Cell key alone never resolves the capability kid.
        let single = crate::bootstrap::wire::send_verifier(None, Some(&cell_public))
            .unwrap()
            .expect("configured");
        assert!(verify_signed_context_metadata(card_post.metadata(), &single).is_err());
        // Neither source: no verifier, the send RPCs fail closed.
        assert!(
            crate::bootstrap::wire::send_verifier(None, None)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn capability_posts_exactly_the_card_it_signed_and_nothing_else() {
        let msg = plugin_card_message("alice");
        let poster = card_poster(&msg);
        assert!(authorize_message_claims(&poster, &msg, false).is_ok());
        // Not as a system message.
        assert!(authorize_message_claims(&poster, &msg, true).is_err());
        // Another sender or conversation than the post was signed for.
        let mut other = msg.clone();
        other.sender_id = "bob".into();
        assert!(authorize_message_claims(&poster, &other, false).is_err());
        let mut other = msg.clone();
        other.conversation_id = "2-group-b".into();
        assert!(authorize_message_claims(&poster, &other, false).is_err());
        // Any other content under the card post key, even a well-formed text by the same user.
        let text = message("alice", MessageSource::User, MessageType::Text);
        let mut text_poster = poster.clone();
        text_poster.request_id = "req-1".into();
        assert!(authorize_message_claims(&poster, &text, false).is_err());
        assert!(authorize_message_claims(&text_poster, &text, false).is_err());
        // The card post role under another key is a plain user context: no plugin card.
        let mut legacy = poster.clone();
        legacy.kid = flare_im_server_runtime::auth::LEGACY_KID.into();
        assert!(authorize_message_claims(&legacy, &msg, false).is_err());
        // The card post key without the role.
        let mut roleless = poster;
        roleless.roles.clear();
        assert!(authorize_message_claims(&roleless, &msg, false).is_err());
    }

    #[test]
    fn cross_app_and_user_attributes_are_not_authority() {
        let user = claims(SignedActorType::User, "alice");
        let mut msg = message("alice", MessageSource::User, MessageType::Text);
        msg.attributes.insert("x-app-id".into(), "app-b".into());
        assert!(authorize_message_claims(&user, &msg, false).is_err());
        msg.attributes.clear();
        msg.attributes.insert("x-user-id".into(), "bob".into());
        assert!(authorize_message_claims(&user, &msg, false).is_err());
    }

    /// Storage Writer 曾优先取消息 attributes 里的 `app_id` 作落库应用：这里只拦
    /// `x-app-id` 时，客户端只放 `app_id` 就能把消息写进别的应用（W11-T）。
    #[test]
    fn app_attribute_of_another_app_is_rejected_for_every_sender() {
        for (sender, source, kind, system_only, actor_type, actor_id) in [
            (
                "alice",
                MessageSource::User,
                MessageType::Text,
                false,
                SignedActorType::User,
                "alice",
            ),
            (
                "alice",
                MessageSource::System,
                MessageType::System,
                true,
                SignedActorType::Service,
                INTEGRATION,
            ),
        ] {
            let caller = claims(actor_type, actor_id);
            for key in ["app_id", "x-app-id"] {
                let mut msg = message(sender, source, kind);
                msg.attributes.insert(key.into(), "app-b".into());
                let status = authorize_message_claims(&caller, &msg, system_only)
                    .expect_err("a foreign app attribute must not pass");
                assert_eq!(status.code(), tonic::Code::PermissionDenied, "{key}");

                // 与签名应用相同的声明照旧放行（含显式应用 0 的私有化部署）。
                msg.attributes.insert(key.into(), "app-a".into());
                assert!(
                    authorize_message_claims(&caller, &msg, system_only).is_ok(),
                    "{key}"
                );
            }
        }

        let mut app_zero = claims(SignedActorType::User, "alice");
        app_zero.app_id = "0".into();
        let mut msg = message("alice", MessageSource::User, MessageType::Text);
        msg.attributes.insert("app_id".into(), "0".into());
        assert!(authorize_message_claims(&app_zero, &msg, false).is_ok());
        msg.attributes.insert("app_id".into(), "app-a".into());
        assert!(authorize_message_claims(&app_zero, &msg, false).is_err());
    }

    #[test]
    fn send_response_preserves_ack_durability() {
        let response = send_response_from_outcome(SendMessageOutcome {
            message_id: "server-1".to_string(),
            conversation_seq: 42,
            durability: SendAckDurability::BrokerAccepted,
        });

        assert!(response.success);
        assert_eq!(response.server_msg_id, "server-1");
        assert_eq!(response.conversation_seq, 42);
        assert_eq!(
            response.durability,
            SendAckDurability::BrokerAccepted.code()
        );
    }
}
