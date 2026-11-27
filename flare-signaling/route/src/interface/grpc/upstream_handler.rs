//! RouterUpstreamService gRPC Handler
//!
//! 处理上行请求（Message/Event/Ack/Data）

use std::sync::Arc;
use tonic::{Request, Response, Status};

use flare_grpc_proto::signaling::router::{
    RouteAckRequest, RouteAckResponse, RouteDataRequest, RouteDataResponse, RouteEventRequest,
    RouteEventResponse, RouteMessageRequest, RouteMessageResponse, RouteMetadata,
    router_upstream_service_server::RouterUpstreamService,
};
use flare_im_server_runtime::VerifiedContext;
use flare_im_server_runtime::error::grpc::IntoGrpc;
use flare_im_server_runtime::flare_err;
use flare_im_server_runtime::grpc::middleware::signed_context::verify_signed_context_metadata;
use flare_im_server_runtime::require_ctx_from_request;
use flare_im_server_runtime::{SignedActorType, SignedContextVerifier};
use flare_proto::common::MessageSource;

use crate::application::handlers::{
    AckRoutingHandler, DataRoutingHandler, EventRoutingHandler, MessageRoutingHandler,
};

/// RouterUpstreamService Handler
pub struct RouterUpstreamHandler {
    message_handler: Arc<MessageRoutingHandler>,
    event_handler: Arc<EventRoutingHandler>,
    ack_handler: Arc<AckRoutingHandler>,
    data_handler: Arc<DataRoutingHandler>,
    message_verifier: SignedContextVerifier,
}

impl RouterUpstreamHandler {
    /// 创建新的 Handler 实例
    pub fn new(
        message_handler: Arc<MessageRoutingHandler>,
        event_handler: Arc<EventRoutingHandler>,
        ack_handler: Arc<AckRoutingHandler>,
        data_handler: Arc<DataRoutingHandler>,
        message_verifier: SignedContextVerifier,
    ) -> Self {
        Self {
            message_handler,
            event_handler,
            ack_handler,
            data_handler,
            message_verifier,
        }
    }
}

#[tonic::async_trait]
impl RouterUpstreamService for RouterUpstreamHandler {
    /// 路由消息
    async fn route_message(
        &self,
        request: Request<RouteMessageRequest>,
    ) -> Result<Response<RouteMessageResponse>, Status> {
        let ctx = verify_signed_context_metadata(request.metadata(), &self.message_verifier)?;
        let claims = ctx
            .get_data::<VerifiedContext>()
            .and_then(VerifiedContext::claims)
            .ok_or_else(|| Status::unauthenticated("verified message context required"))?;

        // Never use the legacy ContextLayer metadata as message identity.
        let req = request.into_inner();
        let svid = req.svid;
        let message = req.message.ok_or_else(|| {
            flare_err!(
                flare_im_server_runtime::error::ErrorCode::InvalidParameter,
                "Message is required"
            )
        })?;
        if claims.actor_type != SignedActorType::User
            || message.sender_id != claims.actor_id
            || message.source != MessageSource::User as i32
        {
            return Err(Status::permission_denied(
                "message sender does not match signed context",
            ));
        }
        let load_balance_strategy = req.options.unwrap_or_default().load_balance_strategy;

        let result = self
            .message_handler
            .route_message(&ctx, &svid, message, load_balance_strategy)
            .await
            .into_grpc()?;

        // 4. 构建响应
        let response = RouteMessageResponse {
            response_data: result.response_data,
            routed_endpoint: result.routed_endpoint,
            metadata: Some(route_metadata(result.metadata)),
        };

        Ok(Response::new(response))
    }

    /// 路由事件
    ///
    /// 网关为已认证连接签 `x-flare-ctx`，操作者只取自签名（必须是 User），验签后的上下文
    /// （连同原令牌）转发给 Orchestrator，由它的消息操作授权按签名身份判断；没有令牌的调用一律拒绝。
    async fn route_event(
        &self,
        request: Request<RouteEventRequest>,
    ) -> Result<Response<RouteEventResponse>, Status> {
        // 1. 提取上下文
        let ctx = verify_signed_context_metadata(request.metadata(), &self.message_verifier)?;
        let user = ctx
            .get_data::<VerifiedContext>()
            .and_then(VerifiedContext::claims)
            .is_some_and(|claims| claims.actor_type == SignedActorType::User);
        if !user {
            return Err(Status::permission_denied(
                "event context must be a signed user",
            ));
        }

        // 2. 解析请求
        let req = request.into_inner();
        let svid = req.svid;
        let event = req.event.ok_or_else(|| {
            flare_err!(
                flare_im_server_runtime::error::ErrorCode::InvalidParameter,
                "Event is required"
            )
        })?;
        let load_balance_strategy = req.options.unwrap_or_default().load_balance_strategy;

        let result = self
            .event_handler
            .route_event(&ctx, &svid, event, load_balance_strategy)
            .await
            .into_grpc()?;

        // 4. 构建响应
        let response = RouteEventResponse {
            response_data: result.response_data,
            routed_endpoint: result.routed_endpoint,
            metadata: Some(route_metadata(result.metadata)),
        };

        Ok(Response::new(response))
    }

    /// 路由 ACK
    async fn route_ack(
        &self,
        request: Request<RouteAckRequest>,
    ) -> Result<Response<RouteAckResponse>, Status> {
        // 1. 提取上下文
        let ctx = require_ctx_from_request(&request)?;

        // 2. 解析请求
        let req = request.into_inner();
        let svid = req.svid;
        let ack = req.ack.ok_or_else(|| {
            flare_err!(
                flare_im_server_runtime::error::ErrorCode::InvalidParameter,
                "Ack is required"
            )
        })?;
        let load_balance_strategy = req.options.unwrap_or_default().load_balance_strategy;

        let result = self
            .ack_handler
            .route_ack(&ctx, &svid, ack.into(), load_balance_strategy)
            .await
            .into_grpc()?;

        // 4. 构建响应
        let response = RouteAckResponse {
            routed_endpoint: result.routed_endpoint,
            metadata: Some(route_metadata(result.metadata)),
        };

        Ok(Response::new(response))
    }

    /// 路由数据
    async fn route_data(
        &self,
        request: Request<RouteDataRequest>,
    ) -> Result<Response<RouteDataResponse>, Status> {
        // 1. 提取上下文
        let ctx = require_ctx_from_request(&request)?;

        // 2. 解析请求
        let req = request.into_inner();
        let svid = req.svid;
        let data = req.data.ok_or_else(|| {
            flare_err!(
                flare_im_server_runtime::error::ErrorCode::InvalidParameter,
                "Data is required"
            )
        })?;
        let load_balance_strategy = req.options.unwrap_or_default().load_balance_strategy;

        let result = self
            .data_handler
            .route_data(&ctx, &svid, data.into(), load_balance_strategy)
            .await
            .into_grpc()?;

        // 4. 构建响应
        let response = RouteDataResponse {
            response_data: result.response_data,
            routed_endpoint: result.routed_endpoint,
            metadata: Some(route_metadata(result.metadata)),
        };

        Ok(Response::new(response))
    }
}

fn route_metadata(timing: crate::application::dto::RouteTiming) -> RouteMetadata {
    RouteMetadata {
        route_duration_ms: timing.route_duration_ms,
        business_duration_ms: timing.business_duration_ms,
        decision_duration_ms: timing.decision_duration_ms,
        from_cache: false,
        decision_details: [
            ("svid".to_string(), timing.svid),
            (
                "load_balance_strategy".to_string(),
                timing.load_balance_strategy.to_string(),
            ),
        ]
        .into(),
    }
}
