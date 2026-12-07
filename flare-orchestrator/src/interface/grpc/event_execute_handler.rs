//! `ExecuteEvent` gRPC 适配器。
//!
//! orchestrator 只保留事件入口；发送类 RPC 由 `flare-message-ingest` 持有。

use std::sync::Arc;

use crate::application::handlers::command::EventHandler;
use flare_im_core_protocol_grpc::message::ExecuteEventRequest;
use flare_im_core_protocol_grpc::message::message_event_service_server::MessageEventService;
use flare_im_core_protocol_grpc::message::{
    ExecuteUserCustomEventRequest, ExecuteUserCustomEventResponse,
    message_user_event_service_server::MessageUserEventService,
};
use flare_im_core_protocol_grpc_types::common::{CustomEvent, Event, EventType, event};
use flare_im_server_runtime::error::grpc::IntoGrpc;
use flare_im_server_runtime::require_ctx_from_request;
use tonic::{Request, Response, Status};
use tracing::{debug, instrument};

#[derive(Clone)]
pub struct MessageEventExecuteGrpcHandler {
    event_handler: Arc<EventHandler>,
}

impl MessageEventExecuteGrpcHandler {
    pub fn new(event_handler: Arc<EventHandler>) -> Self {
        Self { event_handler }
    }
}

#[tonic::async_trait]
impl MessageUserEventService for MessageEventExecuteGrpcHandler {
    async fn execute_custom_event(
        &self,
        request: Request<ExecuteUserCustomEventRequest>,
    ) -> Result<Response<ExecuteUserCustomEventResponse>, Status> {
        let ctx = require_ctx_from_request(&request)?;
        let input = request.into_inner();
        let event_id = input.event_id.trim();
        if input.conversation_id.trim().is_empty()
            || input.namespace.trim().is_empty()
            || input.name.trim().is_empty()
            || event_id.is_empty()
            || event_id.len() > 256
        {
            return Err(Status::invalid_argument(
                "conversation, namespace, name and event_id are required",
            ));
        }
        let payload = input
            .payload
            .map_or_else(|| b"null".to_vec(), |value| value.utf8);
        if serde_json::from_slice::<serde_json::Value>(&payload).is_err() {
            return Err(Status::invalid_argument("invalid custom event payload"));
        }
        let version = input.version.trim();
        let event = Event {
            conversation_id: input.conversation_id.trim().into(),
            r#type: EventType::EventCustom as i32,
            conversation_seq: 0,
            created_at: chrono::Utc::now().timestamp_millis(),
            event_id: event_id.into(),
            request_id: Some(ctx.request_id().into()),
            payload: Some(event::Payload::Custom(CustomEvent {
                namespace: input.namespace.trim().into(),
                name: input.name.trim().into(),
                version: if version.is_empty() {
                    "v1".into()
                } else {
                    version.into()
                },
                payload,
                attributes: input.attributes,
            })),
        };
        self.event_handler
            .handle_event(&ctx, event)
            .await
            .into_grpc()?;
        Ok(Response::new(ExecuteUserCustomEventResponse {
            event_id: event_id.into(),
            success: true,
        }))
    }
}

#[tonic::async_trait]
impl MessageEventService for MessageEventExecuteGrpcHandler {
    #[instrument(skip(self, request))]
    async fn execute_event(
        &self,
        request: Request<ExecuteEventRequest>,
    ) -> Result<Response<()>, Status> {
        let ctx = require_ctx_from_request(&request)?;
        let req = request.into_inner();
        if !req.svid.is_empty() {
            debug!(svid = %req.svid, "ExecuteEvent");
        }
        let event = req
            .event
            .ok_or_else(|| Status::invalid_argument("event required"))?;

        self.event_handler
            .handle_event(&ctx, event)
            .await
            .into_grpc()?;

        Ok(Response::new(()))
    }
}
