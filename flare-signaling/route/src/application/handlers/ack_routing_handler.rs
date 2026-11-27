//! 客户端 ACK 上行路由：Push / Conversation / Read / Batch。

use std::sync::Arc;
use std::time::Instant;

use flare_grpc_proto::signaling::router::RouteOptions;
use flare_im_server_runtime::context::Context;
use flare_im_server_runtime::error::{ErrorCode, Result, map_infra_error};
use flare_im_server_runtime::flare_err;
use tracing::instrument;

use crate::application::dto::{MessageRouteResult, build_route_metadata};
use crate::domain::model::ClientAck;
use crate::domain::ports::ClientAckForwardPort;

pub struct AckRoutingHandler {
    ack_to_push_proxy: Arc<dyn ClientAckForwardPort>,
}

impl AckRoutingHandler {
    pub fn new(ack_to_push_proxy: Arc<dyn ClientAckForwardPort>) -> Self {
        Self { ack_to_push_proxy }
    }

    #[instrument(skip(self, ctx, ack), fields(request_id = %ctx.request_id(), trace_id = %ctx.trace_id(), svid = %svid))]
    pub async fn route_ack(
        &self,
        ctx: &Context,
        svid: &str,
        ack: ClientAck,
        route_options: RouteOptions,
    ) -> Result<MessageRouteResult> {
        let start_time = Instant::now();
        let decision_duration = start_time.elapsed();

        if !ack.kind.is_some_and(|kind| kind.is_client_uplink()) {
            tracing::warn!(
                request_id = %ctx.request_id(),
                ack_payload = ack.kind.map_or("none", |kind| kind.as_str()),
                "RouteAck: not a client uplink ack variant"
            );
            return Err(flare_err!(
                ErrorCode::InvalidParameter,
                "use RouteAck only for Push/Conversation/Read/Batch; Send/Event are invalid uplink"
            ));
        }

        self.ack_to_push_proxy
            .forward_client_ack(ctx, ack)
            .await
            .map_err(|e| map_infra_error(e, ErrorCode::InternalError, "forward client ack"))?;

        let total_duration = start_time.elapsed();
        tracing::trace!(
            request_id = %ctx.request_id(),
            svid = %svid,
            total_duration_ms = total_duration.as_millis(),
            "client Ack routed"
        );

        Ok(MessageRouteResult {
            response_data: vec![],
            routed_endpoint: "flare-conversation".to_string(),
            metadata: build_route_metadata(
                total_duration.as_millis() as i64,
                total_duration.as_millis() as i64,
                decision_duration.as_millis() as i64,
                svid,
                route_options.load_balance_strategy,
            ),
        })
    }
}
