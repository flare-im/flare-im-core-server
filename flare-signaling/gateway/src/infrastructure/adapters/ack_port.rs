//! [`IAckReportPort`]：经 Router `RouteAck` 投递 [`flare_proto::common::Ack`]（与 `domain/ports/ack_port.rs` 对应）

use std::sync::Arc;

use crate::domain::constants::DEFAULT_ROUTE_SVID;
use crate::domain::ports::IAckReportPort;
use async_trait::async_trait;
use flare_grpc_proto::signaling::router::{RouteAckRequest, RouteOptions};
use flare_im_core_contracts::Ctx;
use flare_im_server_runtime::client::request_with_context;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode as ServerErrorCode, Result};
use flare_proto::common::Ack;
use prost::Message;

use super::route_grpc_pool::SignalingRouteGrpcPool;

pub struct RouterAckReportPort {
    pool: Arc<SignalingRouteGrpcPool>,
}

impl RouterAckReportPort {
    pub fn new(pool: Arc<SignalingRouteGrpcPool>) -> Self {
        Self { pool }
    }

    async fn route_ack(&self, tx: &Ctx, ack: Ack) -> Result<()> {
        let mut client = self.pool.ensure_client().await?;
        let req = RouteAckRequest {
            svid: DEFAULT_ROUTE_SVID.to_string(),
            ack: Some(ack),
            options: Some(RouteOptions {
                timeout_seconds: 10,
                enable_tracing: true,
                retry_strategy: 1,
                load_balance_strategy: 1,
                priority: 0,
            }),
        };

        let request = request_with_context(req, tx);
        client.route_ack(request).await.map_err(|status| {
            ErrorBuilder::new(ServerErrorCode::ServiceUnavailable, "RouteAck RPC failed")
                .details(status.to_string())
                .build_error()
        })?;
        Ok(())
    }
}

#[async_trait]
impl IAckReportPort for RouterAckReportPort {
    async fn report_ack(&self, tx: &Ctx, ack: Vec<u8>) -> Result<()> {
        let ack = Ack::decode(ack.as_slice()).map_err(|e| {
            ErrorBuilder::new(ServerErrorCode::InvalidParameter, "uplink ack")
                .details(e.to_string())
                .build_error()
        })?;
        self.route_ack(tx, ack).await
    }
}
