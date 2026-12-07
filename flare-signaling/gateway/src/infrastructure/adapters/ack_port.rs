//! [`IAckReportPort`]：经 Router `RouteAck` 投递 [`flare_im_core_protocol_grpc_types::common::Ack`]（与 `domain/ports/ack_port.rs` 对应）

use std::sync::Arc;

use crate::domain::DEFAULT_ROUTE_SVID;
use crate::domain::ports::IAckReportPort;
use async_trait::async_trait;
use flare_im_core_contracts::Ctx;
use flare_im_core_protocol_grpc::signaling::router::{RouteAckRequest, RouteOptions};
use flare_im_core_protocol_grpc_types::common::Ack;
use flare_im_server_runtime::SignedContextSigner;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode as ServerErrorCode, Result};
use prost::Message;

use super::route_grpc_pool::SignalingRouteGrpcPool;
use crate::infrastructure::adapters::connection_context::signed_connection_request;

pub struct RouterAckReportPort {
    pool: Arc<SignalingRouteGrpcPool>,
    signer: SignedContextSigner,
}

impl RouterAckReportPort {
    pub fn new(pool: Arc<SignalingRouteGrpcPool>, signer: SignedContextSigner) -> Self {
        Self { pool, signer }
    }

    async fn route_ack(&self, tx: &Ctx, ack: Ack) -> Result<()> {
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

        let request = signed_connection_request(req, tx, &self.signer)?;
        let mut client = self.pool.ensure_client().await?;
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
