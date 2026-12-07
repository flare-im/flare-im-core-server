//! [`IDataCommandPort`]：经 Router `RouteData` 投递 **内层** [`CustomData`]（`DataPacket.user_custom` 解包后的业务载荷），
//! 应答包回 `DataPacket.user_custom`。

use std::sync::Arc;

use async_trait::async_trait;
use flare_im_core_contracts::Ctx;
use flare_im_core_protocol_grpc::signaling::router::{RouteDataRequest, RouteOptions};
use flare_im_core_protocol_grpc_types::common::data_packet::Payload as DataPayload;
use flare_im_core_protocol_grpc_types::common::{CustomData, DataPacket};
use flare_im_server_runtime::client::request_with_context;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode as ServerErrorCode, Result};
use prost::Message;

use crate::domain::DEFAULT_ROUTE_SVID;
use crate::domain::ports::IDataCommandPort;

use super::route_grpc_pool::SignalingRouteGrpcPool;

pub struct RouterDataCommandPort {
    pool: Arc<SignalingRouteGrpcPool>,
}

impl RouterDataCommandPort {
    pub fn new(pool: Arc<SignalingRouteGrpcPool>) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl IDataCommandPort for RouterDataCommandPort {
    async fn send_data(&self, tx: &Ctx, data: Vec<u8>) -> Result<Option<Vec<u8>>> {
        let data = CustomData::decode(data.as_slice()).map_err(|e| {
            ErrorBuilder::new(ServerErrorCode::InvalidParameter, "user_custom")
                .details(e.to_string())
                .build_error()
        })?;
        let mut client = self.pool.ensure_client().await?;
        let req = RouteDataRequest {
            svid: DEFAULT_ROUTE_SVID.to_string(),
            data: Some(data),
            options: Some(RouteOptions {
                timeout_seconds: 30,
                enable_tracing: true,
                retry_strategy: 1,
                load_balance_strategy: 1,
                priority: 0,
            }),
        };

        let request = request_with_context(req, tx);
        let resp = client.route_data(request).await.map_err(|status| {
            ErrorBuilder::new(ServerErrorCode::ServiceUnavailable, "RouteData RPC failed")
                .details(status.to_string())
                .build_error()
        })?;

        let raw = resp.into_inner().response_data;
        if raw.is_empty() {
            return Ok(None);
        }
        // 路由的应答通常是 `CustomData`；解不出就当原始二进制包一层。
        let custom = CustomData::decode(raw.as_slice()).unwrap_or_else(|_| CustomData {
            r#type: "binary".to_string(),
            payload: raw,
            attributes: Default::default(),
        });
        Ok(Some(
            DataPacket {
                payload: Some(DataPayload::UserCustom(custom)),
            }
            .encode_to_vec(),
        ))
    }
}
