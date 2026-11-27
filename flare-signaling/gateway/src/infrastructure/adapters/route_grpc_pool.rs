//! Signaling Route gRPC 客户端池（与 [`super::connection_port::ConnectionRepository`] 相同的服务发现模式）

use flare_grpc_proto::signaling::router::router_upstream_service_client::RouterUpstreamServiceClient;
use flare_im_core_contracts::service_names::{SIGNALING_ROUTE, get_service_name};
use std::sync::Arc;

use flare_im_core_service_kit::discovery::{GrpcChannelResolver, connect_static_channel};
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};
use tokio::sync::Mutex;
use tonic::transport::Channel;

const DEFAULT_SIGNALING_ROUTE_URI: &str = "http://127.0.0.1:50062";

/// 懒加载、可共享的 `RouterIngressServiceClient`（多端口实现共用）
pub struct SignalingRouteGrpcPool {
    service_name: String,
    grpc: Mutex<Option<RouterUpstreamServiceClient<Channel>>>,
    static_endpoint: Option<String>,
    /// 进程级 gRPC 通道解析器（经注册中心发现，失败回退静态地址）。
    channels: Arc<GrpcChannelResolver>,
}

impl SignalingRouteGrpcPool {
    pub fn new(channels: Arc<GrpcChannelResolver>) -> Self {
        Self::new_with_service_name(get_service_name(SIGNALING_ROUTE), channels)
    }

    pub(super) fn new_with_service_name(
        service_name: String,
        channels: Arc<GrpcChannelResolver>,
    ) -> Self {
        Self {
            service_name,
            grpc: Mutex::new(None),
            static_endpoint: None,
            channels,
        }
    }

    pub(crate) fn with_static_endpoint(mut self, endpoint: Option<String>) -> Self {
        self.static_endpoint = endpoint;
        self
    }

    pub async fn ensure_client(&self) -> Result<RouterUpstreamServiceClient<Channel>> {
        let mut guard = self.grpc.lock().await;
        if let Some(c) = guard.as_ref() {
            return Ok(c.clone());
        }

        let channel = match self.static_endpoint.as_deref() {
            Some(endpoint) => connect_static_channel(endpoint).await,
            None => {
                self.channels
                    .connect_with_fallback(&self.service_name, DEFAULT_SIGNALING_ROUTE_URI)
                    .await
            }
        }
        .map_err(|e| {
            ErrorBuilder::new(ErrorCode::ServiceUnavailable, "signaling route unavailable")
                .details(e)
                .build_error()
        })?;

        let client = RouterUpstreamServiceClient::new(channel);
        *guard = Some(client.clone());
        Ok(client)
    }
}
