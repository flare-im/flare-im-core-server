//! Push Proxy gRPC 客户端池（与 [`super::route_grpc_pool::SignalingRouteGrpcPool`] 相同的服务发现模式）

use flare_grpc_proto::push::push_service_client::PushServiceClient;
use flare_im_core_contracts::service_names::{PUSH_PROXY, get_service_name};
use std::sync::Arc;

use flare_im_core_service_kit::discovery::GrpcChannelResolver;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};
use tokio::sync::Mutex;
use tonic::transport::Channel;

const DEFAULT_PUSH_PROXY_URI: &str = "http://127.0.0.1:50091";

/// 懒加载、可共享的 `PushServiceClient`
pub struct PushProxyGrpcPool {
    service_name: String,
    grpc: Mutex<Option<PushServiceClient<Channel>>>,
    /// 进程级 gRPC 通道解析器（经注册中心发现，失败回退静态地址）。
    channels: Arc<GrpcChannelResolver>,
}

impl PushProxyGrpcPool {
    pub fn new(channels: Arc<GrpcChannelResolver>) -> Self {
        Self {
            service_name: get_service_name(PUSH_PROXY),
            grpc: Mutex::new(None),
            channels,
        }
    }

    pub async fn ensure_client(&self) -> Result<PushServiceClient<Channel>> {
        let mut guard = self.grpc.lock().await;
        if let Some(c) = guard.as_ref() {
            return Ok(c.clone());
        }

        let channel = self
            .channels
            .connect_with_fallback(&self.service_name, DEFAULT_PUSH_PROXY_URI)
            .await
            .map_err(|e| {
                ErrorBuilder::new(ErrorCode::ServiceUnavailable, "push proxy unavailable")
                    .details(e)
                    .build_error()
            })?;

        let client = PushServiceClient::new(channel);
        *guard = Some(client.clone());
        Ok(client)
    }
}
