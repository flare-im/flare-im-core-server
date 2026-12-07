//! Online 服务 gRPC 客户端（ListUserDevices，用于按网关选端推送）。
//!
//! 本模块提供基于 tonic 的 Online 服务客户端实现。

use flare_im_core_protocol_grpc::signaling::online::{
    ListUserDevicesRequest, ListUserDevicesResponse,
    online_service_client::OnlineServiceClient as ProtoOnlineServiceClient,
};
use flare_im_server_runtime::context::{Context, ContextExt};
use flare_im_server_runtime::error::{FlareError, Result};
use flare_im_server_runtime::grpc::middleware::signed_context::VerifiedContext;
use tonic::transport::Channel;
use tracing::instrument;

/// Online 服务客户端（基于 tonic）
///
/// 用于查询用户设备列表，支持按网关选端推送。
pub struct OnlineServiceClient {
    client: ProtoOnlineServiceClient<Channel>,
}

impl OnlineServiceClient {
    /// 由 [`flare_im_core_service_kit::discovery::connect_grpc_channel`] 等得到的共享 Channel。
    pub fn from_channel(channel: Channel) -> Self {
        Self {
            client: ProtoOnlineServiceClient::new(channel),
        }
    }

    /// 测试用：按地址懒连接，不在构造时建连。
    #[cfg(test)]
    pub fn lazy(endpoint: &str) -> Self {
        Self::from_channel(
            tonic::transport::Endpoint::from_shared(endpoint.to_string())
                .expect("valid endpoint")
                .connect_lazy(),
        )
    }

    #[instrument(skip(self, ctx), fields(
        request_id = %ctx.request_id(),
        trace_id = %ctx.trace_id(),
        user_id = %user_id,
    ))]
    pub async fn list_user_devices(
        &self,
        ctx: &Context,
        user_id: &str,
    ) -> Result<ListUserDevicesResponse> {
        ctx.ensure_not_cancelled().map_err(|e| {
            flare_im_server_runtime::error::FlareError::system(format!("Request cancelled: {}", e))
        })?;
        let app_id = ctx
            .app_id()
            .ok_or_else(|| FlareError::system("push device query requires app"))?;
        let marker = ctx
            .get_data::<VerifiedContext>()
            .ok_or_else(|| FlareError::system("verified push device query identity required"))?;
        let claims = marker
            .claims()
            .ok_or_else(|| FlareError::system("signed push device query identity required"))?;
        if claims.app_id != app_id {
            return Err(FlareError::system("push device query app mismatch"));
        }
        let token = marker
            .token()
            .ok_or_else(|| FlareError::system("signed push device query token required"))?;
        let mut request = tonic::Request::new(ListUserDevicesRequest {
            user_id: user_id.to_string(),
        });
        flare_im_server_runtime::set_signed_context_token(&mut request, token)
            .map_err(|_| FlareError::system("invalid push device query token"))?;
        let response = self.client.clone().list_user_devices(request).await?;
        Ok(response.into_inner())
    }
}

#[async_trait::async_trait]
impl crate::domain::ports::OnlineDevicePort for OnlineServiceClient {
    async fn list_user_devices(
        &self,
        ctx: &Context,
        user_id: &str,
    ) -> Result<Vec<crate::domain::aggregate::OnlineDevice>> {
        let response = OnlineServiceClient::list_user_devices(self, ctx, user_id).await?;
        Ok(response
            .devices
            .into_iter()
            .map(|d| crate::domain::aggregate::OnlineDevice {
                device_id: d.device_id,
                gateway_id: d.gateway_id,
            })
            .collect())
    }
}
