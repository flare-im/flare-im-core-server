//! 推送 worker 调外部的端口；实现见 `infrastructure::rpc`。

use async_trait::async_trait;
use flare_grpc_proto::signaling::online::ListUserDevicesResponse;
use flare_im_server_runtime::{context::Context, error::Result};

/// 在线设备目录端口：查一个用户当前在线的设备及其所在网关。
#[async_trait]
pub trait OnlineDevicePort: Send + Sync {
    async fn list_user_devices(
        &self,
        ctx: &Context,
        user_id: &str,
    ) -> Result<ListUserDevicesResponse>;
}
