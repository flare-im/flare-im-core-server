//! 推送 worker 调外部的端口；实现见 `infrastructure::rpc`。

use async_trait::async_trait;
use flare_im_core_contracts::Ctx;
use flare_im_server_runtime::{context::Context, error::Result};

use super::model::{
    CapabilityPush, ConversationDelivery, DirectPush, GatewayAudience, OnlineDevice,
};

/// 在线设备目录端口：查一个用户当前在线的设备及其所在网关。
#[async_trait]
pub trait OnlineDevicePort: Send + Sync {
    async fn list_user_devices(&self, ctx: &Context, user_id: &str) -> Result<Vec<OnlineDevice>>;
}

/// 接入网关投递端口。
#[async_trait]
pub trait GatewayDeliveryPort: Send + Sync {
    /// 网关租约还在（没挂租约探针时一律可路由）。
    async fn is_gateway_routable(&self, gateway_id: &str) -> bool;

    /// 把直推包发到一个网关，收件人换成 `audience`。
    async fn deliver_direct(
        &self,
        gateway_id: &str,
        push: &DirectPush,
        audience: GatewayAudience,
    ) -> Result<()>;

    /// 广播到所有网关，由各节点按本地会话订阅表过滤。
    async fn deliver_to_conversation(
        &self,
        ctx: &Ctx,
        delivery: ConversationDelivery,
    ) -> Result<()>;

    /// 广播插件实时包到所有网关。
    async fn broadcast_capability(&self, ctx: &Ctx, push: CapabilityPush) -> Result<()>;
}
