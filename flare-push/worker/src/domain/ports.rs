//! 推送 worker 调外部的端口；实现见 `infrastructure::adapters`。

use async_trait::async_trait;
use flare_im_core_contracts::domain::push_task::PushTask;
use flare_im_core_contracts::{Ctx, DevicePushToken};
use flare_im_server_runtime::FlareError;
use flare_im_server_runtime::{context::Context, error::Result};

use super::aggregate::vendor_delivery::BindingOutcome;
use super::aggregate::{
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

/// Delivery port owned by the offline push use case, not by its MQ transport adapter.
#[async_trait]
pub trait OfflinePushExecutor: Send + Sync {
    async fn deliver(&self, ctx: &Ctx, envelope: &PushTask) -> std::result::Result<(), FlareError>;
}

/// 推送死信端口：把终态失败的推送任务原字节写进推送死信主题。
#[async_trait]
pub trait PushDeadLetterPort: Send + Sync {
    async fn publish(&self, ctx: &Ctx, key: Option<&str>, payload: Vec<u8>) -> Result<()>;
}

/// 未配置离线投递后端时的有界暂存：满了返回 `false`，由调用方决定怎么办。
pub trait OfflineParkingPort: Send + Sync {
    fn park(&self, task: &PushTask, payload_len: usize) -> bool;
    fn parked(&self) -> usize;
    fn capacity(&self) -> usize;
}

#[async_trait]
pub trait DeviceTokenRepository: Send + Sync {
    /// Recheck the authority before vendor IO, not just a cached list.
    async fn is_current(&self, token: &DevicePushToken) -> std::result::Result<bool, FlareError>;

    /// Push bindings of one device: at most one per vendor channel. There is deliberately no
    /// per-user listing; a task never reaches a device it was not planned for. A binding its
    /// device has not been active on for the inactivity window is absent (and removed).
    async fn list_device_tokens(
        &self,
        ctx: &Ctx,
        app_id: &str,
        user_id: &str,
        device_id: &str,
    ) -> std::result::Result<Vec<DevicePushToken>, FlareError>;

    async fn remove_device_token(
        &self,
        ctx: &Ctx,
        token: &DevicePushToken,
    ) -> std::result::Result<(), FlareError>;

    /// Accepted receipts suppress an already-accepted binding when the task is redelivered.
    /// They do not prove display/delivery and cannot eliminate the vendor-ACK/receipt crash
    /// window.
    async fn was_accepted(
        &self,
        token: &DevicePushToken,
        task: &PushTask,
    ) -> std::result::Result<bool, FlareError>;
    async fn record_accepted(
        &self,
        token: &DevicePushToken,
        task: &PushTask,
    ) -> std::result::Result<(), FlareError>;
}

/// A vendor adapter's delivery through one binding.
#[async_trait]
pub trait BindingDelivery: Send + Sync {
    /// Deliver `task` through `binding`, one of the task's device's bindings for this vendor.
    /// Checks the binding's receipt first and records it on acceptance. Never sends through
    /// another binding and never retries by itself: switching and retrying are the caller's.
    async fn deliver_binding(
        &self,
        ctx: &Ctx,
        task: &PushTask,
        binding: &DevicePushToken,
    ) -> BindingOutcome;
}
