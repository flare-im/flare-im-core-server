//! 推送代理调外部的端口；实现见 `infrastructure::{mq_publisher, state_store}`。

use flare_grpc_proto::push::{
    PushCapabilityRequest, PushCustomRequest, PushMessageRequest, PushNotificationRequest,
};
use flare_im_core_contracts::Ctx;
use flare_im_core_contracts::domain::device_handoff::DeviceHandoff;
use flare_im_server_runtime::error::Result;

/// 推送入队端口：把 Push gRPC 请求写入推送 Topic。
#[async_trait::async_trait]
pub trait PushEnqueuePort: Send + Sync {
    async fn publish_push_message(&self, ctx: &Ctx, req: &PushMessageRequest) -> Result<()>;
    async fn publish_push_notification(
        &self,
        ctx: &Ctx,
        req: &PushNotificationRequest,
    ) -> Result<()>;
    async fn publish_push_custom(&self, ctx: &Ctx, req: &PushCustomRequest) -> Result<()>;
    async fn publish_push_capability(&self, ctx: &Ctx, req: &PushCapabilityRequest) -> Result<()>;
    async fn publish_device_handoff(&self, ctx: &Ctx, handoff: &DeviceHandoff) -> Result<()>;
}

/// 推送任务粗粒度状态读取端口。
#[async_trait::async_trait]
pub trait PushTaskStatusPort: Send + Sync {
    async fn get_task_status(&self, tenant_id: &str, task_id: &str) -> Result<Option<String>>;
}
