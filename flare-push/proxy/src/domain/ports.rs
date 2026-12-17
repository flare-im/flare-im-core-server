//! 推送代理调外部的端口；实现见 `infrastructure::adapters`。

use flare_im_core_contracts::Ctx;
use flare_im_core_contracts::DevicePushToken;
use flare_im_core_contracts::domain::device_handoff::DeviceHandoff;
use flare_im_server_runtime::error::Result;

use super::PushSubmission;
use super::aggregate::device_binding::{BindingError, BindingView, RevocationScope};
use super::aggregate::push_trace::{PushTraceRead, TraceReadUnavailable};

/// 推送入队端口：把 Push gRPC 请求写入推送 Topic。
#[async_trait::async_trait]
pub trait PushEnqueuePort: Send + Sync {
    async fn publish_push(&self, ctx: &Ctx, push: &PushSubmission) -> Result<()>;
    async fn publish_device_handoff(&self, ctx: &Ctx, handoff: &DeviceHandoff) -> Result<()>;
}

/// 推送任务粗粒度状态读取端口。
#[async_trait::async_trait]
pub trait PushTaskStatusPort: Send + Sync {
    async fn get_task_status(&self, app_id: &str, task_id: &str) -> Result<Option<String>>;
}

/// 推送任务粗粒度状态写入端口（命令侧）。
#[async_trait::async_trait]
pub trait PushTaskStatusRecorder: Send + Sync {
    async fn save_task_status(&self, app_id: &str, task_id: &str, status: &str) -> Result<()>;
}

/// 设备推送绑定登记库。
#[async_trait::async_trait]
pub trait DeviceBindingRegistry: Send + Sync {
    async fn register(
        &self,
        token: &DevicePushToken,
        expected: &str,
        expires: i64,
    ) -> std::result::Result<(), BindingError>;
    async fn revoke(&self, secret: &str) -> std::result::Result<(), BindingError>;
    /// 服务端吊销应用里一个范围的绑定；返回吊销了几条。
    async fn revoke_bindings(
        &self,
        app_id: &str,
        scope: &RevocationScope,
        registered_before: i64,
    ) -> std::result::Result<u32, BindingError>;
    async fn inspect(
        &self,
        app: &str,
        user: &str,
        provider: &str,
        device: &str,
        id: &str,
    ) -> std::result::Result<BindingView, BindingError>;
}

/// 推送通道状态：应用对这个通道是否已启用且已发布。读不到状态时一律算不可投递。
#[async_trait::async_trait]
pub trait PushChannelStatusPort: Send + Sync {
    async fn deliverable(&self, app_id: &str, provider: &str) -> bool;
}

/// 推送决策链读取（只读）。
#[async_trait::async_trait]
pub trait PushTraceReader: Send + Sync {
    async fn trace(
        &self,
        app_id: &str,
        user_id: &str,
        trace_key: &str,
    ) -> std::result::Result<Option<PushTraceRead>, TraceReadUnavailable>;
    async fn recent(
        &self,
        app_id: &str,
        user_id: &str,
        limit: usize,
    ) -> std::result::Result<Vec<PushTraceRead>, TraceReadUnavailable>;
}
