//! 路由调外部的端口：转发到业务服务、客户端 ACK 转发、会话 QPS 计数；实现见 `infrastructure`。

use std::sync::Arc;

use async_trait::async_trait;
use flare_im_server_runtime::{context::Context, error::Result};
use flare_proto::common::{Event, Message};

use crate::domain::model::{ClientAck, CustomDataUplink};
use crate::domain::repository::DefaultRouteRepository;

/// 业务转发端口：把上行消息 / 事件 / CustomData 交给业务系统，返回 `(端点, 响应数据)`。
#[async_trait]
pub trait BusinessForwardPort: Send + Sync {
    async fn forward_message(
        &self,
        ctx: &Context,
        svid: &str,
        message: Message,
        route_repository: Arc<DefaultRouteRepository>,
    ) -> Result<(String, Vec<u8>)>;

    async fn forward_custom_data(
        &self,
        ctx: &Context,
        svid: &str,
        data: CustomDataUplink,
        route_repository: Arc<DefaultRouteRepository>,
    ) -> Result<(String, Vec<u8>)>;

    async fn forward_event(
        &self,
        ctx: &Context,
        svid: &str,
        event: &Event,
        route_repository: Arc<DefaultRouteRepository>,
    ) -> Result<(String, Vec<u8>)>;
}

/// 客户端 ACK 转发端口。
#[async_trait]
pub trait ClientAckForwardPort: Send + Sync {
    async fn forward_client_ack(&self, ctx: &Context, ack: ClientAck) -> Result<()>;
}

/// 会话 QPS 计数端口：返回当前 1 秒窗口内该会话的计数（含本次）。
#[async_trait]
pub trait SessionQpsCounterPort: Send + Sync {
    async fn increment(&self, conversation_id: &str) -> Result<u32>;
}
