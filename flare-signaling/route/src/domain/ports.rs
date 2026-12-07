//! 路由调外部的端口：转发到业务服务、客户端 ACK 转发、会话 QPS 计数；实现见 `infrastructure`。

use std::sync::Arc;

use async_trait::async_trait;
use flare_im_core_protocol_grpc_types::common::{Event, Message};
use flare_im_server_runtime::{context::Context, error::Result};

use crate::domain::aggregate::route::Route;
use crate::domain::aggregate::{ClientAck, CustomDataUplink};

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

/// 路由仓储接口
///
/// 使用 Rust 2024 原生 async fn in traits
pub trait RouteRepository: Send + Sync {
    /// 保存路由
    async fn save(&self, route: Route) -> Result<()>;

    /// 根据服务 ID 查找路由
    async fn find_by_svid(&self, svid: &str) -> Result<Option<Route>>;

    /// 删除路由
    async fn delete(&self, svid: &str) -> Result<()>;
}

/// Noop 路由仓储实现（用于不需要路由查询的场景）
pub struct NoopRouteRepository;

impl RouteRepository for NoopRouteRepository {
    async fn save(&self, _route: Route) -> Result<()> {
        Ok(())
    }

    async fn find_by_svid(&self, _svid: &str) -> Result<Option<Route>> {
        Ok(None)
    }

    async fn delete(&self, _svid: &str) -> Result<()> {
        Ok(())
    }
}

/// 默认的路由仓储类型
pub type DefaultRouteRepository = NoopRouteRepository;
