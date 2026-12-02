//! 领域层：聚合（路由、上行命令、端点）、路由上下文与端口。

pub mod aggregate;
pub mod ports;

use flare_im_core_contracts::{ConversationId, UserId};

/// 路由上下文值对象（流控、追踪等）
#[derive(Debug, Clone, Default)]
pub struct RouteContext {
    pub svid: String,
    pub conversation_id: Option<ConversationId>,
    pub user_id: Option<UserId>,
    pub tenant_id: Option<String>,
    pub client_geo: Option<String>,
    pub login_gateway: Option<String>,
}
