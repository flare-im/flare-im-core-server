//! 连接查询端口（读侧）：按用户解析当前网关上的长连接列表
//!
//! 与 [`crate::domain::ports::IConnectionPort`] 分离：前者专注「谁在连」，后者专注登录/心跳等在线 RPC。

use async_trait::async_trait;
use flare_im_core_contracts::Ctx;
use flare_im_server_runtime::error::Result;

use crate::domain::aggregate::ConnectionInfo;

#[async_trait]
pub trait ConnectionQuery: Send + Sync {
    /// 查询用户当前在本网关上的连接（含设备/平台等读模型字段）
    async fn query_user_connections(&self, tx: &Ctx, user_id: &str) -> Result<Vec<ConnectionInfo>>;

    /// 与 [`Self::query_user_connections`] 等价读路径；应用必须来自可信请求上下文。
    async fn list_user_connections(&self, tx: &Ctx, user_id: &str) -> Result<Vec<ConnectionInfo>>;

    /// 只取连接 id，**不组装读模型**。
    ///
    /// 会话订阅那条路径（`ensure_conversation_members_subscribed`）只用 id，
    /// 但走 [`Self::list_user_connections`] 会为每个连接额外做一次
    /// `get_connection().await` 去拼设备/平台等字段——那些字段随后被直接丢弃。
    ///
    /// 这在大群里是实打实的开销：该路径**每条消息都会对全部参与者跑一遍**，
    /// 万人群就是每条消息上万次无用的读模型组装。
    ///
    /// 默认实现回落到完整路径并丢掉多余字段，保证既有实现方不受影响；
    /// 真实实现应当覆写它，直接读连接表。
    async fn list_user_connection_ids(&self, tx: &Ctx, user_id: &str) -> Result<Vec<String>> {
        Ok(self
            .list_user_connections(tx, user_id)
            .await?
            .into_iter()
            .map(|info| info.connection_id)
            .collect())
    }

    /// 该连接是否仍在本网关上。
    ///
    /// 会话订阅表只增不减：连接断开后 `ensure_conversation_members_subscribed`
    /// 可能在下一次投递时把它重新 join 回来（连接表要等心跳回收才摘条目），
    /// 而它的断开事件已经过去了——没有任何东西会再移除它。投递路径据此就地对账。
    ///
    /// 默认 `true`（保守：拿不准就别摘订阅，宁可多投一次）。
    async fn connection_exists(&self, connection_id: &str) -> bool {
        let _ = connection_id;
        true
    }
}
