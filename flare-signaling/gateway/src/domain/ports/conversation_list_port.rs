//! 用户会话列表来源（读侧）：登录时按用户会话列表 eager 订阅统一读扩散。
//!
//! 生产实现是会话服务的 gRPC 读池（`ConversationReadGrpcPool`）。

use async_trait::async_trait;
use flare_im_core_contracts::Ctx;
use flare_im_server_runtime::error::Result;

/// 用户会话列表的一页。
#[derive(Debug, Clone, Default)]
pub struct UserConversationPage {
    pub conversation_ids: Vec<String>,
    pub has_more: bool,
    pub next_cursor: String,
}

#[async_trait]
pub trait UserConversationListPort: Send + Sync {
    /// 会话读服务是否可连（不可连时调用方不建立任何订阅）。
    async fn ready(&self) -> Result<()>;

    /// 以已认证连接的身份读该用户会话列表的一页。
    async fn list_user_conversations(
        &self,
        tx: &Ctx,
        cursor: &str,
        limit: i32,
    ) -> Result<UserConversationPage>;
}
