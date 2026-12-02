//! 异步会话确保：发送链路经 MQ 请会话服务建会话的出站端口。

use std::future::Future;
use std::pin::Pin;

use flare_im_server_runtime::error::Result;

/// 会话事件发布器（用于异步模式）
///
/// ## Rust 2024 兼容性
/// 使用 `Pin<Box<dyn Future>>` 返回类型以支持 `dyn Trait`
pub trait ConversationEventPublisher: Send + Sync {
    /// 发布会话确保事件
    fn publish_conversation_ensure<'a>(
        &'a self,
        conversation_id: &'a str,
        tenant_id: &'a str,
        conversation_type: i32,
        business_type: &'a str,
        participants: Vec<String>,
        stored_channel_id: String,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;
}
