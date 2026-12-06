//! 身份会话吊销的投影端口：Online 结束会话前，先让 Capability 的令牌投影记下这次吊销。

use flare_im_server_runtime::error::Result;

/// 一次身份会话吊销。`signed_context` 是调用方的签名上下文原文，投影方据此自行复核。
#[derive(Debug, Clone)]
pub struct SessionRevocation {
    pub app_id: String,
    pub user_id: String,
    pub revocation_id: String,
    pub session_ids: Vec<String>,
    pub cutoff_ms: i64,
    pub signed_context: String,
}

#[async_trait::async_trait]
pub trait SessionRevocationProjection: Send + Sync {
    /// 记录吊销；失败时会话不得被结束（fail closed）。
    async fn record(&self, revocation: &SessionRevocation) -> Result<()>;
}
