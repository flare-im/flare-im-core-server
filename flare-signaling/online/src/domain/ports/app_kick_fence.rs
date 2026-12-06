//! 应用踢线围栏端口：调度器按应用版本条件踢整个应用时，持有围栏租约直到踢线完成。

use flare_im_server_runtime::error::FlareError;

/// 围栏与条件踢线的失败分类。调度方按类别决定重试，入口原样映射回线上码与原因。
#[derive(Debug)]
pub enum AppKickFenceError {
    /// 版本参数非法。
    InvalidArgument(String),
    /// 已有踢线在进行。
    Busy(String),
    /// 围栏存储不可达或结果未知（可重试）。
    Unavailable(String),
    /// 应用投影尚未就绪或围栏未配置（可重试，不算被取代）。
    NotReady(String),
    /// 踢线超出时限。
    Deadline(String),
    /// 踢线本身失败。
    Kick(FlareError),
}

#[async_trait::async_trait]
pub trait AppKickLease: Send {
    /// 提交租约：踢线完成。
    async fn finish(self: Box<Self>) -> Result<(), AppKickFenceError>;
}

#[async_trait::async_trait]
pub trait AppKickFence: Send + Sync {
    /// 取 `app` 在 `version` 上的踢线租约；`None` 表示该版本已被取代，不踢。
    async fn acquire(
        &self,
        app: &str,
        version: u64,
    ) -> Result<Option<Box<dyn AppKickLease>>, AppKickFenceError>;
}
