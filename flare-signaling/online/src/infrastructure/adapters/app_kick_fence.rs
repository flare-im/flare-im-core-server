//! 应用踢线围栏：kit 的 Postgres 围栏（`apps` 行共享锁 + 单槽准入）。

use flare_im_core_service_kit::app_kick_fence as kit;
use tonic::{Code, Status};

use crate::domain::ports::{AppKickFence, AppKickFenceError, AppKickLease};

pub struct PgAppKickFence(pub kit::AppKickFence);

struct PgAppKickLease(kit::AppKickLease);

#[async_trait::async_trait]
impl AppKickFence for PgAppKickFence {
    async fn acquire(
        &self,
        app: &str,
        version: u64,
    ) -> Result<Option<Box<dyn AppKickLease>>, AppKickFenceError> {
        Ok(self
            .0
            .acquire(app, version)
            .await
            .map_err(fence_error)?
            .map(|lease| Box::new(PgAppKickLease(lease)) as Box<dyn AppKickLease>))
    }
}

#[async_trait::async_trait]
impl AppKickLease for PgAppKickLease {
    async fn finish(self: Box<Self>) -> Result<(), AppKickFenceError> {
        self.0.finish().await.map_err(fence_error)
    }
}

/// kit 围栏只产生这几类码；分类与原因原样保留。
fn fence_error(status: Status) -> AppKickFenceError {
    let message = status.message().to_string();
    match status.code() {
        Code::InvalidArgument => AppKickFenceError::InvalidArgument(message),
        Code::ResourceExhausted => AppKickFenceError::Busy(message),
        Code::FailedPrecondition => AppKickFenceError::NotReady(message),
        _ => AppKickFenceError::Unavailable(message),
    }
}
