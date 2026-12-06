//! 用户在线状态 / 设备相关编排（应用层），委托领域 `UserService`。
//!
//! 接口层仅依赖本模块，不直接调用领域服务。

use std::sync::Arc;

use std::collections::HashMap;

use crate::application::commands::{KickAppCommand, RevokeIdentitySessionsCommand};
use crate::application::handlers::command::{DeviceKick, UserService};
use crate::domain::aggregate::Connection;
use crate::domain::aggregate::UserPresence;
use crate::domain::ports::{AppKickFence, AppKickFenceError, SessionRevocationProjection};
use crate::domain::write_repo::{ConversationRepository, staff_kick::StaffKick};
use flare_im_server_runtime::error::Result;

#[derive(Clone)]
pub struct OnlineUserHandler<R: ConversationRepository + Send + Sync> {
    inner: Arc<UserService<R>>,
    revocation_projection: Arc<dyn SessionRevocationProjection>,
    app_kick_fence: Option<Arc<dyn AppKickFence>>,
}

impl<R: ConversationRepository + Send + Sync> OnlineUserHandler<R> {
    pub fn new(
        inner: Arc<UserService<R>>,
        revocation_projection: Arc<dyn SessionRevocationProjection>,
    ) -> Self {
        Self {
            inner,
            revocation_projection,
            app_kick_fence: None,
        }
    }

    pub fn with_app_kick_fence(mut self, fence: Option<Arc<dyn AppKickFence>>) -> Self {
        self.app_kick_fence = fence;
        self
    }

    pub async fn get_user_presence(&self, app_id: &str, user_id: &str) -> Result<UserPresence> {
        self.inner.get_user_presence(app_id, user_id).await
    }

    pub async fn batch_get_user_presence(
        &self,
        app_id: &str,
        user_ids: &[String],
    ) -> Result<HashMap<String, UserPresence>> {
        self.inner.batch_get_user_presence(app_id, user_ids).await
    }

    pub async fn list_user_devices(
        &self,
        app_id: &str,
        user_id: String,
    ) -> Result<Vec<Connection>> {
        self.inner.list_user_devices(app_id, user_id).await
    }

    /// 投影先于结束会话：投影失败时一条会话也不结束。
    pub async fn revoke_identity_sessions(
        &self,
        command: RevokeIdentitySessionsCommand,
    ) -> Result<u32> {
        let revocation = &command.revocation;
        self.revocation_projection.record(revocation).await?;
        self.inner
            .revoke_identity_sessions(
                &revocation.app_id,
                &revocation.user_id,
                &revocation.session_ids,
                revocation.cutoff_ms,
                &command.request_id,
                &command.actor_id,
                &command.signing_key_id,
            )
            .await
    }

    pub async fn kick_device(&self, target: DeviceKick, expected_app_id: &str) -> Result<bool> {
        self.inner.kick_device(&target, expected_app_id).await
    }

    pub async fn kick_app(&self, app_id: &str, reason: &str) -> Result<u32> {
        self.inner.kick_app(app_id, reason).await
    }

    /// 调度器的条件踢应用：在应用围栏租约内踢线，限时 10 秒，完成后提交租约。
    /// 返回 `None` 表示应用版本已被取代，不踢。
    pub async fn kick_app_fenced(
        &self,
        command: KickAppCommand,
    ) -> std::result::Result<Option<u32>, AppKickFenceError> {
        let fence = self
            .app_kick_fence
            .as_ref()
            .ok_or_else(|| AppKickFenceError::NotReady("app fence not configured".into()))?;
        let Some(lease) = fence
            .acquire(&command.app_id, command.expected_app_version)
            .await?
        else {
            return Ok(None);
        };
        let kicked = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            self.inner.kick_app(&command.app_id, &command.reason),
        )
        .await
        .map_err(|_| AppKickFenceError::Deadline("app kick deadline".into()))?
        .map_err(AppKickFenceError::Kick)?;
        lease.finish().await?;
        Ok(Some(kicked))
    }

    pub async fn staff_kick(&self, command: StaffKick<'_>) -> Result<Vec<String>> {
        self.inner.staff_kick(command).await
    }

    pub async fn get_device(
        &self,
        app_id: &str,
        user_id: &str,
        device_id: &str,
    ) -> Result<Connection> {
        self.inner.get_device(app_id, user_id, device_id).await
    }
}
