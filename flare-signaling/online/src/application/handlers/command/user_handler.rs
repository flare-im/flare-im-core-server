//! 用户在线状态 / 设备相关编排（应用层），委托领域 `UserService`。
//!
//! 接口层仅依赖本模块，不直接调用领域服务。

use std::sync::Arc;

use std::collections::HashMap;

use crate::application::handlers::command::{DeviceKick, UserService};
use crate::domain::aggregate::Connection;
use crate::domain::aggregate::UserPresence;
use crate::domain::write_repo::{ConversationRepository, staff_kick::StaffKick};
use flare_im_server_runtime::error::Result;

#[derive(Clone)]
pub struct OnlineUserHandler<R: ConversationRepository + Send + Sync> {
    inner: Arc<UserService<R>>,
}

impl<R: ConversationRepository + Send + Sync> OnlineUserHandler<R> {
    pub fn new(inner: Arc<UserService<R>>) -> Self {
        Self { inner }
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

    #[allow(clippy::too_many_arguments)]
    pub async fn revoke_identity_sessions(
        &self,
        app: &str,
        user: &str,
        sessions: &[String],
        cutoff_ms: i64,
        request_id: &str,
        actor_id: &str,
        signing_key_id: &str,
    ) -> Result<u32> {
        self.inner
            .revoke_identity_sessions(
                app,
                user,
                sessions,
                cutoff_ms,
                request_id,
                actor_id,
                signing_key_id,
            )
            .await
    }

    pub async fn kick_device(&self, target: DeviceKick, expected_app_id: &str) -> Result<bool> {
        self.inner.kick_device(&target, expected_app_id).await
    }

    pub async fn kick_app(&self, app_id: &str, reason: &str) -> Result<u32> {
        self.inner.kick_app(app_id, reason).await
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
