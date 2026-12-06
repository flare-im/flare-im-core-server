//! 管理员只读：应用能力开关、应用运行时投影与已授权插件。应用由接口层从已验证的 Staff 上下文取得。

use std::sync::Arc;

use flare_im_server_runtime::error::FlareError;

use crate::application::handlers::command::plugin_route_book::{PluginInstance, PluginRouteBook};
use crate::domain::aggregate::AppRuntimeView;
use crate::domain::aggregate::capability::{AppCapabilitySwitch, Result};
use crate::domain::ports::capability::CapabilityPolicyBackend;
use crate::domain::read_repo::AppRuntimeReader;

#[derive(Debug)]
pub enum AppRuntimeError {
    /// This process holds no application projection store.
    Unconfigured,
    Store(FlareError),
}

pub struct AppAdminQueryHandler<R: AppRuntimeReader> {
    policy: Arc<dyn CapabilityPolicyBackend>,
    runtime: Option<Arc<R>>,
    plugins: Arc<PluginRouteBook>,
}

impl<R: AppRuntimeReader> AppAdminQueryHandler<R> {
    pub fn new(
        policy: Arc<dyn CapabilityPolicyBackend>,
        runtime: Option<Arc<R>>,
        plugins: Arc<PluginRouteBook>,
    ) -> Self {
        Self {
            policy,
            runtime,
            plugins,
        }
    }

    pub async fn capability_switches(&self, app_id: &str) -> Result<Vec<AppCapabilitySwitch>> {
        self.policy.list_app_switches(app_id).await
    }

    /// `None` when the app has no projection here.
    pub async fn app_runtime(
        &self,
        app_id: &str,
    ) -> std::result::Result<Option<AppRuntimeView>, AppRuntimeError> {
        self.runtime
            .as_ref()
            .ok_or(AppRuntimeError::Unconfigured)?
            .app_runtime(app_id)
            .await
            .map_err(AppRuntimeError::Store)
    }

    /// The app's authorized plugin instances, optionally of one capability.
    pub async fn plugins(
        &self,
        app_id: &str,
        capability_id: &str,
    ) -> flare_im_server_runtime::error::Result<Vec<PluginInstance>> {
        self.plugins.instances(app_id, capability_id).await
    }
}
