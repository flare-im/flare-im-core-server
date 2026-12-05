//! Registry read path.
use std::collections::BTreeMap;
use std::sync::Arc;

use flare_im_core_capability_core::plugin::PluginManifest;

use crate::domain::aggregate::plugin::{
    AppPluginState, DeploymentFilter, PluginAssetContent, PluginDeploymentRecord,
    PluginRegistryError, PluginVersion, PluginVersionDetail, PresentedAppState, RegistryResult,
    VersionFilter, VersionKey, WebBundleAttachment, WebBundleFilter,
};
use crate::domain::write_repo::plugin_registry::PluginRegistryRepository;

pub const MAX_VERSION_PAGE: i64 = 500;

pub struct PluginRegistryQueries {
    repository: Arc<dyn PluginRegistryRepository>,
}

impl PluginRegistryQueries {
    pub fn new(repository: Arc<dyn PluginRegistryRepository>) -> Self {
        Self { repository }
    }

    pub async fn versions(&self, mut filter: VersionFilter) -> RegistryResult<Vec<PluginVersion>> {
        filter.limit = filter.limit.clamp(1, MAX_VERSION_PAGE);
        filter.offset = filter.offset.max(0);
        self.repository.list_versions(&filter).await
    }

    pub async fn version(&self, key: &VersionKey) -> RegistryResult<PluginVersionDetail> {
        self.repository.version(key).await
    }

    pub async fn asset(
        &self,
        plugin_id: &str,
        plugin_version: &str,
        path: &str,
    ) -> RegistryResult<PluginAssetContent> {
        self.repository.asset(plugin_id, plugin_version, path).await
    }

    pub async fn web_bundles(
        &self,
        filter: &WebBundleFilter,
    ) -> RegistryResult<Vec<WebBundleAttachment>> {
        self.repository.web_bundles(filter).await
    }

    pub async fn deployments(
        &self,
        filter: &DeploymentFilter,
    ) -> RegistryResult<Vec<PluginDeploymentRecord>> {
        self.repository.list_deployments(filter).await
    }

    pub async fn states(
        &self,
        apps: &[String],
        bindings: Option<&[String]>,
    ) -> RegistryResult<Vec<PresentedAppState>> {
        let states = self.repository.app_states(apps, bindings).await?;
        self.presented(states).await
    }

    pub async fn state(&self, app_id: &str, binding_id: &str) -> RegistryResult<PresentedAppState> {
        let binding = [binding_id.to_owned()];
        let states = self
            .repository
            .app_states(&[app_id.to_owned()], Some(&binding))
            .await?;
        self.presented(states)
            .await?
            .pop()
            .ok_or(PluginRegistryError::NotFound)
    }

    /// One state just written, as [`Self::state`] would answer it.
    pub async fn present(&self, state: AppPluginState) -> RegistryResult<PresentedAppState> {
        self.presented(vec![state])
            .await?
            .pop()
            .ok_or(PluginRegistryError::Unavailable)
    }

    async fn presented(
        &self,
        states: Vec<AppPluginState>,
    ) -> RegistryResult<Vec<PresentedAppState>> {
        let mut manifests: BTreeMap<String, Arc<PluginManifest>> = BTreeMap::new();
        let mut presented = Vec::with_capacity(states.len());
        for state in states {
            let manifest = match manifests.get(&state.manifest_digest) {
                Some(manifest) => Arc::clone(manifest),
                None => {
                    let manifest = self.repository.manifest(&state.manifest_digest).await?;
                    manifests.insert(state.manifest_digest.clone(), Arc::clone(&manifest));
                    manifest
                }
            };
            presented.push(state.present(&manifest));
        }
        Ok(presented)
    }
}
