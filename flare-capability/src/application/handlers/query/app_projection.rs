//! The projection versions Core holds, read by the control plane's `GetVersions` to find apps
//! that fell behind and push them again.

use std::collections::HashMap;
use std::sync::Arc;

use flare_im_server_runtime::error::Result;

use crate::domain::write_repo::AppProjectionRepository;

/// The projection versions Core holds for one app; Core consumes no feature flag projection,
/// so there is no feature version.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HeldProjectionVersions {
    pub app: u64,
    pub credentials: u64,
    pub plugins: u64,
    pub client_policy: u64,
}

pub struct AppProjectionQueryHandler<R: AppProjectionRepository> {
    repository: Arc<R>,
}

impl<R: AppProjectionRepository> AppProjectionQueryHandler<R> {
    pub fn new(repository: Arc<R>) -> Self {
        Self { repository }
    }

    /// The versions held for `app_ids`; an app with no projection of any kind is absent.
    pub async fn versions(
        &self,
        app_ids: &[String],
    ) -> Result<HashMap<String, HeldProjectionVersions>> {
        let mut held: HashMap<String, HeldProjectionVersions> = HashMap::new();
        for (app, version) in self.repository.versions(app_ids).await? {
            held.entry(app).or_default().app = version;
        }
        for (app, version) in self.repository.credential_versions(app_ids).await? {
            held.entry(app).or_default().credentials = version;
        }
        for (app, version) in self.repository.plugin_versions(app_ids).await? {
            held.entry(app).or_default().plugins = version;
        }
        for (app, version) in self.repository.client_policy_versions(app_ids).await? {
            held.entry(app).or_default().client_policy = version;
        }
        Ok(held)
    }
}
