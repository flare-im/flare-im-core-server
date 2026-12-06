//! Deployment-wide gateway credential snapshot: paged reads pinned to one version, and a watch.

use std::sync::Arc;

use flare_im_server_runtime::error::Result;

use super::version_watch::watch_version;
use crate::domain::read_repo::{CredentialSnapshotPage, GatewayCredentialReader};

/// Why a snapshot page cannot be served.
#[derive(Debug)]
pub enum CredentialPageError {
    Unavailable,
    /// The caller paged from a version that is no longer current.
    VersionChanged,
}

pub struct GatewayCredentialQueryHandler {
    reader: Arc<dyn GatewayCredentialReader>,
}

impl GatewayCredentialQueryHandler {
    pub fn new(reader: Arc<dyn GatewayCredentialReader>) -> Self {
        Self { reader }
    }

    /// One page after `after_key_id`; with `version` set, only from that same version.
    pub async fn page(
        &self,
        version: Option<u64>,
        after_key_id: &str,
    ) -> std::result::Result<CredentialSnapshotPage, CredentialPageError> {
        let page = self
            .reader
            .page(version, after_key_id)
            .await
            .map_err(|_| CredentialPageError::Unavailable)?;
        if version.is_some_and(|version| version != page.version) {
            return Err(CredentialPageError::VersionChanged);
        }
        Ok(page)
    }

    pub async fn watch(&self, after_version: u64) -> Result<Option<u64>> {
        watch_version(after_version, || self.reader.version()).await
    }
}
