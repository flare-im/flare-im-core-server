//! Application token material: the verification keys and revocations publishers project into
//! Core, and the snapshot and watch the access gateways read them through.

use std::sync::Arc;

use flare_im_server_runtime::error::Result;

use crate::application::commands::application_tokens::RecordSessionRevocation;
use crate::application::handlers::query::version_watch::watch_version;
use crate::domain::ports::application_tokens::{
    ApplicationMaterial, ApplicationTokenStore, VerificationKey,
};

/// Every projection command answers with the material version it left behind.
pub struct ApplicationTokenMaterialHandler {
    store: Arc<dyn ApplicationTokenStore>,
}

impl ApplicationTokenMaterialHandler {
    pub fn new(store: Arc<dyn ApplicationTokenStore>) -> Self {
        Self { store }
    }

    pub async fn material(&self) -> Result<ApplicationMaterial> {
        self.store.material().await
    }

    /// `None` when the version could not be read before the watch deadline.
    pub async fn watch(&self, after_version: u64) -> Result<Option<u64>> {
        watch_version(after_version, || self.store.current_version()).await
    }

    /// A conflict (`HttpConflict`) means the key is already registered or was retired.
    pub async fn register_key(&self, key: &VerificationKey) -> Result<u64> {
        self.store.register_key(key).await?;
        self.store.current_version().await
    }

    pub async fn retire_key(&self, app_id: &str, issuer: &str, key_id: &str) -> Result<u64> {
        self.store.retire_key(app_id, issuer, key_id).await?;
        self.store.current_version().await
    }

    pub async fn record_session_revocation(
        &self,
        command: &RecordSessionRevocation,
    ) -> Result<u64> {
        self.store
            .record_session_revocation(
                &command.app_id,
                &command.user_id,
                &command.session_ids,
                command.cutoff_ms,
            )
            .await?;
        self.store.current_version().await
    }
}
