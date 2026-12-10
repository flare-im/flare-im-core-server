//! Control-plane projections into Core: apps, client policy, credentials and plugin
//! authorizations, each applied idempotently by version.

use std::sync::Arc;

use flare_im_core_capability_core::plugin::runtime::PluginProjection;
use flare_im_core_service_kit::app_notice::PLUGIN_CATALOG_TOPIC;
use flare_im_server_runtime::auth::credential_snapshot::CredentialSnapshot;
use flare_im_server_runtime::error::Result;

use crate::application::handlers::command::plugin_reconcile::ReconcileSignal;
use crate::domain::aggregate::app_projection::renews_plugin_lease;
use crate::domain::aggregate::{AppProjectionOutcome, AppProjectionRecord, ClientPolicyRecord};
use crate::domain::ports::app_notice::AppNotices;
use crate::domain::write_repo::AppProjectionRepository;

/// An older or equal version is not an error: it answers `accepted = false` with the local
/// version, from which the control plane decides whether to push again.
pub struct AppProjectionHandler<R: AppProjectionRepository> {
    repository: Arc<R>,
    notices: Option<Arc<dyn AppNotices>>,
    reconcile: Option<Arc<ReconcileSignal>>,
}

impl<R: AppProjectionRepository> AppProjectionHandler<R> {
    pub fn new(repository: Arc<R>) -> Self {
        Self {
            repository,
            notices: None,
            reconcile: None,
        }
    }

    /// Woken by an accepted plugin projection, so a change does not wait for the next tick.
    pub fn with_reconcile_signal(mut self, signal: Option<Arc<ReconcileSignal>>) -> Self {
        self.reconcile = signal;
        self
    }

    /// Where accepted plugin projections are announced (none: clients refresh on their own).
    pub fn with_notices(mut self, notices: Option<Arc<dyn AppNotices>>) -> Self {
        self.notices = notices;
        self
    }

    pub async fn replace_plugins(
        &self,
        snapshot: &PluginProjection,
    ) -> Result<AppProjectionOutcome> {
        let (outcome, previous) = self.repository.replace_plugins(snapshot).await?;
        if outcome.accepted
            && let Some(signal) = &self.reconcile
        {
            signal.wake();
        }
        // Committed above. An older or equal version changes nothing and says nothing; nor
        // does a lease renewal, or every client would re-read the catalog every few seconds.
        if outcome.accepted
            && !previous.is_some_and(|stored| renews_plugin_lease(&stored, snapshot))
            && let Some(notices) = &self.notices
            && let Err(error) = notices
                .publish(&snapshot.app_id, PLUGIN_CATALOG_TOPIC, snapshot.version)
                .await
        {
            // Best effort: clients that miss it refresh their catalog on reconnect.
            tracing::warn!(%error, app_id = %snapshot.app_id, "plugin catalog notice not published");
        }
        Ok(outcome)
    }

    pub async fn replace_credentials(
        &self,
        snapshot: &CredentialSnapshot,
    ) -> Result<AppProjectionOutcome> {
        self.repository.replace_credentials(snapshot).await
    }

    pub async fn apply_client_policy(
        &self,
        record: &ClientPolicyRecord,
    ) -> Result<AppProjectionOutcome> {
        let outcome = self.repository.upsert_client_policy(record).await?;
        if outcome.accepted {
            tracing::info!(
                app_id = %record.app_id,
                version = record.version,
                access_serial = record.access_serial,
                release_generation = record.release_generation,
                "client policy projection applied"
            );
        } else {
            tracing::debug!(
                app_id = %record.app_id,
                incoming_version = record.version,
                current_version = outcome.current_version,
                "client policy projection ignored: not newer than local"
            );
        }
        Ok(outcome)
    }

    pub async fn apply_app(&self, record: &AppProjectionRecord) -> Result<AppProjectionOutcome> {
        let outcome = self.repository.upsert_if_newer(record).await?;
        if outcome.accepted {
            tracing::info!(
                app_id = %record.app_id,
                status = record.status.as_str(),
                version = record.version,
                "app projection applied"
            );
        } else {
            tracing::debug!(
                app_id = %record.app_id,
                incoming_version = record.version,
                current_version = outcome.current_version,
                "app projection ignored: not newer than local"
            );
        }
        Ok(outcome)
    }
}
