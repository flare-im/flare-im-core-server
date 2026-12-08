//! Registry write path: open and verify packages, then the aggregates' rules through the port.
use std::sync::Arc;

use flare_im_core_capability_core::plugin::ProtocolError;
use flare_im_core_capability_core::plugin::package::PluginPackage;
use flare_im_core_capability_core::plugin::signature::PublisherTrustStore;

use crate::domain::aggregate::plugin::{
    AppPluginState, DeploymentRegistration, DeploymentReport, DesiredAppState, DevAppFlag,
    DevRegistered, DevRegistration, NewPluginVersion, PluginDeploymentRecord, PluginRegistryError,
    PluginVersion, PluginVersionDetail, RegistryResult, RunnerAssignment, RunnerIdentity,
    RuntimePatch, VersionStateChange, WebBundleApproval, WebBundleAttachment, WebBundleRef,
};
use crate::domain::ports::plugin_package::{
    PackageError, PackageReference, PackageStaging, PackageUpload, RegistrationEvidence,
};
use crate::domain::write_repo::plugin_registry::{PluginRegistryRepository, PreparedConfig};

pub struct PluginRegistryCommands {
    repository: Arc<dyn PluginRegistryRepository>,
    trust: Arc<PublisherTrustStore>,
    staging: Option<Arc<dyn PackageStaging>>,
}

impl PluginRegistryCommands {
    pub fn new(
        repository: Arc<dyn PluginRegistryRepository>,
        trust: PublisherTrustStore,
        staging: Option<Arc<dyn PackageStaging>>,
    ) -> Self {
        Self {
            repository,
            trust: Arc::new(trust),
            staging,
        }
    }

    /// Verifying hashes up to the whole package, so it stays off the async workers.
    async fn open(&self, package: Vec<u8>) -> RegistryResult<NewPluginVersion> {
        let trust = Arc::clone(&self.trust);
        tokio::task::spawn_blocking(move || {
            PluginPackage::open(&package, &trust)
                .map_err(|error| match error {
                    ProtocolError::InvalidPackage(_) => {
                        PluginRegistryError::Invalid(error.to_string())
                    }
                    _ => PluginRegistryError::Invalid(
                        "plugin publisher signature or manifest is invalid".into(),
                    ),
                })
                .and_then(|package| NewPluginVersion::from_package(&package))
        })
        .await
        .map_err(|_| PluginRegistryError::Unavailable)?
    }

    pub async fn prepare_package(
        &self,
        reference: &PackageReference,
    ) -> Result<PackageUpload, PackageError> {
        self.staging
            .as_ref()
            .ok_or(PackageError::Disabled)?
            .prepare(reference)
            .await
    }

    async fn open_staged(
        &self,
        reference: &PackageReference,
    ) -> Result<NewPluginVersion, PackageError> {
        let bytes = self
            .staging
            .as_ref()
            .ok_or(PackageError::Disabled)?
            .read(reference)
            .await?;
        use sha2::{Digest, Sha256};
        if bytes.len() != reference.size_bytes() as usize
            || hex::encode(Sha256::digest(&bytes)) != reference.sha256()
        {
            return Err(PackageError::ContentMismatch);
        }
        self.open(bytes).await.map_err(PackageError::Registry)
    }

    pub async fn verify_package(
        &self,
        reference: &PackageReference,
    ) -> Result<PluginVersionDetail, PackageError> {
        Ok(self.open_staged(reference).await?.preview())
    }

    pub async fn register_package(
        &self,
        reference: &PackageReference,
        evidence: &RegistrationEvidence,
    ) -> Result<PluginVersionDetail, PackageError> {
        if self.staging.is_none() {
            return Err(PackageError::Disabled);
        }
        if let Some(receipt) = self
            .repository
            .package_registration_receipt(reference, evidence)
            .await
            .map_err(PackageError::Registry)?
        {
            return Ok(receipt);
        }
        let version = self.open_staged(reference).await?;
        self.repository
            .register_version(&version, reference, evidence)
            .await
            .map_err(PackageError::Registry)
    }

    pub async fn staff_write(
        &self,
        command: crate::domain::write_repo::plugin_registry::RegistryStaffWrite,
        evidence: crate::domain::write_repo::plugin_registry::RegistryStaffEvidence,
    ) -> RegistryResult<crate::domain::write_repo::plugin_registry::RegistryStaffOutcome> {
        self.repository.staff_write(command, evidence).await
    }

    pub async fn set_state(
        &self,
        plugin_id: &str,
        plugin_version: &str,
        change: &VersionStateChange,
    ) -> RegistryResult<PluginVersion> {
        self.repository
            .set_version_state(plugin_id, plugin_version, change)
            .await
    }

    /// The platform approved a web bundle of a version (its review passed); see
    /// [`PluginRegistryRepository::attach_web_bundle`].
    pub async fn attach_web_bundle(
        &self,
        approval: &WebBundleApproval,
    ) -> RegistryResult<WebBundleAttachment> {
        self.repository.attach_web_bundle(approval).await
    }

    /// The platform withdrew a web bundle (a security problem): no application serves it again.
    pub async fn withdraw_web_bundle(
        &self,
        bundle: &WebBundleRef,
    ) -> RegistryResult<Option<WebBundleAttachment>> {
        self.repository.withdraw_web_bundle(bundle).await
    }

    pub async fn register_deployment(
        &self,
        registration: &DeploymentRegistration,
    ) -> RegistryResult<PluginDeploymentRecord> {
        self.repository.register_deployment(registration).await
    }

    pub async fn stop_deployment(
        &self,
        deployment_id: &str,
    ) -> RegistryResult<PluginDeploymentRecord> {
        self.repository.stop_deployment(deployment_id).await
    }

    /// A page of the runner's deployments, each with a fresh short-lived address of its package.
    pub async fn runner_assignments(
        &self,
        runner: &RunnerIdentity,
        after: Option<&str>,
        limit: i64,
    ) -> RegistryResult<Vec<RunnerAssignment>> {
        let staging = self.staging.as_ref().ok_or_else(|| {
            PluginRegistryError::Invalid("package staging is not configured".into())
        })?;
        let rows = self
            .repository
            .runner_deployments(runner, after, limit)
            .await?;
        let mut assignments = Vec::with_capacity(rows.len());
        for (row, package_sha256) in rows {
            let package_url = staging
                .download_url(&package_sha256)
                .await
                .map_err(|_| PluginRegistryError::Unavailable)?;
            assignments.push(RunnerAssignment {
                deployment_id: row.deployment_id,
                plugin_id: row.plugin_id,
                plugin_version: row.plugin_version,
                manifest_digest: row.manifest_digest,
                artifact_digest: row.artifact_digest,
                desired: row.desired,
                package_sha256,
                package_url,
            });
        }
        Ok(assignments)
    }

    pub async fn report_deployment(
        &self,
        runner: &RunnerIdentity,
        report: &DeploymentReport,
    ) -> RegistryResult<PluginDeploymentRecord> {
        report.validate()?;
        self.repository.report_deployment(runner, report).await
    }

    pub async fn prepare_config(
        &self,
        desired: &DesiredAppState,
    ) -> RegistryResult<PreparedConfig> {
        self.repository.prepare_config(desired).await
    }

    pub async fn put_config(
        &self,
        desired: &DesiredAppState,
        runtime: Option<RuntimePatch>,
    ) -> RegistryResult<AppPluginState> {
        self.repository.put_config(desired, runtime).await
    }

    /// Unsigned on purpose: the application flag and the development switch stand in for the
    /// publisher signature, so this never reaches the package path.
    pub async fn register_development(
        &self,
        registration: DevRegistration,
    ) -> RegistryResult<DevRegistered> {
        let release = registration.release()?;
        self.repository.register_development(&release).await
    }

    pub async fn flag_development_app(&self, flag: &DevAppFlag) -> RegistryResult<()> {
        self.repository
            .set_development_app(&flag.app_id, flag.development)
            .await
    }
}
