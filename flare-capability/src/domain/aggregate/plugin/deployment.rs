//! `PluginDeployment`: the operator's shared service for one version. Its identity (id, release,
//! digests) is immutable. A released deployment names the runner pool that runs it; a runner of
//! the pool claims it and reports where it serves, its phase and its runtime key. A development
//! deployment has no pool: the developer registers its address and key.
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};

use super::PluginRegistryError;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginDeploymentRecord {
    pub deployment_id: String,
    pub plugin_id: String,
    pub plugin_version: String,
    pub manifest_digest: String,
    pub artifact_digest: String,
    pub pool: Option<String>,
    pub runner: Option<String>,
    pub desired: DeploymentDesired,
    pub phase: DeploymentPhase,
    pub failure: Option<String>,
    /// Where Core reaches it; `None` until its runner reports it serving.
    pub grpc_authority: Option<String>,
    /// Base64 of the Ed25519 public key its runtime credential signs with; the key id is the
    /// deployment id.
    pub runtime_public_key: Option<String>,
    pub reported_at: Option<i64>,
    pub healthy_until_ms: i64,
    pub last_error: Option<String>,
    pub created_at: i64,
}

impl PluginDeploymentRecord {
    /// Whether Core may route to it: wanted, and its address known.
    pub fn serving_authority(&self) -> Option<&str> {
        (self.desired == DeploymentDesired::Running)
            .then_some(self.grpc_authority.as_deref())
            .flatten()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeploymentDesired {
    Running,
    Stopped,
}

impl DeploymentDesired {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Stopped => "stopped",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "running" => Some(Self::Running),
            "stopped" => Some(Self::Stopped),
            _ => None,
        }
    }
}

/// A runner's convergence phase; `failed` carries its reason in `failure`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeploymentPhase {
    Pending,
    Fetching,
    Provisioning,
    Migrating,
    Starting,
    Running,
    Draining,
    Stopped,
    Failed,
}

impl DeploymentPhase {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Fetching => "fetching",
            Self::Provisioning => "provisioning",
            Self::Migrating => "migrating",
            Self::Starting => "starting",
            Self::Running => "running",
            Self::Draining => "draining",
            Self::Stopped => "stopped",
            Self::Failed => "failed",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        [
            Self::Pending,
            Self::Fetching,
            Self::Provisioning,
            Self::Migrating,
            Self::Starting,
            Self::Running,
            Self::Draining,
            Self::Stopped,
            Self::Failed,
        ]
        .into_iter()
        .find(|phase| phase.as_str() == value)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeploymentRegistration {
    pub deployment_id: String,
    pub plugin_id: String,
    pub plugin_version: String,
    pub pool: String,
}

impl DeploymentRegistration {
    pub fn validate(&self) -> Result<(), PluginRegistryError> {
        if !valid_deployment_id(&self.deployment_id) || self.deployment_id.contains(':') {
            // It is also the id of the deployment's runtime key.
            return Err(PluginRegistryError::Invalid(
                "a deployment id is letters, digits, `.`, `-` and `_`".into(),
            ));
        }
        if !valid_pool(&self.pool) {
            return Err(PluginRegistryError::Invalid("invalid runner pool".into()));
        }
        Ok(())
    }
}

pub fn valid_deployment_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b':'))
}

pub fn valid_pool(pool: &str) -> bool {
    let bytes = pool.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 64
        && bytes[0].is_ascii_lowercase() | bytes[0].is_ascii_digit()
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

/// A runner, as the operator named it in its issuer grant: subject `runner:<pool>:<name>`. The
/// pool comes from the operator's configuration, never from what the runner says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunnerIdentity {
    pub subject: String,
    pub pool: String,
}

impl RunnerIdentity {
    pub fn from_subject(subject: &str) -> Option<Self> {
        let rest = subject.strip_prefix("runner:")?;
        let (pool, name) = rest.split_once(':')?;
        (valid_pool(pool)
            && !name.is_empty()
            && subject.len() <= 160
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.')))
        .then(|| Self {
            subject: subject.to_owned(),
            pool: pool.to_owned(),
        })
    }
}

/// What a runner learned about one of its deployments.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeploymentReport {
    pub deployment_id: String,
    pub phase: DeploymentPhase,
    #[serde(default)]
    pub grpc_authority: Option<String>,
    #[serde(default)]
    pub runtime_public_key: Option<String>,
    #[serde(default)]
    pub failure: Option<String>,
}

impl DeploymentReport {
    pub fn validate(&self) -> Result<(), PluginRegistryError> {
        let invalid = |reason: &str| Err(PluginRegistryError::Invalid(reason.into()));
        if !valid_deployment_id(&self.deployment_id) {
            return invalid("invalid deployment id");
        }
        if self.phase == DeploymentPhase::Pending {
            return invalid("a runner does not report pending");
        }
        if let Some(authority) = &self.grpc_authority
            && !flare_im_core_capability_core::plugin::runtime::valid_grpc_authority(authority)
        {
            return invalid("invalid grpc authority");
        }
        if self.phase == DeploymentPhase::Running
            && (self.grpc_authority.is_none() || self.runtime_public_key.is_none())
        {
            return invalid("a running deployment reports its address and runtime key");
        }
        if let Some(key) = &self.runtime_public_key
            && !valid_public_key(key)
        {
            return invalid("runtime public key is not 32 bytes of base64");
        }
        if self
            .failure
            .as_ref()
            .is_some_and(|failure| failure.len() > 2048)
            || (self.phase == DeploymentPhase::Failed) != self.failure.is_some()
        {
            return invalid("a failure, and only a failure, carries a reason");
        }
        Ok(())
    }
}

pub fn valid_public_key(value: &str) -> bool {
    STANDARD.decode(value).is_ok_and(|key| key.len() == 32)
}

/// One deployment a runner should converge, with a short-lived address of its signed package.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunnerAssignment {
    pub deployment_id: String,
    pub plugin_id: String,
    pub plugin_version: String,
    pub manifest_digest: String,
    pub artifact_digest: String,
    pub desired: DeploymentDesired,
    pub package_sha256: String,
    pub package_url: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeploymentFilter {
    pub deployment_id: Option<String>,
    pub plugin_id: Option<String>,
    pub plugin_version: Option<String>,
    pub manifest_digest: Option<String>,
    pub limit: Option<i64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_runner_is_named_by_its_operator_grant() {
        let runner = RunnerIdentity::from_subject("runner:default:host-1").unwrap();
        assert_eq!(runner.pool, "default");
        for subject in [
            "runner:Default:host-1",
            "runner:default:",
            "runner::host",
            "worker:default:host",
            "runner:default:host/1",
        ] {
            assert!(RunnerIdentity::from_subject(subject).is_none(), "{subject}");
        }
    }

    #[test]
    fn a_report_says_where_a_running_deployment_serves() {
        let key = STANDARD.encode([7u8; 32]);
        let report = |phase, authority: Option<&str>, failure: Option<&str>| DeploymentReport {
            deployment_id: "dep-1".into(),
            phase,
            grpc_authority: authority.map(Into::into),
            runtime_public_key: Some(key.clone()),
            failure: failure.map(Into::into),
        };
        assert!(
            report(DeploymentPhase::Running, Some("http://relay:17901"), None)
                .validate()
                .is_ok()
        );
        assert!(
            report(DeploymentPhase::Running, None, None)
                .validate()
                .is_err()
        );
        assert!(
            report(DeploymentPhase::Failed, None, None)
                .validate()
                .is_err()
        );
        assert!(
            report(DeploymentPhase::Failed, None, Some("migration failed"))
                .validate()
                .is_ok()
        );
        assert!(
            report(DeploymentPhase::Running, Some("relay:1"), None)
                .validate()
                .is_err()
        );
        assert!(
            report(DeploymentPhase::Pending, None, None)
                .validate()
                .is_err()
        );
    }

    #[test]
    fn pools_are_short_lowercase_names() {
        assert!(valid_pool("default"));
        assert!(valid_pool("media-1"));
        assert!(!valid_pool("-media"));
        assert!(!valid_pool("Media"));
        assert!(!valid_pool(""));
    }
}
