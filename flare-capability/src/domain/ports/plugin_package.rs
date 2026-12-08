use std::collections::HashMap;

pub const MAX_PACKAGE_BYTES: u32 =
    flare_im_core_capability_core::plugin::package::MAX_PACKAGE_BYTES as u32;
pub const UPLOAD_TTL_SECONDS: u32 = 300;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackageReference {
    sha256: String,
    size_bytes: u32,
}

impl PackageReference {
    pub fn new(sha256: String, size_bytes: u32) -> Result<Self, PackageError> {
        if sha256.len() != 64
            || !sha256
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            || !(1..=MAX_PACKAGE_BYTES).contains(&size_bytes)
        {
            return Err(PackageError::InvalidReference);
        }
        Ok(Self { sha256, size_bytes })
    }

    pub fn sha256(&self) -> &str {
        &self.sha256
    }

    pub fn size_bytes(&self) -> u32 {
        self.size_bytes
    }
}

pub struct RegistrationEvidence {
    pub operator: Option<String>,
    pub actor_kind: &'static str,
    pub actor_id: String,
    pub request_id: String,
    pub reason: String,
    pub idempotency_key: String,
}

#[derive(Debug, PartialEq, Eq)]
pub enum PackageError {
    Disabled,
    Unavailable,
    Missing,
    InvalidReference,
    ContentMismatch,
    Registry(crate::domain::aggregate::plugin::PluginRegistryError),
}

pub struct PackageUpload {
    pub url: String,
    pub headers: HashMap<String, String>,
}

#[async_trait::async_trait]
pub trait PackageStaging: Send + Sync {
    async fn prepare(&self, reference: &PackageReference) -> Result<PackageUpload, PackageError>;
    async fn read(&self, reference: &PackageReference) -> Result<Vec<u8>, PackageError>;
    /// A short-lived GET of a registered package, for the runner that runs it. The runner checks
    /// the bytes against the digest and the publisher signature itself.
    async fn download_url(&self, sha256: &str) -> Result<String, PackageError>;
}
