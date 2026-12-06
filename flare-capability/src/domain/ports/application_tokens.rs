use chrono::{DateTime, Utc};
use flare_im_server_runtime::error::Result;
use uuid::Uuid;

#[derive(Clone)]
pub struct ApplicationSession {
    pub app_id: String,
    pub user_id: String,
    pub device_id: String,
    pub session_id: Uuid,
}

pub struct RefreshCredential {
    pub digest: [u8; 32],
    pub session: ApplicationSession,
    pub access_id: Uuid,
    pub access_expires_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

pub struct Revocation {
    pub app_id: String,
    pub issuer: String,
    pub kind: String,
    pub subject: String,
    pub cutoff: i64,
}

pub struct VerificationKey {
    pub app_id: String,
    pub issuer: String,
    pub key_id: String,
    pub audience: String,
    pub token_use: String,
    pub public_key: [u8; 32],
}

/// Why a published Ed25519 verification key is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VerificationKeyError {
    /// Not 32 bytes, or not a point on the curve.
    Invalid,
    /// A small-order point: any signature would verify.
    Weak,
}

impl VerificationKey {
    /// The 32-byte Ed25519 public key a publisher may register: a valid, non-weak curve point.
    pub fn ed25519_public_key(
        bytes: Vec<u8>,
    ) -> std::result::Result<[u8; 32], VerificationKeyError> {
        let public_key: [u8; 32] = bytes
            .try_into()
            .map_err(|_| VerificationKeyError::Invalid)?;
        let key = ed25519_dalek::VerifyingKey::from_bytes(&public_key)
            .map_err(|_| VerificationKeyError::Invalid)?;
        if key.is_weak() {
            return Err(VerificationKeyError::Weak);
        }
        Ok(public_key)
    }
}

pub struct ApplicationMaterial {
    pub version: u64,
    pub keys: Vec<VerificationKey>,
    pub revoked: Vec<Revocation>,
}

#[async_trait::async_trait]
pub trait ApplicationTokenStore: Send + Sync {
    async fn issue(&self, credential: &RefreshCredential, key: &VerificationKey) -> Result<()>;
    async fn find_refresh(&self, digest: &[u8; 32]) -> Result<Option<ApplicationSession>>;
    async fn rotate(
        &self,
        digest: &[u8; 32],
        next: &RefreshCredential,
        key: &VerificationKey,
    ) -> Result<()>;
    async fn revoke(
        &self,
        app: &str,
        issuer: &str,
        user: &str,
        lifetime: chrono::Duration,
    ) -> Result<()>;
    async fn register_key(&self, key: &VerificationKey) -> Result<()>;
    async fn retire_key(&self, app: &str, issuer: &str, key_id: &str) -> Result<()>;
    async fn record_session_revocation(
        &self,
        app: &str,
        user: &str,
        sessions: &[String],
        cutoff_ms: i64,
    ) -> Result<()>;
    async fn material(&self) -> Result<ApplicationMaterial>;
    async fn current_version(&self) -> Result<u64>;
}

#[async_trait::async_trait]
pub trait ApplicationTokenRevocationNotice: Send + Sync {
    async fn notify(&self, app_id: &str, user_id: &str) -> Result<()>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_strong_32_byte_point_is_a_verification_key() {
        let strong = ed25519_dalek::SigningKey::from_bytes(&[7; 32])
            .verifying_key()
            .to_bytes();
        assert_eq!(
            VerificationKey::ed25519_public_key(strong.to_vec()),
            Ok(strong)
        );
        assert_eq!(
            VerificationKey::ed25519_public_key(vec![1; 31]),
            Err(VerificationKeyError::Invalid)
        );
        // The identity point has order one.
        let mut identity = [0u8; 32];
        identity[0] = 1;
        assert_eq!(
            VerificationKey::ed25519_public_key(identity.to_vec()),
            Err(VerificationKeyError::Weak)
        );
    }
}
