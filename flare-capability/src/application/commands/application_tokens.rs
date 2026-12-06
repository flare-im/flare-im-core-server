use std::sync::Arc;

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{Duration, Utc};
use flare_im_core_contracts::domain::app::is_valid_app_id;
use flare_im_server_runtime::{
    auth::{AppCredential, TokenClaims, token::application::ApplicationTokenSigner},
    error::{ErrorCode, FlareError, Result},
};
use rand::{RngCore, rngs::OsRng};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use uuid::Uuid;

use crate::domain::ports::application_tokens::{
    ApplicationSession, ApplicationTokenRevocationNotice, ApplicationTokenStore, RefreshCredential,
    VerificationKey,
};

pub const ISSUER: &str = "flare-core-application";
pub const AUDIENCE: &str = "flare-core";
pub const TOKEN_USE: &str = "access";
const ACCESS_TTL_SECONDS: u64 = 3600;
const REFRESH_LIFETIME: Duration = Duration::days(30);

pub struct ApplicationTokens {
    store: Arc<dyn ApplicationTokenStore>,
    signer: ApplicationTokenSigner,
    key_id: String,
    credentials: Vec<AppCredential>,
    revocation_notice: Option<Arc<dyn ApplicationTokenRevocationNotice>>,
}

pub struct ExchangeApplicationToken {
    pub app_id: String,
    pub user_id: String,
    pub device_id: String,
    pub ttl_secs: u64,
    pub secret: String,
}

/// A session revocation of one user, as the signed identity context reported it.
pub struct RecordSessionRevocation {
    pub app_id: String,
    pub user_id: String,
    pub session_ids: Vec<String>,
    pub cutoff_ms: i64,
}

pub struct IssuedApplicationTokens {
    pub session: ApplicationSession,
    pub token: String,
    pub expires_at: u64,
    pub refresh_token: String,
    pub refresh_expires_at: u64,
}

impl ApplicationTokens {
    pub fn new(
        store: Arc<dyn ApplicationTokenStore>,
        signer: ApplicationTokenSigner,
        key_id: String,
        credentials: Vec<AppCredential>,
        revocation_notice: Option<Arc<dyn ApplicationTokenRevocationNotice>>,
    ) -> Self {
        Self {
            store,
            signer,
            key_id,
            credentials,
            revocation_notice,
        }
    }

    pub async fn issue(
        &self,
        command: ExchangeApplicationToken,
    ) -> Result<IssuedApplicationTokens> {
        self.authorize(&command.app_id, &command.secret)?;
        if command.user_id.is_empty()
            || command.user_id.len() > 128
            || command.user_id.trim() != command.user_id
            || command.device_id.len() > 128
        {
            return Err(FlareError::localized(
                ErrorCode::InvalidParameter,
                "invalid token subject",
            ));
        }
        let session = ApplicationSession {
            app_id: command.app_id,
            user_id: command.user_id,
            device_id: command.device_id,
            session_id: Uuid::new_v4(),
        };
        let ttl = if command.ttl_secs == 0 {
            ACCESS_TTL_SECONDS
        } else {
            command.ttl_secs.min(ACCESS_TTL_SECONDS)
        };
        let (credential, refresh_token) = self.prepare(session, ttl)?;
        self.store
            .issue(
                &credential,
                &self.verification_key(&credential.session.app_id),
            )
            .await?;
        self.sign(credential, refresh_token, ttl)
    }

    pub async fn refresh(&self, refresh_token: &str) -> Result<IssuedApplicationTokens> {
        if refresh_token.len() != 43 {
            return Err(rejected());
        }
        let digest = digest(refresh_token);
        let session = self
            .store
            .find_refresh(&digest)
            .await?
            .ok_or_else(rejected)?;
        let (credential, refresh_token) = self.prepare(session, ACCESS_TTL_SECONDS)?;
        self.store
            .rotate(
                &digest,
                &credential,
                &self.verification_key(&credential.session.app_id),
            )
            .await?;
        self.sign(credential, refresh_token, ACCESS_TTL_SECONDS)
    }

    pub async fn revoke(&self, app: &str, user: &str, secret: &str) -> Result<()> {
        self.authorize(app, secret)?;
        if user.trim().is_empty() || user.trim() != user || user.len() > 128 {
            return Err(FlareError::localized(
                ErrorCode::InvalidParameter,
                "invalid token subject",
            ));
        }
        self.store
            .revoke(app, ISSUER, user, Duration::hours(1))
            .await?;
        if let Some(notice) = &self.revocation_notice
            && let Err(error) = notice.notify(app, user).await
        {
            tracing::warn!(%error, "application token revocation notice unavailable");
        }
        Ok(())
    }

    pub(crate) fn opening_keys(&self) -> Vec<VerificationKey> {
        self.credentials
            .iter()
            .map(|credential| self.verification_key(&credential.app_id))
            .collect()
    }

    fn verification_key(&self, app: &str) -> VerificationKey {
        VerificationKey {
            app_id: app.into(),
            issuer: ISSUER.into(),
            key_id: self.key_id.clone(),
            audience: AUDIENCE.into(),
            token_use: TOKEN_USE.into(),
            public_key: self.signer.public_key(),
        }
    }

    fn authorize(&self, app: &str, secret: &str) -> Result<()> {
        let authorized = is_valid_app_id(app)
            && self.credentials.iter().any(|credential| {
                credential.app_id == app
                    && bool::from(digest(&credential.secret).ct_eq(&digest(secret)))
            });
        if !authorized {
            return Err(rejected());
        }
        Ok(())
    }

    fn prepare(
        &self,
        session: ApplicationSession,
        ttl: u64,
    ) -> Result<(RefreshCredential, String)> {
        let now = Utc::now();
        let mut bytes = [0; 32];
        OsRng
            .try_fill_bytes(&mut bytes)
            .map_err(|_| FlareError::system("refresh credential generation unavailable"))?;
        let refresh_token = URL_SAFE_NO_PAD.encode(bytes);
        let credential = RefreshCredential {
            digest: digest(&refresh_token),
            session,
            access_id: Uuid::new_v4(),
            access_expires_at: now + Duration::seconds(ttl as i64),
            expires_at: now + REFRESH_LIFETIME,
        };
        Ok((credential, refresh_token))
    }

    fn sign(
        &self,
        credential: RefreshCredential,
        refresh_token: String,
        ttl: u64,
    ) -> Result<IssuedApplicationTokens> {
        let session = credential.session;
        let expires_at = credential.access_expires_at.timestamp() as u64;
        let token = self
            .signer
            .sign(
                TokenClaims {
                    sub: session.user_id.clone(),
                    iss: ISSUER.into(),
                    iat: (expires_at - ttl) as usize,
                    exp: expires_at as usize,
                    jti: credential.access_id.to_string(),
                    device_id: Some(session.device_id.clone()),
                    app_id: Some(session.app_id.clone()),
                    token_use: Some(TOKEN_USE.into()),
                },
                AUDIENCE,
                &session.session_id.to_string(),
            )
            .map_err(|_| FlareError::system("application token signing unavailable"))?;
        Ok(IssuedApplicationTokens {
            session,
            token,
            expires_at,
            refresh_token,
            refresh_expires_at: credential.expires_at.timestamp() as u64,
        })
    }
}

fn digest(value: &str) -> [u8; 32] {
    Sha256::digest(value.as_bytes()).into()
}

fn rejected() -> FlareError {
    FlareError::localized(
        ErrorCode::PermissionDenied,
        "application credential rejected",
    )
}
