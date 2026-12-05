use std::sync::Arc;

use chrono::{Duration, Utc};
use flare_im_core_service_kit::application_token_watch::MAX_APPLICATION_TOKEN_TTL_SECONDS;
use flare_im_server_runtime::error::{ErrorCode, FlareError, Result};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::domain::ports::application_tokens::{
    ApplicationMaterial, ApplicationSession, ApplicationTokenStore, RefreshCredential, Revocation,
    VerificationKey,
};

pub struct PostgresApplicationTokens(pub Arc<PgPool>);

#[async_trait::async_trait]
impl ApplicationTokenStore for PostgresApplicationTokens {
    async fn issue(&self, credential: &RefreshCredential, key: &VerificationKey) -> Result<()> {
        let mut tx = self.0.begin().await.map_err(storage)?;
        admission(
            &mut tx,
            &credential.session.app_id,
            &credential.session.user_id,
        )
        .await?;
        require_published_key(&mut tx, key).await?;
        insert(&mut tx, credential).await?;
        tx.commit().await.map_err(storage)
    }

    async fn find_refresh(&self, digest: &[u8; 32]) -> Result<Option<ApplicationSession>> {
        let row: Option<(String, String, String, Uuid)> = sqlx::query_as(
            "SELECT app_id, user_id, device_id, session_id
             FROM application_refresh_credentials WHERE digest = $1 AND expires_at > NOW()",
        )
        .bind(digest.as_slice())
        .fetch_optional(self.0.as_ref())
        .await
        .map_err(storage)?;
        Ok(row.map(
            |(app_id, user_id, device_id, session_id)| ApplicationSession {
                app_id,
                user_id,
                device_id,
                session_id,
            },
        ))
    }

    async fn rotate(
        &self,
        digest: &[u8; 32],
        next: &RefreshCredential,
        key: &VerificationKey,
    ) -> Result<()> {
        let mut tx = self.0.begin().await.map_err(storage)?;
        let session = &next.session;
        admission(&mut tx, &session.app_id, &session.user_id).await?;
        require_published_key(&mut tx, key).await?;
        let revoked: Option<(Uuid, chrono::DateTime<chrono::Utc>)> = sqlx::query_as(
            "DELETE FROM application_refresh_credentials
             WHERE digest = $1 AND session_id = $2 AND expires_at > NOW()
             RETURNING access_id, access_expires_at",
        )
        .bind(digest.as_slice())
        .bind(session.session_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(storage)?;
        let Some((id, expires_at)) = revoked else {
            return Err(FlareError::localized(
                ErrorCode::PermissionDenied,
                "refresh credential rejected",
            ));
        };
        insert(&mut tx, next).await?;
        sqlx::query(
            "INSERT INTO application_token_revocations(app_id, issuer, kind, subject, cutoff, expires_at)
             VALUES ($1, $2, 'token', $3, 0, $4)",
        )
        .bind(&session.app_id)
        .bind(&key.issuer)
        .bind(id.to_string())
        .bind(expires_at)
        .execute(&mut *tx)
        .await
        .map_err(storage)?;
        tx.commit().await.map_err(storage)
    }

    async fn revoke(&self, app: &str, issuer: &str, user: &str, lifetime: Duration) -> Result<()> {
        let mut tx = self.0.begin().await.map_err(storage)?;
        lock_user(&mut tx, app, user).await?;
        sqlx::query(
            "DELETE FROM application_refresh_credentials WHERE app_id = $1 AND user_id = $2",
        )
        .bind(app)
        .bind(user)
        .execute(&mut *tx)
        .await
        .map_err(storage)?;
        let now = chrono::Utc::now();
        sqlx::query(
            "INSERT INTO application_token_revocations(app_id, issuer, kind, subject, cutoff, expires_at)
             VALUES ($1, $2, 'user', $3, $4, $5)
             ON CONFLICT (app_id, issuer, kind, subject) DO UPDATE SET
                 cutoff = GREATEST(application_token_revocations.cutoff, EXCLUDED.cutoff),
                 expires_at = GREATEST(application_token_revocations.expires_at, EXCLUDED.expires_at)",
        )
        .bind(app).bind(issuer).bind(user).bind(now.timestamp()).bind(now + lifetime)
        .execute(&mut *tx).await.map_err(storage)?;
        tx.commit().await.map_err(storage)
    }

    async fn register_key(&self, key: &VerificationKey) -> Result<()> {
        let mut tx = self.0.begin().await.map_err(storage)?;
        register_key(&mut tx, key).await?;
        tx.commit().await.map_err(storage)
    }

    async fn retire_key(&self, app: &str, issuer: &str, key_id: &str) -> Result<()> {
        sqlx::query(
            "INSERT INTO application_verification_keys(app_id, issuer, key_id, audience, token_use, public_key, retired)
             VALUES ($1, $2, $3, '', '', ''::bytea, true)
             ON CONFLICT (app_id, issuer, key_id) DO UPDATE SET retired = true
             WHERE NOT application_verification_keys.retired",
        ).bind(app).bind(issuer).bind(key_id).execute(self.0.as_ref()).await.map_err(storage)?;
        Ok(())
    }

    async fn record_session_revocation(
        &self,
        app: &str,
        user: &str,
        sessions: &[String],
        cutoff_ms: i64,
    ) -> Result<()> {
        let cutoff = chrono::DateTime::from_timestamp_millis(cutoff_ms).ok_or_else(|| {
            FlareError::localized(ErrorCode::InvalidParameter, "invalid revocation cutoff")
        })?;
        let expires = cutoff + Duration::seconds(MAX_APPLICATION_TOKEN_TTL_SECONDS + 60);
        if expires <= Utc::now() {
            return Ok(());
        }
        sqlx::query(
            "INSERT INTO application_token_revocations(app_id, issuer, kind, subject, cutoff, expires_at)
             SELECT $1, '', 'session', sid, 0, $5 FROM unnest($2::text[]) sid
             UNION SELECT $1, '', 'unbound_user', $3, $4::bigint, $5::timestamptz
             ON CONFLICT (app_id, issuer, kind, subject) DO UPDATE SET
                 cutoff = GREATEST(application_token_revocations.cutoff, EXCLUDED.cutoff),
                 expires_at = GREATEST(application_token_revocations.expires_at, EXCLUDED.expires_at)
             WHERE application_token_revocations.cutoff < EXCLUDED.cutoff
                OR application_token_revocations.expires_at < EXCLUDED.expires_at",
        ).bind(app).bind(sessions).bind(user).bind(cutoff.timestamp()).bind(expires)
            .execute(self.0.as_ref()).await.map_err(storage)?;
        Ok(())
    }

    async fn material(&self) -> Result<ApplicationMaterial> {
        let mut tx = self.0.begin().await.map_err(storage)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
        let version: i64 = sqlx::query_scalar(VERSION_QUERY)
            .fetch_one(&mut *tx)
            .await
            .map_err(storage)?;
        let keys = read_keys(&mut tx).await?;
        let revoked: Vec<(String, String, String, String, i64)> = sqlx::query_as(
            "SELECT app_id, issuer, kind, subject, cutoff FROM application_token_revocations
             WHERE expires_at > NOW() ORDER BY app_id, issuer, kind, subject",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(storage)?;
        tx.commit().await.map_err(storage)?;
        Ok(ApplicationMaterial {
            version: version as u64,
            keys,
            revoked: revoked
                .into_iter()
                .map(|(app_id, issuer, kind, subject, cutoff)| Revocation {
                    app_id,
                    issuer,
                    kind,
                    subject,
                    cutoff,
                })
                .collect(),
        })
    }

    async fn current_version(&self) -> Result<u64> {
        let version: i64 = sqlx::query_scalar(VERSION_QUERY)
            .fetch_one(self.0.as_ref())
            .await
            .map_err(storage)?;
        Ok(version as u64)
    }
}

async fn read_keys(tx: &mut Transaction<'_, Postgres>) -> Result<Vec<VerificationKey>> {
    let rows: Vec<(String, String, String, String, String, Vec<u8>)> = sqlx::query_as(
        "SELECT k.app_id, k.issuer, k.key_id, k.audience, k.token_use, k.public_key
         FROM application_verification_keys k JOIN apps a ON a.app_id = k.app_id
         WHERE a.status = 'active' AND NOT k.retired ORDER BY k.app_id, k.issuer, k.key_id",
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(storage)?;
    rows.into_iter()
        .map(
            |(app_id, issuer, key_id, audience, token_use, public_key)| {
                Ok(VerificationKey {
                    app_id,
                    issuer,
                    key_id,
                    audience,
                    token_use,
                    public_key: public_key
                        .try_into()
                        .map_err(|_| FlareError::system("invalid stored verification key"))?,
                })
            },
        )
        .collect()
}

pub(super) async fn register_key(
    tx: &mut Transaction<'_, Postgres>,
    key: &VerificationKey,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO application_verification_keys(app_id, issuer, key_id, audience, token_use, public_key)
         VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING",
    ).bind(&key.app_id).bind(&key.issuer).bind(&key.key_id).bind(&key.audience)
        .bind(&key.token_use).bind(key.public_key.as_slice())
        .execute(&mut **tx).await.map_err(storage)?;
    require_published_key(tx, key).await
}

async fn require_published_key(
    tx: &mut Transaction<'_, Postgres>,
    key: &VerificationKey,
) -> Result<()> {
    let matches: Option<bool> = sqlx::query_scalar(
        "SELECT NOT retired AND audience = $4 AND token_use = $5 AND public_key = $6
         FROM application_verification_keys WHERE app_id = $1 AND issuer = $2 AND key_id = $3 FOR SHARE",
    ).bind(&key.app_id).bind(&key.issuer).bind(&key.key_id).bind(&key.audience)
        .bind(&key.token_use).bind(key.public_key.as_slice())
        .fetch_optional(&mut **tx).await.map_err(storage)?;
    match matches {
        Some(true) => Ok(()),
        Some(false) => Err(FlareError::localized(
            ErrorCode::HttpConflict,
            "verification key differs or is retired",
        )),
        None => Err(FlareError::localized(
            ErrorCode::ServiceUnavailable,
            "application signing key has not been published",
        )),
    }
}

const VERSION_QUERY: &str = "SELECT version FROM application_token_version WHERE singleton";

fn storage(_: sqlx::Error) -> FlareError {
    FlareError::system("application token store unavailable")
}

async fn lock_user(tx: &mut Transaction<'_, Postgres>, app: &str, user: &str) -> Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1 || chr(31) || $2, 0))")
        .bind(app)
        .bind(user)
        .execute(&mut **tx)
        .await
        .map_err(storage)?;
    Ok(())
}

async fn admission(tx: &mut Transaction<'_, Postgres>, app: &str, user: &str) -> Result<()> {
    lock_user(tx, app, user).await?;
    let status: Option<String> =
        sqlx::query_scalar("SELECT status FROM apps WHERE app_id = $1 FOR SHARE")
            .bind(app)
            .fetch_optional(&mut **tx)
            .await
            .map_err(storage)?;
    if status.as_deref() != Some("active") {
        return Err(FlareError::localized(
            ErrorCode::PermissionDenied,
            "application inactive",
        ));
    }
    Ok(())
}

async fn insert(tx: &mut Transaction<'_, Postgres>, value: &RefreshCredential) -> Result<()> {
    let session = &value.session;
    sqlx::query(
        "INSERT INTO application_refresh_credentials
         (digest, app_id, user_id, device_id, session_id, access_id, access_expires_at, expires_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
    )
    .bind(value.digest.as_slice())
    .bind(&session.app_id)
    .bind(&session.user_id)
    .bind(&session.device_id)
    .bind(session.session_id)
    .bind(value.access_id)
    .bind(value.access_expires_at)
    .bind(value.expires_at)
    .execute(&mut **tx)
    .await
    .map_err(storage)?;
    Ok(())
}
