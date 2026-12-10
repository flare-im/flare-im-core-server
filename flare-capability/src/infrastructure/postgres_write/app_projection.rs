//! `apps` 表的投影仓储（与 `initial/schema.sql` 第 1 节对齐）。
//!
//! 写入是一条带 `WHERE apps.version < EXCLUDED.version` 的 upsert：版本比较与写入在同一条
//! 语句里完成，并发重推同一应用也不会回退版本。

use std::sync::Arc;

use flare_im_core_contracts::domain::app::{AppQuota, AppStatus};
use flare_im_server_runtime::auth::credential_snapshot::CredentialSnapshot;
use flare_im_server_runtime::error::{ErrorCode, Result, map_infra_error};
use sqlx::{PgPool, Row};

use super::application_tokens::register_key;

use crate::domain::aggregate::{AppProjectionOutcome, AppProjectionRecord, AppRuntimeView};
use crate::domain::ports::application_tokens::VerificationKey;
use crate::domain::read_repo::AppRuntimeReader;
use crate::domain::write_repo::AppProjectionRepository;

pub struct PostgresAppProjectionRepository {
    pool: Arc<PgPool>,
    opening_keys: Vec<VerificationKey>,
}

impl PostgresAppProjectionRepository {
    pub fn new(pool: Arc<PgPool>) -> Self {
        Self {
            pool,
            opening_keys: Vec::new(),
        }
    }

    pub(crate) fn with_opening_keys(mut self, keys: Vec<VerificationKey>) -> Self {
        self.opening_keys = keys;
        self
    }
}

#[async_trait::async_trait]
impl AppProjectionRepository for PostgresAppProjectionRepository {
    async fn replace_plugins(
        &self,
        projection: &flare_im_core_capability_core::plugin::runtime::PluginProjection,
    ) -> Result<(
        AppProjectionOutcome,
        Option<flare_im_core_capability_core::plugin::runtime::PluginProjection>,
    )> {
        crate::infrastructure::postgres_read::plugin_authorization::PostgresPluginAuthorization::new(self.pool.clone())
            .replace(projection)
            .await
    }
    async fn plugin_versions(&self, app_ids: &[String]) -> Result<Vec<(String, u64)>> {
        crate::infrastructure::postgres_read::plugin_authorization::PostgresPluginAuthorization::new(self.pool.clone())
            .versions(app_ids)
            .await
    }
    async fn replace_credentials(&self, p: &CredentialSnapshot) -> Result<AppProjectionOutcome> {
        // Never surface SQL row/detail text (it can contain credential material).
        let unavailable = |_| {
            flare_im_server_runtime::error::FlareError::system(
                "credential projection storage unavailable",
            )
        };
        let mut tx = self.pool.begin().await.map_err(unavailable)?;
        let written: Option<i64> = sqlx::query_scalar(
            "INSERT INTO credential_projection_versions(app_id,version,projected_at) VALUES($1,$2,NOW()) \
             ON CONFLICT(app_id) DO UPDATE SET version=EXCLUDED.version,projected_at=NOW() \
             WHERE credential_projection_versions.version<EXCLUDED.version RETURNING version"
        ).bind(p.app_id()).bind(p.version()).fetch_optional(&mut *tx).await.map_err(unavailable)?;
        if written.is_none() {
            let current: i64 = sqlx::query_scalar(
                "SELECT version FROM credential_projection_versions WHERE app_id=$1",
            )
            .bind(p.app_id())
            .fetch_one(&mut *tx)
            .await
            .map_err(unavailable)?;
            tx.rollback().await.map_err(unavailable)?;
            return Ok(AppProjectionOutcome {
                accepted: false,
                current_version: current as u64,
            });
        }
        sqlx::query("DELETE FROM credential_keys WHERE app_id=$1")
            .bind(p.app_id())
            .execute(&mut *tx)
            .await
            .map_err(unavailable)?;
        for key in p.keys() {
            let payload = serde_json::to_value(key).map_err(|_| {
                flare_im_server_runtime::error::FlareError::system(
                    "credential storage encoding failed",
                )
            })?;
            // Global key_id uniqueness refuses collisions instead of transferring
            // another application's grant. The entire version/key TX rolls back.
            sqlx::query("INSERT INTO credential_keys(key_id,app_id,payload) VALUES($1,$2,$3)")
                .bind(&key.key_id)
                .bind(p.app_id())
                .bind(payload)
                .execute(&mut *tx)
                .await
                .map_err(unavailable)?;
        }
        tx.commit().await.map_err(unavailable)?;
        Ok(AppProjectionOutcome {
            accepted: true,
            current_version: p.version() as u64,
        })
    }

    async fn upsert_client_policy(
        &self,
        record: &crate::domain::aggregate::ClientPolicyRecord,
    ) -> Result<AppProjectionOutcome> {
        crate::infrastructure::postgres_write::client_policy::PostgresClientPolicy {
            pool: self.pool.clone(),
        }
        .upsert_if_newer(record)
        .await
    }

    async fn client_policy_versions(&self, app_ids: &[String]) -> Result<Vec<(String, u64)>> {
        crate::infrastructure::postgres_write::client_policy::PostgresClientPolicy {
            pool: self.pool.clone(),
        }
        .versions(app_ids)
        .await
    }

    async fn credential_versions(&self, app_ids: &[String]) -> Result<Vec<(String, u64)>> {
        let rows=sqlx::query("SELECT app_id,version FROM credential_projection_versions WHERE cardinality($1::text[])=0 OR app_id=ANY($1) ORDER BY app_id")
            .bind(app_ids).fetch_all(&*self.pool).await
            .map_err(|_| flare_im_server_runtime::error::FlareError::system("credential version storage unavailable"))?;
        Ok(rows
            .into_iter()
            .map(|row| (row.get("app_id"), row.get::<i64, _>("version") as u64))
            .collect())
    }

    async fn upsert_if_newer(&self, record: &AppProjectionRecord) -> Result<AppProjectionOutcome> {
        let unavailable = |_| {
            flare_im_server_runtime::error::FlareError::system("app projection storage unavailable")
        };
        let mut tx = self.pool.begin().await.map_err(unavailable)?;
        let mut opening_key = self
            .opening_keys
            .iter()
            .find(|key| key.app_id == record.app_id);
        if opening_key.is_some() {
            // Serialize openings of a configured app across Capability replicas.
            sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 729153))")
                .bind(&record.app_id)
                .execute(&mut *tx)
                .await
                .map_err(unavailable)?;
            let exists: bool =
                sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM apps WHERE app_id = $1)")
                    .bind(&record.app_id)
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(unavailable)?;
            if exists {
                opening_key = None;
            }
        }
        let incoming = i64::try_from(record.version).unwrap_or(i64::MAX);
        let written: Option<i64> = sqlx::query_scalar(
            r#"
            INSERT INTO apps (app_id, name, status, config, quota, version, projected_at, updated_at)
            VALUES ($1, $2, $3, $4::jsonb, $5::jsonb, $6, NOW(), NOW())
            ON CONFLICT (app_id) DO UPDATE SET
                name = EXCLUDED.name,
                status = EXCLUDED.status,
                config = EXCLUDED.config,
                quota = EXCLUDED.quota,
                version = EXCLUDED.version,
                projected_at = NOW(),
                updated_at = NOW()
            WHERE apps.version < EXCLUDED.version
            RETURNING version
            "#,
        )
        .bind(&record.app_id)
        .bind(&record.name)
        .bind(record.status.as_str())
        .bind(&record.settings_json)
        .bind(record.quota_json())
        .bind(incoming)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "Failed to upsert app projection"))?;

        if let Some(version) = written {
            if let Some(key) = opening_key {
                register_key(&mut tx, key).await?;
            }
            tx.commit().await.map_err(unavailable)?;
            return Ok(AppProjectionOutcome {
                accepted: true,
                current_version: u64::try_from(version).unwrap_or(0),
            });
        }

        let current: Option<i64> = sqlx::query_scalar("SELECT version FROM apps WHERE app_id = $1")
            .bind(&record.app_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| {
                map_infra_error(e, ErrorCode::DatabaseError, "Failed to read app version")
            })?;
        tx.commit().await.map_err(unavailable)?;
        Ok(AppProjectionOutcome {
            accepted: false,
            current_version: current.and_then(|v| u64::try_from(v).ok()).unwrap_or(0),
        })
    }

    async fn versions(&self, app_ids: &[String]) -> Result<Vec<(String, u64)>> {
        let rows = if app_ids.is_empty() {
            sqlx::query("SELECT app_id, version FROM apps ORDER BY app_id")
                .fetch_all(&*self.pool)
                .await
        } else {
            sqlx::query("SELECT app_id, version FROM apps WHERE app_id = ANY($1) ORDER BY app_id")
                .bind(app_ids)
                .fetch_all(&*self.pool)
                .await
        }
        .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "Failed to list app versions"))?;

        Ok(rows
            .into_iter()
            .map(|row| {
                let version: i64 = row.get("version");
                (row.get("app_id"), u64::try_from(version).unwrap_or(0))
            })
            .collect())
    }
}

#[async_trait::async_trait]
impl AppRuntimeReader for PostgresAppProjectionRepository {
    async fn app_runtime(&self, app_id: &str) -> Result<Option<AppRuntimeView>> {
        let row = sqlx::query(
            r#"
            SELECT app_id, name, status,
                   COALESCE(config, '{}'::jsonb)::text AS settings_json,
                   COALESCE(quota, '{}'::jsonb)::text AS quota_json,
                   version, projected_at, updated_at
            FROM apps
            WHERE app_id = $1
            "#,
        )
        .bind(app_id)
        .fetch_optional(&*self.pool)
        .await
        .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "Failed to read app runtime"))?;
        let Some(row) = row else {
            return Ok(None);
        };
        let status: String = row.get("status");
        let status = AppStatus::parse(&status).ok_or_else(|| {
            flare_im_server_runtime::error::FlareError::system(format!(
                "app {app_id} has unknown status `{status}`"
            ))
        })?;
        let quota_json: String = row.get("quota_json");
        let quota = serde_json::from_str::<AppQuota>(&quota_json).map_err(|e| {
            flare_im_server_runtime::error::FlareError::system(format!(
                "app {app_id} has malformed quota: {e}"
            ))
        })?;
        let version: i64 = row.get("version");
        Ok(Some(AppRuntimeView {
            app_id: row.get("app_id"),
            name: row.get("name"),
            status,
            quota,
            settings_json: row.get("settings_json"),
            version: u64::try_from(version).unwrap_or(0),
            projected_at: row.get("projected_at"),
            updated_at: row.get("updated_at"),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        application::commands::application_tokens::{ApplicationTokens, ExchangeApplicationToken},
        domain::ports::application_tokens::ApplicationTokenStore,
        infrastructure::postgres_write::application_tokens::PostgresApplicationTokens,
    };
    use ed25519_dalek::{SigningKey, pkcs8::EncodePrivateKey};
    use flare_im_server_runtime::auth::{
        AppCredential, token::application::ApplicationTokenSigner,
    };

    #[tokio::test]
    #[ignore = "requires FLARE_CORE_APP_TEST_DATABASE_URL pointing at a disposable Core database"]
    async fn application_opening_publishes_the_key_before_first_exchange() {
        let pool = Arc::new(
            PgPool::connect(&std::env::var("FLARE_CORE_APP_TEST_DATABASE_URL").unwrap())
                .await
                .unwrap(),
        );
        let app = format!("t{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
        let secret = "projection-test-secret";
        let private = SigningKey::from_bytes(&[52; 32])
            .to_pkcs8_pem(Default::default())
            .unwrap();
        let store = Arc::new(PostgresApplicationTokens(pool.clone()));
        let issuer = |key_id| {
            ApplicationTokens::new(
                store.clone(),
                ApplicationTokenSigner::new(&private, key_id).unwrap(),
                key_id.into(),
                vec![AppCredential {
                    app_id: app.clone(),
                    secret: secret.into(),
                }],
                None,
            )
        };
        let exchange = || ExchangeApplicationToken {
            app_id: app.clone(),
            user_id: "first-user".into(),
            device_id: "first-device".into(),
            ttl_secs: 60,
            secret: secret.into(),
        };
        let original = issuer("application-1");
        let projection =
            PostgresAppProjectionRepository::new(pool).with_opening_keys(original.opening_keys());
        let mut record = AppProjectionRecord {
            app_id: app.clone(),
            name: app.clone(),
            status: AppStatus::Active,
            quota: AppQuota::default(),
            settings_json: "{}".into(),
            version: 1,
        };
        assert!(projection.upsert_if_newer(&record).await.unwrap().accepted);
        assert!(
            store
                .material()
                .await
                .unwrap()
                .keys
                .iter()
                .any(|key| { key.app_id == app && key.key_id == "application-1" })
        );
        let first = original.issue(exchange()).await.unwrap();

        let rotated = issuer("application-2");
        record.version += 1;
        assert!(projection.upsert_if_newer(&record).await.unwrap().accepted);
        assert_eq!(
            rotated.issue(exchange()).await.err().unwrap().code(),
            Some(ErrorCode::ServiceUnavailable)
        );
        assert_eq!(
            rotated
                .refresh(&first.refresh_token)
                .await
                .err()
                .unwrap()
                .code(),
            Some(ErrorCode::ServiceUnavailable)
        );
        for key in rotated.opening_keys() {
            store.register_key(&key).await.unwrap();
        }
        assert!(rotated.refresh(&first.refresh_token).await.is_ok());
        assert!(rotated.issue(exchange()).await.is_ok());
    }
}
