use std::sync::Arc;

use flare_im_server_runtime::auth::credential_snapshot::CredentialKeyRecord;
use flare_im_server_runtime::error::{FlareError, Result};
use sqlx::{PgPool, Row};

use crate::domain::read_repo::{CredentialSnapshotPage, GatewayCredentialReader};

const PAGE_SIZE: usize = 128;

pub struct PostgresGatewayCredentialReader(pub Arc<PgPool>);

fn unavailable() -> FlareError {
    FlareError::system("credential snapshot storage unavailable")
}

#[async_trait::async_trait]
impl GatewayCredentialReader for PostgresGatewayCredentialReader {
    async fn version(&self) -> Result<u64> {
        let version: i64 =
            sqlx::query_scalar("SELECT version FROM gateway_credential_version WHERE singleton")
                .fetch_one(self.0.as_ref())
                .await
                .map_err(|_| unavailable())?;
        Ok(version as u64)
    }

    async fn page(
        &self,
        version: Option<u64>,
        after_key_id: &str,
    ) -> Result<CredentialSnapshotPage> {
        // One statement reads the version and point-in-time page together.
        let rows = sqlx::query(
            "SELECT s.version, p.app_id, p.key_id, p.payload
             FROM gateway_credential_version s
             LEFT JOIN LATERAL (
                 SELECT k.key_id, k.app_id, k.payload
                 FROM credential_keys k
                 JOIN apps a ON a.app_id = k.app_id AND a.status = 'active'
                 WHERE ($1::bigint IS NULL OR s.version = $1) AND k.key_id > $2
                 ORDER BY k.key_id
                 LIMIT $3
             ) p ON true
             WHERE s.singleton
             ORDER BY p.key_id",
        )
        .bind(version.map(|value| value as i64))
        .bind(after_key_id)
        .bind(PAGE_SIZE as i64 + 1)
        .fetch_all(self.0.as_ref())
        .await
        .map_err(|_| unavailable())?;
        let version = rows
            .first()
            .ok_or_else(unavailable)?
            .get::<i64, _>("version") as u64;
        let mut keys = Vec::with_capacity(rows.len().min(PAGE_SIZE));
        for row in rows.iter().take(PAGE_SIZE) {
            if let Some(app_id) = row.get::<Option<String>, _>("app_id") {
                let record = serde_json::from_value::<CredentialKeyRecord>(row.get("payload"))
                    .map_err(|_| unavailable())?;
                if record.key_id != row.get::<String, _>("key_id")
                    || app_id != flare_im_core_contracts::app::normalize_app_id(&app_id)
                {
                    return Err(unavailable());
                }
                record.grant(&app_id).map_err(|_| unavailable())?;
                keys.push((app_id, record));
            }
        }
        let next_key_id = (rows.len() > PAGE_SIZE).then(|| keys[PAGE_SIZE - 1].1.key_id.clone());
        Ok(CredentialSnapshotPage {
            version,
            keys,
            next_key_id,
        })
    }
}
