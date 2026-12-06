use std::collections::HashMap;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use flare_im_core_service_kit::config::PostgresInstanceConfig;
use flare_im_server_runtime::error::{ErrorCode, FlareError, Result, map_infra_error};
use serde_json::Value;
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgPool, Row};

use super::mapping::{MediaAssetRow, MediaReferenceRow};
use crate::domain::write_repo::{MediaMetadataStore, MediaReferenceStore, OrphanAssetClaim};
use crate::domain::{MediaAssetStatus, MediaFileMetadata, MediaReference};

const DEFAULT_MAX_CONNECTIONS: u32 = 10;
const MEDIA_ASSET_COLUMNS: &str = "owner_id, owner_kind, purpose, file_id, file_name, mime_type, file_size, url, \
     cdn_url, md5, sha256, metadata, uploaded_at, reference_count, status, grace_expires_at, \
     access_type";

mod references;
mod staff_commands;
#[cfg(test)]
#[path = "postgres_write_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "postgres_write_race_tests.rs"]
mod race_tests;

/// 未提交的孤儿认领：持有事务即持有资产行的 FOR UPDATE 锁。
struct PostgresOrphanClaim {
    tx: sqlx::Transaction<'static, sqlx::Postgres>,
    asset: MediaFileMetadata,
}

#[async_trait::async_trait]
impl OrphanAssetClaim for PostgresOrphanClaim {
    fn asset(&self) -> &MediaFileMetadata {
        &self.asset
    }

    async fn commit(self: Box<Self>) -> Result<()> {
        self.tx.commit().await.map_err(|e| {
            map_infra_error(
                e,
                ErrorCode::DatabaseError,
                "failed to commit orphaned media claim",
            )
        })
    }
}

#[derive(Clone)]
pub struct PostgresMetadataStore {
    pool: Arc<PgPool>,
}

impl PostgresMetadataStore {
    #[cfg(test)]
    pub(crate) fn from_pool(pool: Arc<PgPool>) -> Self {
        Self { pool }
    }

    pub async fn new(config: &str) -> Result<Self> {
        Self::connect(config, DEFAULT_MAX_CONNECTIONS, 2, 10, 300, 1800).await
    }

    pub async fn from_config(config: &PostgresInstanceConfig) -> Result<Self> {
        Self::connect(
            &config.url,
            config.max_connections_or(DEFAULT_MAX_CONNECTIONS),
            config.min_connections_or(2),
            config.acquire_timeout_seconds.unwrap_or(10),
            config.idle_timeout_seconds.unwrap_or(300),
            config.max_lifetime_seconds.unwrap_or(1800),
        )
        .await
    }

    async fn connect(
        config: &str,
        max_connections: u32,
        min_connections: u32,
        acquire_timeout_seconds: u64,
        idle_timeout_seconds: u64,
        max_lifetime_seconds: u64,
    ) -> Result<Self> {
        let max_connections = max_connections.max(1);
        let min_connections = min_connections.min(max_connections);
        let pool = PgPoolOptions::new()
            .max_connections(max_connections)
            .min_connections(min_connections)
            .acquire_timeout(std::time::Duration::from_secs(
                acquire_timeout_seconds.max(1),
            ))
            .idle_timeout(std::time::Duration::from_secs(idle_timeout_seconds.max(1)))
            .max_lifetime(std::time::Duration::from_secs(max_lifetime_seconds.max(1)))
            .connect(config)
            .await
            .map_err(|e| {
                map_infra_error(e, ErrorCode::DatabaseError, "failed to connect to postgres")
            })?;

        Ok(Self {
            pool: Arc::new(pool),
        })
    }

    fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub(crate) fn audit_pool(&self) -> Arc<PgPool> {
        self.pool.clone()
    }

    fn metadata_to_json(metadata: &HashMap<String, String>) -> Result<Value> {
        serde_json::to_value(metadata).map_err(|e| {
            map_infra_error(e, ErrorCode::SerializationError, "serialize metadata map")
        })
    }
}

impl PostgresMetadataStore {
    async fn save_metadata_in(
        tx: &mut sqlx::PgConnection,
        app_id: &str,
        metadata: &MediaFileMetadata,
    ) -> Result<()> {
        let metadata_json = Self::metadata_to_json(&metadata.metadata)?;
        sqlx::query(
            r#"
            INSERT INTO media_assets (
                app_id,
                file_id,
                file_name,
                mime_type,
                file_size,
                url,
                cdn_url,
                md5,
                sha256,
                metadata,
                uploaded_at,
                reference_count,
                status,
                grace_expires_at,
                access_type,
                owner_id,
                owner_kind,
                purpose
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)
            ON CONFLICT (app_id, file_id) DO UPDATE SET
                file_name = EXCLUDED.file_name,
                mime_type = EXCLUDED.mime_type,
                file_size = EXCLUDED.file_size,
                url = EXCLUDED.url,
                cdn_url = EXCLUDED.cdn_url,
                md5 = EXCLUDED.md5,
                sha256 = EXCLUDED.sha256,
                metadata = EXCLUDED.metadata,
                uploaded_at = EXCLUDED.uploaded_at,
                reference_count = EXCLUDED.reference_count,
                status = EXCLUDED.status,
                grace_expires_at = EXCLUDED.grace_expires_at,
                access_type = EXCLUDED.access_type
            "#,
        )
        .bind(app_id)
        .bind(&metadata.file_id)
        .bind(&metadata.file_name)
        .bind(&metadata.mime_type)
        .bind(metadata.file_size)
        .bind(&metadata.url)
        .bind(&metadata.cdn_url)
        .bind(&metadata.md5)
        .bind(&metadata.sha256)
        .bind(metadata_json)
        .bind(metadata.uploaded_at)
        .bind(metadata.reference_count as i64)
        .bind(MediaAssetRow::status_to_str(metadata.status))
        .bind(metadata.grace_expires_at)
        .bind(MediaAssetRow::access_type_to_str(metadata.access_type))
        .bind(&metadata.owner_id)
        .bind(metadata.owner_kind.as_str())
        .bind(metadata.purpose.as_str())
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            map_infra_error(
                e,
                ErrorCode::DatabaseError,
                "failed to persist media metadata",
            )
        })?;
        flare_im_core_service_kit::audit_effects::durable::record(
            &mut *tx,
            app_id,
            "media_assets",
            &metadata.file_id,
            "save",
        )
        .await
        .map_err(|err| {
            map_infra_error(
                err,
                ErrorCode::DatabaseError,
                "media source audit transaction unavailable",
            )
        })?;
        Ok(())
    }

    async fn claim_orphan(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        file_id: &str,
        before: DateTime<Utc>,
        job: Option<&str>,
    ) -> Result<Option<Box<dyn OrphanAssetClaim>>> {
        let app_id = crate::domain::aggregate::require_app(ctx)?;
        let db_error = |e: sqlx::Error, action: &'static str| {
            map_infra_error(e, ErrorCode::DatabaseError, action)
        };
        let mut tx = self
            .pool()
            .begin()
            .await
            .map_err(|e| db_error(e, "failed to begin orphaned media claim"))?;
        // 先拿行锁。进行中的引用插入持有该行的 FOR KEY SHARE（create_reference 显式加锁，
        // 外键检查也会加），这里会等它提交；之后开始的插入则等本次认领结束。
        let row = sqlx::query_as::<_, MediaAssetRow>(sqlx::AssertSqlSafe(format!(
            "SELECT {MEDIA_ASSET_COLUMNS} FROM media_assets
             WHERE app_id = $1 AND file_id = $2
               AND reference_count = 0
               AND status = 'pending'
               AND grace_expires_at IS NOT NULL
               AND grace_expires_at <= $3
             FOR UPDATE"
        )))
        .bind(app_id)
        .bind(file_id)
        .bind(before)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| db_error(e, "failed to lock orphaned media asset"))?;
        let Some(row) = row else {
            tx.rollback()
                .await
                .map_err(|e| db_error(e, "failed to release orphaned media claim"))?;
            return Ok(None);
        };
        // READ COMMITTED 下这条语句的快照取于拿锁之后：拿锁前已提交的引用都可见，会取消认领。
        let deleted = sqlx::query(
            "DELETE FROM media_assets a
             WHERE a.app_id = $1 AND a.file_id = $2
               AND NOT EXISTS (
                   SELECT 1 FROM media_references r
                   WHERE r.app_id = a.app_id AND r.file_id = a.file_id
               )",
        )
        .bind(app_id)
        .bind(file_id)
        .execute(&mut *tx)
        .await
        .map_err(|e| db_error(e, "failed to claim orphaned media asset"))?
        .rows_affected();
        if deleted == 0 {
            tx.rollback()
                .await
                .map_err(|e| db_error(e, "failed to release orphaned media claim"))?;
            return Ok(None);
        }
        // Enqueue before touching object storage. Evidence and metadata deletion remain
        // uncommitted until claim.commit(); a failed audit tail prevents external deletion.
        flare_im_core_service_kit::audit_effects::durable::record(
            &mut tx,
            app_id,
            "media_asset_metadata",
            file_id,
            "reclaim",
        )
        .await
        .map_err(|_| FlareError::system("media source audit transaction unavailable"))?;
        if let Some(job) = job {
            sqlx::query(
                "INSERT INTO media_staff_cleanup_completed (app_id,job_id,file_id)
                 VALUES ($1,$2::uuid,$3) ON CONFLICT DO NOTHING",
            )
            .bind(app_id)
            .bind(job)
            .bind(file_id)
            .execute(&mut *tx)
            .await
            .map_err(staff_commands::db_error)?;
        }
        Ok(Some(Box::new(PostgresOrphanClaim {
            tx,
            asset: row.try_into()?,
        })))
    }
}

#[async_trait::async_trait]
impl MediaMetadataStore for PostgresMetadataStore {
    async fn replace_read_grants(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        file_id: &str,
        users: &[String],
    ) -> Result<()> {
        let app = crate::domain::aggregate::require_app(ctx)?;
        let mut tx = self.pool.begin().await.map_err(staff_commands::db_error)?;
        staff_commands::replace_grants_in(&mut tx, app, file_id, users).await?;
        tx.commit().await.map_err(staff_commands::db_error)?;
        Ok(())
    }

    async fn replace_staff_read_grants(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        file_id: &str,
        users: &[String],
        command: &crate::domain::StaffMediaCommand,
    ) -> Result<()> {
        let app = crate::domain::aggregate::require_app(ctx)?;
        staff_commands::run(self.pool(), command, async |tx| {
            staff_commands::replace_grants_in(tx, app, file_id, users).await?;
            Ok(Vec::new())
        })
        .await?;
        Ok(())
    }

    async fn staff_command_plan(
        &self,
        command: &crate::domain::StaffMediaCommand,
        plan: Vec<u8>,
    ) -> Result<Vec<u8>> {
        staff_commands::run(self.pool(), command, async |_| Ok(plan)).await
    }

    async fn claim_staff_orphan(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        file_id: &str,
        before: DateTime<Utc>,
        job: &str,
    ) -> Result<Option<Box<dyn OrphanAssetClaim>>> {
        self.claim_orphan(ctx, file_id, before, Some(job)).await
    }

    async fn staff_cleanup_completed(&self, app: &str, job: &str, file: &str) -> Result<bool> {
        sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM media_staff_cleanup_completed
             WHERE app_id=$1 AND job_id=$2::uuid AND file_id=$3)",
        )
        .bind(app)
        .bind(job)
        .bind(file)
        .fetch_one(self.pool())
        .await
        .map_err(staff_commands::db_error)
    }
    async fn has_read_grant(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        file_id: &str,
        user: &str,
    ) -> Result<bool> {
        let app = crate::domain::aggregate::require_app(ctx)?;
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM media_read_grants WHERE app_id=$1 AND file_id=$2 AND user_id=$3)")
            .bind(app).bind(file_id).bind(user).fetch_one(self.pool()).await.map_err(|_|FlareError::system("media grants unavailable"))
    }
    async fn list_registered(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        prefix: &str,
        after: &str,
        limit: u32,
    ) -> Result<Vec<MediaFileMetadata>> {
        let app = crate::domain::aggregate::require_app(ctx)?;
        let sql = format!(
            "SELECT {MEDIA_ASSET_COLUMNS} FROM media_assets WHERE app_id=$1 AND file_id>$2 AND starts_with(metadata->>'storage_path',$3) ORDER BY file_id LIMIT $4"
        );
        sqlx::query_as::<_, MediaAssetRow>(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(app)
            .bind(after)
            .bind(prefix)
            .bind(i64::from(limit))
            .fetch_all(self.pool())
            .await
            .map_err(|_| FlareError::system("media inventory unavailable"))?
            .into_iter()
            .map(TryInto::try_into)
            .collect()
    }
    async fn save_metadata(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        metadata: &MediaFileMetadata,
    ) -> Result<()> {
        let app_id = crate::domain::aggregate::require_app(ctx)?;
        let mut tx = self
            .pool()
            .begin()
            .await
            .map_err(staff_commands::db_error)?;
        Self::save_metadata_in(&mut tx, app_id, metadata).await?;
        tx.commit().await.map_err(staff_commands::db_error)?;
        Ok(())
    }

    async fn save_staff_upload(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        metadata: &MediaFileMetadata,
        command: &crate::domain::StaffMediaCommand,
    ) -> Result<()> {
        let app_id = crate::domain::aggregate::require_app(ctx)?;
        staff_commands::run(self.pool(), command, async |tx| {
            Self::save_metadata_in(tx, app_id, metadata).await?;
            serde_json::to_vec(metadata).map_err(|_| FlareError::system("invalid media receipt"))
        })
        .await?;
        Ok(())
    }

    async fn staff_command_receipt(
        &self,
        command: &crate::domain::StaffMediaCommand,
    ) -> Result<Option<Vec<u8>>> {
        staff_commands::receipt(self.pool(), command).await
    }

    async fn load_metadata(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        file_id: &str,
    ) -> Result<Option<MediaFileMetadata>> {
        let app_id = crate::domain::aggregate::require_app(ctx)?;
        let row = sqlx::query_as::<_, MediaAssetRow>(
            r#"
            SELECT
                owner_id,
                owner_kind,
                purpose,
                file_id,
                file_name,
                mime_type,
                file_size,
                url,
                cdn_url,
                md5,
                sha256,
                metadata,
                uploaded_at,
                reference_count,
                status,
                grace_expires_at,
                access_type
            FROM media_assets
            WHERE app_id = $1 AND file_id = $2
            "#,
        )
        .bind(app_id)
        .bind(file_id)
        .fetch_optional(self.pool())
        .await
        .map_err(|e| {
            map_infra_error(e, ErrorCode::DatabaseError, "failed to load media metadata")
        })?;

        match row {
            Some(row) => Ok(Some(row.try_into()?)),
            None => Ok(None),
        }
    }

    async fn load_by_hash(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        sha256: &str,
    ) -> Result<Option<MediaFileMetadata>> {
        let app_id = crate::domain::aggregate::require_app(ctx)?;
        let row = sqlx::query_as::<_, MediaAssetRow>(
            r#"
            SELECT
                owner_id,
                owner_kind,
                purpose,
                file_id,
                file_name,
                mime_type,
                file_size,
                url,
                cdn_url,
                md5,
                sha256,
                metadata,
                uploaded_at,
                reference_count,
                status,
                grace_expires_at,
                access_type
            FROM media_assets
            WHERE app_id = $1
              AND sha256 = $2
              AND status <> 'soft_deleted'
            ORDER BY
                CASE WHEN status = 'active' THEN 0 ELSE 1 END,
                uploaded_at DESC
            LIMIT 1
            "#,
        )
        .bind(app_id)
        .bind(sha256)
        .fetch_optional(self.pool())
        .await
        .map_err(|e| {
            map_infra_error(
                e,
                ErrorCode::DatabaseError,
                "failed to load media metadata by hash",
            )
        })?;

        match row {
            Some(row) => Ok(Some(row.try_into()?)),
            None => Ok(None),
        }
    }

    async fn delete_metadata(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        file_id: &str,
    ) -> Result<()> {
        let app_id = crate::domain::aggregate::require_app(ctx)?;
        sqlx::query("DELETE FROM media_references WHERE app_id = $1 AND file_id = $2")
            .bind(app_id)
            .bind(file_id)
            .execute(self.pool())
            .await
            .map_err(|e| {
                map_infra_error(
                    e,
                    ErrorCode::DatabaseError,
                    "failed to delete media references",
                )
            })?;

        sqlx::query("DELETE FROM media_assets WHERE app_id = $1 AND file_id = $2")
            .bind(app_id)
            .bind(file_id)
            .execute(self.pool())
            .await
            .map_err(|e| {
                map_infra_error(e, ErrorCode::DatabaseError, "failed to delete media asset")
            })?;

        Ok(())
    }

    async fn list_orphaned_assets(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        before: DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<MediaFileMetadata>> {
        let app_id = crate::domain::aggregate::require_app(ctx)?;
        let rows = sqlx::query_as::<_, MediaAssetRow>(
            r#"
            SELECT
                owner_id,
                owner_kind,
                purpose,
                file_id,
                file_name,
                mime_type,
                file_size,
                url,
                cdn_url,
                md5,
                sha256,
                metadata,
                uploaded_at,
                reference_count,
                status,
                grace_expires_at,
                access_type
            FROM media_assets
            WHERE app_id = $1
              AND reference_count = 0
              AND status = 'pending'
              AND grace_expires_at IS NOT NULL
              AND grace_expires_at <= $2
              AND (
                    LOWER(COALESCE(metadata->>'media_lifecycle_scope', '')) IN ('message', 'messages', 'im_message', 'im-message')
                 OR LOWER(COALESCE(metadata->>'lifecycle_scope', '')) IN ('message', 'messages', 'im_message', 'im-message')
                 OR LOWER(COALESCE(metadata->>'media_scope', '')) IN ('message', 'messages', 'im_message', 'im-message')
                 OR LOWER(COALESCE(metadata->>'media_usage', '')) IN ('message', 'messages', 'im_message', 'im-message')
                 OR LOWER(COALESCE(metadata->>'usage', '')) IN ('message', 'messages', 'im_message', 'im-message')
                 OR LOWER(COALESCE(metadata->>'namespace', '')) IN ('message', 'messages', 'im_message', 'im-message')
                 OR LOWER(COALESCE(metadata->>'business_tag', '')) IN ('message', 'messages', 'im_message', 'im-message')
              )
            ORDER BY grace_expires_at, file_id
            LIMIT $3
            "#,
        )
        .bind(app_id)
        .bind(before)
        .bind(i64::from(limit))
        .fetch_all(self.pool())
        .await
        .map_err(|e| {
            map_infra_error(
                e,
                ErrorCode::DatabaseError,
                "failed to list orphaned media assets",
            )
        })?;

        rows.into_iter().map(MediaFileMetadata::try_from).collect()
    }

    async fn claim_orphaned_asset(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        file_id: &str,
        before: DateTime<Utc>,
    ) -> Result<Option<Box<dyn OrphanAssetClaim>>> {
        self.claim_orphan(ctx, file_id, before, None).await
    }

    async fn update_status(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        file_id: &str,
        status: MediaAssetStatus,
        grace_expires_at: Option<DateTime<Utc>>,
    ) -> Result<()> {
        let app_id = crate::domain::aggregate::require_app(ctx)?;
        sqlx::query(
            r#"
            UPDATE media_assets
            SET status = $2,
                grace_expires_at = $3
            WHERE app_id = $4 AND file_id = $1
            "#,
        )
        .bind(file_id)
        .bind(MediaAssetRow::status_to_str(status))
        .bind(grace_expires_at)
        .bind(app_id)
        .execute(self.pool())
        .await
        .map_err(|e| {
            map_infra_error(
                e,
                ErrorCode::DatabaseError,
                "failed to update media asset status",
            )
        })?;

        Ok(())
    }
}
