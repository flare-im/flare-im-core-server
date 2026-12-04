use super::*;

// 添加 MediaReferenceStore trait 的实现
#[async_trait::async_trait]
impl MediaReferenceStore for PostgresMetadataStore {
    async fn create_reference(&self, reference: &MediaReference) -> Result<bool> {
        let metadata_json = Self::metadata_to_json(&reference.metadata)?;
        let app_id = crate::domain::aggregate::validate_app(&reference.app_id)?;
        if app_id.is_empty() {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::InvalidParameter,
                "app_id is required for media reference"
            ));
        }

        let mut tx = self.pool().begin().await.map_err(|e| {
            map_infra_error(
                e,
                ErrorCode::DatabaseError,
                "failed to begin media reference creation",
            )
        })?;
        // 在本事务内钉住资产行：持有 FOR UPDATE 的孤儿认领会让这里等待并随后看到删除；
        // 被钉住的资产无法被认领。
        let asset_present: Option<i32> = sqlx::query_scalar(
            "SELECT 1 FROM media_assets WHERE app_id = $1 AND file_id = $2 FOR KEY SHARE",
        )
        .bind(app_id)
        .bind(&reference.file_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| {
            map_infra_error(
                e,
                ErrorCode::DatabaseError,
                "failed to lock media asset for reference",
            )
        })?;
        if asset_present.is_none() {
            tx.rollback().await.map_err(|e| {
                map_infra_error(
                    e,
                    ErrorCode::DatabaseError,
                    "failed to abort media reference creation",
                )
            })?;
            return Err(flare_im_server_runtime::flare_err_details!(
                ErrorCode::MessageNotFound,
                "metadata not found",
                reference.file_id.clone()
            ));
        }

        let result = sqlx::query(
            r#"
            INSERT INTO media_references (
                app_id,
                reference_id,
                file_id,
                namespace,
                owner_id,
                business_tag,
                metadata,
                created_at,
                expires_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
            ON CONFLICT (app_id, reference_id) DO NOTHING
            "#,
        )
        .bind(app_id)
        .bind(&reference.reference_id)
        .bind(&reference.file_id)
        .bind(&reference.namespace)
        .bind(&reference.owner_id)
        .bind(&reference.business_tag)
        .bind(metadata_json)
        .bind(reference.created_at)
        .bind(reference.expires_at)
        .execute(&mut *tx)
        .await
        .map_err(|e| {
            map_infra_error(
                e,
                ErrorCode::DatabaseError,
                "failed to create media reference",
            )
        })?;
        tx.commit().await.map_err(|e| {
            map_infra_error(
                e,
                ErrorCode::DatabaseError,
                "failed to commit media reference",
            )
        })?;

        Ok(result.rows_affected() > 0)
    }

    async fn delete_reference(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        reference_id: &str,
    ) -> Result<bool> {
        let app_id = crate::domain::aggregate::require_app(ctx)?;
        let result =
            sqlx::query("DELETE FROM media_references WHERE app_id = $1 AND reference_id = $2")
                .bind(app_id)
                .bind(reference_id)
                .execute(self.pool())
                .await
                .map_err(|e| {
                    map_infra_error(
                        e,
                        ErrorCode::DatabaseError,
                        "failed to delete media reference",
                    )
                })?;

        Ok(result.rows_affected() > 0)
    }

    async fn delete_any_reference(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        file_id: &str,
    ) -> Result<Option<String>> {
        let app_id = crate::domain::aggregate::require_app(ctx)?;
        let row =
            sqlx::query("DELETE FROM media_references WHERE app_id = $1 AND file_id = $2 RETURNING reference_id")
                .bind(app_id)
                .bind(file_id)
                .fetch_optional(self.pool())
                .await
                .map_err(|e| {
                    map_infra_error(e, ErrorCode::DatabaseError, "failed to delete any media reference")
                })?;

        match row {
            Some(row) => {
                let reference_id: String = row.try_get("reference_id").map_err(|e| {
                    map_infra_error(
                        e,
                        ErrorCode::DatabaseError,
                        "failed to get reference_id from row",
                    )
                })?;
                Ok(Some(reference_id))
            }
            None => Ok(None),
        }
    }

    async fn delete_all_references(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        file_id: &str,
    ) -> Result<u64> {
        let app_id = crate::domain::aggregate::require_app(ctx)?;
        let result = sqlx::query("DELETE FROM media_references WHERE app_id = $1 AND file_id = $2")
            .bind(app_id)
            .bind(file_id)
            .execute(self.pool())
            .await
            .map_err(|e| {
                map_infra_error(
                    e,
                    ErrorCode::DatabaseError,
                    "failed to delete all media references",
                )
            })?;

        Ok(result.rows_affected())
    }

    async fn list_references(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        file_id: &str,
    ) -> Result<Vec<MediaReference>> {
        let app_id = crate::domain::aggregate::require_app(ctx)?;
        let rows = sqlx::query_as::<_, MediaReferenceRow>(
            r#"
            SELECT
                app_id,
                reference_id,
                file_id,
                namespace,
                owner_id,
                business_tag,
                metadata,
                created_at,
                expires_at
            FROM media_references
            WHERE app_id = $1 AND file_id = $2
            ORDER BY created_at ASC
            "#,
        )
        .bind(app_id)
        .bind(file_id)
        .fetch_all(self.pool())
        .await
        .map_err(|e| {
            map_infra_error(
                e,
                ErrorCode::DatabaseError,
                "failed to list media references",
            )
        })?;

        rows.into_iter().map(MediaReference::try_from).collect()
    }

    async fn count_references(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        file_id: &str,
    ) -> Result<u64> {
        let app_id = crate::domain::aggregate::require_app(ctx)?;
        let row = sqlx::query(
            "SELECT COUNT(*) as count FROM media_references WHERE app_id = $1 AND file_id = $2",
        )
        .bind(app_id)
        .bind(file_id)
        .fetch_one(self.pool())
        .await
        .map_err(|e| {
            map_infra_error(
                e,
                ErrorCode::DatabaseError,
                "failed to count media references",
            )
        })?;

        let count: i64 = row.try_get("count").map_err(|e| {
            map_infra_error(e, ErrorCode::DatabaseError, "failed to get count from row")
        })?;
        Ok(count as u64)
    }

    async fn reference_exists(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        file_id: &str,
        namespace: &str,
        owner_id: &str,
        business_tag: Option<&str>,
    ) -> Result<bool> {
        let app_id = crate::domain::aggregate::require_app(ctx)?;
        let count: i64 = if let Some(tag) = business_tag {
            sqlx::query_scalar(
                "SELECT COUNT(*) FROM media_references WHERE app_id = $1 AND file_id = $2 AND namespace = $3 AND owner_id = $4 AND business_tag = $5"
            )
            .bind(app_id)
            .bind(file_id)
            .bind(namespace)
            .bind(owner_id)
            .bind(tag)
            .fetch_one(self.pool())
            .await
            .map_err(|e| {
                map_infra_error(e, ErrorCode::DatabaseError, "failed to check if media reference exists")
            })?
        } else {
            sqlx::query_scalar(
                "SELECT COUNT(*) FROM media_references WHERE app_id = $1 AND file_id = $2 AND namespace = $3 AND owner_id = $4 AND business_tag IS NULL"
            )
            .bind(app_id)
            .bind(file_id)
            .bind(namespace)
            .bind(owner_id)
            .fetch_one(self.pool())
            .await
            .map_err(|e| {
                map_infra_error(e, ErrorCode::DatabaseError, "failed to check if media reference exists")
            })?
        };

        Ok(count > 0)
    }
}
