//! 行 ↔ 领域映射：媒资行、引用行。

use std::collections::HashMap;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use flare_im_server_runtime::error::{ErrorCode, FlareError, map_infra_error};
use serde_json::Value;
use sqlx::FromRow;

use crate::domain::{
    FileAccessType, MediaAssetStatus, MediaFileMetadata, MediaOwnerKind, MediaPurpose,
    MediaReference, STORAGE_BUCKET_METADATA_KEY, STORAGE_PATH_METADATA_KEY,
};

#[derive(Debug, FromRow)]
pub(super) struct MediaAssetRow {
    owner_id: Option<String>,
    owner_kind: String,
    purpose: String,
    file_id: String,
    file_name: String,
    mime_type: String,
    file_size: i64,
    url: String,
    cdn_url: String,
    md5: Option<String>,
    sha256: Option<String>,
    metadata: Option<Value>,
    uploaded_at: DateTime<Utc>,
    reference_count: i64,
    status: String,
    grace_expires_at: Option<DateTime<Utc>>,
    access_type: String,
}

impl TryFrom<MediaAssetRow> for MediaFileMetadata {
    type Error = FlareError;

    fn try_from(row: MediaAssetRow) -> std::result::Result<Self, Self::Error> {
        let metadata_map = match row.metadata {
            Some(value) => {
                serde_json::from_value::<HashMap<String, String>>(value).map_err(|e| {
                    map_infra_error(
                        e,
                        ErrorCode::DeserializationError,
                        "failed to deserialize metadata",
                    )
                })?
            }
            None => HashMap::new(),
        };

        let storage_path = metadata_map.get(STORAGE_PATH_METADATA_KEY).cloned();
        let storage_bucket = metadata_map.get(STORAGE_BUCKET_METADATA_KEY).cloned();

        let status = MediaAssetStatus::from_str(&row.status).map_err(|_| {
            map_infra_error(
                format!("invalid media asset status: {}", row.status),
                ErrorCode::DeserializationError,
                "invalid media asset status",
            )
        })?;

        let access_type = match row.access_type.as_str() {
            "public" => FileAccessType::Public,
            "private" => FileAccessType::Private,
            _ => FileAccessType::default(), // 默认使用私有访问类型
        };

        Ok(MediaFileMetadata {
            owner_id: row.owner_id,
            owner_kind: row.owner_kind.parse::<MediaOwnerKind>().map_err(|_| {
                flare_im_server_runtime::flare_err!(
                    ErrorCode::DeserializationError,
                    "invalid media owner kind"
                )
            })?,
            purpose: row.purpose.parse::<MediaPurpose>().map_err(|_| {
                flare_im_server_runtime::flare_err!(
                    ErrorCode::DeserializationError,
                    "invalid media purpose"
                )
            })?,
            file_id: row.file_id,
            file_name: row.file_name,
            mime_type: row.mime_type,
            file_size: row.file_size,
            url: row.url,
            cdn_url: row.cdn_url,
            md5: row.md5,
            sha256: row.sha256,
            metadata: metadata_map,
            uploaded_at: row.uploaded_at,
            reference_count: row.reference_count as u64,
            status,
            grace_expires_at: row.grace_expires_at,
            access_type,
            storage_bucket,
            storage_path,
        })
    }
}

impl MediaAssetRow {
    pub(super) fn status_to_str(status: MediaAssetStatus) -> &'static str {
        match status {
            MediaAssetStatus::Pending => "pending",
            MediaAssetStatus::Active => "active",
            MediaAssetStatus::SoftDeleted => "soft_deleted",
        }
    }

    pub(super) fn access_type_to_str(access_type: FileAccessType) -> &'static str {
        match access_type {
            FileAccessType::Public => "public",
            FileAccessType::Private => "private",
        }
    }
}

#[derive(Debug, FromRow)]
pub(super) struct MediaReferenceRow {
    tenant_id: String,
    reference_id: String,
    file_id: String,
    namespace: String,
    owner_id: String,
    business_tag: Option<String>,
    metadata: Option<Value>,
    created_at: DateTime<Utc>,
    expires_at: Option<DateTime<Utc>>,
}

impl TryFrom<MediaReferenceRow> for MediaReference {
    type Error = FlareError;

    fn try_from(row: MediaReferenceRow) -> std::result::Result<Self, Self::Error> {
        let metadata_map = match row.metadata {
            Some(value) => {
                serde_json::from_value::<HashMap<String, String>>(value).map_err(|e| {
                    map_infra_error(
                        e,
                        ErrorCode::DeserializationError,
                        "failed to deserialize reference metadata",
                    )
                })?
            }
            None => HashMap::new(),
        };

        Ok(MediaReference {
            tenant_id: row.tenant_id,
            reference_id: row.reference_id,
            file_id: row.file_id,
            namespace: row.namespace,
            owner_id: row.owner_id,
            business_tag: row.business_tag,
            metadata: metadata_map,
            created_at: row.created_at,
            expires_at: row.expires_at,
        })
    }
}
