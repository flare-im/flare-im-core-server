//! 查询处理器（查询侧）- 部分查询直接调用基础设施层，包含业务逻辑的查询使用领域服务
//!
//! 在 CQRS 架构中，查询侧通常直接调用基础设施层（仓储实现），
//! 因为查询是只读操作，不涉及业务逻辑，不需要经过领域层。
//!
//! 注意：`get_metadata` 和 `create_presigned_url` 包含业务逻辑（缓存、默认值处理、URL构建），
//! 因此仍需要通过领域服务处理。

use std::sync::Arc;

use flare_im_server_runtime::context::Context;
use flare_im_server_runtime::error::{ErrorCode, Result};

use crate::application::handlers::command::media_service::{MediaDownload, MediaService};
use crate::domain::{
    DirectUploadSessionState, MediaFileMetadata, MediaReference, PresignedUploadPartUrl,
    PresignedUrl,
};

/// 取文件访问地址：可选地按消息（会话 + 序号）校验，并带保留期保护与可见性。
#[derive(Debug, Clone, Default)]
pub struct FileUrlQuery {
    pub file_id: String,
    pub expires_in: i32,
    pub download: bool,
    pub response_headers: std::collections::HashMap<String, String>,
    pub retention_protected: bool,
    /// 消息内容可见性；`None` 表示认不出的值。
    pub content_visibility: Option<flare_im_core_protocol::common::ContentVisibility>,
    pub conversation_id: String,
    pub message_seq: i64,
}

/// 存储桶描述：名称、区域、存储类别、是否开版本与扩展。
pub struct BucketDescription {
    pub bucket: String,
    pub region: String,
    pub storage_class: String,
    pub versioning_enabled: bool,
    pub metadata: std::collections::HashMap<String, String>,
}

/// 对象清单的一页：文件与续页游标。
pub struct ListObjectsPage {
    pub files: Vec<MediaFileMetadata>,
    pub cursor: String,
    pub limit: i32,
    pub has_more: bool,
}

/// 媒体查询处理器（查询侧）
///
/// 简单查询直接使用基础设施层，包含业务逻辑的查询使用领域服务
pub struct MediaQueryHandler {
    // 包含业务逻辑的查询使用领域服务
    domain_service: Arc<MediaService>,
}

impl MediaQueryHandler {
    pub async fn resolve_variant(
        &self,
        ctx: &Context,
        reference: &crate::domain::image_variant::Reference,
    ) -> Result<Option<crate::domain::image_variant::Ticket>> {
        self.domain_service.resolve_variant(ctx, reference).await
    }

    pub async fn handle_staff_message_attachment(
        &self,
        ctx: &Context,
        message_id: &str,
        file_id: &str,
    ) -> Result<PresignedUrl> {
        self.domain_service
            .resolve_staff_message_attachment(ctx, message_id, file_id)
            .await
    }

    pub fn handle_admin_upload_policy(
        &self,
        ctx: &Context,
        purpose: crate::domain::MediaPurpose,
    ) -> Result<crate::domain::AdminImageUploadPolicy> {
        self.domain_service.admin_upload_policy(ctx, purpose)
    }

    pub async fn handle_validate_application_media(
        &self,
        ctx: &Context,
        file_id: &str,
        purpose: crate::domain::MediaPurpose,
    ) -> Result<MediaFileMetadata> {
        self.domain_service
            .validate_application_media(ctx, file_id, purpose)
            .await
    }

    pub async fn handle_resolve_user_image(
        &self,
        ctx: &Context,
        owner: &str,
        file_id: &str,
        validate_only: bool,
    ) -> Result<Option<PresignedUrl>> {
        self.domain_service
            .resolve_user_image(ctx, owner, file_id, validate_only)
            .await
    }

    pub async fn handle_resolve_application_avatar_media(
        &self,
        ctx: &Context,
        file_id: &str,
    ) -> Result<PresignedUrl> {
        self.domain_service
            .resolve_application_avatar_media(ctx, file_id)
            .await
    }

    pub fn new(domain_service: Arc<MediaService>) -> Self {
        Self { domain_service }
    }

    /// 获取文件信息（包含缓存逻辑，使用领域服务）
    pub async fn handle_get_file_info(
        &self,
        ctx: &Context,
        file_id: &str,
    ) -> Result<MediaFileMetadata> {
        self.domain_service
            .get_readable_metadata(ctx, file_id)
            .await
    }

    /// 获取文件URL（包含默认值处理和URL构建逻辑，使用领域服务）
    pub async fn handle_get_file_url(
        &self,
        ctx: &Context,
        request: FileUrlQuery,
    ) -> Result<PresignedUrl> {
        if request.retention_protected
            && matches!(
                request.content_visibility,
                Some(flare_im_core_protocol::common::ContentVisibility::Hidden)
                    | Some(flare_im_core_protocol::common::ContentVisibility::Redacted)
                    | Some(flare_im_core_protocol::common::ContentVisibility::Purged)
            )
        {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::PermissionDenied,
                "retention-protected message attachment url is forbidden"
            ));
        }
        let mut expires_in = i64::from(request.expires_in);
        if request.retention_protected {
            expires_in = if expires_in > 0 {
                expires_in.min(300)
            } else {
                300
            };
        }
        let headers = flare_im_core_contracts::media_response::MediaResponseHeaders::from_request(
            &request.response_headers,
        )?;
        let message = (!request.conversation_id.is_empty() || request.message_seq != 0)
            .then_some((request.conversation_id.as_str(), request.message_seq));
        self.domain_service
            .create_file_url_with_options(
                ctx,
                &request.file_id,
                expires_in,
                message,
                request.download,
                &headers,
            )
            .await
    }

    /// Resolve message-bound reads with the same authorization and signer as a single read.
    pub async fn handle_resolve_sdk_media_attachments(
        &self,
        ctx: &Context,
        requests: Vec<FileUrlQuery>,
    ) -> Result<Vec<Result<PresignedUrl>>> {
        crate::domain::aggregate::require_app(ctx)?;
        crate::domain::aggregate::require_owner(ctx)?;
        if !(1..=50).contains(&requests.len()) {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::InvalidParameter,
                "attachment batch must contain 1 to 50 requests"
            ));
        }
        // Bounded concurrency keeps a window from multiplying load on the reader.
        // buffered preserves the input order while independently resolving each item.
        use futures_util::{StreamExt, stream};
        Ok(stream::iter(requests)
            .map(|request| async move {
                if request.file_id.is_empty()
                    || request.file_id.len() > 128
                    || request.file_id.trim() != request.file_id
                    || request.conversation_id.is_empty()
                    || request.message_seq <= 0
                {
                    return Err(flare_im_server_runtime::flare_err!(
                        ErrorCode::InvalidParameter,
                        "invalid message attachment reference"
                    ));
                }
                self.handle_get_file_url(ctx, request).await
            })
            .buffered(8)
            .collect()
            .await)
    }

    pub async fn handle_download_file(
        &self,
        ctx: &Context,
        file_id: &str,
    ) -> Result<MediaDownload> {
        self.domain_service.stream_local_file(ctx, file_id).await
    }

    pub async fn handle_generate_upload_url(
        &self,
        ctx: &Context,
        bucket: &str,
        object_key: &str,
    ) -> Result<(String, String)> {
        self.domain_service
            .generate_upload_url(ctx, Some(bucket), Some(object_key))
    }

    pub async fn handle_list_objects(
        &self,
        ctx: &Context,
        bucket: &str,
        prefix: &str,
        cursor: &str,
        limit: i32,
    ) -> Result<ListObjectsPage> {
        let limit = if limit == 0 { 50 } else { limit };
        let (files, more) = self
            .domain_service
            .list_objects(ctx, bucket, prefix, cursor, limit.try_into().unwrap_or(0))
            .await?;
        let cursor = if more {
            files.last().map(|f| f.file_id.clone()).unwrap_or_default()
        } else {
            String::new()
        };
        Ok(ListObjectsPage {
            files,
            cursor,
            limit,
            has_more: more,
        })
    }

    pub async fn handle_describe_bucket(
        &self,
        ctx: &Context,
        bucket: &str,
    ) -> Result<BucketDescription> {
        let (bucket, region, storage_class, versioning_enabled, metadata) =
            self.domain_service.describe_bucket(ctx, Some(bucket))?;
        Ok(BucketDescription {
            bucket,
            region,
            storage_class,
            versioning_enabled,
            metadata,
        })
    }

    pub async fn handle_get_direct_upload_status(
        &self,
        ctx: &Context,
        upload_id: &str,
    ) -> Result<DirectUploadSessionState> {
        self.domain_service
            .get_direct_upload_status(ctx, upload_id)
            .await
    }

    pub async fn handle_presign_direct_upload_parts(
        &self,
        ctx: &Context,
        upload_id: &str,
        part_numbers: &[u32],
        expires_in: i32,
    ) -> Result<Vec<PresignedUploadPartUrl>> {
        self.domain_service
            .presign_direct_upload_parts(ctx, upload_id, part_numbers, i64::from(expires_in))
            .await
    }

    /// 列出文件引用（通过领域服务）
    pub async fn handle_list_references(
        &self,
        ctx: &Context,
        file_id: &str,
    ) -> Result<Vec<MediaReference>> {
        self.domain_service.list_references(ctx, file_id).await
    }
}
