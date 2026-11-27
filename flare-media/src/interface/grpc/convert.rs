//! 媒体 gRPC 入站请求到应用命令、查询与领域类型的转换。

use flare_grpc_proto::media::{
    AccessControlEntry, GetFileUrlRequest, InitiateDirectUploadRequest, ListObjectsRequest,
    ProcessImageRequest, ProcessVideoRequest, UploadFileMetadata, UploadedPartInfo,
};
use flare_im_server_runtime::error::{ErrorCode, Result};

use crate::application::handlers::{
    FileUrlQuery, InitiateDirectUploadCommand, ProcessMediaCommand,
};
use crate::domain::model::{MediaOperation, UploadFileSpec, UploadedPartRecord};

fn non_empty(value: String) -> Option<String> {
    (!value.is_empty()).then_some(value)
}

impl From<UploadFileMetadata> for UploadFileSpec {
    fn from(metadata: UploadFileMetadata) -> Self {
        Self {
            file_type: metadata.file_type().as_str_name().to_string(),
            file_name: metadata.file_name,
            mime_type: metadata.mime_type,
            file_size: metadata.file_size,
            metadata: metadata.metadata,
            user_id: metadata.user_id,
            trace_id: metadata.trace_id,
            namespace: metadata.namespace,
            business_tag: metadata.business_tag,
        }
    }
}

impl From<GetFileUrlRequest> for FileUrlQuery {
    fn from(request: GetFileUrlRequest) -> Self {
        Self {
            content_visibility: flare_proto::common::ContentVisibility::try_from(
                request.content_visibility,
            )
            .ok(),
            file_id: request.file_id,
            expires_in: request.expires_in,
            download: request.download,
            response_headers: request.response_headers,
            retention_protected: request.retention_protected,
            conversation_id: request.conversation_id,
            message_seq: request.message_seq,
        }
    }
}

/// 刚上传完的文件按服务默认 TTL 取地址。
pub(super) fn stored_file_url(file_id: &str) -> FileUrlQuery {
    FileUrlQuery {
        file_id: file_id.to_owned(),
        content_visibility: Some(flare_proto::common::ContentVisibility::Available),
        ..Default::default()
    }
}

impl From<InitiateDirectUploadRequest> for InitiateDirectUploadCommand {
    fn from(request: InitiateDirectUploadRequest) -> Self {
        Self {
            metadata: request.metadata.map(UploadFileSpec::from),
            desired_part_size: request.desired_part_size,
            file_fingerprint: non_empty(request.file_fingerprint),
            head_tail_sha256: non_empty(request.head_tail_sha256),
            full_sha256: non_empty(request.full_sha256),
        }
    }
}

pub(super) fn uploaded_parts(parts: Vec<UploadedPartInfo>) -> Vec<UploadedPartRecord> {
    parts
        .into_iter()
        .map(|part| UploadedPartRecord {
            part_number: part.part_number,
            etag: part.etag,
            size: part.size,
            sha256: non_empty(part.sha256),
        })
        .collect()
}

/// ACL 只收显式的 `user:<id>` 读授权，返回被授权的用户。
pub(super) fn acl_read_users(entries: Vec<AccessControlEntry>) -> Result<Vec<String>> {
    let mut users = Vec::with_capacity(entries.len().min(128));
    for entry in entries {
        if entry.permissions != ["read"] || !entry.principal.starts_with("user:") {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::InvalidParameter,
                "ACL supports explicit user:<id> read grants only"
            ));
        }
        users.push(entry.principal[5..].to_owned());
    }
    Ok(users)
}

/// 对象清单只支持前缀和文件游标；返回（游标，每页条数）。
pub(super) fn inventory_page(request: &ListObjectsRequest) -> Result<(String, i32)> {
    if !request.filters.is_empty() || !request.sort.is_empty() {
        return Err(flare_im_server_runtime::flare_err!(
            ErrorCode::InvalidParameter,
            "media inventory only supports prefix and file cursor"
        ));
    }
    let page = request.pagination.clone().unwrap_or_default();
    Ok((page.cursor, page.limit))
}

impl TryFrom<ProcessImageRequest> for ProcessMediaCommand {
    type Error = flare_im_server_runtime::error::FlareError;

    fn try_from(request: ProcessImageRequest) -> Result<Self> {
        Ok(Self {
            operations: request
                .operations
                .iter()
                .map(image_operation)
                .collect::<Result<_>>()?,
            file_id: request.file_id,
        })
    }
}

impl TryFrom<ProcessVideoRequest> for ProcessMediaCommand {
    type Error = flare_im_server_runtime::error::FlareError;

    fn try_from(request: ProcessVideoRequest) -> Result<Self> {
        Ok(Self {
            operations: request
                .operations
                .iter()
                .map(video_operation)
                .collect::<Result<_>>()?,
            file_id: request.file_id,
        })
    }
}

/// wire 的图片操作转成领域操作。
fn image_operation(operation: &flare_grpc_proto::media::ImageOperation) -> Result<MediaOperation> {
    use crate::domain::model::MediaOperationParam as Param;
    use flare_grpc_proto::media::image_operation::Operation::*;
    use std::collections::HashMap;

    let mut parameters = HashMap::new();
    let operation_type = match &operation.operation {
        Some(Resize(resize_op)) => {
            parameters.insert("width".to_string(), Param::Int(resize_op.width.into()));
            parameters.insert("height".to_string(), Param::Int(resize_op.height.into()));
            "resize".to_string()
        }
        Some(Compress(compress_op)) => {
            parameters.insert(
                "quality".to_string(),
                Param::Int(compress_op.quality.into()),
            );
            "compress".to_string()
        }
        Some(Thumbnail(thumb_op)) => {
            parameters.insert("size".to_string(), Param::Int(thumb_op.size.into()));
            "thumbnail".to_string()
        }
        Some(Watermark(watermark_op)) => {
            parameters.insert("text".to_string(), Param::Text(watermark_op.text.clone()));
            "watermark".to_string()
        }
        None => {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::InvalidParameter,
                "Invalid image operation"
            ));
        }
    };

    Ok(MediaOperation {
        r#type: operation_type,
        parameters,
        output_format: None,
        quality: None,
    })
}

/// wire 的视频操作转成领域操作。
fn video_operation(operation: &flare_grpc_proto::media::VideoOperation) -> Result<MediaOperation> {
    use crate::domain::model::MediaOperationParam as Param;
    use flare_grpc_proto::media::video_operation::Operation::*;
    use std::collections::HashMap;

    let mut parameters = HashMap::new();
    let operation_type = match &operation.operation {
        Some(Transcode(transcode_op)) => {
            parameters.insert(
                "format".to_string(),
                Param::Text(transcode_op.format.clone()),
            );
            parameters.insert(
                "quality".to_string(),
                Param::Text(transcode_op.quality.clone()),
            );
            "transcode".to_string()
        }
        Some(ExtractThumbnail(thumb_op)) => {
            parameters.insert(
                "time".to_string(),
                Param::Float(if thumb_op.time.is_finite() {
                    thumb_op.time
                } else {
                    0.0
                }),
            );
            "extract_thumbnail".to_string()
        }
        Some(Compress(compress_op)) => {
            parameters.insert(
                "bitrate".to_string(),
                Param::Int(compress_op.bitrate.into()),
            );
            "compress".to_string()
        }
        Some(SubtitleBurn(subtitle_op)) => {
            parameters.insert(
                "subtitle_file_id".to_string(),
                Param::Text(subtitle_op.subtitle_file_id.clone()),
            );
            "subtitle_burn".to_string()
        }
        None => {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::InvalidParameter,
                "Invalid video operation"
            ));
        }
    };

    Ok(MediaOperation {
        r#type: operation_type,
        parameters,
        output_format: None,
        quality: None,
    })
}
