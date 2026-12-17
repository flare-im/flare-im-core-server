//! 媒体 gRPC 入站请求到应用命令、查询与领域类型的转换。

use flare_im_core_protocol_grpc::media::{
    AccessControlEntry, CreateReferenceRequest, GetFileUrlRequest, GetFileUrlResponse,
    InitiateDirectUploadRequest, ProcessImageRequest, ProcessVideoRequest, UploadFileMetadata,
    UploadFileResponse, UploadedPartInfo,
};
use flare_im_server_runtime::error::{ErrorCode, Result};

use super::file_info::{to_proto_file_info, to_proto_timestamp};
use crate::application::handlers::{
    AttachReferenceCommand, FileUrlQuery, InitiateDirectUploadCommand, ProcessMediaCommand,
    UploadedFile,
};
use crate::domain::{MediaOperation, PresignedUrl, UploadFileSpec, UploadedPartRecord};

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
            content_visibility: flare_im_core_protocol::common::ContentVisibility::try_from(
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

impl From<PresignedUrl> for GetFileUrlResponse {
    fn from(url: PresignedUrl) -> Self {
        Self {
            url: url.url,
            cdn_url: url.cdn_url,
            expires_at: Some(to_proto_timestamp(url.expires_at)),
            success: true,
            error_message: String::new(),
        }
    }
}

/// 刚上传完的文件按服务默认 TTL 取地址。
pub(in crate::interface::grpc) fn stored_file_url(file_id: &str) -> FileUrlQuery {
    FileUrlQuery {
        file_id: file_id.to_owned(),
        content_visibility: Some(flare_im_core_protocol::common::ContentVisibility::Available),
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

impl TryFrom<CreateReferenceRequest> for AttachReferenceCommand {
    type Error = tonic::Status;

    fn try_from(request: CreateReferenceRequest) -> std::result::Result<Self, Self::Error> {
        if request.file_id.is_empty() {
            return Err(tonic::Status::invalid_argument("file_id is required"));
        }
        if request.owner_id.is_empty() {
            return Err(tonic::Status::invalid_argument("owner_id is required"));
        }
        Ok(Self {
            file_id: request.file_id,
            owner_id: request.owner_id,
            namespace: non_empty(request.namespace),
            business_tag: non_empty(request.business_tag),
            metadata: request.metadata,
        })
    }
}

/// 上传完成的应答；应用自有文件没有访问地址，地址字段为空串。
impl From<UploadedFile> for UploadFileResponse {
    fn from(uploaded: UploadedFile) -> Self {
        let (url, cdn_url) = uploaded.url.map_or_else(Default::default, |presigned| {
            (presigned.url, presigned.cdn_url)
        });
        Self {
            file_id: uploaded.metadata.file_id.clone(),
            url,
            cdn_url,
            info: Some(to_proto_file_info(&uploaded.metadata)),
            success: true,
            error_message: String::new(),
        }
    }
}

pub(in crate::interface::grpc) fn uploaded_parts(
    parts: Vec<UploadedPartInfo>,
) -> Vec<UploadedPartRecord> {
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
pub(in crate::interface::grpc) fn acl_read_users(
    entries: Vec<AccessControlEntry>,
) -> Result<Vec<String>> {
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
fn image_operation(
    operation: &flare_im_core_protocol_grpc::media::ImageOperation,
) -> Result<MediaOperation> {
    use crate::domain::MediaOperationParam as Param;
    use flare_im_core_protocol_grpc::media::image_operation::Operation::*;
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
fn video_operation(
    operation: &flare_im_core_protocol_grpc::media::VideoOperation,
) -> Result<MediaOperation> {
    use crate::domain::MediaOperationParam as Param;
    use flare_im_core_protocol_grpc::media::video_operation::Operation::*;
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
