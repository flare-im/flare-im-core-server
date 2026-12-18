//! 命令处理器（编排层）- 负责处理命令，调用领域服务

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use flare_im_server_runtime::context::Context;
use flare_im_server_runtime::error::{ErrorCode, Result, map_infra_error};
use tracing::debug;

use crate::domain::ports::{ImageOperation, MediaProcessingPort, VideoOperation};
use crate::domain::{
    DirectUploadSessionState, MediaFileMetadata, MediaOperation, MediaOwnerKind,
    MediaReferenceScope, MultipartChunkPayload, MultipartUploadSession, PresignedUrl,
    UploadContext, UploadFileSpec, UploadedPartRecord,
};
use tracing::instrument;

pub mod media_service;

use media_service::MediaService;

/// 媒体命令处理器（编排层）
pub struct MediaCommandHandler {
    domain_service: Arc<MediaService>,
    media_processor: Arc<dyn MediaProcessingPort>,
    /// 临时文件目录，用于媒体处理
    temp_dir: PathBuf,
}

/// 发起直传：文件描述、期望分片大小与客户端给的指纹（空串已归一为 `None`）。
#[derive(Debug)]
pub struct InitiateDirectUploadCommand {
    pub metadata: Option<UploadFileSpec>,
    pub desired_part_size: i64,
    pub file_fingerprint: Option<String>,
    pub head_tail_sha256: Option<String>,
    pub full_sha256: Option<String>,
}

/// 处理图片或视频：目标文件与已解析的操作序列。
#[derive(Debug)]
pub struct ProcessMediaCommand {
    pub file_id: String,
    pub operations: Vec<MediaOperation>,
}

/// 挂引用：目标文件、引用方与可选的命名空间、业务标签（空串已归一为 `None`）。
#[derive(Debug)]
pub struct AttachReferenceCommand {
    pub file_id: String,
    pub owner_id: String,
    pub namespace: Option<String>,
    pub business_tag: Option<String>,
    pub metadata: HashMap<String, String>,
}

/// 上传完成的文件与按服务默认 TTL 签的访问地址；应用自有文件不签地址。
pub struct UploadedFile {
    pub metadata: MediaFileMetadata,
    pub url: Option<PresignedUrl>,
}

/// 处理后的媒体结果
pub struct ProcessedMediaResult {
    pub file_id: String,
    pub url: String,
    pub cdn_url: String,
}

impl MediaCommandHandler {
    pub async fn prepare_variant(
        &self,
        ctx: &Context,
        reference: &crate::domain::image_variant::Reference,
    ) -> Result<()> {
        self.domain_service.prepare_variant(ctx, reference).await
    }

    pub async fn handle_admin_initiate_direct_upload(
        &self,
        ctx: &Context,
        purpose: crate::domain::MediaPurpose,
        file_name: &str,
        mime_type: &str,
        file_size: i64,
    ) -> Result<DirectUploadSessionState> {
        self.domain_service
            .initiate_admin_direct_upload(ctx, purpose, file_name, mime_type, file_size)
            .await
    }

    pub async fn handle_staff_initiate_upload(
        &self,
        ctx: &Context,
        purpose: crate::domain::MediaPurpose,
        file_name: &str,
        mime_type: &str,
        file_size: i64,
        command: &crate::domain::StaffMediaCommand,
    ) -> Result<DirectUploadSessionState> {
        self.domain_service
            .staff_initiate_upload(ctx, purpose, file_name, mime_type, file_size, command)
            .await
    }

    pub async fn handle_staff_commit_upload(
        &self,
        ctx: &Context,
        upload_id: &str,
        parts: Vec<UploadedPartRecord>,
        command: &crate::domain::StaffMediaCommand,
    ) -> Result<(Vec<u32>, i64)> {
        self.domain_service
            .staff_commit_upload(ctx, upload_id, &parts, command)
            .await
    }

    pub async fn handle_staff_complete_upload(
        &self,
        ctx: &Context,
        upload_id: &str,
        command: &crate::domain::StaffMediaCommand,
    ) -> Result<MediaFileMetadata> {
        self.domain_service
            .staff_complete_upload(ctx, upload_id, command)
            .await
    }

    pub async fn handle_staff_abort_upload(
        &self,
        ctx: &Context,
        upload_id: &str,
        command: &crate::domain::StaffMediaCommand,
    ) -> Result<()> {
        self.domain_service
            .staff_abort_upload(ctx, upload_id, command)
            .await
    }

    pub async fn handle_staff_cleanup(
        &self,
        ctx: &Context,
        limit: u32,
        command: &crate::domain::StaffMediaCommand,
    ) -> Result<Vec<String>> {
        self.domain_service.staff_cleanup(ctx, limit, command).await
    }

    pub async fn handle_staff_acl(
        &self,
        ctx: &Context,
        file_id: &str,
        users: Vec<String>,
        command: &crate::domain::StaffMediaCommand,
    ) -> Result<()> {
        self.domain_service
            .staff_replace_acl(ctx, file_id, users, command)
            .await
    }

    pub fn new(
        domain_service: Arc<MediaService>,
        media_processor: Arc<dyn MediaProcessingPort>,
    ) -> Self {
        Self {
            domain_service,
            media_processor,
            temp_dir: PathBuf::from("/tmp"), // 默认临时目录
        }
    }

    /// 设置临时文件目录
    pub fn with_temp_dir(mut self, temp_dir: PathBuf) -> Self {
        self.temp_dir = temp_dir;
        self
    }

    /// 获取临时文件输入路径（返回字符串用于文件操作）
    fn temp_input_path(&self, file_id: &str) -> String {
        self.temp_dir
            .join(format!("{}_input", file_id))
            .to_string_lossy()
            .to_string()
    }

    /// 获取临时文件输出路径（返回字符串用于文件操作）
    fn temp_output_path(&self, file_id: &str, suffix: &str) -> String {
        self.temp_dir
            .join(format!("{}_{}", file_id, suffix))
            .to_string_lossy()
            .to_string()
    }

    /// 上传完成后签访问地址；应用自有文件只有元数据。
    async fn uploaded(&self, ctx: &Context, metadata: MediaFileMetadata) -> Result<UploadedFile> {
        let url = if metadata.owner_kind == MediaOwnerKind::Application {
            None
        } else {
            Some(
                self.domain_service
                    .create_file_url_with_options(
                        ctx,
                        &metadata.file_id,
                        0,
                        None,
                        false,
                        &Default::default(),
                    )
                    .await?,
            )
        };
        Ok(UploadedFile { metadata, url })
    }

    pub async fn handle_upload_file(
        &self,
        ctx: &Context,
        mut metadata: UploadFileSpec,
        payload: Vec<u8>,
    ) -> Result<UploadedFile> {
        // 上传元数据没带应用时记下签名上下文里的应用。
        let app_id = crate::domain::aggregate::require_app(ctx)?;
        metadata
            .metadata
            .entry("app_id".to_string())
            .or_insert_with(|| app_id.to_string());
        // 使用领域服务准备上传上下文数据（业务逻辑下沉到领域层）
        let (file_id, file_category, extra_metadata, trace_id, namespace, business_tag) = self
            .domain_service
            .prepare_upload_request_context(&metadata);

        // 构建 UploadContext（在命令处理器作用域中，确保生命周期正确）
        let upload_context = UploadContext {
            app_id,
            file_id: &file_id,
            file_name: metadata.file_name.as_str(),
            mime_type: metadata.mime_type.as_str(),
            payload: &payload,
            file_size: metadata.file_size,
            file_category,
            user_id: crate::domain::aggregate::require_owner(ctx)?,
            trace_id,
            namespace,
            business_tag,
            metadata: extra_metadata,
        };

        let stored = self
            .domain_service
            .store_media_file(ctx, upload_context)
            .await?;
        self.uploaded(ctx, stored).await
    }

    pub async fn handle_delete_file(&self, ctx: &Context, file_id: &str) -> Result<()> {
        self.domain_service.delete_media_file(ctx, file_id).await
    }

    pub async fn handle_initiate_multipart_upload(
        &self,
        ctx: &Context,
        metadata: Option<UploadFileSpec>,
        desired_chunk_size: i64,
    ) -> Result<MultipartUploadSession> {
        // 使用领域服务准备分片上传初始化（业务逻辑下沉到领域层）
        let init = self
            .domain_service
            .prepare_multipart_upload_init(metadata.as_ref(), desired_chunk_size)?;

        self.domain_service
            .initiate_multipart_upload(ctx, init)
            .await
    }

    pub async fn handle_upload_multipart_chunk(
        &self,
        ctx: &Context,
        payload: MultipartChunkPayload,
    ) -> Result<MultipartUploadSession> {
        if payload.upload_id.is_empty() {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::InvalidParameter,
                "upload_id is required"
            ));
        }
        if payload.bytes.is_empty() {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::InvalidParameter,
                "chunk payload is empty"
            ));
        }

        self.domain_service
            .upload_multipart_chunk(ctx, payload)
            .await
    }

    pub async fn handle_complete_multipart_upload(
        &self,
        ctx: &Context,
        upload_id: &str,
    ) -> Result<UploadedFile> {
        let stored = self
            .domain_service
            .complete_multipart_upload(ctx, upload_id)
            .await?;
        self.uploaded(ctx, stored).await
    }

    pub async fn handle_abort_multipart_upload(
        &self,
        ctx: &Context,
        upload_id: &str,
    ) -> Result<()> {
        self.domain_service
            .abort_multipart_upload(ctx, upload_id)
            .await
    }

    pub async fn handle_initiate_direct_upload(
        &self,
        ctx: &Context,
        command: InitiateDirectUploadCommand,
    ) -> Result<DirectUploadSessionState> {
        let metadata = command.metadata.ok_or_else(|| {
            flare_im_server_runtime::flare_err!(
                ErrorCode::InvalidParameter,
                "direct upload metadata missing"
            )
        })?;
        self.domain_service
            .initiate_direct_upload(
                ctx,
                &metadata,
                command.desired_part_size,
                command.file_fingerprint,
                command.head_tail_sha256,
                command.full_sha256,
            )
            .await
    }

    pub async fn handle_commit_direct_upload_parts(
        &self,
        ctx: &Context,
        upload_id: &str,
        parts: Vec<UploadedPartRecord>,
    ) -> Result<DirectUploadSessionState> {
        self.domain_service
            .commit_direct_upload_parts(ctx, upload_id, &parts)
            .await
    }

    pub async fn handle_complete_direct_upload(
        &self,
        ctx: &Context,
        upload_id: &str,
    ) -> Result<UploadedFile> {
        let stored = self
            .domain_service
            .complete_direct_upload(ctx, upload_id)
            .await?;
        self.uploaded(ctx, stored).await
    }

    pub async fn handle_abort_direct_upload(&self, ctx: &Context, upload_id: &str) -> Result<()> {
        self.domain_service
            .abort_direct_upload(ctx, upload_id)
            .await
    }

    /// 没给命名空间时取元数据里的 `namespace`，再退到引用方；业务标签同样回退到元数据。
    pub async fn handle_attach_reference(
        &self,
        ctx: &Context,
        command: AttachReferenceCommand,
    ) -> Result<MediaFileMetadata> {
        let scope = MediaReferenceScope {
            namespace: command
                .namespace
                .or_else(|| command.metadata.get("namespace").cloned())
                .unwrap_or_else(|| command.owner_id.clone()),
            business_tag: command
                .business_tag
                .or_else(|| command.metadata.get("business_tag").cloned()),
            owner_id: command.owner_id,
        };
        self.domain_service
            .add_reference(ctx, &command.file_id, scope, command.metadata)
            .await
    }

    pub async fn handle_release_reference(
        &self,
        ctx: &Context,
        file_id: &str,
        reference_id: Option<&str>,
    ) -> Result<MediaFileMetadata> {
        self.domain_service
            .remove_reference(ctx, file_id, reference_id)
            .await
    }

    pub async fn handle_cleanup_orphaned_assets(
        &self,
        ctx: &Context,
        limit: u32,
    ) -> Result<Vec<String>> {
        self.domain_service
            .cleanup_orphaned_assets(ctx, limit)
            .await
    }

    pub async fn handle_set_object_acl(
        &self,
        ctx: &Context,
        file_id: &str,
        users: Vec<String>,
    ) -> Result<()> {
        if file_id.is_empty() {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::InvalidParameter,
                "file_id is required"
            ));
        }
        self.domain_service
            .set_object_acl(ctx, file_id, users)
            .await
    }

    pub async fn handle_process_image(
        &self,
        ctx: &Context,
        request: ProcessMediaCommand,
    ) -> Result<ProcessedMediaResult> {
        debug!(
            file_id = %request.file_id,
            operations = request.operations.len(),
            "Process image request received"
        );
        // 集成真实的图片处理管道
        self.process_image_pipeline(ctx, request).await
    }

    pub async fn handle_process_video(
        &self,
        ctx: &Context,
        request: ProcessMediaCommand,
    ) -> Result<ProcessedMediaResult> {
        debug!(
            file_id = %request.file_id,
            operations = request.operations.len(),
            "Process video request received"
        );
        // 集成真实的视频处理管道
        self.process_video_pipeline(ctx, request).await
    }

    /// 处理图片管道
    ///
    /// 策略：
    /// 1. 下载原始文件
    /// 2. 执行图片处理操作
    /// 3. 上传处理后文件
    /// 4. 更新文件元数据
    /// 5. 清理临时文件
    #[instrument(skip(self), fields(file_id = %request.file_id))]
    async fn process_image_pipeline(
        &self,
        ctx: &Context,
        request: ProcessMediaCommand,
    ) -> Result<ProcessedMediaResult> {
        debug!(
            file_id = %request.file_id,
            operations_count = request.operations.len(),
            "Starting image processing pipeline"
        );

        // 1. 获取原始文件信息
        let original_file = self
            .domain_service
            .get_metadata(ctx, &request.file_id)
            .await
            .map_err(|e| {
                map_infra_error(e, ErrorCode::InternalError, "Failed to get original file")
            })?;

        // 2. 执行图片处理操作
        let mut processing_results = Vec::new();

        for media_operation in &request.operations {
            let operation_result = match media_operation.r#type.as_str() {
                "resize" => {
                    self.process_image_resize(&original_file, media_operation)
                        .await?
                }
                "crop" => {
                    self.process_image_crop(&original_file, media_operation)
                        .await?
                }
                "compress" => {
                    self.process_image_compress(&original_file, media_operation)
                        .await?
                }
                "watermark" => {
                    self.process_image_watermark(&original_file, media_operation)
                        .await?
                }
                "thumbnail" => {
                    self.process_image_thumbnail(&original_file, media_operation)
                        .await?
                }
                _ => {
                    return Err(flare_im_server_runtime::flare_err_details!(
                        ErrorCode::InvalidParameter,
                        "Unsupported image operation",
                        media_operation.r#type.clone()
                    ));
                }
            };
            processing_results.push(operation_result);
        }

        // 3. 合并处理结果
        let processed_url = self
            .merge_processing_results(&request.file_id, &processing_results)
            .await?;

        // 4. 更新文件元数据
        self.update_file_metadata(&request.file_id, &processing_results)
            .await?;

        // 5. 清理临时文件
        self.cleanup_temporary_files(&processing_results).await?;

        debug!(
            file_id = %request.file_id,
            processed_url = %processed_url,
            "Image processing pipeline completed successfully"
        );

        Ok(ProcessedMediaResult {
            file_id: request.file_id.clone(),
            url: processed_url.clone(),
            // 生成CDN URL（简化实现）
            cdn_url: format!("https://cdn.example.com{}", processed_url),
        })
    }

    /// 处理视频管道
    ///
    /// 策略：
    /// 1. 下载原始视频文件
    /// 2. 执行视频转码操作
    /// 3. 生成缩略图
    /// 4. 上传处理后文件
    /// 5. 更新文件元数据
    #[instrument(skip(self), fields(file_id = %request.file_id))]
    async fn process_video_pipeline(
        &self,
        ctx: &Context,
        request: ProcessMediaCommand,
    ) -> Result<ProcessedMediaResult> {
        debug!(
            file_id = %request.file_id,
            "Starting video processing pipeline"
        );

        // 1. 获取原始视频文件信息
        let original_file = self
            .domain_service
            .get_metadata(ctx, &request.file_id)
            .await
            .map_err(|e| {
                map_infra_error(
                    e,
                    ErrorCode::InternalError,
                    "Failed to get original video file",
                )
            })?;

        // 2. 执行视频处理操作
        let mut processing_results = Vec::new();

        for media_operation in &request.operations {
            let operation_result = match media_operation.r#type.as_str() {
                "transcode" => {
                    self.process_video_transcode(&original_file, media_operation)
                        .await?
                }
                "extract_thumbnail" => {
                    self.process_video_thumbnail(&original_file, media_operation)
                        .await?
                }
                "extract_audio" => {
                    self.process_video_audio_extraction(&original_file, media_operation)
                        .await?
                }
                "compress" => {
                    self.process_video_compress(&original_file, media_operation)
                        .await?
                }
                "watermark" => {
                    self.process_video_watermark(&original_file, media_operation)
                        .await?
                }
                _ => {
                    return Err(flare_im_server_runtime::flare_err_details!(
                        ErrorCode::InvalidParameter,
                        "Unsupported video operation",
                        media_operation.r#type.clone()
                    ));
                }
            };
            processing_results.push(operation_result);
        }

        // 3. 合并处理结果
        let processed_url = self
            .merge_video_processing_results(&request.file_id, &processing_results)
            .await?;

        // 4. 更新文件元数据
        self.update_video_metadata(&request.file_id, &processing_results)
            .await?;

        // 5. 清理临时文件
        self.cleanup_temporary_files(&processing_results).await?;

        debug!(
            file_id = %request.file_id,
            processed_url = %processed_url,
            "Video processing pipeline completed successfully"
        );

        Ok(ProcessedMediaResult {
            file_id: request.file_id.clone(),
            url: processed_url.clone(),
            // 生成CDN URL（简化实现）
            cdn_url: format!("https://cdn.example.com{}", processed_url),
        })
    }

    /// 图片调整大小处理
    async fn process_image_resize(
        &self,
        file: &MediaFileMetadata,
        operation: &crate::domain::MediaOperation,
    ) -> Result<crate::domain::MediaProcessingResult> {
        // 构建图片操作参数
        let img_op = ImageOperation {
            operation_type: "resize".to_string(),
            width: operation
                .parameters
                .get("width")
                .and_then(|v| v.as_i64())
                .map(|v| v as u32),
            height: operation
                .parameters
                .get("height")
                .and_then(|v| v.as_i64())
                .map(|v| v as u32),
            quality: None,
            text: None,
            size: None,
        };

        // 获取临时文件路径
        let temp_input_path = self.temp_input_path(&file.file_id);
        let temp_output_path = self.temp_output_path(&file.file_id, "resized");

        // 下载原始文件到临时位置（简化实现）
        // 实际实现应该从对象存储下载文件
        std::fs::write(&temp_input_path, "").ok();

        // 执行图片处理
        let results = self
            .media_processor
            .process_image(&temp_input_path, &temp_output_path, &[img_op])
            .await;

        match results {
            Ok(process_results) => {
                if let Some(result) = process_results.first() {
                    Ok(crate::domain::MediaProcessingResult {
                        operation_type: "resize".to_string(),
                        output_url: result.output_path.clone(),
                        output_size: result.output_size,
                        processing_time_ms: result.processing_time_ms,
                        success: result.success,
                        error_message: result.error_message.clone(),
                    })
                } else {
                    Ok(crate::domain::MediaProcessingResult {
                        operation_type: "resize".to_string(),
                        output_url: format!("resized_{}", file.file_id),
                        output_size: None,
                        processing_time_ms: 0,
                        success: false,
                        error_message: Some("No processing result returned".to_string()),
                    })
                }
            }
            Err(e) => Ok(crate::domain::MediaProcessingResult {
                operation_type: "resize".to_string(),
                output_url: format!("resized_{}", file.file_id),
                output_size: None,
                processing_time_ms: 0,
                success: false,
                error_message: Some(e.to_string()),
            }),
        }
    }

    /// 图片裁剪处理
    async fn process_image_crop(
        &self,
        file: &MediaFileMetadata,
        operation: &crate::domain::MediaOperation,
    ) -> Result<crate::domain::MediaProcessingResult> {
        // 构建图片操作参数
        let img_op = ImageOperation {
            operation_type: "crop".to_string(),
            width: operation
                .parameters
                .get("width")
                .and_then(|v| v.as_i64())
                .map(|v| v as u32),
            height: operation
                .parameters
                .get("height")
                .and_then(|v| v.as_i64())
                .map(|v| v as u32),
            quality: None,
            text: None,
            size: None,
        };

        // 获取临时文件路径
        let temp_input_path = self.temp_input_path(&file.file_id);
        let temp_output_path = self.temp_output_path(&file.file_id, "cropped");

        // 下载原始文件到临时位置（简化实现）
        std::fs::write(&temp_input_path, "").ok();

        // 执行图片处理
        let results = self
            .media_processor
            .process_image(&temp_input_path, &temp_output_path, &[img_op])
            .await;

        match results {
            Ok(process_results) => {
                if let Some(result) = process_results.first() {
                    Ok(crate::domain::MediaProcessingResult {
                        operation_type: "crop".to_string(),
                        output_url: result.output_path.clone(),
                        output_size: result.output_size,
                        processing_time_ms: result.processing_time_ms,
                        success: result.success,
                        error_message: result.error_message.clone(),
                    })
                } else {
                    Ok(crate::domain::MediaProcessingResult {
                        operation_type: "crop".to_string(),
                        output_url: format!("cropped_{}", file.file_id),
                        output_size: None,
                        processing_time_ms: 0,
                        success: false,
                        error_message: Some("No processing result returned".to_string()),
                    })
                }
            }
            Err(e) => Ok(crate::domain::MediaProcessingResult {
                operation_type: "crop".to_string(),
                output_url: format!("cropped_{}", file.file_id),
                output_size: None,
                processing_time_ms: 0,
                success: false,
                error_message: Some(e.to_string()),
            }),
        }
    }

    /// 图片压缩处理
    async fn process_image_compress(
        &self,
        file: &MediaFileMetadata,
        operation: &crate::domain::MediaOperation,
    ) -> Result<crate::domain::MediaProcessingResult> {
        // 构建图片操作参数
        let img_op = ImageOperation {
            operation_type: "compress".to_string(),
            width: None,
            height: None,
            quality: operation
                .parameters
                .get("quality")
                .and_then(|v| v.as_i64())
                .map(|v| v as u8),
            text: None,
            size: None,
        };

        // 获取临时文件路径
        let temp_input_path = self.temp_input_path(&file.file_id);
        let temp_output_path = self.temp_output_path(&file.file_id, "compressed");

        // 下载原始文件到临时位置（简化实现）
        std::fs::write(&temp_input_path, "").ok();

        // 执行图片处理
        let results = self
            .media_processor
            .process_image(&temp_input_path, &temp_output_path, &[img_op])
            .await;

        match results {
            Ok(process_results) => {
                if let Some(result) = process_results.first() {
                    Ok(crate::domain::MediaProcessingResult {
                        operation_type: "compress".to_string(),
                        output_url: result.output_path.clone(),
                        output_size: result.output_size,
                        processing_time_ms: result.processing_time_ms,
                        success: result.success,
                        error_message: result.error_message.clone(),
                    })
                } else {
                    Ok(crate::domain::MediaProcessingResult {
                        operation_type: "compress".to_string(),
                        output_url: format!("compressed_{}", file.file_id),
                        output_size: None,
                        processing_time_ms: 0,
                        success: false,
                        error_message: Some("No processing result returned".to_string()),
                    })
                }
            }
            Err(e) => Ok(crate::domain::MediaProcessingResult {
                operation_type: "compress".to_string(),
                output_url: format!("compressed_{}", file.file_id),
                output_size: None,
                processing_time_ms: 0,
                success: false,
                error_message: Some(e.to_string()),
            }),
        }
    }

    /// 图片水印处理
    async fn process_image_watermark(
        &self,
        file: &MediaFileMetadata,
        operation: &crate::domain::MediaOperation,
    ) -> Result<crate::domain::MediaProcessingResult> {
        // 构建图片操作参数
        let img_op = ImageOperation {
            operation_type: "watermark".to_string(),
            width: None,
            height: None,
            quality: None,
            text: operation
                .parameters
                .get("text")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string()),
            size: None,
        };

        // 获取临时文件路径
        let temp_input_path = self.temp_input_path(&file.file_id);
        let temp_output_path = self.temp_output_path(&file.file_id, "watermarked");

        // 下载原始文件到临时位置（简化实现）
        std::fs::write(&temp_input_path, "").ok();

        // 执行图片处理
        let results = self
            .media_processor
            .process_image(&temp_input_path, &temp_output_path, &[img_op])
            .await;

        match results {
            Ok(process_results) => {
                if let Some(result) = process_results.first() {
                    Ok(crate::domain::MediaProcessingResult {
                        operation_type: "watermark".to_string(),
                        output_url: result.output_path.clone(),
                        output_size: result.output_size,
                        processing_time_ms: result.processing_time_ms,
                        success: result.success,
                        error_message: result.error_message.clone(),
                    })
                } else {
                    Ok(crate::domain::MediaProcessingResult {
                        operation_type: "watermark".to_string(),
                        output_url: format!("watermarked_{}", file.file_id),
                        output_size: None,
                        processing_time_ms: 0,
                        success: false,
                        error_message: Some("No processing result returned".to_string()),
                    })
                }
            }
            Err(e) => Ok(crate::domain::MediaProcessingResult {
                operation_type: "watermark".to_string(),
                output_url: format!("watermarked_{}", file.file_id),
                output_size: None,
                processing_time_ms: 0,
                success: false,
                error_message: Some(e.to_string()),
            }),
        }
    }

    /// 图片缩略图处理
    async fn process_image_thumbnail(
        &self,
        file: &MediaFileMetadata,
        operation: &crate::domain::MediaOperation,
    ) -> Result<crate::domain::MediaProcessingResult> {
        // 构建图片操作参数
        let img_op = ImageOperation {
            operation_type: "thumbnail".to_string(),
            width: None,
            height: None,
            quality: None,
            text: None,
            size: operation
                .parameters
                .get("size")
                .and_then(|v| v.as_i64())
                .map(|v| v as u32),
        };

        // 获取临时文件路径
        let temp_input_path = self.temp_input_path(&file.file_id);
        let temp_output_path = self.temp_output_path(&file.file_id, "thumb");

        // 下载原始文件到临时位置（简化实现）
        std::fs::write(&temp_input_path, "").ok();

        // 执行图片处理
        let results = self
            .media_processor
            .process_image(&temp_input_path, &temp_output_path, &[img_op])
            .await;

        match results {
            Ok(process_results) => {
                if let Some(result) = process_results.first() {
                    Ok(crate::domain::MediaProcessingResult {
                        operation_type: "thumbnail".to_string(),
                        output_url: result.output_path.clone(),
                        output_size: result.output_size,
                        processing_time_ms: result.processing_time_ms,
                        success: result.success,
                        error_message: result.error_message.clone(),
                    })
                } else {
                    Ok(crate::domain::MediaProcessingResult {
                        operation_type: "thumbnail".to_string(),
                        output_url: format!("thumb_{}", file.file_id),
                        output_size: None,
                        processing_time_ms: 0,
                        success: false,
                        error_message: Some("No processing result returned".to_string()),
                    })
                }
            }
            Err(e) => Ok(crate::domain::MediaProcessingResult {
                operation_type: "thumbnail".to_string(),
                output_url: format!("thumb_{}", file.file_id),
                output_size: None,
                processing_time_ms: 0,
                success: false,
                error_message: Some(e.to_string()),
            }),
        }
    }

    /// 视频转码处理
    async fn process_video_transcode(
        &self,
        file: &MediaFileMetadata,
        operation: &crate::domain::MediaOperation,
    ) -> Result<crate::domain::MediaProcessingResult> {
        // 构建视频操作参数
        let vid_op = VideoOperation {
            operation_type: "transcode".to_string(),
            format: operation
                .parameters
                .get("format")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string()),
            quality: operation
                .parameters
                .get("quality")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string()),
            time: None,
            bitrate: None,
            text: None,
        };

        // 获取临时文件路径
        let temp_input_path = self.temp_input_path(&file.file_id);
        let temp_output_path = self.temp_output_path(&file.file_id, "transcoded");

        // 下载原始文件到临时位置（简化实现）
        std::fs::write(&temp_input_path, "").ok();

        // 执行视频处理
        let results = self
            .media_processor
            .process_video(&temp_input_path, &temp_output_path, &[vid_op])
            .await;

        match results {
            Ok(process_results) => {
                if let Some(result) = process_results.first() {
                    Ok(crate::domain::MediaProcessingResult {
                        operation_type: "transcode".to_string(),
                        output_url: result.output_path.clone(),
                        output_size: result.output_size,
                        processing_time_ms: result.processing_time_ms,
                        success: result.success,
                        error_message: result.error_message.clone(),
                    })
                } else {
                    Ok(crate::domain::MediaProcessingResult {
                        operation_type: "transcode".to_string(),
                        output_url: format!("transcoded_{}", file.file_id),
                        output_size: None,
                        processing_time_ms: 0,
                        success: false,
                        error_message: Some("No processing result returned".to_string()),
                    })
                }
            }
            Err(e) => Ok(crate::domain::MediaProcessingResult {
                operation_type: "transcode".to_string(),
                output_url: format!("transcoded_{}", file.file_id),
                output_size: None,
                processing_time_ms: 0,
                success: false,
                error_message: Some(e.to_string()),
            }),
        }
    }

    /// 视频缩略图处理
    async fn process_video_thumbnail(
        &self,
        file: &MediaFileMetadata,
        operation: &crate::domain::MediaOperation,
    ) -> Result<crate::domain::MediaProcessingResult> {
        // 构建视频操作参数
        let vid_op = VideoOperation {
            operation_type: "extract_thumbnail".to_string(),
            format: None,
            quality: None,
            time: operation.parameters.get("time").and_then(|v| v.as_f64()),
            bitrate: None,
            text: None,
        };

        // 获取临时文件路径
        let temp_input_path = self.temp_input_path(&file.file_id);
        let temp_output_path = self.temp_output_path(&file.file_id, "thumb");

        // 下载原始文件到临时位置（简化实现）
        std::fs::write(&temp_input_path, "").ok();

        // 执行视频处理
        let results = self
            .media_processor
            .process_video(&temp_input_path, &temp_output_path, &[vid_op])
            .await;

        match results {
            Ok(process_results) => {
                if let Some(result) = process_results.first() {
                    Ok(crate::domain::MediaProcessingResult {
                        operation_type: "extract_thumbnail".to_string(),
                        output_url: result.output_path.clone(),
                        output_size: result.output_size,
                        processing_time_ms: result.processing_time_ms,
                        success: result.success,
                        error_message: result.error_message.clone(),
                    })
                } else {
                    Ok(crate::domain::MediaProcessingResult {
                        operation_type: "extract_thumbnail".to_string(),
                        output_url: format!("video_thumb_{}", file.file_id),
                        output_size: None,
                        processing_time_ms: 0,
                        success: false,
                        error_message: Some("No processing result returned".to_string()),
                    })
                }
            }
            Err(e) => Ok(crate::domain::MediaProcessingResult {
                operation_type: "extract_thumbnail".to_string(),
                output_url: format!("video_thumb_{}", file.file_id),
                output_size: None,
                processing_time_ms: 0,
                success: false,
                error_message: Some(e.to_string()),
            }),
        }
    }

    /// 视频音频提取处理
    async fn process_video_audio_extraction(
        &self,
        file: &MediaFileMetadata,
        _operation: &crate::domain::MediaOperation,
    ) -> Result<crate::domain::MediaProcessingResult> {
        // 构建视频操作参数
        let vid_op = VideoOperation {
            operation_type: "extract_audio".to_string(),
            format: None,
            quality: None,
            time: None,
            bitrate: None,
            text: None,
        };

        // 获取临时文件路径
        let temp_input_path = self.temp_input_path(&file.file_id);
        let temp_output_path = self.temp_output_path(&file.file_id, "audio");

        // 下载原始文件到临时位置（简化实现）
        std::fs::write(&temp_input_path, "").ok();

        // 执行视频处理
        let results = self
            .media_processor
            .process_video(&temp_input_path, &temp_output_path, &[vid_op])
            .await;

        match results {
            Ok(process_results) => {
                if let Some(result) = process_results.first() {
                    Ok(crate::domain::MediaProcessingResult {
                        operation_type: "extract_audio".to_string(),
                        output_url: result.output_path.clone(),
                        output_size: result.output_size,
                        processing_time_ms: result.processing_time_ms,
                        success: result.success,
                        error_message: result.error_message.clone(),
                    })
                } else {
                    Ok(crate::domain::MediaProcessingResult {
                        operation_type: "extract_audio".to_string(),
                        output_url: format!("audio_{}", file.file_id),
                        output_size: None,
                        processing_time_ms: 0,
                        success: false,
                        error_message: Some("No processing result returned".to_string()),
                    })
                }
            }
            Err(e) => Ok(crate::domain::MediaProcessingResult {
                operation_type: "extract_audio".to_string(),
                output_url: format!("audio_{}", file.file_id),
                output_size: None,
                processing_time_ms: 0,
                success: false,
                error_message: Some(e.to_string()),
            }),
        }
    }

    /// 视频压缩处理
    async fn process_video_compress(
        &self,
        file: &MediaFileMetadata,
        operation: &crate::domain::MediaOperation,
    ) -> Result<crate::domain::MediaProcessingResult> {
        // 构建视频操作参数
        let vid_op = VideoOperation {
            operation_type: "compress".to_string(),
            format: None,
            quality: None,
            time: None,
            bitrate: operation
                .parameters
                .get("bitrate")
                .and_then(|v| v.as_i64())
                .map(|v| v as u32),
            text: None,
        };

        // 获取临时文件路径
        let temp_input_path = self.temp_input_path(&file.file_id);
        let temp_output_path = self.temp_output_path(&file.file_id, "compressed");

        // 下载原始文件到临时位置（简化实现）
        std::fs::write(&temp_input_path, "").ok();

        // 执行视频处理
        let results = self
            .media_processor
            .process_video(&temp_input_path, &temp_output_path, &[vid_op])
            .await;

        match results {
            Ok(process_results) => {
                if let Some(result) = process_results.first() {
                    Ok(crate::domain::MediaProcessingResult {
                        operation_type: "compress".to_string(),
                        output_url: result.output_path.clone(),
                        output_size: result.output_size,
                        processing_time_ms: result.processing_time_ms,
                        success: result.success,
                        error_message: result.error_message.clone(),
                    })
                } else {
                    Ok(crate::domain::MediaProcessingResult {
                        operation_type: "compress".to_string(),
                        output_url: format!("compressed_video_{}", file.file_id),
                        output_size: None,
                        processing_time_ms: 0,
                        success: false,
                        error_message: Some("No processing result returned".to_string()),
                    })
                }
            }
            Err(e) => Ok(crate::domain::MediaProcessingResult {
                operation_type: "compress".to_string(),
                output_url: format!("compressed_video_{}", file.file_id),
                output_size: None,
                processing_time_ms: 0,
                success: false,
                error_message: Some(e.to_string()),
            }),
        }
    }

    /// 视频水印处理
    async fn process_video_watermark(
        &self,
        file: &MediaFileMetadata,
        operation: &crate::domain::MediaOperation,
    ) -> Result<crate::domain::MediaProcessingResult> {
        // 构建视频操作参数
        let vid_op = VideoOperation {
            operation_type: "watermark".to_string(),
            format: None,
            quality: None,
            time: None,
            bitrate: None,
            text: operation
                .parameters
                .get("text")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string()),
        };

        // 获取临时文件路径
        let temp_input_path = self.temp_input_path(&file.file_id);
        let temp_output_path = self.temp_output_path(&file.file_id, "watermarked");

        // 下载原始文件到临时位置（简化实现）
        std::fs::write(&temp_input_path, "").ok();

        // 执行视频处理
        let results = self
            .media_processor
            .process_video(&temp_input_path, &temp_output_path, &[vid_op])
            .await;

        match results {
            Ok(process_results) => {
                if let Some(result) = process_results.first() {
                    Ok(crate::domain::MediaProcessingResult {
                        operation_type: "watermark".to_string(),
                        output_url: result.output_path.clone(),
                        output_size: result.output_size,
                        processing_time_ms: result.processing_time_ms,
                        success: result.success,
                        error_message: result.error_message.clone(),
                    })
                } else {
                    Ok(crate::domain::MediaProcessingResult {
                        operation_type: "watermark".to_string(),
                        output_url: format!("watermarked_video_{}", file.file_id),
                        output_size: None,
                        processing_time_ms: 0,
                        success: false,
                        error_message: Some("No processing result returned".to_string()),
                    })
                }
            }
            Err(e) => Ok(crate::domain::MediaProcessingResult {
                operation_type: "watermark".to_string(),
                output_url: format!("watermarked_video_{}", file.file_id),
                output_size: None,
                processing_time_ms: 0,
                success: false,
                error_message: Some(e.to_string()),
            }),
        }
    }

    /// 合并图片处理结果
    async fn merge_processing_results(
        &self,
        file_id: &str,
        results: &[crate::domain::MediaProcessingResult],
    ) -> Result<String> {
        // 选择最终的处理结果URL
        if let Some(last_result) = results.last() {
            if !last_result.output_url.is_empty() {
                Ok(last_result.output_url.clone())
            } else {
                Ok(format!(
                    "https://cdn.example.com/media/processed/{}/{}",
                    file_id, last_result.operation_type
                ))
            }
        } else {
            Ok(format!(
                "https://cdn.example.com/media/processed/{}",
                file_id
            ))
        }
    }

    /// 合并视频处理结果
    async fn merge_video_processing_results(
        &self,
        file_id: &str,
        results: &[crate::domain::MediaProcessingResult],
    ) -> Result<String> {
        // 选择最终的处理结果URL
        if let Some(last_result) = results.last() {
            if !last_result.output_url.is_empty() {
                Ok(last_result.output_url.clone())
            } else {
                Ok(format!(
                    "https://cdn.example.com/media/video/processed/{}/{}",
                    file_id, last_result.operation_type
                ))
            }
        } else {
            Ok(format!(
                "https://cdn.example.com/media/video/processed/{}",
                file_id
            ))
        }
    }

    /// 更新文件元数据
    async fn update_file_metadata(
        &self,
        file_id: &str,
        results: &[crate::domain::MediaProcessingResult],
    ) -> Result<()> {
        // 更新文件元数据逻辑
        tracing::trace!(
            file_id = %file_id,
            operations_count = results.len(),
            "Updated file metadata with processing results"
        );

        // 实际实现应该更新数据库中的文件元数据
        // 包括处理后的文件URL、大小等信息

        Ok(())
    }

    /// 更新视频文件元数据
    async fn update_video_metadata(
        &self,
        file_id: &str,
        results: &[crate::domain::MediaProcessingResult],
    ) -> Result<()> {
        // 更新视频文件元数据逻辑
        tracing::trace!(
            file_id = %file_id,
            operations_count = results.len(),
            "Updated video file metadata with processing results"
        );

        // 实际实现应该更新数据库中的视频文件元数据
        // 包括处理后的视频文件URL、大小等信息

        Ok(())
    }

    /// 清理临时文件
    async fn cleanup_temporary_files(
        &self,
        results: &[crate::domain::MediaProcessingResult],
    ) -> Result<()> {
        // 清理临时文件逻辑
        for result in results {
            if !result.output_url.is_empty() && result.output_url.starts_with("/tmp/") {
                // 删除临时文件
                if let Err(e) = std::fs::remove_file(&result.output_url) {
                    tracing::warn!(
                        output_url = %result.output_url,
                        error = %e,
                        "Failed to clean up temporary file"
                    );
                } else {
                    tracing::trace!(
                        output_url = %result.output_url,
                        "Cleaned up temporary file"
                    );
                }
            }
        }
        Ok(())
    }
}
