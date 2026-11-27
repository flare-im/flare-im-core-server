//! 调外部能力的端口：媒体转码（图片 / 视频处理）。

use flare_im_server_runtime::error::Result;

/// 图片处理操作
#[derive(Debug, Clone)]
pub struct ImageOperation {
    pub operation_type: String,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub quality: Option<u8>,
    pub text: Option<String>,
    pub size: Option<u32>,
}

/// 视频处理操作
#[derive(Debug, Clone)]
pub struct VideoOperation {
    pub operation_type: String,
    pub format: Option<String>,
    pub quality: Option<String>,
    pub time: Option<f64>,
    pub bitrate: Option<u32>,
    pub text: Option<String>,
}

/// 媒体处理结果
#[derive(Debug, Clone)]
pub struct ProcessingResult {
    pub operation_type: String,
    pub output_path: String,
    pub output_size: Option<u64>,
    pub processing_time_ms: u64,
    pub success: bool,
    pub error_message: Option<String>,
}

/// 媒体处理端口：按操作列表处理输入文件，实现见 `infrastructure::media_processor`
#[async_trait::async_trait]
pub trait MediaProcessingPort: Send + Sync {
    async fn process_image(
        &self,
        input_path: &str,
        output_path: &str,
        operations: &[ImageOperation],
    ) -> Result<Vec<ProcessingResult>>;

    async fn process_video(
        &self,
        input_path: &str,
        output_path: &str,
        operations: &[VideoOperation],
    ) -> Result<Vec<ProcessingResult>>;
}
