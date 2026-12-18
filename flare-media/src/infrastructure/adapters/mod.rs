//! 端口实现：对象存储、元数据缓存、本地存储、上传会话、消息附件读取、媒体转码。

pub mod image_variant;
pub mod local_store_filesystem;
pub mod media_processor_ffmpeg;
pub mod message_attachment_grpc;
pub mod metadata_cache_redis;
pub mod object_store_s3;
pub mod upload_session_fallback;
pub mod upload_session_memory;
pub mod upload_session_redis;
