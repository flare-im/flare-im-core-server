//! 媒资领域：实体、值对象、常量；无 IO 规则在 `aggregate`，仓储与端口 trait 在 `write_repo`、`ports`。

use std::collections::HashMap;
use std::str::FromStr;

use chrono::{DateTime, Utc};

use serde::{Deserialize, Serialize};

pub mod aggregate;
pub use aggregate::image_variant;
pub mod ports;
pub mod write_repo;

pub const STORAGE_PATH_METADATA_KEY: &str = "storage_path";
pub const STORAGE_BUCKET_METADATA_KEY: &str = "storage_bucket";
pub const FILE_CATEGORY_METADATA_KEY: &str = "file_category";
pub const MEDIA_LIFECYCLE_SCOPE_METADATA_KEY: &str = "media_lifecycle_scope";
pub const MESSAGE_MEDIA_LIFECYCLE_SCOPE: &str = "message";
pub const EXTERNAL_MEDIA_LIFECYCLE_SCOPE: &str = "external";

/// 媒体领域配置值对象（只包含领域相关的配置）
#[derive(Clone, Debug)]
pub struct MediaDomainConfig {
    /// 默认 TTL（秒）
    pub default_ttl: i64,
    /// CDN 基础 URL
    pub cdn_base_url: Option<String>,
    /// 孤儿资源宽限期（秒）
    pub orphan_grace_seconds: i64,
    /// 分块上传根目录
    pub chunk_root_dir: std::path::PathBuf,
    /// 分块 TTL（秒）
    pub chunk_ttl_seconds: i64,
    /// 最大分块大小（字节）
    pub max_chunk_size_bytes: i64,
    pub admin_image_upload: AdminImageUploadPolicy,
    /// Explicit trusted Service actor ids for the two application-media RPCs. Empty denies all.
    pub application_media_validators: Vec<String>,
    pub user_image_resolvers: Vec<String>,
}

impl MediaDomainConfig {
    pub fn new(
        default_ttl: i64,
        cdn_base_url: Option<String>,
        orphan_grace_seconds: i64,
        chunk_root_dir: std::path::PathBuf,
        chunk_ttl_seconds: i64,
        max_chunk_size_bytes: i64,
    ) -> Self {
        Self {
            default_ttl,
            cdn_base_url,
            orphan_grace_seconds,
            chunk_root_dir,
            chunk_ttl_seconds,
            max_chunk_size_bytes,
            admin_image_upload: AdminImageUploadPolicy::default(),
            application_media_validators: Vec::new(),
            user_image_resolvers: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub enum MediaAssetStatus {
    #[default]
    Pending,
    Active,
    SoftDeleted,
}

impl MediaAssetStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            MediaAssetStatus::Pending => "pending",
            MediaAssetStatus::Active => "active",
            MediaAssetStatus::SoftDeleted => "soft_deleted",
        }
    }
}

impl FromStr for MediaAssetStatus {
    type Err = ();

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "pending" => Ok(MediaAssetStatus::Pending),
            "active" => Ok(MediaAssetStatus::Active),
            "soft_deleted" => Ok(MediaAssetStatus::SoftDeleted),
            _ => Err(()),
        }
    }
}

/// 文件访问类型
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum FileAccessType {
    /// 公开文件 - 可直接访问
    Public,
    /// 私有文件 - 需要授权访问
    #[default]
    Private,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct MediaFileMetadata {
    /// Established by authenticated upload context; absent for unaudited legacy data.
    pub owner_id: Option<String>,
    pub owner_kind: MediaOwnerKind,
    pub purpose: MediaPurpose,
    pub file_id: String,
    pub file_name: String,
    pub mime_type: String,
    pub file_size: i64,
    pub url: String,
    pub cdn_url: String,
    pub md5: Option<String>,
    pub sha256: Option<String>,
    pub metadata: HashMap<String, String>,
    pub uploaded_at: DateTime<Utc>,
    pub reference_count: u64,
    pub status: MediaAssetStatus,
    pub grace_expires_at: Option<DateTime<Utc>>,
    /// 文件访问类型
    pub access_type: FileAccessType,
    pub storage_bucket: Option<String>,
    pub storage_path: Option<String>,
}

impl Default for MediaFileMetadata {
    fn default() -> Self {
        Self {
            owner_id: None,
            owner_kind: MediaOwnerKind::User,
            purpose: MediaPurpose::General,
            file_id: String::new(),
            file_name: String::new(),
            mime_type: String::new(),
            file_size: 0,
            url: String::new(),
            cdn_url: String::new(),
            md5: None,
            sha256: None,
            metadata: HashMap::new(),
            uploaded_at: Utc::now(),
            reference_count: 0,
            status: MediaAssetStatus::default(),
            grace_expires_at: None,
            access_type: FileAccessType::default(),
            storage_bucket: None,
            storage_path: None,
        }
    }
}

impl MediaFileMetadata {
    pub(crate) fn is_user_image(&self) -> bool {
        self.owner_kind == MediaOwnerKind::User && self.purpose == MediaPurpose::Image
    }

    pub fn storage_bucket(&self) -> Option<&str> {
        self.storage_bucket.as_deref().or_else(|| {
            self.metadata
                .get(STORAGE_BUCKET_METADATA_KEY)
                .map(|s| s.as_str())
        })
    }

    pub fn storage_path(&self) -> Option<&str> {
        self.storage_path.as_deref().or_else(|| {
            self.metadata
                .get(STORAGE_PATH_METADATA_KEY)
                .map(|s| s.as_str())
        })
    }

    /// 可以回给客户端的 CDN 地址：只有绝对 http(s) URL 才算，其余当作没有。
    ///
    /// 空 `cdn_base_url` 曾被拼成裸对象 key 落进 `cdn_url`，这类历史行在读取时丢弃，
    /// 调用方回退到签名 URL。
    pub fn client_cdn_url(&self) -> &str {
        if is_absolute_http_url(&self.cdn_url) {
            &self.cdn_url
        } else {
            ""
        }
    }
}

/// 是否为带主机的绝对 http(s) URL。
///
/// 要求字面上以 `http://` 或 `https://` 开头：`https:key` 这类写法 URL 解析器会补全，
/// 但作为 `Location` 时浏览器按相对地址解析。含空白或控制字符的值同样不收。
pub fn is_absolute_http_url(value: &str) -> bool {
    let lower = value.get(..8).unwrap_or(value).to_ascii_lowercase();
    (lower.starts_with("http://") || lower.starts_with("https://"))
        && !value.chars().any(|c| c.is_whitespace() || c.is_control())
        && url::Url::parse(value).is_ok_and(|parsed| {
            matches!(parsed.scheme(), "http" | "https")
                && parsed.host_str().is_some_and(|host| !host.is_empty())
        })
}

#[derive(Debug, Clone)]
pub struct PresignedUrl {
    pub url: String,
    pub cdn_url: String,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DirectUploadTransportKind {
    SinglePut,
    MultipartPut,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, Default)]
pub struct UploadedPartRecord {
    pub part_number: u32,
    pub etag: String,
    pub size: i64,
    #[serde(default)]
    pub sha256: Option<String>,
}

#[derive(Debug, Clone)]
pub struct DirectUploadSessionState {
    pub upload_id: String,
    pub file_id: String,
    pub transport_kind: DirectUploadTransportKind,
    pub bucket: String,
    pub object_key: String,
    pub storage_upload_id: Option<String>,
    pub part_size: i64,
    pub total_size: i64,
    pub total_parts: u32,
    pub upload_url: Option<String>,
    pub uploaded_parts: Vec<UploadedPartRecord>,
    pub uploaded_size: i64,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Default)]
pub struct ObjectStat {
    pub size: Option<i64>,
    pub etag: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct PresignedUploadPartUrl {
    pub part_number: u32,
    pub upload_url: String,
    pub headers: HashMap<String, String>,
}

#[derive(Debug, Clone)]
pub struct UploadContext<'a> {
    /// Trusted request app, never copied from caller-supplied upload metadata.
    pub app_id: &'a str,
    pub file_id: &'a str,
    pub file_name: &'a str,
    pub mime_type: &'a str,
    pub file_size: i64,
    pub payload: &'a [u8],
    pub file_category: String,
    pub user_id: &'a str,
    pub trace_id: Option<&'a str>,
    pub namespace: Option<&'a str>,
    pub business_tag: Option<&'a str>,
    pub metadata: HashMap<String, String>,
}

/// Injective path-segment encoding: app IDs may not alter the object hierarchy.
pub(crate) fn app_storage_segment(app_id: &str) -> String {
    let mut encoded = String::new();
    for byte in app_id.bytes() {
        if byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_' {
            encoded.push(char::from(byte));
        } else {
            use std::fmt::Write;
            write!(&mut encoded, "%{byte:02X}").expect("writing to String");
        }
    }
    encoded
}

#[derive(Debug, Clone)]
pub struct MediaReference {
    pub app_id: String,
    pub reference_id: String,
    pub file_id: String,
    pub namespace: String,
    pub owner_id: String,
    pub business_tag: Option<String>,
    pub metadata: HashMap<String, String>,
    pub created_at: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub struct MediaReferenceScope {
    pub namespace: String,
    pub owner_id: String,
    pub business_tag: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum UploadSessionStatus {
    #[default]
    Pending,
    Completed,
    Aborted,
}

/// Verified command identity and a fingerprint of its signed reason and request.
#[derive(Clone)]
pub struct StaffMediaCommand {
    pub scope: String,
    pub actor: String,
    pub operation: &'static str,
    pub key: String,
    pub fingerprint: [u8; 32],
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct StaffUploadCommit {
    pub fingerprint: [u8; 32],
    pub part_numbers: Vec<u32>,
    pub uploaded_size: i64,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct UploadSession {
    pub upload_id: String,
    /// Empty only when decoding a pre-isolation session; such sessions are refused.
    #[serde(default)]
    pub app_id: String,
    #[serde(default)]
    pub file_id: Option<String>,
    pub file_name: String,
    pub mime_type: String,
    pub file_type: String,
    pub chunk_size: i64,
    pub total_size: Option<i64>,
    pub uploaded_size: i64,
    #[serde(default)]
    pub uploaded_chunks: Vec<u32>,
    #[serde(default)]
    pub uploaded_parts: Vec<UploadedPartRecord>,
    #[serde(default)]
    pub transport_kind: Option<DirectUploadTransportKind>,
    #[serde(default)]
    pub storage_upload_id: Option<String>,
    #[serde(default)]
    pub bucket: Option<String>,
    #[serde(default)]
    pub object_key: Option<String>,
    #[serde(default)]
    pub single_part_upload_url: Option<String>,
    #[serde(default)]
    pub file_fingerprint: Option<String>,
    #[serde(default)]
    pub head_tail_sha256: Option<String>,
    #[serde(default)]
    pub full_sha256: Option<String>,
    #[serde(default)]
    pub total_parts: Option<u32>,
    /// Historical sessions serialized this as `user_id`; new sessions write
    /// only `actor_id` and its explicit actor kind.
    #[serde(alias = "user_id")]
    pub actor_id: String,
    #[serde(default)]
    pub actor_kind: UploadActorKind,
    #[serde(default)]
    pub purpose: MediaPurpose,
    pub namespace: Option<String>,
    pub business_tag: Option<String>,
    pub trace_id: Option<String>,
    pub metadata: HashMap<String, String>,
    pub status: UploadSessionStatus,
    pub expires_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    /// 正在进行的一次直传完成（合并与登记）。同一会话同时只有一个完成能领到它，其余的
    /// 在租期内得到可重试的拒绝，所以并发的两次完成只登记一次。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completion: Option<CompletionClaim>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub staff_commits: HashMap<String, StaffUploadCommit>,
}

/// 直传完成的领取记录：完成用的幂等键与租期。完成失败时由领取者凭幂等键交还；领取者
/// 中途退出时租期过后自然失效。
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CompletionClaim {
    pub token: String,
    pub lease_until: DateTime<Utc>,
}

impl UploadSession {
    pub fn has_chunk(&self, index: u32) -> bool {
        self.uploaded_chunks.contains(&index)
    }

    pub fn add_chunk(&mut self, index: u32, size: i64) {
        if !self.has_chunk(index) {
            self.uploaded_chunks.push(index);
            self.uploaded_size += size;
        }
    }

    pub fn merge_uploaded_part(&mut self, part: UploadedPartRecord) {
        if let Some(existing) = self
            .uploaded_parts
            .iter_mut()
            .find(|item| item.part_number == part.part_number)
        {
            *existing = part;
        } else {
            self.uploaded_parts.push(part);
        }
        self.uploaded_parts.sort_by_key(|item| item.part_number);
        self.uploaded_chunks = self
            .uploaded_parts
            .iter()
            .map(|item| item.part_number)
            .collect();
        self.uploaded_size = self.uploaded_parts.iter().map(|item| item.size).sum();
    }
}

/// 上传请求里客户端给出的文件描述。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UploadFileSpec {
    pub file_name: String,
    pub mime_type: String,
    pub file_size: i64,
    /// 文件类型提示（如 `FILE_TYPE_IMAGE`）；认不出时按 MIME 推断。
    pub file_type: String,
    pub metadata: HashMap<String, String>,
    pub user_id: String,
    pub trace_id: String,
    pub namespace: String,
    pub business_tag: String,
}

#[derive(Debug, Clone)]
pub struct MultipartUploadInit {
    pub file_name: String,
    pub mime_type: String,
    pub file_size: Option<i64>,
    pub file_type: String,
    pub chunk_size: i64,
    pub user_id: String,
    pub namespace: Option<String>,
    pub business_tag: Option<String>,
    pub trace_id: Option<String>,
    pub metadata: HashMap<String, String>,
}

#[derive(Debug, Clone)]
pub struct MultipartUploadSession {
    pub upload_id: String,
    pub chunk_size: i64,
    pub uploaded_size: i64,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct MultipartChunkPayload {
    pub upload_id: String,
    pub chunk_index: u32,
    pub bytes: Vec<u8>,
}

pub fn infer_file_category(file_type_hint: Option<&str>, mime_type: &str) -> String {
    let normalized_hint = file_type_hint
        .map(|value| value.trim().to_ascii_lowercase())
        .unwrap_or_default();

    let category = match normalized_hint.as_str() {
        "file_type_image" | "image" | "images" => "images",
        "file_type_video" | "video" | "videos" => "videos",
        "file_type_audio" | "audio" | "audios" => "audio",
        "file_type_document" | "document" | "documents" => "documents",
        "file_type_other" | "other" | "others" => "others",
        _ => match mime_type.split('/').next().unwrap_or_default() {
            "image" => "images",
            "video" => "videos",
            "audio" => "audio",
            "text" | "application" => "documents",
            _ => "others",
        },
    };

    category.to_string()
}

/// 媒体处理操作
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct MediaOperation {
    /// 操作类型
    #[serde(rename = "type")]
    pub r#type: String,

    /// 操作参数
    pub parameters: std::collections::HashMap<String, MediaOperationParam>,

    /// 输出格式
    pub output_format: Option<String>,

    /// 质量参数
    pub quality: Option<String>,
}

/// 媒体处理操作的一个参数值。
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
pub enum MediaOperationParam {
    Int(i64),
    Float(f64),
    Text(String),
}

impl MediaOperationParam {
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int(v) => Some(*v),
            _ => None,
        }
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Float(v) => Some(*v),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Text(v) => Some(v),
            _ => None,
        }
    }
}

/// 媒体处理结果
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct MediaProcessingResult {
    /// 操作类型
    pub operation_type: String,

    /// 输出URL
    pub output_url: String,

    /// 输出文件大小（字节）
    pub output_size: Option<u64>,

    /// 处理耗时（毫秒）
    pub processing_time_ms: u64,

    /// 是否成功
    pub success: bool,

    /// 错误消息
    pub error_message: Option<String>,
}

// ---- 属主、用途与管理端上传策略 ----

/// Persisted ownership is independent from the actor that performed the upload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaOwnerKind {
    #[default]
    User,
    Application,
}

impl MediaOwnerKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Application => "application",
        }
    }
}

impl std::str::FromStr for MediaOwnerKind {
    type Err = ();
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "user" => Ok(Self::User),
            "application" => Ok(Self::Application),
            _ => Err(()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaPurpose {
    #[default]
    General,
    Avatar,
    Image,
}

impl MediaPurpose {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::General => "general",
            Self::Avatar => "avatar",
            Self::Image => "image",
        }
    }

    pub fn is_application_image(self) -> bool {
        matches!(self, Self::Avatar | Self::Image)
    }
}

impl std::str::FromStr for MediaPurpose {
    type Err = ();
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "general" => Ok(Self::General),
            "avatar" => Ok(Self::Avatar),
            "image" => Ok(Self::Image),
            _ => Err(()),
        }
    }
}

/// Upload session access stays with the authenticated creator, even when the
/// completed asset belongs to its application.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UploadActorKind {
    #[default]
    User,
    Staff,
}

#[derive(Debug, Clone)]
pub struct AdminImageUploadPolicy {
    pub max_bytes: u64,
    pub max_pixels: u64,
    pub max_dimension: u32,
    pub allowed_mime_types: Vec<String>,
}

impl Default for AdminImageUploadPolicy {
    fn default() -> Self {
        Self {
            max_bytes: 8 * 1024 * 1024,
            max_pixels: 16_777_216,
            max_dimension: 8192,
            allowed_mime_types: ["image/png", "image/jpeg", "image/webp", "image/gif"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
        }
    }
}

impl AdminImageUploadPolicy {
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.max_bytes == 0
            || self.max_bytes > i64::MAX as u64
            || self.max_pixels == 0
            || self.max_dimension == 0
            || self.allowed_mime_types.is_empty()
            || self.allowed_mime_types.iter().any(|mime| {
                !matches!(
                    mime.as_str(),
                    "image/png" | "image/jpeg" | "image/webp" | "image/gif"
                )
            })
        {
            return Err("invalid administrative image upload policy");
        }
        Ok(())
    }
}

/// Only server-validated user avatar bytes are written under this anonymous GET prefix.
pub const PUBLIC_AVATAR_OBJECT_PREFIX: &str = "avatars";
pub const PUBLIC_AVATAR_METADATA_KEY: &str = "public_avatar";
/// A changed avatar is a new key, so an avatar object never changes and may be cached for a year.
pub const PUBLIC_AVATAR_CACHE_CONTROL: &str = "public, max-age=31536000, immutable";

/// The `Cache-Control` an object is written with: only public avatars get one.
pub fn object_cache_control(object_key: &str) -> Option<&'static str> {
    object_key
        .strip_prefix(PUBLIC_AVATAR_OBJECT_PREFIX)
        .is_some_and(|rest| rest.starts_with('/'))
        .then_some(PUBLIC_AVATAR_CACHE_CONTROL)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_public_avatar_objects_are_written_immutable() {
        assert_eq!(
            object_cache_control("avatars/app-a/images/2026/12/16/f.png"),
            Some(PUBLIC_AVATAR_CACHE_CONTROL)
        );
        for key in [
            "app-a/images/2026/12/16/f.png",
            "staging/avatars/app-a/f.png",
            "avatarsx/app-a/f.png",
            "avatars",
        ] {
            assert_eq!(object_cache_control(key), None, "{key}");
        }
    }
}
