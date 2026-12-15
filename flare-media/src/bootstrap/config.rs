//! `services.media`：Media 的私有段与解析后的启动配置。

use std::net::SocketAddr;

use flare_im_core_service_kit::config::{PostgresInstanceConfig, ServiceMetrics};
use flare_im_server_runtime::config::{
    ConfigError, ConfigTree, Nats, ObjectStorage, ObjectStorageResource, Postgres, Problems, Redis,
    Registry, ResourceRef, Secret, ServiceSection, Validate, ValidateContext, collect,
};
use serde::Deserialize;

use crate::infrastructure::adapters::object_store_s3::{
    ObjectStoreSettings, normalize_optional_url,
};

/// `[services.media]`。
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MediaSection {
    #[serde(default)]
    pub listen: Option<SocketAddr>,
    #[serde(default)]
    pub metrics: Option<ServiceMetrics>,
    /// 媒体元数据库；不写则不持久化元数据（只用于开发）。
    #[serde(default)]
    pub metadata_store: Option<ResourceRef<Postgres>>,
    /// 元数据缓存 Redis。
    #[serde(default)]
    pub metadata_cache: Option<ResourceRef<Redis>>,
    #[serde(default = "default_redis_namespace")]
    pub redis_namespace: String,
    #[serde(default = "default_redis_ttl_seconds")]
    pub redis_ttl_seconds: i64,
    /// 分片上传会话 Redis；不写时用 `metadata_cache`，都没有时只用进程内存。
    #[serde(default)]
    pub upload_session_store: Option<ResourceRef<Redis>>,
    /// 缺省为 `<redis_namespace>:upload`。
    #[serde(default)]
    pub upload_session_namespace: Option<String>,
    /// 对象存储；不写时只用本地文件。
    #[serde(default)]
    pub object_storage: Option<ResourceRef<ObjectStorage>>,
    /// 资源规格之外、Media 自己的对象存储设置（预签名、CDN、前缀）。
    #[serde(default)]
    pub object_store: ObjectStoreSettings,
    /// 服务级 CDN 地址，优先于 `object_store.cdn_base_url`；空白按没配处理。
    #[serde(default)]
    pub cdn_base_url: Option<String>,
    #[serde(default = "default_orphan_grace_seconds")]
    pub orphan_grace_seconds: i64,
    #[serde(default = "default_chunk_upload_dir")]
    pub chunk_upload_dir: String,
    #[serde(default = "default_chunk_ttl_seconds")]
    pub chunk_ttl_seconds: i64,
    #[serde(default = "default_max_chunk_size_bytes")]
    pub max_chunk_size_bytes: i64,
    #[serde(default)]
    pub admin_image_upload_max_bytes: Option<u64>,
    #[serde(default)]
    pub admin_image_upload_max_pixels: Option<u64>,
    #[serde(default)]
    pub admin_image_upload_max_dimension: Option<u32>,
    #[serde(default)]
    pub admin_image_upload_allowed_mime_types: Option<Vec<String>>,
    /// 可以校验 / 解析应用头像资源的签名 Service actor。
    #[serde(default)]
    pub application_media_validators: Vec<String>,
    #[serde(default)]
    pub user_image_resolvers: Vec<String>,
    #[serde(default)]
    pub local_storage_dir: Option<String>,
    #[serde(default)]
    pub local_base_url: Option<String>,
    /// 用量上报（`resources.nats.<name>`）；不写则不上报。
    #[serde(default)]
    pub usage_nats: Option<ResourceRef<Nats>>,
    /// 用量窗口（10..=3600 秒，默认 60）。
    #[serde(default)]
    pub usage_window_secs: Option<u64>,
    /// 来源审计的队列投递（`resources.nats.<name>`）；不写则证据只留在 PostgreSQL。
    #[serde(default)]
    pub audit_nats: Option<ResourceRef<Nats>>,
    /// Cell 公钥集（JSON 或目录，`FLARE_CORE_INTERNAL_CTX_PUBLIC_KEYS`）。
    #[serde(default)]
    pub internal_ctx_public_keys: Option<Secret>,
    /// 单把 Cell 公钥（`FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY`）。两者都没有时 Media 不启动。
    #[serde(default)]
    pub internal_ctx_public_key: Option<Secret>,
}

fn default_redis_namespace() -> String {
    "flare:media".into()
}
fn default_redis_ttl_seconds() -> i64 {
    3600
}
fn default_orphan_grace_seconds() -> i64 {
    86_400
}
fn default_chunk_upload_dir() -> String {
    "./data/media/chunks".into()
}
fn default_chunk_ttl_seconds() -> i64 {
    172_800
}
fn default_max_chunk_size_bytes() -> i64 {
    50 * 1024 * 1024
}

impl ServiceSection for MediaSection {
    const KEY: &'static str = "media";
}

impl Validate for MediaSection {
    fn validate(&self, _cx: &ValidateContext<'_>, out: &mut Problems) {
        for (key, value) in [
            ("redis_ttl_seconds", self.redis_ttl_seconds),
            ("orphan_grace_seconds", self.orphan_grace_seconds),
            ("chunk_ttl_seconds", self.chunk_ttl_seconds),
        ] {
            if value < 0 {
                out.push(key, "must not be negative");
            }
        }
        if self.max_chunk_size_bytes < 1_048_576 {
            out.push("max_chunk_size_bytes", "must be at least 1048576");
        }
        if let Err(message) = self.admin_image_upload().validate() {
            out.push("admin_image_upload_*", message);
        }
        if let Some(secs) = self.usage_window_secs
            && !(10..=3600).contains(&secs)
        {
            out.push("usage_window_secs", "must be between 10 and 3600");
        }
    }
}

impl MediaSection {
    fn admin_image_upload(&self) -> crate::domain::AdminImageUploadPolicy {
        let defaults = crate::domain::AdminImageUploadPolicy::default();
        crate::domain::AdminImageUploadPolicy {
            max_bytes: self
                .admin_image_upload_max_bytes
                .unwrap_or(defaults.max_bytes),
            max_pixels: self
                .admin_image_upload_max_pixels
                .unwrap_or(defaults.max_pixels),
            max_dimension: self
                .admin_image_upload_max_dimension
                .unwrap_or(defaults.max_dimension),
            allowed_mime_types: self
                .admin_image_upload_allowed_mime_types
                .clone()
                .unwrap_or(defaults.allowed_mime_types),
        }
    }
}

/// 解析好的启动配置：资源里的密钥已取值。
#[derive(Debug)]
pub struct MediaConfig {
    pub registry: Registry,
    pub service: MediaSection,
    pub postgres: Option<PostgresInstanceConfig>,
    pub redis_url: Option<String>,
    pub upload_session_redis_url: Option<String>,
    pub upload_session_namespace: String,
    pub object_storage: Option<ObjectStorageResource>,
    pub cdn_base_url: Option<String>,
    pub admin_image_upload: crate::domain::AdminImageUploadPolicy,
    pub usage_nats_url: Option<String>,
    pub audit_nats_url: Option<String>,
}

/// 服务级 `cdn_base_url` 优先，其次对象存储设置里的；两处的空白值都按没配处理。
///
/// 空串若原样进领域层，`build_full_url("", key)` 返回裸对象 key，`/files/{id}` 的 307 就成了相对地址。
fn resolve_cdn_base_url(service: &Option<String>, object_store: &Option<String>) -> Option<String> {
    normalize_optional_url(service).or_else(|| normalize_optional_url(object_store))
}

/// An optional reference that failed to resolve is `None`; an absent one is `Some(None)`.
fn resolved<T>(value: Option<Option<T>>) -> Option<Option<T>> {
    value.map_or(Some(None), |v| v.map(Some))
}

impl MediaConfig {
    pub fn load(tree: &ConfigTree) -> Result<Self, ConfigError> {
        collect(|p| {
            let service: MediaSection = p.take(tree.service())?;
            let postgres = service
                .metadata_store
                .as_ref()
                .map(|r| p.take(flare_im_core_service_kit::config::postgres(tree, r)));
            let redis_url = service
                .metadata_cache
                .as_ref()
                .map(|r| p.take(tree.resource(r)).map(|s| s.url.expose().to_string()));
            let upload_redis_url = service
                .upload_session_store
                .as_ref()
                .map(|r| p.take(tree.resource(r)).map(|s| s.url.expose().to_string()));
            let object_storage = service
                .object_storage
                .as_ref()
                .map(|r| p.take(tree.resource(r)));
            let usage_nats_url = service
                .usage_nats
                .as_ref()
                .map(|r| p.take(flare_im_core_service_kit::config::nats_url(tree, r)));
            let audit_nats_url = service
                .audit_nats
                .as_ref()
                .map(|r| p.take(flare_im_core_service_kit::config::nats_url(tree, r)));
            let postgres = resolved(postgres)?;
            let redis_url = resolved(redis_url)?;
            let upload_redis_url = resolved(upload_redis_url)?;
            let object_storage = resolved(object_storage)?;
            let usage_nats_url = resolved(usage_nats_url)?;
            let audit_nats_url = resolved(audit_nats_url)?;
            Some(Self {
                registry: tree.runtime().registry.clone(),
                postgres,
                upload_session_redis_url: upload_redis_url.or_else(|| redis_url.clone()),
                redis_url,
                upload_session_namespace: service
                    .upload_session_namespace
                    .clone()
                    .unwrap_or_else(|| format!("{}:upload", service.redis_namespace)),
                object_storage,
                cdn_base_url: resolve_cdn_base_url(
                    &service.cdn_base_url,
                    &service.object_store.cdn_base_url,
                ),
                admin_image_upload: service.admin_image_upload(),
                usage_nats_url,
                audit_nats_url,
                service,
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(value: &str) -> Option<String> {
        Some(value.to_string())
    }

    /// 两处都是空白时不能变成 `Some("")` 传给领域层。
    #[test]
    fn blank_cdn_base_url_is_unset() {
        for blank in ["", "   "] {
            assert_eq!(
                resolve_cdn_base_url(&s(blank), &s(blank)),
                None,
                "blank {blank:?}"
            );
        }
    }

    /// 服务级空白时回落到对象存储设置里的 CDN；两处都有时服务级优先，且去掉首尾空白。
    #[test]
    fn service_level_cdn_wins_and_blank_falls_back_to_the_store_setting() {
        assert_eq!(
            resolve_cdn_base_url(&s(""), &s("https://cdn.example.com/m")).as_deref(),
            Some("https://cdn.example.com/m")
        );
        assert_eq!(
            resolve_cdn_base_url(
                &s(" https://svc.example.com "),
                &s("https://cdn.example.com/m")
            )
            .as_deref(),
            Some("https://svc.example.com")
        );
    }
}
