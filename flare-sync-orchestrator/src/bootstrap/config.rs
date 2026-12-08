//! `services.sync_orchestrator`：同步编排服务的私有段与加载。

use std::net::SocketAddr;

use flare_im_core_service_kit::config::{self as kit, ServiceMetrics};
use flare_im_server_runtime::config::{
    ConfigError, ConfigTree, Problems, Redis, Registry, ResourceRef, Secret, ServiceSection,
    Validate, ValidateContext, collect,
};
use serde::Deserialize;

use crate::domain::ports::{
    DEFAULT_BOOTSTRAP_PAGE_CACHE_TTL_MS, DEFAULT_SYNC_CURSOR_CACHE_CAPACITY,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SyncOrchestratorSection {
    /// 缺省用服务目录的默认端口。
    #[serde(default)]
    pub listen: Option<SocketAddr>,
    #[serde(default)]
    pub metrics: Option<ServiceMetrics>,
    /// 会话版本索引所在的 Redis（Orchestrator 写的 `sync:conversation:*` 键）；不配则不给版本提示。
    #[serde(default)]
    pub version_index_redis: Option<ResourceRef<Redis>>,
    /// L1 同步游标缓存上限（条）。
    #[serde(default = "default_cursor_cache_capacity")]
    pub cursor_cache_capacity: usize,
    /// 分页续拉 bootstrap 快照缓存 TTL（毫秒，0=禁用）。
    #[serde(default = "default_bootstrap_page_cache_ttl_ms")]
    pub bootstrap_page_cache_ttl_ms: u64,
    /// Cell 公钥：验每次同步读带的 `x-flare-ctx`，没有就不启动。
    #[serde(default = "default_internal_ctx_public_key")]
    pub internal_ctx_public_key: Secret,
}

fn default_cursor_cache_capacity() -> usize {
    DEFAULT_SYNC_CURSOR_CACHE_CAPACITY
}
fn default_bootstrap_page_cache_ttl_ms() -> u64 {
    DEFAULT_BOOTSTRAP_PAGE_CACHE_TTL_MS
}
fn default_internal_ctx_public_key() -> Secret {
    Secret::env_default("FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY")
}

impl ServiceSection for SyncOrchestratorSection {
    const KEY: &'static str = "sync_orchestrator";
}

impl Validate for SyncOrchestratorSection {
    fn validate(&self, _cx: &ValidateContext<'_>, out: &mut Problems) {
        if self.cursor_cache_capacity == 0 {
            out.push("cursor_cache_capacity", "must be positive");
        }
    }
}

pub struct SyncOrchestratorConfig {
    pub registry: Registry,
    pub section: SyncOrchestratorSection,
    pub version_index_redis_url: Option<String>,
}

impl SyncOrchestratorConfig {
    pub fn load(tree: &ConfigTree) -> Result<Self, ConfigError> {
        collect(|p| {
            // product 段同时设定指标的 app_id 标签策略（product.metrics.app_labels）。
            let product = p.take(kit::CoreProduct::load(tree));
            let section: SyncOrchestratorSection = p.take(tree.service())?;
            let version_index_redis_url = match &section.version_index_redis {
                Some(r) => Some(p.take(kit::redis(tree, r))?.url),
                None => None,
            };
            product?;
            Some(Self {
                registry: tree.runtime().registry.clone(),
                section,
                version_index_redis_url,
            })
        })
    }
}
