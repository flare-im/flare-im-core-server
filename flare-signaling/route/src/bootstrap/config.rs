//! `services.signaling_route`：路由服务的私有段。

use std::collections::BTreeMap;
use std::net::SocketAddr;

use flare_im_core_service_kit::config::ServiceMetrics;
use flare_im_server_runtime::config::{
    ConfigError, ConfigTree, Problems, Redis, Registry, ResourceRef, Secret, ServiceSection,
    Validate, ValidateContext, collect,
};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignalingRouteSection {
    #[serde(default)]
    pub listen: Option<SocketAddr>,
    #[serde(default)]
    pub metrics: Option<ServiceMetrics>,
    /// `svid → endpoint`；缺省 `svid.im` 路由到 orchestrator。
    #[serde(default = "default_services")]
    pub default_services: BTreeMap<String, String>,
    /// 请求不带应用时用的应用；缺省 `"0"`。
    #[serde(default)]
    pub default_app_id: Option<String>,
    #[serde(default = "default_shard_count")]
    pub shard_count: usize,
    /// 会话级 QPS 上限（流控打开时生效）。
    #[serde(default = "default_session_qps_limit")]
    pub session_qps_limit: u64,
    #[serde(default = "default_group_fanout_max")]
    pub group_fanout_max: u64,
    #[serde(default)]
    pub flow_control_enabled: bool,
    /// 会话 QPS 计数用的 Redis；开启流控时必填。
    #[serde(default)]
    pub redis: Option<ResourceRef<Redis>>,
    /// Cell 公钥：校验网关签的上行上下文。
    #[serde(default = "default_internal_ctx_public_key")]
    pub internal_ctx_public_key: Secret,
}

fn default_services() -> BTreeMap<String, String> {
    BTreeMap::from([(
        "svid.im".to_string(),
        flare_im_core_contracts::service_names::ORCHESTRATOR.to_string(),
    )])
}
fn default_shard_count() -> usize {
    64
}
fn default_session_qps_limit() -> u64 {
    50
}
fn default_group_fanout_max() -> u64 {
    2000
}
fn default_internal_ctx_public_key() -> Secret {
    Secret::env_default("FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY")
}

impl ServiceSection for SignalingRouteSection {
    const KEY: &'static str = "signaling_route";
}

impl Validate for SignalingRouteSection {
    fn validate(&self, _cx: &ValidateContext<'_>, out: &mut Problems) {
        if self.flow_control_enabled && self.redis.is_none() {
            out.push("redis", "required when flow_control_enabled = true");
        }
    }
}

pub struct RouteConfig {
    pub service: SignalingRouteSection,
    pub registry: Registry,
    /// `service.redis` 的连接串（引用了才有）。
    pub flow_control_redis_url: Option<String>,
}

impl RouteConfig {
    pub fn load(tree: &ConfigTree) -> Result<Self, ConfigError> {
        collect(|p| {
            let service: SignalingRouteSection = p.take(tree.service())?;
            let flow_control_redis_url = match &service.redis {
                Some(r) => Some(p.take(tree.resource(r))?.url.expose().to_string()),
                None => None,
            };
            Some(Self {
                registry: tree.runtime().registry.clone(),
                service,
                flow_control_redis_url,
            })
        })
    }
}
