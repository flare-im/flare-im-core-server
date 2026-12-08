//! `services.signaling_online`：在线服务的私有段。

use std::net::SocketAddr;

use flare_im_core_service_kit::app_runtime::AppAccessPolicy;
use flare_im_core_service_kit::config::ServiceMetrics;
use flare_im_server_runtime::config::{
    ConfigError, ConfigTree, Nats, Postgres, Problems, Redis, Registry, ResourceRef, Secret,
    ServiceSection, Validate, ValidateContext, collect,
};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignalingOnlineSection {
    #[serde(default)]
    pub listen: Option<SocketAddr>,
    #[serde(default)]
    pub metrics: Option<ServiceMetrics>,
    /// 会话库：会话、网关租约与连接索引（与网关、推送共用 `signaling_session`）。
    pub redis: ResourceRef<Redis>,
    /// 会话 TTL 是网关宕机清扫之外的第二道保险。活连接的续期由客户端心跳触发（网关按连接节流至多 10s
    /// 一次，心跳间隔又小于网关 90s 的判死时限），远小于 600s，不会误过期；网关没了的会话最迟 10 分钟消失。
    #[serde(default = "default_online_ttl_seconds")]
    pub online_ttl_seconds: u64,
    /// 撤销即断的 kick 频道所在 Redis（与网关订阅的 token_store 同一实例）。
    pub kick_redis: ResourceRef<Redis>,
    /// `{token_store namespace}:kick`，与 signaling-gateway 的撤销订阅一致。
    #[serde(default = "default_kick_channel")]
    pub kick_channel: String,
    /// 应用运行时投影与命令侧库（`apps` 表）；不配则不校验应用状态、不投递命令。
    #[serde(default)]
    pub postgres: Option<ResourceRef<Postgres>>,
    #[serde(default)]
    pub app_policy: AppAccessPolicy,
    /// 应用没有投影设备配额时的本地兜底；0 = 不限。投影里的非零配额总是优先。
    #[serde(default)]
    pub max_online_devices_per_user: u32,
    /// 把网关失联时被清扫的设备交接给推送通道，并在踢线、设备被顶替、身份会话吊销时吊销该设备的推送
    /// 绑定。地址取 `registry`（静态模式查地址簿 `push_proxy`）；调用以 Online 自己的身份签名，
    /// 所以打开时需要 `internal_ctx_private_key`。
    #[serde(default = "default_true")]
    pub push_proxy: bool,
    #[serde(default)]
    pub internal_ctx_private_key: Option<Secret>,
    /// Cell 公钥（单把）与公钥集；都没有时会话、在线与管理 RPC 关闭。
    #[serde(default)]
    pub internal_ctx_public_key: Option<Secret>,
    #[serde(default)]
    pub internal_ctx_public_keys: Option<Secret>,
    /// Explicit issuer grants for control-plane workload tickets.
    #[serde(default)]
    pub control_issuers: Vec<flare_im_core_service_kit::control_auth::ControlIssuerConfig>,
    /// 审计 NATS（`resources.nats.<name>`）；不配则不发审计。
    #[serde(default)]
    pub audit_nats: Option<ResourceRef<Nats>>,
    #[serde(default)]
    pub trusted_integration_principals: Vec<String>,
}

fn default_online_ttl_seconds() -> u64 {
    600
}
fn default_kick_channel() -> String {
    "flare:token:kick".into()
}
fn default_true() -> bool {
    true
}

impl ServiceSection for SignalingOnlineSection {
    const KEY: &'static str = "signaling_online";
}

impl Validate for SignalingOnlineSection {
    fn validate(&self, _cx: &ValidateContext<'_>, out: &mut Problems) {
        if self.online_ttl_seconds == 0 {
            out.push("online_ttl_seconds", "must be positive");
        }
        if self.kick_channel.trim().is_empty() {
            out.push("kick_channel", "must not be empty");
        }
        if self.app_policy == AppAccessPolicy::Strict && self.postgres.is_none() {
            out.push(
                "app_policy",
                "strict requires postgres (the app runtime database)",
            );
        }
        if self.push_proxy && self.internal_ctx_private_key.is_none() {
            out.push(
                "internal_ctx_private_key",
                "required when push_proxy = true: Online calls the push proxy as itself",
            );
        }
    }
}

pub struct OnlineConfig {
    pub service: SignalingOnlineSection,
    pub registry: Registry,
    pub redis_url: String,
    pub kick_redis_url: String,
    /// `service.postgres` 的连接串与连接数上限。
    pub app_runtime_postgres: Option<(String, u32)>,
    pub audit_nats_url: Option<String>,
}

impl OnlineConfig {
    pub fn load(tree: &ConfigTree) -> Result<Self, ConfigError> {
        collect(|p| {
            let service: SignalingOnlineSection = p.take(tree.service())?;
            let redis = p.take(tree.resource(&service.redis));
            let kick = p.take(tree.resource(&service.kick_redis));
            let postgres = service.postgres.as_ref().map(|r| {
                p.take(tree.resource(r))
                    .map(|s| (s.url.expose().to_string(), s.max_connections))
            });
            let audit = service
                .audit_nats
                .as_ref()
                .map(|r| p.take(tree.resource(r)).map(|s| s.url.expose().to_string()));
            // 引用了却取不到的资源已记进问题表，这里只把「没引用」与「取到」分开。
            let app_runtime_postgres = match postgres {
                Some(found) => Some(found?),
                None => None,
            };
            let audit_nats_url = match audit {
                Some(found) => Some(found?),
                None => None,
            };
            Some(Self {
                registry: tree.runtime().registry.clone(),
                redis_url: redis?.url.expose().to_string(),
                kick_redis_url: kick?.url.expose().to_string(),
                app_runtime_postgres,
                audit_nats_url,
                service,
            })
        })
    }
}
