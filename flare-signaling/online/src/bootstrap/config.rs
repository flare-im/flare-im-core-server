use flare_im_core_service_kit::config::FlareAppConfig;
use flare_im_core_service_kit::tenant_runtime::TenantAccessPolicy;
use flare_im_server_runtime::error::Result;
use std::env;

#[derive(Debug, Clone)]
pub struct OnlineConfig {
    pub redis_url: String,
    pub redis_ttl_seconds: u64,
    pub presence_prefix: String,
    /// 撤销即断的 kick 频道所在 Redis（与网关订阅的 token_store profile 同一实例）。
    pub kick_redis_url: String,
    /// kick 频道名：`{token_store namespace}:kick`，与 signaling-gateway `revoke_subscriber` 一致。
    pub kick_channel: String,
    pub tenant_runtime_postgres_url: Option<String>,
    pub tenant_policy: TenantAccessPolicy,
    /// Local fallback when a tenant has no projected device quota; zero means
    /// unlimited. A projected nonzero quota always takes precedence.
    pub max_online_devices_per_user: u32,
    /// Push Proxy `PushService` 的 gRPC 地址（`http(s)://` 或 `discovery://<服务名>`）。配了才把
    /// 网关失联时被清扫的设备交接给推送通道，并在踢线、身份会话吊销、设备被顶下线时吊销那台设备的
    /// 推送绑定；不配则清扫只移除会话，踢线也不动绑定。
    pub push_proxy_url: Option<String>,
}

impl OnlineConfig {
    /// 从应用配置加载（新方式，推荐）
    pub fn load(app: &FlareAppConfig) -> Result<Self> {
        let service_config = app.signaling_online_service();

        // 解析 Redis 配置引用
        let redis_url = env::var("FLARE_CORE_SIGNALING_ONLINE_REDIS_URL")
            .ok()
            .or_else(|| {
                if let Some(redis_name) = &service_config.redis {
                    app.redis_profile(redis_name)
                        .map(|profile| profile.url.clone())
                } else {
                    None
                }
            })
            .unwrap_or_else(|| "redis://127.0.0.1:6379/0".to_string());

        // 会话 TTL 是网关宕机清扫之外的第二道保险。活连接的续期由客户端心跳触发（网关按连接
        // 节流至多 10s 一次，心跳间隔又小于网关 90s 的判死时限），远小于 600s，不会误过期；
        // 网关没了的会话最迟 10 分钟消失。
        let redis_ttl_seconds = env::var("FLARE_CORE_SIGNALING_ONLINE_REDIS_TTL")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .or(service_config.online_ttl_seconds)
            .unwrap_or(600);

        let presence_prefix = env::var("FLARE_CORE_SIGNALING_ONLINE_PRESENCE_PREFIX")
            .ok()
            .or_else(|| service_config.presence_prefix.clone())
            .unwrap_or_else(|| "presence:user".to_string());

        // KickTenant 踢连接要让网关真的关 socket：复用 api-gateway / signaling-gateway 已有的
        // `{namespace}:kick` 频道（token_store profile）。
        let token_store = app.redis_profile("token_store");
        let kick_redis_url = env::var("FLARE_CORE_SIGNALING_ONLINE_KICK_REDIS_URL")
            .ok()
            .or_else(|| token_store.map(|profile| profile.url.clone()))
            .unwrap_or_else(|| redis_url.clone());
        let kick_channel = env::var("FLARE_CORE_SIGNALING_ONLINE_KICK_CHANNEL")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| {
                let namespace = token_store
                    .and_then(|profile| profile.namespace.clone())
                    .unwrap_or_else(|| "flare".to_string());
                format!("{namespace}:kick")
            });

        let tenant_runtime_postgres_url =
            env::var("FLARE_CORE_SIGNALING_ONLINE_TENANT_RUNTIME_POSTGRES_URL")
                .ok()
                .filter(|value| !value.trim().is_empty())
                .or_else(|| {
                    app.postgres_profile("tenant_runtime")
                        .map(|profile| profile.url.clone())
                });
        let tenant_policy =
            TenantAccessPolicy::from_env("FLARE_CORE_SIGNALING_ONLINE_TENANT_POLICY")
                .map_err(flare_im_server_runtime::error::FlareError::system)?
                .unwrap_or_default();
        if tenant_policy == TenantAccessPolicy::Strict && tenant_runtime_postgres_url.is_none() {
            return Err(flare_im_server_runtime::error::FlareError::system(
                "FLARE_CORE_SIGNALING_ONLINE_TENANT_POLICY=strict requires tenant_runtime Postgres",
            ));
        }
        let max_online_devices_per_user = env::var(
            "FLARE_CORE_SIGNALING_ONLINE_MAX_DEVICES_PER_USER",
        )
        .ok()
        .map(|value| value.parse::<u32>())
        .transpose()
        .map_err(|_| {
            flare_im_server_runtime::error::FlareError::system(
                "FLARE_CORE_SIGNALING_ONLINE_MAX_DEVICES_PER_USER must be an unsigned integer",
            )
        })?
        .unwrap_or(0);

        // 没有缺省地址：Push Proxy 在哪、要不要接由部署决定，不配就不调用它。
        let push_proxy_url = env::var("FLARE_CORE_SIGNALING_ONLINE_PUSH_PROXY_URL")
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());

        Ok(Self {
            redis_url,
            redis_ttl_seconds,
            presence_prefix,
            kick_redis_url,
            kick_channel,
            tenant_runtime_postgres_url,
            tenant_policy,
            max_online_devices_per_user,
            push_proxy_url,
        })
    }
}
