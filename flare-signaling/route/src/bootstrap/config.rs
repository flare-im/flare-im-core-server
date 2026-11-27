use flare_im_core_contracts::tenant::normalize_tenant_id;
use flare_im_core_service_kit::config::FlareAppConfig;
use flare_im_server_runtime::error::Result;
use std::env;

/// `svid=endpoint` pairs, comma separated; unset routes `svid.im` to the orchestrator.
pub const ROUTE_SERVICES_ENV: &str = "FLARE_CORE_ROUTE_SERVICES";

#[derive(Debug, Clone)]
pub struct RouteConfig {
    pub default_services: Vec<(String, String)>,
    /// 默认租户ID
    pub default_tenant_id: Option<String>,
    /// 分片数（默认 64）
    pub shard_count: usize,
    /// 会话级 QPS 限制（默认 50）
    pub session_qps_limit: u64,
    /// 群聊 fanout 最大速率（默认 2000/s）
    pub group_fanout_max: u64,
    /// 是否开启流控（默认关闭）
    pub flow_control_enabled: bool,
    /// 会话 QPS 计数用的 Redis（`FLARE_CORE_ROUTER_REDIS_URL`）；开启流控时必填。
    pub redis_url: Option<String>,
}

impl RouteConfig {
    /// 从应用配置加载
    pub fn load(_app: &FlareAppConfig) -> Result<Self> {
        Ok(Self {
            default_services: parse_default_services(env::var(ROUTE_SERVICES_ENV).ok().as_deref()),
            default_tenant_id: env::var("FLARE_CORE_DEFAULT_TENANT_ID")
                .ok()
                .map(normalize_tenant_id),
            shard_count: env::var("FLARE_CORE_ROUTER_SHARD_COUNT")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(64),
            session_qps_limit: env::var("FLARE_CORE_ROUTER_SESSION_QPS_LIMIT")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(50),
            group_fanout_max: env::var("FLARE_CORE_ROUTER_GROUP_FANOUT_MAX")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(2000),
            flow_control_enabled: env::var("FLARE_CORE_ROUTER_FLOW_CONTROL_ENABLED")
                .ok()
                .map(|v| v.to_lowercase() == "true")
                .unwrap_or(false),
            redis_url: env::var("FLARE_CORE_ROUTER_REDIS_URL")
                .ok()
                .filter(|v| !v.trim().is_empty()),
        })
    }
}

fn parse_default_services(raw: Option<&str>) -> Vec<(String, String)> {
    let parsed: Vec<(String, String)> = raw
        .unwrap_or_default()
        .split(',')
        .filter_map(|pair| {
            let (svid, endpoint) = pair.split_once('=')?;
            let (svid, endpoint) = (svid.trim(), endpoint.trim());
            (!svid.is_empty() && !endpoint.is_empty())
                .then(|| (svid.to_string(), endpoint.to_string()))
        })
        .collect();
    if parsed.is_empty() {
        vec![(
            "svid.im".to_string(),
            flare_im_core_contracts::service_names::ORCHESTRATOR.to_string(),
        )]
    } else {
        parsed
    }
}

#[cfg(test)]
mod tests {
    use super::parse_default_services;

    #[test]
    fn unset_routes_messages_to_the_orchestrator() {
        let services = parse_default_services(None);
        assert_eq!(services.len(), 1);
        assert_eq!(services[0].0, "svid.im");
    }

    #[test]
    fn configured_pairs_replace_the_default() {
        let services = parse_default_services(Some("svid.im=http://a:1, svid.x=http://b:2,broken"));
        assert_eq!(
            services,
            vec![
                ("svid.im".to_string(), "http://a:1".to_string()),
                ("svid.x".to_string(), "http://b:2".to_string()),
            ]
        );
    }
}
