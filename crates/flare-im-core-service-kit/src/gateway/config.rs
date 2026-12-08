//! 两个 HTTP 网关（API Gateway、Admin Gateway）共用的设置类型。
//!
//! 网关的私有段（`services.api_gateway` / `services.admin_gateway`）嵌入这里的类型化设置，
//! 下游路由一律是 `discovery://<发现名>`；
//! 静态注册模式与发现失败时的回退地址都取 `registry.static.core.<段键>` 地址簿，不再按网关 × 下游
//! 两两写覆盖。

use flare_im_server_runtime::config::{Problems, Validate, ValidateContext};
use serde::Deserialize;

use crate::clients::CapabilityDownstreamConfig;
pub use crate::clients::DownstreamGrpcConfig as GatewayGrpcConfig;
use crate::discovery::{RegistryView, discovery_route_authority};
use crate::service_names::{
    CAPABILITY, CONVERSATION, MEDIA, MESSAGE_INGEST, ORCHESTRATOR, PUSH_PROXY, SIGNALING_ONLINE,
    STORAGE_READER,
};

/// 哪个网关：决定缺省值与追踪名。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GatewayScope {
    Api,
    Admin,
}

impl GatewayScope {
    /// 请求体上限的缺省值：API Gateway 16 MiB，Admin Gateway 10 MiB。
    pub fn default_max_body_size(self) -> usize {
        match self {
            Self::Api => 16 * 1024 * 1024,
            Self::Admin => 10 * 1024 * 1024,
        }
    }

    /// 一次下游调用的请求超时缺省（秒）：API Gateway 10 秒；Admin Gateway 5 秒，管理调用是
    /// 操作员在等的同步请求，慢下游要尽快回 504 而不是挂住控制台。
    pub fn default_request_timeout_secs(self) -> u64 {
        match self {
            Self::Api => 10,
            Self::Admin => 5,
        }
    }
}

/// `services.api_gateway.rate_limit`：进程内令牌桶。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct RateLimitConfig {
    pub enabled: bool,
    pub requests_per_second: u32,
    pub burst_capacity: u32,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            requests_per_second: 1000,
            burst_capacity: 2000,
        }
    }
}

impl Validate for RateLimitConfig {
    fn validate(&self, _cx: &ValidateContext<'_>, out: &mut Problems) {
        if self.enabled && self.requests_per_second == 0 {
            out.push("requests_per_second", "cannot be 0 when enabled");
        }
    }
}

/// 私有段里的 `grpc`：下游调用的建连与请求超时。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct GatewayGrpcSettings {
    /// 静态地址一次建连的上限（秒）；缺省 2，与 `StaticChannelPolicy::DEFAULT` 一致。
    pub connect_timeout_secs: u64,
    /// 一次下游调用的请求超时（秒）；缺省按网关（[`GatewayScope::default_request_timeout_secs`]）。
    pub request_timeout_secs: Option<u64>,
}

impl Default for GatewayGrpcSettings {
    fn default() -> Self {
        Self {
            connect_timeout_secs: 2,
            request_timeout_secs: None,
        }
    }
}

impl Validate for GatewayGrpcSettings {
    fn validate(&self, _cx: &ValidateContext<'_>, out: &mut Problems) {
        if self.connect_timeout_secs == 0 {
            out.push("connect_timeout_secs", "cannot be 0");
        }
        // 0 会让每次下游调用立即超时。
        if self.request_timeout_secs == Some(0) {
            out.push("request_timeout_secs", "cannot be 0");
        }
    }
}

impl GatewayGrpcSettings {
    /// 下游路由：全部走 `discovery://`，静态模式与发现失败的回退取地址簿（没有条目则不回退）。
    pub fn downstream(
        &self,
        scope: GatewayScope,
        registry: &(impl RegistryView + ?Sized),
    ) -> GatewayGrpcConfig {
        let fallback = |name: &str| registry.static_endpoint(name).unwrap_or_default();
        GatewayGrpcConfig {
            media_service_url: discovery_route_authority(MEDIA),
            message_ingest_service_url: discovery_route_authority(MESSAGE_INGEST),
            message_orchestrator_service_url: discovery_route_authority(ORCHESTRATOR),
            conversation_service_url: discovery_route_authority(CONVERSATION),
            online_service_url: discovery_route_authority(SIGNALING_ONLINE),
            storage_reader_service_url: discovery_route_authority(STORAGE_READER),
            push_proxy_service_url: discovery_route_authority(PUSH_PROXY),
            media_static_fallback: fallback(MEDIA),
            message_ingest_static_fallback: fallback(MESSAGE_INGEST),
            message_orchestrator_static_fallback: fallback(ORCHESTRATOR),
            conversation_static_fallback: fallback(CONVERSATION),
            online_static_fallback: fallback(SIGNALING_ONLINE),
            storage_reader_static_fallback: fallback(STORAGE_READER),
            push_proxy_static_fallback: fallback(PUSH_PROXY),
            connect_timeout_secs: self.connect_timeout_secs,
            request_timeout_secs: self
                .request_timeout_secs
                .unwrap_or_else(|| scope.default_request_timeout_secs()),
        }
    }
}

/// Admin Gateway 的可选下游 Capability：`discovery://flare-capability`，回退取地址簿。
pub fn capability_downstream(
    registry: &(impl RegistryView + ?Sized),
) -> CapabilityDownstreamConfig {
    CapabilityDownstreamConfig {
        service_url: discovery_route_authority(CAPABILITY),
        static_fallback: registry.static_endpoint(CAPABILITY).unwrap_or_default(),
    }
}

/// 请求体上限 0 会让每个带请求体的请求都被拒。
pub fn validate_max_body_size(max_body_size: Option<usize>, out: &mut Problems) {
    if max_body_size == Some(0) {
        out.push("max_body_size", "cannot be 0");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::PRODUCT;
    use crate::discovery::StaticChannelPolicy;
    use flare_im_server_runtime::config::{ConfigArgs, ConfigError, ConfigTree, ServiceSection};
    use std::time::Duration;

    /// 测试用的私有段：只嵌入网关共用的设置。
    #[derive(Debug, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Section {
        #[serde(default)]
        max_body_size: Option<usize>,
        #[serde(default)]
        grpc: GatewayGrpcSettings,
        #[serde(default)]
        rate_limit: RateLimitConfig,
    }

    impl ServiceSection for Section {
        const KEY: &'static str = "api_gateway";
    }

    impl Validate for Section {
        fn validate(&self, cx: &ValidateContext<'_>, out: &mut Problems) {
            validate_max_body_size(self.max_body_size, out);
            out.nested("grpc", &self.grpc, cx);
            out.nested("rate_limit", &self.rate_limit, cx);
        }
    }

    fn tree(set: &[(&str, &str)], vars: &[(&str, &str)]) -> ConfigTree {
        let args = ConfigArgs {
            set: set
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            ..ConfigArgs::default()
        };
        ConfigTree::from_sources(
            &PRODUCT,
            &args,
            vars.iter().map(|(k, v)| (k.to_string(), v.to_string())),
        )
        .expect("runtime sections")
    }

    fn load(set: &[(&str, &str)], vars: &[(&str, &str)]) -> Result<Section, ConfigError> {
        tree(set, vars).service::<Section>()
    }

    fn paths(err: ConfigError) -> Vec<String> {
        err.problems.into_iter().map(|p| p.path).collect()
    }

    #[test]
    fn defaults_match_the_previous_built_in_values() {
        let section = load(&[], &[]).unwrap();
        assert!(section.rate_limit.enabled);
        assert_eq!(section.rate_limit.requests_per_second, 1000);
        assert_eq!(section.rate_limit.burst_capacity, 2000);

        let tree = tree(&[], &[]);
        let registry = &tree.runtime().registry;
        let api = section.grpc.downstream(GatewayScope::Api, registry);
        assert_eq!(api.request_timeout_secs, 10);
        assert_eq!(api.static_channel_policy(), StaticChannelPolicy::DEFAULT);
        assert_eq!(
            api.message_ingest_service_url,
            "discovery://flare-message-ingest"
        );
        assert_eq!(api.push_proxy_service_url, "discovery://flare-push-proxy");
        let admin = section.grpc.downstream(GatewayScope::Admin, registry);
        assert_eq!(admin.request_timeout_secs, 5);
    }

    /// 静态回退取地址簿；没有条目的下游不回退。
    #[test]
    fn static_fallbacks_come_from_the_address_book() {
        let tree = tree(
            &[
                ("registry.static.core.media", "\"http://media:60081\""),
                ("registry.static.core.capability", "\"http://cap:50110/\""),
            ],
            &[],
        );
        let registry = &tree.runtime().registry;
        let grpc = GatewayGrpcSettings::default().downstream(GatewayScope::Admin, registry);
        assert_eq!(grpc.media_static_fallback, "http://media:60081");
        assert_eq!(grpc.conversation_static_fallback, "");
        assert_eq!(
            capability_downstream(registry),
            CapabilityDownstreamConfig {
                service_url: "discovery://flare-capability".into(),
                static_fallback: "http://cap:50110".into(),
            }
        );
    }

    #[test]
    fn timeouts_and_body_size_reject_zero() {
        let section = load(
            &[
                ("services.api_gateway.grpc.connect_timeout_secs", "7"),
                ("services.api_gateway.grpc.request_timeout_secs", "3"),
            ],
            &[],
        )
        .unwrap();
        let grpc = section
            .grpc
            .downstream(GatewayScope::Api, &tree(&[], &[]).runtime().registry);
        assert_eq!(grpc.request_timeout_secs, 3);
        assert_eq!(
            grpc.static_channel_policy(),
            StaticChannelPolicy {
                connect_timeout: Duration::from_secs(7),
                ..StaticChannelPolicy::DEFAULT
            }
        );

        let err = load(
            &[
                ("services.api_gateway.grpc.connect_timeout_secs", "0"),
                ("services.api_gateway.grpc.request_timeout_secs", "0"),
                ("services.api_gateway.max_body_size", "0"),
            ],
            &[],
        )
        .unwrap_err();
        let mut got = paths(err);
        got.sort();
        assert_eq!(
            got,
            [
                "services.api_gateway.grpc.connect_timeout_secs",
                "services.api_gateway.grpc.request_timeout_secs",
                "services.api_gateway.max_body_size",
            ]
        );
    }

    #[test]
    fn unknown_keys_are_rejected() {
        let err = load(
            &[("services.api_gateway.grpc.media_service_url", "\"x\"")],
            &[],
        )
        .unwrap_err();
        assert!(err.to_string().contains("media_service_url"), "{err}");
    }
}
