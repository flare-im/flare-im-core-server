//! 发现与静态地址簿的统一视图：服务按 `registry` 段选择注册中心或静态地址。

use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};
use flare_im_server_runtime::config::{Registry, RegistryMode};

use flare_im_server_runtime::discovery::DiscoveryTuning;

/// 非静态模式下交给发现与注册的参数，由 `registry` 段换算。
#[derive(Debug, Clone)]
pub struct RegistryConfig {
    /// `consul` 或 `etcd`。
    pub registry_type: String,
    pub endpoints: Vec<String>,
    pub namespace: String,
    pub ttl: u64,
    /// round_robin、random、consistent_hash、least_connections。
    pub load_balance_strategy: String,
    /// 缓存、刷新、健康过滤、对外地址等调优值。
    pub tuning: DiscoveryTuning,
}

/// 发现所需的配置视图。
pub trait RegistryView {
    /// 非静态模式下的注册中心参数；静态模式为 `None`（不注册、不发现）。
    fn registry_config(&self) -> Option<RegistryConfig>;
    /// 是否走静态地址簿。
    fn static_mode(&self) -> bool;
    /// 静态地址簿里同 Cell 依赖（按发现名）的地址。
    fn static_endpoint(&self, dependency: &str) -> Result<String>;
}

impl<T: RegistryView + ?Sized> RegistryView for std::sync::Arc<T> {
    fn registry_config(&self) -> Option<RegistryConfig> {
        (**self).registry_config()
    }
    fn static_mode(&self) -> bool {
        (**self).static_mode()
    }
    fn static_endpoint(&self, dependency: &str) -> Result<String> {
        (**self).static_endpoint(dependency)
    }
}

impl RegistryView for Registry {
    fn registry_config(&self) -> Option<RegistryConfig> {
        let registry_type = match self.mode {
            RegistryMode::Static => return None,
            RegistryMode::Consul => "consul",
            RegistryMode::Etcd => "etcd",
        };
        Some(RegistryConfig {
            registry_type: registry_type.to_string(),
            endpoints: self.endpoints.clone(),
            namespace: self.namespace.clone(),
            ttl: self.ttl_secs,
            tuning: DiscoveryTuning::from_registry(self),
            load_balance_strategy: format!("{:?}", self.load_balance).chars().fold(
                String::new(),
                |mut out, c| {
                    if c.is_uppercase() && !out.is_empty() {
                        out.push('_');
                    }
                    out.push(c.to_ascii_lowercase());
                    out
                },
            ),
        })
    }

    fn static_mode(&self) -> bool {
        self.mode == RegistryMode::Static
    }

    fn static_endpoint(&self, dependency: &str) -> Result<String> {
        let config_error = |message: String| {
            ErrorBuilder::new(ErrorCode::ConfigurationError, message).build_error()
        };
        let entry = crate::config::catalog_entry(dependency)
            .ok_or_else(|| config_error(format!("{dependency} is not a Core service")))?;
        let url = self
            .static_address(crate::config::PRODUCT.name, entry.key)
            .ok_or_else(|| {
                config_error(format!(
                    "registry.static.core.{} is required for static {dependency}",
                    entry.key
                ))
            })?;
        Ok(url.as_str().trim_end_matches('/').to_string())
    }
}

/// 心跳间隔：TTL 的三分之二，至少 1 秒。
pub fn heartbeat_interval_secs(ttl_secs: u64) -> u64 {
    (ttl_secs * 2 / 3).max(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn registry(toml: &str) -> Registry {
        let value: toml::Value = toml::from_str(toml).unwrap();
        value.try_into().unwrap()
    }

    #[test]
    fn static_address_book_resolves_by_discovery_name() {
        let r = registry("[static.core]\nconversation = \"http://127.0.0.1:50090/\"\n");
        assert!(r.static_mode());
        assert!(r.registry_config().is_none());
        assert_eq!(
            r.static_endpoint("flare-conversation").unwrap(),
            "http://127.0.0.1:50090"
        );
        assert!(r.static_endpoint("flare-media").is_err());
        assert!(r.static_endpoint("flare-unknown").is_err());
    }

    #[test]
    fn consul_mode_maps_to_registry_config() {
        let r = registry(
            "mode = \"consul\"\nendpoints = [\"http://c:8500\"]\nload_balance = \"round_robin\"\n",
        );
        let c = r.registry_config().unwrap();
        assert_eq!(c.registry_type, "consul");
        assert_eq!(c.load_balance_strategy, "round_robin");
        assert_eq!(heartbeat_interval_secs(c.ttl), 20);
    }
}
