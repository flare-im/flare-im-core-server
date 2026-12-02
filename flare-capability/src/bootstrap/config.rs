//! 进程级 **启动配置**（Composition Root 输入 DTO，非领域模型）。
//!
//! 与 `flare_im_core_service_kit::config::CapabilityServiceConfig`（全局应用配置中的片段）区分：此处仅描述 **flare-capability 二进制** 的本地覆盖项。
//!
//! 下面几个子模块是只在装配时读一次的环境开关与参数：Hook 执行证据保留期、插件开发模式、支付提供方、
//! 发布者公钥、插件 Web 包开关。Hook 配置本身在 `hook_configs`，由 Ingest 热加载，这里不读。

/// `flare-capability` 进程启动配置。
#[derive(Debug, Clone)]
pub struct CapabilityServiceConfig {
    /// 能力运行时配置文件（用于 capability_runtime）
    pub runtime_config_file: Option<std::path::PathBuf>,
    /// 数据库 URL（可选，Hook 治理、策略与插件登记都在这个库）
    pub database_url: Option<String>,
    /// PostgreSQL 最大连接数
    pub postgres_max_connections: u32,
    /// PostgreSQL 最小连接数
    pub postgres_min_connections: u32,
    /// PostgreSQL 获取连接超时（秒）
    pub postgres_acquire_timeout_seconds: u64,
    /// PostgreSQL 空闲连接超时（秒）
    pub postgres_idle_timeout_seconds: u64,
    /// PostgreSQL 连接最大生命周期（秒）
    pub postgres_max_lifetime_seconds: u64,
    /// Redis of the tenant notice channel: `FLARE_CORE_CAPABILITY_NOTICE_REDIS_URL`, else the
    /// `token_store` profile (the one the gateways subscribe to). None: no notices.
    pub notice_redis_url: Option<String>,
    /// `{token_store namespace}:notice`.
    pub notice_channel: String,
    /// Services that publish tenant config notices and their topic namespaces:
    /// `FLARE_CORE_TENANT_NOTICE_PUBLISHERS` (see [`crate::domain::aggregate::NoticePublishers`]).
    pub notice_publishers: crate::domain::aggregate::NoticePublishers,
}

impl Default for CapabilityServiceConfig {
    fn default() -> Self {
        Self {
            runtime_config_file: Some(std::path::PathBuf::from(
                "config/services/flare-capability.toml",
            )),
            database_url: None,
            postgres_max_connections: 10,
            postgres_min_connections: 2,
            postgres_acquire_timeout_seconds: 10,
            postgres_idle_timeout_seconds: 300,
            postgres_max_lifetime_seconds: 1800,
            notice_redis_url: None,
            notice_channel: flare_im_core_service_kit::tenant_notice::notice_channel("flare"),
            notice_publishers: crate::domain::aggregate::NoticePublishers::default(),
        }
    }
}

pub mod hook_retention {
    //! `hook_executions` 保留期的参数：环境变量 > 运行时配置文件（`[hook_executions]`）> 默认值。超出范围
    //! 的值被忽略、用默认值（与 `capability_runtime` 相同）。写入与熔断的参数在 Ingest。

    use std::path::Path;
    use std::time::Duration;

    use flare_im_server_runtime_base::config::LayeredConfig;

    use crate::application::handlers::command::hook_retention::HookRetentionTask;

    /// 保留期清理的参数。
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct HookRetentionConfig {
        /// 关掉时不清理。
        pub enabled: bool,
        pub retention: Duration,
        pub sweep_interval: Duration,
        pub delete_batch: u32,
    }

    impl Default for HookRetentionConfig {
        fn default() -> Self {
            Self {
                enabled: true,
                retention: Duration::from_secs(7 * 86_400),
                sweep_interval: Duration::from_secs(600),
                delete_batch: 5_000,
            }
        }
    }

    impl HookRetentionConfig {
        pub fn task(&self) -> HookRetentionTask {
            HookRetentionTask {
                retention: self.retention,
                sweep_interval: self.sweep_interval,
                delete_batch: self.delete_batch,
            }
        }

        pub fn from_sources(config_file: Option<&Path>) -> Self {
            let settings = Self::from_layered(&LayeredConfig::from_optional_toml(config_file));
            tracing::info!(
                enabled = settings.enabled,
                retention_days = settings.retention.as_secs() / 86_400,
                sweep_interval_secs = settings.sweep_interval.as_secs(),
                delete_batch = settings.delete_batch,
                "hook execution retention settings loaded"
            );
            settings
        }

        fn from_layered(layered: &LayeredConfig) -> Self {
            let defaults = Self::default();
            Self {
                enabled: layered
                    .resolve_bool(
                        "FLARE_CORE_CAPABILITY_HOOK_EXECUTIONS_RETENTION_ENABLED",
                        "hook_executions.retention_enabled",
                    )
                    .unwrap_or(defaults.enabled),
                retention: layered
                    .resolve_u64(
                        "FLARE_CORE_CAPABILITY_HOOK_EXECUTIONS_RETENTION_DAYS",
                        "hook_executions.retention_days",
                    )
                    .filter(|n| (1..=90).contains(n))
                    .map(|days| Duration::from_secs(days * 86_400))
                    .unwrap_or(defaults.retention),
                sweep_interval: layered
                    .resolve_u64(
                        "FLARE_CORE_CAPABILITY_HOOK_EXECUTIONS_RETENTION_SWEEP_SECS",
                        "hook_executions.retention_sweep_secs",
                    )
                    .filter(|n| (10..=86_400).contains(n))
                    .map(Duration::from_secs)
                    .unwrap_or(defaults.sweep_interval),
                delete_batch: layered
                    .resolve_u32(
                        "FLARE_CORE_CAPABILITY_HOOK_EXECUTIONS_RETENTION_DELETE_BATCH",
                        "hook_executions.retention_delete_batch",
                    )
                    .filter(|n| (100..=100_000).contains(n))
                    .unwrap_or(defaults.delete_batch),
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        fn from_toml(raw: &str) -> HookRetentionConfig {
            let dir = std::env::temp_dir().join(format!(
                "flare-capability-hook-retention-{}",
                uuid::Uuid::new_v4().simple()
            ));
            std::fs::create_dir_all(&dir).unwrap();
            let path = dir.join("flare-capability.toml");
            std::fs::write(&path, raw).unwrap();
            let settings =
                HookRetentionConfig::from_layered(&LayeredConfig::from_optional_toml(Some(&path)));
            std::fs::remove_dir_all(&dir).unwrap();
            settings
        }

        #[test]
        fn defaults_apply_without_a_file() {
            assert_eq!(
                HookRetentionConfig::from_layered(&LayeredConfig::default()),
                HookRetentionConfig::default()
            );
        }

        #[test]
        fn file_values_are_read_and_out_of_range_values_fall_back_to_defaults() {
            let settings = from_toml(
                r#"
[hook_executions]
retention_enabled = false
retention_days = 3
retention_sweep_secs = 60
retention_delete_batch = 1000
"#,
            );
            assert!(!settings.enabled);
            assert_eq!(settings.retention, Duration::from_secs(3 * 86_400));
            assert_eq!(settings.sweep_interval, Duration::from_secs(60));
            assert_eq!(settings.delete_batch, 1_000);

            let settings = from_toml("[hook_executions]\nretention_days = 0\n");
            assert_eq!(settings.retention, HookRetentionConfig::default().retention);
        }
    }
}

pub mod plugin_development {
    //! The development mode switch (see [`crate::domain::aggregate::plugin::development`]).
    use crate::domain::aggregate::plugin::development::PLUGIN_DEV_MODE_ENV;

    /// Only the exact value turns it on: a stray `0` or `false` must not open the path.
    pub fn plugin_development_enabled() -> bool {
        let enabled = std::env::var(PLUGIN_DEV_MODE_ENV).is_ok_and(|value| value == "1");
        if enabled {
            tracing::warn!(
                "{PLUGIN_DEV_MODE_ENV}=1: unsigned plugins can run in applications flagged for \
             development; never set this in production"
            );
        }
        enabled
    }
}

pub mod plugin_payment_provider {
    //! `plugin.paymentProvider`: the transient operation of the plugin that holds this deployment's
    //! payment credentials (`FLARE_CORE_PLUGIN_PAYMENT_PROVIDER`, for example
    //! `plugin.example.payments.ticket`).
    //!
    //! A host's payment confirmation hands the credential it collects to this operation only, never to
    //! the plugin that asked for the payment; the plugin gets a one-time ticket instead. Unset (the
    //! default) means no deployment-named provider: no client can confirm a payment. The name is the
    //! platform's, never a manifest's, so publishing a plugin cannot make it the provider.

    pub const PLUGIN_PAYMENT_PROVIDER_ENV: &str = "FLARE_CORE_PLUGIN_PAYMENT_PROVIDER";

    /// The configured provider operation, when it reads as an operation id.
    pub fn plugin_payment_provider() -> Option<String> {
        let value = std::env::var(PLUGIN_PAYMENT_PROVIDER_ENV).ok()?;
        let value = value.trim();
        if value.is_empty() {
            return None;
        }
        if !valid_operation(value) {
            tracing::warn!(
                "{PLUGIN_PAYMENT_PROVIDER_ENV} is not an operation id: no payment provider is named"
            );
            return None;
        }
        Some(value.to_owned())
    }

    fn valid_operation(value: &str) -> bool {
        value.len() <= 128
            && value.contains('.')
            && value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn only_an_operation_id_names_a_provider() {
            assert!(valid_operation("plugin.example.payments.ticket"));
            assert!(!valid_operation("example"));
            assert!(!valid_operation("plugin.example payments"));
            assert!(!valid_operation(&format!("a.{}", "b".repeat(130))));
        }
    }
}

pub mod plugin_publishers {
    //! Publisher keys the registry trusts (`FLARE_CORE_PLUGIN_PUBLISHER_KEYS`), read once at startup: a JSON
    //! array of `{"key_id","publisher_id","public_key_base64"}`. Unset is an empty store, which refuses
    //! every package.
    use base64::{Engine, engine::general_purpose::STANDARD};
    use flare_im_core_capability_core::plugin::signature::PublisherTrustStore;
    use flare_im_server_runtime::error::{FlareError, Result};
    use serde::Deserialize;

    const ENV: &str = "FLARE_CORE_PLUGIN_PUBLISHER_KEYS";
    const MAX_RAW_BYTES: usize = 32768;
    const MAX_KEYS: usize = 128;

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct PublisherKey {
        key_id: String,
        publisher_id: String,
        public_key_base64: String,
    }

    fn invalid() -> FlareError {
        FlareError::system("invalid FLARE_CORE_PLUGIN_PUBLISHER_KEYS")
    }

    fn parse(raw: &str) -> Result<PublisherTrustStore> {
        if raw.len() > MAX_RAW_BYTES {
            return Err(invalid());
        }
        let keys: Vec<PublisherKey> = serde_json::from_str(raw).map_err(|_| invalid())?;
        if keys.len() > MAX_KEYS {
            return Err(invalid());
        }
        let mut trust = PublisherTrustStore::default();
        for key in keys {
            let bytes: [u8; 32] = STANDARD
                .decode(&key.public_key_base64)
                .map_err(|_| invalid())?
                .try_into()
                .map_err(|_| invalid())?;
            trust
                .insert(key.key_id, key.publisher_id, bytes)
                .map_err(|_| invalid())?;
        }
        Ok(trust)
    }

    pub fn publisher_trust_from_env() -> Result<PublisherTrustStore> {
        match std::env::var(ENV) {
            Ok(raw) => parse(&raw),
            Err(std::env::VarError::NotPresent) => Ok(PublisherTrustStore::default()),
            Err(_) => Err(invalid()),
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn refuses_what_is_not_a_key_list() {
            assert!(parse("[]").is_ok());
            assert!(parse("{}").is_err());
            assert!(
                parse(r#"[{"key_id":"k","publisher_id":"p","public_key_base64":"short"}]"#)
                    .is_err()
            );
        }
    }
}

pub mod plugin_web_bundles {
    //! `plugin.webBundles.enabled`: whether this deployment delivers plugin web bundles (L3).
    //!
    //! On by default. `FLARE_CORE_PLUGIN_WEB_BUNDLES_ENABLED=0` (or `false`) turns it off for a private
    //! deployment or a channel that must not run plugin web code: client catalogs then select
    //! declarative variants only.

    pub const PLUGIN_WEB_BUNDLES_ENV: &str = "FLARE_CORE_PLUGIN_WEB_BUNDLES_ENABLED";

    pub fn plugin_web_bundles_enabled() -> bool {
        let enabled = std::env::var(PLUGIN_WEB_BUNDLES_ENV).map_or(true, |value| {
            !matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "0" | "false" | "off"
            )
        });
        if !enabled {
            tracing::info!(
                "{PLUGIN_WEB_BUNDLES_ENV} is off: plugin catalogs select declarative variants only"
            );
        }
        enabled
    }
}
