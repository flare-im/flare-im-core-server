//! `services.capability`：Capability 的私有段与解析后的启动配置（Composition Root 输入，非领域模型）。
//!
//! 运行时护栏（`runtime`）、Hook 执行证据保留期（`hook_executions`）和插件开关与密钥（`plugin`）都在这一段里；
//! Hook 配置本身在 `hook_configs`，由 Ingest 热加载，这里不读。

use std::net::SocketAddr;

use flare_im_core_service_kit::config::{
    CoreProduct, JetStreamTopologySpec, PostgresInstanceConfig, ServiceMetrics,
};
use flare_im_server_runtime::config::{
    ConfigError, ConfigTree, Nats, ObjectStorage, ObjectStorageResource, Postgres, Problems, Redis,
    Registry, ResourceRef, Secret, ServiceSection, Tier, Validate, ValidateContext, collect,
};
use serde::Deserialize;

use crate::infrastructure::adapters::capability_runtime_config::CapabilityRuntimeSettings;

/// `[services.capability]`。
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapabilitySection {
    #[serde(default)]
    pub listen: Option<SocketAddr>,
    #[serde(default)]
    pub metrics: Option<ServiceMetrics>,
    /// Hook 治理、策略与插件登记都在这个库。
    pub postgres: ResourceRef<Postgres>,
    /// 应用通知通道与在线构建分布所在的 Redis（网关写的 token store）；不写则不发通知、不提供构建分布。
    #[serde(default)]
    pub notice_redis: Option<ResourceRef<Redis>>,
    /// 通知通道是 `<notice_namespace>:notice`，与网关的 `<namespace>:kick` 同前缀。
    #[serde(default = "default_notice_namespace")]
    pub notice_namespace: String,
    /// 发布应用配置通知的服务与其 topic 前缀：`service=prefix,...;service2=...`
    /// （见 [`crate::domain::aggregate::NoticePublishers`]）。空则 `AppNoticeService` 不接受任何发布方。
    #[serde(default)]
    pub notice_publishers: String,
    /// 来源审计的队列投递（`resources.nats.<name>`）；不写则证据只留在 PostgreSQL。
    #[serde(default)]
    pub audit_nats: Option<ResourceRef<Nats>>,
    /// 插件消息事件消费的主 JetStream profile（`product.mq.jetstream.<name>`），只在 MQ 后端是 nats 时用。
    #[serde(default = "default_plugin_events_jetstream")]
    pub plugin_events_jetstream: String,
    /// 可信集成的 Service actor（`RealtimeService` 唤醒）。
    #[serde(default)]
    pub trusted_integration_principals: Vec<String>,
    /// Cell 公钥集（JSON 或 `<kid>.pem` 目录）。
    #[serde(default)]
    pub internal_ctx_public_keys: Option<Secret>,
    /// 单把 Cell 公钥。两者都没有时 Dispatch、管理 RPC、ExtensionPlugin 与 AppNotice 一律拒绝（fail closed）。
    #[serde(default)]
    pub internal_ctx_public_key: Option<Secret>,
    /// Cell 私钥：资源桥、卡片路由读与实时推送以本 Cell 身份签名。
    #[serde(default)]
    pub internal_ctx_private_key: Option<Secret>,
    /// Explicit issuer grants for control-plane workload tickets.
    #[serde(default)]
    pub control_issuers: Vec<flare_im_core_service_kit::control_auth::ControlIssuerConfig>,
    pub application_tokens: Option<ApplicationTokenSettings>,
    #[serde(default)]
    pub runtime: CapabilityRuntimeSettings,
    #[serde(default)]
    pub hook_executions: hook_retention::HookRetentionConfig,
    #[serde(default)]
    pub plugin: PluginSettings,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApplicationTokenSettings {
    pub signing_key: Secret,
    pub exchange_credentials: Secret,
    /// Increase when replacing the signing key throughout the deployment.
    pub key_generation: u16,
}

fn default_notice_namespace() -> String {
    "flare:token".into()
}

fn default_plugin_events_jetstream() -> String {
    "message".into()
}

/// `[services.capability.plugin]`：插件平台的开关、端点与密钥。密钥与公钥列表用 `env:` 引用。
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PluginSettings {
    /// 开发模式（未签名插件可在标记为开发的应用里运行）。生产档位拒绝。
    #[serde(default)]
    pub development: bool,
    /// 是否下发插件 Web 包（L3）；关闭时客户端目录只选声明式变体。
    #[serde(default = "default_web_bundles")]
    pub web_bundles: bool,
    /// 支付凭据校验的瞬时操作候选列表，按顺序选应用目录里可达的第一项。
    #[serde(default)]
    pub payment_provider: Vec<String>,
    /// 注册表信任的发布者公钥：JSON `[{"key_id","publisher_id","public_key_base64"}]`；不写则拒绝所有包。
    #[serde(default)]
    pub publisher_keys: Option<Secret>,
    /// Package registration is opt-in. The staging bucket is private, with an expiry rule.
    #[serde(default)]
    pub package_registration_enabled: bool,
    #[serde(default)]
    pub package_staging: Option<ResourceRef<ObjectStorage>>,
    /// Browser-reachable S3 origin for signing PUTs when different from the service endpoint.
    #[serde(default)]
    pub package_staging_public_endpoint: Option<String>,
    /// 插件配置密文的密钥：`<kid>:<base64 32 bytes>`，逗号分隔（第一把封存）。
    #[serde(default)]
    pub config_key: Option<Secret>,
    /// 插件调用票据签名私钥（base64 32 字节种子）；不写则远端插件调用 fail closed。
    #[serde(default)]
    pub call_signing_key: Option<Secret>,
    /// 签名钥的 key id；配了 `call_signing_key` 时必填。
    #[serde(default)]
    pub call_key_id: Option<String>,
    /// 资源桥额外接受的调用票据公钥：JSON。
    #[serde(default)]
    pub call_public_keys: Option<Secret>,
    /// Capability 自己的上下文私钥（`kid=capability`）：卡片代发与共享状态发布。不能是 Cell 私钥。
    #[serde(default)]
    pub ctx_private_key: Option<Secret>,
    /// Message Ingest（卡片代发）：`http(s)://` 或 `discovery://`。
    #[serde(default)]
    pub card_ingest_url: Option<String>,
    /// Orchestrator `MessageEventService`（共享状态）：`http(s)://` 或 `discovery://`。
    #[serde(default)]
    pub state_event_url: Option<String>,
    /// 会话读服务（资源桥、卡片路由、实时受众）：`http(s)://`。
    #[serde(default)]
    pub resource_conversation_url: Option<String>,
    /// 业务资源按命名空间：`namespace=authority,...`；不写则拒绝所有业务资源读。
    #[serde(default)]
    pub resource_authorities: Option<String>,
    /// Push Proxy `PushService`（`im.realtime.deliver`）：`http(s)://` 或 `discovery://`。
    #[serde(default)]
    pub realtime_push_url: Option<String>,
}

fn default_web_bundles() -> bool {
    true
}

impl Default for PluginSettings {
    fn default() -> Self {
        Self {
            development: false,
            web_bundles: default_web_bundles(),
            payment_provider: Vec::new(),
            publisher_keys: None,
            package_registration_enabled: false,
            package_staging: None,
            package_staging_public_endpoint: None,
            config_key: None,
            call_signing_key: None,
            call_key_id: None,
            call_public_keys: None,
            ctx_private_key: None,
            card_ingest_url: None,
            state_event_url: None,
            resource_conversation_url: None,
            resource_authorities: None,
            realtime_push_url: None,
        }
    }
}

/// `http(s)://` 的 gRPC authority 或 `discovery://<name>`。
pub(crate) fn valid_route(value: &str) -> bool {
    value.starts_with("discovery://") && value.len() > "discovery://".len()
        || flare_im_core_capability_core::plugin::runtime::valid_grpc_authority(value)
}

/// 操作 id：带点、只含字母数字与 `_.-`、不超过 128 字节。
fn valid_operation(value: &str) -> bool {
    value.len() <= 128
        && value.contains('.')
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
}

impl Validate for PluginSettings {
    fn validate(&self, cx: &ValidateContext<'_>, out: &mut Problems) {
        if self.development && cx.deployment.tier == Tier::Production {
            out.push("development", "is not allowed with tier = \"production\"");
        }
        if self.package_registration_enabled && self.package_staging.is_none() {
            out.push(
                "package_staging",
                "is required when package_registration_enabled is true",
            );
        }
        if let Some(endpoint) = self.package_staging_public_endpoint.as_deref()
            && !flare_im_core_capability_core::plugin::runtime::valid_grpc_authority(endpoint)
        {
            out.push(
                "package_staging_public_endpoint",
                "must be an http(s):// origin",
            );
        }
        for (index, operation) in self.payment_provider.iter().enumerate() {
            if !valid_operation(operation.trim()) {
                out.push(
                    "payment_provider",
                    format!("candidate {} must be an operation id", index + 1),
                );
            }
        }
        if self.call_signing_key.is_some()
            && self
                .call_key_id
                .as_deref()
                .is_none_or(|id| id.trim().is_empty())
        {
            out.push("call_key_id", "is required with call_signing_key");
        }
        for (key, value) in [
            ("card_ingest_url", &self.card_ingest_url),
            ("state_event_url", &self.state_event_url),
            ("realtime_push_url", &self.realtime_push_url),
        ] {
            if value.as_deref().is_some_and(|v| !valid_route(v.trim())) {
                out.push(key, "must be an http(s):// authority or discovery://<name>");
            }
        }
        if self.resource_conversation_url.as_deref().is_some_and(|v| {
            !flare_im_core_capability_core::plugin::runtime::valid_grpc_authority(v.trim())
        }) {
            out.push(
                "resource_conversation_url",
                "must be an http(s):// authority",
            );
        }
        if let Some(raw) = &self.resource_authorities
            && let Err(reason) =
                crate::infrastructure::adapters::resource_access::ResourceAuthorities::parse(raw)
        {
            out.push("resource_authorities", reason);
        }
    }
}

impl ServiceSection for CapabilitySection {
    const KEY: &'static str = "capability";
}

impl Validate for CapabilitySection {
    fn validate(&self, cx: &ValidateContext<'_>, out: &mut Problems) {
        out.nested("runtime", &self.runtime, cx);
        out.nested("hook_executions", &self.hook_executions, cx);
        out.nested("plugin", &self.plugin, cx);
        if let Err(detail) =
            crate::domain::aggregate::NoticePublishers::parse(&self.notice_publishers)
        {
            out.push("notice_publishers", detail);
        }
    }
}

/// 插件消息事件的 JetStream 连接与主流拓扑。
#[derive(Debug, Clone)]
pub struct PluginEventsMq {
    pub url: String,
    pub topology: Vec<JetStreamTopologySpec>,
}

/// 解析好的启动配置：资源与 profile 已取值。
#[derive(Debug)]
pub struct CapabilityConfig {
    pub registry: Registry,
    pub service: CapabilitySection,
    pub postgres: PostgresInstanceConfig,
    pub notice_redis_url: Option<String>,
    pub notice_channel: String,
    pub notice_publishers: crate::domain::aggregate::NoticePublishers,
    pub audit_nats_url: Option<String>,
    /// `None`：MQ 后端不是 nats，插件消息事件不投递。
    pub plugin_events: Option<PluginEventsMq>,
    pub package_staging: Option<ObjectStorageResource>,
}

/// An optional reference that failed to resolve is `None`; an absent one is `Some(None)`.
fn resolved<T>(value: Option<Option<T>>) -> Option<Option<T>> {
    value.map_or(Some(None), |v| v.map(Some))
}

impl CapabilityConfig {
    pub fn load(tree: &ConfigTree) -> Result<Self, ConfigError> {
        collect(|p| {
            let product = p.take(CoreProduct::load(tree));
            let mut service: CapabilitySection = p.take(tree.service())?;
            for operation in &mut service.plugin.payment_provider {
                *operation = operation.trim().to_owned();
            }
            let postgres = p.take(flare_im_core_service_kit::config::postgres(
                tree,
                &service.postgres,
            ));
            let notice_redis_url = service
                .notice_redis
                .as_ref()
                .map(|r| p.take(tree.resource(r)).map(|s| s.url.expose().to_string()));
            let audit_nats_url = service
                .audit_nats
                .as_ref()
                .map(|r| p.take(flare_im_core_service_kit::config::nats_url(tree, r)));
            let package_staging = if service.plugin.package_registration_enabled {
                let reference = service.plugin.package_staging.as_ref()?;
                Some(p.take(tree.resource(reference))?)
            } else {
                None
            };
            let product = product?;
            let plugin_events = if product.mq_uses_kafka() {
                None
            } else {
                let profile = p.take(product.require_jetstream(
                    "services.capability.plugin_events_jetstream",
                    &service.plugin_events_jetstream,
                ))?;
                Some(PluginEventsMq {
                    url: profile.url.clone(),
                    topology: product.jetstream_topology().to_vec(),
                })
            };
            // Validate 已检查格式。
            let notice_publishers =
                crate::domain::aggregate::NoticePublishers::parse(&service.notice_publishers)
                    .ok()?;
            Some(Self {
                registry: tree.runtime().registry.clone(),
                postgres: postgres?,
                notice_redis_url: resolved(notice_redis_url)?,
                notice_channel: flare_im_core_service_kit::app_notice::notice_channel(
                    &service.notice_namespace,
                ),
                notice_publishers,
                audit_nats_url: resolved(audit_nats_url)?,
                plugin_events,
                package_staging,
                service,
            })
        })
    }
}

pub mod hook_retention {
    //! `services.capability.hook_executions`：Hook 执行证据的保留期。写入与熔断的参数在 Ingest。

    use std::time::Duration;

    use flare_im_server_runtime::config::{Problems, Validate, ValidateContext};
    use serde::Deserialize;

    use crate::application::handlers::command::hook_retention::HookRetentionTask;

    /// 保留期清理的参数。
    #[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct HookRetentionConfig {
        /// 关掉时不清理。
        #[serde(default = "default_enabled")]
        pub retention_enabled: bool,
        /// 1..=90。
        #[serde(default = "default_days")]
        pub retention_days: u64,
        /// 10..=86400。
        #[serde(default = "default_sweep_secs")]
        pub retention_sweep_secs: u64,
        /// 100..=100000。
        #[serde(default = "default_delete_batch")]
        pub retention_delete_batch: u32,
    }

    fn default_enabled() -> bool {
        true
    }
    fn default_days() -> u64 {
        7
    }
    fn default_sweep_secs() -> u64 {
        600
    }
    fn default_delete_batch() -> u32 {
        5_000
    }

    impl Default for HookRetentionConfig {
        fn default() -> Self {
            Self {
                retention_enabled: default_enabled(),
                retention_days: default_days(),
                retention_sweep_secs: default_sweep_secs(),
                retention_delete_batch: default_delete_batch(),
            }
        }
    }

    impl Validate for HookRetentionConfig {
        fn validate(&self, _cx: &ValidateContext<'_>, out: &mut Problems) {
            if !(1..=90).contains(&self.retention_days) {
                out.push("retention_days", "must be between 1 and 90");
            }
            if !(10..=86_400).contains(&self.retention_sweep_secs) {
                out.push("retention_sweep_secs", "must be between 10 and 86400");
            }
            if !(100..=100_000).contains(&self.retention_delete_batch) {
                out.push("retention_delete_batch", "must be between 100 and 100000");
            }
        }
    }

    impl HookRetentionConfig {
        pub fn task(&self) -> HookRetentionTask {
            HookRetentionTask {
                retention: Duration::from_secs(self.retention_days * 86_400),
                sweep_interval: Duration::from_secs(self.retention_sweep_secs),
                delete_batch: self.retention_delete_batch,
            }
        }
    }
}

pub mod plugin_publishers {
    //! Publisher keys the registry trusts (`services.capability.plugin.publisher_keys`), read once at
    //! startup: a JSON array of `{"key_id","publisher_id","public_key_base64"}`. Unset is an empty
    //! store, which refuses every package.
    use base64::{Engine, engine::general_purpose::STANDARD};
    use flare_im_core_capability_core::plugin::signature::PublisherTrustStore;
    use flare_im_server_runtime::error::{FlareError, Result};
    use serde::Deserialize;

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
        FlareError::system("invalid plugin publisher keys")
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

    pub fn publisher_trust(raw: Option<&str>) -> Result<PublisherTrustStore> {
        raw.map_or_else(|| Ok(PublisherTrustStore::default()), parse)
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

    fn load(extra: &str, tier: &str) -> Result<CapabilityConfig, ConfigError> {
        load_with_env(extra, tier, &[])
    }

    fn load_with_env(
        extra: &str,
        tier: &str,
        overrides: &[(&str, &str)],
    ) -> Result<CapabilityConfig, ConfigError> {
        let dir = std::env::temp_dir().join(format!(
            "flare-capability-config-{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("capability.toml");
        std::fs::write(
            &file,
            format!(
                r#"
[deployment]
tier = "{tier}"
[registry]
mode = "consul"
endpoints = ["http://127.0.0.1:8500"]
[resources.postgres.capability]
url = "env:PG"
[resources.nats.core]
url = "env:NATS"
[product.mq.jetstream.message]
nats = "core"
stream_name = "FLARE_MESSAGE"
subjects = ["flare.im.message.*"]
[services.capability]
postgres = "capability"
{extra}
"#
            ),
        )
        .unwrap();
        let args = flare_im_server_runtime::config::ConfigArgs {
            config: vec![file],
            ..Default::default()
        };
        let vars = [("PG", "postgres://x@db/core"), ("NATS", "nats://n:4222")]
            .into_iter()
            .chain(overrides.iter().copied())
            .map(|(k, v)| (k.to_owned(), v.to_owned()));
        let result =
            ConfigTree::from_sources(&flare_im_core_service_kit::config::PRODUCT, &args, vars)
                .and_then(|tree| CapabilityConfig::load(&tree));
        std::fs::remove_dir_all(&dir).unwrap();
        result
    }

    #[test]
    fn plugin_package_registration_requires_a_staging_resource_when_enabled() {
        let disabled = load(
            "plugin = { package_registration_enabled = false }",
            "development",
        )
        .unwrap();
        assert!(disabled.package_staging.is_none());

        for config in [
            "plugin = { package_registration_enabled = true }",
            r#"plugin = { package_registration_enabled = true, package_staging = "unknown" }"#,
        ] {
            let error = load(config, "development").unwrap_err().to_string();
            assert!(
                error.contains("package_staging")
                    || error.contains("unknown object_storage resource"),
                "{error}"
            );
        }
    }

    #[test]
    fn defaults_load_and_match_the_previous_code() {
        let config = load("", "development").unwrap();
        assert_eq!(
            config.service.hook_executions,
            hook_retention::HookRetentionConfig::default()
        );
        assert_eq!(config.service.runtime.dispatch_timeout_ms, 25_000);
        assert!(config.service.plugin.web_bundles);
        assert!(!config.service.plugin.development);
        assert!(config.service.plugin.payment_provider.is_empty());
        assert_eq!(config.plugin_events.unwrap().url, "nats://n:4222");
        assert_eq!(config.notice_channel, "flare:token:notice");
    }

    const PAYMENT_PROVIDER_ENV: &str = "FLARE_CORE__SERVICES__CAPABILITY__PLUGIN__PAYMENT_PROVIDER";

    #[test]
    fn payment_provider_accepts_ordered_lists() {
        let env = PAYMENT_PROVIDER_ENV;
        const FIRST: &str = "plugin.example.pay.ticket";
        const SECOND: &str = "plugin.example.ledger.ticket";
        let one = format!(r#"plugin = {{ payment_provider = [" {FIRST} "] }}"#);
        let list = format!(r#"plugin = {{ payment_provider = ["{FIRST}", "{SECOND}"] }}"#);
        let env_list = format!("[{SECOND},{FIRST}]");
        let env_one = format!(r#"["{SECOND}"]"#);
        for (config, overrides, expected) in [
            (one.as_str(), &[][..], vec![FIRST]),
            (list.as_str(), &[][..], vec![FIRST, SECOND]),
            (
                list.as_str(),
                &[(env, env_list.as_str())][..],
                vec![SECOND, FIRST],
            ),
            (list.as_str(), &[(env, env_one.as_str())][..], vec![SECOND]),
            (list.as_str(), &[(env, "[]")][..], vec![]),
        ] {
            assert_eq!(
                load_with_env(config, "development", overrides)
                    .unwrap()
                    .service
                    .plugin
                    .payment_provider,
                expected
            );
        }
        let error = load_with_env(
            &one,
            "development",
            &[(env, "[plugin.example.pay.ticket,invalid]")],
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("plugin.payment_provider"), "{error}");
        assert!(error.contains("candidate 2"), "{error}");
    }

    #[test]
    fn payment_provider_rejects_scalar_values() {
        for result in [
            load(
                r#"plugin = { payment_provider = "plugin.example.pay.ticket" }"#,
                "development",
            ),
            load_with_env(
                "",
                "development",
                &[(PAYMENT_PROVIDER_ENV, "plugin.example.pay.ticket")],
            ),
        ] {
            let error = result.unwrap_err().to_string();
            assert!(
                error.contains("services.capability.plugin.payment_provider")
                    && error.contains("expected a sequence"),
                "{error}"
            );
        }
    }

    #[test]
    fn out_of_range_and_conflicting_values_are_refused() {
        let error = load(
            "hook_executions = { retention_days = 0 }\nruntime = { dispatch_timeout_ms = 10 }\nplugin = { payment_provider = [\"example\"], call_signing_key = \"env:PG\" }",
            "development",
        )
        .unwrap_err()
        .to_string();
        for path in [
            "hook_executions.retention_days",
            "runtime.dispatch_timeout_ms",
            "plugin.payment_provider",
            "plugin.call_key_id",
        ] {
            assert!(error.contains(path), "{error}");
        }
    }

    /// The development switch opens unsigned plugins: a production tier refuses it.
    #[test]
    fn production_refuses_plugin_development_mode() {
        assert!(load("plugin = { development = true }", "development").is_ok());
        let error = load("plugin = { development = true }", "production")
            .unwrap_err()
            .to_string();
        assert!(error.contains("plugin.development"), "{error}");
    }
}
