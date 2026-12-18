//! **依赖装配（Wiring）**：数据库、Hook 治理、能力扩展栈，再由 `initialize` 串联成 [`ApplicationContext`]。
//!
//! 不包含 gRPC `Server::serve` 循环（见 [`super::ApplicationBootstrap`]）。
//!
//! - [`CapabilityExtensions`]：二进制在启动时注入的可选能力。开源构建什么都不加，此时路由式插件服务调用
//!   （`plugin.service.dispatch`）被拒绝；托管插件服务的部署链接一个路由器并在这里传入它的工厂，Core
//!   仍然掌握准入与密钥，路由器只接收它们。
//! - [`ApplicationContext`]：装配结果（CQRS 写侧），供接口层 gRPC 与扩展栈共享的句柄集合。

use std::sync::Arc;

use flare_im_core_capability_core::plugin::invocation::{
    PluginCallSigner, PluginCallVerifier, PluginRuntimeVerifier,
};
use flare_im_core_capability_core::plugin::runtime::ManifestCache;
use flare_im_server_runtime::error::Result;

use crate::application::handlers::command::app_notice::AppNoticeHandler;
use flare_im_core_service_kit::discovery::PluginChannels;

use crate::application::handlers::command::app_notice_relay::AppNoticeRelay;
use crate::application::handlers::command::app_projection::AppProjectionHandler;
use crate::application::handlers::command::plugin_route_book::PluginRouteBook;
use crate::application::handlers::query::app_admin::AppAdminQueryHandler;
use crate::application::handlers::query::app_projection::AppProjectionQueryHandler;
use crate::application::handlers::query::service_directory::ServiceDirectory;
use crate::bootstrap::config::{CapabilityConfig, CapabilitySection};
use crate::domain::ports::capability::CapabilityPolicyBackend;
use crate::domain::ports::service_dispatch::PluginServiceDispatch;
use crate::infrastructure::adapters::capability::CapabilityExtensionRegistry;
use crate::infrastructure::adapters::capability_runtime_config::CapabilityRuntimeConfig;
use crate::infrastructure::postgres_write::app_projection::PostgresAppProjectionRepository;
use crate::infrastructure::postgres_write::client_policy::PostgresAppNoticeOutbox;
use crate::interface::grpc::{
    AppProjectionGrpcServer, CapabilityAdminGrpcServer, CapabilityGrpcServer,
    ExtensionPluginRouter, HookManagementGrpcServer,
};

pub use capability_extension::{CapabilityExtensionStack, init_capability_extension_stack};
pub(crate) use hook_runtime::HookRetentionBackground;

mod capability_extension {
    //! **能力扩展栈装配**（写路径基础设施）：策略后端、`CapabilityGrpcServer`、内建 Resolver。
    //!
    //! 此处仅构建基础注册表与服务；远端插件按授权快照，调用 `Dispatch` 时再解析。

    use std::sync::Arc;

    use flare_im_server_runtime::error::Result;
    use sqlx::PgPool;

    use super::internal_ctx::internal_ctx_verifier;
    use crate::application::commands::PluginRegistryCommands;
    use crate::application::handlers::command::capability_dispatch::{
        CapabilityDispatchHandler, CapabilityInvocationMetrics, DispatchLimits,
    };
    use crate::application::handlers::command::capability_switch::AppCapabilitySwitchHandler;
    use crate::application::handlers::command::plugin_admin::PluginAdminHandler;
    use crate::application::handlers::command::plugin_registry::PluginRegistryHandler;
    use crate::application::handlers::command::plugin_route_book::PluginRouteBook;
    use crate::application::queries::PluginRegistryQueries;
    use crate::bootstrap::config::CapabilityConfig;
    use crate::domain::ports::capability::CapabilityPolicyBackend;
    use crate::domain::ports::capability_audit::CapabilityAuditLog;
    use crate::infrastructure::adapters::capability::DispatchRateLimiter;
    use crate::infrastructure::adapters::capability_runtime_config::CapabilityRuntimeConfig;
    use crate::infrastructure::postgres_write::capability_audit::PostgresCapabilityAuditLog;
    use crate::interface::grpc::CapabilityGrpcServer;

    /// 能力扩展栈：注册表、策略后端、Capability gRPC 服务，以及管理面要复用的运行参数与计量。
    pub struct CapabilityExtensionStack {
        pub capability_registry:
            crate::infrastructure::adapters::capability::CapabilityExtensionRegistry,
        pub capability_policy: Arc<dyn CapabilityPolicyBackend>,
        pub capability_grpc: CapabilityGrpcServer,
        pub capability_runtime: Arc<CapabilityRuntimeConfig>,
        /// Staff app switches, counted in the same metrics as dispatch.
        pub capability_switches: Arc<AppCapabilitySwitchHandler>,
    }

    /// 初始化能力扩展栈：
    ///
    /// - 策略后端：内存（DEV） / Postgres（配置了 `db_pool` 时）。
    /// - Recipient Resolver：内建的 `DirectConversationRecipientResolver`。
    /// - 返回的 [`CapabilityExtensionRegistry`](crate::infrastructure::adapters::capability::CapabilityExtensionRegistry)
    ///   已就绪。
    pub async fn init_capability_extension_stack(
        config: &CapabilityConfig,
        db_pool: Option<Arc<PgPool>>,
        plugin_routes: Arc<PluginRouteBook>,
        plugin_channels: Arc<super::PluginChannels>,
        manifests: Arc<super::ManifestCache>,
    ) -> Result<CapabilityExtensionStack> {
        use crate::infrastructure::adapters::capability::direct_recipient_resolver::DirectConversationRecipientResolver;
        use crate::infrastructure::adapters::capability::{
            CapabilityExtensionRegistry, InMemoryCapabilityGrants,
        };
        use crate::infrastructure::postgres_read::capability_policy::PostgresCapabilityPolicy;

        let registry = CapabilityExtensionRegistry::new();

        let runtime = Arc::new(CapabilityRuntimeConfig::from(&config.service.runtime));
        tracing::info!(
            max_payload_bytes = runtime.max_payload_json_bytes,
            dispatch_timeout_ms = config.service.runtime.dispatch_timeout_ms,
            dispatch_rate_per_minute = runtime.dispatch_max_per_minute,
            plugin_call_timeout_ms = config.service.runtime.plugin_call_timeout_ms,
            "capability runtime settings loaded"
        );
        // 审计随 DB 挂载：没有 DB 就没有审计。这本身是合理的降级（开发期不该被
        // 强制起一个库），但**不能静默** —— 应用开关一旦无痕，
        // 计费争议就无从对账，而运维往往到出事才发现这个部署根本没在记。
        let audit = db_pool.as_ref().map(|p| {
            Arc::new(PostgresCapabilityAuditLog::new(p.clone())) as Arc<dyn CapabilityAuditLog>
        });
        if audit.is_none() {
            tracing::warn!(
                "capability policy audit is DISABLED (no db_pool): app_switch will leave no \
             trace. Do not run a billed deployment this way."
            );
        }
        let rate_limiter = Arc::new(DispatchRateLimiter::new(runtime.dispatch_max_per_minute));
        let capability_metrics = Arc::new(CapabilityInvocationMetrics::default());

        let registry_pool = db_pool.clone();
        let capability_policy: Arc<dyn CapabilityPolicyBackend> = if let Some(pool) = db_pool {
            Arc::new(PostgresCapabilityPolicy::new(pool))
        } else {
            Arc::new(InMemoryCapabilityGrants::new())
        };

        registry
            .register_recipient_resolver(Arc::new(DirectConversationRecipientResolver::new()))
            .await;

        // 管理 RPC 只接受管理网关的专用公钥。
        let section = &config.service;
        let dispatch_verifier = internal_ctx_verifier(section, "Capability Dispatch")?;
        let staff_verifier = dispatch_verifier.as_ref().map(|verifier| {
            flare_im_core_service_kit::staff_context::management_rpc_verifier(
                verifier.key_set().clone(),
            )
        });

        let dispatcher = CapabilityDispatchHandler::new(
            Arc::new(registry.clone()),
            Arc::clone(&plugin_routes),
            Arc::clone(&capability_policy),
            Some(rate_limiter),
            DispatchLimits {
                max_payload_json_bytes: runtime.max_payload_json_bytes,
                dispatch_timeout: runtime.dispatch_timeout,
                plugin_call_timeout: runtime.plugin_call_timeout,
            },
            Arc::clone(&capability_metrics),
        )
        .with_audit(audit.clone());
        let plugin_admin = PluginAdminHandler::new(
            Arc::clone(&plugin_routes),
            audit.clone(),
            runtime.plugin_call_timeout,
        );
        let mut capability_grpc = CapabilityGrpcServer::new(
            Arc::new(dispatcher),
            Arc::new(plugin_admin),
            dispatch_verifier,
            staff_verifier,
        );
        if let Some(pool) = registry_pool {
            capability_grpc = capability_grpc.with_plugin_registry(
                plugin_registry(
                    config,
                    pool,
                    &plugin_routes,
                    plugin_channels,
                    audit.clone(),
                    manifests,
                )
                .await?,
                super::control_verifier(section)?,
            );
        }

        tracing::info!("capability extension stack initialized");

        let switches = Arc::new(AppCapabilitySwitchHandler::new(
            Arc::clone(&capability_policy),
            audit,
            Some(capability_metrics),
        ));
        Ok(CapabilityExtensionStack {
            capability_registry: registry,
            capability_policy,
            capability_grpc,
            capability_runtime: runtime,
            capability_switches: switches,
        })
    }

    /// The registry as workloads and Staff reach it, over the deployment's database.
    async fn plugin_registry(
        config: &CapabilityConfig,
        pool: Arc<PgPool>,
        plugin_routes: &Arc<PluginRouteBook>,
        plugin_channels: Arc<super::PluginChannels>,
        audit: Option<Arc<dyn CapabilityAuditLog>>,
        manifests: Arc<super::ManifestCache>,
    ) -> Result<Arc<PluginRegistryHandler>> {
        let section = &config.service;
        let cipher = Arc::new(super::plugin_reconcile::config_cipher(&pool, section).await?);
        let repository = Arc::new(
            crate::infrastructure::postgres_write::plugin_registry::PostgresPluginRegistry::new(
                pool,
            )
            .with_cipher(cipher)
            .with_manifests(manifests),
        );
        let development = section.plugin.development;
        let reconciler = super::plugin_reconcile::reconciler(
            repository.clone(),
            plugin_routes.as_ref(),
            plugin_channels,
            development,
        );
        let staging: Option<Arc<dyn crate::domain::ports::plugin_package::PackageStaging>> =
            match &config.package_staging {
                Some(resource) => Some(Arc::new(
                    crate::infrastructure::adapters::plugin_package_s3::S3PackageStaging::new(
                        resource,
                        section.plugin.package_staging_public_endpoint.as_deref(),
                    )
                    .await,
                )),
                None => None,
            };
        let trust = crate::bootstrap::config::plugin_publishers::publisher_trust(
            section.plugin.publisher_keys.as_ref().map(|k| k.expose()),
        )?;
        Ok(Arc::new(PluginRegistryHandler::new(
            PluginRegistryCommands::new(repository.clone(), trust, staging),
            PluginRegistryQueries::new(repository),
            development,
            reconciler,
            audit,
        )))
    }
}

mod database {
    //! **数据库装配**：连接池与策略表的启动检查。

    use std::sync::Arc;

    use flare_im_server_runtime::error::{AnyhowContext, Result};

    use crate::bootstrap::config::CapabilityConfig;
    use crate::infrastructure::postgres_write::hook_config::PostgresHookConfigRepository;

    /// Hook 配置持久化仓储。
    pub(crate) type HookConfigRepository = Arc<PostgresHookConfigRepository>;

    pub(crate) fn log_capability_db_target(database_url: &str) {
        let tail = database_url
            .strip_prefix("postgresql://")
            .or_else(|| database_url.strip_prefix("postgres://"))
            .and_then(|rest| rest.find('@').map(|i| &rest[i + 1..]));
        match tail {
            Some(host_db) => {
                tracing::info!(
                    target = "flare_capability::db",
                    postgres_after_at = %host_db,
                    "flare-capability PostgreSQL target (credentials omitted); flare-core-initialize must have initialized this host/database"
                );
            }
            None => {
                tracing::warn!(
                    target = "flare_capability::db",
                    "could not parse database_url for logging"
                );
            }
        }
    }

    /// 打开 Core 库（`services.capability.postgres`），并确认策略表在这个库里。
    pub(crate) async fn open_database(
        config: &CapabilityConfig,
    ) -> Result<Option<HookConfigRepository>> {
        let postgres = &config.postgres;
        let database_url = &postgres.url;
        let repository = Arc::new(
            PostgresHookConfigRepository::new_with_pool_profile(
                database_url,
                postgres.max_connections.unwrap_or(10),
                postgres.min_connections.unwrap_or(2),
                postgres.acquire_timeout_seconds.unwrap_or(10),
                postgres.idle_timeout_seconds.unwrap_or(300),
                postgres.max_lifetime_seconds.unwrap_or(1800),
            )
            .await
            .context("Failed to create database config repository")?,
        );

        log_capability_db_target(database_url);
        crate::infrastructure::postgres_read::capability_policy::PostgresCapabilityPolicy::assert_public_capability_schema(
        repository.connection_pool().as_ref(),
    )
    .await
    .context(
        "Capability policy PostgreSQL schema (public.capability_*) missing or wrong database",
    )?;
        Ok(Some(repository))
    }
}

mod hook_runtime {
    //! **Hook 治理装配**：配置写入、统计与执行记录查询、保留期清理。

    use std::sync::Arc;

    use crate::application::handlers::command::hook_config::HookConfigCommandHandler;
    use crate::application::handlers::command::hook_retention::{
        HookRetentionMetrics, HookRetentionTask,
    };
    use crate::application::handlers::query::hook_config::HookConfigQueryHandler;
    use crate::bootstrap::config::hook_retention::HookRetentionConfig;
    use crate::bootstrap::wire::database::HookConfigRepository;
    use crate::domain::read_repo::HookExecutionRepository;
    use crate::infrastructure::adapters::hook_probe::GrpcHookProbe;
    use crate::infrastructure::postgres_read::hook_executions::PostgresHookExecutionRepository;
    use crate::interface::grpc::HookManagementGrpcServer;

    /// 保留期清理所需（有库且开启时）：由启动器挂到进程运行时上。
    pub(crate) struct HookRetentionBackground {
        pub repository: Arc<dyn HookExecutionRepository>,
        pub metrics: Arc<HookRetentionMetrics>,
        pub task: HookRetentionTask,
    }

    /// Hook 侧已装配的治理服务。
    pub(crate) struct HookGovernanceReady {
        pub hook_management: HookManagementGrpcServer,
        pub retention: Option<HookRetentionBackground>,
    }

    pub(crate) fn build_hook_governance(
        repository: Option<&HookConfigRepository>,
        settings: &HookRetentionConfig,
        channels: &Arc<flare_im_core_service_kit::discovery::GrpcChannelResolver>,
    ) -> HookGovernanceReady {
        let Some(repository) = repository else {
            tracing::warn!("no database: Hook governance (Administer) unavailable");
            return HookGovernanceReady {
                hook_management: HookManagementGrpcServer::new(None, None),
                retention: None,
            };
        };
        let executions: Arc<dyn HookExecutionRepository> = Arc::new(
            PostgresHookExecutionRepository::new(repository.connection_pool()),
        );
        let commands = HookConfigCommandHandler::new(
            repository.clone(),
            repository.clone(),
            Arc::new(GrpcHookProbe::new(Arc::clone(channels))),
        );
        let queries = HookConfigQueryHandler::new(repository.clone(), Arc::clone(&executions));
        tracing::info!(
            enabled = settings.retention_enabled,
            retention_days = settings.retention_days,
            sweep_interval_secs = settings.retention_sweep_secs,
            delete_batch = settings.retention_delete_batch,
            "hook execution retention settings loaded"
        );
        let retention = settings.retention_enabled.then(|| HookRetentionBackground {
            repository: executions,
            metrics: HookRetentionMetrics::registered(),
            task: settings.task(),
        });
        HookGovernanceReady {
            hook_management: HookManagementGrpcServer::new(
                Some(Arc::new(commands)),
                Some(Arc::new(queries)),
            ),
            retention,
        }
    }
}

pub(super) mod internal_ctx {
    //! Cell 签名上下文（`x-flare-ctx`）的验签公钥集：`internal_ctx_public_keys` 叠加在
    //! `internal_ctx_public_key` 之上（见 flare-im-server-runtime `KeySet`）。

    use flare_im_server_runtime::SignedContextVerifier;
    use flare_im_server_runtime::auth::KeySet;
    use flare_im_server_runtime::error::{FlareError, Result};

    use crate::bootstrap::config::CapabilitySection;

    fn sources(section: &CapabilitySection) -> (Option<&str>, Option<&str>) {
        (
            section
                .internal_ctx_public_keys
                .as_ref()
                .map(|k| k.expose()),
            section.internal_ctx_public_key.as_ref().map(|k| k.expose()),
        )
    }

    /// 读验签公钥集。没有配置时告警并返回 `None`，`consumer` 的接口据此一律拒绝（fail closed）；
    /// 配置了但解析不了时启动失败。
    pub(crate) fn internal_ctx_verifier(
        section: &CapabilitySection,
        consumer: &str,
    ) -> Result<Option<SignedContextVerifier>> {
        let (keys, single) = sources(section);
        match KeySet::from_sources(keys, single) {
            Ok(Some(keys)) => Ok(Some(SignedContextVerifier::from_key_set(keys))),
            Ok(None) => {
                tracing::warn!("{consumer} disabled: internal context public key(s) missing");
                Ok(None)
            }
            Err(error) => Err(FlareError::system(format!(
                "invalid Cell public key set for {consumer}: {error}"
            ))),
        }
    }
}

pub(crate) mod message_events {
    //! Durable JetStream observer, using the same topology as the accepted main stream.
    use crate::application::handlers::command::message_events::MessageEventHandler;
    use crate::application::handlers::command::plugin_route_book::PluginRouteBook;
    use crate::domain::ports::capability::CapabilityPolicyBackend;
    use flare_im_server_runtime::{
        error::{FlareError, Result},
        mq::{
            NatsConsumerConfig, NatsProducerConfig,
            consumer::{
                ConsumerConfig, ConsumerFailurePublishers, FailureTopic, MqConsumerTask,
                ProducerDeadLetterPublisher,
                dispatcher::{Dispatcher, TopicDispatcher},
            },
            nats::{
                NatsProducer, NatsStreamSpec, build_nats_consumer_tasks_with_failure_publishers,
            },
        },
    };
    use std::sync::Arc;

    pub(crate) struct EventMqConfig {
        pub(crate) url: String,
        pub(crate) streams: Vec<NatsStreamSpec>,
    }
    impl NatsConsumerConfig for EventMqConfig {
        fn nats_url(&self) -> &str {
            &self.url
        }
        fn consumer_group(&self) -> &str {
            "capability-plugin-events-v1"
        }
        fn enable_manual_ack(&self) -> bool {
            true
        }
        fn batch_size(&self) -> usize {
            8
        }
        fn batch_timeout_ms(&self) -> u64 {
            1000
        }
        fn max_ack_pending(&self) -> i64 {
            32
        }
        fn enable_durable(&self) -> bool {
            true
        }
        fn stream_specs(&self) -> Vec<NatsStreamSpec> {
            self.streams.clone()
        }
    }
    impl NatsProducerConfig for EventMqConfig {
        fn nats_url(&self) -> &str {
            &self.url
        }
        fn timeout_ms(&self) -> u64 {
            3000
        }
        fn retries(&self) -> u32 {
            3
        }
        fn retry_backoff_ms(&self) -> u64 {
            100
        }
        fn stream_specs(&self) -> Vec<NatsStreamSpec> {
            self.streams.clone()
        }
    }
    pub(super) async fn tasks(
        routes: &PluginRouteBook,
        policy: Arc<dyn CapabilityPolicyBackend>,
        events: Option<&crate::bootstrap::config::PluginEventsMq>,
        channels: Arc<super::PluginChannels>,
    ) -> Result<Vec<MqConsumerTask>> {
        let (Some(authorization), Some(signer)) = (
            routes.authorization.clone(),
            routes.invocation_signer.clone(),
        ) else {
            return Ok(Vec::new());
        };
        let Some(events) = events else {
            tracing::warn!("plugin event delivery requires the JetStream main stream");
            return Ok(Vec::new());
        };
        let url = events.url.clone();
        let streams = events
            .topology
            .iter()
            .cloned()
            .map(|spec| {
                NatsStreamSpec::new(spec.stream_name, spec.subjects)
                    .with_max_age(spec.max_age)
                    .with_duplicate_window(spec.duplicate_window)
                    .with_num_replicas(spec.num_replicas)
                    .with_max_bytes(spec.max_bytes)
            })
            .collect::<Vec<_>>();
        let streams = if streams.is_empty() {
            flare_im_server_runtime::mq::nats::default_stream_specs()
        } else {
            streams
        };
        let config = EventMqConfig { url, streams };
        let handler = Arc::new(MessageEventHandler::new(
            authorization,
            policy,
            signer,
            Arc::new(
                crate::infrastructure::adapters::plugin_event_grpc::PluginEventGrpcAdapter {
                    channels,
                },
            ),
        ));
        build_tasks(&config, handler).await
    }
    pub(crate) async fn build_tasks(
        config: &EventMqConfig,
        handler: Arc<MessageEventHandler>,
    ) -> Result<Vec<MqConsumerTask>> {
        let producer = Arc::new(
            NatsProducer::new(config)
                .await
                .map_err(|e| FlareError::system(format!("plugin event DLQ: {e}")))?,
        );
        let failures = ConsumerFailurePublishers::new().with_dead_letter(Arc::new(
            ProducerDeadLetterPublisher::new(
                producer,
                FailureTopic::fixed("flare.im.dlq.plugin-events"),
            ),
        ));
        let mut dispatcher = TopicDispatcher::new();
        dispatcher
            .register("flare.im.message.main".into(), handler)
            .map_err(|e| FlareError::system(format!("plugin event consumer: {e}")))?;
        let consumer = flare_im_core_service_kit::consumer_retry::with_downstream_outage_retry(
            ConsumerConfig::default()
                .with_concurrency(8)
                // Preserve each handler's DeadLetter classification. The generic batch
                // fallback maps individual failures to Nack and would retry poison input.
                .with_batch_size(1),
        );
        build_nats_consumer_tasks_with_failure_publishers(
            config,
            consumer,
            Arc::new(dispatcher),
            "capability-plugin-events",
            failures,
        )
        .await
        .map_err(|e| FlareError::system(format!("plugin event JetStream consumer: {e}")))
    }
}

mod plugin_reconcile {
    //! Runtime convergence and the keys of plugin configuration secrets.
    use std::sync::Arc;

    use flare_im_server_runtime::error::Result;
    use sqlx::PgPool;

    use crate::application::handlers::command::plugin_reconcile::{
        PluginReconciler, ReconcileSignal,
    };
    use crate::application::handlers::command::plugin_route_book::PluginRouteBook;
    use crate::domain::write_repo::plugin_registry::PluginRegistryRepository;
    use crate::infrastructure::adapters::plugin_config_cipher_aes::PluginConfigCipher;
    use crate::infrastructure::adapters::plugin_runtime::GrpcPluginRuntime;

    /// The keyring, refusing to start when the database holds secrets it cannot open.
    pub(super) async fn config_cipher(
        pool: &PgPool,
        section: &crate::bootstrap::config::CapabilitySection,
    ) -> Result<PluginConfigCipher> {
        let cipher =
            PluginConfigCipher::from_key(section.plugin.config_key.as_ref().map(|k| k.expose()))?;
        cipher.check_sealed(pool).await?;
        Ok(cipher)
    }

    /// Delivery is signed with the plugin call key. Without it nothing converges, and no plugin call
    /// could run either.
    pub(super) fn reconciler(
        repository: Arc<dyn PluginRegistryRepository>,
        routes: &PluginRouteBook,
        plugin_channels: Arc<super::PluginChannels>,
        development: bool,
    ) -> Option<Arc<PluginReconciler>> {
        let Some(signer) = routes.invocation_signer.clone() else {
            tracing::warn!("plugin invocation signer absent; plugin runtime convergence is off");
            return None;
        };
        Some(Arc::new(PluginReconciler::new(
            repository,
            Arc::new(GrpcPluginRuntime(plugin_channels)),
            signer,
            Arc::new(ReconcileSignal::default()),
            development,
        )))
    }
}

mod plugin_routes {
    //! 远端插件调用的装配：授权快照、票据签名、卡片投递和共享状态。

    use std::sync::Arc;
    use std::time::Duration;

    use flare_im_core_service_kit::discovery::GrpcChannelResolver;
    use flare_im_server_runtime::error::{FlareError, Result};
    use sqlx::PgPool;

    use crate::application::handlers::command::plugin_route_book::PluginRouteBook;
    use crate::bootstrap::config::CapabilitySection;

    pub(super) fn runtime_authorization(
        routes: PluginRouteBook,
        pool: Option<&Arc<PgPool>>,
        channels: &Arc<GrpcChannelResolver>,
        section: &CapabilitySection,
        manifests: &Arc<super::ManifestCache>,
    ) -> Result<PluginRouteBook> {
        use base64::Engine;
        use flare_im_core_capability_core::plugin::invocation::PluginCallSigner;
        let plugin = &section.plugin;
        let signer = match &plugin.call_signing_key {
            Some(raw) => {
                let seed: [u8; 32] = base64::engine::general_purpose::STANDARD
                    .decode(raw.expose().trim())
                    .ok()
                    .and_then(|v| v.try_into().ok())
                    .ok_or_else(|| FlareError::system("invalid plugin invocation signing key"))?;
                // Validate requires the key id with the signing key.
                let id = plugin.call_key_id.clone().unwrap_or_default();
                Some(Arc::new(PluginCallSigner::new(id, seed).map_err(|_| {
                    FlareError::system("invalid plugin invocation key id")
                })?))
            }
            None => {
                tracing::warn!("plugin invocation signer absent; remote plugin calls fail closed");
                None
            }
        };
        if plugin.development {
            tracing::warn!(
                "services.capability.plugin.development: unsigned plugins can run in applications \
                 flagged for development; never set this in production"
            );
        }
        if !plugin.web_bundles {
            tracing::info!(
                "plugin web bundles off: plugin catalogs select declarative variants only"
            );
        }
        let publisher = plugin_state_publisher(pool, channels, section)?;
        let cipher = Arc::new(
            crate::infrastructure::adapters::plugin_config_cipher_aes::PluginConfigCipher::from_key(
                plugin.config_key.as_ref().map(|k| k.expose()),
            )?,
        );
        let routes = match pool {
            Some(pool) => routes.with_runtime_authorization(
                Arc::new(
                    crate::infrastructure::postgres_read::plugin_authorization::PostgresPluginAuthorization::new(pool.clone())
                        .with_cipher(cipher)
                        .with_manifests(Arc::clone(manifests))
                        .with_development(plugin.development),
                ),
                signer,
            ),
            None => routes,
        };
        Ok(routes
            .with_state_publisher(publisher)
            .with_web_bundles(plugin.web_bundles))
    }

    /// The platform card path and the entity lifecycle outbox (plugin platform v2 §1, §3), on a
    /// database. The bindings check card actions; the outbox (initial/schema.sql, checked at startup)
    /// carries `recalled` and `post_failed` notifications, delivered by [`lifecycle_worker`]. Posting
    /// needs `plugin.card_ingest_url` (Message Ingest), `plugin.ctx_private_key` (Capability's own
    /// context key, `kid=capability`), `plugin.resource_conversation_url` and
    /// `internal_ctx_private_key` (the route read); without them every card a plugin returns is
    /// given up and the plugin told `post_failed`.
    pub(super) async fn card_posting(
        routes: PluginRouteBook,
        pool: Option<&Arc<PgPool>>,
        channels: &Arc<GrpcChannelResolver>,
        section: &CapabilitySection,
    ) -> Result<PluginRouteBook> {
        use crate::application::handlers::command::plugin_card::PluginCardPoster;
        use crate::domain::write_repo::entity_lifecycle::EntityLifecycleOutbox;
        use crate::domain::write_repo::plugin_state::PluginEntityBindingStore;
        use crate::infrastructure::postgres_write::entity_lifecycle::PostgresEntityLifecycleOutbox;
        use crate::infrastructure::postgres_write::plugin_entity_bindings::PostgresPluginEntityBindings;
        let Some(pool) = pool else {
            return Ok(routes);
        };
        let outbox = PostgresEntityLifecycleOutbox { pool: pool.clone() };
        outbox.check_schema().await.map_err(|_| {
        FlareError::system("plugin_entity_lifecycle_outbox missing (database not initialised from initial/schema.sql?)")
    })?;
        let outbox: Arc<dyn EntityLifecycleOutbox> = Arc::new(outbox);
        let bindings: Arc<dyn PluginEntityBindingStore> =
            Arc::new(PostgresPluginEntityBindings { pool: pool.clone() });
        let delivery = card_delivery(channels, section)?;
        if delivery.is_none() {
            tracing::warn!(
                "plugin card posting not configured; cards plugins return are given up (post_failed)"
            );
        }
        let poster = PluginCardPoster::new(delivery, Some(bindings.clone()), Some(outbox.clone()));
        Ok(routes
            .with_entity_bindings(Some(bindings))
            .with_card_posting(Some(Arc::new(poster)), Some(outbox)))
    }

    /// The worker delivering the lifecycle outbox: needs the outbox, the projection and the plugin
    /// invocation signer (the system ticket). Without the signer the rows wait.
    pub(super) fn lifecycle_worker(
        routes: &PluginRouteBook,
        plugin_call_timeout: Duration,
    ) -> Option<crate::application::handlers::command::entity_lifecycle::EntityLifecycleWorker>
    {
        match (
        &routes.lifecycle,
        &routes.authorization,
        &routes.invocation_signer,
        &routes.invocation,
    ) {
        (Some(outbox), Some(authorization), Some(signer), Some(invocation)) => Some(
            crate::application::handlers::command::entity_lifecycle::EntityLifecycleWorker::new(
                outbox.clone(),
                authorization.clone(),
                signer.clone(),
                invocation.clone(),
                plugin_call_timeout,
            )
            .with_bindings(routes.entity_bindings.clone()),
        ),
        (Some(_), _, _, _) => {
            tracing::warn!(
                "plugin invocation signer absent; entity lifecycle notifications wait undelivered"
            );
            None
        }
        _ => None,
    }
    }

    fn configured(value: &Option<String>) -> Option<String> {
        value
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_owned)
    }

    /// Capability's own context signer (`plugin.ctx_private_key`, `kid=capability`): the key of its
    /// platform card posts and of its plugin shared state publishes. `None` when unset.
    fn capability_signer(
        section: &CapabilitySection,
    ) -> Result<Option<flare_im_server_runtime::SignedContextSigner>> {
        section
            .plugin
            .ctx_private_key
            .as_ref()
            .map(|key| capability_signer_from(section, key.expose().trim()))
            .transpose()
    }

    fn capability_signer_from(
        section: &CapabilitySection,
        key: &str,
    ) -> Result<flare_im_server_runtime::SignedContextSigner> {
        // The key is Capability's own: a Cell key every component holds would let any of them post
        // plugin cards or publish shared state.
        if section
            .internal_ctx_private_key
            .as_ref()
            .is_some_and(|cell| cell.expose().trim() == key)
        {
            return Err(FlareError::system(
                "plugin.ctx_private_key must not be the Cell key (internal_ctx_private_key)",
            ));
        }
        flare_im_server_runtime::SignedContextSigner::from_private_key(key)
            .and_then(|signer| {
                signer.with_kid(flare_im_core_service_kit::plugin_platform::CARD_POST_KID)
            })
            .map_err(|_| FlareError::system("invalid plugin.ctx_private_key"))
    }

    fn card_delivery(
        channels: &Arc<GrpcChannelResolver>,
        section: &CapabilitySection,
    ) -> Result<Option<Arc<dyn crate::domain::ports::plugin_card::PluginCardDelivery>>> {
        use crate::infrastructure::adapters::plugin_card_ingest::GrpcPluginCardDelivery;
        let ingest = configured(&section.plugin.card_ingest_url);
        let key = section.plugin.ctx_private_key.as_ref();
        let (Some(ingest), Some(key)) = (ingest, key) else {
            return Ok(None);
        };
        // Validate checked the authorities.
        let conversation =
            configured(&section.plugin.resource_conversation_url).ok_or_else(|| {
                FlareError::system("plugin card posting needs plugin.resource_conversation_url")
            })?;
        let post_signer = capability_signer_from(section, key.expose().trim())?;
        let read_signer = flare_im_core_service_kit::signed_read::service_signer(
            "plugin card routing",
            section
                .internal_ctx_private_key
                .as_ref()
                .map(|k| k.expose()),
        )?
        .ok_or_else(|| FlareError::system("plugin card posting needs internal_ctx_private_key"))?;
        Ok(Some(Arc::new(GrpcPluginCardDelivery {
            channels: Arc::clone(channels),
            ingest_authority: ingest,
            conversation_authority: conversation,
            post_signer: Arc::new(post_signer),
            read_signer: Arc::new(read_signer),
        })))
    }

    /// Shared state publishing needs the bindings (the database) and the internal event entry
    /// (`plugin.state_event_url`: Orchestrator `MessageEventService`, `http(s)://` or
    /// `discovery://`). Without either, call results' `data.sharedState` is dropped with a debug log
    /// and the bridge write answers unavailable.
    fn plugin_state_publisher(
        pool: Option<&Arc<PgPool>>,
        channels: &Arc<GrpcChannelResolver>,
        section: &CapabilitySection,
    ) -> Result<
        Option<Arc<crate::application::handlers::command::plugin_state::PluginStatePublisher>>,
    > {
        use crate::application::handlers::command::plugin_state::PluginStatePublisher;
        use crate::infrastructure::adapters::plugin_state_events::GrpcPluginStateEvents;
        use crate::infrastructure::postgres_write::plugin_entity_bindings::PostgresPluginEntityBindings;
        // Validate checked the authority.
        let Some(authority) = configured(&section.plugin.state_event_url) else {
            tracing::warn!("plugin.state_event_url absent; plugin shared state is not published");
            return Ok(None);
        };
        let Some(pool) = pool else {
            tracing::warn!(
                "no database: plugin entity bindings unavailable; shared state is not published"
            );
            return Ok(None);
        };
        // Orchestrator accepts shared state only under Capability's own key, never from unsigned
        // System metadata.
        let Some(signer) = capability_signer(section)? else {
            tracing::warn!("plugin.ctx_private_key absent; plugin shared state is not published");
            return Ok(None);
        };
        Ok(Some(Arc::new(PluginStatePublisher::new(
            Arc::new(PostgresPluginEntityBindings { pool: pool.clone() }),
            Arc::new(GrpcPluginStateEvents {
                channels: Arc::clone(channels),
                authority,
                signer: Arc::new(signer),
            }),
        ))))
    }
}

mod resource_bridge {
    use super::PluginChannels;
    use crate::application::handlers::command::plugin_route_book::PluginRouteBook;
    use crate::application::handlers::command::realtime::RealtimeDeliveryHandler;
    use crate::application::handlers::command::resource_bridge::ResourceBridge;
    use crate::application::handlers::query::service_directory::ServiceDirectory;
    use crate::bootstrap::config::CapabilitySection;
    use crate::bootstrap::wire::{ServiceDispatchFactory, ServiceDispatchParts};
    use crate::domain::ports::capability::CapabilityPolicyBackend;
    use crate::domain::ports::realtime_delivery::RealtimePacketDelivery;
    use crate::infrastructure::adapters::realtime_push::GrpcRealtimePush;
    use crate::infrastructure::adapters::resource_access::{
        GrpcResourceAccess, ResourceAuthorities,
    };
    use crate::infrastructure::postgres_write::resource_budget::PostgresResourceBudget;
    use crate::interface::grpc::realtime::RealtimeGrpcServer;
    use crate::interface::grpc::resource_bridge::PluginHostBridgeGrpc;
    use flare_im_core_capability_core::plugin::invocation::PluginRuntimeVerifier;
    use flare_im_core_service_kit::discovery::GrpcChannelResolver;
    use flare_im_server_runtime::error::{FlareError, Result};
    use std::{sync::Arc, time::Duration};

    /// Plugin deployments' runtime credentials (`x-flare-plugin-runtime`) as their runners and
    /// developers registered them. Re-read every 2 s: a new deployment signs within seconds, and a
    /// stopped one stops signing.
    async fn runtime_verifier(pool: &Arc<sqlx::PgPool>) -> Result<PluginRuntimeVerifier> {
        use crate::infrastructure::postgres_read::plugin_runtime_keys;
        let invalid = || FlareError::system("plugin runtime keys unavailable");
        let mut current = plugin_runtime_keys::as_json(pool)
            .await
            .map_err(|_| invalid())?;
        let verifier =
            PluginRuntimeVerifier::from_public_keys_json(&current).map_err(|_| invalid())?;
        let live = verifier.clone();
        let pool = Arc::clone(pool);
        tokio::spawn(async move {
            let mut refused = false;
            loop {
                tokio::time::sleep(Duration::from_secs(2)).await;
                match plugin_runtime_keys::as_json(&pool).await {
                    Ok(raw) if raw == current => refused = false,
                    Ok(raw) if live.reload_public_keys(&raw).is_ok() => {
                        current = raw;
                        refused = false;
                    }
                    _ if !refused => {
                        tracing::warn!("plugin runtime keys reload failed");
                        refused = true;
                    }
                    _ => {}
                }
            }
        });
        Ok(verifier)
    }

    pub async fn compose(
        routes: &Arc<PluginRouteBook>,
        policy: &Arc<dyn CapabilityPolicyBackend>,
        pool: Option<&Arc<sqlx::PgPool>>,
        service_dispatch: Option<&Arc<dyn ServiceDispatchFactory>>,
        channels: &Arc<GrpcChannelResolver>,
        plugin_channels: &Arc<PluginChannels>,
        section: &CapabilitySection,
    ) -> Result<Option<PluginHostBridgeGrpc>> {
        let invalid =
            || FlareError::system("invalid or incomplete plugin resource bridge configuration");
        let plugin = &section.plugin;
        let Some(conversation) = plugin.resource_conversation_url.as_deref().map(str::trim) else {
            return Ok(None);
        };
        // Business resources by namespace; absent, every business resource read is refused.
        let resource_authorities = match plugin.resource_authorities.as_deref() {
            Some(raw) => ResourceAuthorities::parse(raw).map_err(|reason| {
                FlareError::system(format!("invalid plugin.resource_authorities: {reason}"))
            })?,
            None => ResourceAuthorities::default(),
        };
        if !flare_im_core_capability_core::plugin::runtime::valid_grpc_authority(conversation) {
            return Err(invalid());
        }
        let conversation = conversation.to_owned();
        let authorization = routes.authorization.clone().ok_or_else(invalid)?;
        let signer = routes.invocation_signer.as_ref().ok_or_else(invalid)?;
        let mut verifier = match &plugin.call_public_keys {
            Some(raw) => {
                flare_im_core_capability_core::plugin::invocation::PluginCallVerifier::from_public_keys_json(
                    raw.expose(),
                )
                .map_err(|_| invalid())?
            }
            None => Default::default(),
        };
        verifier
            .insert(signer.key_id().into(), signer.public_key())
            .map_err(|_| invalid())?;
        let service_signer = Arc::new(
            flare_im_core_service_kit::signed_read::service_signer(
                "plugin resource bridge",
                section
                    .internal_ctx_private_key
                    .as_ref()
                    .map(|k| k.expose()),
            )?
            .ok_or_else(invalid)?,
        );
        let realtime = realtime_push(&service_signer, channels, section)?;
        let pool = pool.cloned().ok_or_else(invalid)?;
        let runtimes = runtime_verifier(&pool).await?;
        let budget = Arc::new(PostgresResourceBudget(pool));
        budget.check_schema().await.map_err(|_| invalid())?;
        // Service calls need a router linked into this binary; without one, the bridge refuses
        // them.
        let service_dispatch = match service_dispatch {
            Some(factory) => Some(factory.build(ServiceDispatchParts {
                directory: Arc::new(ServiceDirectory::new(
                    authorization.clone(),
                    policy.clone(),
                    budget.clone(),
                )),
                calls: verifier.clone(),
                runtimes: runtimes.clone(),
                signer: signer.clone(),
                plugin_channels: Arc::clone(plugin_channels),
            })),
            None => {
                tracing::warn!(
                    "this capability build has no plugin service router; plugin.service.dispatch is refused"
                );
                None
            }
        };

        Ok(Some(PluginHostBridgeGrpc(Arc::new(
            ResourceBridge::new(
                authorization,
                policy.clone(),
                verifier,
                Arc::new(GrpcResourceAccess {
                    channels: Arc::clone(channels),
                    conversation_authority: conversation,
                    resource_authorities,
                    signer: service_signer,
                }),
                budget,
            )
            .with_writes(routes.state_publisher.clone(), Some(runtimes))
            .with_service_dispatch(service_dispatch)
            .with_realtime(realtime),
        ))))
    }

    /// `im.realtime.deliver` goes to Push Proxy `PushService` at `plugin.realtime_push_url`
    /// (`http(s)://` or `discovery://`, checked at load), signed with the Cell key. Absent:
    /// deliveries answer unavailable.
    fn realtime_push(
        signer: &Arc<flare_im_server_runtime::SignedContextSigner>,
        channels: &Arc<GrpcChannelResolver>,
        section: &CapabilitySection,
    ) -> Result<Option<Arc<dyn RealtimePacketDelivery>>> {
        let Some(authority) = section
            .plugin
            .realtime_push_url
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_owned)
        else {
            tracing::warn!(
                "plugin.realtime_push_url absent; im.realtime.deliver answers unavailable"
            );
            return Ok(None);
        };
        Ok(Some(Arc::new(GrpcRealtimePush {
            channels: Arc::clone(channels),
            authority,
            signer: signer.clone(),
        })))
    }

    /// `RealtimeService`: trusted integration wake-ups on the same push path, members read from
    /// `plugin.resource_conversation_url`. A missing part answers UNAVAILABLE.
    pub fn realtime_service(
        channels: &Arc<GrpcChannelResolver>,
        section: &CapabilitySection,
    ) -> Result<RealtimeGrpcServer> {
        let verifier = super::internal_ctx::internal_ctx_verifier(section, "RealtimeService")?;
        let signer = flare_im_core_service_kit::signed_read::service_signer(
            "realtime wake-up",
            section
                .internal_ctx_private_key
                .as_ref()
                .map(|k| k.expose()),
        )?
        .map(Arc::new);
        let delivery = match &signer {
            Some(signer) => realtime_push(signer, channels, section)?,
            None => None,
        };
        let audience = match (section.plugin.resource_conversation_url.as_deref(), &signer) {
            (Some(url), Some(signer))
                if flare_im_core_capability_core::plugin::runtime::valid_grpc_authority(
                    url.trim(),
                ) =>
            {
                Some(Arc::new(GrpcResourceAccess {
                    channels: Arc::clone(channels),
                    conversation_authority: url.trim().to_owned(),
                    resource_authorities: ResourceAuthorities::default(),
                    signer: signer.clone(),
                })
                    as Arc<
                        dyn crate::domain::ports::realtime_delivery::ConversationAudience,
                    >)
            }
            _ => None,
        };
        Ok(RealtimeGrpcServer::new(
            verifier,
            flare_im_core_service_kit::trusted_integration::TrustedIntegrationPrincipals::from_list(
                &section.trusted_integration_principals,
            ),
            Arc::new(RealtimeDeliveryHandler::new(delivery, audience)),
        ))
    }
}

/// Core state a service router is built from, handed over once at startup.
pub struct ServiceDispatchParts {
    /// Admission against the local projection, operation switches and the shared budget.
    pub directory: Arc<ServiceDirectory>,
    /// Verifies the call tickets a service request carries on behalf of a user or staff call.
    pub calls: PluginCallVerifier,
    /// Verifies the calling deployment's runtime credential.
    pub runtimes: PluginRuntimeVerifier,
    /// Signs the delegated call to the providing plugin.
    pub signer: Arc<PluginCallSigner>,
    /// The process's shared trust policy and channel cache for plugin endpoints.
    pub plugin_channels: Arc<PluginChannels>,
}

/// Builds the router behind [`PluginServiceDispatch`] once the bridge's keys are known.
pub trait ServiceDispatchFactory: Send + Sync {
    fn build(&self, parts: ServiceDispatchParts) -> Arc<dyn PluginServiceDispatch>;
}

#[derive(Clone, Default)]
pub struct CapabilityExtensions {
    /// `None`: `plugin.service.dispatch` is refused (logged once at startup when the bridge is
    /// configured for plugin runtime credentials).
    pub service_dispatch: Option<Arc<dyn ServiceDispatchFactory>>,
}

/// 应用上下文：接口层 gRPC 依赖 + 能力注册表 + 策略后端。
pub struct ApplicationContext {
    pub(crate) plugin_message_events: Vec<flare_im_server_runtime::mq::consumer::MqConsumerTask>,
    pub plugin_resource_bridge:
        Option<crate::interface::grpc::resource_bridge::PluginHostBridgeGrpc>,
    /// Source-owned queue delivery, independent of IM ordering. Disabled broker retains rows.
    pub audit_delivery: Option<(
        Arc<sqlx::PgPool>,
        flare_im_core_service_kit::audit_effects::AuditEffects,
    )>,
    /// 插件 endpoint 登记簿（与 `CapabilityGrpcServer` 共享 `Arc`）。
    pub plugin_routes: Arc<PluginRouteBook>,
    /// 通用 `ExtensionPlugin` 路由器：具体 operation 由插件注册（核心不感知实现）。
    pub extension_router: ExtensionPluginRouter,
    /// `ExtensionPluginService.Call` 的验签器（Cell 公钥集）；没有时路由器只回答健康检查。
    pub extension_verifier: Option<flare_im_server_runtime::SignedContextVerifier>,
    /// 能力扩展：Resolver 注册表。
    pub capability_registry: CapabilityExtensionRegistry,
    /// 用户授权与应用开关（内存或 PostgreSQL，与 `CapabilityService` 共用）。
    pub capability_policy: Arc<dyn CapabilityPolicyBackend>,
    /// 能力 gRPC 实现（与主监听地址同端口注册）。
    pub capability_grpc: CapabilityGrpcServer,
    /// runtime 配置快照（供插件装配阶段读取配置文件/环境融合后的结果）。
    pub capability_runtime: Arc<CapabilityRuntimeConfig>,
    /// 控制面应用投影接收端（`flare.control.v1.AppProjectionService`）；仅当配置了 PostgreSQL。
    pub app_projection: Option<AppProjectionGrpcServer<PostgresAppProjectionRepository>>,
    pub gateway_credentials:
        Option<crate::interface::grpc::gateway_credentials::GatewayCredentials>,
    pub(super) application_tokens: Option<super::ApplicationTokenServices>,
    /// 平台读在线构建分布（`flare.control.v1.ClientBuildStatsService`）；没有 token_store Redis 时缺席。
    pub client_build_stats: Option<crate::interface::grpc::ClientBuildStatsGrpcServer>,
    /// 业务服务发布应用配置通知（`AppNoticeService`）；没有通知通道或验签器时 fail closed。
    pub app_notice: crate::interface::grpc::AppNoticeGrpcServer,
    /// Trusted integration wake-ups (`RealtimeService`); a missing part answers UNAVAILABLE.
    pub realtime: crate::interface::grpc::realtime::RealtimeGrpcServer,
    /// 管理员只读（`CapabilityAdminService`）：应用开关与本地应用投影，只认转发的 Staff 上下文。
    pub capability_admin: CapabilityAdminGrpcServer<PostgresAppProjectionRepository>,
    pub hook_management: HookManagementGrpcServer,
    pub registry_management_context: flare_im_core_service_kit::staff_context::RpcContextLayer,
    pub hook_management_context: flare_im_core_service_kit::staff_context::RpcContextLayer,
    pub capability_admin_context: flare_im_core_service_kit::staff_context::RpcContextLayer,
    /// Hook 执行证据的保留期清理（有库且开启时）；随进程停机结束。
    pub(crate) hook_retention_background: Option<HookRetentionBackground>,
    /// 插件实体生命周期 outbox 的投递任务（有库且配置了插件调用签名器时）；随进程停机结束。
    pub(crate) entity_lifecycle_worker:
        Option<crate::application::handlers::command::entity_lifecycle::EntityLifecycleWorker>,
    /// 插件运行时收敛任务（有库且配置了插件调用签名器时）；随进程停机结束。
    pub(crate) plugin_reconciler:
        Option<Arc<crate::application::handlers::command::plugin_reconcile::PluginReconciler>>,
    /// 应用通知 outbox 的发布任务（有库且有通知通道时）；随进程停机结束。
    pub(crate) app_notice_relay:
        Option<crate::application::handlers::command::app_notice_relay::AppNoticeRelay>,
}

/// 构建完整 [`ApplicationContext`]（数据库 → Hook 治理 → Capability）。
pub(crate) async fn initialize(
    config: &CapabilityConfig,
    extensions: crate::bootstrap::wire::CapabilityExtensions,
    consul: &flare_im_core_service_kit::discovery::ConsulAgent,
) -> Result<ApplicationContext> {
    // Core 服务的通道解析器供资源桥、卡片投递、实时推送和 Hook 测试调用共用。
    let channels = Arc::new(
        flare_im_core_service_kit::discovery::GrpcChannelResolver::new(
            consul.clone(),
            &config.registry,
        ),
    );
    let section = &config.service;
    let hook_config_repository = database::open_database(config).await?;
    let hook = hook_runtime::build_hook_governance(
        hook_config_repository.as_ref(),
        &section.hook_executions,
        &channels,
    );

    let db_pool = hook_config_repository.as_ref().map(|r| r.connection_pool());
    let plugin_channels = plugin_channels(&section.plugin).await?;
    let (plugin_routes, manifests) =
        plugin_route_book(db_pool.as_ref(), &channels, &plugin_channels, section).await?;
    let CapabilityExtensionStack {
        capability_registry,
        capability_policy,
        capability_grpc,
        capability_runtime,
        capability_switches,
    } = init_capability_extension_stack(
        config,
        db_pool.clone(),
        Arc::clone(&plugin_routes),
        plugin_channels.clone(),
        manifests,
    )
    .await?;
    let entity_lifecycle_worker =
        plugin_routes::lifecycle_worker(&plugin_routes, capability_runtime.plugin_call_timeout);

    // 应用投影只接受登记的工作负载票据。
    let control_verifier = control_verifier(section)?;
    let gateway_credentials = gateway_credentials(db_pool.clone(), control_verifier.clone());
    let plugin_reconciler = capability_grpc.plugin_reconciler();
    let mut application_tokens =
        super::build_application_tokens(config, db_pool.clone(), control_verifier.clone())?;
    let app_projection_repository =
        app_projection_repository(db_pool.as_ref(), application_tokens.as_mut());
    let notices = super::app_notices(config)?;
    let app_notice_relay = db_pool.clone().zip(notices.clone()).map(|(pool, notices)| {
        AppNoticeRelay::new(Arc::new(PostgresAppNoticeOutbox { pool }), notices)
    });
    let app_projection = app_projection_repository.as_ref().map(|repository| {
        app_projection_server(
            repository,
            &notices,
            plugin_reconciler.as_ref(),
            &control_verifier,
        )
    });
    let client_build_stats = build_client_stats_service(config, control_verifier.clone())?;
    let ManagementLayers {
        capability: capability_admin_context,
        hooks: hook_management_context,
        registry: registry_management_context,
    } = management_layers(section)?;
    let capability_admin = CapabilityAdminGrpcServer::new(
        Arc::new(AppAdminQueryHandler::new(
            Arc::clone(&capability_policy),
            app_projection_repository,
            Arc::clone(&plugin_routes),
        )),
        capability_switches,
    );
    let app_notice = app_notice_service(config, notices.clone())?;
    let (extension_router, extension_verifier) =
        build_extension_router(&capability_registry, section).await?;
    let plugin_resource_bridge = resource_bridge::compose(
        &plugin_routes,
        &capability_policy,
        db_pool.as_ref(),
        extensions.service_dispatch.as_ref(),
        &channels,
        &plugin_channels,
        section,
    )
    .await?;
    let realtime = resource_bridge::realtime_service(&channels, section)?;
    let plugin_message_events = message_events::tasks(
        &plugin_routes,
        Arc::clone(&capability_policy),
        config.plugin_events.as_ref(),
        plugin_channels,
    )
    .await?;
    let audit_delivery = super::audit_delivery(db_pool, config.audit_nats_url.as_deref()).await?;
    Ok(ApplicationContext {
        plugin_resource_bridge,
        plugin_message_events,
        audit_delivery,
        plugin_routes,
        extension_router,
        extension_verifier,
        capability_registry,
        capability_policy,
        capability_grpc,
        capability_runtime,
        app_projection,
        gateway_credentials,
        application_tokens,
        client_build_stats,
        app_notice,
        realtime,
        capability_admin,
        capability_admin_context,
        hook_management: hook.hook_management,
        hook_management_context,
        registry_management_context,
        hook_retention_background: hook.retention,
        entity_lifecycle_worker,
        app_notice_relay,
        plugin_reconciler,
    })
}

/// 应用首次投影时由仓储登记令牌服务的开启密钥。
fn app_projection_repository(
    db_pool: Option<&Arc<sqlx::PgPool>>,
    application_tokens: Option<&mut super::ApplicationTokenServices>,
) -> Option<Arc<PostgresAppProjectionRepository>> {
    let opening_keys = application_tokens
        .map(|services| std::mem::take(&mut services.opening_keys))
        .unwrap_or_default();
    db_pool.map(|pool| {
        Arc::new(
            PostgresAppProjectionRepository::new(Arc::clone(pool)).with_opening_keys(opening_keys),
        )
    })
}

fn app_projection_server(
    repository: &Arc<PostgresAppProjectionRepository>,
    notices: &Option<Arc<dyn crate::domain::ports::app_notice::AppNotices>>,
    reconciler: Option<
        &Arc<crate::application::handlers::command::plugin_reconcile::PluginReconciler>,
    >,
    verifier: &Option<flare_im_core_service_kit::control_auth::ControlTicketVerifier>,
) -> AppProjectionGrpcServer<PostgresAppProjectionRepository> {
    AppProjectionGrpcServer::new(
        Arc::new(
            AppProjectionHandler::new(Arc::clone(repository))
                .with_notices(notices.clone())
                .with_reconcile_signal(reconciler.map(|worker| worker.signal())),
        ),
        Arc::new(AppProjectionQueryHandler::new(Arc::clone(repository))),
        verifier.clone(),
    )
}

fn gateway_credentials(
    pool: Option<Arc<sqlx::PgPool>>,
    verifier: Option<flare_im_core_service_kit::control_auth::ControlTicketVerifier>,
) -> Option<crate::interface::grpc::gateway_credentials::GatewayCredentials> {
    use crate::application::handlers::query::gateway_credentials::GatewayCredentialQueryHandler;
    use crate::infrastructure::postgres_read::gateway_credentials::PostgresGatewayCredentialReader;
    use crate::interface::grpc::gateway_credentials::GatewayCredentials;
    pool.map(|pool| {
        let reader = Arc::new(PostgresGatewayCredentialReader(pool));
        GatewayCredentials::new(
            Arc::new(GatewayCredentialQueryHandler::new(reader)),
            verifier,
        )
    })
}

fn build_client_stats_service(
    config: &CapabilityConfig,
    control_verifier: Option<flare_im_core_service_kit::control_auth::ControlTicketVerifier>,
) -> Result<Option<crate::interface::grpc::ClientBuildStatsGrpcServer>> {
    use crate::application::handlers::query::connection_builds::ConnectionBuildsQueryHandler;
    Ok(super::connection_build_stats(config)?.map(|source| {
        let builds = Arc::new(ConnectionBuildsQueryHandler::new(source));
        crate::interface::grpc::ClientBuildStatsGrpcServer::new(builds, control_verifier)
    }))
}

async fn build_extension_router(
    registry: &crate::infrastructure::adapters::capability::CapabilityExtensionRegistry,
    section: &CapabilitySection,
) -> Result<(
    crate::interface::grpc::ExtensionPluginRouter,
    Option<flare_im_server_runtime::SignedContextVerifier>,
)> {
    let router =
        crate::interface::grpc::ExtensionPluginRouter::new(registry.extension_operations().await);
    let verifier = internal_ctx::internal_ctx_verifier(section, "ExtensionPlugin")?;
    Ok((router, verifier))
}

struct ManagementLayers {
    capability: flare_im_core_service_kit::staff_context::RpcContextLayer,
    hooks: flare_im_core_service_kit::staff_context::RpcContextLayer,
    registry: flare_im_core_service_kit::staff_context::RpcContextLayer,
}

fn management_layers(section: &CapabilitySection) -> Result<ManagementLayers> {
    use flare_im_core_service_kit::staff_context::{management_rpc_layer, management_rpc_verifier};
    let keys = internal_ctx::internal_ctx_verifier(section, "Capability management")?
        .map(|verifier| verifier.key_set().clone())
        .unwrap_or_else(flare_im_server_runtime::KeySet::empty);
    let layer = |name| management_rpc_layer(name, management_rpc_verifier(keys.clone()));
    Ok(ManagementLayers {
        capability: layer("flare.capability.v1.CapabilityAdminService")?,
        hooks: layer("flare.capability.v1.HookManagementService")?,
        registry: layer("flare.capability.v1.PluginRegistryAdminService")?,
    })
}

async fn plugin_channels(
    settings: &crate::bootstrap::config::PluginSettings,
) -> Result<Arc<PluginChannels>> {
    let ca = match &settings.tls_ca_certificate_file {
        Some(path) => Some(tokio::fs::read(path).await.map_err(|error| {
            flare_im_server_runtime::error::FlareError::system(format!(
                "read plugin TLS trust root: {error}"
            ))
        })?),
        None => None,
    };
    Ok(Arc::new(PluginChannels::new(
        ca,
        settings.allow_insecure_local,
    )))
}

/// 插件路由簿：插件调用适配器 + 运行时授权 + 卡片投递；连同进程唯一的清单缓存，
/// 注册表与运行时授权共用，一份清单只解析一次。
async fn plugin_route_book(
    db_pool: Option<&Arc<sqlx::PgPool>>,
    channels: &Arc<flare_im_core_service_kit::discovery::GrpcChannelResolver>,
    plugin_channels: &Arc<PluginChannels>,
    section: &CapabilitySection,
) -> Result<(Arc<PluginRouteBook>, Arc<ManifestCache>)> {
    let manifests = Arc::new(ManifestCache::default());
    let routes = Arc::new(
        plugin_routes::card_posting(
            plugin_routes::runtime_authorization(
                crate::application::handlers::command::plugin_route_book::PluginRouteBook::new().with_plugin_invocation(
                    Arc::new(
                        crate::infrastructure::adapters::plugin_invocation_grpc::PluginInvocationGrpcAdapter {
                            channels: Arc::clone(plugin_channels),
                        },
                    ),
                ),
                db_pool,
                channels,
                section,
                &manifests,
            )?,
            db_pool,
            channels,
            section,
        )
        .await?,
    );
    Ok((routes, manifests))
}

/// Control-plane admission from the configured issuer registry.
fn control_verifier(
    section: &CapabilitySection,
) -> Result<Option<flare_im_core_service_kit::control_auth::ControlTicketVerifier>> {
    let control_verifier =
        flare_im_core_service_kit::control_auth::ControlTicketVerifier::from_config(
            &section.control_issuers,
        )?;
    if control_verifier.is_none() {
        tracing::warn!("control ticket issuers are missing; projection RPCs fail closed");
    }
    Ok(control_verifier)
}

fn app_notice_service(
    config: &CapabilityConfig,
    notices: Option<Arc<dyn crate::domain::ports::app_notice::AppNotices>>,
) -> Result<crate::interface::grpc::AppNoticeGrpcServer> {
    if config.notice_publishers.is_empty() {
        tracing::warn!("notice_publishers empty; AppNoticeService accepts no publisher");
    }
    Ok(crate::interface::grpc::AppNoticeGrpcServer::new(
        Arc::new(AppNoticeHandler::new(
            notices,
            config.notice_publishers.clone(),
        )),
        internal_ctx::internal_ctx_verifier(&config.service, "AppNoticeService")?,
    ))
}
