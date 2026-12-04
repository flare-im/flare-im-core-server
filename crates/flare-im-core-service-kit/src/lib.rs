//! Runtime service kit for Flare IM server processes.

pub mod app_kick_fence;
pub mod app_notice;
pub mod app_runtime;
pub mod application_token_watch;
pub mod audit_effects;
pub mod clients;
pub mod config;
pub mod consumer_retry;
pub mod control_auth;
pub mod credential_projection;
pub mod credential_watch;
pub mod discovery;
pub mod gateway;
pub mod gateway_auth;
pub mod health;
pub mod identity_revocation;
pub mod metrics;
pub mod push_delivery;
pub mod push_provenance;
pub mod push_trace;
pub mod redis_connection;
pub mod roster_policy;
pub mod runtime;
pub mod sequence_floor;
pub mod signed_read;
pub mod staff_context;
pub mod tracing;
pub mod trusted_integration;

pub use discovery::view::RegistryConfig;
pub use flare_im_core_contracts::{Ctx, service_names};
pub use flare_im_server_runtime::TopicEventBus;
pub use flare_im_server_runtime::discovery::{
    ServiceClient, ServiceDiscover, ServiceDiscoverUpdater, ServiceInstance, ServiceRegistry,
};

pub use app_runtime::{
    AppAccessPolicy, AppLookup, AppRuntimeCache, AppRuntimeCacheOptions, AppRuntimeSource,
};
pub use clients::GrpcClients;
pub use config::{
    ConfigTree, CoreProduct, JetStreamClusterConfig, KafkaClusterConfig, PRODUCT,
    PostgresInstanceConfig, RedisPoolConfig, ServiceMetrics,
};
pub use discovery::{
    BackendType, ChannelService, Discover, DiscoveryBackend, DiscoveryConfig, DiscoveryFactory,
    GrpcChannelResolver, HealthCheckConfig, InstanceMetadata, LoadBalanceStrategy, NamespaceConfig,
    Registry, RegistryView, TagFilter, Updater, VersionConfig, build_gateway_router,
    connect_grpc_channel, connect_grpc_channel_lazy, default_static_grpc_fallback,
    init_from_config, init_from_registry_config, register_runtime_service,
    register_service_from_config, register_service_from_registry_config,
};
pub use gateway::{GatewayRouter, GatewayRouterConfig, GatewayRouterTrait};
pub use gateway_auth::{
    auth_error_response, authenticate_http_request, build_validation_request, extract_bearer_token,
    header_value, inject_principal,
};
pub use runtime::{
    ImServiceRuntimePlan, background_runtime_for, background_service_runtime, catalog_name,
};
pub use tracing::{TracingGuard, init_tracing};
pub mod platform_send;
pub mod plugin_platform;
