//! 服务发现模块
//!
//! `flare_im_server_runtime::discovery` 提供类型与后端；[init] 按 `registry` 段（[`RegistryView`]）注册与发现；
//! [grpc_connect] 提供通用 gRPC Channel / [`crate::gateway::GatewayRouter`] 构建。
//!
//! ```rust,ignore
//! let registry = &tree.runtime().registry;
//! let handle = register_runtime_service(&consul, registry, "flare-conversation", address, None).await?;
//! ```

pub mod adapter;
pub mod channel_resolve;
pub mod grpc_connect;
pub mod init;
pub mod view;

pub use view::{RegistryView, heartbeat_interval_secs};

// 统一服务发现模块已移动到 flare-im-server-runtime
// 通过 re-export 提供访问
pub use flare_im_server_runtime::discovery::{
    BackendType, ChannelService, ConsulAgent, DiscoveryBackend, DiscoveryConfig, DiscoveryFactory,
    HealthCheckConfig, InstanceMetadata, LoadBalanceStrategy, NamespaceConfig, ServiceClient,
    ServiceDiscover, ServiceDiscoverUpdater, ServiceInstance, ServiceRegistry, TagFilter,
    VersionConfig,
};

pub use channel_resolve::{
    DISCOVERY_CHANNEL_TIMEOUT, DISCOVERY_ROUTE_PREFIX, GrpcChannelResolver, PluginChannels,
    ROUTE_FORGET_INTERVAL, STATIC_ACCESS_GATEWAY_GRPC_URI, StaticChannelPolicy,
    connect_static_channel, connect_static_channel_lazy, connect_static_channel_lazy_with,
    connect_static_channel_lazy_with_policy, default_static_grpc_fallback,
    discovery_route_authority, is_discovery_route_authority, is_transport_failure,
    service_name_from_discovery_route, static_grpc_endpoint,
};
pub use grpc_connect::{
    build_gateway_router, connect_grpc_channel, connect_grpc_channel_lazy,
    connect_grpc_channel_with_policy,
};

// Re-exports
pub use init::{
    create_discover_from_config, create_discover_from_registry_config,
    create_discover_from_registry_config_with_filters, init_from_config, init_from_registry_config,
    register_runtime_service, register_service_from_config,
    register_service_from_config_with_metadata, register_service_from_registry_config,
    register_service_from_registry_config_with_metadata,
};

// 适配器
pub use adapter::{ServiceRegistryAdapter, adapt_registry};

// 类型别名，方便使用
pub type Registry = ServiceRegistry;
pub type Discover = ServiceDiscover;
pub type Updater = ServiceDiscoverUpdater;
