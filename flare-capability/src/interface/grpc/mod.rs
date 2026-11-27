//! gRPC 传输层：按 **控制面 / Hook 治理 / 媒体扩展 / 共享工具** 分包，避免单目录堆叠。

pub mod capability;
pub mod capability_admin;
pub mod client_build_stats;
pub mod extensions;
pub mod hooks;
pub mod realtime;
pub mod resource_bridge;
pub mod service_directory;
pub mod shared;
pub mod tenant_notice;
pub mod tenant_projection;
mod tenant_projection_convert;
#[cfg(test)]
mod tenant_projection_pg_tests;

pub use capability::{
    CapabilityGrpcServer, CapabilityInvocationMetrics, CapabilityMetricsSnapshot,
};
pub use capability_admin::CapabilityAdminGrpcServer;
pub use client_build_stats::ClientBuildStatsGrpcServer;
pub use extensions::ExtensionPluginRouter;
pub use flare_grpc_proto::capability::capability_service_server::CapabilityServiceServer;
pub use hooks::HookServiceServer;
pub use tenant_notice::TenantNoticeGrpcServer;
pub use tenant_projection::TenantProjectionGrpcServer;
