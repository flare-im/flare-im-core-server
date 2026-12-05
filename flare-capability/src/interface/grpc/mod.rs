//! gRPC 传输层：按 **控制面 / Hook 治理 / 媒体扩展 / 共享工具** 分包，避免单目录堆叠。

pub mod app_notice;
pub mod app_projection;
mod app_projection_convert;
#[cfg(test)]
mod app_projection_pg_tests;
pub mod capability;
pub mod capability_admin;
pub mod client_build_stats;
pub mod extensions;
pub mod gateway_credentials;
pub mod hooks;
pub mod realtime;
pub mod resource_bridge;
pub mod service_directory;
pub mod shared;

pub use app_notice::AppNoticeGrpcServer;
pub use app_projection::AppProjectionGrpcServer;
pub use capability::HookManagementGrpcServer;
pub use capability::{
    CapabilityGrpcServer, CapabilityInvocationMetrics, CapabilityMetricsSnapshot,
};
pub use capability_admin::CapabilityAdminGrpcServer;
pub use client_build_stats::ClientBuildStatsGrpcServer;
pub use extensions::ExtensionPluginRouter;
pub use flare_grpc_proto::capability::capability_service_server::CapabilityServiceServer;
pub use hooks::HookServiceServer;
pub mod application_tokens;
