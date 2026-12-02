//! # Flare Capability 服务库
//!
//! ## 分层（DDD + CQRS）
//!
//! - **Domain**（`domain`）：`aggregate`（Hook 配置模型与写入校验、Capability、插件注册表）、`write_repo` / `read_repo`、`ports`。
//! - **Application**（`application`）：`commands` / `queries` / `handlers::{command, query}` — 编排、读目录；
//!   **插件路由登记簿** [`PluginRouteBook`](crate::application::handlers::command::plugin_route_book::PluginRouteBook)。
//! - **Infrastructure**（`infrastructure`）：`postgres_write` / `postgres_read` 仓储、`adapters`（能力扩展注册 / 路由、插件调用、Redis 等）。
//! - **Interface**（`interface::grpc`）：gRPC 按子包组织（`capability` / `hooks` / `extensions` / `shared`）。
//!   - [`CapabilityGrpcServer`](crate::interface::grpc::CapabilityGrpcServer) — `CapabilityService`：
//!     目录/授权/Dispatch、**Register/Deregister/List 插件 endpoint**、**`Administer`**（Hook 治理，
//!     `flare.extension.v1.hook_config.*`）。
//!   - [`ExtensionPluginRouter`](crate::interface::grpc::ExtensionPluginRouter) — `ExtensionPluginService.Call`
//!     通用路由器：按 `operation` 前缀分发给插件注册的
//!     [`ExtensionOperationHandler`](crate::domain::aggregate::capability::ExtensionOperationHandler)；
//!     核心不认识任何具体后端。
//! - **Bootstrap**（`bootstrap`）：进程组合根 — `config` / **`wire`**（`initialize` 总装、`ApplicationContext`）/ `ApplicationBootstrap`；[`ApplicationBootstrap`](crate::bootstrap::ApplicationBootstrap)、[`init_capability_extension_stack`](crate::bootstrap::init_capability_extension_stack)。
//!
//!
//! Hook 只有一个运行时，在 Message Ingest 里（`flare_im_core_hooks`）。这里是 Hook 的控制面：配置 CRUD、
//! 统计、执行记录查询经 **`CapabilityService.Administer`**，保留期清理在后台。

pub mod application;
/// 进程组合根：配置、依赖图与启动。
pub mod bootstrap;
pub mod domain;
pub mod infrastructure;
pub mod interface;
#[cfg(test)]
pub(crate) mod test_support;

pub use flare_im_core_capability_core as capability_core;

pub use application::handlers::command::plugin_route_book::PluginRouteBook;
pub use application::queries::{HookIntegrationChannelDoc, list_hook_integration_channels};
pub use bootstrap::{
    ApplicationBootstrap, ApplicationContext, CapabilityServiceConfig,
    init_capability_extension_stack,
};
pub use domain::aggregate::HookExecutionStatistics;
pub use domain::aggregate::hook_integration::{HookTransportSurface, classify_transport};
