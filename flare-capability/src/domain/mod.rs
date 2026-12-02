//! 领域层（纯规则，无 IO）
//!
//! - [`aggregate`]：聚合、值对象与不变量（Hook 控制面模型、Capability、HookIntegration、插件注册表）。
//! - [`write_repo`]：写仓储端口（租户投影、插件注册表、实体绑定、各 outbox）。
//! - [`read_repo`]：读仓储端口（插件授权、租户运行时、Hook 执行证据）。
//! - [`ports`]：调外部的端口（插件调用、卡片投递、实时推送、资源访问、租户通知……）。

pub mod aggregate;
pub mod ports;
pub mod read_repo;
pub mod write_repo;
