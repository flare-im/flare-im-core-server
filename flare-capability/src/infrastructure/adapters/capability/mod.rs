//! 能力扩展基础设施（按职责分包）。
//!
//! - [`registration`]：扩展注册表与授权内存模型
//! - [`dispatch`]：Recipient 运行时与 Dispatch 限流
//! - [`direct_recipient_resolver`]：内置 Resolver

pub mod direct_recipient_resolver;
pub mod dispatch;
pub mod registration;

pub use dispatch::{DispatchRateLimiter, RecipientResolverRuntime};
pub use registration::{CapabilityExtensionRegistry, InMemoryCapabilityGrants, RegistryInner};
