//! 能力扩展：Resolver、分发命令与来源校验（端口在 [`crate::domain::ports::capability`]）。

pub mod context;
pub mod descriptor;
pub mod dispatch;
pub mod dispatch_origin;
pub mod error;
pub mod extension_operation;
pub mod grant;
pub mod recipient;

pub use context::{CapabilityInvokeMeta, ConversationKind, ResolveTrigger};
pub use descriptor::CapabilityDescriptor;
pub use dispatch::{
    CapabilityDispatchCommand, CapabilityDispatchResult, DISPATCH_TENANT_REQUIRED,
    require_dispatch_tenant, trimmed_dispatch_tenant,
};
pub use dispatch_origin::{DISPATCH_IDENTITY_MISMATCH, VerifiedDispatchOrigin};
pub use error::{CapabilityError, Result};
pub use extension_operation::{DynExtensionOperationHandler, ExtensionOperationHandler};
pub use grant::TenantCapabilitySwitch;
pub use recipient::{RecipientResolveRequest, RecipientResolveResult};
