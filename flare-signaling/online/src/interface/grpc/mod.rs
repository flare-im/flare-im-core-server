//! gRPC：`OnlineService` 协议适配，入参/出参与应用层命令、查询互转。

mod convert;
mod identity_revocation;
mod online_handler;

pub(crate) use identity_revocation::ProjectedRevocation;
pub use online_handler::OnlineHandler;
