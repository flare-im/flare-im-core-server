//! gRPC 接口层：`MediaService` 适配，请求/响应与 application 命令、查询互转。

mod admin_service;
pub(crate) use admin_service::authenticated_inventory_service;
mod convert;
mod file_info_mapping;
mod media_handler;
#[cfg(test)]
mod media_source_audit_pg_tests;
#[cfg(test)]
mod upload_rejection_tests;

pub use media_handler::{MediaGrpcHandler, authenticated_media_service};
