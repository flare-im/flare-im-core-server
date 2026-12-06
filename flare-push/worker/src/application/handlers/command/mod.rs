//! 应用层编排：Online 设备解析 + 按网关分组直推 Access Gateway；离线投递、厂商治理与摘要合并。

pub mod application_delivery;
pub mod binding_delivery;
pub mod digest_coalescer;
pub mod offline_push;
mod online_gateway_delivery;
pub mod online_push;
pub mod push_settlement;
pub mod vendor_governance;
pub mod vendor_metrics;
pub mod vendor_trace;

pub use online_gateway_delivery::GatewayPushExecutor;
