//! Gateway Router 模块
//!
//! 跨地区网关路由组件，根据 gateway_id 路由到对应的 Access Gateway。
//! 支持单地区/多地区自适应部署。

mod config;
pub mod connection_builds;
pub mod lease;
pub mod router;

pub use config::{
    GatewayAuthSettings, GatewayGrpcConfig, GatewayGrpcSettings, GatewayScope, GatewaySettings,
    RateLimitConfig, ServerConfig, TracingConfig, capability_downstream, is_weak_token_secret,
    validate_max_body_size,
};
pub use router::{GatewayRouter, GatewayRouterConfig, GatewayRouterTrait};
