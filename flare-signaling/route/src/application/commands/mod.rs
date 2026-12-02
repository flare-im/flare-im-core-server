//! 应用层数据传输对象（DTO）
//!
//! 用于封装应用层到接口层的数据传输
//!
//! 错误处理：使用 flare_im_server_runtime::error::Result 和 FlareError

/// 消息路由结果（只包含业务数据）
#[derive(Debug, Clone)]
pub struct MessageRouteResult {
    pub response_data: Vec<u8>,
    pub routed_endpoint: String,
    pub metadata: RouteTiming,
}

/// 操作事件路由结果（只包含业务数据，response_data 为 protobuf 编码的响应）
#[derive(Debug, Clone)]
pub struct EventRouteResult {
    pub response_data: Vec<u8>,
    pub routed_endpoint: String,
    pub metadata: RouteTiming,
}

/// 一次路由的耗时与决策；入口层转成 wire 的 `RouteMetadata`。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteTiming {
    pub route_duration_ms: i64,
    pub business_duration_ms: i64,
    pub decision_duration_ms: i64,
    pub svid: String,
    /// 调用方请求里的负载均衡策略值，只原样回显。
    pub load_balance_strategy: i32,
}

/// 工具函数：构建路由元数据
pub fn build_route_metadata(
    route_duration_ms: i64,
    business_duration_ms: i64,
    decision_duration_ms: i64,
    svid: &str,
    load_balance_strategy: i32,
) -> RouteTiming {
    RouteTiming {
        route_duration_ms,
        business_duration_ms,
        decision_duration_ms,
        svid: svid.to_string(),
        load_balance_strategy,
    }
}
