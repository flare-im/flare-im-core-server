/// Capability 下游路由（`discovery://flare-capability` 或静态 `http(s)://`）。
///
/// 由 [`crate::gateway::capability_downstream`] 按地址簿组出，只有 admin-gateway 使用。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapabilityDownstreamConfig {
    pub service_url: String,
    /// 无注册中心或发现失败时的静态回退 URI；空 = 不回退。
    pub static_fallback: String,
}
