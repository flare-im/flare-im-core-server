//! 设备冲突策略值对象

/// 同一用户再登录一台设备时怎么处理已在线的设备。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DeviceConflictStrategy {
    /// 互斥：同一用户只留一台设备。
    Exclusive,
    /// 平台互斥：同一平台只留一台设备。
    PlatformExclusive,
    /// 共存：多台设备同时在线。
    Coexist,
}
