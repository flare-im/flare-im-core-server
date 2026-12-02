pub mod aggregate;
pub mod ports;

pub use aggregate::{
    ConnectionContext, ConnectionDomainServiceConfig, ConnectionInfo, ConnectionQualityMetrics,
    DomainPushResult, EventUplinkOutcome, QualityLevel,
};

// --- 网关常量 ---

/// 系统命令类型
pub const SYSTEM_COMMAND_TYPE_CONNECT: i32 = 1;
pub const SYSTEM_COMMAND_TYPE_PING: i32 = 2;

// --- 认证相关（auth_handler 使用）---
/// 用户元数据 key：用户 ID
pub const METADATA_KEY_USER_ID: &str = "user_id";
/// 用户元数据 key：租户 ID
///
/// 直接取 flare-im-transport 的键：flare-im-transport 按这个键读认证结果里的租户，给设备冲突按（租户，用户）分桶，
/// 并原样写进连接元数据；网关从连接元数据构建上下文时读的也是它，两边的租户始终是同一个值。
pub const METADATA_KEY_TENANT_ID: &str = flare_im_transport::server::auth::TENANT_ID_METADATA_KEY;
/// 用户元数据 key：设备 ID
pub const METADATA_KEY_DEVICE_ID: &str = "device_id";
/// CONNECT 设备元数据 key：客户端构建号（十进制整数，版本门禁与构建分布用）
pub const METADATA_KEY_APP_BUILD: &str = "app_build";
/// CONNECT 设备元数据 key：分发渠道（桌面据此区分 Electron 与 Tauri 外壳）
pub const METADATA_KEY_DISTRIBUTION: &str = "distribution";
/// CONNECT 设备元数据 key：建连时的应用状态，小写文本 `active`（前台）、`standby`（后台，本进程
/// 自己提示）或 `deferred`（后台，提示交给推送通道），缺省或其他值按前台处理。直接取 flare-im-transport
/// 的键，与客户端写 CONNECT 用的是同一个。
pub const METADATA_KEY_DEVICE_STATE: &str =
    flare_im_transport::constants::metadata_keys::DEVICE_STATE;
/// 默认租户 ID 的环境变量名
pub const ENV_DEFAULT_TENANT_ID: &str = "FLARE_CORE_ACCESS_GATEWAY_DEFAULT_TENANT_ID";
/// 默认租户 ID（未配置时的回退值）
pub const DEFAULT_TENANT_ID: &str = "0";
/// Token 验证失败时的提示文案
pub const AUTH_FAILURE_MSG_TOKEN_INVALID: &str = "Token 无效或已过期";
/// 租户被停用 / 删除中 / 严格模式下未投影时的拒连错误码（原样下发给客户端）
pub const AUTH_FAILURE_MSG_TENANT_UNAVAILABLE: &str = "TENANT_UNAVAILABLE";
/// 严格模式下读不到租户投影时的暂时性拒连说明：只进服务端日志，客户端收到的是可重试的
/// `SERVICE_UNAVAILABLE`
pub const AUTH_FAILURE_MSG_TENANT_RUNTIME_UNREADABLE: &str =
    "tenant runtime projection unavailable";
/// 认证提供方（如 hook）暂时不可用时的暂时性拒连说明：只进服务端日志，客户端收到的是可重试的
/// `SERVICE_UNAVAILABLE`
pub const AUTH_FAILURE_MSG_AUTH_PROVIDER_UNAVAILABLE: &str = "auth provider unavailable";

/// Router `RouteMessage` / `RouteEvent` / `RouteAck` / `RouteData` 默认 SVID（与 `router.proto` 约定一致）
pub const DEFAULT_ROUTE_SVID: &str = "svid.im";
