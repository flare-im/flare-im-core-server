//! 聚合与值对象：连接聚合根、登录 / 在线状态记录、设备与连接的值对象。

pub mod connection;
pub mod connection_record;
pub mod login;
pub mod online_status;
pub mod user_presence;

mod conflict_strategy;
mod connection_id;
mod connection_quality;
mod device_id;
mod device_priority;
mod device_state;
mod token_version;
mod user_id;

pub use conflict_strategy::DeviceConflictStrategy;
pub use connection::{Connection, ConnectionCreateParams};
pub use connection_id::ConnectionId;
pub use connection_quality::{ConnectionQuality, NetworkType, QualityLevel};
pub use connection_record::{ConnectionQualityRecord, ConnectionRecord};
pub use device_id::DeviceId;
pub use device_priority::DevicePriority;
pub use device_state::{DeviceAppState, DeviceAttention, DeviceStateUpdate};
pub use login::{LoginAttempt, LoginOutcome};
pub use online_status::OnlineStatusRecord;
pub use token_version::TokenVersion;
pub use user_id::UserId;
pub use user_presence::UserPresence;
