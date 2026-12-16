//! 领域模型（实体、值对象、配置）

mod client_ack;
pub mod client_build_gate;
mod client_packet;
mod connection;
mod connection_config;
mod connection_filter;
mod connection_info;
mod connection_origin;
mod device_state;
mod event_batch;
mod event_uplink_outcome;
mod message;
mod message_send_outcome;
mod online_session;
mod push_result;
mod quality;

pub use client_ack::{ClientAck, DeliveryAck};
pub use client_packet::{
    ClientPacket, RealtimeControl, RealtimeFrame, RealtimeKind, SettingsChanged, SettingsScope,
    SettingsWritten, SyncForwarded, SyncKind, SyncRequest, TypingAggregate,
};
pub use connection::{Connection, ConnectionQuality, ConnectionState, DomainError};
pub use connection_config::ConnectionDomainServiceConfig;
pub use connection_filter::ConnectionFilter;
pub use connection_info::ConnectionInfo;
/// 连接上下文（ConnectionInfo 的别名，供 Port/Resolver 使用）
pub use connection_info::ConnectionInfo as ConnectionContext;
pub(crate) use connection_origin::AuthenticatedConnectionOrigin;
pub use device_state::{
    AppState, Attention, DeviceLinkState, DeviceStateUpdate, IdleDeadlinePolicy,
};
pub use event_batch::{EventBatch, EventDeliveryMode};
pub use event_uplink_outcome::EventUplinkOutcome;
pub use message::MessageWrapper;
pub use message_send_outcome::MessageSendOutcome;
pub use online_session::{
    DeviceConflict, DeviceStateReport, LoginVerdict, OnlineHeartbeat, OnlineLogin, OnlineLogout,
};
pub use push_result::DomainPushResult;
pub use quality::{ConnectionQualityMetrics, QualityLevel, QualitySample};
