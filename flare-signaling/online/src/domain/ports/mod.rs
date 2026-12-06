//! 调外部的端口：应用踢线围栏、连接事件发布、设备交接上报、推送绑定吊销、身份吊销投影、在线状态发布与监听。

pub mod app_kick_fence;
pub mod connection_event_publisher;
pub mod device_handoff;
pub mod presence;
pub mod push_binding;
pub mod session_revocation;

pub use app_kick_fence::{AppKickFence, AppKickFenceError, AppKickLease};
pub use connection_event_publisher::{ConnectionEventPublisher, NoopConnectionEventPublisher};
pub use device_handoff::{DeviceHandoffReporter, GatewayLostHandoff};
pub use presence::{
    PresenceChangeEvent, PresencePublisher, PresenceWatcher, SignalPublisher, UserPresenceChange,
};
pub use push_binding::{
    BindingRevocation, BindingRevocationReason, BindingRevocationSink, PushBindingRevoker,
};
pub use session_revocation::{SessionRevocation, SessionRevocationProjection};
