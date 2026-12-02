//! 调外部的端口：连接事件发布、设备交接上报、推送绑定吊销、在线状态发布与监听。

pub mod connection_event_publisher;
pub mod device_handoff;
pub mod presence;
pub mod push_binding;

pub use connection_event_publisher::{ConnectionEventPublisher, NoopConnectionEventPublisher};
pub use device_handoff::{DeviceHandoffReporter, GatewayLostHandoff};
pub use presence::{
    PresenceChangeEvent, PresencePublisher, PresenceWatcher, SignalPublisher, UserPresenceChange,
};
pub use push_binding::{
    BindingRevocation, BindingRevocationReason, BindingRevocationSink, PushBindingRevoker,
};
