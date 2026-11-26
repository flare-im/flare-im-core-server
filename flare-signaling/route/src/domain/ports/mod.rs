//! 领域端口（Port）：各类路由的出站抽象。

pub mod ack_routing_port;
pub mod data_routing_port;
pub mod event_routing_port;
pub mod message_routing_port;

pub use ack_routing_port::AckRoutingPort;
pub use data_routing_port::DataRoutingPort;
pub use event_routing_port::EventRoutingPort;
pub use message_routing_port::{Ctx, MessageRoutingPort};
