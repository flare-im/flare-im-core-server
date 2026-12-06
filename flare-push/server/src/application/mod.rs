//! 应用层（CQRS）：编排见 `handlers`（含防打扰闸门 `notify_gate`、群会话波次 `notify_wave`），
//! 领域规则见 `crate::domain`。

pub mod handlers;

pub use handlers::command::notify_gate::NotifyGate;
pub use handlers::command::notify_wave::NotifyWaves;
pub use handlers::{DeadLetterHandler, PushRouterHandler};
