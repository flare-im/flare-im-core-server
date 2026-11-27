//! 统一消息领域模型与 Proto 转换
//!
//! 供 storage writer/reader、orchestrator、hook 等在与 proto 边界处统一使用。

mod convert;
mod model;

pub use convert::{message_from_proto, message_into_proto, message_to_proto};
pub use model::{Attachment, Message, RetentionTransitionError};

/// 保留策略的 `mode` 是否开启了保留：只有明确的 `RETENTION_MODE_NONE` 算关闭，未知值按开启处理。
pub fn retention_mode_enabled(mode: i32) -> bool {
    use flare_proto::common::RetentionMode;
    RetentionMode::try_from(mode).unwrap_or(RetentionMode::Unspecified) != RetentionMode::None
}

mod reaction;
pub use reaction::reaction_states_from_extra;
