//! 统一消息领域模型与 Proto 转换
//!
//! 供 storage writer/reader、orchestrator、hook 等在与 proto 边界处统一使用。

mod convert;
mod model;

pub use convert::{message_from_proto, message_into_proto, message_to_proto};
pub use model::{Attachment, Message, RetentionTransitionError};

/// 阅后即焚的保留策略：读后到期，过期后正文改为 `Redacted`。`expire_after_seconds` 与 `expire_at`
/// 至少给一个。
pub fn burn_after_read_policy(
    expire_after_seconds: Option<i64>,
    expire_at: Option<i64>,
) -> flare_im_core_protocol::common::MessageRetentionPolicy {
    use flare_im_core_protocol::common::{ContentVisibility, RetentionMode, RetentionTrigger};
    flare_im_core_protocol::common::MessageRetentionPolicy {
        mode: RetentionMode::AfterRead.into(),
        trigger: RetentionTrigger::AfterRead.into(),
        expire_after_seconds,
        expire_at,
        visibility_after_expiration: ContentVisibility::Redacted.into(),
        attributes: Default::default(),
    }
}

/// 保留策略的 `mode` 是否开启了保留：只有明确的 `RETENTION_MODE_NONE` 算关闭，未知值按开启处理。
pub fn retention_mode_enabled(mode: i32) -> bool {
    use flare_im_core_protocol::common::RetentionMode;
    RetentionMode::try_from(mode).unwrap_or(RetentionMode::Unspecified) != RetentionMode::None
}

mod reaction;
pub use reaction::reaction_states_from_extra;

/// Content is kept apart from replayable messages. Lengths make scoped ids unambiguous
/// even when an app or conversation id contains the separator.
pub fn retention_key(app_id: &str, conversation_id: &str, server_id: &str) -> String {
    format!(
        "flare:retention:{}:{app_id}:{}:{conversation_id}:{server_id}",
        app_id.len(),
        conversation_id.len()
    )
}

#[test]
fn retention_scope_includes_the_app_and_exact_conversation() {
    assert_ne!(
        retention_key("a", "b:c", "id"),
        retention_key("a:b", "c", "id")
    );
    assert_ne!(retention_key("a", "c", "id"), retention_key("b", "c", "id"));
}
