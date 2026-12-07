//! 保留状态与旧焚毁列的互转、内容与扩展字段的列编码。

use super::*;

pub(super) fn legacy_retention_state(
    legacy_status: i32,
    first_read_at: Option<i64>,
    burn_at: Option<i64>,
    burned_at: Option<i64>,
) -> Option<MessageRetentionState> {
    let lifecycle = match legacy_status {
        LEGACY_BURN_STATUS_BURN_PENDING => MessageRetentionLifecycle::Scheduled,
        LEGACY_BURN_STATUS_BURNED => MessageRetentionLifecycle::Expired,
        LEGACY_BURN_STATUS_HARD_DELETED => MessageRetentionLifecycle::Purged,
        _ => return None,
    };
    let content_visibility = match lifecycle {
        MessageRetentionLifecycle::Purged => ContentVisibility::Purged,
        MessageRetentionLifecycle::Expired => ContentVisibility::Redacted,
        _ => ContentVisibility::Available,
    };
    Some(MessageRetentionState {
        lifecycle: lifecycle as i32,
        content_visibility: content_visibility as i32,
        first_triggered_at: first_read_at,
        expire_at: burn_at,
        expired_at: burned_at,
        purged_at: if lifecycle == MessageRetentionLifecycle::Purged {
            burned_at
        } else {
            None
        },
        triggered_by_user_id: None,
    })
}

pub(super) fn retention_mode(policy: &MessageRetentionPolicy) -> RetentionMode {
    RetentionMode::try_from(policy.mode).unwrap_or(RetentionMode::Unspecified)
}

pub(super) fn retention_lifecycle(state: &MessageRetentionState) -> MessageRetentionLifecycle {
    MessageRetentionLifecycle::try_from(state.lifecycle)
        .unwrap_or(MessageRetentionLifecycle::Unspecified)
}

pub(super) fn retention_enabled(
    policy: Option<&MessageRetentionPolicy>,
    state: Option<&MessageRetentionState>,
) -> bool {
    let policy_enabled = policy
        .map(|policy| {
            !matches!(
                retention_mode(policy),
                RetentionMode::Unspecified | RetentionMode::None
            )
        })
        .unwrap_or(false);
    policy_enabled || state.is_some()
}

pub(super) fn legacy_burn_status(state: Option<&MessageRetentionState>) -> i32 {
    match state.map(retention_lifecycle) {
        Some(MessageRetentionLifecycle::Scheduled) => LEGACY_BURN_STATUS_BURN_PENDING,
        Some(MessageRetentionLifecycle::Expired) => LEGACY_BURN_STATUS_BURNED,
        Some(MessageRetentionLifecycle::Purged) => LEGACY_BURN_STATUS_HARD_DELETED,
        Some(MessageRetentionLifecycle::Active) => LEGACY_BURN_STATUS_READ,
        _ => LEGACY_BURN_STATUS_INIT,
    }
}

pub(super) fn legacy_retention_columns(
    message: &Message,
) -> (
    bool,
    Option<i64>,
    i32,
    Option<i64>,
    Option<i64>,
    Option<i64>,
) {
    let policy = message.retention_policy.as_ref();
    let state = message.retention_state.as_ref();
    let first_triggered_at = state.and_then(|state| state.first_triggered_at);
    let expire_at = state
        .and_then(|state| state.expire_at)
        .or_else(|| policy.and_then(|policy| policy.expire_at));
    let expired_at = state.and_then(|state| state.expired_at.or(state.purged_at));
    let expire_after_seconds = policy
        .and_then(|policy| policy.expire_after_seconds)
        .filter(|seconds| *seconds > 0);

    (
        retention_enabled(policy, state),
        expire_after_seconds,
        legacy_burn_status(state),
        first_triggered_at,
        expire_at,
        expired_at,
    )
}

pub(super) fn message_content_bytes(content: Option<&MessageContent>) -> Option<Vec<u8>> {
    content.map(|content| content.encode_to_vec())
}

pub(super) fn offline_push_info_to_json(
    opt: Option<&flare_im_core_protocol_grpc_types::common::OfflinePushInfo>,
) -> serde_json::Value {
    let o = match opt {
        Some(o) => o,
        None => return serde_json::json!({}),
    };
    serde_json::json!({
        "title": o.title,
        "body": o.body,
        "sound": o.sound,
        "badge": o.badge,
        "payload": o.payload,
    })
}

pub(super) fn extensions_to_json(
    map: &std::collections::HashMap<String, Vec<u8>>,
) -> serde_json::Value {
    use serde_json::Value as J;
    let o: serde_json::Map<String, J> = map
        .iter()
        .map(|(k, v)| {
            (
                k.clone(),
                J::String(base64::engine::general_purpose::STANDARD.encode(v)),
            )
        })
        .collect();
    J::Object(o)
}
