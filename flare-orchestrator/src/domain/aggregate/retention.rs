use flare_im_core_protocol::common::{
    ContentVisibility, Message, MessageRetentionLifecycle as Lifecycle, MessageRetentionState,
    MessageType, RetentionMode, RetentionTrigger,
};
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};

/// First-open content is only a command result. Do not derive Debug or serialize to replay.
pub struct RetentionGrant {
    pub content: Vec<u8>,
    pub state: MessageRetentionState,
    pub server_time_ms: i64,
}

pub struct RetentionWindow {
    expires_at: i64,
    duration_ms: Option<i64>,
}

impl RetentionWindow {
    pub fn for_message(message: &Message) -> Result<Self> {
        let unavailable = || {
            ErrorBuilder::new(
                ErrorCode::PermissionDenied,
                "retained message not available",
            )
            .build_error()
        };
        let policy = message.retention_policy.as_ref().ok_or_else(unavailable)?;
        let state = message.retention_state.as_ref().ok_or_else(unavailable)?;
        let expires_at = state
            .expire_at
            .filter(|deadline| *deadline > 0)
            .ok_or_else(unavailable)?;
        if policy.mode() != RetentionMode::AfterRead
            || policy.trigger() != RetentionTrigger::AfterRead
            || policy.visibility_after_expiration() != ContentVisibility::Purged
            || policy.expire_at != Some(expires_at)
            || message.content.is_some()
        {
            return Err(unavailable());
        }
        let duration_ms = match (message.message_type(), policy.expire_after_seconds) {
            (MessageType::Text, Some(10)) => Some(10_000),
            (MessageType::Image, Some(0)) => None,
            _ => return Err(unavailable()),
        };
        let active = state.lifecycle() == Lifecycle::Active
            && state.content_visibility() == ContentVisibility::Hidden
            && state.first_triggered_at.is_none()
            && state.expired_at.is_none()
            && state.purged_at.is_none();
        Ok(Self {
            expires_at: if active { expires_at } else { 0 },
            duration_ms,
        })
    }

    pub fn active_at(&self, now_ms: i64) -> bool {
        now_ms < self.expires_at
    }

    pub fn grant(self, now_ms: i64, content: Option<Vec<u8>>) -> RetentionGrant {
        if let Some(content) = content.filter(|body| !body.is_empty() && self.active_at(now_ms)) {
            let expire_at = self.duration_ms.map_or(self.expires_at, |duration| {
                self.expires_at.min(now_ms.saturating_add(duration))
            });
            return RetentionGrant {
                content,
                state: MessageRetentionState {
                    lifecycle: Lifecycle::Scheduled.into(),
                    content_visibility: ContentVisibility::Available.into(),
                    first_triggered_at: Some(now_ms),
                    expire_at: Some(expire_at),
                    ..Default::default()
                },
                server_time_ms: now_ms,
            };
        }
        RetentionGrant {
            content: Vec::new(),
            state: Self::expired_state(now_ms),
            server_time_ms: now_ms,
        }
    }

    pub(crate) fn expired_state(now_ms: i64) -> MessageRetentionState {
        MessageRetentionState {
            lifecycle: Lifecycle::Expired.into(),
            content_visibility: ContentVisibility::Purged.into(),
            expired_at: Some(now_ms),
            expire_at: Some(now_ms),
            ..Default::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn retention_deadline_caps_text_and_image_and_drops_late_bytes() {
        let window = |duration_ms| RetentionWindow {
            expires_at: 60_000,
            duration_ms,
        };
        let body = || Some(vec![1]);
        assert_eq!(
            window(None).grant(10_000, body()).state.expire_at,
            Some(60_000)
        );
        assert_eq!(
            window(Some(10_000)).grant(10_000, body()).state.expire_at,
            Some(20_000)
        );
        assert_eq!(
            window(Some(10_000)).grant(59_000, body()).state.expire_at,
            Some(60_000)
        );
        for grant in [
            window(None).grant(60_000, body()),
            window(None).grant(100, None),
        ] {
            assert!(grant.content.is_empty());
            assert_eq!(grant.state.lifecycle(), Lifecycle::Expired);
        }
    }
}
