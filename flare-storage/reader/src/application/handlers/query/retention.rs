//! Project the signed viewer's receipt without changing the shared history or consuming it.
use super::{Message, MessageStorage, MessageStorageQueryHandler, required_app_id};
use crate::domain::ports::RetentionTarget;
use flare_im_core_protocol::common::{
    ContentVisibility, MessageRetentionLifecycle, MessageRetentionState, RetentionMode,
};
use flare_im_server_runtime::{
    context::Ctx,
    error::{ErrorCode, Result},
    flare_err,
};

pub(super) struct Retained<'a> {
    target: RetentionTarget<'a>,
    state: &'a mut MessageRetentionState,
}

// Message pages and the messages embedded in event pages have the same retention fields.
macro_rules! retention_projection {
    ($name:ident, $message:ty) => {
        pub(super) fn $name(message: &mut $message) -> Option<Retained<'_>> {
            if message.retention_policy.as_ref()?.mode() != RetentionMode::AfterRead {
                return None;
            }
            message.content = None;
            message.offline_push_info = None;
            let state = message.retention_state.get_or_insert_default();
            if state.lifecycle() != MessageRetentionLifecycle::Active
                || state
                    .expire_at
                    .is_none_or(|end| end <= chrono::Utc::now().timestamp_millis())
            {
                expire(state);
                return None;
            }
            state.content_visibility = ContentVisibility::Hidden.into();
            Some(Retained {
                target: RetentionTarget {
                    conversation_id: &message.conversation_id,
                    server_id: &message.server_id,
                    sender_id: &message.sender_id,
                },
                state,
            })
        }
    };
}

retention_projection!(message, Message);
retention_projection!(event_message, flare_im_core_protocol::common::Message);

fn expire(state: &mut MessageRetentionState) {
    if state.lifecycle() != MessageRetentionLifecycle::Purged {
        state.lifecycle = MessageRetentionLifecycle::Expired.into();
    }
    state.content_visibility = ContentVisibility::Purged.into();
}

impl<M: MessageStorage + Send + Sync> MessageStorageQueryHandler<M> {
    pub(super) async fn project_retention<'a>(
        &self,
        ctx: &Ctx,
        viewer: Option<&str>,
        rows: impl Iterator<Item = Retained<'a>>,
    ) -> Result<()> {
        let (targets, states): (Vec<_>, Vec<_>) = rows.map(|row| (row.target, row.state)).unzip();
        let Some(viewer) = viewer.filter(|id| !id.is_empty() && !targets.is_empty()) else {
            return Ok(());
        };
        let unavailable =
            || flare_err!(ErrorCode::ServiceUnavailable, "Retention state unavailable");
        let reader = self.retention.as_ref().ok_or_else(unavailable)?;
        let available = reader
            .available(&required_app_id(ctx)?, viewer, &targets)
            .await?;
        if available.len() != states.len() {
            return Err(unavailable());
        }
        for (state, available) in states.into_iter().zip(available) {
            if !available {
                expire(state);
            }
        }
        Ok(())
    }
}
