use flare_im_core_protocol::common::{
    ContentVisibility, ConversationType, Message, MessageRetentionLifecycle, MessageRetentionState,
    MessageSource, MessageType, RetentionMode, RetentionTrigger, message_content::Content,
};
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, FlareError, Result};

const MAX_AGE_MS: i64 = 86_400_000;
const MAX_INLINE_BYTES: usize = 512 * 1024;

fn invalid() -> FlareError {
    ErrorBuilder::new(
        ErrorCode::InvalidParameter,
        "invalid message retention policy or content",
    )
    .build_error()
}

/// A send-only body. This is neither a Message field nor part of a WAL replay record.
pub struct RetainedPayload {
    pub idempotency_key: String,
    pub body: Vec<u8>,
    pub recipients: Vec<String>,
    pub expires_at_ms: i64,
}

impl RetainedPayload {
    pub fn validate(message: &Message) -> Result<()> {
        let content = message.content.as_ref().and_then(|c| c.content.as_ref());
        if message.retention_state.is_some() {
            return Err(invalid());
        }
        let Some(policy) = &message.retention_policy else {
            if matches!(content, Some(Content::Image(image)) if !image.inline_content.is_empty()) {
                return Err(invalid());
            }
            return Ok(());
        };
        if policy.mode() != RetentionMode::AfterRead
            || policy.trigger() != RetentionTrigger::AfterRead
            || policy.visibility_after_expiration() != ContentVisibility::Purged
            || policy.expire_at.is_some()
            || !policy.attributes.is_empty()
            || message.client_msg_id.trim().is_empty()
            || message.source() != MessageSource::User
            || !matches!(
                message.conversation_type(),
                ConversationType::Single | ConversationType::Group
            )
            || message.thread_id.is_some()
        {
            return Err(invalid());
        }
        match (message.message_type(), policy.expire_after_seconds, content) {
            (MessageType::Text, Some(10), Some(Content::Text(text)))
                if !text.text.trim().is_empty()
                    && text.text.len() <= 8192
                    && text.mentions.is_empty() =>
            {
                Ok(())
            }
            (MessageType::Image, Some(0), Some(Content::Image(image)))
                if image.source.is_none()
                    && image.thumbnail.is_none()
                    && image.description.is_empty()
                    && image.duration_ms.is_none()
                    && image.inline_content.len() <= MAX_INLINE_BYTES
                    && (image.inline_content.starts_with(b"\xff\xd8\xff")
                        || image.inline_content.starts_with(b"\x89PNG\r\n\x1a\n")) =>
            {
                Ok(())
            }
            _ => Err(invalid()),
        }
    }

    /// Only the send-time membership snapshot can spend the grant. Untrusted routing hints
    /// and the sender's own sessions never become recipients.
    pub fn take(
        message: &mut Message,
        mut members: Vec<String>,
        idempotency_key: &str,
    ) -> Result<Self> {
        Self::validate(message)?;
        if !members.contains(&message.sender_id) {
            return Err(ErrorBuilder::new(
                ErrorCode::PermissionDenied,
                "no current message membership",
            )
            .build_error());
        }
        members.retain(|user| !user.trim().is_empty() && user != &message.sender_id);
        members.sort_unstable();
        members.dedup();
        if members.is_empty()
            || (message.conversation_type() == ConversationType::Single
                && members.as_slice() != std::slice::from_ref(&message.channel_id))
        {
            return Err(invalid());
        }
        let body = match message.content.take().and_then(|c| c.content) {
            Some(Content::Text(text)) => text.text.into_bytes(),
            Some(Content::Image(image)) => image.inline_content,
            _ => return Err(invalid()),
        };
        let expires_at_ms = message
            .created_at
            .checked_add(MAX_AGE_MS)
            .ok_or_else(invalid)?;
        let policy = message.retention_policy.as_mut().ok_or_else(invalid)?;
        policy.expire_at = Some(expires_at_ms);
        message.retention_state = Some(MessageRetentionState {
            lifecycle: MessageRetentionLifecycle::Active.into(),
            content_visibility: ContentVisibility::Hidden.into(),
            expire_at: Some(expires_at_ms),
            ..Default::default()
        });
        message.offline_push_info = None;
        message.attributes.retain(|key, _| key == "app_id");
        message.extensions.clear();
        Ok(Self {
            idempotency_key: idempotency_key.into(),
            body,
            recipients: members,
            expires_at_ms,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flare_im_core_protocol::common::{ImageContent, MessageContent, TextContent};

    fn message(kind: MessageType) -> Message {
        let is_text = kind == MessageType::Text;
        let mut policy = flare_im_core_contracts::message::burn_after_read_policy(
            Some(if is_text { 10 } else { 0 }),
            None,
        );
        policy.visibility_after_expiration = ContentVisibility::Purged.into();
        let content = if is_text {
            Content::Text(TextContent {
                text: "secret".into(),
                ..Default::default()
            })
        } else {
            Content::Image(ImageContent {
                inline_content: b"\xff\xd8\xffimage".to_vec(),
                ..Default::default()
            })
        };
        Message {
            client_msg_id: "client".into(),
            source: MessageSource::User.into(),
            message_type: kind.into(),
            content: Some(MessageContent {
                content: Some(content),
            }),
            conversation_type: ConversationType::Group.into(),
            sender_id: "a".into(),
            channel_id: "b".into(),
            offline_push_info: Some(Default::default()),
            attributes: [("preview".into(), "secret".into())].into(),
            extensions: [("copy".into(), b"secret".to_vec())].into(),
            created_at: 5000,
            retention_policy: Some(policy),
            ..Default::default()
        }
    }

    #[test]
    fn retention_body_never_reaches_history_push_or_replay() {
        for kind in [MessageType::Text, MessageType::Image] {
            let mut msg = message(kind);
            let pending = RetainedPayload::take(
                &mut msg,
                vec!["a".into(), "b".into(), "c".into(), "b".into()],
                "idem",
            )
            .unwrap();
            assert_eq!(pending.recipients, ["b", "c"]);
            assert_eq!(pending.expires_at_ms, 86_405_000);
            let expected: &[u8] = if kind == MessageType::Text {
                b"secret"
            } else {
                b"\xff\xd8\xffimage"
            };
            assert_eq!(pending.body, expected);
            assert!(msg.content.is_none() && msg.offline_push_info.is_none());
            assert!(msg.attributes.is_empty() && msg.extensions.is_empty());
            assert_eq!(msg.message_type(), kind);
            assert_eq!(
                crate::domain::aggregate::MessageProfile::ensure(&mut msg).message_type(),
                kind
            );
            let state = msg.retention_state.unwrap();
            assert_eq!(state.content_visibility(), ContentVisibility::Hidden);
            assert_eq!(state.expire_at, Some(pending.expires_at_ms));
        }
    }

    #[test]
    fn retention_requires_server_members_and_no_reusable_image_reference() {
        let mut msg = message(MessageType::Image);
        msg.conversation_type = ConversationType::Single.into();
        assert!(RetainedPayload::take(&mut msg, vec!["b".into()], "idem").is_err());
        assert!(RetainedPayload::take(&mut msg, vec!["a".into(), "x".into()], "idem").is_err());
        assert!(
            RetainedPayload::take(&mut msg.clone(), vec!["a".into(), "b".into()], "idem").is_ok()
        );
        msg.retention_policy = None;
        assert!(RetainedPayload::validate(&msg).is_err());
    }

    #[test]
    fn retention_requires_a_retry_identity_and_enforces_payload_limits() {
        let mut msg = message(MessageType::Text);
        msg.client_msg_id.clear();
        assert!(RetainedPayload::validate(&msg).is_err());
        msg.client_msg_id = "client".into();
        msg.content = Some(MessageContent {
            content: Some(Content::Text(TextContent {
                text: "a".repeat(8193),
                ..Default::default()
            })),
        });
        assert!(RetainedPayload::validate(&msg).is_err());
        let mut image = message(MessageType::Image);
        let Some(Content::Image(data)) = image.content.as_mut().and_then(|c| c.content.as_mut())
        else {
            unreachable!()
        };
        data.inline_content.resize(MAX_INLINE_BYTES + 1, 0);
        assert!(RetainedPayload::validate(&image).is_err());
    }

    #[test]
    fn retention_rejects_spoofed_state_and_invalid_inline_bytes() {
        let mut msg = message(MessageType::Image);
        let Some(Content::Image(image)) = msg.content.as_mut().and_then(|c| c.content.as_mut())
        else {
            panic!()
        };
        image.inline_content = b"not an image".to_vec();
        assert!(RetainedPayload::validate(&msg).is_err());
        let mut msg = message(MessageType::Text);
        msg.retention_state = Some(Default::default());
        assert!(RetainedPayload::validate(&msg).is_err());
    }
}
