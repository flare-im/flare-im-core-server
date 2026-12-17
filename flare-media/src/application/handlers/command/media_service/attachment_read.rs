use super::*;
use crate::domain::aggregate::{require_app, require_owner, signed_url_expiry};
use flare_im_core_protocol::common::{
    ContentVisibility, ImageInfo, Message, MessageContent, MessageRetentionLifecycle,
    MessageStatus, message_content::Content,
};

impl MediaService {
    /// Signs an attachment named through the message that carries it: the file's own read rule
    /// (uploader, public, read grant) admits the caller, or the Storage Reader returns that
    /// message to this user, live and with the file in its content.
    pub async fn create_message_presigned_url(
        &self,
        ctx: &Context,
        file_id: &str,
        expires_in: i64,
        conversation_id: &str,
        message_seq: i64,
    ) -> Result<PresignedUrl> {
        require_owner(ctx)?;
        if conversation_id.is_empty()
            || conversation_id.len() > 128
            || conversation_id.trim() != conversation_id
            || !(1..i64::MAX).contains(&message_seq)
        {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::InvalidParameter,
                "invalid message attachment reference"
            ));
        }
        let metadata = self.load_scoped_metadata(ctx, file_id).await?;
        match self.authorize_file_read(ctx, &metadata).await {
            Ok(()) => {}
            // Private user images sign only for their owner or through their resolver.
            Err(denied)
                if denied.code() == Some(ErrorCode::PermissionDenied)
                    && !metadata.is_user_image() =>
            {
                self.authorize_carrying_message(ctx, &metadata, conversation_id, message_seq)
                    .await?
            }
            Err(err) => return Err(err),
        }
        self.presign_authorized_metadata(ctx, &metadata, expires_in)
            .await
    }

    async fn authorize_carrying_message(
        &self,
        ctx: &Context,
        metadata: &MediaFileMetadata,
        conversation_id: &str,
        message_seq: i64,
    ) -> Result<()> {
        let reader = self.message_reader.as_ref().ok_or_else(|| {
            flare_im_server_runtime::flare_err!(
                ErrorCode::ServiceUnavailable,
                "message attachment reader unavailable"
            )
        })?;
        let message = reader
            .read_visible_message(ctx, conversation_id, message_seq)
            .await?;
        let carried = message.as_ref().is_some_and(|message| {
            message.conversation_id == conversation_id
                && i64::try_from(message.conversation_seq) == Ok(message_seq)
                && is_live(message)
                && carries_file(message.content.as_ref(), &metadata.file_id)
        });
        if carried {
            Ok(())
        } else {
            Err(flare_im_server_runtime::flare_err!(
                ErrorCode::PermissionDenied,
                "message attachment is not readable"
            ))
        }
    }

    pub async fn resolve_staff_message_attachment(
        &self,
        ctx: &Context,
        message_id: &str,
        file_id: &str,
    ) -> Result<PresignedUrl> {
        const ACCESS_TTL_SECONDS: i64 = 60;
        flare_im_server_runtime::require_staff_permission(ctx, "core:messages:read").map_err(
            |_| {
                flare_im_server_runtime::flare_err!(
                    ErrorCode::PermissionDenied,
                    "message inspection permission required"
                )
            },
        )?;
        if [message_id, file_id]
            .into_iter()
            .any(|id| id.is_empty() || id.len() > 128 || id != id.trim())
        {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::InvalidParameter,
                "invalid message attachment reference"
            ));
        }
        let metadata = self.load_scoped_metadata(ctx, file_id).await?;
        let reader = self.message_reader.as_ref().ok_or_else(|| {
            flare_im_server_runtime::flare_err!(
                ErrorCode::ServiceUnavailable,
                "message attachment reader unavailable"
            )
        })?;
        let message = reader.read_staff_message(ctx, message_id).await?;
        if !message
            .as_ref()
            .is_some_and(|message| owns_visible_attachment(message, &metadata, message_id))
        {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::PermissionDenied,
                "message attachment is not readable"
            ));
        }
        // Never fall back to an unsigned direct/CDN URL on this new recipient
        // path. Short object capabilities are renewed from authoritative reads.
        let repository = self
            .object_repo
            .as_ref()
            .filter(|repository| {
                metadata.storage_bucket().is_some() && repository.use_presigned_urls()
            })
            .ok_or_else(|| {
                flare_im_server_runtime::flare_err!(
                    ErrorCode::ServiceUnavailable,
                    "signed attachment storage unavailable"
                )
            })?;
        let now = Utc::now();
        let url = repository
            .presign_object(
                metadata.storage_path().unwrap_or(file_id),
                ACCESS_TTL_SECONDS,
            )
            .await?;
        if !url.starts_with("https://") || !is_absolute_http_url(&url) {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::ServiceUnavailable,
                "signed attachment URL unavailable"
            ));
        }
        self.usage
            .media_egress(require_app(ctx)?, usage_bytes(metadata.file_size));
        Ok(PresignedUrl {
            url,
            cdn_url: String::new(),
            expires_at: signed_url_expiry(now, ACCESS_TTL_SECONDS),
        })
    }
}

/// Staff keep the stricter rule: the uploader must also be the message's sender.
fn owns_visible_attachment(message: &Message, media: &MediaFileMetadata, message_id: &str) -> bool {
    !media.is_user_image()
        && message.server_id == message_id
        && !message.conversation_id.is_empty()
        && message.conversation_seq != 0
        && media.owner_id.as_deref().filter(|id| !id.is_empty()) == Some(message.sender_id.as_str())
        && is_live(message)
        && carries_file(message.content.as_ref(), &media.file_id)
}

/// Sent or persisted, within retention and not hidden, redacted or purged.
fn is_live(message: &Message) -> bool {
    matches!(
        MessageStatus::try_from(message.status),
        Ok(MessageStatus::Sent | MessageStatus::Persisted)
    ) && !message.retention_state.as_ref().is_some_and(|state| {
        matches!(
            MessageRetentionLifecycle::try_from(state.lifecycle),
            Ok(MessageRetentionLifecycle::Expired | MessageRetentionLifecycle::Purged)
        ) || matches!(
            ContentVisibility::try_from(state.content_visibility),
            Ok(ContentVisibility::Hidden | ContentVisibility::Redacted | ContentVisibility::Purged)
        )
    })
}

/// Whether typed media in `content` names file `id`, looking inside forwarded items, both sides
/// of a quote and a thread's root. Rich text has no media node; app cards and custom payloads
/// are opaque to Core, so files inside them sign only for their uploader.
fn carries_file(content: Option<&MessageContent>, id: &str) -> bool {
    let image = |image: &ImageInfo| image.image_id == id || image.uuid == id;
    !id.is_empty()
        && match content.and_then(|content| content.content.as_ref()) {
            Some(Content::File(file)) => file.file_id == id,
            Some(Content::Image(picture)) => {
                picture.source.as_ref().is_some_and(image)
                    || picture.thumbnail.as_ref().is_some_and(image)
            }
            Some(Content::ImageGroup(group)) => group.referenced_images().any(image),
            Some(Content::Video(video)) => {
                video.video_id == id
                    || video
                        .source
                        .as_ref()
                        .is_some_and(|source| source.uuid == id)
                    || video.cover.as_ref().is_some_and(image)
            }
            Some(Content::Audio(audio)) => {
                audio.audio_id == id
                    || audio
                        .source
                        .as_ref()
                        .is_some_and(|source| source.uuid == id)
            }
            Some(Content::Forward(forward)) => forward
                .items
                .iter()
                .any(|item| carries_file(item.content.as_ref(), id)),
            Some(Content::Quote(quote)) => {
                carries_file(quote.quoted_content.as_deref(), id)
                    || carries_file(quote.current_content.as_deref(), id)
            }
            Some(Content::Thread(thread)) => carries_file(thread.root_content.as_deref(), id),
            _ => false,
        }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::MediaFileMetadata;
    fn fixture() -> (Message, MediaFileMetadata) {
        let media = MediaFileMetadata {
            file_id: "file-1".into(),
            owner_id: Some("alice".into()),
            ..Default::default()
        };
        let message = Message {
            server_id: "message-1".into(),
            conversation_id: "chat-1".into(),
            conversation_seq: 7,
            sender_id: "alice".into(),
            status: MessageStatus::Sent as i32,
            content: Some(flare_im_core_protocol::common::MessageContent {
                content: Some(Content::File(flare_im_core_protocol::common::FileContent {
                    file_id: "file-1".into(),
                    ..Default::default()
                })),
            }),
            ..Default::default()
        };
        (message, media)
    }
    #[test]
    fn only_owner_sent_exact_typed_attachment_is_authority() {
        let (message, media) = fixture();
        assert!(owns_visible_attachment(&message, &media, "message-1"));
        assert!(!owns_visible_attachment(
            &message,
            &media,
            "different-message"
        ));
        let mut forged = message.clone();
        forged.sender_id = "bob".into();
        assert!(!owns_visible_attachment(&forged, &media, "message-1"));
        forged.sender_id = "alice".into();
        forged.status = MessageStatus::Recalled as i32;
        assert!(!owns_visible_attachment(&forged, &media, "message-1"));
        forged.status = MessageStatus::Sent as i32;
        forged.content = None;
        assert!(!owns_visible_attachment(&forged, &media, "message-1"));
        let mut other = media.clone();
        other.file_id = "another-file".into();
        assert!(!owns_visible_attachment(&message, &other, "message-1"));
        let mut expired = message.clone();
        expired.retention_state = Some(flare_im_core_protocol::common::MessageRetentionState {
            lifecycle: flare_im_core_protocol::common::MessageRetentionLifecycle::Expired as i32,
            ..Default::default()
        });
        assert!(!owns_visible_attachment(&expired, &media, "message-1"));
    }

    #[test]
    fn typed_media_carries_the_file_at_any_depth_and_opaque_content_never_does() {
        use flare_im_core_protocol::common as c;
        let wrap = |content: Content| MessageContent {
            content: Some(content),
        };
        let image = |id: &str| c::ImageInfo {
            image_id: id.into(),
            ..Default::default()
        };
        let carrying = [
            wrap(Content::Image(c::ImageContent {
                thumbnail: Some(image("f")),
                ..Default::default()
            })),
            wrap(Content::ImageGroup(c::ImageGroupContent {
                images: vec![image("other"), image("f")],
                ..Default::default()
            })),
            wrap(Content::Video(c::VideoContent {
                cover: Some(image("f")),
                ..Default::default()
            })),
            wrap(Content::Audio(c::AudioContent {
                audio_id: "f".into(),
                ..Default::default()
            })),
            wrap(Content::Quote(Box::new(c::QuoteContent {
                quoted_content: Some(Box::new(wrap(Content::Image(c::ImageContent {
                    source: Some(image("f")),
                    ..Default::default()
                })))),
                ..Default::default()
            }))),
            wrap(Content::Thread(Box::new(c::ThreadContent {
                root_content: Some(Box::new(wrap(Content::File(c::FileContent {
                    file_id: "f".into(),
                    ..Default::default()
                })))),
                ..Default::default()
            }))),
            wrap(Content::Forward(c::ForwardContent {
                items: vec![c::ForwardItem {
                    content: Some(wrap(Content::Forward(c::ForwardContent {
                        items: vec![c::ForwardItem {
                            content: Some(wrap(Content::Audio(c::AudioContent {
                                audio_id: "f".into(),
                                ..Default::default()
                            }))),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }))),
                    ..Default::default()
                }],
                ..Default::default()
            })),
        ];
        for content in &carrying {
            assert!(carries_file(Some(content), "f"), "{content:?}");
            assert!(!carries_file(Some(content), "g"), "{content:?}");
        }
        let opaque = [
            wrap(Content::RichText(c::RichTextContent {
                doc_json: r#"{"fileId":"f"}"#.into(),
                ..Default::default()
            })),
            wrap(Content::AppCard(c::AppCardContent {
                payload: b"f".to_vec(),
                ..Default::default()
            })),
            wrap(Content::Custom(c::CustomContent {
                payload: b"f".to_vec(),
                ..Default::default()
            })),
        ];
        for content in &opaque {
            assert!(!carries_file(Some(content), "f"), "{content:?}");
        }
        // An image without an id never matches an empty file id.
        assert!(!carries_file(Some(&carrying[1]), ""));
    }
}
