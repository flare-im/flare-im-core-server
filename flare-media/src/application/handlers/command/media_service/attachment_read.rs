use super::*;
use crate::domain::aggregate::{require_app, require_owner};
use flare_im_core_protocol_grpc_types::common::{Message, MessageStatus, message_content::Content};

impl MediaService {
    /// Presentation under the verified user's application media policy.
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
        self.presign_authorized_metadata(ctx, &metadata, expires_in)
            .await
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
            expires_at: Utc::now() + Duration::seconds(ACCESS_TTL_SECONDS),
        })
    }
}

fn owns_visible_attachment(message: &Message, media: &MediaFileMetadata, message_id: &str) -> bool {
    if message.server_id != message_id
        || message.conversation_id.is_empty()
        || message.conversation_seq == 0
        || media.owner_id.as_deref().filter(|id| !id.is_empty()) != Some(message.sender_id.as_str())
        || !matches!(
            MessageStatus::try_from(message.status),
            Ok(MessageStatus::Sent | MessageStatus::Persisted)
        ) || message.retention_state.as_ref().is_some_and(|state| {
        matches!(
            flare_im_core_protocol_grpc_types::common::MessageRetentionLifecycle::try_from(
                state.lifecycle
            ),
            Ok(
                flare_im_core_protocol_grpc_types::common::MessageRetentionLifecycle::Expired
                    | flare_im_core_protocol_grpc_types::common::MessageRetentionLifecycle::Purged
            )
        ) || matches!(
            flare_im_core_protocol_grpc_types::common::ContentVisibility::try_from(
                state.content_visibility
            ),
            Ok(
                flare_im_core_protocol_grpc_types::common::ContentVisibility::Hidden
                    | flare_im_core_protocol_grpc_types::common::ContentVisibility::Redacted
                    | flare_im_core_protocol_grpc_types::common::ContentVisibility::Purged
            )
        )
    }) {
        return false;
    }
    let id = media.file_id.as_str();
    let image_matches = |image: &flare_im_core_protocol_grpc_types::common::ImageInfo| {
        image.image_id == id || image.uuid == id
    };
    match message
        .content
        .as_ref()
        .and_then(|content| content.content.as_ref())
    {
        Some(Content::File(file)) => file.file_id == id,
        Some(Content::Image(image)) => {
            image.source.as_ref().is_some_and(image_matches)
                || image.thumbnail.as_ref().is_some_and(image_matches)
        }
        Some(Content::ImageGroup(images)) => images.images.iter().any(image_matches),
        Some(Content::Video(video)) => {
            video.video_id == id
                || video
                    .source
                    .as_ref()
                    .is_some_and(|source| source.uuid == id)
                || video.cover.as_ref().is_some_and(image_matches)
        }
        Some(Content::Audio(audio)) => {
            audio.audio_id == id
                || audio
                    .source
                    .as_ref()
                    .is_some_and(|source| source.uuid == id)
        }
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
            content: Some(flare_im_core_protocol_grpc_types::common::MessageContent {
                content: Some(Content::File(
                    flare_im_core_protocol_grpc_types::common::FileContent {
                        file_id: "file-1".into(),
                        ..Default::default()
                    },
                )),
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
        expired.retention_state = Some(
            flare_im_core_protocol_grpc_types::common::MessageRetentionState {
                lifecycle:
                    flare_im_core_protocol_grpc_types::common::MessageRetentionLifecycle::Expired
                        as i32,
                ..Default::default()
            },
        );
        assert!(!owns_visible_attachment(&expired, &media, "message-1"));
    }
}
