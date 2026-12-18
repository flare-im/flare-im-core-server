//! Immutable, message-authorized clipboard rendition. No user-controlled object paths.
use crate::domain::{MediaAssetStatus, MediaFileMetadata, MediaOwnerKind, MediaPurpose};
use flare_im_core_protocol::common::{
    ContentVisibility, ImageInfo, Message, MessageRetentionLifecycle, MessageStatus, MessageType,
    RetentionMode, RetentionTrigger, message_content::Content,
};
use flare_im_server_runtime::{
    error::{ErrorCode, FlareError, Result},
    flare_err,
};
use sha2::{Digest, Sha256};

#[cfg(test)]
mod tests;

pub const SOURCE_LIMIT: u64 = 64 << 20;
pub const OUTPUT_LIMIT: u64 = 32 << 20;
pub const EDGE: u32 = 2560;
pub const RECIPE: &str = "clipboard-2560-v1-first-oriented-png";

pub fn unavailable() -> FlareError {
    flare_err!(ErrorCode::ServiceUnavailable, "media.variant.unavailable")
}
pub fn over_limit() -> FlareError {
    flare_err!(ErrorCode::ResourceExhausted, "media.variant.limit")
}
pub fn invalid_image() -> FlareError {
    flare_err!(ErrorCode::InvalidParameter, "media.variant.invalid_image")
}
pub fn denied() -> FlareError {
    flare_err!(ErrorCode::PermissionDenied, "media.variant.denied")
}

pub struct Reference {
    pub file_id: String,
    pub conversation_id: String,
    pub seq: i64,
}

impl Reference {
    pub fn validate(&self) -> Result<()> {
        if [&self.file_id, &self.conversation_id]
            .iter()
            .any(|id| id.is_empty() || id.len() > 128 || id.trim() != id.as_str())
            || !(1..i64::MAX).contains(&self.seq)
        {
            return Err(flare_err!(
                ErrorCode::InvalidParameter,
                "media.variant.invalid_reference"
            ));
        }
        Ok(())
    }

    pub fn allows(&self, file: &MediaFileMetadata, msg: &Message) -> bool {
        if file.file_id != self.file_id
            || file.status != MediaAssetStatus::Active
            || file.owner_kind != MediaOwnerKind::User
            || file.purpose != MediaPurpose::General
            || msg.sender_id.trim().is_empty()
            || file.owner_id.as_deref() != Some(&msg.sender_id)
            || msg.conversation_id != self.conversation_id
            || i64::try_from(msg.conversation_seq) != Ok(self.seq)
            || !matches!(
                MessageStatus::try_from(msg.status),
                Ok(MessageStatus::Sent | MessageStatus::Persisted)
            )
            || msg.retention_policy.as_ref().is_some_and(|p| {
                !matches!(
                    RetentionMode::try_from(p.mode),
                    Ok(RetentionMode::None | RetentionMode::Unspecified)
                ) || !matches!(
                    RetentionTrigger::try_from(p.trigger),
                    Ok(RetentionTrigger::None | RetentionTrigger::Unspecified)
                ) || p.expire_after_seconds.is_some()
                    || p.expire_at.is_some()
                    || !p.attributes.is_empty()
            })
            || msg.retention_state.as_ref().is_some_and(|s| {
                !matches!(
                    MessageRetentionLifecycle::try_from(s.lifecycle),
                    Ok(MessageRetentionLifecycle::None | MessageRetentionLifecycle::Unspecified)
                ) || !matches!(
                    ContentVisibility::try_from(s.content_visibility),
                    Ok(ContentVisibility::Available | ContentVisibility::Unspecified)
                ) || s.expire_at.is_some()
                    || s.expired_at.is_some()
                    || s.purged_at.is_some()
                    || s.first_triggered_at.is_some()
            })
        {
            return false;
        }
        let exact = |i: &ImageInfo| {
            (i.image_id.is_empty() || i.image_id == self.file_id)
                && (i.uuid.is_empty() || i.uuid == self.file_id)
                && !(i.uuid.is_empty() && i.image_id.is_empty())
        };
        let body = msg.content.as_ref().and_then(|c| c.content.as_ref());
        let original = match (msg.message_type(), body) {
            (MessageType::Image, Some(Content::Image(_)))
            | (MessageType::ImageGroup, Some(Content::ImageGroup(_))) => body,
            (MessageType::Quote, Some(Content::Quote(q))) => q
                .current_content
                .as_deref()
                .and_then(|c| c.content.as_ref()),
            _ => None,
        };
        match original {
            Some(Content::Image(image)) => {
                image.inline_content.is_empty() && image.source.as_ref().is_some_and(exact)
            }
            Some(Content::ImageGroup(group)) => group.images.iter().any(exact),
            _ => false,
        }
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Revision {
    Version(String),
    StrongTag(String),
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Source {
    pub path: String,
    pub revision: Revision,
    pub size: u64,
    pub digest: String,
}

impl Source {
    pub fn new(
        app: &str,
        file: &MediaFileMetadata,
        endpoint: &str,
        revision: Revision,
        size: u64,
    ) -> Result<Self> {
        if size > SOURCE_LIMIT {
            return Err(over_limit());
        }
        if size == 0 || u64::try_from(file.file_size) != Ok(size) {
            return Err(unavailable());
        }
        let path = file.storage_path().ok_or_else(unavailable)?;
        let (kind, value) = match &revision {
            Revision::Version(v) => ("version", v),
            Revision::StrongTag(tag) => ("etag", tag),
        };
        let mut hash = Sha256::new();
        for part in [
            RECIPE,
            app,
            &file.file_id,
            endpoint,
            file.storage_bucket().ok_or_else(unavailable)?,
            path,
            kind,
            value,
        ] {
            hash.update((part.len() as u64).to_be_bytes());
            hash.update(part);
        }
        hash.update(size.to_be_bytes());
        Ok(Self {
            path: path.to_owned(),
            revision,
            size,
            digest: hex::encode(hash.finalize()),
        })
    }
}

pub fn check_dimensions(w: u32, h: u32) -> Result<()> {
    let pixels = u64::from(w) * u64::from(h);
    if w.max(h) > 16384 || pixels > 64_000_000 {
        return Err(over_limit());
    }
    if pixels <= 40_000_000 {
        return Err(invalid_image());
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Details {
    pub source_width: u32,
    pub source_height: u32,
    pub width: u32,
    pub height: u32,
    pub size: u64,
}

impl Details {
    pub fn validate(&self) -> Result<()> {
        check_dimensions(self.source_width, self.source_height)?;
        let long = self.source_width.max(self.source_height);
        let short = self.source_width.min(self.source_height);
        if self.width.max(self.height) != EDGE
            || self.width.min(self.height) != (short * EDGE + long / 2) / long
            || !(1..=OUTPUT_LIMIT).contains(&self.size)
        {
            return Err(invalid_image());
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct Rendered {
    pub details: Details,
    pub png: bytes::Bytes,
}
pub struct Ticket {
    pub details: Details,
    pub url: String,
    pub expires_at: chrono::DateTime<chrono::Utc>,
}
