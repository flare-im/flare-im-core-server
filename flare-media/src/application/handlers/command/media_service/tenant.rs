use super::*;
use crate::domain::aggregate::{authenticated_user, require_owner, require_tenant, staff_actor};

impl MediaService {
    pub(super) fn authorize_file_write(ctx: &Context, metadata: &MediaFileMetadata) -> Result<()> {
        require_tenant(ctx)?;
        if metadata.owner_kind != MediaOwnerKind::User
            || metadata.owner_id.as_deref() != Some(require_owner(ctx)?)
        {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::PermissionDenied,
                "media mutation requires the authenticated owner"
            ));
        }
        Ok(())
    }
    pub(super) fn authorize_upload_session(ctx: &Context, session: &UploadSession) -> Result<()> {
        let actor = match session.actor_kind {
            UploadActorKind::User => require_owner(ctx)?.to_owned(),
            UploadActorKind::Staff => staff_actor(
                ctx,
                flare_im_server_runtime::auth::core_admin::permission::MEDIAS_WRITE,
            )?,
        };
        if session.tenant_id.is_empty()
            || session.tenant_id != require_tenant(ctx)?
            || session.actor_id != actor
        {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::MessageNotFound,
                "upload session not found; restart uploads created before tenant isolation"
            ));
        }
        Ok(())
    }

    pub(super) async fn authorize_file_read(
        &self,
        ctx: &Context,
        metadata: &MediaFileMetadata,
    ) -> Result<()> {
        let tenant = require_tenant(ctx)?;
        if metadata.owner_kind == MediaOwnerKind::Application {
            if metadata.owner_id.as_deref() == Some(tenant)
                && metadata.purpose.is_application_image()
                && metadata.status == MediaAssetStatus::Active
                && ((metadata.purpose == MediaPurpose::Avatar && authenticated_user(ctx).is_some())
                    || staff_actor(
                        ctx,
                        flare_im_server_runtime::auth::core_admin::permission::MEDIAS_READ,
                    )
                    .is_ok())
            {
                return Ok(());
            }
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::PermissionDenied,
                "application media read denied"
            ));
        }
        if matches!(metadata.access_type, FileAccessType::Public)
            || metadata
                .owner_id
                .as_deref()
                .is_some_and(|owner| !owner.is_empty() && Some(owner) == authenticated_user(ctx))
        {
            return Ok(());
        }
        if let Some(user) = authenticated_user(ctx)
            && let Some(store) = &self.metadata_store
            && store.has_read_grant(ctx, &metadata.file_id, user).await?
        {
            return Ok(());
        }
        Err(flare_im_server_runtime::flare_err!(
            ErrorCode::PermissionDenied,
            "media access is not authorized"
        ))
    }
}
