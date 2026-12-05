//! Owner-side management command plans and replay.
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use super::*;
use crate::domain::StaffMediaCommand;
use crate::domain::aggregate::require_app;

#[derive(Serialize, Deserialize)]
pub(super) struct UploadPlan {
    pub upload_id: String,
    pub file_id: String,
    pub expires_at: chrono::DateTime<Utc>,
}

#[derive(Serialize, Deserialize)]
struct CleanupPlan {
    job: String,
    before: chrono::DateTime<Utc>,
    files: Vec<String>,
}

impl MediaService {
    pub(super) fn staff_metadata(&self) -> Result<&MetadataStoreRef> {
        self.metadata_store.as_ref().ok_or_else(|| {
            flare_im_server_runtime::flare_err!(
                ErrorCode::ServiceUnavailable,
                "media command store unavailable"
            )
        })
    }

    async fn staff_plan<T: Serialize + DeserializeOwned>(
        &self,
        command: &StaffMediaCommand,
        plan: T,
    ) -> Result<T> {
        let bytes = serde_json::to_vec(&plan).map_err(invalid_receipt)?;
        let receipt = self
            .staff_metadata()?
            .staff_command_plan(command, bytes)
            .await?;
        serde_json::from_slice(&receipt).map_err(invalid_receipt)
    }

    async fn staff_receipt<T: DeserializeOwned>(
        &self,
        command: &StaffMediaCommand,
    ) -> Result<Option<T>> {
        self.staff_metadata()?
            .staff_command_receipt(command)
            .await?
            .map(|bytes| serde_json::from_slice(&bytes).map_err(invalid_receipt))
            .transpose()
    }

    pub(super) async fn staff_upload_plan(
        &self,
        command: &StaffMediaCommand,
        expires_at: chrono::DateTime<Utc>,
    ) -> Result<UploadPlan> {
        self.staff_plan(
            command,
            UploadPlan {
                upload_id: Uuid::new_v4().to_string(),
                file_id: Uuid::new_v4().to_string(),
                expires_at,
            },
        )
        .await
    }

    pub(super) async fn replay_staff_upload(
        &self,
        ctx: &Context,
        store: &UploadSessionStoreRef,
        plan: &UploadPlan,
        now: chrono::DateTime<Utc>,
    ) -> Result<Option<DirectUploadSessionState>> {
        if let Some(session) = store.get_session(&plan.upload_id).await? {
            Self::authorize_upload_session(ctx, &session)?;
            if session.status != UploadSessionStatus::Pending {
                return Err(Self::session_not_found(&plan.upload_id));
            }
            return Ok(Some(self.direct_state_from_session(&session)));
        }
        if plan.expires_at <= now
            || self
                .staff_metadata()?
                .load_metadata(ctx, &plan.file_id)
                .await?
                .is_some()
        {
            return Err(Self::session_not_found(&plan.upload_id));
        }
        Ok(None)
    }

    pub async fn staff_initiate_upload(
        &self,
        ctx: &Context,
        purpose: MediaPurpose,
        file_name: &str,
        mime_type: &str,
        file_size: i64,
        command: &StaffMediaCommand,
    ) -> Result<DirectUploadSessionState> {
        self.initiate_admin_image(ctx, purpose, file_name, mime_type, file_size, Some(command))
            .await
    }

    pub async fn staff_commit_upload(
        &self,
        ctx: &Context,
        upload_id: &str,
        parts: &[UploadedPartRecord],
        command: &StaffMediaCommand,
    ) -> Result<(Vec<u32>, i64)> {
        // The application-scoped plan catches a key reused with another session. The
        // session CAS records the exact result together with its committed parts.
        let _: String = self.staff_plan(command, upload_id.to_owned()).await?;
        let receipt = StaffMediaCommand {
            operation: "medias.upload.parts_committed",
            ..command.clone()
        };
        if let Some(saved) = self.staff_receipt(&receipt).await? {
            return Ok(saved);
        }
        let state = self
            .merge_direct_upload_parts(ctx, upload_id, parts, Some(command))
            .await?;
        let part_numbers: Vec<_> = state
            .uploaded_parts
            .into_iter()
            .map(|part| part.part_number)
            .collect();
        self.staff_plan(&receipt, (part_numbers, state.uploaded_size))
            .await
    }

    pub async fn staff_complete_upload(
        &self,
        ctx: &Context,
        upload_id: &str,
        command: &StaffMediaCommand,
    ) -> Result<MediaFileMetadata> {
        let _: String = self.staff_plan(command, upload_id.to_owned()).await?;
        let receipt_key = StaffMediaCommand {
            operation: "medias.upload.completed",
            ..command.clone()
        };
        if let Some(saved) = self.staff_receipt(&receipt_key).await? {
            return Ok(saved);
        }
        let metadata = self
            .complete_upload_as(ctx, upload_id, Some(&receipt_key))
            .await?;
        // If another authorized key completed this upload, the fact already exists.
        // Persist the result for this key without rewriting the media or emitting audit again.
        self.staff_plan(&receipt_key, metadata).await
    }

    pub async fn staff_abort_upload(
        &self,
        ctx: &Context,
        upload_id: &str,
        command: &StaffMediaCommand,
    ) -> Result<()> {
        let _: String = self.staff_plan(command, upload_id.to_owned()).await?;
        let receipt = StaffMediaCommand {
            operation: "medias.upload.aborted",
            ..command.clone()
        };
        if self.staff_receipt::<bool>(&receipt).await?.is_some() {
            return Ok(());
        }
        self.abort_direct_upload(ctx, upload_id).await?;
        self.staff_plan(&receipt, true).await?;
        Ok(())
    }

    pub async fn staff_replace_acl(
        &self,
        ctx: &Context,
        file_id: &str,
        users: Vec<String>,
        command: &StaffMediaCommand,
    ) -> Result<()> {
        self.replace_read_grants(ctx, file_id, users, Some(command))
            .await
    }

    pub async fn staff_cleanup(
        &self,
        ctx: &Context,
        limit: u32,
        command: &StaffMediaCommand,
    ) -> Result<Vec<String>> {
        ctx.ensure_not_cancelled().map_err(map_context_error)?;
        let app = require_app(ctx)?;
        let store = self.staff_metadata()?;
        if self.object_repo.is_none() && self.local_store.is_none() {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::ServiceUnavailable,
                "media object storage is not configured"
            ));
        }
        let final_receipt = StaffMediaCommand {
            operation: "medias.cleanup.completed",
            ..command.clone()
        };
        if let Some(files) = self.staff_receipt(&final_receipt).await? {
            return Ok(files);
        }
        let plan = if let Some(plan) = self.staff_receipt::<CleanupPlan>(command).await? {
            plan
        } else {
            let before = Utc::now();
            let limit = if limit == 0 { 100 } else { limit.min(1000) };
            let files = store
                .list_orphaned_assets(ctx, before, limit)
                .await?
                .into_iter()
                .filter(Self::is_message_managed_asset)
                .map(|file| file.file_id)
                .collect();
            self.staff_plan(
                command,
                CleanupPlan {
                    job: Uuid::new_v4().to_string(),
                    before,
                    files,
                },
            )
            .await?
        };
        let mut cleaned = Vec::new();
        for file_id in plan.files {
            if let Some(claim) = store
                .claim_staff_orphan(ctx, &file_id, plan.before, &plan.job)
                .await?
            {
                cleaned.push(self.delete_claimed_orphan(ctx, app, claim).await?);
            } else if store
                .staff_cleanup_completed(app, &plan.job, &file_id)
                .await?
            {
                self.invalidate_orphan(ctx, &file_id).await?;
                cleaned.push(file_id);
            }
        }
        self.staff_plan(&final_receipt, cleaned).await
    }
}

fn invalid_receipt(_: serde_json::Error) -> flare_im_server_runtime::error::FlareError {
    flare_im_server_runtime::error::FlareError::system("invalid media command receipt")
}

pub(super) fn staff_command_conflict() -> flare_im_server_runtime::error::FlareError {
    flare_im_server_runtime::flare_err!(ErrorCode::HttpConflict, "IDEMPOTENCY_CONFLICT")
}
