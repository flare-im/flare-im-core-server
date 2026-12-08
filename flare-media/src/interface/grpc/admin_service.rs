//! Descriptor-verified Media management transport.
use flare_im_core_protocol_grpc::media::{
    media_admin_service_server::MediaAdminService,
    media_inventory_admin_service_server::MediaInventoryAdminService, *,
};
use flare_im_core_service_kit::{
    audit_effects::{durable::StaffAudit, target::AuditTarget},
    staff_context::{VerifiedStaff, management_app_staff},
};
use flare_im_server_runtime::auth::management::permission::{
    MEDIAS_READ, MEDIAS_WRITE, MESSAGES_READ,
};
use flare_im_server_runtime::error::grpc::IntoGrpc;
use flare_im_server_runtime::gateway::errors::GatewayError;
use prost::Message;
use sha2::{Digest, Sha256};
use tonic::{Request, Response, Status};

use super::{
    MediaGrpcHandler,
    convert::{acl_read_users, stored_file_url, uploaded_parts},
};
use crate::domain::{
    DirectUploadTransportKind as Transport, MediaFileMetadata, MediaPurpose, StaffMediaCommand,
};

#[tonic::async_trait]
impl MediaAdminService for MediaGrpcHandler {
    async fn resolve_message_attachment(
        &self,
        request: Request<AdminMessageAttachmentRequest>,
    ) -> Result<Response<AdminMessageAttachmentUrl>, Status> {
        let staff = management_app_staff(&request, MESSAGES_READ)?;
        let input = request.into_inner();
        let url = self
            .query_handler
            .handle_staff_message_attachment(&staff.ctx, &input.message_id, &input.attachment_id)
            .await
            .into_grpc()?;
        Ok(Response::new(AdminMessageAttachmentUrl {
            file_id: input.attachment_id,
            url: url.url,
            expires_at: url.expires_at.timestamp_millis(),
        }))
    }
}

#[tonic::async_trait]
impl MediaInventoryAdminService for MediaGrpcHandler {
    async fn list_registered_assets(
        &self,
        request: Request<ListRegisteredMediaRequest>,
    ) -> Result<Response<RegisteredMediaPage>, Status> {
        let staff = management_app_staff(&request, MEDIAS_READ)?;
        let input = request.into_inner();
        let page = self
            .query_handler
            .handle_list_objects(
                &staff.ctx,
                &input.bucket,
                &input.prefix,
                &input.cursor,
                input.limit.unwrap_or(50),
            )
            .await
            .into_grpc()?;
        Ok(Response::new(RegisteredMediaPage {
            files: page.files.into_iter().map(registered_object).collect(),
            has_more: Some(page.has_more),
            next_cursor: page.cursor,
        }))
    }

    async fn describe_media_bucket(
        &self,
        request: Request<DescribeBucketRequest>,
    ) -> Result<Response<DescribeMediaBucketView>, Status> {
        let staff = management_app_staff(&request, MEDIAS_READ)?;
        let bucket = self
            .query_handler
            .handle_describe_bucket(&staff.ctx, &request.into_inner().bucket)
            .await
            .into_grpc()?;
        Ok(Response::new(DescribeMediaBucketView {
            bucket: bucket.bucket,
            region: bucket.region,
            storage_class: bucket.storage_class,
            versioning_enabled: Some(bucket.versioning_enabled),
            metadata: bucket.metadata,
        }))
    }

    async fn get_image_upload_policy(
        &self,
        request: Request<AdminImagePolicyRequest>,
    ) -> Result<Response<AdminImagePolicyView>, Status> {
        let staff = management_app_staff(&request, MEDIAS_WRITE)?;
        let purpose = image_purpose(&request.into_inner().purpose)?;
        let policy = self
            .query_handler
            .handle_admin_upload_policy(&staff.ctx, purpose)
            .into_grpc()?;
        Ok(Response::new(AdminImagePolicyView {
            app_id: staff.app_id,
            purpose: purpose.as_str().to_owned(),
            max_bytes: policy.max_bytes,
            max_pixels: policy.max_pixels,
            max_dimension: policy.max_dimension,
            allowed_mime_types: policy.allowed_mime_types,
        }))
    }

    async fn initiate_image_upload(
        &self,
        request: Request<AdminImageUploadRequest>,
    ) -> Result<Response<AdminImageUploadSession>, Status> {
        let staff = management_app_staff(&request, MEDIAS_WRITE)?;
        let command = command(&staff, &request, "medias.upload.initiate")?;
        let input = request.into_inner();
        let purpose = image_purpose(&input.purpose)?;
        let state = self
            .command_handler
            .handle_staff_initiate_upload(
                &staff.ctx,
                purpose,
                &input.file_name,
                &input.mime_type,
                input.file_size,
                &command,
            )
            .await
            .map_err(command_status)?;
        let upload_headers = if state.upload_url.is_some() {
            std::collections::HashMap::from([("Content-Type".into(), input.mime_type)])
        } else {
            Default::default()
        };
        Ok(Response::new(AdminImageUploadSession {
            app_id: staff.app_id,
            upload_id: state.upload_id,
            file_id: state.file_id,
            transport_kind: transport(state.transport_kind),
            part_size: state.part_size,
            total_parts: state.total_parts,
            upload_url: state.upload_url.unwrap_or_default(),
            upload_headers,
            expires_at_unix_seconds: state.expires_at.timestamp(),
        }))
    }

    async fn get_image_upload(
        &self,
        request: Request<AdminUploadId>,
    ) -> Result<Response<AdminUploadStatus>, Status> {
        let staff = management_app_staff(&request, MEDIAS_WRITE)?;
        let state = self
            .query_handler
            .handle_get_direct_upload_status(&staff.ctx, &request.into_inner().upload_id)
            .await
            .into_grpc()?;
        Ok(Response::new(AdminUploadStatus {
            app_id: staff.app_id,
            upload_id: state.upload_id,
            file_id: state.file_id,
            transport_kind: transport(state.transport_kind),
            part_size: state.part_size,
            total_size: state.total_size,
            total_parts: state.total_parts,
            uploaded_parts: state
                .uploaded_parts
                .into_iter()
                .map(|part| UploadedPartInfo {
                    part_number: part.part_number,
                    etag: part.etag,
                    size: part.size,
                    sha256: part.sha256.unwrap_or_default(),
                })
                .collect(),
            expires_at_unix_seconds: state.expires_at.timestamp(),
        }))
    }

    async fn presign_image_parts(
        &self,
        request: Request<AdminPresignPartsRequest>,
    ) -> Result<Response<AdminPresignedParts>, Status> {
        let staff = management_app_staff(&request, MEDIAS_WRITE)?;
        let input = request.into_inner();
        audit_request(&staff, "medias.upload.presign_parts", &input.upload_id)?;
        let parts = self
            .query_handler
            .handle_presign_direct_upload_parts(
                &staff.ctx,
                &input.upload_id,
                &input.part_numbers,
                300,
            )
            .await
            .into_grpc()?;
        Ok(Response::new(AdminPresignedParts {
            parts: parts
                .into_iter()
                .map(|part| AdminPresignedPart {
                    part_number: part.part_number,
                    upload_url: part.upload_url,
                    headers: part.headers,
                })
                .collect(),
        }))
    }

    async fn commit_image_parts(
        &self,
        request: Request<AdminCommitPartsRequest>,
    ) -> Result<Response<AdminCommittedParts>, Status> {
        let staff = management_app_staff(&request, MEDIAS_WRITE)?;
        let command = command(&staff, &request, "medias.upload.commit_parts")?;
        let input = request.into_inner();
        let (committed_parts, uploaded_size) = self
            .command_handler
            .handle_staff_commit_upload(
                &staff.ctx,
                &input.upload_id,
                uploaded_parts(input.parts),
                &command,
            )
            .await
            .map_err(command_status)?;
        Ok(Response::new(AdminCommittedParts {
            committed_parts,
            uploaded_size,
        }))
    }

    async fn complete_image_upload(
        &self,
        request: Request<AdminUploadId>,
    ) -> Result<Response<AdminUploadedImage>, Status> {
        let staff = management_app_staff(&request, MEDIAS_WRITE)?;
        let command = command(&staff, &request, "medias.upload.complete")?;
        let input = request.into_inner();
        let metadata = self
            .command_handler
            .handle_staff_complete_upload(&staff.ctx, &input.upload_id, &command)
            .staff_audit(&staff.ctx, "flare-media")
            .await
            .map_err(command_status)?;
        Ok(Response::new(AdminUploadedImage {
            app_id: staff.app_id,
            file_id: metadata.file_id,
            purpose: metadata.purpose.as_str().to_owned(),
            mime_type: metadata.mime_type,
            size: metadata.file_size,
        }))
    }

    async fn abort_image_upload(
        &self,
        request: Request<AdminUploadId>,
    ) -> Result<Response<MediaCommandCompleted>, Status> {
        let staff = management_app_staff(&request, MEDIAS_WRITE)?;
        let command = command(&staff, &request, "medias.upload.abort")?;
        self.command_handler
            .handle_staff_abort_upload(&staff.ctx, &request.into_inner().upload_id, &command)
            .await
            .map_err(command_status)?;
        Ok(Response::new(MediaCommandCompleted {
            success: Some(true),
        }))
    }

    async fn resolve_managed_file(
        &self,
        request: Request<AdminFileId>,
    ) -> Result<Response<AdminMediaAccess>, Status> {
        let staff = management_app_staff(&request, MEDIAS_READ)?;
        let file_id = request.into_inner().file_id;
        let url = self
            .query_handler
            .handle_get_file_url(&staff.ctx, stored_file_url(&file_id))
            .await
            .into_grpc()?;
        Ok(Response::new(AdminMediaAccess {
            app_id: staff.app_id,
            file_id,
            url: url.url,
            expires_at_unix_seconds: url.expires_at.timestamp(),
        }))
    }

    async fn cleanup_assets(
        &self,
        request: Request<AdminCleanupAssetsRequest>,
    ) -> Result<Response<CleanupOrphanedAssetsResponse>, Status> {
        let staff = management_app_staff(&request, MEDIAS_WRITE)?;
        let command = command(&staff, &request, "medias.cleanup")?;
        let input = request.into_inner();
        if input.dry_run != Some(false) {
            return Err(GatewayError::rpc_status(
                tonic::Code::InvalidArgument,
                "ADMIN_MEDIA_DRY_RUN_UNSUPPORTED",
                "media cleanup requires dry_run=false",
            ));
        }
        let limit = input
            .limit
            .ok_or_else(|| Status::invalid_argument("limit required"))?;
        let cleaned = self
            .command_handler
            .handle_staff_cleanup(&staff.ctx, limit, &command)
            .staff_audit(&staff.ctx, "flare-media")
            .await
            .map_err(command_status)?;
        Ok(Response::new(CleanupOrphanedAssetsResponse {
            scanned: cleaned.len() as u32,
            file_ids: cleaned,
            success: true,
            error_message: String::new(),
        }))
    }

    async fn replace_object_acl(
        &self,
        request: Request<SetObjectAclRequest>,
    ) -> Result<Response<MediaCommandCompleted>, Status> {
        let staff = management_app_staff(&request, MEDIAS_WRITE)?;
        let command = command(&staff, &request, "medias.acl.replace")?;
        let input = request.into_inner();
        let users = acl_read_users(input.entries).into_grpc()?;
        self.command_handler
            .handle_staff_acl(&staff.ctx, &input.file_id, users, &command)
            .staff_audit(&staff.ctx, "flare-media")
            .await
            .map_err(command_status)?;
        Ok(Response::new(MediaCommandCompleted {
            success: Some(true),
        }))
    }
}

fn audit_request<'a>(
    staff: &'a VerifiedStaff,
    operation: &'static str,
    target: &str,
) -> Result<&'a str, Status> {
    let reason = staff
        .reason
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| Status::permission_denied("audit reason required"))?;
    tracing::info!(target: "admin_audit", route = operation, access = "write",
        actor_id = %staff.actor_id, app_id = %staff.app_id, request_id = %staff.request_id,
        target = %AuditTarget::id(target).as_str(), audit_reason = reason,
        "media command accepted");
    Ok(reason)
}

fn command<T: Message>(
    staff: &VerifiedStaff,
    request: &Request<T>,
    operation: &'static str,
) -> Result<StaffMediaCommand, Status> {
    let key = request
        .metadata()
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.is_empty() && value.len() <= 128)
        .ok_or_else(|| Status::invalid_argument("idempotency key required"))?;
    let reason = audit_request(staff, operation, &staff.app_id)?;
    let mut hash = Sha256::new();
    hash.update((reason.len() as u64).to_be_bytes());
    hash.update(reason);
    hash.update(request.get_ref().encode_to_vec());
    Ok(StaffMediaCommand {
        key: key.to_owned(),
        actor: staff.actor_id.clone(),
        scope: staff.app_id.clone(),
        operation,
        fingerprint: hash.finalize().into(),
    })
}

fn transport(transport: Transport) -> String {
    match transport {
        Transport::SinglePut => "single_put",
        Transport::MultipartPut => "multipart_put",
    }
    .to_owned()
}

fn image_purpose(value: &str) -> Result<MediaPurpose, Status> {
    match value {
        "avatar" => Ok(MediaPurpose::Avatar),
        "image" => Ok(MediaPurpose::Image),
        _ => Err(Status::invalid_argument("purpose must be avatar or image")),
    }
}

fn registered_object(file: MediaFileMetadata) -> RegisteredMediaObject {
    let object_key = file.storage_path().unwrap_or_default().to_owned();
    RegisteredMediaObject {
        file_id: file.file_id,
        file_name: file.file_name,
        mime_type: file.mime_type,
        size: file.file_size,
        object_key,
        created_at_unix_seconds: file.uploaded_at.timestamp(),
        status: file.status.as_str().to_owned(),
        reference_count: file.reference_count.to_string(),
        sha256: file.sha256.unwrap_or_default(),
    }
}

pub(crate) fn authenticated_inventory_service(
    handler: MediaGrpcHandler,
    verifier: flare_im_server_runtime::SignedContextVerifier,
) -> flare_im_server_runtime::error::Result<
    flare_im_server_runtime::gateway::context::RpcContextService<
        media_inventory_admin_service_server::MediaInventoryAdminServiceServer<MediaGrpcHandler>,
    >,
> {
    use tower::Layer;
    let context = flare_im_core_service_kit::staff_context::management_rpc_layer(
        "flare.media.v1.MediaInventoryAdminService",
        flare_im_core_service_kit::staff_context::management_rpc_verifier(
            verifier.key_set().clone(),
        ),
    )?;
    Ok(context.layer(
        media_inventory_admin_service_server::MediaInventoryAdminServiceServer::new(handler),
    ))
}

fn command_status(error: flare_im_server_runtime::error::FlareError) -> Status {
    if error.code() == Some(flare_im_server_runtime::error::ErrorCode::HttpConflict) {
        return GatewayError::rpc_status(
            tonic::Code::AlreadyExists,
            "IDEMPOTENCY_CONFLICT",
            "idempotency key already used with another media command",
        );
    }
    Err::<(), _>(error).into_grpc().unwrap_err()
}
