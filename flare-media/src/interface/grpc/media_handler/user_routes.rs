use super::*;

use flare_im_core_contracts::media_response::MediaResponseHeaders;
use flare_im_core_protocol_grpc::flare::gateway::v1::HttpRedirect;
use flare_im_core_protocol_grpc::google::api::HttpBody;
use flare_im_core_protocol_grpc::media::{
    ImageVariantProfile, MessageImageVariantRequest, MissingMessageImageVariant,
    PrepareMessageImageVariantResponse, ReadyMessageImageVariant,
    ResolveMessageImageVariantResponse,
    resolve_message_image_variant_response::Outcome as VariantOutcome,
};
use flare_im_core_protocol_grpc::media::{
    ResolveSdkMediaAttachmentResult, ResolveSdkMediaAttachmentsRequest,
    ResolveSdkMediaAttachmentsResponse, ServeUserFileRequest,
    media_user_service_server::MediaUserService, resolve_sdk_media_attachment_result::Outcome,
};
use prost::Message;

fn variant_reference(
    request: MessageImageVariantRequest,
) -> Result<crate::domain::image_variant::Reference, Status> {
    if request.profile != ImageVariantProfile::ImageVariantClipboard2560V1 as i32 {
        return Err(Status::invalid_argument("media.variant.invalid_profile"));
    }
    Ok(crate::domain::image_variant::Reference {
        file_id: request.file_id,
        conversation_id: request.conversation_id,
        seq: request.message_seq,
    })
}

use crate::application::handlers::query::FileUrlQuery;

#[tonic::async_trait]
impl MediaUserService for MediaGrpcHandler {
    type ServeFileStream =
        Pin<Box<dyn tokio_stream::Stream<Item = Result<HttpBody, Status>> + Send>>;

    async fn serve_file(
        &self,
        request: Request<ServeUserFileRequest>,
    ) -> Result<Response<Self::ServeFileStream>, Status> {
        serve_file(self, request).await
    }

    async fn generate_upload_url(
        &self,
        request: Request<GenerateUploadUrlRequest>,
    ) -> Result<Response<GenerateUploadUrlResponse>, Status> {
        MediaService::generate_upload_url(self, request).await
    }

    async fn initiate_direct_upload(
        &self,
        request: Request<InitiateDirectUploadRequest>,
    ) -> Result<Response<InitiateDirectUploadResponse>, Status> {
        MediaService::initiate_direct_upload(self, request).await
    }

    async fn get_direct_upload_status(
        &self,
        request: Request<GetDirectUploadStatusRequest>,
    ) -> Result<Response<GetDirectUploadStatusResponse>, Status> {
        MediaService::get_direct_upload_status(self, request).await
    }

    async fn presign_direct_upload_parts(
        &self,
        request: Request<PresignDirectUploadPartsRequest>,
    ) -> Result<Response<PresignDirectUploadPartsResponse>, Status> {
        MediaService::presign_direct_upload_parts(self, request).await
    }

    async fn commit_direct_upload_parts(
        &self,
        request: Request<CommitDirectUploadPartsRequest>,
    ) -> Result<Response<CommitDirectUploadPartsResponse>, Status> {
        MediaService::commit_direct_upload_parts(self, request).await
    }

    async fn complete_direct_upload(
        &self,
        request: Request<CompleteDirectUploadRequest>,
    ) -> Result<Response<UploadFileResponse>, Status> {
        MediaService::complete_direct_upload(self, request).await
    }

    async fn abort_direct_upload(
        &self,
        request: Request<AbortDirectUploadRequest>,
    ) -> Result<Response<AbortMultipartUploadResponse>, Status> {
        MediaService::abort_direct_upload(self, request).await
    }

    async fn get_file_url(
        &self,
        request: Request<GetFileUrlRequest>,
    ) -> Result<Response<GetFileUrlResponse>, Status> {
        MediaService::get_file_url(self, request).await
    }

    async fn resolve_message_image_variant(
        &self,
        request: Request<MessageImageVariantRequest>,
    ) -> Result<Response<ResolveMessageImageVariantResponse>, Status> {
        let ctx = verified_ctx(&request)?;
        let reference = variant_reference(request.into_inner())?;
        let outcome = match self
            .query_handler
            .resolve_variant(&ctx, &reference)
            .await
            .into_grpc()?
        {
            None => VariantOutcome::Missing(MissingMessageImageVariant {}),
            Some(ticket) => VariantOutcome::Ready(ReadyMessageImageVariant {
                url: ticket.url,
                expires_at: Some(to_proto_timestamp(ticket.expires_at)),
                content_type: "image/png".into(),
                byte_size: ticket.details.size,
                width: ticket.details.width,
                height: ticket.details.height,
            }),
        };
        let mut response = Response::new(ResolveMessageImageVariantResponse {
            outcome: Some(outcome),
        });
        response.metadata_mut().insert(
            "cache-control",
            tonic::metadata::MetadataValue::from_static("no-store"),
        );
        Ok(response)
    }

    async fn prepare_message_image_variant(
        &self,
        request: Request<MessageImageVariantRequest>,
    ) -> Result<Response<PrepareMessageImageVariantResponse>, Status> {
        let ctx = verified_ctx(&request)?;
        let reference = variant_reference(request.into_inner())?;
        self.command_handler
            .prepare_variant(&ctx, &reference)
            .await
            .into_grpc()?;
        Ok(Response::new(PrepareMessageImageVariantResponse {
            prepared: true,
        }))
    }

    async fn resolve_sdk_media_attachments(
        &self,
        request: Request<ResolveSdkMediaAttachmentsRequest>,
    ) -> Result<Response<ResolveSdkMediaAttachmentsResponse>, Status> {
        let ctx = verified_ctx(&request)?;
        let queries = request
            .into_inner()
            .requests
            .into_iter()
            .map(Into::into)
            .collect();
        let results = self
            .query_handler
            .handle_resolve_sdk_media_attachments(&ctx, queries)
            .await
            .into_grpc()?
            .into_iter()
            .map(|result| ResolveSdkMediaAttachmentResult {
                outcome: Some(match result.into_grpc() {
                    Ok(access) => Outcome::Access(access.into()),
                    Err(status) => {
                        Outcome::Error(flare_im_core_protocol_grpc::google::rpc::Status {
                            code: status.code().into(),
                            message: "attachment resolution failed".into(),
                            details: Vec::new(),
                        })
                    }
                }),
            })
            .collect();
        Ok(Response::new(ResolveSdkMediaAttachmentsResponse {
            results,
        }))
    }

    async fn get_file_info(
        &self,
        request: Request<GetFileInfoRequest>,
    ) -> Result<Response<GetFileInfoResponse>, Status> {
        MediaService::get_file_info(self, request).await
    }

    async fn delete_file(
        &self,
        request: Request<DeleteFileRequest>,
    ) -> Result<Response<DeleteFileResponse>, Status> {
        MediaService::delete_file(self, request).await
    }

    async fn create_reference(
        &self,
        request: Request<CreateReferenceRequest>,
    ) -> Result<Response<CreateReferenceResponse>, Status> {
        MediaService::create_reference(self, request).await
    }

    async fn delete_reference(
        &self,
        request: Request<DeleteReferenceRequest>,
    ) -> Result<Response<DeleteReferenceResponse>, Status> {
        MediaService::delete_reference(self, request).await
    }

    async fn list_references(
        &self,
        request: Request<ListReferencesRequest>,
    ) -> Result<Response<ListReferencesResponse>, Status> {
        MediaService::list_references(self, request).await
    }

    async fn process_image(
        &self,
        request: Request<ProcessImageRequest>,
    ) -> Result<Response<ProcessImageResponse>, Status> {
        MediaService::process_image(self, request).await
    }

    async fn process_video(
        &self,
        request: Request<ProcessVideoRequest>,
    ) -> Result<Response<ProcessVideoResponse>, Status> {
        MediaService::process_video(self, request).await
    }
}

async fn serve_file(
    handler: &MediaGrpcHandler,
    request: Request<ServeUserFileRequest>,
) -> Result<Response<<MediaGrpcHandler as MediaUserService>::ServeFileStream>, Status> {
    let ctx = verified_ctx(&request)?;
    let file = request.into_inner();
    let info = handler
        .query_handler
        .handle_get_file_info(&ctx, &file.file_id)
        .await
        .into_grpc()?;
    let requested = [
        ("Content-Type", file.content_type),
        ("Cache-Control", file.cache_control),
    ]
    .into_iter()
    .filter(|(_, value)| !value.is_empty())
    .map(|(key, value)| (key.to_owned(), value))
    .collect();
    let mut options = MediaResponseHeaders::from_request(&requested).into_grpc()?;
    options.validate_content_type(&info.mime_type).into_grpc()?;
    if file.download {
        options = options.with_download(&info.file_name).into_grpc()?;
    }
    if info.storage_bucket().is_some() {
        let url = handler
            .query_handler
            .handle_get_file_url(
                &ctx,
                FileUrlQuery {
                    file_id: file.file_id,
                    expires_in: 3600,
                    download: file.download,
                    response_headers: requested,
                    content_visibility: Some(
                        flare_im_core_protocol::common::ContentVisibility::Available,
                    ),
                    ..Default::default()
                },
            )
            .await
            .into_grpc()?;
        let redirect = [url.cdn_url, url.url]
            .into_iter()
            .find(|candidate| {
                url::Url::parse(candidate).is_ok_and(|url| {
                    matches!(url.scheme(), "http" | "https") && url.host().is_some()
                })
            })
            .ok_or_else(|| Status::unavailable("media download address unavailable"))?;
        let first = HttpBody {
            extensions: vec![prost_types::Any {
                type_url: "type.googleapis.com/flare.gateway.v1.HttpRedirect".into(),
                value: HttpRedirect {
                    status: 307,
                    location: redirect,
                }
                .encode_to_vec(),
            }],
            ..Default::default()
        };
        return Ok(Response::new(Box::pin(tokio_stream::once(Ok(first)))));
    }

    let content_type = options.content_type.unwrap_or_else(|| {
        if info.mime_type.trim().is_empty() {
            "application/octet-stream".to_owned()
        } else {
            info.mime_type.clone()
        }
    });
    let chunks = handler
        .query_handler
        .handle_download_file(&ctx, &file.file_id)
        .await
        .into_grpc()?;
    let first = HttpBody {
        content_type,
        ..Default::default()
    };
    let stream = tokio_stream::once(Ok(first)).chain(chunks.map(|chunk| {
        chunk.into_grpc().map(|data| HttpBody {
            data,
            ..Default::default()
        })
    }));
    let mut response: Response<<MediaGrpcHandler as MediaUserService>::ServeFileStream> =
        Response::new(Box::pin(stream));
    let cache = options
        .cache_control
        .as_deref()
        .unwrap_or("private, max-age=60");
    response
        .metadata_mut()
        .insert("cache-control", cache.parse().map_err(bad_header)?);
    if let Some(disposition) = options.content_disposition {
        response.metadata_mut().insert(
            "content-disposition",
            disposition.parse().map_err(bad_header)?,
        );
    }
    Ok(response)
}

fn bad_header(_: tonic::metadata::errors::InvalidMetadataValue) -> Status {
    Status::invalid_argument("invalid media response header")
}
