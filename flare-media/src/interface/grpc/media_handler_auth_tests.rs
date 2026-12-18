//! Media gRPC caller authentication over a real loopback server: the production
//! server composition, the Core client wrapper, and in-memory Media ports.
use super::*;
use crate::application::handlers::command::media_service::MediaService;
use crate::application::handlers::command::media_service::isolation_tests::{
    Files, Metadata, Sessions,
};
use crate::domain::write_repo::MediaMetadataStore;
use crate::domain::{
    MEDIA_LIFECYCLE_SCOPE_METADATA_KEY, MESSAGE_MEDIA_LIFECYCLE_SCOPE, MediaAssetStatus,
    MediaDomainConfig, MediaFileMetadata,
};
use ed25519_dalek::SigningKey;
use ed25519_dalek::pkcs8::{EncodePrivateKey, EncodePublicKey};
use flare_im_core_protocol_grpc::media::media_service_client::MediaServiceClient;
use flare_im_core_protocol_grpc::media::{
    AdminCleanupAssetsRequest, GetFileInfoRequest, UploadFileMetadata,
    media_inventory_admin_service_client::MediaInventoryAdminServiceClient,
};
use flare_im_core_service_kit::clients::{MediaCaller, MediaServiceClientWrapper};
use flare_im_server_runtime::context::Context;
use flare_im_server_runtime::{
    SignedActorType, SignedContextIdentity, SignedContextSigner, set_signed_context_token,
};
use std::collections::HashMap;
use tonic::Code;
use tonic::transport::Channel;

#[path = "admin_upload_tests.rs"]
mod admin_upload_tests;
#[path = "image_variant_tests.rs"]
mod image_variant_tests;

fn keys(seed: u8) -> (SignedContextSigner, SignedContextVerifier) {
    let key = SigningKey::from_bytes(&[seed; 32]);
    let private = key.to_pkcs8_pem(Default::default()).unwrap();
    let public = key
        .verifying_key()
        .to_public_key_pem(Default::default())
        .unwrap();
    (SignedContextSigner::from_private_key(&private).unwrap(), {
        let mut keys = flare_im_server_runtime::KeySet::single(&public).unwrap();
        keys.insert(flare_im_server_runtime::auth::kid::ADMIN_GATEWAY, &public)
            .unwrap();
        SignedContextVerifier::from_key_set(keys)
    })
}

struct Harness {
    channel: Channel,
    signer: SignedContextSigner,
    metadata: Arc<Metadata>,
    chunks: std::path::PathBuf,
}

impl Drop for Harness {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.chunks);
    }
}

async fn serve() -> Harness {
    serve_with(None, Vec::new()).await
}

async fn serve_with(
    objects: Option<crate::domain::ports::ObjectRepositoryRef>,
    validators: Vec<String>,
) -> Harness {
    serve_with_resolvers(objects, validators, Vec::new()).await
}

async fn serve_with_resolvers(
    objects: Option<crate::domain::ports::ObjectRepositoryRef>,
    validators: Vec<String>,
    resolvers: Vec<String>,
) -> Harness {
    serve_with_ports(objects, validators, resolvers, |service| service).await
}

async fn serve_with_ports(
    objects: Option<crate::domain::ports::ObjectRepositoryRef>,
    validators: Vec<String>,
    resolvers: Vec<String>,
    configure: impl FnOnce(MediaService) -> MediaService,
) -> Harness {
    let (signer, verifier) = keys(71);
    let metadata = Arc::new(Metadata::default());
    let chunks = std::env::temp_dir().join(format!("flare-media-auth-{}", uuid::Uuid::new_v4()));
    let mut config = MediaDomainConfig::new(3600, None, 60, chunks.clone(), 3600, 8 * 1024 * 1024);
    config.application_media_validators = validators;
    config.user_image_resolvers = resolvers;
    let service = Arc::new(configure(MediaService::new(
        objects,
        Some(metadata.clone()),
        None,
        None,
        Some(Arc::new(Sessions::default())),
        Some(Arc::new(Files::default())),
        config,
    )));
    let handler = MediaGrpcHandler::new(
        Arc::new(MediaCommandHandler::new(
            service.clone(),
            Arc::new(crate::infrastructure::adapters::media_processor_ffmpeg::MediaProcessor),
        )),
        Arc::new(MediaQueryHandler::new(service)),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let inventory =
        crate::interface::grpc::authenticated_inventory_service(handler.clone(), verifier.clone())
            .unwrap();
    let user_routes = tower::Layer::layer(
        &flare_im_core_service_kit::staff_context::management_rpc_layer(
            "flare.media.v1.MediaUserService",
            verifier.clone(),
        )
        .unwrap(),
        flare_im_core_protocol_grpc::media::media_user_service_server::MediaUserServiceServer::new(
            handler.clone(),
        ),
    );
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(user_routes)
            .add_service(inventory)
            .add_service(authenticated_media_service(handler, verifier))
            .serve_with_incoming(tonic::transport::server::TcpIncoming::from(listener)),
    );
    Harness {
        channel: Channel::from_shared(format!("http://{address}"))
            .unwrap()
            .connect_lazy(),
        signer,
        metadata,
        chunks,
    }
}

fn ctx() -> Ctx {
    Arc::new(Context::with_request_id("auth-test"))
}

fn token(signer: &SignedContextSigner, actor: SignedActorType, app: &str, id: &str) -> String {
    signer
        .sign(&SignedContextIdentity::new(actor, id, app, "auth-test"))
        .unwrap()
}

/// Raw request: optional signed token plus caller-chosen legacy identity metadata.
fn raw<T>(payload: T, signed: Option<&str>, legacy_app: &str, legacy_user: &str) -> Request<T> {
    let mut request = Request::new(payload);
    let metadata = request.metadata_mut();
    metadata.insert("x-app-id", legacy_app.parse().unwrap());
    metadata.insert("x-user-id", legacy_user.parse().unwrap());
    if let Some(token) = signed {
        set_signed_context_token(&mut request, token).unwrap();
    }
    request
}

async fn upload(h: &Harness, app: &str, user: &str) -> String {
    let caller = MediaCaller::user(ctx(), h.signer.clone(), app, user);
    let mut client = MediaServiceClientWrapper::from_channel(h.channel.clone(), None);
    client
        .upload_file(
            &caller,
            vec![
                UploadFileRequest {
                    request: Some(upload_file_request::Request::Metadata(UploadFileMetadata {
                        file_name: "a.txt".to_string(),
                        mime_type: "text/plain".to_string(),
                        file_size: 5,
                        ..Default::default()
                    })),
                },
                UploadFileRequest {
                    request: Some(upload_file_request::Request::ChunkData(b"bytes".to_vec())),
                },
            ],
        )
        .await
        .unwrap()
        .file_id
}

/// A private file owned by `owner` in `app-a`, written straight to the store.
async fn seed_private_file(h: &Harness) -> String {
    let file = MediaFileMetadata {
        owner_id: Some("owner".to_string()),
        file_id: "private-file".to_string(),
        file_name: "a.txt".to_string(),
        mime_type: "text/plain".to_string(),
        file_size: 5,
        storage_path: Some("app-a/private-file".to_string()),
        ..Default::default()
    };
    h.metadata
        .save_metadata(&Context::root().with_app_id("app-a"), &file)
        .await
        .unwrap();
    file.file_id
}

async fn file_info_code(h: &Harness, request: Request<GetFileInfoRequest>) -> Code {
    match MediaServiceClient::new(h.channel.clone())
        .get_file_info(request)
        .await
    {
        Ok(_) => Code::Ok,
        Err(status) => status.code(),
    }
}

#[tokio::test]
async fn unsigned_or_foreign_signed_callers_are_unauthenticated_despite_legacy_metadata() {
    let h = serve().await;
    let file_id = seed_private_file(&h).await;
    let get = || GetFileInfoRequest {
        file_id: file_id.clone(),
    };
    // Legacy metadata alone used to establish the app and owner.
    assert_eq!(
        file_info_code(&h, raw(get(), None, "app-a", "owner")).await,
        Code::Unauthenticated
    );
    let (rogue, _) = keys(72);
    let forged = token(&rogue, SignedActorType::User, "app-a", "owner");
    assert_eq!(
        file_info_code(&h, raw(get(), Some(&forged), "app-a", "owner")).await,
        Code::Unauthenticated
    );
    assert_eq!(
        file_info_code(&h, raw(get(), Some("not-a-token"), "app-a", "owner")).await,
        Code::Unauthenticated
    );
    let genuine = token(&h.signer, SignedActorType::User, "app-a", "owner");
    assert_eq!(
        file_info_code(&h, raw(get(), Some(&genuine), "app-a", "owner")).await,
        Code::Ok
    );
}

#[tokio::test]
async fn signed_users_read_application_media_but_cannot_cross_apps_via_metadata() {
    let h = serve().await;
    let file_id = seed_private_file(&h).await;
    let get = || GetFileInfoRequest {
        file_id: file_id.clone(),
    };
    let other_app = token(&h.signer, SignedActorType::User, "app-b", "owner");
    let code = file_info_code(&h, raw(get(), Some(&other_app), "app-a", "owner")).await;
    assert!(
        !matches!(code, Code::Ok | Code::Unauthenticated),
        "{code:?}"
    );
    let other_user = token(&h.signer, SignedActorType::User, "app-a", "intruder");
    let code = file_info_code(&h, raw(get(), Some(&other_user), "app-a", "owner")).await;
    assert_eq!(code, Code::Ok);
}

/// 签名层给 AppAdmin 填了 `user_id = actor_id`（员工 id）。员工 id 与 IM 用户 id 同号时，
/// 修复前员工能以属主身份读、删用户的私有文件。服务与系统主体同样不算属主。
#[tokio::test]
async fn employee_service_or_system_ids_never_act_as_the_im_owner() {
    let h = serve().await;
    let file_id = seed_private_file(&h).await;
    for actor in [
        SignedActorType::Staff,
        SignedActorType::AppAdmin,
        SignedActorType::Service,
        SignedActorType::System,
    ] {
        let impostor = if actor == SignedActorType::Staff {
            h.signer
                .clone()
                .with_kid(flare_im_server_runtime::auth::kid::ADMIN_GATEWAY)
                .unwrap()
                .sign(
                    &SignedContextIdentity::new(actor, "owner", "app-a", "staff-owner-test")
                        .with_staff_grant(None, Some("core:medias:read".into()), 1),
                )
                .unwrap()
        } else {
            token(&h.signer, actor, "app-a", "owner")
        };
        let get = GetFileInfoRequest {
            file_id: file_id.clone(),
        };
        assert_eq!(
            file_info_code(&h, raw(get, Some(&impostor), "app-a", "owner")).await,
            Code::PermissionDenied,
            "{actor:?}"
        );
        let delete = raw(
            DeleteFileRequest {
                file_id: file_id.clone(),
                ..Default::default()
            },
            Some(&impostor),
            "app-a",
            "owner",
        );
        let code = MediaServiceClient::new(h.channel.clone())
            .delete_file(delete)
            .await
            .map(|_| Code::Ok)
            .unwrap_or_else(|status| status.code());
        assert_eq!(code, Code::PermissionDenied, "{actor:?}");
    }
    let owner = token(&h.signer, SignedActorType::User, "app-a", "owner");
    assert_eq!(
        file_info_code(
            &h,
            raw(
                GetFileInfoRequest { file_id },
                Some(&owner),
                "app-a",
                "owner"
            )
        )
        .await,
        Code::Ok
    );
}

#[tokio::test]
async fn core_client_wrapper_uploads_and_reads_back_as_the_signed_owner() {
    let h = serve().await;
    let file_id = upload(&h, "app-a", "owner").await;
    let owner = token(&h.signer, SignedActorType::User, "app-a", "owner");
    assert_eq!(
        file_info_code(
            &h,
            raw(
                GetFileInfoRequest { file_id },
                Some(&owner),
                "app-b",
                "someone"
            )
        )
        .await,
        Code::Ok
    );
}

#[tokio::test]
async fn orphan_cleanup_requires_exact_signed_staff_permission_and_stays_in_its_app() {
    let h = serve().await;
    let orphan = MediaFileMetadata {
        file_id: "orphan".to_string(),
        reference_count: 0,
        status: MediaAssetStatus::Pending,
        grace_expires_at: Some(chrono::Utc::now() - chrono::Duration::seconds(10)),
        storage_path: Some("app-a/orphan".to_string()),
        metadata: HashMap::from([(
            MEDIA_LIFECYCLE_SCOPE_METADATA_KEY.to_string(),
            MESSAGE_MEDIA_LIFECYCLE_SCOPE.to_string(),
        )]),
        ..Default::default()
    };
    let app_a = Context::root().with_app_id("app-a");
    h.metadata.save_metadata(&app_a, &orphan).await.unwrap();
    let cleanup = |signed: Option<String>, legacy_app: &str| {
        let request = management_request(
            AdminCleanupAssetsRequest {
                limit: Some(10),
                dry_run: Some(false),
            },
            signed.as_deref(),
            legacy_app,
            "admin",
        );
        let channel = h.channel.clone();
        async move {
            MediaInventoryAdminServiceClient::new(channel)
                .cleanup_assets(request)
                .await
                .map(|response| response.into_inner().file_ids)
                .map_err(|status| status.code())
        }
    };
    // Unsigned "any app" cleanup — the original SEC-05 gap.
    assert_eq!(cleanup(None, "app-a").await, Err(Code::Unauthenticated));
    // A validly signed end user is not an administrator.
    let user = token(&h.signer, SignedActorType::User, "app-a", "owner");
    assert_eq!(
        cleanup(Some(user), "app-a").await,
        Err(Code::PermissionDenied)
    );
    // An administrator of app B cannot reach app A through metadata.
    let admin_b = staff_token(&h.signer, "app-b", "core:medias:write");
    assert_eq!(cleanup(Some(admin_b), "app-a").await, Ok(vec![]));
    assert!(
        h.metadata
            .load_metadata(&app_a, "orphan")
            .await
            .unwrap()
            .is_some()
    );
    for legacy in [SignedActorType::AppAdmin, SignedActorType::System] {
        assert_eq!(
            cleanup(Some(token(&h.signer, legacy, "app-a", "admin")), "app-a").await,
            Err(Code::PermissionDenied)
        );
    }
    let read_only = staff_token(&h.signer, "app-a", "core:medias:read");
    assert_eq!(
        cleanup(Some(read_only), "app-a").await,
        Err(Code::PermissionDenied)
    );
    let foreign_kid = token(&h.signer, SignedActorType::Staff, "app-a", "admin");
    assert_eq!(
        cleanup(Some(foreign_kid), "app-a").await,
        Err(Code::Unauthenticated)
    );
    let admin_a = staff_token(&h.signer, "app-a", "core:medias:write");
    assert_eq!(
        cleanup(Some(admin_a), "app-b").await,
        Ok(vec!["orphan".to_string()])
    );
    assert!(
        h.metadata
            .load_metadata(&app_a, "orphan")
            .await
            .unwrap()
            .is_none()
    );
}

fn management_request<T>(body: T, signed: Option<&str>, app: &str, user: &str) -> Request<T> {
    let mut request = raw(body, signed, app, user);
    request.metadata_mut().insert(
        "idempotency-key",
        uuid::Uuid::new_v4().to_string().parse().unwrap(),
    );
    request
}

fn staff_token(signer: &SignedContextSigner, app: &str, permission: &str) -> String {
    signer
        .clone()
        .with_kid(flare_im_server_runtime::auth::kid::ADMIN_GATEWAY)
        .unwrap()
        .sign(
            &SignedContextIdentity::new(SignedActorType::Staff, "admin", app, "staff-test")
                .with_staff_grant(None, Some(permission.into()), 1)
                .with_reason("management test"),
        )
        .unwrap()
}

#[test]
fn handler_without_the_signed_layer_rejects_instead_of_trusting_metadata() {
    let mut request = raw(
        GetFileInfoRequest {
            file_id: "x".to_string(),
        },
        None,
        "app-a",
        "owner",
    );
    assert_eq!(
        verified_ctx(&request).unwrap_err().code(),
        Code::Unauthenticated
    );
    // An unverified Context (e.g. from the legacy ContextLayer) is not an identity either.
    let legacy: Ctx = Arc::new(Context::root().with_app_id("app-a").with_user_id("owner"));
    request.extensions_mut().insert(legacy);
    assert_eq!(
        verified_ctx(&request).unwrap_err().code(),
        Code::Unauthenticated
    );
}

/// 上传的应用只取签名上下文（W12-T）：缺应用、空白或通配的应用回 `PERMISSION_DENIED`，不再按
/// 应用 "0" 写进上传元数据；显式的 "0" 照常。签名身份本身要求非空应用，这是入口的第二道防线。
#[test]
fn upload_app_never_defaults_to_app_zero() {
    let no_app: Ctx = Arc::new(Context::with_request_id("req").with_user_id("alice"));
    assert_eq!(
        upload_app(&no_app).unwrap_err().code(),
        Code::PermissionDenied
    );
    for app in ["", "  ", "*"] {
        let ctx: Ctx = Arc::new(Context::with_request_id("req").with_app_id(app));
        assert_eq!(
            upload_app(&ctx).unwrap_err().code(),
            Code::PermissionDenied,
            "{app:?}"
        );
    }
    for app in ["0", "app-a"] {
        let ctx: Ctx = Arc::new(Context::with_request_id("req").with_app_id(app));
        assert_eq!(upload_app(&ctx).unwrap(), app);
    }
}

/// A read naming no message keeps the application policy for now; a read naming one is checked
/// against that message, and this harness has no Storage Reader, so it fails closed.
#[tokio::test]
async fn app_user_file_urls_require_signed_login_and_app_and_check_a_named_message() {
    let h = serve().await;
    let file_id = seed_private_file(&h).await;
    let user = token(&h.signer, SignedActorType::User, "app-a", "reader");
    let request = |conversation_id: &str, message_seq| GetFileUrlRequest {
        file_id: file_id.clone(),
        expires_in: 60,
        conversation_id: conversation_id.into(),
        message_seq,
        ..Default::default()
    };
    let response = MediaServiceClient::new(h.channel.clone())
        .get_file_url(raw(request("", 0), Some(&user), "app-b", "wrong-owner"))
        .await
        .expect("same-application signed user read")
        .into_inner();
    assert!(response.success);
    assert_eq!(
        MediaServiceClient::new(h.channel.clone())
            .get_file_url(raw(
                request("unrelated-chat", 7),
                Some(&user),
                "app-b",
                "wrong-owner"
            ))
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
    let request = || GetFileUrlRequest {
        file_id: file_id.clone(),
        ..Default::default()
    };
    let mut client = MediaServiceClient::new(h.channel.clone());
    assert_eq!(
        client
            .get_file_url(raw(request(), None, "app-a", "owner"))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    let other = token(&h.signer, SignedActorType::User, "app-b", "reader");
    assert_eq!(
        client
            .get_file_url(raw(request(), Some(&other), "app-a", "owner"))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    let staff = staff_token(&h.signer, "app-a", "core:medias:read");
    assert_eq!(
        client
            .get_file_url(raw(request(), Some(&staff), "app-a", "owner"))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    // Existing retention visibility rejection is evaluated before application reads.
    for visibility in [
        flare_im_core_protocol::common::ContentVisibility::Hidden,
        flare_im_core_protocol::common::ContentVisibility::Redacted,
        flare_im_core_protocol::common::ContentVisibility::Purged,
    ] {
        let guarded = GetFileUrlRequest {
            retention_protected: true,
            content_visibility: visibility as i32,
            ..request()
        };
        assert_eq!(
            client
                .get_file_url(raw(guarded, Some(&user), "app-a", "reader"))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
    }
}

#[tokio::test]
async fn attachment_batch_checks_signed_user_audience_and_app() {
    use flare_im_core_protocol_grpc::media::{
        GetFileUrlRequest, ResolveSdkMediaAttachmentsRequest,
        media_user_service_client::MediaUserServiceClient,
        resolve_sdk_media_attachment_result::Outcome,
    };
    let h = serve().await;
    let owned = upload(&h, "app-a", "owner").await;
    let request = || ResolveSdkMediaAttachmentsRequest {
        requests: vec![GetFileUrlRequest {
            file_id: owned.clone(),
            conversation_id: "chat".into(),
            message_seq: 7,
            expires_in: 60,
            ..Default::default()
        }],
    };
    let mut client = MediaUserServiceClient::new(h.channel.clone());
    assert_eq!(
        client
            .resolve_sdk_media_attachments(raw(request(), None, "app-a", "owner"))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    for actor in [SignedActorType::Service, SignedActorType::Staff] {
        let signed = token(&h.signer, actor, "app-a", "owner");
        assert_eq!(
            client
                .resolve_sdk_media_attachments(raw(request(), Some(&signed), "app-a", "owner"))
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
    }
    let signed = token(&h.signer, SignedActorType::User, "app-b", "owner");
    let reply = client
        .resolve_sdk_media_attachments(raw(request(), Some(&signed), "app-a", "owner"))
        .await
        .unwrap()
        .into_inner();
    let Some(Outcome::Error(error)) = &reply.results[0].outcome else {
        panic!("foreign attachment disclosed")
    };
    assert_eq!(error.code, i32::from(Code::NotFound));
    assert!(error.details.is_empty());
    assert_eq!(error.message, "attachment resolution failed");

    let signed = token(&h.signer, SignedActorType::User, "app-a", "owner");
    let reply = client
        .resolve_sdk_media_attachments(raw(request(), Some(&signed), "app-b", "impostor"))
        .await
        .unwrap()
        .into_inner();
    assert!(
        matches!(&reply.results[0].outcome, Some(Outcome::Access(access)) if access.success && !access.url.is_empty())
    );
    for invalid in [vec![], vec![request().requests[0].clone(); 51]] {
        assert_eq!(
            client
                .resolve_sdk_media_attachments(raw(
                    ResolveSdkMediaAttachmentsRequest { requests: invalid },
                    Some(&signed),
                    "app-b",
                    "impostor"
                ))
                .await
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
    }
}
