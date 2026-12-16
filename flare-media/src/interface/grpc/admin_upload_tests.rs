//! Real signed gRPC boundary and domain orchestration; object bytes stay in memory.
use super::*;
use crate::domain::ports::MediaObjectRepository;
use crate::domain::{MediaOwnerKind, MediaPurpose, ObjectStat, UploadContext};
use flare_im_core_protocol_grpc::media::{
    AdminFileId, AdminImagePolicyRequest, AdminImageUploadRequest, AdminUploadId,
};
use flare_im_server_runtime::error::{ErrorCode, Result as DomainResult};
use std::sync::{
    Mutex,
    atomic::{AtomicBool, Ordering},
};

#[derive(Default)]
struct Objects {
    bytes: Mutex<HashMap<String, Vec<u8>>>,
    fail_sign: AtomicBool,
    write_gate: Option<Arc<WriteGate>>,
}
#[derive(Default)]
struct WriteGate {
    entered: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}
#[async_trait::async_trait]
impl MediaObjectRepository for Objects {
    async fn put_validated_object(&self, key: &str, _: &str, bytes: &[u8]) -> DomainResult<()> {
        self.bytes
            .lock()
            .unwrap()
            .insert(key.to_owned(), bytes.to_vec());
        if let Some(gate) = &self.write_gate {
            gate.entered.notify_one();
            gate.resume.notified().await;
        }
        Ok(())
    }
    async fn put_object(&self, ctx: &UploadContext<'_>) -> DomainResult<String> {
        let key =
            self.build_object_key_for(ctx.app_id, ctx.file_id, ctx.file_name, &ctx.file_category);
        self.bytes
            .lock()
            .unwrap()
            .insert(key.clone(), ctx.payload.to_vec());
        Ok(key)
    }
    async fn delete_object(&self, key: &str) -> DomainResult<()> {
        self.bytes.lock().unwrap().remove(key);
        Ok(())
    }
    async fn presign_object(&self, key: &str, ttl: i64) -> DomainResult<String> {
        if self.fail_sign.load(Ordering::SeqCst) {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::ServiceUnavailable,
                "signing unavailable"
            ));
        }
        Ok(format!(
            "https://storage.invalid/{key}?signature=signed&ttl={ttl}"
        ))
    }
    async fn presign_put_object(&self, key: &str, _: &str, _: i64, _: i64) -> DomainResult<String> {
        Ok(format!("https://storage.invalid/{key}?signature=put"))
    }
    async fn stat_object(&self, key: &str) -> DomainResult<Option<ObjectStat>> {
        Ok(self.bytes.lock().unwrap().get(key).map(|bytes| ObjectStat {
            size: Some(bytes.len() as i64),
            etag: None,
        }))
    }
    async fn read_object_bounded(&self, key: &str, limit: u64) -> DomainResult<Vec<u8>> {
        let bytes = self.bytes.lock().unwrap().get(key).unwrap().clone();
        if bytes.len() as u64 > limit {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::InvalidParameter,
                "too large"
            ));
        }
        Ok(bytes)
    }
    fn base_url(&self) -> Option<String> {
        Some("https://unsigned.invalid".into())
    }
    fn cdn_base_url(&self) -> Option<String> {
        Some("https://unsigned-cdn.invalid".into())
    }
    fn use_presigned_urls(&self) -> bool {
        false
    }
    fn bucket_name(&self) -> Option<String> {
        Some("images".into())
    }
}

fn image() -> Vec<u8> {
    let mut bytes = std::io::Cursor::new(Vec::new());
    image::DynamicImage::new_rgba8(2, 2)
        .write_to(&mut bytes, image::ImageOutputFormat::Png)
        .unwrap();
    bytes.into_inner()
}
fn staff(h: &Harness, app: &str, actor: &str, permission: &str) -> String {
    h.signer
        .clone()
        .with_kid(flare_im_server_runtime::auth::kid::ADMIN_GATEWAY)
        .unwrap()
        .sign(
            &SignedContextIdentity::new(SignedActorType::Staff, actor, app, "image-upload")
                .with_staff_grant(None, Some(permission.into()), 1)
                .with_reason("image test"),
        )
        .unwrap()
}
fn staging_key(url: &str) -> String {
    url.strip_prefix("https://storage.invalid/")
        .unwrap()
        .split_once('?')
        .unwrap()
        .0
        .to_owned()
}

fn init(bytes: &[u8]) -> AdminImageUploadRequest {
    AdminImageUploadRequest {
        purpose: "avatar".into(),
        file_name: "头像.png".into(),
        mime_type: "image/png".into(),
        file_size: bytes.len() as i64,
    }
}

#[tokio::test]
async fn staff_avatar_upload_seals_bytes_publishes_a_stable_address_and_fences_principals() {
    let objects = Arc::new(Objects::default());
    let h = serve_with(Some(objects.clone()), vec!["validator".into()]).await;
    let mut client = MediaServiceClient::new(h.channel.clone());
    let mut admin = MediaInventoryAdminServiceClient::new(h.channel.clone());
    let write = staff(&h, "app-a", "owner", "core:medias:write");
    let read = staff(&h, "app-a", "another-staff", "core:medias:read");
    let user = token(&h.signer, SignedActorType::User, "app-a", "owner");
    let bytes = image();
    assert_eq!(
        admin
            .initiate_image_upload(management_request(
                init(&bytes),
                Some(&user),
                "app-a",
                "owner"
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        admin
            .initiate_image_upload(management_request(
                init(&bytes),
                Some(&read),
                "app-a",
                "owner"
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    let policy = admin
        .get_image_upload_policy(management_request(
            AdminImagePolicyRequest {
                purpose: "avatar".into(),
            },
            Some(&write),
            "spoofed",
            "spoofed",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(policy.app_id, "app-a");
    assert_eq!(policy.max_bytes, 8 * 1024 * 1024);
    let session = admin
        .initiate_image_upload(management_request(
            init(&bytes),
            Some(&write),
            "spoofed",
            "spoofed",
        ))
        .await
        .unwrap()
        .into_inner();
    let staging_key = staging_key(&session.upload_url);
    assert!(staging_key.starts_with("staging/avatars/"));
    for denied in [
        user.clone(),
        staff(&h, "app-a", "another-staff", "core:medias:write"),
        staff(&h, "app-b", "owner", "core:medias:write"),
    ] {
        assert!(
            admin
                .get_image_upload(management_request(
                    AdminUploadId {
                        upload_id: session.upload_id.clone()
                    },
                    Some(&denied),
                    "app-a",
                    "owner"
                ))
                .await
                .is_err()
        );
    }
    objects
        .bytes
        .lock()
        .unwrap()
        .insert(staging_key.clone(), bytes.clone());
    let completed = admin
        .complete_image_upload(management_request(
            AdminUploadId {
                upload_id: session.upload_id.clone(),
            },
            Some(&write),
            "spoofed",
            "spoofed",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(completed.app_id, "app-a");
    assert_eq!(completed.file_id, session.file_id);
    let metadata = h
        .metadata
        .load_metadata(&Context::root().with_app_id("app-a"), &session.file_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(metadata.owner_kind, MediaOwnerKind::Application);
    assert_eq!(metadata.owner_id.as_deref(), Some("app-a"));
    assert_eq!(metadata.purpose, MediaPurpose::Avatar);
    let final_key = metadata.storage_path.as_ref().unwrap();
    assert_ne!(final_key, &staging_key);
    // Staff-set avatars are published like a user's: public, under `avatars/`, a stable URL.
    assert!(final_key.starts_with("avatars/"));
    assert!(matches!(
        metadata.access_type,
        crate::domain::FileAccessType::Public
    ));
    let stable = format!("https://unsigned.invalid/{final_key}");
    assert_eq!(metadata.url, stable);
    objects
        .bytes
        .lock()
        .unwrap()
        .insert(staging_key, b"changed after completion".to_vec());
    assert_eq!(
        objects.bytes.lock().unwrap().get(final_key).unwrap(),
        &bytes
    );
    let access = client
        .get_file_url(raw(
            GetFileUrlRequest {
                file_id: session.file_id.clone(),
                expires_in: 99999,
                ..Default::default()
            },
            Some(&user),
            "app-a",
            "owner",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(access.url, stable);
    // The console reads the published avatar at the same stable address.
    assert_eq!(
        admin
            .resolve_managed_file(management_request(
                AdminFileId {
                    file_id: session.file_id.clone()
                },
                Some(&read),
                "app-a",
                "owner"
            ))
            .await
            .unwrap()
            .get_ref()
            .url,
        stable
    );
    let foreign = token(&h.signer, SignedActorType::User, "app-b", "owner");
    assert_eq!(
        client
            .get_file_url(raw(
                GetFileUrlRequest {
                    file_id: session.file_id.clone(),
                    ..Default::default()
                },
                Some(&foreign),
                "app-a",
                "owner"
            ))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    // A published avatar needs no signature: its address holds while signing is down.
    objects.fail_sign.store(true, Ordering::SeqCst);
    assert_eq!(
        client
            .get_file_url(raw(
                GetFileUrlRequest {
                    file_id: session.file_id,
                    ..Default::default()
                },
                Some(&user),
                "app-a",
                "owner"
            ))
            .await
            .unwrap()
            .into_inner()
            .url,
        stable
    );
}

#[tokio::test]
async fn invalid_image_never_registers_a_file_and_can_be_aborted() {
    let objects = Arc::new(Objects::default());
    let h = serve_with(Some(objects.clone()), Vec::new()).await;
    let mut admin = MediaInventoryAdminServiceClient::new(h.channel.clone());
    let write = staff(&h, "app-a", "owner", "core:medias:write");
    let bytes = b"not png despite declared content type";
    let session = admin
        .initiate_image_upload(management_request(
            init(bytes),
            Some(&write),
            "app-a",
            "owner",
        ))
        .await
        .unwrap()
        .into_inner();
    let staging_key = staging_key(&session.upload_url);
    objects
        .bytes
        .lock()
        .unwrap()
        .insert(staging_key.clone(), bytes.to_vec());
    assert_eq!(
        admin
            .complete_image_upload(management_request(
                AdminUploadId {
                    upload_id: session.upload_id.clone()
                },
                Some(&write),
                "app-a",
                "owner"
            ))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    assert!(
        h.metadata
            .load_metadata(&Context::root().with_app_id("app-a"), &session.file_id)
            .await
            .unwrap()
            .is_none()
    );
    admin
        .abort_image_upload(management_request(
            AdminUploadId {
                upload_id: session.upload_id,
            },
            Some(&write),
            "app-a",
            "owner",
        ))
        .await
        .unwrap();
    assert!(!objects.bytes.lock().unwrap().contains_key(&staging_key));
}

#[tokio::test]
async fn abort_cannot_delete_a_final_object_while_completion_commits() {
    let gate = Arc::new(WriteGate::default());
    let objects = Arc::new(Objects {
        write_gate: Some(gate.clone()),
        ..Default::default()
    });
    let h = serve_with(Some(objects.clone()), Vec::new()).await;
    let mut admin = MediaInventoryAdminServiceClient::new(h.channel.clone());
    let write = staff(&h, "app-a", "owner", "core:medias:write");
    let bytes = image();
    let session = admin
        .initiate_image_upload(management_request(
            init(&bytes),
            Some(&write),
            "app-a",
            "owner",
        ))
        .await
        .unwrap()
        .into_inner();
    let staging_key = staging_key(&session.upload_url);
    objects
        .bytes
        .lock()
        .unwrap()
        .insert(staging_key.clone(), bytes);
    let mut completing = admin.clone();
    let request = management_request(
        AdminUploadId {
            upload_id: session.upload_id.clone(),
        },
        Some(&write),
        "app-a",
        "owner",
    );
    let completion = tokio::spawn(async move { completing.complete_image_upload(request).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), gate.entered.notified())
        .await
        .unwrap();
    assert_eq!(
        admin
            .abort_image_upload(management_request(
                AdminUploadId {
                    upload_id: session.upload_id
                },
                Some(&write),
                "app-a",
                "owner"
            ))
            .await
            .unwrap_err()
            .code(),
        Code::Unavailable
    );
    gate.resume.notify_one();
    completion.await.unwrap().unwrap();
    let asset = h
        .metadata
        .load_metadata(&Context::root().with_app_id("app-a"), &session.file_id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        objects
            .bytes
            .lock()
            .unwrap()
            .contains_key(asset.storage_path.as_ref().unwrap())
    );
}

#[tokio::test]
async fn application_validator_is_explicit_narrow_and_app_bound() {
    let objects = Arc::new(Objects::default());
    let h = serve_with(Some(objects), vec!["validator".into()]).await;
    let app = Context::root().with_app_id("app-a");
    let mut metadata = MediaFileMetadata {
        file_id: "avatar".into(),
        owner_kind: MediaOwnerKind::Application,
        owner_id: Some("app-a".into()),
        purpose: MediaPurpose::Avatar,
        status: MediaAssetStatus::Active,
        mime_type: "image/png".into(),
        file_size: 10,
        storage_bucket: Some("images".into()),
        storage_path: Some("app-a/avatar".into()),
        ..Default::default()
    };
    h.metadata.save_metadata(&app, &metadata).await.unwrap();
    let mut client = MediaServiceClient::new(h.channel.clone());
    let allowed = token(&h.signer, SignedActorType::Service, "app-a", "validator");
    let request = || flare_im_core_protocol_grpc::media::ValidateApplicationMediaRequest {
        file_id: "avatar".into(),
        purpose: 1,
    };
    assert_eq!(
        client
            .validate_application_media(raw(request(), Some(&allowed), "spoofed", "spoofed"))
            .await
            .unwrap()
            .get_ref()
            .file_id,
        "avatar"
    );
    // An unpublished (private) avatar has no address a profile could keep.
    assert_eq!(
        client
            .resolve_application_avatar_media(raw(
                flare_im_core_protocol_grpc::media::ResolveApplicationAvatarMediaRequest {
                    file_id: "avatar".into(),
                    expires_in: 99999,
                },
                Some(&allowed),
                "spoofed",
                "spoofed",
            ))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    // A published (public) application avatar resolves to its stable, unsigned address.
    let published = MediaFileMetadata {
        access_type: crate::domain::FileAccessType::Public,
        url: "https://unsigned.invalid/avatars/app-a/avatar.png".into(),
        storage_path: Some("avatars/app-a/avatar.png".into()),
        ..metadata.clone()
    };
    h.metadata.save_metadata(&app, &published).await.unwrap();
    let stable = client
        .resolve_application_avatar_media(raw(
            flare_im_core_protocol_grpc::media::ResolveApplicationAvatarMediaRequest {
                file_id: "avatar".into(),
                expires_in: 300,
            },
            Some(&allowed),
            "spoofed",
            "spoofed",
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(stable.url, published.url);
    h.metadata.save_metadata(&app, &metadata).await.unwrap();
    assert_eq!(
        client
            .get_file_info(raw(
                GetFileInfoRequest {
                    file_id: "avatar".into()
                },
                Some(&allowed),
                "app-a",
                "validator"
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    for (app, actor, code) in [
        ("app-a", "unconfigured", Code::PermissionDenied),
        ("app-b", "validator", Code::NotFound),
    ] {
        let denied = token(&h.signer, SignedActorType::Service, app, actor);
        assert_eq!(
            client
                .validate_application_media(raw(request(), Some(&denied), "app-a", "validator"))
                .await
                .unwrap_err()
                .code(),
            code
        );
    }
    metadata.owner_kind = MediaOwnerKind::User;
    metadata.owner_id = Some("validator".into());
    h.metadata.save_metadata(&app, &metadata).await.unwrap();
    assert_eq!(
        client
            .validate_application_media(raw(request(), Some(&allowed), "app-a", "validator"))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    let empty = serve().await;
    let denied = token(
        &empty.signer,
        SignedActorType::Service,
        "app-a",
        "validator",
    );
    assert_eq!(
        MediaServiceClient::new(empty.channel.clone())
            .validate_application_media(raw(request(), Some(&denied), "app-a", "validator"))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
}

#[path = "user_image_tests.rs"]
mod user_image_tests;

#[tokio::test]
async fn user_avatar_publication_seals_validated_bytes_and_returns_a_stable_url() {
    let objects = Arc::new(Objects::default());
    let h = serve_with(Some(objects.clone()), Vec::new()).await;
    let mut client = MediaServiceClient::new(h.channel.clone());
    let owner = token(&h.signer, SignedActorType::User, "app-a", "owner");
    let stranger = token(&h.signer, SignedActorType::User, "app-a", "stranger");
    let bytes = image();
    let request = InitiateDirectUploadRequest {
        metadata: Some(UploadFileMetadata {
            file_name: "avatar.png".into(),
            mime_type: "image/png".into(),
            file_size: bytes.len() as i64,
            namespace: "profile".into(),
            business_tag: "avatar".into(),
            metadata: HashMap::from([("purpose".into(), "avatar".into())]),
            ..Default::default()
        }),
        ..Default::default()
    };
    let session = client
        .initiate_direct_upload(raw(request.clone(), Some(&owner), "spoofed", "spoofed"))
        .await
        .unwrap()
        .into_inner();
    assert!(session.object_key.starts_with("staging/avatars/"));
    objects
        .bytes
        .lock()
        .unwrap()
        .insert(session.object_key.clone(), bytes.clone());
    let complete = client
        .complete_direct_upload(raw(
            CompleteDirectUploadRequest {
                upload_id: session.upload_id.clone(),
            },
            Some(&owner),
            "app-a",
            "owner",
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(complete.url.contains("/avatars/"));
    assert!(!complete.url.contains('?'));
    let metadata = h
        .metadata
        .load_metadata(&Context::root().with_app_id("app-a"), &session.file_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(metadata.owner_kind, MediaOwnerKind::User);
    assert_eq!(metadata.purpose, MediaPurpose::Avatar);
    assert!(matches!(
        metadata.access_type,
        crate::domain::FileAccessType::Public
    ));
    let final_key = metadata.storage_path.as_ref().unwrap();
    assert!(final_key.starts_with("avatars/"));
    assert_eq!(
        objects.bytes.lock().unwrap().get(final_key).unwrap(),
        &bytes
    );
    objects
        .bytes
        .lock()
        .unwrap()
        .insert(session.object_key.clone(), b"changed staging".to_vec());
    assert_eq!(
        objects.bytes.lock().unwrap().get(final_key).unwrap(),
        &bytes
    );
    let mut urls = Vec::new();
    for expiry in [5, 7200] {
        urls.push(
            client
                .get_file_url(raw(
                    GetFileUrlRequest {
                        file_id: session.file_id.clone(),
                        expires_in: expiry,
                        ..Default::default()
                    },
                    Some(&stranger),
                    "app-a",
                    "stranger",
                ))
                .await
                .unwrap()
                .into_inner()
                .url,
        );
    }
    assert_eq!(urls[0], urls[1]);
    assert!(!urls[0].contains("signature"));
    let mut invalid = request;
    invalid.metadata.as_mut().unwrap().namespace = "im.message".into();
    assert_eq!(
        client
            .initiate_direct_upload(raw(invalid, Some(&owner), "app-a", "owner"))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    let fresh = client
        .initiate_direct_upload(raw(
            InitiateDirectUploadRequest {
                metadata: Some(UploadFileMetadata {
                    file_name: "bad.png".into(),
                    mime_type: "image/png".into(),
                    file_size: bytes.len() as i64,
                    namespace: "profile".into(),
                    business_tag: "avatar".into(),
                    metadata: HashMap::from([("purpose".into(), "avatar".into())]),
                    ..Default::default()
                }),
                ..Default::default()
            },
            Some(&owner),
            "app-a",
            "owner",
        ))
        .await
        .unwrap()
        .into_inner();
    objects
        .bytes
        .lock()
        .unwrap()
        .insert(fresh.object_key.clone(), vec![0; bytes.len()]);
    assert!(
        client
            .complete_direct_upload(raw(
                CompleteDirectUploadRequest {
                    upload_id: fresh.upload_id
                },
                Some(&owner),
                "app-a",
                "owner"
            ))
            .await
            .is_err()
    );
    assert!(
        h.metadata
            .load_metadata(&Context::root().with_app_id("app-a"), &fresh.file_id)
            .await
            .unwrap()
            .is_none()
    );
}
