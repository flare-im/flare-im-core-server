use super::*;

async fn assert_generic_reads_denied(h: &Harness, file: &str) {
    let mut client = MediaServiceClient::new(h.channel.clone());
    let viewer = token(&h.signer, SignedActorType::User, "app-a", "reader");
    for (conversation_id, message_seq) in [("", 0), ("unrelated", 1)] {
        let request = GetFileUrlRequest {
            file_id: file.into(),
            conversation_id: conversation_id.into(),
            message_seq,
            download: true,
            ..Default::default()
        };
        let error = client
            .get_file_url(raw(request, Some(&viewer), "app-a", "owner"))
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::PermissionDenied);
    }
    let info = GetFileInfoRequest {
        file_id: file.into(),
    };
    assert_eq!(
        file_info_code(h, raw(info, Some(&viewer), "app-a", "owner")).await,
        Code::PermissionDenied
    );
    let read = DownloadFileRequest {
        file_id: file.into(),
    };
    assert_eq!(
        client
            .download_file(raw(read, Some(&viewer), "app-a", "owner"))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
}

async fn upload_private_image(h: &Harness, objects: &Objects) -> String {
    let mut client = MediaServiceClient::new(h.channel.clone());
    let owner = token(&h.signer, SignedActorType::User, "app-a", "owner");
    let bytes = image();
    let request = InitiateDirectUploadRequest {
        metadata: Some(UploadFileMetadata {
            file_name: "private.png".into(),
            mime_type: "image/png".into(),
            file_size: i64::try_from(bytes.len()).unwrap(),
            namespace: "profile".into(),
            business_tag: "image".into(),
            metadata: HashMap::from([("purpose".into(), "image".into())]),
            ..Default::default()
        }),
        ..Default::default()
    };
    let session = client
        .initiate_direct_upload(raw(request, Some(&owner), "unsafe", "other"))
        .await
        .unwrap()
        .into_inner();
    assert!(
        session.object_key.starts_with("staging/")
            && !session.object_key.starts_with("staging/avatars/")
    );
    objects
        .bytes
        .lock()
        .unwrap()
        .insert(session.object_key.clone(), bytes.clone());
    client
        .complete_direct_upload(raw(
            CompleteDirectUploadRequest {
                upload_id: session.upload_id,
            },
            Some(&owner),
            "app-a",
            "owner",
        ))
        .await
        .unwrap();
    let metadata = h
        .metadata
        .load_metadata(&Context::root().with_app_id("app-a"), &session.file_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(metadata.purpose, MediaPurpose::Image);
    assert!(matches!(
        metadata.access_type,
        crate::domain::FileAccessType::Private
    ));
    assert_eq!(metadata.status, MediaAssetStatus::Active);
    assert_eq!(
        objects
            .bytes
            .lock()
            .unwrap()
            .get(metadata.storage_path().unwrap())
            .unwrap(),
        &bytes
    );
    session.file_id
}

#[tokio::test]
async fn private_user_image_requires_the_signed_resolver_app_and_owner() {
    use flare_im_core_protocol_grpc::media::ResolveUserImageRequest;
    let objects = Arc::new(Objects::default());
    let h = serve_with_resolvers(
        Some(objects.clone()),
        vec!["validator".into()],
        vec!["resolver".into()],
    )
    .await;
    let file_id = upload_private_image(&h, &objects).await;
    let mut client = MediaServiceClient::new(h.channel.clone());
    let req = |user: &str, validate_only| ResolveUserImageRequest {
        file_id: file_id.clone(),
        user_id: user.into(),
        validate_only,
    };
    let allowed = token(&h.signer, SignedActorType::Service, "app-a", "resolver");
    let validate = client
        .resolve_user_image(raw(req("owner", true), Some(&allowed), "app-b", "other"))
        .await
        .unwrap()
        .into_inner();
    assert!(validate.success && validate.url.is_empty());
    let signed = client
        .resolve_user_image(raw(req("owner", false), Some(&allowed), "app-b", "other"))
        .await
        .unwrap()
        .into_inner();
    assert!(signed.url.contains("ttl=60") && signed.cdn_url.is_empty());
    assert_generic_reads_denied(&h, &file_id).await;
    for (kind, app, actor, owner_id, code) in [
        (
            SignedActorType::User,
            "app-a",
            "resolver",
            "owner",
            Code::PermissionDenied,
        ),
        (
            SignedActorType::Staff,
            "app-a",
            "resolver",
            "owner",
            Code::PermissionDenied,
        ),
        (
            SignedActorType::Service,
            "app-a",
            "validator",
            "owner",
            Code::PermissionDenied,
        ),
        (
            SignedActorType::Service,
            "app-b",
            "resolver",
            "owner",
            Code::NotFound,
        ),
        (
            SignedActorType::Service,
            "app-a",
            "resolver",
            "other",
            Code::NotFound,
        ),
    ] {
        let denied = token(&h.signer, kind, app, actor);
        assert_eq!(
            client
                .resolve_user_image(raw(
                    req(owner_id, false),
                    Some(&denied),
                    "app-a",
                    "resolver"
                ))
                .await
                .unwrap_err()
                .code(),
            code
        );
    }
    objects.fail_sign.store(true, Ordering::SeqCst);
    assert!(
        client
            .resolve_user_image(raw(req("owner", false), Some(&allowed), "app-a", "owner"))
            .await
            .is_err(),
        "signing failure must never expose a storage/CDN URL"
    );
    let stranger = token(&h.signer, SignedActorType::User, "app-a", "other");
    assert_eq!(
        client
            .get_file_url(raw(
                GetFileUrlRequest {
                    file_id: file_id,
                    ..Default::default()
                },
                Some(&stranger),
                "app-a",
                "owner"
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
}
