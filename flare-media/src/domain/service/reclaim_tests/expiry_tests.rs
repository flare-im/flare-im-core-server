//! 过期会话回收与本地分片目录清扫。

use super::*;

#[tokio::test]
pub(super) async fn expired_sessions_release_storage_and_their_records() {
    let f = Fixture::new();
    // 单次 PUT 写了对象却没完成。
    let abandoned_put = f.initiate(5).await;
    f.bucket.client_wrote(&abandoned_put.object_key, 5);
    // 分片上传开了没完成。
    let abandoned_multipart = f.initiate(20 * 1024 * 1024).await;
    // 已完成登记、但删会话失败留下的记录：对象属于文件，不能删。
    let persisted = f.initiate(5).await;
    f.bucket.client_wrote(&persisted.object_key, 5);
    f.service
        .complete_direct_upload(&owner(), &persisted.upload_id)
        .await
        .unwrap();
    let mut leftover = f.stored_session(&abandoned_put.upload_id).await.unwrap();
    leftover.upload_id = persisted.upload_id.clone();
    leftover.file_id = Some(persisted.file_id.clone());
    leftover.object_key = Some(persisted.object_key.clone());
    f.sessions.upsert_session(&leftover).await.unwrap();
    // 网关分块：本机目录里有分块。
    let chunked = f
        .service
        .initiate_multipart_upload(
            &owner(),
            MultipartUploadInit {
                file_name: "x.txt".to_string(),
                mime_type: "text/plain".to_string(),
                file_type: "file".to_string(),
                file_size: Some(1),
                chunk_size: 256 * 1024,
                user_id: "owner".to_string(),
                namespace: None,
                business_tag: None,
                trace_id: None,
                metadata: HashMap::new(),
            },
        )
        .await
        .unwrap();
    f.service
        .upload_multipart_chunk(
            &owner(),
            MultipartChunkPayload {
                upload_id: chunked.upload_id.clone(),
                chunk_index: 0,
                bytes: vec![1],
            },
        )
        .await
        .unwrap();
    let chunk_dir = f.service.session_dir(&chunked.upload_id).unwrap();
    assert!(chunk_dir.exists());

    // 还在有效期内：什么都不动。
    let early = f
        .service
        .reclaim_expired_upload_sessions(Utc::now())
        .await
        .unwrap();
    assert_eq!(early, UploadReclaimReport::default());
    assert!(f.bucket.holds(&abandoned_put.object_key));

    let report = f
        .service
        .reclaim_expired_upload_sessions(f.after_expiry())
        .await
        .unwrap();
    assert_eq!(report.reclaimed, 4, "{report:?}");
    assert_eq!(report.failed, 0, "{report:?}");
    assert!(!f.bucket.holds(&abandoned_put.object_key));
    assert_eq!(
        f.bucket.aborted.lock().unwrap().clone(),
        vec![(
            abandoned_multipart.object_key.clone(),
            STORAGE_UPLOAD_ID.to_string()
        )]
    );
    assert!(f.bucket.holds(&persisted.object_key));
    assert!(!chunk_dir.exists());
    for upload_id in [
        &abandoned_put.upload_id,
        &abandoned_multipart.upload_id,
        &persisted.upload_id,
        &chunked.upload_id,
    ] {
        assert!(f.stored_session(upload_id).await.is_none(), "{upload_id}");
    }
    // 第二轮没有可回收的。
    let again = f
        .service
        .reclaim_expired_upload_sessions(f.after_expiry())
        .await
        .unwrap();
    assert_eq!(again.reclaimed, 0);
}

/// 存储暂时不可用：会话留着，租期过后重新领取并完成回收。
#[tokio::test]
pub(super) async fn failed_release_keeps_the_session_for_a_later_round() {
    struct FailingDeletes(RecordingBucket, Mutex<bool>);
    #[async_trait::async_trait]
    impl MediaObjectRepository for FailingDeletes {
        async fn put_object(&self, context: &UploadContext<'_>) -> Result<String> {
            self.0.put_object(context).await
        }
        async fn delete_object(&self, object_path: &str) -> Result<()> {
            if *self.1.lock().unwrap() {
                return Err(flare_im_server_runtime::flare_err!(
                    ErrorCode::NetworkError,
                    "storage unavailable"
                ));
            }
            self.0.delete_object(object_path).await
        }
        async fn presign_object(&self, object_path: &str, expires_in: i64) -> Result<String> {
            self.0.presign_object(object_path, expires_in).await
        }
        async fn presign_put_object(
            &self,
            object_path: &str,
            content_type: &str,
            content_length: i64,
            expires_in: i64,
        ) -> Result<String> {
            self.0
                .presign_put_object(object_path, content_type, content_length, expires_in)
                .await
        }
        fn base_url(&self) -> Option<String> {
            self.0.base_url()
        }
        fn cdn_base_url(&self) -> Option<String> {
            None
        }
        fn use_presigned_urls(&self) -> bool {
            true
        }
    }
    let bucket = Arc::new(FailingDeletes(RecordingBucket::default(), Mutex::new(true)));
    let sessions = Arc::new(MemoryUploadSessionStore::new());
    let chunks = std::env::temp_dir().join(format!("flare-media-reclaim-{}", Uuid::new_v4()));
    let service = MediaService::new(
        Some(bucket.clone()),
        Some(Arc::new(Metadata::default())),
        None,
        None,
        Some(sessions.clone()),
        None,
        MediaDomainConfig::new(
            DEFAULT_URL_TTL,
            None,
            60,
            chunks.clone(),
            SESSION_TTL,
            8 * 1024 * 1024,
        ),
    );
    let state = service
        .initiate_direct_upload(
            &owner(),
            &UploadFileMetadata {
                file_name: "a.png".to_string(),
                mime_type: "image/png".to_string(),
                file_size: 5,
                ..Default::default()
            },
            0,
            None,
            None,
            None,
        )
        .await
        .unwrap();
    bucket.0.client_wrote(&state.object_key, 5);
    let at = Utc::now() + Duration::seconds(SESSION_TTL + UPLOAD_SESSION_RECLAIM_GRACE_SECONDS + 5);
    let report = service.reclaim_expired_upload_sessions(at).await.unwrap();
    assert_eq!((report.reclaimed, report.failed), (0, 1));
    assert!(bucket.0.holds(&state.object_key));
    // 同一租期内不会被重复领取。
    let report = service.reclaim_expired_upload_sessions(at).await.unwrap();
    assert_eq!((report.reclaimed, report.failed), (0, 0));
    *bucket.1.lock().unwrap() = false;
    let later = at + Duration::seconds(UPLOAD_SESSION_RECLAIM_LEASE_SECONDS * 2 + 5);
    let report = service
        .reclaim_expired_upload_sessions(later)
        .await
        .unwrap();
    assert_eq!((report.reclaimed, report.failed), (1, 0));
    assert!(!bucket.0.holds(&state.object_key));
    let _ = std::fs::remove_dir_all(&chunks);
}

/// 分块目录落在收到分块的副本本地：会话记录被别的副本回收或早已消失后，本机仍按目录
/// 闲置时间清理；有活跃会话的、名字不是规范 UUID 的目录不动。
#[tokio::test]
pub(super) async fn stale_chunk_directories_without_a_live_session_are_swept_locally() {
    let f = Fixture::new();
    let orphan = Uuid::new_v4().to_string();
    std::fs::create_dir_all(f.chunks.join(&orphan)).unwrap();
    std::fs::write(f.chunks.join(&orphan).join("000000.part"), b"x").unwrap();
    let foreign = f.chunks.join("not-a-session");
    std::fs::create_dir_all(&foreign).unwrap();
    // 活跃会话：目录旧，但会话刚续过期（例如只重传了已有分块）。
    let live = f
        .service
        .initiate_multipart_upload(
            &owner(),
            MultipartUploadInit {
                file_name: "x.txt".to_string(),
                mime_type: "text/plain".to_string(),
                file_type: "file".to_string(),
                file_size: Some(1),
                chunk_size: 256 * 1024,
                user_id: "owner".to_string(),
                namespace: None,
                business_tag: None,
                trace_id: None,
                metadata: HashMap::new(),
            },
        )
        .await
        .unwrap();
    let at = f.after_expiry();
    let mut session = f.stored_session(&live.upload_id).await.unwrap();
    session.expires_at = at + Duration::hours(1);
    f.sessions.upsert_session(&session).await.unwrap();

    let report = f.service.reclaim_expired_upload_sessions(at).await.unwrap();
    assert_eq!(report.stale_chunk_dirs, 1, "{report:?}");
    assert!(!f.chunks.join(&orphan).exists());
    assert!(foreign.exists());
    assert!(f.service.session_dir(&live.upload_id).unwrap().exists());
}
