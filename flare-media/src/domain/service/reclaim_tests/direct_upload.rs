//! 直传：签名尺寸、完成时的尺寸校验、中止与删除失败。

use super::*;

#[tokio::test]
pub(super) async fn single_put_url_signs_the_declared_size_and_never_outlives_the_session() {
    let f = Fixture::new();
    let state = f.initiate(5).await;
    assert_eq!(state.transport_kind, DirectUploadTransportKind::SinglePut);
    let presigned = f.bucket.presigned_puts.lock().unwrap().clone();
    assert_eq!(presigned.len(), 1);
    let (key, content_length, expires_in) = &presigned[0];
    assert_eq!(key, &state.object_key);
    assert_eq!(*content_length, 5);
    assert!(
        *expires_in <= SESSION_TTL && *expires_in > 0,
        "single PUT url lives {expires_in}s, session {SESSION_TTL}s"
    );
}

#[tokio::test]
pub(super) async fn completion_refuses_a_single_put_larger_than_declared_and_deletes_it() {
    let f = Fixture::new();
    let state = f.initiate(5).await;
    // 存储不校验 signed headers 时，客户端能写进比声明大的对象。
    f.bucket.client_wrote(&state.object_key, 50 * 1024 * 1024);
    let err = f
        .service
        .complete_direct_upload(&owner(), &state.upload_id)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Some(ErrorCode::InvalidParameter));
    assert!(!f.bucket.holds(&state.object_key));
    assert!(
        f.metadata
            .load_metadata(&owner(), &state.file_id)
            .await
            .unwrap()
            .is_none()
    );
    // 会话还在：在地址有效期内按声明大小重传即可完成。
    f.bucket.client_wrote(&state.object_key, 5);
    let saved = f
        .service
        .complete_direct_upload(&owner(), &state.upload_id)
        .await
        .unwrap();
    assert_eq!(saved.file_size, 5);
    assert!(f.bucket.holds(&state.object_key));
}

#[tokio::test]
pub(super) async fn completion_refuses_a_merged_multipart_object_of_another_size() {
    let f = Fixture::new();
    let declared = 20 * 1024 * 1024;
    let state = f.initiate(declared).await;
    assert_eq!(
        state.transport_kind,
        DirectUploadTransportKind::MultipartPut
    );
    let parts: Vec<UploadedPartRecord> = (1..=state.total_parts)
        .map(|part_number| UploadedPartRecord {
            part_number,
            etag: format!("etag-{part_number}"),
            size: state.part_size,
            sha256: None,
        })
        .collect();
    f.service
        .commit_direct_upload_parts(&owner(), &state.upload_id, &parts)
        .await
        .unwrap();
    f.bucket.client_wrote(&state.object_key, declared * 3);
    let err = f
        .service
        .complete_direct_upload(&owner(), &state.upload_id)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Some(ErrorCode::InvalidParameter));
    assert!(!f.bucket.holds(&state.object_key));
    assert!(
        f.metadata
            .load_metadata(&owner(), &state.file_id)
            .await
            .unwrap()
            .is_none()
    );
    // 已合并的分片上传无法重来，会话随之结束。
    assert!(f.stored_session(&state.upload_id).await.is_none());
}

/// 提交全部分片（ETag 由测试编造；合并由假存储完成）。
pub(super) async fn commit_all_parts(f: &Fixture, state: &DirectUploadSessionState) {
    let parts: Vec<UploadedPartRecord> = (1..=state.total_parts)
        .map(|part_number| UploadedPartRecord {
            part_number,
            etag: format!("etag-{part_number}"),
            size: state.part_size,
            sha256: None,
        })
        .collect();
    f.service
        .commit_direct_upload_parts(&owner(), &state.upload_id, &parts)
        .await
        .unwrap();
}

/// 每片地址签入这一片应有的长度：前几片是 part_size，最后一片是余下的字节，合计等于
/// 声明大小。超大的分片在上传时就被存储拒绝，不必等到完成时才发现。
#[tokio::test]
pub(super) async fn multipart_part_urls_sign_each_part_length() {
    let f = Fixture::new();
    let part_size = 8 * 1024 * 1024;
    let declared = 2 * part_size + 4 * 1024 * 1024 + 7;
    let state = f.initiate(declared).await;
    assert_eq!(
        state.transport_kind,
        DirectUploadTransportKind::MultipartPut
    );
    assert_eq!((state.part_size, state.total_parts), (part_size, 3));
    // 乱序、分批请求也按片号算长度。
    for batch in [&[3u32, 1][..], &[2][..]] {
        f.service
            .presign_direct_upload_parts(&owner(), &state.upload_id, batch, 0)
            .await
            .unwrap();
    }
    let mut signed = f.bucket.presigned_parts.lock().unwrap().clone();
    signed.sort();
    assert_eq!(
        signed,
        vec![
            (1, part_size),
            (2, part_size),
            (3, declared - 2 * part_size)
        ]
    );
    assert_eq!(
        signed.iter().map(|(_, length)| length).sum::<i64>(),
        declared
    );
}

/// 完成早于 PUT：对象不存在是调用方错误（400），不是存储不可用（503）；会话保留，
/// PUT 之后照常完成。
#[tokio::test]
pub(super) async fn completing_a_single_put_before_the_put_is_a_bad_request() {
    let f = Fixture::new();
    let state = f.initiate(5).await;
    let err = f
        .service
        .complete_direct_upload(&owner(), &state.upload_id)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Some(ErrorCode::InvalidParameter), "{err}");
    assert!(f.stored_session(&state.upload_id).await.is_some());
    // 空对象同样是调用方错误。
    f.bucket.client_wrote(&state.object_key, 0);
    let err = f
        .service
        .complete_direct_upload(&owner(), &state.upload_id)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Some(ErrorCode::InvalidParameter), "{err}");
    f.bucket.client_wrote(&state.object_key, 5);
    let saved = f
        .service
        .complete_direct_upload(&owner(), &state.upload_id)
        .await
        .unwrap();
    assert_eq!(saved.file_size, 5);
}

/// 大小不符时删除写错的对象失败：答复仍是大小不符（400），不被存储故障（503）盖住；
/// 会话保留，对象由回收任务在会话过期后删除。
#[tokio::test]
pub(super) async fn a_failed_delete_does_not_mask_a_single_put_size_mismatch() {
    let f = Fixture::new();
    let state = f.initiate(5).await;
    f.bucket.client_wrote(&state.object_key, 50);
    *f.bucket.fail_deletes.lock().unwrap() = true;
    let err = f
        .service
        .complete_direct_upload(&owner(), &state.upload_id)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Some(ErrorCode::InvalidParameter), "{err}");
    assert!(f.bucket.holds(&state.object_key));
    assert!(f.stored_session(&state.upload_id).await.is_some());

    *f.bucket.fail_deletes.lock().unwrap() = false;
    let report = f
        .service
        .reclaim_expired_upload_sessions(f.after_expiry())
        .await
        .unwrap();
    assert_eq!((report.reclaimed, report.failed), (1, 0));
    assert!(!f.bucket.holds(&state.object_key));
}

/// 分片合并后大小不符、删除对象失败：答复仍是 400；会话标为中止并保留，不能再完成，
/// 回收任务到期后删掉合并出的对象和记录。
#[tokio::test]
pub(super) async fn a_failed_delete_does_not_mask_a_merged_size_mismatch_and_reclaim_removes_the_object()
 {
    let f = Fixture::new();
    let declared = 20 * 1024 * 1024;
    let state = f.initiate(declared).await;
    commit_all_parts(&f, &state).await;
    f.bucket.client_wrote(&state.object_key, declared * 3);
    *f.bucket.fail_deletes.lock().unwrap() = true;
    let err = f
        .service
        .complete_direct_upload(&owner(), &state.upload_id)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Some(ErrorCode::InvalidParameter), "{err}");
    assert!(f.bucket.holds(&state.object_key));
    let kept = f.stored_session(&state.upload_id).await.unwrap();
    assert_eq!(kept.status, UploadSessionStatus::Aborted);

    // 已合并的分片上传不能重来：再次完成直接拒绝，不再碰存储。
    *f.bucket.fail_deletes.lock().unwrap() = false;
    let err = f
        .service
        .complete_direct_upload(&owner(), &state.upload_id)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Some(ErrorCode::InvalidParameter), "{err}");
    assert_eq!(f.bucket.completed.lock().unwrap().len(), 1);
    assert!(f.bucket.holds(&state.object_key));

    let report = f
        .service
        .reclaim_expired_upload_sessions(f.after_expiry())
        .await
        .unwrap();
    assert_eq!((report.reclaimed, report.failed), (1, 0));
    assert!(!f.bucket.holds(&state.object_key));
    assert!(f.stored_session(&state.upload_id).await.is_none());
    assert!(
        f.metadata
            .load_metadata(&owner(), &state.file_id)
            .await
            .unwrap()
            .is_none()
    );
}

/// 合并成功并已登记的分片文件：会话记录残留（删会话失败）时，回收只 abort，不删文件对象。
#[tokio::test]
pub(super) async fn reclaim_keeps_a_registered_multipart_object() {
    let f = Fixture::new();
    let declared = 20 * 1024 * 1024;
    let state = f.initiate(declared).await;
    commit_all_parts(&f, &state).await;
    f.bucket.client_wrote(&state.object_key, declared);
    let pending = f.stored_session(&state.upload_id).await.unwrap();
    f.service
        .complete_direct_upload(&owner(), &state.upload_id)
        .await
        .unwrap();
    // 模拟完成时删会话失败：记录还在，状态仍是完成前的样子。
    f.sessions.upsert_session(&pending).await.unwrap();

    let report = f
        .service
        .reclaim_expired_upload_sessions(f.after_expiry())
        .await
        .unwrap();
    assert_eq!((report.reclaimed, report.failed), (1, 0));
    assert!(f.bucket.holds(&state.object_key));
    assert!(f.stored_session(&state.upload_id).await.is_none());
}

#[tokio::test]
pub(super) async fn aborting_a_single_put_deletes_the_object_already_written() {
    let f = Fixture::new();
    let state = f.initiate(5).await;
    f.bucket.client_wrote(&state.object_key, 5);
    f.service
        .abort_direct_upload(&owner(), &state.upload_id)
        .await
        .unwrap();
    assert!(!f.bucket.holds(&state.object_key));
    assert!(f.stored_session(&state.upload_id).await.is_none());
}
