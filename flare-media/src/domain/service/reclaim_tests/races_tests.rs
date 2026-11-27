//! 并发完成、续租与被超车的完成。

use super::direct_upload_tests::commit_all_parts;
use super::retries_tests::{FlakyMetadata, fixture_counting_saves};
use super::*;

/// 会话端口：`race` 设了就在下一次读会话之后、把一次分片提交写进存储（模拟在完成读出会话
/// 之后紧接着落地的一次提交）；`stale` 设了就让下一次读会话读到它（模拟读在另一次完成删除
/// 会话之前）。
pub(super) struct RacingSessions {
    pub(super) inner: Arc<MemoryUploadSessionStore>,
    pub(super) race: Mutex<Option<UploadedPartRecord>>,
    pub(super) stale: Mutex<Option<UploadSession>>,
}

impl RacingSessions {
    pub(super) fn new(inner: Arc<MemoryUploadSessionStore>) -> Self {
        Self {
            inner,
            race: Mutex::new(None),
            stale: Mutex::new(None),
        }
    }
}

#[async_trait::async_trait]
impl UploadSessionStore for RacingSessions {
    async fn create_session(&self, session: &UploadSession) -> Result<()> {
        self.inner.create_session(session).await
    }
    async fn get_session(&self, upload_id: &str) -> Result<Option<UploadSession>> {
        let stale = self.stale.lock().unwrap().take();
        if stale.is_some() {
            return Ok(stale);
        }
        let read = self.inner.get_session(upload_id).await?;
        let race = self.race.lock().unwrap().take();
        if let Some(part) = race {
            self.inner
                .update_session(upload_id, &|current| {
                    current.merge_uploaded_part(part.clone());
                    Ok(true)
                })
                .await?;
        }
        Ok(read)
    }
    async fn get_session_record(&self, upload_id: &str) -> Result<Option<UploadSession>> {
        self.inner.get_session_record(upload_id).await
    }
    async fn upsert_session(&self, session: &UploadSession) -> Result<()> {
        self.inner.upsert_session(session).await
    }
    async fn update_session(
        &self,
        upload_id: &str,
        apply: &crate::domain::repository::SessionUpdate<'_>,
    ) -> Result<Option<UploadSession>> {
        self.inner.update_session(upload_id, apply).await
    }
    async fn delete_session(&self, upload_id: &str) -> Result<()> {
        self.inner.delete_session(upload_id).await
    }
    async fn claim_expired_sessions(
        &self,
        expired_before: chrono::DateTime<Utc>,
        lease_until: chrono::DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<UploadSession>> {
        self.inner
            .claim_expired_sessions(expired_before, lease_until, limit)
            .await
    }
}

/// 完成读出会话之后，客户端重传的第 2 片恰好提交（新 ETag）：完成只在最新记录上领取并
/// 续期，合并用的是新 ETag。修复前完成先把读出的整份快照写回续期，盖掉刚提交的分片，
/// 再用旧 ETag 合并。
#[tokio::test]
pub(super) async fn a_part_committed_while_completing_is_not_overwritten() {
    let mut port = None;
    let f = Fixture::with(
        |metadata| metadata as Arc<dyn MediaMetadataStore>,
        |inner| {
            let racing = Arc::new(RacingSessions::new(inner));
            port = Some(racing.clone());
            racing
        },
    );
    let port = port.unwrap();
    let declared = 20 * 1024 * 1024;
    let state = f.initiate(declared).await;
    commit_all_parts(&f, &state).await;
    f.bucket.client_wrote(&state.object_key, declared);
    *port.race.lock().unwrap() = Some(UploadedPartRecord {
        part_number: 2,
        etag: "etag-2-reuploaded".to_string(),
        size: state.part_size,
        sha256: None,
    });

    f.service
        .complete_direct_upload(&owner(), &state.upload_id)
        .await
        .unwrap();
    let merges = f.bucket.merge_requests.lock().unwrap().clone();
    assert_eq!(merges.len(), 1);
    let part_two = merges[0].iter().find(|part| part.part_number == 2).unwrap();
    assert_eq!(part_two.etag, "etag-2-reuploaded");
}

/// 失败的完成不让会话续命：分片没提交齐、单次 PUT 的对象还没写入时不续期；领取之后合并被
/// 存储拒绝（参数错误）时把续出的有效期交还，领取也一并交还，下一次完成可以立即领取。
/// 修复前每次完成都先把会话续到 `now + 有效期`，反复调用 complete 可让会话一直不过期。
#[tokio::test]
pub(super) async fn failed_completions_do_not_extend_the_session() {
    /// 把会话改成 60 秒后过期，返回这个时刻。
    async fn near(f: &Fixture, upload_id: String) -> chrono::DateTime<Utc> {
        let mut session = f.stored_session(&upload_id).await.unwrap();
        session.expires_at = Utc::now() + Duration::seconds(60);
        f.sessions.upsert_session(&session).await.unwrap();
        session.expires_at
    }

    let f = Fixture::new();

    // 分片没提交齐。
    let declared = 20 * 1024 * 1024;
    let partial = f.initiate(declared).await;
    let expires_at = near(&f, partial.upload_id.clone()).await;
    let err = f
        .service
        .complete_direct_upload(&owner(), &partial.upload_id)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Some(ErrorCode::InvalidParameter), "{err}");
    let kept = f.stored_session(&partial.upload_id).await.unwrap();
    assert_eq!(kept.expires_at, expires_at);
    assert!(kept.completion.is_none());

    // 单次 PUT 的对象还没写入。
    let single = f.initiate(5).await;
    let expires_at = near(&f, single.upload_id.clone()).await;
    let err = f
        .service
        .complete_direct_upload(&owner(), &single.upload_id)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Some(ErrorCode::InvalidParameter), "{err}");
    assert_eq!(
        f.stored_session(&single.upload_id)
            .await
            .unwrap()
            .expires_at,
        expires_at
    );

    // 分片齐了、存储拒绝合并（分片上传已不在）：连续两次都是 400，有效期不变、领取已交还。
    let merged = f.initiate(declared).await;
    commit_all_parts(&f, &merged).await;
    f.bucket
        .aborted
        .lock()
        .unwrap()
        .push((merged.object_key.clone(), STORAGE_UPLOAD_ID.to_string()));
    let expires_at = near(&f, merged.upload_id.clone()).await;
    for round in 1..=2 {
        let err = f
            .service
            .complete_direct_upload(&owner(), &merged.upload_id)
            .await
            .unwrap_err();
        assert_eq!(
            err.code(),
            Some(ErrorCode::InvalidParameter),
            "round {round}: {err}"
        );
        let kept = f.stored_session(&merged.upload_id).await.unwrap();
        assert_eq!(kept.expires_at, expires_at, "round {round}");
        assert!(kept.completion.is_none(), "round {round}");
    }
    assert_eq!(f.bucket.merge_requests.lock().unwrap().len(), 2);
}

/// 另一次完成在这次的登记查询之后登记完、删掉了会话：这次领取时会话已不在，按已登记的
/// 文件答复，不再合并、不再登记。修复前这次完成回会话不存在（404）。
#[tokio::test]
pub(super) async fn a_completion_overtaken_by_a_finished_one_answers_the_registered_file() {
    let mut metadata_port = None;
    let mut sessions_port = None;
    let f = Fixture::with(
        |inner| {
            let counting = Arc::new(FlakyMetadata::new(inner, 0));
            metadata_port = Some(counting.clone());
            counting
        },
        |inner| {
            let racing = Arc::new(RacingSessions::new(inner));
            sessions_port = Some(racing.clone());
            racing
        },
    );
    let (metadata, sessions) = (metadata_port.unwrap(), sessions_port.unwrap());
    let declared = 20 * 1024 * 1024;
    let state = f.initiate(declared).await;
    commit_all_parts(&f, &state).await;
    f.bucket.client_wrote(&state.object_key, declared);
    let before = f.stored_session(&state.upload_id).await.unwrap();
    let first = f
        .service
        .complete_direct_upload(&owner(), &state.upload_id)
        .await
        .unwrap();
    assert!(f.stored_session(&state.upload_id).await.is_none());

    // 这次完成读到的会话与登记查询都早于上一次完成的收尾。
    *sessions.stale.lock().unwrap() = Some(before);
    *metadata.hidden_loads.lock().unwrap() = 1;
    let second = f
        .service
        .complete_direct_upload(&owner(), &state.upload_id)
        .await
        .unwrap();
    assert_eq!(second.file_id, first.file_id);
    assert_eq!(*metadata.saves.lock().unwrap(), 1);
    assert_eq!(f.bucket.merge_requests.lock().unwrap().len(), 1);
    assert!(f.stored_session(&state.upload_id).await.is_none());
}

/// 合并比领取租期还长（超大分片合并）：完成在合并期间按租期的五分之一续租，原租期过去
/// 几倍之后另一次完成仍得到可重试的拒绝，不再合并、不再登记；会话的租期与有效期都被后推。
/// 修复前租期固定、合并中不续，租期一过另一次完成就能再领取，两次都合并、都登记（第二次
/// 合并时存储报 NoSuchUpload，接着按已在的对象再登记一遍）。
#[tokio::test]
pub(super) async fn a_merge_outlasting_the_completion_lease_keeps_its_claim() {
    let (mut f, metadata) = fixture_counting_saves();
    let lease = Duration::milliseconds(300);
    f.service.set_direct_completion_lease(lease);
    let declared = 20 * 1024 * 1024;
    let state = f.initiate(declared).await;
    commit_all_parts(&f, &state).await;
    f.bucket.client_wrote(&state.object_key, declared);
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    *f.bucket.merge_gate.lock().unwrap() = Some((entered.clone(), release.clone()));

    let owner = owner();
    let (first, (held, second)) = tokio::join!(
        f.service.complete_direct_upload(&owner, &state.upload_id),
        async {
            entered.notified().await;
            let claimed = f.stored_session(&state.upload_id).await.unwrap();
            // 合并停在存储里，原租期过去三倍有余。
            tokio::time::sleep(std::time::Duration::from_millis(1_000)).await;
            let held = f.stored_session(&state.upload_id).await.unwrap();
            let second = f
                .service
                .complete_direct_upload(&owner, &state.upload_id)
                .await;
            release.notify_one();
            ((claimed, held), second)
        }
    );
    let (claimed, held) = held;
    let err = second.unwrap_err();
    assert_eq!(err.code(), Some(ErrorCode::ServiceUnavailable), "{err}");
    let claimed_lease = claimed.completion.unwrap().lease_until;
    let held_claim = held.completion.unwrap();
    assert!(
        held_claim.lease_until > claimed_lease + Duration::milliseconds(500),
        "lease not renewed: {claimed_lease} -> {}",
        held_claim.lease_until
    );
    assert!(
        held.expires_at > claimed.expires_at,
        "expiry not pushed back"
    );
    let saved = first.unwrap();
    assert_eq!(saved.file_size, declared);
    assert_eq!(*metadata.saves.lock().unwrap(), 1);
    assert_eq!(f.bucket.merge_requests.lock().unwrap().len(), 1);
    assert!(f.stored_session(&state.upload_id).await.is_none());
}

/// 续租过的完成因调用方错误失败（合并被存储拒绝）：交还领取时连同续租后推的有效期一并
/// 换回领取前的有效期，续租不能让反复失败的完成给会话续命。
#[tokio::test]
pub(super) async fn a_renewed_completion_that_fails_still_returns_the_extension() {
    let mut f = Fixture::new();
    f.service
        .set_direct_completion_lease(Duration::milliseconds(100));
    let declared = 20 * 1024 * 1024;
    let state = f.initiate(declared).await;
    commit_all_parts(&f, &state).await;
    let mut session = f.stored_session(&state.upload_id).await.unwrap();
    session.expires_at = Utc::now() + Duration::seconds(60);
    f.sessions.upsert_session(&session).await.unwrap();
    let expires_at = session.expires_at;
    // 分片上传已不在：合并被存储拒绝（参数错误），合并出的对象也不在。
    f.bucket
        .aborted
        .lock()
        .unwrap()
        .push((state.object_key.clone(), STORAGE_UPLOAD_ID.to_string()));
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    *f.bucket.merge_gate.lock().unwrap() = Some((entered.clone(), release.clone()));

    let owner = owner();
    let (completed, renewed) = tokio::join!(
        f.service.complete_direct_upload(&owner, &state.upload_id),
        async {
            entered.notified().await;
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            let renewed = f.stored_session(&state.upload_id).await.unwrap();
            release.notify_one();
            renewed
        }
    );
    let err = completed.unwrap_err();
    assert_eq!(err.code(), Some(ErrorCode::InvalidParameter), "{err}");
    assert!(renewed.expires_at > expires_at);
    let kept = f.stored_session(&state.upload_id).await.unwrap();
    assert_eq!(kept.expires_at, expires_at);
    assert!(kept.completion.is_none());
}
