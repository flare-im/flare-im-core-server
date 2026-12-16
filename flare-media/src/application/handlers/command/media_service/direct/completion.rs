use super::*;
use crate::domain::CompletionClaim;
use chrono::DateTime;

/// 续租间隔的下限：测试把租期缩到毫秒级时也不忙等。
const MIN_COMPLETION_RENEW_INTERVAL: std::time::Duration = std::time::Duration::from_millis(10);

/// 领到的一次直传完成。
pub(super) struct DirectCompletionClaim {
    /// 领取写入后的会话记录（含其间提交的分片）。
    pub(super) session: UploadSession,
    /// 这次完成的幂等键，交还领取时凭它认出自己的领取。
    pub(super) token: String,
    /// 领取前的有效期：完成因调用方错误失败时交还续出的那段。
    pub(super) expires_before: DateTime<Utc>,
    /// 这次完成最近一次写入的有效期（领取时写入，续租时后推）：交还时会话的有效期仍是它，
    /// 才说明其间没有别人改过，可以换回 `expires_before`。
    pub(super) renewed_until: std::sync::Mutex<DateTime<Utc>>,
}

impl DirectCompletionClaim {
    fn renewed_until(&self) -> DateTime<Utc> {
        *self
            .renewed_until
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn set_renewed_until(&self, expires_at: DateTime<Utc>) {
        *self
            .renewed_until
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = expires_at;
    }
}

impl MediaService {
    pub(super) fn validate_registered_upload(
        session: &UploadSession,
        metadata: &MediaFileMetadata,
    ) -> Result<()> {
        if session.actor_kind == UploadActorKind::Staff
            && (metadata.owner_kind != MediaOwnerKind::Application
                || metadata.owner_id.as_deref() != Some(session.app_id.as_str())
                || metadata.purpose != session.purpose)
        {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::PermissionDenied,
                "registered upload ownership differs"
            ));
        }
        if session.actor_kind == UploadActorKind::User
            && session.purpose == MediaPurpose::Image
            && (metadata.owner_kind != MediaOwnerKind::User
                || metadata.owner_id.as_deref() != Some(session.actor_id.as_str())
                || metadata.purpose != MediaPurpose::Image
                || !matches!(metadata.access_type, FileAccessType::Private)
                || metadata.storage_path() != Some(Self::admin_image_final_key(session)?))
        {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::PermissionDenied,
                "registered image differs"
            ));
        }
        if session.purpose == MediaPurpose::Avatar
            && (session.actor_kind == UploadActorKind::User
                && (metadata.owner_kind != MediaOwnerKind::User
                    || metadata.owner_id.as_deref() != Some(session.actor_id.as_str()))
                || metadata.purpose != MediaPurpose::Avatar
                || !matches!(metadata.access_type, FileAccessType::Public)
                || !metadata
                    .storage_path()
                    .is_some_and(|key| key.starts_with("avatars/")))
        {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::PermissionDenied,
                "registered avatar publication differs"
            ));
        }
        Ok(())
    }

    pub(in crate::application::handlers::command::media_service) fn session_not_found(
        upload_id: &str,
    ) -> flare_im_server_runtime::error::FlareError {
        flare_im_server_runtime::flare_err_details!(
            ErrorCode::MessageNotFound,
            "upload session not found",
            format!("upload_id={upload_id}")
        )
    }

    /// 分片会话必须先提交齐全部分片才能完成。
    pub(super) fn ensure_all_parts_committed(session: &UploadSession) -> Result<()> {
        let total_parts = session.total_parts.unwrap_or_default();
        if total_parts == 0 || session.uploaded_parts.len() != total_parts as usize {
            return Err(flare_im_server_runtime::flare_err_details!(
                ErrorCode::InvalidParameter,
                "not all multipart parts are committed",
                format!(
                    "committed_parts={} total_parts={}",
                    session.uploaded_parts.len(),
                    total_parts
                )
            ));
        }
        Ok(())
    }

    /// 在最新会话记录上领取这次完成并续期，只改领取与有效期两个字段。会话已过期、已结束、
    /// 分片没提交齐，或另一次完成的领取仍在租期内时拒绝，不写入。
    pub(super) async fn claim_direct_completion(
        &self,
        store: &dyn crate::domain::ports::UploadSessionStore,
        upload_id: &str,
    ) -> Result<DirectCompletionClaim> {
        let token = Uuid::new_v4().to_string();
        let ttl = self.direct_session_ttl();
        let lease = self.direct_completion_lease;
        let expires_before = std::sync::Mutex::new(None);
        let session = store
            .update_session(upload_id, &|current| {
                let now = Utc::now();
                if current.expires_at < now {
                    return Err(Self::session_not_found(upload_id));
                }
                if current.status != UploadSessionStatus::Pending {
                    return Err(flare_im_server_runtime::flare_err!(
                        ErrorCode::InvalidParameter,
                        "upload session is no longer active; start a new upload"
                    ));
                }
                if current
                    .completion
                    .as_ref()
                    .is_some_and(|claim| claim.lease_until > now)
                {
                    return Err(flare_im_server_runtime::flare_err!(
                        ErrorCode::ServiceUnavailable,
                        "completion of this upload is already in progress; retry later"
                    ));
                }
                if current.transport_kind == Some(DirectUploadTransportKind::MultipartPut) {
                    Self::ensure_all_parts_committed(current)?;
                }
                *expires_before
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(current.expires_at);
                current.completion = Some(CompletionClaim {
                    token: token.clone(),
                    lease_until: now + lease,
                });
                current.expires_at = current.expires_at.max(now + ttl);
                current.updated_at = now;
                Ok(true)
            })
            .await?
            .ok_or_else(|| Self::session_not_found(upload_id))?;
        let expires_before = expires_before
            .into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .unwrap_or(session.expires_at);
        Ok(DirectCompletionClaim {
            renewed_until: std::sync::Mutex::new(session.expires_at),
            session,
            token,
            expires_before,
        })
    }

    /// 完成领取与续租给会话的有效期：至少 5 分钟。
    fn direct_session_ttl(&self) -> Duration {
        Duration::seconds(self.config.chunk_ttl_seconds.max(300))
    }

    /// 在持有领取的情况下跑完 `work`（合并与登记），其间每过租期的五分之一续租一次。超大
    /// 分片合并可能比租期还长：不续租时租期一过，另一次完成就能再领取、再合并、再登记一次。
    /// 续租只在领取仍是这次的时写入；领取已不在（会话被删、被标为中止或已被取代）就不再续，
    /// 只等 `work` 结束。
    pub(super) async fn hold_direct_completion<T>(
        &self,
        store: &dyn crate::domain::ports::UploadSessionStore,
        claim: &DirectCompletionClaim,
        work: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        let period = (self.direct_completion_lease / 5)
            .to_std()
            .unwrap_or(MIN_COMPLETION_RENEW_INTERVAL)
            .max(MIN_COMPLETION_RENEW_INTERVAL);
        let renew = async {
            let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                if !self.renew_direct_completion(store, claim).await {
                    std::future::pending::<()>().await;
                }
            }
        };
        tokio::select! {
            biased;
            outcome = work => outcome,
            _ = renew => unreachable!("completion renewal never finishes on its own"),
        }
    }

    /// 续租一次：领取仍是这次的、会话仍待完成时把租期与有效期往后推。返回是否还持有领取；
    /// 写入失败（存储暂时不可用）按仍持有处理，下一次再试，租期内总有几次机会。
    async fn renew_direct_completion(
        &self,
        store: &dyn crate::domain::ports::UploadSessionStore,
        claim: &DirectCompletionClaim,
    ) -> bool {
        let lease = self.direct_completion_lease;
        let ttl = self.direct_session_ttl();
        let renewed = store
            .update_session(&claim.session.upload_id, &|current| {
                let ours = current.completion.as_ref().map(|c| c.token.as_str())
                    == Some(claim.token.as_str());
                if !ours || current.status != UploadSessionStatus::Pending {
                    return Ok(false);
                }
                let now = Utc::now();
                current.completion = Some(CompletionClaim {
                    token: claim.token.clone(),
                    lease_until: now + lease,
                });
                current.expires_at = current.expires_at.max(now + ttl);
                current.updated_at = now;
                Ok(true)
            })
            .await;
        match renewed {
            Ok(Some(session))
                if session.status == UploadSessionStatus::Pending
                    && session
                        .completion
                        .as_ref()
                        .is_some_and(|c| c.token == claim.token) =>
            {
                claim.set_renewed_until(session.expires_at);
                true
            }
            // 会话已被这次完成自己删掉（合并出的对象大小不符）：没什么可续的。
            Ok(None) => false,
            Ok(Some(_)) => {
                tracing::warn!(
                    upload_id = %claim.session.upload_id,
                    "direct upload completion no longer holds its claim; renewal stopped"
                );
                false
            }
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    upload_id = %claim.session.upload_id,
                    "failed to renew a direct upload completion; retrying at the next interval"
                );
                true
            }
        }
    }

    /// 完成失败后交还领取，另一次完成随即可以领取。失败是调用方错误（参数错误）时连这次
    /// 续出的有效期一并交还，反复失败的完成不能让会话续命；存储或数据库暂时不可用时保留
    /// 续期，客户端在有效期内重试。会话已被删除、标为中止或已被别的领取取代时不动。
    pub(super) async fn release_direct_completion(
        store: &dyn crate::domain::ports::UploadSessionStore,
        claim: &DirectCompletionClaim,
        err: &flare_im_server_runtime::error::FlareError,
    ) {
        let restore = err.code() == Some(ErrorCode::InvalidParameter);
        let renewed_until = claim.renewed_until();
        let result = store
            .update_session(&claim.session.upload_id, &|current| {
                if current.completion.as_ref().map(|c| c.token.as_str())
                    != Some(claim.token.as_str())
                {
                    return Ok(false);
                }
                current.completion = None;
                if restore && current.expires_at == renewed_until {
                    current.expires_at = claim.expires_before;
                }
                current.updated_at = Utc::now();
                Ok(true)
            })
            .await;
        if let Err(release_err) = result {
            tracing::warn!(
                error = %release_err,
                upload_id = %claim.session.upload_id,
                "failed to release a direct upload completion; it expires with its lease"
            );
        }
    }

    /// 合并分片并核对合并出的对象大小。不符时删除对象并结束会话；删除失败则把会话标为中止。
    pub(super) async fn merge_direct_parts(
        &self,
        store: &dyn crate::domain::ports::UploadSessionStore,
        session: &mut UploadSession,
        object_key: &str,
        file_size: i64,
    ) -> Result<()> {
        let Some(object_repo) = &self.object_repo else {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::ConfigurationError,
                "object storage is required for direct upload"
            ));
        };
        let storage_upload_id = session.storage_upload_id.clone().ok_or_else(|| {
            flare_im_server_runtime::flare_err!(
                ErrorCode::InternalError,
                "storage_upload_id missing in session"
            )
        })?;
        let merged = match object_repo
            .complete_multipart_upload(object_key, &storage_upload_id, &session.uploaded_parts)
            .await
        {
            Ok(()) => None,
            // 上一次完成已合并、却没登记上（或合并的答复丢了）：存储里已没有这个分片
            // 上传（NoSuchUpload），合并出的对象却在。对象 key 只属于这个会话，存在
            // 即说明已合并过，接着核对大小并登记。对象也不在时报原来的错误。
            Err(err) => match object_repo.stat_object(object_key).await {
                Ok(Some(stat)) => {
                    tracing::info!(
                        error = %err,
                        "merge failed but the merged object exists; registering it"
                    );
                    Some(stat)
                }
                _ => return Err(err),
            },
        };
        // 每片地址已签了长度；存储不校验 signed headers 时，合并后的对象在这里按声明
        // 大小兜底核对。分片上传已合并、无法重来，不符时删除对象并结束会话。
        let stat = match merged {
            Some(stat) => stat,
            None => object_repo.stat_object(object_key).await?.ok_or_else(|| {
                flare_im_server_runtime::flare_err!(
                    ErrorCode::InternalError,
                    "merged multipart object is missing"
                )
            })?,
        };
        if let Err(err) = Self::ensure_declared_size(&stat, file_size) {
            match object_repo.delete_object(object_key).await {
                Ok(()) => {
                    store.delete_session(&session.upload_id).await.ok();
                }
                Err(delete_err) => {
                    // 删除失败不改变答复。会话标为中止并保留，到期后由回收任务删对象。
                    tracing::warn!(
                        error = %delete_err,
                        "failed to delete a merged object of the wrong size; reclaim will retry"
                    );
                    session.status = UploadSessionStatus::Aborted;
                    session.updated_at = Utc::now();
                    Self::mark_session_aborted(store, session).await;
                }
            }
            return Err(err);
        }
        Ok(())
    }
    /// 完成收尾：标为已完成并删除会话记录。两步都尽力而为：记录残留时，重试完成按已登记的
    /// 文件答复，回收任务也不删已登记文件的对象。
    pub(super) async fn finish_direct_session(
        store: &dyn crate::domain::ports::UploadSessionStore,
        session: &mut UploadSession,
    ) {
        session.status = UploadSessionStatus::Completed;
        session.updated_at = Utc::now();
        // 只改状态：记录已被另一次完成删掉时不重建它，也不拿手里的快照盖掉其间的写入。
        let marked = store
            .update_session(&session.upload_id, &|current| {
                current.status = UploadSessionStatus::Completed;
                current.completion = None;
                current.updated_at = Utc::now();
                Ok(true)
            })
            .await;
        if let Err(err) = marked {
            tracing::warn!(
                error = %err,
                upload_id = %session.upload_id,
                "failed to mark a direct upload session completed"
            );
        }
        if let Err(err) = store.delete_session(&session.upload_id).await {
            tracing::warn!(
                error = %err,
                upload_id = %session.upload_id,
                "failed to delete a completed direct upload session; reclaim removes the record"
            );
        }
    }

    /// 合并后大小不符、对象又没删掉的分片会话标为中止，之后不能再完成。写入失败时短暂退避
    /// 重试；仍失败只记 WARN，答复不变：会话停在待完成，再次完成会重新发现合并出的对象
    /// 大小不符（仍是 400、再删一次），回收任务到期后照样删掉这个未登记的对象。
    async fn mark_session_aborted(
        store: &dyn crate::domain::ports::UploadSessionStore,
        session: &UploadSession,
    ) {
        for attempt in 1..=ABORT_MARK_ATTEMPTS {
            // 只改状态与领取两个字段：不拿完成开始时的快照盖掉其间的写入。
            let marked = store
                .update_session(&session.upload_id, &|current| {
                    current.status = UploadSessionStatus::Aborted;
                    current.completion = None;
                    current.updated_at = Utc::now();
                    Ok(true)
                })
                .await;
            match marked {
                Ok(_) => return,
                Err(err) if attempt == ABORT_MARK_ATTEMPTS => tracing::warn!(
                    error = %err,
                    upload_id = %session.upload_id,
                    attempts = attempt,
                    "failed to mark a multipart session aborted; completion stays refused by size and reclaim deletes the object"
                ),
                Err(_) => {
                    tokio::time::sleep(std::time::Duration::from_millis(50 * u64::from(attempt)))
                        .await;
                }
            }
        }
    }

    /// 分片直传第 `part_number` 片（从 1 起）应有的长度：除最后一片外都是 part_size，
    /// 最后一片是余下的字节。客户端按同样的规则切分（会话回给它 part_size 与 total_parts）。
    pub(in crate::application::handlers::command::media_service) fn direct_part_length(
        session: &UploadSession,
        part_number: u32,
    ) -> Result<i64> {
        let total_size = session.total_size.unwrap_or_default();
        let part_size = session.chunk_size;
        let offset = i64::from(part_number.saturating_sub(1)).saturating_mul(part_size);
        let length = total_size.saturating_sub(offset).min(part_size);
        if part_number == 0 || length <= 0 {
            return Err(flare_im_server_runtime::flare_err_details!(
                ErrorCode::InternalError,
                "direct upload session has no bytes for this part",
                format!("part_number={part_number} part_size={part_size} total_size={total_size}")
            ));
        }
        Ok(length)
    }

    /// 存储里的对象大小必须等于会话声明的大小。存储没报大小时按不符处理：
    /// 核对不了就不登记。
    pub(in crate::application::handlers::command::media_service) fn ensure_declared_size(
        stat: &ObjectStat,
        declared: i64,
    ) -> Result<()> {
        if stat.size == Some(declared) {
            return Ok(());
        }
        Err(flare_im_server_runtime::flare_err_details!(
            ErrorCode::InvalidParameter,
            "uploaded object size does not match the declared size",
            format!("declared={declared} actual={:?}", stat.size)
        ))
    }
}
