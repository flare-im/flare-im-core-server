use super::staff_commands::staff_command_conflict;
use super::*;
use crate::domain::aggregate::{require_app, require_owner};

impl MediaService {
    #[instrument(skip(self, ctx, metadata), fields(
        request_id = %ctx.request_id(),
        trace_id = %ctx.trace_id(),
        file_name = %metadata.file_name,
        file_size = metadata.file_size,
    ))]
    pub async fn initiate_direct_upload(
        &self,
        ctx: &Context,
        metadata: &UploadFileSpec,
        desired_part_size: i64,
        file_fingerprint: Option<String>,
        head_tail_sha256: Option<String>,
        full_sha256: Option<String>,
    ) -> Result<DirectUploadSessionState> {
        let actor_id = require_owner(ctx)?.to_owned();
        let purpose = Self::user_upload_purpose(
            &metadata.metadata,
            Some(&metadata.namespace),
            Some(&metadata.business_tag),
        )?;
        if purpose == MediaPurpose::Avatar {
            self.public_avatar_policy(&metadata.mime_type, metadata.file_size)?;
        }
        self.initiate_direct_upload_as(
            ctx,
            metadata,
            desired_part_size,
            file_fingerprint,
            head_tail_sha256,
            full_sha256,
            actor_id,
            UploadActorKind::User,
            purpose,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)] // the upload request's fields plus the resolved actor
    pub(super) async fn initiate_direct_upload_as(
        &self,
        ctx: &Context,
        metadata: &UploadFileSpec,
        desired_part_size: i64,
        file_fingerprint: Option<String>,
        head_tail_sha256: Option<String>,
        full_sha256: Option<String>,
        actor_id: String,
        actor_kind: UploadActorKind,
        purpose: MediaPurpose,
        command: Option<&crate::domain::StaffMediaCommand>,
    ) -> Result<DirectUploadSessionState> {
        ctx.ensure_not_cancelled().map_err(map_context_error)?;
        let app_id = require_app(ctx)?;

        let (store, object_repo) = self.direct_upload_backends()?;

        let now = Utc::now();
        let expires_at = now + Duration::seconds(self.config.chunk_ttl_seconds.max(300));
        let (upload_id, file_id, expires_at) = if let Some(command) = command {
            let plan = self.staff_upload_plan(command, expires_at).await?;
            if let Some(session) = store.get_session(&plan.upload_id).await? {
                Self::authorize_upload_session(ctx, &session)?;
                if session.status != UploadSessionStatus::Pending {
                    return Err(Self::session_not_found(&plan.upload_id));
                }
                return Ok(self.direct_state_from_session(&session));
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
            (plan.upload_id, plan.file_id, plan.expires_at)
        } else {
            (
                Uuid::new_v4().to_string(),
                Uuid::new_v4().to_string(),
                expires_at,
            )
        };
        let file_size = metadata.file_size.max(0);
        let file_category = infer_file_category(
            Some(metadata.file_type.as_str()),
            metadata.mime_type.as_str(),
        );
        let bucket = object_repo
            .bucket_name()
            .unwrap_or_else(|| "media".to_string());
        let object_key = direct_upload_object_key(
            object_repo,
            metadata,
            app_id,
            &file_id,
            &file_category,
            actor_kind,
            purpose,
        );

        let (transport_kind, part_size, total_parts) =
            self.direct_transport_plan(file_size, desired_part_size);
        // 声明的大小签进地址；地址不比会话活得久，会话过期回收后不会再有 PUT 落进来。
        let session_ttl = (expires_at - now).num_seconds();
        let (single_part_upload_url, storage_upload_id) = self
            .open_direct_transport(
                object_repo,
                transport_kind,
                &object_key,
                &metadata.mime_type,
                file_size,
                session_ttl,
            )
            .await?;

        let session = UploadSession {
            upload_id,
            app_id: app_id.to_string(),
            file_id: Some(file_id.clone()),
            file_name: metadata.file_name.clone(),
            mime_type: metadata.mime_type.clone(),
            file_type: metadata.file_type.clone(),
            chunk_size: part_size,
            total_size: Some(file_size),
            uploaded_size: 0,
            uploaded_chunks: Vec::new(),
            uploaded_parts: Vec::new(),
            transport_kind: Some(transport_kind),
            storage_upload_id: storage_upload_id.clone(),
            bucket: Some(bucket.clone()),
            object_key: Some(object_key.clone()),
            single_part_upload_url: single_part_upload_url.clone(),
            file_fingerprint,
            head_tail_sha256,
            full_sha256,
            total_parts: Some(total_parts),
            actor_id,
            actor_kind,
            purpose,
            namespace: non_empty(&metadata.namespace),
            business_tag: non_empty(&metadata.business_tag),
            trace_id: non_empty(&metadata.trace_id),
            metadata: direct_upload_metadata(metadata, app_id, &file_category),
            status: UploadSessionStatus::Pending,
            expires_at,
            created_at: now,
            updated_at: now,
            completion: None,
            staff_commits: Default::default(),
        };

        self.store_direct_session(
            ctx,
            store,
            object_repo,
            session,
            &object_key,
            command.is_some(),
        )
        .await
    }

    fn direct_upload_backends(&self) -> Result<(&UploadSessionStoreRef, &ObjectRepositoryRef)> {
        let store = self.upload_conversation_store.as_ref().ok_or_else(|| {
            flare_im_server_runtime::flare_err!(
                ErrorCode::ConfigurationError,
                "direct upload is not configured"
            )
        })?;
        let object_repo = self.object_repo.as_ref().ok_or_else(|| {
            flare_im_server_runtime::flare_err!(
                ErrorCode::ConfigurationError,
                "object storage is required for direct upload"
            )
        })?;
        Ok((store, object_repo))
    }

    async fn store_direct_session(
        &self,
        ctx: &Context,
        store: &UploadSessionStoreRef,
        object_repo: &ObjectRepositoryRef,
        session: UploadSession,
        object_key: &str,
        staff_command: bool,
    ) -> Result<DirectUploadSessionState> {
        if !staff_command {
            store.create_session(&session).await?;
            return Ok(self.direct_state_from_session(&session));
        }
        if store.create_staff_session(&session).await? {
            return Ok(self.direct_state_from_session(&session));
        }
        // A concurrent duplicate may have opened another multipart handle for the same key.
        // Abort only that losing handle. The selected session's staging object is untouched.
        if let Some(loser) = &session.storage_upload_id {
            object_repo
                .abort_multipart_upload(object_key, loser)
                .await?;
        }
        let existing = store
            .get_session(&session.upload_id)
            .await?
            .ok_or_else(|| Self::session_not_found(&session.upload_id))?;
        Self::authorize_upload_session(ctx, &existing)?;
        Ok(self.direct_state_from_session(&existing))
    }

    /// `(transport_kind, part_size, total_parts)` for a direct upload of `file_size` bytes.
    fn direct_transport_plan(
        &self,
        file_size: i64,
        desired_part_size: i64,
    ) -> (DirectUploadTransportKind, i64, u32) {
        let transport_kind = if file_size <= DIRECT_SINGLE_PUT_THRESHOLD_BYTES {
            DirectUploadTransportKind::SinglePut
        } else {
            DirectUploadTransportKind::MultipartPut
        };
        let part_size = if transport_kind == DirectUploadTransportKind::SinglePut {
            file_size.max(1)
        } else {
            desired_part_size
                .max(DIRECT_MULTIPART_MIN_PART_SIZE_BYTES)
                .min(
                    self.config
                        .max_chunk_size_bytes
                        .max(DIRECT_MULTIPART_MIN_PART_SIZE_BYTES),
                )
        };
        let total_parts = if transport_kind == DirectUploadTransportKind::SinglePut {
            1
        } else {
            ((file_size + part_size - 1) / part_size) as u32
        };
        (transport_kind, part_size, total_parts)
    }

    /// `(single_part_upload_url, storage_upload_id)`: a signed PUT for single uploads, a
    /// storage multipart upload otherwise.
    async fn open_direct_transport(
        &self,
        object_repo: &ObjectRepositoryRef,
        transport_kind: DirectUploadTransportKind,
        object_key: &str,
        mime_type: &str,
        file_size: i64,
        session_ttl: i64,
    ) -> Result<(Option<String>, Option<String>)> {
        if transport_kind == DirectUploadTransportKind::SinglePut {
            let url = object_repo
                .presign_put_object(
                    object_key,
                    mime_type,
                    file_size,
                    self.config.default_ttl.min(session_ttl).max(1),
                )
                .await?;
            return Ok((Some(url), None));
        }
        let upload_id = object_repo
            .create_multipart_upload(object_key, mime_type)
            .await?;
        Ok((None, Some(upload_id)))
    }

    #[instrument(skip(self, ctx), fields(
        request_id = %ctx.request_id(),
        trace_id = %ctx.trace_id(),
        upload_id = %upload_id,
    ))]
    pub async fn get_direct_upload_status(
        &self,
        ctx: &Context,
        upload_id: &str,
    ) -> Result<DirectUploadSessionState> {
        ctx.ensure_not_cancelled().map_err(map_context_error)?;
        let Some(store) = &self.upload_conversation_store else {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::ConfigurationError,
                "direct upload is not configured"
            ));
        };
        let session = store.get_session(upload_id).await?.ok_or_else(|| {
            flare_im_server_runtime::flare_err_details!(
                ErrorCode::MessageNotFound,
                "upload session not found",
                format!("upload_id={upload_id}")
            )
        })?;
        Self::authorize_upload_session(ctx, &session)?;
        self.ensure_direct_session(&session)?;
        Ok(self.direct_state_from_session(&session))
    }

    #[instrument(skip(self, ctx, part_numbers), fields(
        request_id = %ctx.request_id(),
        trace_id = %ctx.trace_id(),
        upload_id = %upload_id,
    ))]
    pub async fn presign_direct_upload_parts(
        &self,
        ctx: &Context,
        upload_id: &str,
        part_numbers: &[u32],
        expires_in: i64,
    ) -> Result<Vec<PresignedUploadPartUrl>> {
        ctx.ensure_not_cancelled().map_err(map_context_error)?;
        let Some(store) = &self.upload_conversation_store else {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::ConfigurationError,
                "direct upload is not configured"
            ));
        };
        let Some(object_repo) = &self.object_repo else {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::ConfigurationError,
                "object storage is required for direct upload"
            ));
        };
        let session = store.get_session(upload_id).await?.ok_or_else(|| {
            flare_im_server_runtime::flare_err_details!(
                ErrorCode::MessageNotFound,
                "upload session not found",
                format!("upload_id={upload_id}")
            )
        })?;
        Self::authorize_upload_session(ctx, &session)?;
        self.ensure_direct_session(&session)?;
        if session.transport_kind != Some(DirectUploadTransportKind::MultipartPut) {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::InvalidParameter,
                "presign parts is only valid for multipart direct upload"
            ));
        }
        let storage_upload_id = session.storage_upload_id.as_deref().ok_or_else(|| {
            flare_im_server_runtime::flare_err!(
                ErrorCode::InternalError,
                "storage_upload_id missing in direct upload session"
            )
        })?;
        let object_key = session.object_key.as_deref().ok_or_else(|| {
            flare_im_server_runtime::flare_err!(
                ErrorCode::InternalError,
                "object_key missing in direct upload session"
            )
        })?;
        let total_parts = session.total_parts.unwrap_or_default();

        let mut urls = Vec::with_capacity(part_numbers.len());
        for part_number in part_numbers {
            if *part_number == 0 || *part_number > total_parts {
                return Err(flare_im_server_runtime::flare_err_details!(
                    ErrorCode::InvalidParameter,
                    "part number out of range",
                    format!("part_number={} total_parts={}", part_number, total_parts)
                ));
            }
            // 每片的长度签进地址：除最后一片外都是 part_size，最后一片是余下的字节。
            let content_length = Self::direct_part_length(&session, *part_number)?;
            let url = object_repo
                .presign_upload_part(
                    object_key,
                    storage_upload_id,
                    *part_number,
                    content_length,
                    if expires_in > 0 {
                        expires_in
                    } else {
                        self.config.default_ttl
                    },
                )
                .await?;
            urls.push(PresignedUploadPartUrl {
                part_number: *part_number,
                upload_url: url,
                headers: HashMap::new(),
            });
        }
        Ok(urls)
    }

    #[instrument(skip(self, ctx, parts), fields(
        request_id = %ctx.request_id(),
        trace_id = %ctx.trace_id(),
        upload_id = %upload_id,
    ))]
    pub async fn commit_direct_upload_parts(
        &self,
        ctx: &Context,
        upload_id: &str,
        parts: &[UploadedPartRecord],
    ) -> Result<DirectUploadSessionState> {
        self.merge_direct_upload_parts(ctx, upload_id, parts, None)
            .await
    }

    pub(super) async fn merge_direct_upload_parts(
        &self,
        ctx: &Context,
        upload_id: &str,
        parts: &[UploadedPartRecord],
        staff: Option<&crate::domain::StaffMediaCommand>,
    ) -> Result<DirectUploadSessionState> {
        ctx.ensure_not_cancelled().map_err(map_context_error)?;
        let Some(store) = &self.upload_conversation_store else {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::ConfigurationError,
                "direct upload is not configured"
            ));
        };
        let session = store.get_session(upload_id).await?.ok_or_else(|| {
            flare_im_server_runtime::flare_err_details!(
                ErrorCode::MessageNotFound,
                "upload session not found",
                format!("upload_id={upload_id}")
            )
        })?;
        Self::authorize_upload_session(ctx, &session)?;
        self.ensure_direct_session(&session)?;
        let total_parts = session.total_parts.unwrap_or_default();
        for part in parts {
            if part.part_number == 0 || part.part_number > total_parts {
                return Err(flare_im_server_runtime::flare_err_details!(
                    ErrorCode::InvalidParameter,
                    "part number out of range",
                    format!(
                        "part_number={} total_parts={}",
                        part.part_number, total_parts
                    )
                ));
            }
            if part.etag.trim().is_empty() {
                return Err(flare_im_server_runtime::flare_err!(
                    ErrorCode::InvalidParameter,
                    "etag is required when committing uploaded part"
                ));
            }
        }
        // 在最新记录上合并分片并续期：同时到达的其他提交与完成的领取都不会被这次写入盖掉。
        let ttl = Duration::seconds(self.config.chunk_ttl_seconds.max(300));
        let session = store
            .update_session(upload_id, &|current| {
                Self::authorize_upload_session(ctx, current)?;
                if let Some(command) = staff
                    && let Some(receipt) = current.staff_commits.get(&command.key)
                {
                    if receipt.fingerprint != command.fingerprint {
                        return Err(staff_command_conflict());
                    }
                    return Ok(false);
                }
                let now = Utc::now();
                if current.expires_at < now {
                    return Err(Self::session_not_found(upload_id));
                }
                if staff.is_some() && current.status != UploadSessionStatus::Pending {
                    return Err(flare_im_server_runtime::flare_err!(
                        ErrorCode::InvalidParameter,
                        "upload session is no longer pending"
                    ));
                }
                if staff.is_some() && current.staff_commits.len() >= 1024 {
                    return Err(flare_im_server_runtime::flare_err!(
                        ErrorCode::ResourceExhausted,
                        "upload command limit exceeded"
                    ));
                }
                for part in parts {
                    current.merge_uploaded_part(part.clone());
                }
                if let Some(command) = staff {
                    current.staff_commits.insert(
                        command.key.clone(),
                        crate::domain::StaffUploadCommit {
                            fingerprint: command.fingerprint,
                            part_numbers: current
                                .uploaded_parts
                                .iter()
                                .map(|part| part.part_number)
                                .collect(),
                            uploaded_size: current.uploaded_size,
                        },
                    );
                }
                current.updated_at = now;
                current.expires_at = now + ttl;
                Ok(true)
            })
            .await?
            .ok_or_else(|| Self::session_not_found(upload_id))?;
        let mut state = self.direct_state_from_session(&session);
        if let Some(command) = staff {
            let saved = session.staff_commits.get(&command.key).ok_or_else(|| {
                flare_im_server_runtime::error::FlareError::system("missing upload receipt")
            })?;
            state.uploaded_size = saved.uploaded_size;
            state.uploaded_parts = saved
                .part_numbers
                .iter()
                .map(|part| UploadedPartRecord {
                    part_number: *part,
                    ..Default::default()
                })
                .collect();
        }
        Ok(state)
    }

    #[instrument(skip(self, ctx), fields(
        request_id = %ctx.request_id(),
        trace_id = %ctx.trace_id(),
        upload_id = %upload_id,
    ))]
    pub async fn complete_direct_upload(
        &self,
        ctx: &Context,
        upload_id: &str,
    ) -> Result<MediaFileMetadata> {
        self.complete_upload_as(ctx, upload_id, None).await
    }

    pub(super) async fn complete_upload_as(
        &self,
        ctx: &Context,
        upload_id: &str,
        staff: Option<&crate::domain::StaffMediaCommand>,
    ) -> Result<MediaFileMetadata> {
        ctx.ensure_not_cancelled().map_err(map_context_error)?;
        let (store, object_repo, mut session) =
            self.load_completable_session(ctx, upload_id).await?;

        let object_key = session.object_key.clone().ok_or_else(|| {
            flare_im_server_runtime::flare_err!(
                ErrorCode::InternalError,
                "object_key missing in session"
            )
        })?;
        let file_id = session
            .file_id
            .clone()
            .unwrap_or_else(|| session.upload_id.clone());
        let file_size = session.total_size.unwrap_or_default();

        // 完成可以重试：上一次已登记文件、只是没删掉会话（或答复丢了）时，原样答复已登记的
        // 文件，不再碰存储，也不重写登记（重写会把其间加上的引用计数清掉）。
        if let Some(registered) = self.load_registered_upload(ctx, &session, &file_id).await? {
            Self::finish_direct_session(store.as_ref(), &mut session).await;
            return Ok(registered);
        }

        let transport_kind = session
            .transport_kind
            .unwrap_or(DirectUploadTransportKind::SinglePut);
        Self::verify_direct_upload_written(
            object_repo,
            &session,
            transport_kind,
            &object_key,
            file_size,
        )
        .await?;

        // 领取完成并续期：合并与登记期间会话不会过期，回收任务领不到它，不会删掉正在合并的
        // 对象；同一会话的另一次完成在租期内得到可重试的拒绝，不会再合并、再登记一次。
        let claim = match self
            .claim_direct_completion(store.as_ref(), upload_id)
            .await
        {
            Ok(claim) => claim,
            // 另一次完成恰好在上面的检查之后登记完并结束了会话（会话已删除或已标为完成）：
            // 按已登记的文件答复，而不是报会话不存在。
            Err(err)
                if matches!(
                    err.code(),
                    Some(ErrorCode::MessageNotFound | ErrorCode::InvalidParameter)
                ) =>
            {
                if let Some(registered) =
                    self.load_registered_upload(ctx, &session, &file_id).await?
                {
                    return Ok(registered);
                }
                return Err(err);
            }
            Err(err) => return Err(err),
        };
        let mut session = claim.session.clone();

        let work = async {
            if transport_kind == DirectUploadTransportKind::MultipartPut {
                self.merge_direct_parts(store.as_ref(), &mut session, &object_key, file_size)
                    .await?;
            }
            let final_key = self.seal_admin_image_object(&session, &object_key).await?;
            let persisted = self
                .persist_direct_upload_metadata(
                    ctx, &session, &final_key, &file_id, file_size, staff,
                )
                .await;
            if (session.actor_kind == UploadActorKind::Staff
                || session.purpose == MediaPurpose::Avatar)
                && persisted.is_ok()
                && let Err(err) = object_repo.delete_object(&object_key).await
            {
                tracing::warn!(error = %err, "failed to remove administrative upload temporary object");
            }
            persisted
        };
        let outcome = self
            .hold_direct_completion(store.as_ref(), &claim, work)
            .await;
        match outcome {
            Ok(metadata) => {
                Self::finish_direct_session(store.as_ref(), &mut session).await;
                Ok(metadata)
            }
            Err(err) => {
                Self::release_direct_completion(store.as_ref(), &claim, &err).await;
                Err(err)
            }
        }
    }

    /// Direct upload stores plus the caller's session, which must still be completable.
    async fn load_completable_session(
        &self,
        ctx: &Context,
        upload_id: &str,
    ) -> Result<(&UploadSessionStoreRef, &ObjectRepositoryRef, UploadSession)> {
        let Some(store) = &self.upload_conversation_store else {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::ConfigurationError,
                "direct upload is not configured"
            ));
        };
        let Some(object_repo) = &self.object_repo else {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::ConfigurationError,
                "object storage is required for direct upload"
            ));
        };
        let session = store.get_session(upload_id).await?.ok_or_else(|| {
            flare_im_server_runtime::flare_err_details!(
                ErrorCode::MessageNotFound,
                "upload session not found",
                format!("upload_id={upload_id}")
            )
        })?;
        Self::authorize_upload_session(ctx, &session)?;
        self.ensure_direct_session(&session)?;
        if session.status == UploadSessionStatus::Aborted {
            // 大小不符被拒、对象又没删掉的分片会话：留给回收任务删对象，不能再完成。
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::InvalidParameter,
                "upload session is no longer active; start a new upload"
            ));
        }
        Ok((store, object_repo, session))
    }

    /// The file an earlier completion of `session` already registered, validated against it.
    async fn load_registered_upload(
        &self,
        ctx: &Context,
        session: &UploadSession,
        file_id: &str,
    ) -> Result<Option<MediaFileMetadata>> {
        if let Some(metadata_store) = &self.metadata_store
            && let Some(registered) = metadata_store.load_metadata(ctx, file_id).await?
        {
            Self::validate_registered_upload(session, &registered)?;
            return Ok(Some(registered));
        }
        Ok(None)
    }

    /// Completion checks that do not write the session.
    async fn verify_direct_upload_written(
        object_repo: &ObjectRepositoryRef,
        session: &UploadSession,
        transport_kind: DirectUploadTransportKind,
        object_key: &str,
        file_size: i64,
    ) -> Result<()> {
        // 先做不写会话的校验：单次 PUT 的对象已写入且大小与声明一致，分片会话已提交齐全部
        // 分片。通不过的完成不领取、不续期，反复调用也不能让会话一直续命。
        if transport_kind != DirectUploadTransportKind::SinglePut {
            return Self::ensure_all_parts_committed(session);
        }
        // 对象不存在：调用方还没按地址 PUT 就来完成，是调用方错误。声明大小为 0 的上传
        // 写入 0 字节对象即可完成，与经 Media 中转的上传一致；其余大小由下面核对。
        let stat = object_repo.stat_object(object_key).await?.ok_or_else(|| {
            flare_im_server_runtime::flare_err!(
                ErrorCode::InvalidParameter,
                "single put object is missing; upload it before completing"
            )
        })?;
        // 地址已签了长度；存储不校验 signed headers 时这里兜底。删掉写错的对象，
        // 会话保留，调用方可以在地址有效期内按声明大小重传。删除失败不改变答复：
        // 会话未完成、文件未登记，对象由回收任务在会话过期后删除。
        if let Err(err) = Self::ensure_declared_size(&stat, file_size) {
            if let Err(delete_err) = object_repo.delete_object(object_key).await {
                tracing::warn!(
                    error = %delete_err,
                    "failed to delete a single put object of the wrong size; reclaim will retry"
                );
            }
            return Err(err);
        }
        Ok(())
    }

    #[instrument(skip(self, ctx), fields(
        request_id = %ctx.request_id(),
        trace_id = %ctx.trace_id(),
        upload_id = %upload_id,
    ))]
    pub async fn abort_direct_upload(&self, ctx: &Context, upload_id: &str) -> Result<()> {
        ctx.ensure_not_cancelled().map_err(map_context_error)?;
        let Some(store) = &self.upload_conversation_store else {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::ConfigurationError,
                "direct upload is not configured"
            ));
        };

        if let Some(mut session) = store.get_session(upload_id).await? {
            Self::authorize_upload_session(ctx, &session)?;
            self.ensure_direct_session(&session)?;
            if session.actor_kind == UploadActorKind::Staff {
                let claimed = store
                    .update_session(upload_id, &|current| {
                        Self::authorize_upload_session(ctx, current)?;
                        if current
                            .completion
                            .as_ref()
                            .is_some_and(|claim| claim.lease_until > Utc::now())
                        {
                            return Err(flare_im_server_runtime::flare_err!(
                                ErrorCode::ServiceUnavailable,
                                "upload completion is in progress; retry abort later"
                            ));
                        }
                        current.status = UploadSessionStatus::Aborted;
                        current.updated_at = Utc::now();
                        Ok(true)
                    })
                    .await?;
                if let Some(claimed) = claimed {
                    self.release_upload_resources(&claimed).await?;
                }
                return Ok(());
            }
            // 中止也要释放存储侧资源：分片上传 abort，单次 PUT 已写入的对象删除。
            // 释放失败不挡中止，会话记录随后删除，残留由存储侧生命周期规则兜底。
            if let Err(err) = self.release_upload_resources(&session).await {
                tracing::warn!(error = %err, "failed to release aborted direct upload resources");
            }
            session.status = UploadSessionStatus::Aborted;
            session.updated_at = Utc::now();
            store.upsert_session(&session).await.ok();
        }

        store.delete_session(upload_id).await.ok();
        Ok(())
    }
}

/// 把分片会话标为中止的写入次数上限（含第一次）。
pub(super) const ABORT_MARK_ATTEMPTS: u32 = 3;

/// 一次直传完成的领取租期：领取者中途退出（不再续租）时，这么久之后另一次完成才能领取。
/// 合并与登记期间每过租期的五分之一续租一次，超大分片合并比租期长也不会被另一次完成
/// 领走（见 [`MediaService::hold_direct_completion`]）。
pub(super) const DIRECT_COMPLETION_LEASE_SECONDS: i64 = 300;

mod completion;

fn direct_upload_object_key(
    object_repo: &ObjectRepositoryRef,
    metadata: &UploadFileSpec,
    app_id: &str,
    file_id: &str,
    file_category: &str,
    actor: UploadActorKind,
    purpose: MediaPurpose,
) -> String {
    let key = object_repo.build_object_key_for(app_id, file_id, &metadata.file_name, file_category);
    let key = if actor == UploadActorKind::User && purpose == MediaPurpose::Avatar {
        format!("{}/{key}", crate::domain::PUBLIC_AVATAR_OBJECT_PREFIX)
    } else {
        key
    };
    if actor == UploadActorKind::Staff || purpose == MediaPurpose::Avatar {
        format!("staging/{key}")
    } else {
        key
    }
}

fn direct_upload_metadata(
    metadata: &UploadFileSpec,
    app_id: &str,
    file_category: &str,
) -> std::collections::HashMap<String, String> {
    let mut pairs = metadata.metadata.clone();
    pairs.insert("app_id".to_owned(), app_id.to_owned());
    pairs
        .entry(FILE_CATEGORY_METADATA_KEY.to_owned())
        .or_insert_with(|| file_category.to_owned());
    pairs
}

fn non_empty(value: &str) -> Option<String> {
    if value.is_empty() {
        None
    } else {
        Some(value.to_string())
    }
}
