//! 同步快照：会话列表首屏，合并会话行与最新消息。

use super::*;

impl<I> SyncOrchestrationHandler<I>
where
    I: ConversationSyncPort
        + StorageReadPort
        + ConversationEventReadPort
        + ConversationVersionIndexPort
        + Send
        + Sync,
{
    pub async fn get_sync_snapshot(
        &self,
        ctx: &Ctx,
        user_id: &str,
        req: SyncSnapshotSync,
    ) -> Result<SyncSnapshotOutcome, FlareError> {
        let started = std::time::Instant::now();
        let message_limit = clamp_messages_per_conversation(req.messages_per_conversation);
        debug!(
            user_id = %user_id,
            include_conversations = req.include_conversations,
            include_deleted = req.include_deleted,
            requested_conversation_count = req.conversation_ids.len(),
            messages_per_conversation = message_limit,
            snapshot_cursor = %req.snapshot_cursor,
            intent = ?SyncIntent::InitialBootstrap,
            "get_sync_snapshot (初始化/分页快照)"
        );

        // 分页游标只解析一次（过滤边界与分页共用同一份）。
        let page_cursor = parse_snapshot_cursor(&req.snapshot_cursor);
        // 存储层增量过滤：仅 **ASC 列表续拉**（warm 增量，cursor 非空）传边界——
        // DESC（冷启 bundle）与定向 conversation_ids 快照需要全集，不过滤。
        // 边界取 cursor_ms - 1：分页元组过滤是 (ms,cid) > (cursor_ms,cid)，同毫秒不同 cid
        // 的行仍可入页，-1 保证存储层返回的是元组过滤结果的超集（绝不欠拉）。
        let updated_after_ms = (req.conversation_ids.is_empty() && !req.newest_first)
            .then(|| {
                page_cursor
                    .as_ref()
                    .map(|(ms, _)| ms.saturating_sub(1).max(0))
            })
            .flatten()
            .unwrap_or(0);

        // 续拉页（cursor 非空）在 TTL 内复用同一份 bootstrap 快照：
        // 消灭"每页全量 bootstrap"的 DB 放大，并让同一分页序列看到一致数据集。
        // 第 1 页（cursor 为空）恒新鲜并回填缓存。缓存按"超集规则"服务（见 BootstrapPageCache）。
        let tenant_id = snapshot_tenant(ctx)?;
        let is_continuation_page = !req.snapshot_cursor.trim().is_empty();
        let cached = if is_continuation_page {
            self.bootstrap_page_cache
                .get(&tenant_id, user_id, updated_after_ms)
        } else {
            None
        };
        let from_page_cache = cached.is_some();
        let conv_resp = match cached {
            Some(cached) => cached,
            None => {
                let resp = std::sync::Arc::new(
                    self.infra
                        .conversation_bootstrap(
                            ctx,
                            ConversationBootstrapRequest {
                                client_cursor_map: Default::default(),
                                include_recent_messages: false,
                                recent_message_limit: 0,
                                device_id: String::new(),
                                device_platform: String::new(),
                                updated_after_ms,
                                max_conversations: SNAPSHOT_BOOTSTRAP_MAX_CONVERSATIONS,
                            },
                        )
                        .await?,
                );
                self.bootstrap_page_cache
                    .put(&tenant_id, user_id, updated_after_ms, resp.clone());
                resp
            }
        };

        debug!(
            user_id = %user_id,
            conversation_bootstrap_count = conv_resp.conversations.len(),
            from_page_cache,
            "conversation bootstrap returned"
        );

        let filter_set: Option<HashSet<&str>> = if req.conversation_ids.is_empty() {
            None
        } else {
            Some(req.conversation_ids.iter().map(String::as_str).collect())
        };

        // 引用级筛选/去重/排序/分页——bootstrap 摘要（draft/preview/成员预览等大字段）
        // 只在**最终页**克隆一次；缓存命中时续拉页不再为全账号做 K×N 克隆 + K 次全量排序开销以外的复制。
        let mut candidate_index: HashMap<&str, &_> = HashMap::new();
        let mut filtered_out = 0usize;
        for bootstrap in conv_resp.conversations.iter() {
            if !valid_sync_conversation_id(&bootstrap.conversation_id) {
                filtered_out += 1;
                warn!(
                    conversation_id = %bootstrap.conversation_id,
                    "drop invalid conversation summary during sync snapshot"
                );
                continue;
            }
            if let Some(set) = &filter_set
                && !set.contains(bootstrap.conversation_id.as_str())
            {
                filtered_out += 1;
                continue;
            }
            candidate_index.insert(bootstrap.conversation_id.as_str(), bootstrap);
        }

        // 页大小与每会话消息数正交（旧实现复用 messages_per_conversation 双重语义）。
        // conversation_page_limit=0 → 沿用 messages_per_conversation 派生的旧默认。
        let page_limit = if req.conversation_page_limit > 0 {
            req.conversation_page_limit
        } else {
            req.messages_per_conversation
                .max(crate::domain::model::MIN_SNAPSHOT_PAGE_SIZE)
        }
        .max(crate::domain::model::MIN_SNAPSHOT_PAGE_SIZE) as usize;
        debug!(
            user_id = %user_id,
            merged_conversation_count = candidate_index.len(),
            filtered_out,
            page_limit,
            parsed_cursor = ?page_cursor,
            "snapshot merge completed"
        );

        let mut sorted: Vec<(i64, &str)> = candidate_index
            .values()
            .map(|b| (b.updated_at, b.conversation_id.as_str()))
            .collect();
        if req.newest_first {
            // I6 冷启 bundle：按活跃度降序，首屏 top-N 先到。
            sorted.sort_by(|a, b| b.cmp(a));
        } else {
            sorted.sort();
        }

        let page_keys: Vec<(i64, &str)> = match &page_cursor {
            Some((cursor_ms, cursor_cid)) => {
                let boundary = (*cursor_ms, cursor_cid.as_str());
                sorted
                    .into_iter()
                    .filter(|key| {
                        if req.newest_first {
                            *key < boundary
                        } else {
                            *key > boundary
                        }
                    })
                    .collect()
            }
            None => sorted,
        };

        let has_more = page_keys.len() > page_limit;
        // I6：只要本页有行就返回行水位游标（旧行为 !has_more 时返回空 → 上层回显旧游标 →
        // 客户端游标永不前进 → 每次热启/重连全量拉列表）。页空时保持空串，上层回显客户端游标。
        let next_cursor = page_keys
            .iter()
            .take(page_limit)
            .next_back()
            .map(|(ms, cid)| build_snapshot_cursor(*ms, cid))
            .unwrap_or_default();

        // 只克隆最终页的 bootstrap 行。
        let mut page: Vec<MergedSnapshotRow> = page_keys
            .into_iter()
            .take(page_limit)
            .filter_map(|(_, cid)| candidate_index.get(cid).copied())
            .map(|bootstrap| {
                let max_seq = bootstrap.max_conversation_seq as i64;
                MergedSnapshotRow {
                    row: SnapshotConversationRow {
                        conversation_id: bootstrap.conversation_id.clone(),
                        messages: Vec::new(),
                        last_conversation_seq: max_seq.max(0) as u64,
                        last_message_at: bootstrap.updated_at,
                        unread_count: (bootstrap.unread_count as i32).max(0),
                        last_read_seq: bootstrap.last_read_seq,
                        summary: None,
                    },
                    bootstrap: bootstrap.clone(),
                }
            })
            .collect();

        // 消息只为最终页内会话查询（分页裁剪后）：批量窗口一次 RPC 取整页
        //（替代逐会话 buffered(8) 的 N 次存储往返）。
        if message_limit > 0 {
            let mut index_by_id: HashMap<String, usize> = page
                .iter()
                .enumerate()
                .map(|(idx, m)| (m.row.conversation_id.clone(), idx))
                .collect();
            let query_targets: Vec<(String, i64)> = page
                .iter()
                .filter(|m| m.bootstrap.max_conversation_seq as i64 > 0)
                .map(|m| (m.row.conversation_id.clone(), 0))
                .collect();
            if !query_targets.is_empty() {
                trace!(
                    user_id = %user_id,
                    conversations = query_targets.len(),
                    limit = message_limit,
                    "querying message windows for snapshot page"
                );
                let windows = self
                    .infra
                    .query_conversations_message_windows(
                        ctx,
                        &query_targets,
                        message_limit,
                        true,
                        user_id,
                    )
                    .await?;
                for (conversation_id, messages, last_seq) in windows {
                    let Some(idx) = index_by_id.remove(&conversation_id) else {
                        continue;
                    };
                    let m = &mut page[idx];
                    m.row.messages = messages;
                    if last_seq > 0 {
                        m.row.last_conversation_seq = last_seq as u64;
                    }
                    if m.row.last_message_at <= 0 {
                        m.row.last_message_at = m
                            .row
                            .messages
                            .iter()
                            .map(|msg| msg.created_at)
                            .max()
                            .unwrap_or_default();
                    }
                }
            }
        }

        let mut routing = Vec::with_capacity(page.len());
        let conversations: Vec<SnapshotConversationRow> = page
            .into_iter()
            .map(|m| {
                let hint = ConversationSyncRoutingHint {
                    channel_id: m.bootstrap.channel_id.clone(),
                    conversation_type: conversation_type_from_summary(
                        &m.bootstrap.conversation_type,
                    ),
                    peer_read_seq: m
                        .bootstrap
                        .attributes
                        .get("peer_read_seq")
                        .and_then(|v| v.parse::<u64>().ok())
                        .unwrap_or_default(),
                    participant_version: m.bootstrap.participant_version,
                    member_preview: m.bootstrap.member_preview.clone(),
                    is_muted: m.bootstrap.is_muted,
                    is_mention_only: m.bootstrap.is_mention_only,
                    notify_all: m.bootstrap.notify_all,
                    is_pinned: m.bootstrap.is_pinned,
                    is_archived: m.bootstrap.is_archived,
                    user_settings_version: m.bootstrap.user_settings_version,
                    draft: m.bootstrap.draft.clone(),
                    visible_after_conversation_seq: m.bootstrap.visible_after_conversation_seq,
                };
                let mut row = m.row;
                if req.include_conversations {
                    // I6 冷启 bundle：行内内嵌完整摘要，客户端一次 RPC 同得摘要+首页消息。
                    row.summary = Some(snapshot_row_to_summary(&row, &hint));
                }
                routing.push(hint);
                row
            })
            .collect();

        let snapshot_version = snapshot_global_seq(&conversations);
        let snapshot_at = conversations
            .iter()
            .map(|i| i.last_message_at)
            .max()
            .unwrap_or_default();

        debug!(
            user_id = %user_id,
            page_conversation_count = conversations.len(),
            snapshot_version,
            has_more,
            next_cursor = %next_cursor,
            elapsed_ms = started.elapsed().as_millis(),
            "sync snapshot response prepared"
        );

        Ok(SyncSnapshotOutcome {
            res: SyncSnapshotSyncRes {
                conversations,
                snapshot_version: snapshot_version.max(0) as u64,
                snapshot_at,
                next_cursor,
                has_more,
            },
            routing,
        })
    }
}
