//! 同步快照：会话列表首屏，合并会话行与最新消息。

use super::*;
use flare_grpc_proto::conversation::ConversationBootstrapResponse;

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
        let updated_after_ms = snapshot_updated_after_ms(&req, page_cursor.as_ref());

        // 续拉页（cursor 非空）在 TTL 内复用同一份 bootstrap 快照：
        // 消灭"每页全量 bootstrap"的 DB 放大，并让同一分页序列看到一致数据集。
        // 第 1 页（cursor 为空）恒新鲜并回填缓存。缓存按"超集规则"服务（见 BootstrapPageCache）。
        let tenant_id = snapshot_tenant(ctx)?;
        let is_continuation_page = !req.snapshot_cursor.trim().is_empty();
        let (conv_resp, from_page_cache) = self
            .snapshot_bootstrap_source(
                ctx,
                &tenant_id,
                user_id,
                updated_after_ms,
                is_continuation_page,
            )
            .await?;

        debug!(
            user_id = %user_id,
            conversation_bootstrap_count = conv_resp.conversations.len(),
            from_page_cache,
            "conversation bootstrap returned"
        );

        // 引用级筛选/去重/排序/分页——bootstrap 摘要（draft/preview/成员预览等大字段）
        // 只在**最终页**克隆一次；缓存命中时续拉页不再为全账号做 K×N 克隆 + K 次全量排序开销以外的复制。
        let (candidate_index, filtered_out) =
            snapshot_candidates(&conv_resp.conversations, &req.conversation_ids);

        // 页大小与每会话消息数正交（旧实现复用 messages_per_conversation 双重语义）。
        // conversation_page_limit=0 → 沿用 messages_per_conversation 派生的旧默认。
        let page_limit = snapshot_page_limit(&req);
        debug!(
            user_id = %user_id,
            merged_conversation_count = candidate_index.len(),
            filtered_out,
            page_limit,
            parsed_cursor = ?page_cursor,
            "snapshot merge completed"
        );

        let page_keys = snapshot_page_keys(&candidate_index, req.newest_first, &page_cursor);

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
            .map(merged_row_from_bootstrap)
            .collect();

        // 消息只为最终页内会话查询（分页裁剪后）：批量窗口一次 RPC 取整页
        //（替代逐会话 buffered(8) 的 N 次存储往返）。
        if message_limit > 0 {
            self.fill_snapshot_message_windows(ctx, user_id, &mut page, message_limit)
                .await?;
        }

        let (conversations, routing) = snapshot_rows_with_routing(page, req.include_conversations);

        let snapshot_version =
            snapshot_global_seq(conversations.iter().map(|c| c.last_conversation_seq));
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

    /// 续拉页（cursor 非空）在 TTL 内复用同一份 bootstrap 快照；第 1 页恒新鲜并回填缓存。
    /// 返回 (bootstrap 响应, 是否命中页缓存)。
    async fn snapshot_bootstrap_source(
        &self,
        ctx: &Ctx,
        tenant_id: &str,
        user_id: &str,
        updated_after_ms: i64,
        is_continuation_page: bool,
    ) -> Result<(Arc<ConversationBootstrapResponse>, bool), FlareError> {
        let cached = if is_continuation_page {
            self.bootstrap_page_cache
                .get(tenant_id, user_id, updated_after_ms)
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
                    .put(tenant_id, user_id, updated_after_ms, resp.clone());
                resp
            }
        };
        Ok((conv_resp, from_page_cache))
    }

    /// 批量窗口一次 RPC 取整页消息，回填行内消息、末位 seq 与最后消息时间。
    async fn fill_snapshot_message_windows(
        &self,
        ctx: &Ctx,
        user_id: &str,
        page: &mut [MergedSnapshotRow],
        message_limit: i32,
    ) -> Result<(), FlareError> {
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
        Ok(())
    }
}

fn merged_row_from_bootstrap(bootstrap: &ConversationSummary) -> MergedSnapshotRow {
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
}

fn routing_hint_from_bootstrap(bootstrap: &ConversationSummary) -> ConversationSyncRoutingHint {
    ConversationSyncRoutingHint {
        channel_id: bootstrap.channel_id.clone(),
        conversation_type: conversation_type_from_summary(&bootstrap.conversation_type),
        peer_read_seq: bootstrap
            .attributes
            .get("peer_read_seq")
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or_default(),
        participant_version: bootstrap.participant_version,
        member_preview: bootstrap.member_preview.clone(),
        is_muted: bootstrap.is_muted,
        is_mention_only: bootstrap.is_mention_only,
        notify_all: bootstrap.notify_all,
        is_pinned: bootstrap.is_pinned,
        is_archived: bootstrap.is_archived,
        user_settings_version: bootstrap.user_settings_version,
        draft: bootstrap.draft.clone(),
        visible_after_conversation_seq: bootstrap.visible_after_conversation_seq,
    }
}

/// 丢掉非法会话 ID，并按请求的 conversation_ids（非空时）筛选；返回 (候选索引, 被筛掉的行数)。
fn snapshot_candidates<'a>(
    conversations: &'a [ConversationSummary],
    conversation_ids: &[String],
) -> (HashMap<&'a str, &'a ConversationSummary>, usize) {
    let filter_set: Option<HashSet<&str>> = if conversation_ids.is_empty() {
        None
    } else {
        Some(conversation_ids.iter().map(String::as_str).collect())
    };

    // 引用级筛选/去重/排序/分页——bootstrap 摘要（draft/preview/成员预览等大字段）
    // 只在**最终页**克隆一次；缓存命中时续拉页不再为全账号做 K×N 克隆 + K 次全量排序开销以外的复制。
    let mut candidate_index: HashMap<&'a str, &'a ConversationSummary> = HashMap::new();
    let mut filtered_out = 0usize;
    for bootstrap in conversations.iter() {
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
    (candidate_index, filtered_out)
}

/// 按 (updated_at, conversation_id) 排序后从游标之后取键；`newest_first` 为降序。
fn snapshot_page_keys<'a>(
    candidate_index: &HashMap<&'a str, &'a ConversationSummary>,
    newest_first: bool,
    page_cursor: &Option<(i64, String)>,
) -> Vec<(i64, &'a str)> {
    let mut sorted: Vec<(i64, &'a str)> = candidate_index
        .values()
        .map(|b| (b.updated_at, b.conversation_id.as_str()))
        .collect();
    if newest_first {
        // I6 冷启 bundle：按活跃度降序，首屏 top-N 先到。
        sorted.sort_by(|a, b| b.cmp(a));
    } else {
        sorted.sort();
    }

    match page_cursor {
        Some((cursor_ms, cursor_cid)) => {
            let boundary = (*cursor_ms, cursor_cid.as_str());
            sorted
                .into_iter()
                .filter(|key| {
                    if newest_first {
                        *key < boundary
                    } else {
                        *key > boundary
                    }
                })
                .collect()
        }
        None => sorted,
    }
}

/// 页大小与每会话消息数正交；`conversation_page_limit=0` 沿用 messages_per_conversation 派生的旧默认。
fn snapshot_page_limit(req: &SyncSnapshotSync) -> usize {
    if req.conversation_page_limit > 0 {
        req.conversation_page_limit
    } else {
        req.messages_per_conversation
            .max(crate::domain::model::MIN_SNAPSHOT_PAGE_SIZE)
    }
    .max(crate::domain::model::MIN_SNAPSHOT_PAGE_SIZE) as usize
}

/// 最终页行与对应的路由提示；`include_conversations` 时行内嵌完整摘要。
fn snapshot_rows_with_routing(
    page: Vec<MergedSnapshotRow>,
    include_conversations: bool,
) -> (
    Vec<SnapshotConversationRow>,
    Vec<ConversationSyncRoutingHint>,
) {
    let mut routing = Vec::with_capacity(page.len());
    let conversations: Vec<SnapshotConversationRow> = page
        .into_iter()
        .map(|m| {
            let hint = routing_hint_from_bootstrap(&m.bootstrap);
            let mut row = m.row;
            if include_conversations {
                // I6 冷启 bundle：行内内嵌完整摘要，客户端一次 RPC 同得摘要+首页消息。
                row.summary = Some(snapshot_row_to_summary(&row, &hint));
            }
            routing.push(hint);
            row
        })
        .collect();
    (conversations, routing)
}

/// 存储层增量过滤：仅 **ASC 列表续拉**（warm 增量，cursor 非空）传边界——
/// DESC（冷启 bundle）与定向 conversation_ids 快照需要全集，不过滤。
/// 边界取 cursor_ms - 1：分页元组过滤是 (ms,cid) > (cursor_ms,cid)，同毫秒不同 cid
/// 的行仍可入页，-1 保证存储层返回的是元组过滤结果的超集（绝不欠拉）。
fn snapshot_updated_after_ms(req: &SyncSnapshotSync, page_cursor: Option<&(i64, String)>) -> i64 {
    (req.conversation_ids.is_empty() && !req.newest_first)
        .then(|| page_cursor.map(|(ms, _)| ms.saturating_sub(1).max(0)))
        .flatten()
        .unwrap_or(0)
}
