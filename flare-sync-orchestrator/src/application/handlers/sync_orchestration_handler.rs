//! 同步编排应用服务：组合 Conversation + Storage +（可选）事件读端口，落实初始化/离线/增量策略。
//!
//! 入口收 [`SyncRequest`]、回 [`SyncReply`]；客户端 Sync 协议（gRPC `ExecuteSync` 与 DATA 信道一致）的编解码在 interface。

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use flare_grpc_proto::conversation::{
    ConversationBootstrapRequest, ListConversationParticipantsRequest,
    UpdateConversationUserSettingsRequest, UpdateCursorRequest,
};
use flare_im_core_contracts::Ctx;
use flare_im_core_contracts::tenant::normalize_optional_tenant_id;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, FlareError};
use flare_proto::Message;
use tracing::{debug, trace, warn};

use crate::application::commands::sync::{
    ConversationUserSettingsPatch, EnsureConversationCommand, UpdateSyncCursorCommand,
    UserNotificationSettingsPatch,
};
use crate::application::error::require_nonempty_conversation_id;
use crate::application::queries::sync::{
    ConversationDetailQuery, ConversationListPage, ConversationListQuery, ConversationMessagesPage,
    ConversationSummaryView, EnsureConversationResult, EventReplayPreset, EventReplayQuery,
    EventReplayResult, EventWindow, MessagePreview, MultiConversationPage, MultiConversationQuery,
    ParticipantsQuery, RecoveryHint, SingleConversationQuery, SnapshotConversationRow,
    SnapshotQuery, StaleContext, SyncCursorQuery, SyncCursorResult, SyncHints, SyncItem,
    SyncItemPayload, SyncReply, SyncRequest, SyncSnapshot,
};
use crate::domain::model::{
    BootstrapConversation, MAX_MULTI_SYNC_CONVERSATIONS, Participant, ParticipantPage, SyncCursor,
    SyncIntent, clamp_messages_per_conversation, clamp_query_events_limit,
    normalize_query_event_types,
};
use crate::domain::ports::{
    BootstrapPageCache, ConversationEventReadPort, ConversationSyncPort,
    ConversationVersionIndexPort, MemorySyncCursorCache, StorageReadPort, SyncCursorCachePort,
};
use crate::domain::service::{
    build_snapshot_cursor, max_seq_from_events, parse_snapshot_cursor, snapshot_global_seq,
};
use futures::stream::{StreamExt, TryStreamExt};

mod sync_items;
use sync_items::*;
mod summary_rows;
use summary_rows::*;
mod event_replay;
use event_replay::*;
mod settings;
mod snapshot;

/// 批内/页内会话级存储查询的保序有界并发（J1）：延迟从 Σ(单查) 降到 ≈max(单查)×⌈N/并发⌉，
/// 并发上限护住存储连接池。`multi_conversation_sync` 与 `get_sync_snapshot` 共用。
const MULTI_SYNC_QUERY_CONCURRENCY: usize = 8;

/// 快照分页的 bootstrap 拉取上限：分页在编排层完成，须一次拿到大账号全集
/// （conversation 服务默认保守截 100 会让 >100 会话账号的其余会话永远不经列表同步下发）；
/// 受 conversation 侧硬上限共同钳制。
const SNAPSHOT_BOOTSTRAP_MAX_CONVERSATIONS: i32 = 5_000;

/// 与 `SyncSnapshot.conversations` 逐行对齐，来自 ConversationBootstrap 摘要（单聊 `channel_id` 等对端路由）
#[derive(Clone, Default)]
struct ConversationSyncRoutingHint {
    channel_id: String,
    conversation_type: i32,
    peer_read_seq: u64,
    participant_version: u64,
    member_preview: Vec<Participant>,
    is_muted: bool,
    is_mention_only: Option<bool>,
    notify_all: Option<bool>,
    is_pinned: bool,
    is_archived: bool,
    user_settings_version: u64,
    draft: String,
    visible_after_conversation_seq: u64,
}

pub struct SyncSnapshotOutcome {
    pub res: SyncSnapshot,
    routing: Vec<ConversationSyncRoutingHint>,
}

struct MergedSnapshotRow {
    row: SnapshotConversationRow,
    bootstrap: BootstrapConversation,
}

pub struct SyncOrchestrationHandler<I>
where
    I: ConversationSyncPort
        + StorageReadPort
        + ConversationEventReadPort
        + ConversationVersionIndexPort
        + Send
        + Sync,
{
    infra: Arc<I>,
    cursor_cache: Arc<MemorySyncCursorCache>,
    /// 分页续拉专用 bootstrap 快照缓存（见 [`BootstrapPageCache`]）。
    bootstrap_page_cache: BootstrapPageCache,
}

impl<I> SyncOrchestrationHandler<I>
where
    I: ConversationSyncPort
        + StorageReadPort
        + ConversationEventReadPort
        + ConversationVersionIndexPort
        + Send
        + Sync,
{
    pub fn new(infra: Arc<I>, cursor_cache: Arc<MemorySyncCursorCache>) -> Self {
        Self {
            infra,
            cursor_cache,
            bootstrap_page_cache: BootstrapPageCache::new(),
        }
    }

    /// 统一入口：同步请求 → 编排逻辑 → 同步结果。失败返回 `FlareError`；gRPC 层用 `IntoGrpc` 转为 `tonic::Status`（与 media 等服务一致）。
    pub async fn execute_sync(
        &self,
        ctx: &Ctx,
        user_id: &str,
        request: SyncRequest,
    ) -> Result<SyncReply, FlareError> {
        Ok(match request {
            SyncRequest::SingleConversation(req) => SyncReply::SingleConversation(
                self.single_conversation_sync(ctx, user_id, req).await?,
            ),
            SyncRequest::MultiConversation(req) => {
                SyncReply::MultiConversation(self.multi_conversation_sync(ctx, user_id, req).await?)
            }
            SyncRequest::Conversations(req) => {
                SyncReply::Conversations(self.conversations_sync(ctx, user_id, req).await?)
            }
            SyncRequest::ConversationDetail(req) => SyncReply::ConversationDetail(
                self.conversation_detail_sync(ctx, user_id, req).await?,
            ),
            SyncRequest::QueryEvents(req) => {
                SyncReply::QueryEvents(self.query_events_sync(ctx, user_id, req).await?)
            }
            SyncRequest::GetSyncCursor(req) => {
                SyncReply::GetSyncCursor(self.get_sync_cursor_sync(ctx, user_id, req).await?)
            }
            SyncRequest::UpdateSyncCursor(req) => {
                SyncReply::UpdateSyncCursor(self.update_sync_cursor_sync(ctx, user_id, req).await?)
            }
            SyncRequest::ConversationUserSettings(req) => SyncReply::ConversationUserSettings(
                self.conversation_user_settings_sync(ctx, user_id, req)
                    .await?,
            ),
            SyncRequest::EventStreamAck => SyncReply::EventStreamAck,
            SyncRequest::SyncSnapshot(req) => {
                SyncReply::SyncSnapshot(self.get_sync_snapshot(ctx, user_id, req).await?.res)
            }
            SyncRequest::ConversationParticipants(req) => SyncReply::ConversationParticipants(
                self.conversation_participants_sync(ctx, req).await?,
            ),
            SyncRequest::EnsureConversation(req) => SyncReply::EnsureConversation(
                self.ensure_conversation_sync(ctx, user_id, req).await?,
            ),
            SyncRequest::UserNotificationSettings(req) => SyncReply::UserNotificationSettings(
                self.user_notification_settings_sync(ctx, user_id, req)
                    .await?,
            ),
            SyncRequest::GetUserNotificationSettings => SyncReply::GetUserNotificationSettings(
                self.get_user_notification_settings_sync(ctx, user_id)
                    .await?,
            ),
        })
    }

    async fn single_conversation_sync(
        &self,
        ctx: &Ctx,
        user_id: &str,
        req: SingleConversationQuery,
    ) -> Result<ConversationMessagesPage, FlareError> {
        let conversation_id = req.conversation_id;
        require_nonempty_conversation_id(&conversation_id)?;
        let virtual_inbox = self
            .authorize_conversation_sync_read(ctx, user_id, &conversation_id)
            .await?;
        if virtual_inbox {
            // Business ephemeral inboxes have neither participants nor durable history/seq.
            // Ownership is explicit in the namespace; never query a physical conversation.
            return Ok(ConversationMessagesPage {
                conversation_id,
                ..Default::default()
            });
        }
        let limit = req.limit.clamp(1, 500);
        let requested_after_seq = req.after_conversation_seq;
        // 历史回溯：方向由 proto 显式字段表达（替代旧 "before:" 字符串游标约定）。
        if req.before_conversation_seq > 0 {
            let before_seq = req.before_conversation_seq;
            let (mut messages, _storage_last_seq) = self
                .infra
                .query_messages_by_seq(
                    ctx,
                    &conversation_id,
                    0,
                    before_seq as i64,
                    limit + 1,
                    user_id,
                )
                .await?;
            let has_more = messages.len() as i32 > limit;
            if has_more {
                let limit = limit as usize;
                let overflow = messages.len().saturating_sub(limit);
                messages.drain(0..overflow);
            }
            let page = build_backfill_sync_items(messages, has_more)?;
            return Ok(page.into_page(conversation_id));
        }
        let head_max_seq = self
            .conversation_head_max_seq(ctx, &conversation_id, requested_after_seq as i64)
            .await;
        let cold_start_tail_after_seq = cold_start_tail_after_seq(
            requested_after_seq,
            req.cursor.as_str(),
            head_max_seq,
            limit,
        );
        let query_after_seq = cold_start_tail_after_seq.unwrap_or(requested_after_seq);
        // `after_conversation_seq`：客户端本地已应用的最后 conversation_seq。
        let (messages, _storage_last_seq) = self
            .infra
            .query_messages_by_seq(
                ctx,
                &conversation_id,
                query_after_seq as i64,
                0,
                limit + 1,
                user_id,
            )
            .await?;
        let page = if cold_start_tail_after_seq.is_some() {
            build_tail_sync_items(messages, head_max_seq as u64)?
        } else {
            build_contiguous_sync_items(
                &conversation_id,
                requested_after_seq,
                limit as usize,
                messages,
                head_max_seq as u64,
            )?
        };
        Ok(page.into_page(conversation_id))
    }

    /// Authorize before any message/head read. Conversation detail is the existing
    /// tenant-scoped participant authorization boundary (including retained history
    /// participants); Reader still owns its visible_from_seq/history predicates.
    /// Returns true only for the authenticated user's virtual ephemeral inbox.
    async fn authorize_conversation_sync_read(
        &self,
        ctx: &Ctx,
        user_id: &str,
        conversation_id: &str,
    ) -> Result<bool, FlareError> {
        snapshot_tenant(ctx)?;
        let authenticated_user = ctx
            .user_id()
            .filter(|user| !user.trim().is_empty())
            .ok_or_else(|| {
                ErrorBuilder::new(
                    ErrorCode::AuthenticationRequired,
                    "authenticated user required for sync",
                )
                .build_error()
            })?;
        if authenticated_user != user_id {
            return Err(sync_read_access_denied());
        }
        if flare_im_core_contracts::constants::user_inbox::is_user_inbox_conversation_id(
            conversation_id,
        ) {
            if conversation_id
                != flare_im_core_contracts::constants::user_inbox::user_inbox_conversation_id(
                    authenticated_user,
                )
            {
                return Err(sync_read_access_denied());
            }
            return Ok(true);
        }
        let detail = self
            .infra
            .conversation_detail(
                ctx,
                flare_grpc_proto::conversation::GetConversationDetailRequest {
                    conversation_id: conversation_id.to_string(),
                },
            )
            .await
            .map_err(|error| match error.code() {
                Some(
                    ErrorCode::MessageNotFound
                    | ErrorCode::UserNotFound
                    | ErrorCode::PermissionDenied,
                ) => sync_read_access_denied(),
                _ => error,
            })?;
        if detail
            .as_ref()
            .is_none_or(|detail| detail.conversation_id != conversation_id)
        {
            return Err(sync_read_access_denied());
        }
        Ok(false)
    }

    async fn conversation_head_max_seq(
        &self,
        ctx: &Ctx,
        conversation_id: &str,
        fallback_seq: i64,
    ) -> i64 {
        match self
            .infra
            .get_conversation_message_head(ctx, conversation_id)
            .await
        {
            Ok(head) => head.max_seq.max(fallback_seq).max(0),
            Err(error) => {
                warn!(
                    conversation_id = %conversation_id,
                    error = %error,
                    "failed to load conversation message head; fallback to requested seq"
                );
                fallback_seq.max(0)
            }
        }
    }

    async fn multi_conversation_sync(
        &self,
        ctx: &Ctx,
        user_id: &str,
        req: MultiConversationQuery,
    ) -> Result<MultiConversationPage, FlareError> {
        let limit = req.limit_per_conversation.clamp(1, 500);
        let targets = multi_sync_targets(&req)?;
        // Preflight the complete batch before touching Reader or any message head.
        // One unauthorized ID rejects the batch with the same public error as a missing ID.
        let virtual_inboxes: Vec<bool> =
            futures::stream::iter(targets.clone().into_iter().map(|(cid, _)| {
                let auth_ctx = ctx.clone();
                let auth_user = user_id.to_string();
                async move {
                    self.authorize_conversation_sync_read(&auth_ctx, &auth_user, &cid)
                        .await
                }
            }))
            .buffered(MULTI_SYNC_QUERY_CONCURRENCY)
            .try_collect()
            .await?;
        let durable_targets: Vec<(String, i64)> = targets
            .iter()
            .zip(&virtual_inboxes)
            .filter(|(_, virtual_inbox)| !**virtual_inbox)
            .map(|(target, _)| target.clone())
            .collect();
        // 消息批量窗口：一次存储 RPC 取全部会话增量页（limit+1 探测 has_more）；
        // 水位 head 仍逐会话（单行点查），保序有界并发。
        let mut windows = if durable_targets.is_empty() {
            Vec::new()
        } else {
            self.infra
                .query_conversations_message_windows(
                    ctx,
                    &durable_targets,
                    limit + 1,
                    false,
                    user_id,
                )
                .await?
        };
        windows.extend(
            targets
                .iter()
                .zip(&virtual_inboxes)
                .filter(|(_, virtual_inbox)| **virtual_inbox)
                .map(|((cid, _), _)| (cid.clone(), Vec::new(), 0)),
        );
        let after_by_id: HashMap<&str, i64> = targets
            .iter()
            .map(|(cid, after)| (cid.as_str(), *after))
            .collect();
        let query_results: Vec<(String, ContiguousSyncPage)> =
            futures::stream::iter(windows.into_iter().map(|(cid, messages, _last_seq)| {
                let after = after_by_id.get(cid.as_str()).copied().unwrap_or(0);
                async move {
                    if flare_im_core_contracts::constants::user_inbox::is_user_inbox_conversation_id(
                        &cid,
                    ) {
                        return Ok::<_, FlareError>((
                            cid,
                            ContiguousSyncPage {
                                items: Vec::new(),
                                max_seq: 0,
                                next_cursor: String::new(),
                                has_more: false,
                            },
                        ));
                    }
                    let head_max_seq = self.conversation_head_max_seq(ctx, &cid, after).await;
                    let page = build_contiguous_sync_items(
                        &cid,
                        after as u64,
                        limit as usize,
                        messages,
                        head_max_seq as u64,
                    )?;
                    Ok::<_, FlareError>((cid, page))
                }
            }))
            .buffered(MULTI_SYNC_QUERY_CONCURRENCY)
            .try_collect()
            .await?;

        Ok(multi_sync_res_from_pages(query_results))
    }

    async fn conversations_sync(
        &self,
        ctx: &Ctx,
        user_id: &str,
        req: ConversationListQuery,
    ) -> Result<ConversationListPage, FlareError> {
        let limit = req.limit.max(1);
        let client_cursor = req.cursor.trim().to_string();
        let is_cold_start = client_cursor.is_empty();
        let snap_req = SnapshotQuery {
            conversation_ids: Vec::new(),
            // 列表同步只需最新 1 条做预览/身份合并——旧值 `limit`(列表页大小) 会对页内每会话
            // 拉整页消息再丢弃（J1 消灭的 DB 放大之一）。
            messages_per_conversation: 1,
            include_deleted: req.include_deleted,
            include_conversations: true,
            snapshot_cursor: if is_cold_start {
                String::new()
            } else {
                client_cursor.clone()
            },
            newest_first: false,
            conversation_page_limit: limit,
        };
        let outcome = self.get_sync_snapshot(ctx, user_id, snap_req).await?;
        let response = outcome.res;
        let conversations = response
            .conversations
            .iter()
            .zip(outcome.routing.iter())
            .filter(|(c, _)| valid_sync_conversation_id(&c.conversation_id))
            .map(|(c, hint)| snapshot_row_to_summary(c, hint))
            .collect::<Vec<_>>();
        let next_cursor = if !response.next_cursor.is_empty() {
            response.next_cursor
        } else if is_cold_start {
            String::new()
        } else {
            client_cursor
        };

        Ok(ConversationListPage {
            conversations,
            next_cursor,
            has_more: response.has_more,
        })
    }

    async fn conversation_participants_sync(
        &self,
        ctx: &Ctx,
        req: ParticipantsQuery,
    ) -> Result<ParticipantPage, FlareError> {
        require_nonempty_conversation_id(&req.conversation_id)?;
        let cursor_empty = req.cursor.trim().is_empty();
        let page = self
            .infra
            .list_conversation_participants(
                ctx,
                ListConversationParticipantsRequest {
                    conversation_id: req.conversation_id.clone(),
                    cursor: req.cursor,
                    limit: req.limit,
                    include_removed: req.include_removed,
                    // The member list the client shows: members who hid the conversation from
                    // their own list are still members (the conversation service's member scope).
                    ext: [("members".to_string(), "1".to_string())].into(),
                },
            )
            .await?;
        if req.known_participant_version > 0
            && req.known_participant_version == page.participant_version
            && cursor_empty
        {
            return Ok(ParticipantPage {
                conversation_id: req.conversation_id,
                participant_version: page.participant_version,
                member_count: page.member_count,
                ..Default::default()
            });
        }
        Ok(ParticipantPage {
            conversation_id: req.conversation_id,
            ..page
        })
    }

    /// 显式建群：客户端 get_group_by_user_ids 一次性把成员表交给服务端建群(幂等,按 attributes 携带的
    /// conversation_id 建)。建成后消息不再携带整张成员表——超大群建群不再受 NATS 单消息上限约束。
    async fn ensure_conversation_sync(
        &self,
        ctx: &Ctx,
        user_id: &str,
        req: EnsureConversationCommand,
    ) -> Result<EnsureConversationResult, FlareError> {
        require_nonempty_conversation_id(&req.conversation_id)?;

        // 成员去重 + 确保发起者在内。
        let mut members: Vec<String> = req
            .member_ids
            .into_iter()
            .filter(|m| !m.trim().is_empty())
            .collect();
        if !user_id.trim().is_empty() {
            members.push(user_id.to_string());
        }
        members.sort();
        members.dedup();

        let member_count = members.len() as u64;
        // 建群约定（attributes 携带 conversation_id 等）唯一实现在 flare-grpc-proto。
        let request = flare_grpc_proto::ensure_conversation_request(
            &req.conversation_id,
            req.conversation_type,
            req.business_type,
            members,
            req.channel_id,
        );

        match self.infra.create_conversation(ctx, request).await {
            Ok(_) => Ok(EnsureConversationResult {
                conversation_id: req.conversation_id,
                ok: true,
                error: String::new(),
                member_count,
            }),
            // 失败返回 ok=false(非 Err):客户端据此回退到"首条消息携带成员表"的兜底建群。
            Err(error) => {
                warn!(conversation_id = %req.conversation_id, %error, "ensure_conversation_sync failed");
                Ok(EnsureConversationResult {
                    conversation_id: req.conversation_id,
                    ok: false,
                    error: error.to_string(),
                    member_count: 0,
                })
            }
        }
    }

    async fn conversation_detail_sync(
        &self,
        ctx: &Ctx,
        _user_id: &str,
        req: ConversationDetailQuery,
    ) -> Result<Option<Vec<u8>>, FlareError> {
        require_nonempty_conversation_id(&req.conversation_id)?;
        let detail = self
            .infra
            .conversation_detail(
                ctx,
                flare_grpc_proto::conversation::GetConversationDetailRequest {
                    conversation_id: req.conversation_id,
                },
            )
            .await?;
        Ok(detail.map(|detail| detail.encoded))
    }

    async fn query_events_sync(
        &self,
        ctx: &Ctx,
        user_id: &str,
        mut req: EventReplayQuery,
    ) -> Result<EventReplayResult, FlareError> {
        require_nonempty_conversation_id(&req.conversation_id)?;
        let unfiltered_replay_requested =
            req.event_types.is_empty() && req.replay_preset == EventReplayPreset::AllPersisted;
        if !unfiltered_replay_requested {
            normalize_query_event_types(&mut req.event_types);
        }
        let limit = clamp_query_events_limit(req.limit);
        let max_seq_hint = None;
        let intent = SyncIntent::from_event_anchor(req.after_conversation_seq as i64, max_seq_hint);
        debug!(
            user_id = %user_id,
            conversation_id = %req.conversation_id,
            after_seq = req.after_conversation_seq,
            before_seq = req.before_conversation_seq,
            limit,
            event_type_count = req.event_types.len(),
            include_deleted = req.include_deleted,
            ?intent,
            "query_events (离线追赶 / 增量关键事件)"
        );

        let page = self
            .infra
            .query_events_page(
                ctx,
                &req.conversation_id,
                req.after_conversation_seq as i64,
                req.before_conversation_seq as i64,
                limit,
                &req.event_types,
                req.include_deleted,
            )
            .await?;

        let mut events = page.events;
        filter_events_by_types(&mut events, &req.event_types);

        let last_seq = if page.last_seq > 0 {
            page.last_seq
        } else {
            max_seq_from_events(&events)
        };
        let min_seq = events
            .iter()
            .map(|event| event.conversation_seq)
            .min()
            .unwrap_or(0);
        if unfiltered_replay_requested
            && let Some(gap) = detect_event_replay_gap(req.after_conversation_seq, &events)
        {
            let server_replay_max_seq = last_seq.max(gap.observed_seq as i64).max(0) as u64;
            let (hints, stale) = event_replay_gap_repair_context(
                &req.conversation_id,
                req.after_conversation_seq,
                server_replay_max_seq,
                gap,
            );
            warn!(
                conversation_id = %req.conversation_id,
                after_seq = req.after_conversation_seq,
                expected_seq = gap.expected_seq,
                observed_seq = gap.observed_seq,
                server_replay_max_seq,
                "event replay gap detected; returning stale context for conversation resync"
            );
            return Ok(EventReplayResult {
                envelope: EventWindow {
                    events: Vec::new(),
                    max_conversation_seq: req.after_conversation_seq,
                    has_more: false,
                    next_cursor: String::new(),
                    conversation_id: req.conversation_id,
                    min_conversation_seq: req.after_conversation_seq,
                },
                hints: Some(hints),
                stale: Some(stale),
            });
        }

        Ok(EventReplayResult {
            envelope: EventWindow {
                events,
                max_conversation_seq: last_seq.max(0) as u64,
                has_more: page.has_more,
                next_cursor: page.next_cursor,
                conversation_id: req.conversation_id,
                min_conversation_seq: min_seq,
            },
            hints: None,
            stale: None,
        })
    }

    async fn get_sync_cursor_sync(
        &self,
        ctx: &Ctx,
        user_id: &str,
        req: SyncCursorQuery,
    ) -> Result<SyncCursorResult, FlareError> {
        require_nonempty_conversation_id(&req.conversation_id)?;
        let hints = self
            .conversation_version_hints(ctx, user_id, &req.known_conversation_versions)
            .await;
        if let Some(cursor) = self.cursor_cache.get(user_id, &req.conversation_id).await {
            debug!(
                user_id = %user_id,
                conversation_id = %req.conversation_id,
                "get sync cursor hit (L1)"
            );
            return Ok(SyncCursorResult {
                cursor: Some(cursor),
                hints,
            });
        }
        debug!(
            user_id = %user_id,
            conversation_id = %req.conversation_id,
            "get sync cursor miss (L1)"
        );

        let conv_resp = self
            .infra
            .conversation_bootstrap(
                ctx,
                ConversationBootstrapRequest {
                    client_cursor_map: Default::default(),
                    include_recent_messages: false,
                    recent_message_limit: 0,
                    device_id: req.device_id.clone(),
                    device_platform: String::new(),
                    // 游标回填需要目标会话必在集合内 → 全量、放开截断上限。
                    updated_after_ms: 0,
                    max_conversations: SNAPSHOT_BOOTSTRAP_MAX_CONVERSATIONS,
                },
            )
            .await?;
        let summary = conv_resp
            .conversations
            .iter()
            .find(|c| c.conversation_id == req.conversation_id);
        let last_sync_seq = conv_resp
            .server_cursor_map
            .get(&req.conversation_id)
            .copied()
            .or_else(|| summary.map(|s| s.max_conversation_seq as i64))
            .filter(|seq| *seq > 0)
            .map(|seq| seq.max(0) as u64);
        let Some(last_sync_seq) = last_sync_seq else {
            return Ok(SyncCursorResult {
                cursor: None,
                hints,
            });
        };
        let last_read_seq = summary
            .map(|s| {
                normalize_participant_read_seq(
                    s.max_conversation_seq,
                    s.unread_count,
                    s.last_read_seq,
                )
            })
            .unwrap_or(0);
        let cursor = SyncCursor {
            device_id: req.device_id,
            conversation_id: req.conversation_id,
            last_conversation_seq: last_sync_seq,
            last_sync_at: summary.map(|s| s.updated_at).unwrap_or_default(),
            last_read_seq,
            last_message_seq: 0,
        };
        self.cursor_cache.put(user_id, cursor.clone()).await;
        debug!(
            user_id = %user_id,
            conversation_id = %cursor.conversation_id,
            last_sync_seq = cursor.last_conversation_seq,
            last_read_seq = cursor.last_read_seq,
            "get sync cursor hit (persistent)"
        );
        Ok(SyncCursorResult {
            cursor: Some(cursor),
            hints,
        })
    }

    async fn conversation_version_hints(
        &self,
        ctx: &Ctx,
        user_id: &str,
        known_versions: &[(String, u64)],
    ) -> Option<SyncHints> {
        let known = known_versions
            .iter()
            .filter(|(conversation_id, _)| !conversation_id.trim().is_empty())
            .cloned()
            .collect::<Vec<_>>();
        if known.is_empty() {
            return None;
        }

        match self
            .infra
            .diff_known_conversation_versions(ctx, &known)
            .await
        {
            Ok(changes) if changes.is_empty() => None,
            Ok(changes) => Some(SyncHints {
                conversation_versions: changes,
                ..Default::default()
            }),
            Err(error) => {
                warn!(
                    user_id = %user_id,
                    known_version_count = known.len(),
                    error = %error,
                    "failed to build conversation version sync hints"
                );
                None
            }
        }
    }

    async fn update_sync_cursor_sync(
        &self,
        ctx: &Ctx,
        user_id: &str,
        req: UpdateSyncCursorCommand,
    ) -> Result<SyncCursorResult, FlareError> {
        let cursor = req.cursor.as_ref().ok_or_else(|| {
            FlareError::localized(
                flare_im_server_runtime::error::ErrorCode::InvalidParameter,
                "cursor is required",
            )
        })?;
        require_nonempty_conversation_id(&cursor.conversation_id)?;
        debug!(
            user_id = %user_id,
            conversation_id = %cursor.conversation_id,
            last_sync_seq = cursor.last_conversation_seq,
            "update_sync_cursor (命令)"
        );

        let previous_cursor = self
            .cursor_cache
            .get(user_id, &cursor.conversation_id)
            .await;
        let merged_seq = crate::domain::service::merge_cursor_monotonic(
            previous_cursor
                .as_ref()
                .map(|cursor| cursor.last_conversation_seq as i64),
            cursor.last_conversation_seq as i64,
        ) as u64;
        let merged_read_seq = cursor.last_read_seq.max(
            previous_cursor
                .as_ref()
                .map(|cursor| cursor.last_read_seq)
                .unwrap_or(0),
        );
        let merged_message_seq = cursor.last_message_seq.max(
            previous_cursor
                .as_ref()
                .map(|cursor| cursor.last_message_seq)
                .unwrap_or(0),
        );
        let merged_sync_at = cursor.last_sync_at.max(
            previous_cursor
                .as_ref()
                .map(|cursor| cursor.last_sync_at)
                .unwrap_or(0),
        );

        self.infra
            .update_sync_cursor(
                ctx,
                UpdateCursorRequest {
                    conversation_id: cursor.conversation_id.clone(),
                    sync_seq: merged_seq as i64,
                    device_id: cursor.device_id.clone(),
                },
            )
            .await?;

        let out = SyncCursor {
            device_id: cursor.device_id.clone(),
            conversation_id: cursor.conversation_id.clone(),
            last_conversation_seq: merged_seq,
            last_sync_at: merged_sync_at,
            last_read_seq: merged_read_seq,
            last_message_seq: merged_message_seq,
        };
        self.cursor_cache.put(user_id, out.clone()).await;

        Ok(SyncCursorResult {
            cursor: Some(out),
            hints: None,
        })
    }
}

/// 校验批量同步请求并展开为 (会话, 起始 seq)；超量或重复 ID 整批拒绝。
fn multi_sync_targets(req: &MultiConversationQuery) -> Result<Vec<(String, i64)>, FlareError> {
    if req.conversation_ids.len() > MAX_MULTI_SYNC_CONVERSATIONS {
        return Err(ErrorBuilder::new(
            ErrorCode::InvalidParameter,
            "multi sync supports at most 100 conversation IDs",
        )
        .build_error());
    }
    let targets: Vec<(String, i64)> = req
        .conversation_ids
        .iter()
        .filter(|cid| !cid.trim().is_empty())
        .map(|cid| {
            let after = req
                .last_conversation_seq_per_conversation
                .get(cid)
                .copied()
                .unwrap_or(0) as i64;
            (cid.clone(), after)
        })
        .collect();
    let mut unique_ids = HashSet::with_capacity(targets.len());
    if targets
        .iter()
        .any(|(cid, _)| !unique_ids.insert(cid.as_str()))
    {
        return Err(ErrorBuilder::new(
            ErrorCode::InvalidParameter,
            "multi sync conversation IDs must be unique",
        )
        .build_error());
    }
    Ok(targets)
}

fn multi_sync_res_from_pages(
    query_results: Vec<(String, ContiguousSyncPage)>,
) -> MultiConversationPage {
    let mut slices = Vec::with_capacity(query_results.len());
    let mut max_seq_per_conversation = HashMap::new();
    let mut has_more = false;
    for (cid, page) in query_results {
        has_more |= page.has_more;
        max_seq_per_conversation.insert(cid.clone(), page.max_seq);
        slices.push(page.into_page(cid));
    }

    MultiConversationPage {
        slices,
        max_conversation_seq_per_conversation: max_seq_per_conversation,
        has_more,
    }
}

fn valid_sync_conversation_id(conversation_id: &str) -> bool {
    let conversation_id = conversation_id.trim();
    !conversation_id.is_empty()
        && !flare_im_core_contracts::constants::user_inbox::is_user_inbox_conversation_id(
            conversation_id,
        )
}

/// 快照分页缓存按租户分键：缺租户时报错，不与租户 "0" 共用缓存（显式的 "0" 照常）。
fn snapshot_tenant(ctx: &Ctx) -> Result<String, FlareError> {
    normalize_optional_tenant_id(ctx.tenant_id()).ok_or_else(|| {
        ErrorBuilder::new(
            ErrorCode::InvalidParameter,
            "tenant required for a sync snapshot",
        )
        .build_error()
    })
}

fn sync_read_access_denied() -> FlareError {
    ErrorBuilder::new(ErrorCode::PermissionDenied, "conversation access denied").build_error()
}

#[cfg(test)]
mod tests;
