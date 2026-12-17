//! # PostgreSQL Conversation Repository（读侧）
//!
//! `PostgresConversationRepository`（定义在 `postgres_write`）的读实现：会话列表、搜索、成员、
//! 未读与回执读取；管理员只读仓储在 `admin`。

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use flare_im_server_runtime::error::{ErrorCode, Result, map_infra_error, require_user_id};
use sqlx::{PgPool, Row};

use crate::domain::read_repo::{ConversationReadRepository, ConversationRosterOwnerRepository};
use crate::domain::{
    Conversation, ConversationBootstrapResult, ConversationFilter, ConversationParticipant,
    ConversationParticipantsPage, ConversationSort, ConversationSummary, ConversationType,
};
use crate::infrastructure::mapping::{UNREAD_EXCLUDED_STATUSES, required_app};
use crate::infrastructure::postgres_write::PostgresConversationRepository;

pub mod admin;
mod bootstrap;
mod conversation;
mod member_queries;
/// 用户级通知设置与会话通知订阅者的读取（`NotificationSettingsReadRepository`）。
mod notification_settings;
mod participants;
mod receipts;
mod search;
#[cfg(test)]
mod tests;
mod unread;

/// 成员分页游标。
///
/// 两种形态：
/// - `k:{joined_at 微秒}:{total}:{version}:{user_id}` —— keyset 游标（新）。
///   user_id 放在**最后**并用 `splitn(4, ':')` 取剩余部分，所以 user_id 含冒号也不会解析错。
/// - 纯数字 —— 旧的 OFFSET 游标，保留兼容：升级过程中在途的分页请求不能中断。
///
/// total / version 随游标带走，这样只有首页需要跑那两个全表聚合。
#[derive(Debug, Default, PartialEq)]
pub(crate) struct ParticipantPageCursor {
    pub keyset: Option<(DateTime<Utc>, String)>,
    pub legacy_offset: i64,
    pub carried: Option<(i64, i64)>,
}

pub(crate) fn parse_participant_cursor(raw: Option<&str>) -> ParticipantPageCursor {
    let Some(raw) = raw.map(str::trim).filter(|value| !value.is_empty()) else {
        return ParticipantPageCursor::default();
    };

    if let Some(rest) = raw.strip_prefix("k:") {
        let mut parts = rest.splitn(4, ':');
        let micros = parts.next().and_then(|v| v.parse::<i64>().ok());
        let total = parts.next().and_then(|v| v.parse::<i64>().ok());
        let version = parts.next().and_then(|v| v.parse::<i64>().ok());
        let user_id = parts.next().filter(|v| !v.is_empty());
        if let (Some(micros), Some(total), Some(version), Some(user_id)) =
            (micros, total, version, user_id)
            && let Some(joined_at) = DateTime::<Utc>::from_timestamp_micros(micros)
        {
            return ParticipantPageCursor {
                keyset: Some((joined_at, user_id.to_string())),
                legacy_offset: 0,
                carried: Some((total, version)),
            };
        }
        // 游标损坏时退回首页。绝不能退成"按某个 offset 继续"——
        // 那会静默跳过一段成员，而调用方拿不到任何错误信号。
        return ParticipantPageCursor::default();
    }

    ParticipantPageCursor {
        keyset: None,
        legacy_offset: raw.parse::<i64>().unwrap_or_default().max(0),
        carried: None,
    }
}

pub(crate) fn encode_participant_cursor(
    joined_at: DateTime<Utc>,
    user_id: &str,
    total: i64,
    version: i64,
) -> String {
    format!(
        "k:{}:{}:{}:{}",
        joined_at.timestamp_micros(),
        total,
        version,
        user_id
    )
}

/// 会话摘要里**重算**未读数时的计数上限。
///
/// 不封顶就是对整条时间线做 COUNT：线上实测 webtest2 有个会话未读 845,203 条，
/// 单次 COUNT 304ms，而 ConversationBootstrap 每次都要重算——它是首屏
/// 1.25s 里最大的一块（封顶 1000 后同一查询 5.07ms，60 倍）。
/// bootstrap 又是 sync_snapshot 的主体，网关侧实测单次 1328–1447ms。
///
/// 语义：重算值在此饱和。IM 前端本就显示 "99+"；且外层
/// `GREATEST(sp.unread_count, unread_tail.unread_count)` 中已持久化的
/// `sp.unread_count` 不受影响仍作下限，精确计数并未因此丢失。
pub(crate) const MAX_RECOMPUTED_UNREAD: i64 = 1000;

/// 成员分页的页大小上限。
///
/// 上限 500 会把十万人群的成员遍历切成 200 次**串行**往返。
/// 线上实测：一条已读回执在十万人群里端到端 47 秒，全部落在这条成员遍历上
/// （orchestrator CPU 全程 0.6%，纯等待）。每页要跑三个查询——
/// COUNT(*) 41.6ms、MAX(updated_at) 34.8ms、
/// 列表 71ms（首页）→181ms（尾页 OFFSET 99500），200 页合计约 40.5 秒。
///
/// 而每页代价由固定开销主导，与行数几乎无关：实测取 5000 行 61ms，
/// 比取 500 行的 68ms 还快。放到 5000 后页数 200 → 20。
/// OFFSET 分页本身仍是 O(offset)，页数降下来后影响已不显著；
/// 换 keyset 游标是后续可做的进一步优化。
pub(crate) const MAX_PARTICIPANT_PAGE_LIMIT: i32 = 5000;

pub(crate) fn clamp_participant_page_limit(limit: i32) -> i32 {
    limit.clamp(1, MAX_PARTICIPANT_PAGE_LIMIT)
}

/// 会话摘要读时补全:解码最后一条消息的 content(BYTEA proto `MessageContent`)→
/// (预览文本, content_type 标签)。文本类取正文,媒体/卡片等取占位标签;解码失败或空 → (None, None)。
/// 仅在读会话列表时按会话取最后一行解码,不新增落库列。
fn last_message_preview_from_content(bytes: Option<&[u8]>) -> (Option<String>, Option<String>) {
    use flare_im_core_protocol::common::{MessageContent, message_content::Content};
    use prost::Message as _;
    let bytes = match bytes {
        Some(b) if !b.is_empty() => b,
        _ => return (None, None),
    };
    let content = match MessageContent::decode(bytes) {
        Ok(v) => v,
        Err(_) => return (None, None),
    };
    let (preview, kind): (String, &str) = match content.content {
        Some(Content::Text(t)) => (t.text, "text"),
        Some(Content::RichText(_)) => ("[富文本]".to_string(), "rich_text"),
        Some(Content::Image(_)) | Some(Content::ImageGroup(_)) => ("[图片]".to_string(), "image"),
        Some(Content::Video(_)) => ("[视频]".to_string(), "video"),
        Some(Content::Audio(_)) => ("[语音]".to_string(), "audio"),
        Some(Content::File(_)) => ("[文件]".to_string(), "file"),
        Some(Content::Location(_)) => ("[位置]".to_string(), "location"),
        Some(Content::Sticker(_)) | Some(Content::Emoji(_)) => ("[表情]".to_string(), "sticker"),
        Some(Content::Card(_)) | Some(Content::AppCard(_)) | Some(Content::LinkCard(_)) => {
            ("[卡片]".to_string(), "card")
        }
        Some(Content::Quote(_)) => ("[引用]".to_string(), "quote"),
        Some(Content::Forward(_)) => ("[转发]".to_string(), "forward"),
        Some(Content::Notification(_)) | Some(Content::System(_)) => {
            ("[系统消息]".to_string(), "system")
        }
        Some(_) => ("[消息]".to_string(), "other"),
        None => return (None, None),
    };
    let preview = if preview.trim().is_empty() {
        None
    } else {
        Some(preview)
    };
    (preview, Some(kind.to_string()))
}

/// 把解析出的对端写进单聊摘要的 `channel_id`（路由用）。对端账号不是名字，
/// `display_name` 保持原样：没有会话名就留空，由端上按对端取名字。
fn fill_single_chat_peers(
    summaries: &mut [ConversationSummary],
    peer_by_cid: &HashMap<String, String>,
) {
    for s in summaries.iter_mut() {
        if s.channel_id.is_empty()
            && let Some(peer) = peer_by_cid.get(&s.conversation_id)
        {
            s.channel_id.clone_from(peer);
        }
    }
}

/// 会话查询行结构（与 init_v2 一致：visibility 为 INT）
#[derive(sqlx::FromRow)]
#[allow(dead_code)]
struct ConversationRow {
    conversation_id: String,
    conversation_type: i32,
    business_type: String,
    display_name: Option<String>,
    attributes: serde_json::Value,
    visibility: i32,
    lifecycle_state: String,
    updated_at: DateTime<Utc>,
}

#[async_trait::async_trait]
impl ConversationRosterOwnerRepository for PostgresConversationRepository {
    async fn external_roster_channel(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        external_business_types: &[String],
        provider_configured: bool,
    ) -> Result<Option<(String, bool)>> {
        sqlx::query_as(
            "SELECT channel_id, business_type = ANY($3) FROM conversations WHERE app_id = $1 AND conversation_id = $2 AND (business_type = ANY($3) OR $4)",
        )
        .bind(required_app(ctx)?)
        .bind(conversation_id)
        .bind(external_business_types)
        .bind(provider_configured)
        .fetch_optional(&*self.pool)
        .await
        .map_err(|error| map_infra_error(error, ErrorCode::DatabaseError, "read conversation roster owner"))
    }
}

impl PostgresConversationRepository {
    /// 单聊库中 `channel_id` 为空：按当前用户从 participants 解析对端，仅写入内存摘要（不下发进 DB 列）。
    async fn fill_single_chat_channel_ids(
        pool: &PgPool,
        app_id: &str,
        current_user_id: &str,
        summaries: &mut [ConversationSummary],
    ) -> Result<()> {
        let need_peer: Vec<String> = summaries
            .iter()
            .filter(|s| {
                if !s.channel_id.is_empty() {
                    return false;
                }
                match s.conversation_type {
                    ConversationType::Single => true,
                    ConversationType::Unspecified => s.conversation_id.starts_with("1A"),
                    _ => false,
                }
            })
            .map(|s| s.conversation_id.clone())
            .collect();

        if need_peer.is_empty() {
            return Ok(());
        }

        let rows = sqlx::query(
            r#"
            SELECT cp.conversation_id::text AS conversation_id, cp.user_id::text AS user_id
            FROM conversation_participants cp
            WHERE cp.app_id = $1
              AND cp.conversation_id = ANY($2)
              AND cp.user_id <> $3
            "#,
        )
        .bind(app_id)
        .bind(&need_peer)
        .bind(current_user_id)
        .fetch_all(pool)
        .await
        .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "fill single chat channel_id"))?;

        let mut peer_by_cid: HashMap<String, String> = HashMap::new();
        for row in rows {
            let cid: String = row.get("conversation_id");
            let uid: String = row.get("user_id");
            peer_by_cid.entry(cid).or_insert(uid);
        }

        fill_single_chat_peers(summaries, &peer_by_cid);
        Ok(())
    }

    /// 摘要只带非单聊成员预览和版本，完整成员由独立成员同步按需/空闲拉取。
    /// 为会话摘要填充成员预览与真实人数。
    ///
    /// 单聊**必须**一起填：它只有 2 个成员，对下面的 `LIMIT 10` LATERAL 是零成本，
    /// 而这是客户端得知「对端是谁」的唯一通道——单聊的 `channel_id`/`display_name`
    /// 在库里恒为空（同一行被两端共用，装不下各自的对端），客户端全靠 member_preview
    /// 解析对端来渲染标题和头像。曾经把单聊排除在外，桌面端单聊标题因此恒显示「会话」。
    async fn fill_member_preview(
        pool: &PgPool,
        app_id: &str,
        summaries: &mut [ConversationSummary],
    ) -> Result<()> {
        let need_participants: Vec<String> = summaries
            .iter()
            .map(|s| s.conversation_id.clone())
            .collect();

        if need_participants.is_empty() {
            return Ok(());
        }

        // 仅取每会话前 N 条做预览（LATERAL + LIMIT），绝不全量加载成员——10 万群下全量 SELECT 会返回
        // O(成员) 行(实测单次 18 万行/1.5s),每个客户端 ListConversations/同步都触发,直接打垮 Postgres。
        // 真实人数走单独的 COUNT 聚合(索引扫描,不物化行)。完整成员由独立成员同步按需拉取。
        const MEMBER_PREVIEW_LIMIT: i64 = 10;
        let rows = sqlx::query(
            r#"
            SELECT
                p.conversation_id::text AS conversation_id,
                p.user_id::text AS user_id,
                COALESCE(p.roles, ARRAY[]::text[]) AS roles,
                COALESCE(p.muted, false) AS muted,
                COALESCE(p.pinned, false) AS pinned,
                COALESCE(p.attributes, '{}'::jsonb) AS attributes,
                COALESCE(p.nickname, '') AS nickname,
                COALESCE(p.visible_from_seq, 0) AS visible_from_seq,
                COALESCE(p.mention_only, false) AS mention_only,
                COALESCE(p.is_archived, false) AS archived
            FROM unnest($2::text[]) AS c(conversation_id)
            CROSS JOIN LATERAL (
                SELECT cp.*
                FROM conversation_participants cp
                WHERE cp.app_id = $1
                  AND cp.conversation_id = c.conversation_id
                  AND cp.quit_at IS NULL
                ORDER BY cp.joined_at ASC, cp.user_id ASC
                LIMIT $3
            ) p
            "#,
        )
        .bind(app_id)
        .bind(&need_participants)
        .bind(MEMBER_PREVIEW_LIMIT)
        .fetch_all(pool)
        .await
        .map_err(|e| {
            map_infra_error(
                e,
                ErrorCode::DatabaseError,
                "fill conversation member preview",
            )
        })?;

        // 真实成员数：按会话 COUNT 聚合（索引扫描，不把 O(成员) 行拉回应用层）。预览与人数都按
        // 成员口径：隐藏了会话的人仍在群里，只是本人列表里看不到这个会话。
        let count_by_cid = count_members_by_conversation(pool, app_id, &need_participants).await?;

        let mut by_cid: HashMap<String, Vec<ConversationParticipant>> = HashMap::new();
        for row in &rows {
            let (cid, participant) = preview_participant_from_row(row);
            by_cid.entry(cid).or_default().push(participant);
        }

        for summary in summaries.iter_mut() {
            // 真实人数取 COUNT 结果；预览取 LATERAL 的前 N 条。
            let member_count = count_by_cid
                .get(&summary.conversation_id)
                .copied()
                .unwrap_or(0)
                .max(0) as u64;
            if member_count > 0 {
                summary
                    .metadata
                    .insert("member_count".to_string(), member_count.to_string());
                summary.participant_version = member_count;
            }
            if let Some(participants) = by_cid.remove(&summary.conversation_id) {
                // LATERAL 查询已按 MEMBER_PREVIEW_LIMIT 截断，这里仅防御性对齐同一常量。
                summary.member_preview = participants
                    .into_iter()
                    .take(MEMBER_PREVIEW_LIMIT as usize)
                    .collect();
            }
        }

        Ok(())
    }
}

/// 每个会话的在册成员数（未退出）。
async fn count_members_by_conversation(
    pool: &PgPool,
    app_id: &str,
    need_participants: &[String],
) -> Result<HashMap<String, i64>> {
    let count_rows = sqlx::query(
        r#"
        SELECT cp.conversation_id::text AS conversation_id, COUNT(*)::bigint AS member_count
        FROM conversation_participants cp
        WHERE cp.app_id = $1
          AND cp.conversation_id = ANY($2)
          AND cp.quit_at IS NULL
        GROUP BY cp.conversation_id
        "#,
    )
    .bind(app_id)
    .bind(need_participants)
    .fetch_all(pool)
    .await
    .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "count conversation members"))?;
    let mut count_by_cid: HashMap<String, i64> = HashMap::new();
    for row in count_rows {
        count_by_cid.insert(row.get("conversation_id"), row.get("member_count"));
    }
    Ok(count_by_cid)
}

/// 成员预览行 → (会话 ID, 成员)；昵称并进 attributes。
fn preview_participant_from_row(row: &sqlx::postgres::PgRow) -> (String, ConversationParticipant) {
    let cid: String = row.get("conversation_id");
    let mut attributes: HashMap<String, String> = row
        .get::<serde_json::Value, _>("attributes")
        .as_object()
        .map(|obj| {
            obj.iter()
                .map(|(k, v)| {
                    (
                        k.clone(),
                        v.as_str()
                            .map(ToOwned::to_owned)
                            .unwrap_or_else(|| v.to_string()),
                    )
                })
                .collect()
        })
        .unwrap_or_default();
    let nickname: String = row.get("nickname");
    if !nickname.trim().is_empty() {
        attributes.insert("nickname".to_string(), nickname);
    }
    (
        cid,
        ConversationParticipant {
            user_id: row.get("user_id"),
            roles: row.get::<Vec<String>, _>("roles"),
            muted: row.get("muted"),
            pinned: row.get("pinned"),
            attributes,
            visible_from_seq: row.get("visible_from_seq"),
            mention_only: row.get("mention_only"),
            archived: row.get("archived"),
        },
    )
}

/// 受信内部调用（Service/System actor，如网关读扩散成员订阅 bootstrap）：成员读跳过"调用者须为成员"
/// 的鉴权，仅按 app + conversation 范围读取；用户态调用仍要求 user_id 且必须是会话成员。
fn is_internal_actor(ctx: &flare_im_server_runtime::context::Context) -> bool {
    ctx.actor()
        .map(|actor| {
            matches!(
                actor.actor_type,
                flare_im_server_runtime::context::ActorType::Service
                    | flare_im_server_runtime::context::ActorType::System
            )
        })
        .unwrap_or(false)
}

/// 成员读的列：`list_conversation_participants` 与 `find_conversation_members` 共用，
/// 行由 [`participant_from_row`] 解出。
const PARTICIPANT_COLUMNS: &str = r#"
                user_id::text AS user_id,
                COALESCE(roles, ARRAY[]::text[]) AS roles,
                COALESCE(muted, false) AS muted,
                COALESCE(pinned, false) AS pinned,
                COALESCE(attributes, '{}'::jsonb) AS attributes,
                joined_at,
                COALESCE(nickname, '') AS nickname,
                COALESCE(visible_from_seq, 0) AS visible_from_seq,
                COALESCE(mention_only, false) AS mention_only,
                COALESCE(is_archived, false) AS archived"#;

fn participant_from_row(row: &sqlx::postgres::PgRow) -> ConversationParticipant {
    let mut attributes: HashMap<String, String> = row
        .get::<serde_json::Value, _>("attributes")
        .as_object()
        .map(|obj| {
            obj.iter()
                .map(|(k, v)| {
                    (
                        k.clone(),
                        v.as_str()
                            .map(ToOwned::to_owned)
                            .unwrap_or_else(|| v.to_string()),
                    )
                })
                .collect()
        })
        .unwrap_or_default();
    let nickname: String = row.get("nickname");
    if !nickname.trim().is_empty() {
        attributes.insert("nickname".to_string(), nickname);
    }
    ConversationParticipant {
        user_id: row.get("user_id"),
        roles: row.get("roles"),
        muted: row.get("muted"),
        pinned: row.get("pinned"),
        attributes,
        visible_from_seq: row.get("visible_from_seq"),
        mention_only: row.get("mention_only"),
        archived: row.get("archived"),
    }
}

#[async_trait::async_trait]
impl ConversationReadRepository for PostgresConversationRepository {
    async fn load_bootstrap(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        client_cursor: &HashMap<String, i64>,
        updated_after_ms: i64,
    ) -> Result<ConversationBootstrapResult> {
        bootstrap::load_bootstrap(self, ctx, client_cursor, updated_after_ms).await
    }

    async fn get_conversation(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
    ) -> Result<Option<Conversation>> {
        conversation::get_conversation(self, ctx, conversation_id).await
    }

    async fn list_conversation_participants(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        cursor: Option<&str>,
        limit: i32,
        include_removed: bool,
        skip_metadata: bool,
        scope: crate::domain::ParticipantScope,
    ) -> Result<ConversationParticipantsPage> {
        participants::list_conversation_participants(
            self,
            ctx,
            conversation_id,
            cursor,
            limit,
            include_removed,
            skip_metadata,
            scope,
        )
        .await
    }

    async fn find_conversation_members(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        user_ids: &[String],
    ) -> Result<Vec<ConversationParticipant>> {
        let app_id = required_app(ctx)?;
        let conversation_id = conversation_id.trim();
        if conversation_id.is_empty() {
            return Err(flare_im_server_runtime::error::ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                "conversation_id is required",
            )
            .build_error());
        }
        if !is_internal_actor(ctx) {
            self.ensure_caller_participant(ctx, app_id, conversation_id)
                .await?;
        }
        if user_ids.is_empty() {
            return Ok(Vec::new());
        }
        self.members_among(app_id, conversation_id, user_ids).await
    }

    async fn list_recent_unread_conversations(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        user_id: &str,
        since: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<crate::domain::RecentUnreadConversation>> {
        unread::list_recent_unread_conversations(self, ctx, user_id, since, limit).await
    }

    async fn list_member_read_positions(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        limit: usize,
    ) -> Result<Vec<crate::domain::MemberReadPosition>> {
        let app_id = required_app(ctx)?;
        // 主键 (app_id, conversation_id, user_id) 顺序扫描，读到 limit 行即停：十万人群只读
        // limit 行，不做 COUNT(*)。隐藏了会话的成员照样是成员，也照样能看到消息。
        let rows = sqlx::query(
            r#"
            SELECT user_id::text AS user_id,
                   COALESCE(last_read_seq, 0) AS last_read_seq,
                   COALESCE(visible_from_seq, 0) AS visible_from_seq
            FROM conversation_participants
            WHERE app_id = $1
              AND conversation_id = $2
              AND quit_at IS NULL
            ORDER BY user_id ASC
            LIMIT $3
            "#,
        )
        .bind(app_id)
        .bind(conversation_id)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&*self.pool)
        .await
        .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "list member read positions"))?;
        Ok(rows
            .iter()
            .map(|row| crate::domain::MemberReadPosition {
                user_id: row.get("user_id"),
                last_read_seq: row.get("last_read_seq"),
                visible_from_seq: row.get("visible_from_seq"),
            })
            .collect())
    }

    async fn find_receipt_messages(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        server_msg_ids: &[String],
    ) -> Result<Vec<crate::domain::ReceiptMessage>> {
        let app_id = required_app(ctx)?;
        if server_msg_ids.is_empty() {
            return Ok(Vec::new());
        }
        // idx_messages_app_server_id 上的 ANY 查找：O(ids)。
        let rows = sqlx::query(
            r#"
            SELECT m.server_id, m.seq, m.sender_id, m.status
            FROM messages m
            JOIN conversations c USING (app_id, conversation_id)
            JOIN conversation_participants viewer USING (app_id, conversation_id)
            WHERE m.app_id = $1 AND m.server_id = ANY($2) AND m.conversation_id = $3
              AND viewer.user_id = $4 AND viewer.quit_at IS NULL
              AND m.seq > GREATEST(viewer.visible_from_seq, viewer.history_cleared_through_seq,
                                   c.history_cleared_through_seq)
              AND NOT EXISTS (
                  SELECT 1 FROM message_visibility v
                  WHERE v.app_id = m.app_id AND v.message_id = m.server_id
                    AND (v.scope = 2 OR (v.scope = 1 AND v.user_id = $4))
                    AND v.visibility_status IN (1, 2)
              )
            "#,
        )
        .bind(app_id)
        .bind(server_msg_ids)
        .bind(conversation_id)
        .bind(require_user_id(ctx)?)
        .fetch_all(&*self.pool)
        .await
        .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "find receipt messages"))?;
        Ok(rows
            .iter()
            .map(|row| crate::domain::ReceiptMessage {
                server_id: row.get("server_id"),
                seq: row.get("seq"),
                sender_id: row.get("sender_id"),
                status: row.get("status"),
            })
            .collect())
    }

    async fn reader_page(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        message: &crate::domain::ReceiptMessage,
        state: crate::domain::ReaderState,
        cursor: &str,
        limit: usize,
    ) -> Result<crate::domain::MessageReaderPage> {
        receipts::read_page(
            &self.pool,
            ctx,
            conversation_id,
            message,
            state,
            cursor,
            limit,
        )
        .await
    }

    async fn search_conversations(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        filters: &[ConversationFilter],
        sort: &[ConversationSort],
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<ConversationSummary>, usize)> {
        search::search_conversations(self, ctx, filters, sort, limit, offset).await
    }

    async fn get_unread_count(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
    ) -> Result<i32> {
        unread::get_unread_count(self, ctx, conversation_id).await
    }
}
