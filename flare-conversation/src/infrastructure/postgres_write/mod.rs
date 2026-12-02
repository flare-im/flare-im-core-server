//! # PostgreSQL Conversation Repository
//!
//! PostgreSQL持久化层实现，用于会话元数据存储

use std::collections::HashMap;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use flare_im_server_runtime::error::{
    ErrorBuilder, ErrorCode, Result, map_infra_error, require_user_id,
};
use sqlx::{PgPool, Row};
use tracing::debug;

use crate::domain::model::{
    Conversation, ConversationBootstrapResult, ConversationFilter, ConversationHistoryPurge,
    ConversationParticipant, ConversationParticipantsPage, ConversationSort, ConversationSummary,
    ConversationType, ConversationUpdate, HistoryPurgeBoundary,
};
use crate::domain::repository::ConversationRepository;
use crate::infrastructure::persistence::message_cache::MessageCacheInvalidator;

mod member_queries;
mod tests;

mod bootstrap;
mod history;
mod lifecycle;
/// 用户级通知设置与会话通知订阅者（`NotificationSettingsRepository`）。
mod notification_settings;
mod participants;
mod search;
mod unread;
mod user_settings;

/// 不计入未读的消息状态：已撤回、已删除。取 proto `MessageStatus` 的枚举值绑定进 SQL，不在 SQL
/// 里写数字：`messages.status` 存的就是 proto 编码（撤回 5、删除 6）。
const UNREAD_EXCLUDED_STATUSES: [i32; 2] = [
    flare_proto::common::MessageStatus::Recalled as i32,
    flare_proto::common::MessageStatus::Deleted as i32,
];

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
    use flare_proto::common::{MessageContent, message_content::Content};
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

/// 会话 PostgreSQL 仓储用到的配置项（由 bootstrap 从会话服务配置取出）。
#[derive(Clone, Debug)]
pub struct PostgresConversationSettings {
    pub default_policy: crate::domain::model::ConversationPolicy,
    pub large_conversation_precise_unread_threshold: i32,
}

/// PostgreSQL Conversation Repository实现
pub struct PostgresConversationRepository {
    pool: Arc<PgPool>,
    settings: PostgresConversationSettings,
    /// storage-reader 的消息热缓存；未配置表示 reader 不读缓存，清除历史无需失效。
    message_cache: Option<Arc<dyn MessageCacheInvalidator>>,
}

#[async_trait::async_trait]
impl crate::domain::repository::ConversationRosterOwnerRepository
    for PostgresConversationRepository
{
    async fn external_roster_channel(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        external_business_types: &[String],
        provider_configured: bool,
    ) -> Result<Option<(String, bool)>> {
        sqlx::query_as(
            "SELECT channel_id, business_type = ANY($3) FROM conversations WHERE tenant_id = $1 AND conversation_id = $2 AND (business_type = ANY($3) OR $4)",
        )
        .bind(required_tenant(ctx)?)
        .bind(conversation_id)
        .bind(external_business_types)
        .bind(provider_configured)
        .fetch_optional(&*self.pool)
        .await
        .map_err(|error| map_infra_error(error, ErrorCode::DatabaseError, "read conversation roster owner"))
    }
}

impl PostgresConversationRepository {
    /// 创建PostgreSQL Conversation Repository
    pub fn new(pool: Arc<PgPool>, settings: PostgresConversationSettings) -> Self {
        Self {
            pool,
            settings,
            message_cache: None,
        }
    }

    /// 清除会话历史时一并失效 storage-reader 的消息热缓存。
    pub fn with_message_cache_invalidator(
        mut self,
        invalidator: Arc<dyn MessageCacheInvalidator>,
    ) -> Self {
        self.message_cache = Some(invalidator);
        self
    }

    /// 单聊库中 `channel_id` 为空：按当前用户从 participants 解析对端，仅写入内存摘要（不下发进 DB 列）。
    async fn fill_single_chat_channel_ids(
        pool: &PgPool,
        tenant_id: &str,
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
            WHERE cp.tenant_id = $1
              AND cp.conversation_id = ANY($2)
              AND cp.user_id <> $3
            "#,
        )
        .bind(tenant_id)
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
        tenant_id: &str,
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
                COALESCE(p.mention_only, false) AS mention_only
            FROM unnest($2::text[]) AS c(conversation_id)
            CROSS JOIN LATERAL (
                SELECT cp.*
                FROM conversation_participants cp
                WHERE cp.tenant_id = $1
                  AND cp.conversation_id = c.conversation_id
                  AND cp.quit_at IS NULL
                ORDER BY cp.joined_at ASC, cp.user_id ASC
                LIMIT $3
            ) p
            "#,
        )
        .bind(tenant_id)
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
        let count_by_cid =
            count_members_by_conversation(pool, tenant_id, &need_participants).await?;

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
    tenant_id: &str,
    need_participants: &[String],
) -> Result<HashMap<String, i64>> {
    let count_rows = sqlx::query(
        r#"
        SELECT cp.conversation_id::text AS conversation_id, COUNT(*)::bigint AS member_count
        FROM conversation_participants cp
        WHERE cp.tenant_id = $1
          AND cp.conversation_id = ANY($2)
          AND cp.quit_at IS NULL
        GROUP BY cp.conversation_id
        "#,
    )
    .bind(tenant_id)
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
        },
    )
}

/// 本仓储读写所用的租户：只取上下文。读接口经签名优先层（签名必带租户），会话管理接口按调用方
/// 元数据，事件消费者按事件声明的租户建上下文；缺失时报错，不再按租户 "0" 读写——单聊会话 ID
/// 不含租户，落到 "0" 会读写租户 0 的同 ID 会话（W11-T）。显式的租户 "0" 照常。
fn required_tenant(ctx: &flare_im_server_runtime::context::Context) -> Result<&str> {
    ctx.tenant_id()
        .filter(|tenant_id| !tenant_id.trim().is_empty())
        .ok_or_else(|| {
            ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                "tenant required for conversation storage",
            )
            .build_error()
        })
}

/// 受信内部调用（Service/System actor，如网关读扩散成员订阅 bootstrap）：成员读跳过"调用者须为成员"
/// 的鉴权，仅按 tenant + conversation 范围读取；用户态调用仍要求 user_id 且必须是会话成员。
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
                COALESCE(mention_only, false) AS mention_only"#;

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
    }
}

#[async_trait::async_trait]
impl ConversationRepository for PostgresConversationRepository {
    async fn load_bootstrap(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        client_cursor: &HashMap<String, i64>,
        updated_after_ms: i64,
    ) -> Result<ConversationBootstrapResult> {
        bootstrap::load_bootstrap(self, ctx, client_cursor, updated_after_ms).await
    }

    async fn update_cursor(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        sync_seq: i64,
    ) -> Result<()> {
        let tenant_id = required_tenant(ctx)?;
        let user_id = require_user_id(ctx)?;
        if conversation_id == "__conversations__" {
            sqlx::query(
                r#"
                INSERT INTO user_sync_cursor (tenant_id, user_id, conversation_id, last_synced_seq, last_synced_ts, updated_at)
                VALUES ($1, $2, $3, 0, $4, CURRENT_TIMESTAMP)
                ON CONFLICT (tenant_id, user_id, conversation_id)
                DO UPDATE SET
                    last_synced_seq = 0,
                    last_synced_ts = GREATEST(COALESCE(user_sync_cursor.last_synced_ts, 0), EXCLUDED.last_synced_ts),
                    updated_at = CURRENT_TIMESTAMP
                "#,
            )
            .bind(tenant_id)
            .bind(&user_id)
            .bind(conversation_id)
            .bind(sync_seq)
            .execute(&*self.pool)
            .await
            .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "Failed to update conversation list cursor"))?;
        } else {
            let synced_at_ms = Utc::now().timestamp_millis();
            sqlx::query(
                r#"
                INSERT INTO user_sync_cursor (tenant_id, user_id, conversation_id, last_synced_seq, last_synced_ts, updated_at)
                VALUES ($1, $2, $3, $4, $5, CURRENT_TIMESTAMP)
                ON CONFLICT (tenant_id, user_id, conversation_id)
                DO UPDATE SET
                    last_synced_seq = GREATEST(COALESCE(user_sync_cursor.last_synced_seq, 0), EXCLUDED.last_synced_seq),
                    last_synced_ts = GREATEST(COALESCE(user_sync_cursor.last_synced_ts, 0), EXCLUDED.last_synced_ts),
                    updated_at = CURRENT_TIMESTAMP
                "#,
            )
            .bind(tenant_id)
            .bind(&user_id)
            .bind(conversation_id)
            .bind(sync_seq)
            .bind(synced_at_ms)
            .execute(&*self.pool)
            .await
            .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "Failed to update message sync cursor"))?;
        }

        Ok(())
    }

    async fn create_conversation(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        session: &Conversation,
    ) -> Result<()> {
        lifecycle::create_conversation(self, ctx, session).await
    }

    async fn get_conversation(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
    ) -> Result<Option<Conversation>> {
        lifecycle::get_conversation(self, ctx, conversation_id).await
    }

    async fn update_conversation(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        update: &ConversationUpdate,
    ) -> Result<()> {
        lifecycle::update_conversation(self, ctx, conversation_id, update).await
    }

    async fn delete_conversation(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        hard_delete: bool,
    ) -> Result<()> {
        lifecycle::delete_conversation(self, ctx, conversation_id, hard_delete).await
    }

    async fn clear_history_for_everyone(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        through_seq: i64,
    ) -> Result<u64> {
        history::clear_history_for_everyone(self, ctx, conversation_id, through_seq).await
    }

    async fn purge_history(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        boundary: &HistoryPurgeBoundary,
    ) -> Result<ConversationHistoryPurge> {
        history::purge_history(self, ctx, conversation_id, boundary).await
    }

    async fn manage_participants(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        to_add: &[ConversationParticipant],
        to_remove: &[String],
        role_updates: &[(String, Vec<String>)],
    ) -> Result<Vec<ConversationParticipant>> {
        participants::manage_participants(
            self,
            ctx,
            conversation_id,
            to_add,
            to_remove,
            role_updates,
        )
        .await
    }

    async fn list_conversation_participants(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        cursor: Option<&str>,
        limit: i32,
        include_removed: bool,
        skip_metadata: bool,
        scope: crate::domain::model::ParticipantScope,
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
        let tenant_id = required_tenant(ctx)?;
        let conversation_id = conversation_id.trim();
        if conversation_id.is_empty() {
            return Err(flare_im_server_runtime::error::ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                "conversation_id is required",
            )
            .build_error());
        }
        if !is_internal_actor(ctx) {
            self.ensure_caller_participant(ctx, tenant_id, conversation_id)
                .await?;
        }
        if user_ids.is_empty() {
            return Ok(Vec::new());
        }
        self.members_among(tenant_id, conversation_id, user_ids)
            .await
    }

    async fn list_recent_unread_conversations(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        user_id: &str,
        since: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<crate::domain::model::RecentUnreadConversation>> {
        unread::list_recent_unread_conversations(self, ctx, user_id, since, limit).await
    }

    async fn retract_message_unread(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        server_msg_id: &str,
    ) -> Result<()> {
        unread::retract_message_unread(self, ctx, conversation_id, server_msg_id).await
    }

    async fn list_member_read_positions(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        limit: usize,
    ) -> Result<Vec<crate::domain::model::MemberReadPosition>> {
        let tenant_id = required_tenant(ctx)?;
        // 主键 (tenant_id, conversation_id, user_id) 顺序扫描，读到 limit 行即停：十万人群只读
        // limit 行，不做 COUNT(*)。隐藏了会话的成员照样是成员，也照样能看到消息。
        let rows = sqlx::query(
            r#"
            SELECT user_id::text AS user_id,
                   COALESCE(last_read_seq, 0) AS last_read_seq,
                   COALESCE(visible_from_seq, 0) AS visible_from_seq
            FROM conversation_participants
            WHERE tenant_id = $1
              AND conversation_id = $2
              AND quit_at IS NULL
            ORDER BY user_id ASC
            LIMIT $3
            "#,
        )
        .bind(tenant_id)
        .bind(conversation_id)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&*self.pool)
        .await
        .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "list member read positions"))?;
        Ok(rows
            .iter()
            .map(|row| crate::domain::model::MemberReadPosition {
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
    ) -> Result<Vec<crate::domain::model::ReceiptMessage>> {
        let tenant_id = required_tenant(ctx)?;
        if server_msg_ids.is_empty() {
            return Ok(Vec::new());
        }
        // idx_messages_tenant_server_id 上的 ANY 查找：O(ids)。
        let rows = sqlx::query(
            r#"
            SELECT server_id, seq, sender_id, status
            FROM messages
            WHERE tenant_id = $1
              AND server_id = ANY($2)
              AND conversation_id = $3
            "#,
        )
        .bind(tenant_id)
        .bind(server_msg_ids)
        .bind(conversation_id)
        .fetch_all(&*self.pool)
        .await
        .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "find receipt messages"))?;
        Ok(rows
            .iter()
            .map(|row| crate::domain::model::ReceiptMessage {
                server_id: row.get("server_id"),
                seq: row.get("seq"),
                sender_id: row.get("sender_id"),
                status: row.get("status"),
            })
            .collect())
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

    async fn mark_as_read(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        seq: i64,
    ) -> Result<()> {
        unread::mark_as_read(self, ctx, conversation_id, seq).await
    }

    async fn update_user_settings(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        patch: &crate::domain::model::UpdateConversationUserSettingsPatch,
    ) -> Result<crate::domain::model::ConversationUserSettings> {
        user_settings::update_user_settings(self, ctx, patch).await
    }

    async fn apply_message_event(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        sender_id: &str,
        seq: i64,
        status: i32,
    ) -> Result<()> {
        unread::apply_message_event(self, ctx, conversation_id, sender_id, seq, status).await
    }

    async fn get_unread_count(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
    ) -> Result<i32> {
        unread::get_unread_count(self, ctx, conversation_id).await
    }
}
