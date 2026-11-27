use std::collections::HashMap;
use std::sync::Arc;

use chrono::{TimeZone, Utc};
use redis::{AsyncCommands, aio::ConnectionManager};

use crate::bootstrap::config::ConversationConfig;
use crate::domain::model::{
    Conversation, ConversationBootstrapResult, ConversationFilter, ConversationParticipant,
    ConversationParticipantsPage, ConversationSort, ConversationSummary, ConversationType,
    ConversationUpdate,
};
use crate::domain::repository::ConversationRepository;
use flare_im_server_runtime::error::{
    ErrorBuilder, ErrorCode, Result, map_infra_error, require_user_id,
};

const HSET_CURSOR_MAX_SCRIPT: &str = r#"
local current = redis.call('HGET', KEYS[1], ARGV[1])
local next = tonumber(ARGV[2])
if next == nil then
  return redis.error_reply('invalid cursor value')
end
if current == false then
  redis.call('HSET', KEYS[1], ARGV[1], next)
  return next
end
local current_num = tonumber(current)
if current_num == nil or next > current_num then
  redis.call('HSET', KEYS[1], ARGV[1], next)
  return next
end
return current_num
"#;

pub struct RedisConversationRepository {
    client: Arc<redis::Client>,
    config: Arc<ConversationConfig>,
}

fn redis_not_supported(method: &str) -> flare_im_server_runtime::error::FlareError {
    ErrorBuilder::new(
        ErrorCode::OperationNotSupported,
        format!(
            "RedisConversationRepository does not support {}. Use PostgresConversationRepository instead.",
            method
        ),
    )
    .build_error()
}

impl RedisConversationRepository {
    pub fn new(client: Arc<redis::Client>, config: Arc<ConversationConfig>) -> Self {
        Self { client, config }
    }

    async fn connection(&self) -> Result<ConnectionManager> {
        ConnectionManager::new(self.client.as_ref().clone())
            .await
            .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "redis connection"))
    }

    fn session_state_key(&self, conversation_id: &str) -> String {
        format!(
            "{}:{}",
            self.config.conversation_state_prefix, conversation_id
        )
    }

    fn session_unread_key(&self, conversation_id: &str) -> String {
        format!(
            "{}:{}",
            self.config.conversation_unread_prefix, conversation_id
        )
    }

    fn user_cursor_key(&self, user_id: &str) -> String {
        format!("{}:{}", self.config.user_cursor_prefix, user_id)
    }

    async fn hset_cursor_max(
        conn: &mut ConnectionManager,
        cursor_key: &str,
        conversation_id: &str,
        sync_seq: i64,
        operation: &'static str,
    ) -> Result<()> {
        let _: i64 = redis::Script::new(HSET_CURSOR_MAX_SCRIPT)
            .key(cursor_key)
            .arg(conversation_id)
            .arg(sync_seq)
            .invoke_async(conn)
            .await
            .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, operation))?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl ConversationRepository for RedisConversationRepository {
    async fn load_bootstrap(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        client_cursor: &HashMap<String, i64>,
        updated_after_ms: i64,
    ) -> Result<ConversationBootstrapResult> {
        let user_id = require_user_id(ctx)?;
        let mut conn = self.connection().await?;

        let cursor_key = self.user_cursor_key(&user_id);
        let mut server_cursor: HashMap<String, i64> = conn
            .hgetall::<_, HashMap<String, String>>(&cursor_key)
            .await
            .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "redis hgetall user cursor"))?
            .into_iter()
            .filter_map(|(k, v)| v.parse::<i64>().ok().map(|ts| (k, ts)))
            .collect();

        for (conversation_id, ts) in client_cursor {
            server_cursor.entry(conversation_id.clone()).or_insert(*ts);
        }

        let mut summaries = Vec::new();

        for conversation_id in server_cursor.keys() {
            let state_key = self.session_state_key(conversation_id);
            let state: HashMap<String, String> = conn
                .hgetall::<_, HashMap<String, String>>(&state_key)
                .await
                .map_err(|e| {
                    map_infra_error(
                        e,
                        ErrorCode::DatabaseError,
                        format!("load session state {}", conversation_id),
                    )
                })?;

            if state.is_empty() {
                continue;
            }

            let unread_key = self.session_unread_key(conversation_id);
            let unread_raw: Option<String> = conn
                .hget(&unread_key, user_id.clone())
                .await
                .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "redis hget unread"))?;
            let unread: i32 = unread_raw
                .and_then(|v| v.parse::<i32>().ok())
                .unwrap_or_default();

            let last_ts = state
                .get("last_message_ts")
                .and_then(|v| v.parse::<i64>().ok());

            // 增量过滤（与 Postgres 实现语义对齐）：最后活跃时间不晚于边界的会话跳过。
            // Redis 读模型无 per-row LATERAL 成本，此处过滤只为响应体量与语义一致。
            if updated_after_ms > 0 && last_ts.map(|ts| ts <= updated_after_ms).unwrap_or(false) {
                continue;
            }

            let summary = ConversationSummary {
                conversation_id: conversation_id.clone(),
                conversation_type: ConversationType::from_db_optional(
                    state.get("conversation_type").cloned(),
                ),
                business_type: state.get("business_type").cloned(),
                last_message_id: state.get("last_message_id").cloned(),
                last_message_time: last_ts.and_then(|ts| Utc.timestamp_millis_opt(ts).single()),
                last_sender_id: state.get("last_sender_id").cloned(),
                last_message_type: state
                    .get("last_message_type")
                    .and_then(|v| v.parse::<i32>().ok()),
                last_content_type: state.get("last_content_type").cloned(),
                last_message_preview: state.get("last_message_preview").cloned(),
                unread_count: unread,
                last_read_seq: 0,
                metadata: HashMap::new(),
                server_cursor_ts: last_ts.or_else(|| server_cursor.get(conversation_id).copied()),
                display_name: state.get("display_name").cloned(),
                last_message_seq: state
                    .get("last_message_seq")
                    .and_then(|v| v.parse::<i64>().ok()),
                channel_id: state.get("channel_id").cloned().unwrap_or_default(),
                participant_version: 0,
                member_preview: Vec::new(),
                is_muted: false,
                is_mention_only: false,
                notify_all: false,
                is_pinned: false,
                is_archived: false,
                settings_version: 0,
                draft: None,
                visible_after_seq: 0,
            };

            summaries.push(summary);
        }

        summaries.sort_by(|a, b| {
            let at = a.server_cursor_ts.unwrap_or_default();
            let bt = b.server_cursor_ts.unwrap_or_default();
            bt.cmp(&at)
        });

        Ok(ConversationBootstrapResult {
            summaries,
            recent_messages: Vec::new(),
            cursor_map: server_cursor,
            policy: self.config.default_policy.clone(),
        })
    }

    async fn update_cursor(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        sync_seq: i64,
    ) -> Result<()> {
        let user_id = require_user_id(ctx)?;
        let mut conn = self.connection().await?;
        let cursor_key = self.user_cursor_key(&user_id);
        Self::hset_cursor_max(
            &mut conn,
            &cursor_key,
            conversation_id,
            sync_seq,
            "redis max cursor update",
        )
        .await?;
        Ok(())
    }

    async fn create_conversation(
        &self,
        _ctx: &flare_im_server_runtime::context::Context,
        _session: &Conversation,
    ) -> Result<()> {
        Err(redis_not_supported("create_conversation"))
    }

    async fn get_conversation(
        &self,
        _ctx: &flare_im_server_runtime::context::Context,
        _conversation_id: &str,
    ) -> Result<Option<Conversation>> {
        Err(redis_not_supported("get_conversation"))
    }

    async fn update_conversation(
        &self,
        _ctx: &flare_im_server_runtime::context::Context,
        _conversation_id: &str,
        _update: &ConversationUpdate,
    ) -> Result<()> {
        Err(redis_not_supported("update_conversation"))
    }

    async fn delete_conversation(
        &self,
        _ctx: &flare_im_server_runtime::context::Context,
        _conversation_id: &str,
        _hard_delete: bool,
    ) -> Result<()> {
        Err(redis_not_supported("delete_conversation"))
    }

    async fn purge_history(
        &self,
        _ctx: &flare_im_server_runtime::context::Context,
        _conversation_id: &str,
        _boundary: &crate::domain::model::HistoryPurgeBoundary,
    ) -> Result<crate::domain::model::ConversationHistoryPurge> {
        Err(redis_not_supported("purge_history"))
    }

    async fn manage_participants(
        &self,
        _ctx: &flare_im_server_runtime::context::Context,
        _conversation_id: &str,
        _to_add: &[ConversationParticipant],
        _to_remove: &[String],
        _role_updates: &[(String, Vec<String>)],
    ) -> Result<Vec<ConversationParticipant>> {
        Err(redis_not_supported("manage_participants"))
    }

    async fn list_conversation_participants(
        &self,
        _ctx: &flare_im_server_runtime::context::Context,
        _conversation_id: &str,
        _cursor: Option<&str>,
        _limit: i32,
        _include_removed: bool,
        _skip_metadata: bool,
        _scope: crate::domain::model::ParticipantScope,
    ) -> Result<ConversationParticipantsPage> {
        Err(redis_not_supported("list_conversation_participants"))
    }

    async fn find_conversation_members(
        &self,
        _ctx: &flare_im_server_runtime::context::Context,
        _conversation_id: &str,
        _user_ids: &[String],
    ) -> Result<Vec<ConversationParticipant>> {
        Err(redis_not_supported("find_conversation_members"))
    }

    async fn list_recent_unread_conversations(
        &self,
        _ctx: &flare_im_server_runtime::context::Context,
        _user_id: &str,
        _since: chrono::DateTime<chrono::Utc>,
        _limit: usize,
    ) -> Result<Vec<crate::domain::model::RecentUnreadConversation>> {
        Err(redis_not_supported("list_recent_unread_conversations"))
    }

    async fn retract_message_unread(
        &self,
        _ctx: &flare_im_server_runtime::context::Context,
        _conversation_id: &str,
        _server_msg_id: &str,
    ) -> Result<()> {
        Err(redis_not_supported("retract_message_unread"))
    }

    async fn list_member_read_positions(
        &self,
        _ctx: &flare_im_server_runtime::context::Context,
        _conversation_id: &str,
        _limit: usize,
    ) -> Result<Vec<crate::domain::model::MemberReadPosition>> {
        Err(redis_not_supported("list_member_read_positions"))
    }

    async fn find_receipt_messages(
        &self,
        _ctx: &flare_im_server_runtime::context::Context,
        _conversation_id: &str,
        _server_msg_ids: &[String],
    ) -> Result<Vec<crate::domain::model::ReceiptMessage>> {
        Err(redis_not_supported("find_receipt_messages"))
    }

    async fn search_conversations(
        &self,
        _ctx: &flare_im_server_runtime::context::Context,
        _filters: &[ConversationFilter],
        _sort: &[ConversationSort],
        _limit: usize,
        _offset: usize,
    ) -> Result<(Vec<ConversationSummary>, usize)> {
        Err(redis_not_supported("search_conversations"))
    }

    async fn mark_as_read(
        &self,
        _ctx: &flare_im_server_runtime::context::Context,
        _conversation_id: &str,
        _seq: i64,
    ) -> Result<()> {
        Err(redis_not_supported("mark_as_read"))
    }

    async fn update_user_settings(
        &self,
        _ctx: &flare_im_server_runtime::context::Context,
        _patch: &crate::domain::model::UpdateConversationUserSettingsPatch,
    ) -> Result<crate::domain::model::ConversationUserSettings> {
        Err(redis_not_supported("update_user_settings"))
    }

    async fn apply_message_event(
        &self,
        _ctx: &flare_im_server_runtime::context::Context,
        _conversation_id: &str,
        _sender_id: &str,
        _seq: i64,
        _status: i32,
    ) -> Result<()> {
        Err(redis_not_supported("apply_message_event"))
    }

    async fn get_unread_count(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
    ) -> Result<i32> {
        let user_id = require_user_id(ctx)?;
        let mut conn = self.connection().await?;
        let unread_key = self.session_unread_key(conversation_id);
        let unread_raw: Option<String> = conn
            .hget(&unread_key, user_id.clone())
            .await
            .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "redis hget unread"))?;
        let unread: i32 = unread_raw
            .and_then(|v| v.parse::<i32>().ok())
            .unwrap_or_default();
        Ok(unread)
    }
}
