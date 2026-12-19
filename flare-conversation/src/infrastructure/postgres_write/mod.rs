//! # PostgreSQL Conversation Repository（写侧）
//!
//! 会话元数据的 PostgreSQL 写实现；同一个仓储类型的读实现在 `postgres_read`。

use std::collections::HashMap;
use std::sync::Arc;

use chrono::Utc;
use flare_im_server_runtime::error::{
    ErrorBuilder, ErrorCode, Result, map_infra_error, require_user_id,
};
use sqlx::{PgPool, Row};
use tracing::debug;

use crate::domain::write_repo::ConversationWriteRepository;
use crate::domain::{
    Conversation, ConversationHistoryPurge, ConversationParticipant, ConversationUpdate,
    HistoryPurgeBoundary,
};
use crate::infrastructure::adapters::message_cache_redis::MessageCacheInvalidator;
use crate::infrastructure::mapping::{UNREAD_EXCLUDED_STATUSES, required_app};

mod history;
mod lifecycle;
/// 用户级通知设置的写入（`NotificationSettingsWriteRepository`）。
mod notification_settings;
#[cfg(test)]
mod notification_settings_pg_tests;
mod participants;
mod unread;
mod user_settings;

/// 会话 PostgreSQL 仓储用到的配置项（由 bootstrap 从会话服务配置取出）。
#[derive(Clone, Debug)]
pub struct PostgresConversationSettings {
    pub default_policy: crate::domain::ConversationPolicy,
    pub large_conversation_precise_unread_threshold: i32,
}

/// PostgreSQL Conversation Repository实现
pub struct PostgresConversationRepository {
    pub(crate) pool: Arc<PgPool>,
    pub(crate) settings: PostgresConversationSettings,
    /// storage-reader 的消息热缓存；未配置表示 reader 不读缓存，清除历史无需失效。
    pub(crate) message_cache: Option<Arc<dyn MessageCacheInvalidator>>,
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
}

#[async_trait::async_trait]
impl ConversationWriteRepository for PostgresConversationRepository {
    async fn update_cursor(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        sync_seq: i64,
    ) -> Result<()> {
        let app_id = required_app(ctx)?;
        let user_id = require_user_id(ctx)?;
        if conversation_id == "__conversations__" {
            sqlx::query(
                r#"
                INSERT INTO user_sync_cursor (app_id, user_id, conversation_id, last_synced_seq, last_synced_ts, updated_at)
                VALUES ($1, $2, $3, 0, $4, CURRENT_TIMESTAMP)
                ON CONFLICT (app_id, user_id, conversation_id)
                DO UPDATE SET
                    last_synced_seq = 0,
                    last_synced_ts = GREATEST(COALESCE(user_sync_cursor.last_synced_ts, 0), EXCLUDED.last_synced_ts),
                    updated_at = CURRENT_TIMESTAMP
                "#,
            )
            .bind(app_id)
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
                INSERT INTO user_sync_cursor (app_id, user_id, conversation_id, last_synced_seq, last_synced_ts, updated_at)
                VALUES ($1, $2, $3, $4, $5, CURRENT_TIMESTAMP)
                ON CONFLICT (app_id, user_id, conversation_id)
                DO UPDATE SET
                    last_synced_seq = GREATEST(COALESCE(user_sync_cursor.last_synced_seq, 0), EXCLUDED.last_synced_seq),
                    last_synced_ts = GREATEST(COALESCE(user_sync_cursor.last_synced_ts, 0), EXCLUDED.last_synced_ts),
                    updated_at = CURRENT_TIMESTAMP
                "#,
            )
            .bind(app_id)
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

    async fn retract_message_unread(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        server_msg_id: &str,
    ) -> Result<()> {
        unread::retract_message_unread(self, ctx, conversation_id, server_msg_id).await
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
        patch: &crate::domain::UpdateConversationUserSettingsPatch,
    ) -> Result<crate::domain::ConversationUserSettings> {
        user_settings::update_user_settings(self, ctx, patch).await
    }

    async fn apply_message_event(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        conversation_id: &str,
        server_msg_id: &str,
        sender_id: &str,
        seq: i64,
        status: i32,
    ) -> Result<()> {
        unread::apply_message_event(
            self,
            ctx,
            conversation_id,
            server_msg_id,
            sender_id,
            seq,
            status,
        )
        .await
    }
}
