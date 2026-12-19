//! 读位置、在线状态、未读维护与本人设置。

use std::collections::{HashMap, HashSet};

use flare_im_server_runtime::context::Context;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result, require_user_id};
use tracing::{debug, warn};

use crate::domain::ports::PresenceUpdate;
use crate::domain::{
    ConflictResolutionPolicy, DeviceState, UserNotificationSettings, UserNotificationSettingsPatch,
};

use super::ConversationCommandHandler;
use crate::domain::ports::PresenceRepository;
use crate::domain::read_repo::ConversationReadRepository;
use crate::domain::write_repo::{ConversationWriteRepository, NotificationSettingsWriteRepository};

impl<CR, PR> ConversationCommandHandler<CR, PR>
where
    CR: ConversationWriteRepository
        + ConversationReadRepository
        + NotificationSettingsWriteRepository,
    PR: PresenceRepository,
{
    /// 更新游标（业务逻辑）
    pub async fn update_cursor(
        &self,
        ctx: &Context,
        conversation_id: &str,
        sync_seq: i64,
    ) -> Result<()> {
        self.conversation_repo
            .update_cursor(ctx, conversation_id, sync_seq)
            .await
    }

    /// 更新设备状态（业务逻辑）
    #[allow(clippy::too_many_arguments)]
    pub async fn update_presence(
        &self,
        ctx: &Context,
        device_id: &str,
        platform: Option<String>,
        state: DeviceState,
        conflict_resolution: Option<ConflictResolutionPolicy>,
        notify_conflict: bool,
        conflict_reason: Option<String>,
    ) -> Result<()> {
        let user_id = require_user_id(ctx)?;
        let update = PresenceUpdate {
            user_id: user_id.to_string(),
            device_id: device_id.to_string(),
            device_platform: platform,
            state,
            conflict_resolution,
            notify_conflict,
            conflict_reason,
        };
        self.presence_repo.update_presence(ctx, update).await
    }

    /// 强制会话同步（业务逻辑）
    pub async fn force_conversation_sync(
        &self,
        ctx: &Context,
        conversation_ids: &[String],
        reason: Option<&str>,
    ) -> Result<Vec<String>> {
        if conversation_ids.is_empty() {
            return Ok(Vec::new());
        }

        let bootstrap = self
            .conversation_repo
            .load_bootstrap(ctx, &HashMap::new(), 0)
            .await?;

        let known: HashSet<String> = bootstrap
            .summaries
            .iter()
            .map(|summary| summary.conversation_id.clone())
            .collect();

        let missing: Vec<String> = conversation_ids
            .iter()
            .filter(|conversation_id| !known.contains(*conversation_id))
            .cloned()
            .collect();

        let user_id = require_user_id(ctx)?;
        if missing.is_empty() {
            debug!(
                user_id = %user_id,
                conversations = ?conversation_ids,
                reason = reason.unwrap_or(""),
                "force conversation sync requested"
            );
        } else {
            warn!(
                user_id = %user_id,
                missing = ?missing,
                reason = reason.unwrap_or(""),
                "force conversation sync encountered unknown conversations"
            );
        }

        Ok(missing)
    }

    /// 消息被撤回或对全会话删除后，重算还没读到它的成员的未读（只会变少，可重复）。
    pub async fn retract_message_unread(
        &self,
        ctx: &Context,
        conversation_id: &str,
        server_msg_id: &str,
    ) -> Result<()> {
        self.conversation_repo
            .retract_message_unread(ctx, conversation_id, server_msg_id)
            .await
    }

    /// 标记会话为已读（业务逻辑）
    ///
    /// 更新用户的 last_read_msg_seq，并重新计算未读数
    pub async fn mark_as_read(&self, ctx: &Context, conversation_id: &str, seq: i64) -> Result<()> {
        if seq <= 0 {
            return Err(ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                "read_seq must be greater than 0",
            )
            .details(format!("conversation_id={conversation_id}, read_seq={seq}"))
            .build_error());
        }
        let user_id = ctx.user_id().unwrap_or("0");
        self.conversation_repo
            .mark_as_read(ctx, conversation_id, seq)
            .await?;
        debug!(
            user_id = %user_id,
            conversation_id = %conversation_id,
            seq,
            "Marked messages as read"
        );
        Ok(())
    }

    pub async fn update_user_settings(
        &self,
        ctx: &Context,
        patch: &crate::domain::UpdateConversationUserSettingsPatch,
    ) -> Result<crate::domain::ConversationUserSettings> {
        self.conversation_repo
            .update_user_settings(ctx, patch)
            .await
    }

    /// 应用消息事件（写时维护未读计数）。
    pub async fn apply_message_event(
        &self,
        ctx: &Context,
        conversation_id: &str,
        server_msg_id: &str,
        sender_id: &str,
        seq: i64,
        status: i32,
    ) -> Result<()> {
        self.conversation_repo
            .apply_message_event(ctx, conversation_id, server_msg_id, sender_id, seq, status)
            .await
    }

    /// 按补丁更新 `user_id` 的用户级通知设置，返回写入后的设置。补丁至少改一项（构造时已校验，
    /// 这里再挡一次空补丁，免得一次空写也把版本加一）。
    pub async fn update_user_notification_settings(
        &self,
        ctx: &Context,
        user_id: &str,
        patch: &UserNotificationSettingsPatch,
    ) -> Result<UserNotificationSettings> {
        if patch.is_empty() {
            return Err(ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                "at least one notification setting is required",
            )
            .build_error());
        }
        let settings = self
            .conversation_repo
            .update_user_notification_settings(ctx, user_id, patch)
            .await?;
        debug!(
            user_id = %user_id,
            settings_version = settings.settings_version,
            "User notification settings updated"
        );
        Ok(settings)
    }
}
