//! 会话个人设置与用户通知设置的同步读写。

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
    pub(super) async fn conversation_user_settings_sync(
        &self,
        ctx: &Ctx,
        user_id: &str,
        req: ConversationUserSettingsSync,
    ) -> Result<ConversationUserSettingsSyncRes, FlareError> {
        require_nonempty_conversation_id(&req.conversation_id)?;
        debug!(
            user_id = %user_id,
            conversation_id = %req.conversation_id,
            base_settings_version = req.base_settings_version,
            "conversation_user_settings sync"
        );
        let resp = self
            .infra
            .update_conversation_user_settings(
                ctx,
                UpdateConversationUserSettingsRequest {
                    conversation_id: req.conversation_id,
                    is_pinned: req.is_pinned,
                    is_muted: req.is_muted,
                    is_archived: req.is_archived,
                    draft: req.draft,
                    base_settings_version: req.base_settings_version,
                    // 客户端同步协议暂不带该字段：「只接收@我」由业务侧（群通知设置）
                    // 投影下来，不是客户端直接改的。None = 不修改。
                    is_mention_only: None,
                    clear_history_through_seq: req.clear_history_through_seq,
                    notify_all: req.notify_all,
                },
            )
            .await?;
        Ok(ConversationUserSettingsSyncRes {
            settings: resp.settings,
        })
    }

    /// 部分更新当前用户的用户级通知设置：原样转给会话服务（校验与版本冲突都在那边），用户只取
    /// 认证上下文，请求里不带。
    pub(super) async fn user_notification_settings_sync(
        &self,
        ctx: &Ctx,
        user_id: &str,
        req: UserNotificationSettingsSync,
    ) -> Result<UserNotificationSettingsSyncRes, FlareError> {
        debug!(
            user_id = %user_id,
            base_settings_version = req.base_settings_version,
            "user_notification_settings sync"
        );
        let resp = self
            .infra
            .update_user_notification_settings(
                ctx,
                UpdateUserNotificationSettingsRequest {
                    quiet_hours: req.quiet_hours,
                    clear_quiet_hours: req.clear_quiet_hours,
                    preview: req.preview,
                    multi_device: req.multi_device,
                    base_settings_version: req.base_settings_version,
                },
            )
            .await?;
        Ok(UserNotificationSettingsSyncRes {
            settings: resp.settings,
        })
    }

    /// 读当前用户的用户级通知设置。
    pub(super) async fn get_user_notification_settings_sync(
        &self,
        ctx: &Ctx,
        user_id: &str,
        _req: GetUserNotificationSettingsSync,
    ) -> Result<GetUserNotificationSettingsSyncRes, FlareError> {
        debug!(user_id = %user_id, "get_user_notification_settings sync");
        let resp = self
            .infra
            .get_user_notification_settings(ctx, GetUserNotificationSettingsRequest {})
            .await?;
        Ok(GetUserNotificationSettingsSyncRes {
            settings: resp.settings,
        })
    }
}
