use std::sync::Arc;

use flare_im_server_runtime::context::Context;

use flare_im_server_runtime::error::{Result, require_user_id};
use tracing::debug;

use crate::application::commands::{
    CreateConversationCommand, DeleteConversationCommand, EnsureConversationCommand,
    ForceConversationSyncCommand, ManageParticipantsCommand, MarkConversationAsReadCommand,
    PurgeConversationHistoryCommand, UpdateConversationCommand,
    UpdateConversationUserSettingsCommand, UpdateCursorCommand, UpdatePresenceCommand,
    UpdateUserNotificationSettingsCommand,
};
use crate::application::policy::settings_owner;
use crate::domain::ports::PresenceRepository;
use crate::domain::read_repo::ConversationReadRepository;
use crate::domain::write_repo::{ConversationWriteRepository, NotificationSettingsWriteRepository};

mod lifecycle;
mod read_state;

/// 会话命令处理器（会话仓储、在线状态由 wire 选定具体实现，静态分发）。写仓储之外持读仓储，
/// 用于写后回读与幂等补成员时的查找。
pub struct ConversationCommandHandler<CR, PR> {
    conversation_repo: Arc<CR>,
    presence_repo: Arc<PR>,
}

impl<CR, PR> ConversationCommandHandler<CR, PR>
where
    CR: ConversationWriteRepository
        + ConversationReadRepository
        + NotificationSettingsWriteRepository,
    PR: PresenceRepository,
{
    pub fn new(conversation_repo: Arc<CR>, presence_repo: Arc<PR>) -> Self {
        Self {
            conversation_repo,
            presence_repo,
        }
    }

    /// 处理创建会话命令。带业务键时会话 ID 由键推导（群的 `channel_id` 就是键），见
    /// [`keyed_conversation`](crate::domain::aggregate::keyed_conversation)。
    pub async fn handle_create_conversation(
        &self,
        ctx: &Context,
        mut command: CreateConversationCommand,
    ) -> Result<crate::domain::Conversation> {
        debug!(
            conversation_type = command.conversation_type.as_int(),
            business_type = %command.business_type,
            "Handling create session command"
        );
        if let Some(key) = command.external_key.take() {
            let (conversation_id, channel_id) = crate::domain::aggregate::keyed_conversation(
                command.conversation_type,
                &key,
                std::mem::take(&mut command.channel_id),
                command.conversation_id.is_some(),
            )?;
            command.conversation_id = Some(conversation_id);
            command.channel_id = channel_id;
        }

        let session = self.create_conversation(ctx, command).await?;

        debug!(conversation_id = %session.conversation_id, "Conversation created");
        Ok(session)
    }

    /// 处理会话确保事件：按给定 ID 幂等建私有会话。初始成员无历史下限——他们本来就在场，没有
    /// 「入群前」可言。
    pub async fn handle_ensure_conversation(
        &self,
        ctx: &Context,
        command: EnsureConversationCommand,
    ) -> Result<crate::domain::Conversation> {
        let participants = command
            .participant_ids
            .into_iter()
            .map(|user_id| crate::domain::ConversationParticipant {
                user_id,
                roles: vec![],
                muted: false,
                pinned: false,
                attributes: std::collections::HashMap::new(),
                visible_from_seq: 0,
                mention_only: false,
                archived: false,
            })
            .collect();
        self.create_conversation(
            ctx,
            CreateConversationCommand {
                conversation_type: command.conversation_type,
                business_type: command.business_type,
                participants,
                attributes: std::collections::HashMap::new(),
                visibility: crate::domain::ConversationVisibility::Private,
                channel_id: command.channel_id,
                conversation_id: Some(command.conversation_id),
                external_key: None,
            },
        )
        .await
    }

    /// 处理删除会话命令
    pub async fn handle_delete_conversation(
        &self,
        ctx: &Context,
        command: DeleteConversationCommand,
    ) -> Result<()> {
        debug!(
            conversation_id = %command.conversation_id,
            hard_delete = command.hard_delete,
            "Handling delete session command"
        );

        self.delete_conversation(ctx, &command.conversation_id, command.hard_delete)
            .await?;

        debug!(conversation_id = %command.conversation_id, "Conversation deleted");
        Ok(())
    }

    /// 处理按时间边界清除会话历史命令
    pub async fn handle_purge_conversation_history(
        &self,
        ctx: &Context,
        command: PurgeConversationHistoryCommand,
    ) -> Result<crate::domain::ConversationHistoryPurge> {
        debug!(
            conversation_id = %command.conversation_id,
            before_ms = command.before_ms,
            before_epoch = command.before_epoch,
            "Handling purge conversation history command"
        );
        self.purge_history(
            ctx,
            &command.conversation_id,
            command.before_ms,
            &command.epoch_attribute,
            command.before_epoch,
        )
        .await
    }

    /// Advance the history cutoff through `through_seq` after a verified service operation.
    pub async fn handle_clear_history_for_everyone(
        &self,
        ctx: &Context,
        conversation_id: &str,
        through_seq: u64,
    ) -> Result<u64> {
        self.clear_history_for_everyone(ctx, conversation_id, through_seq)
            .await
    }

    /// 处理强制会话同步命令
    pub async fn handle_force_conversation_sync(
        &self,
        ctx: &Context,
        command: ForceConversationSyncCommand,
    ) -> Result<Vec<String>> {
        let user_id = require_user_id(ctx)?;

        debug!(
            user_id = %user_id,
            session_count = command.conversation_ids.len(),
            "Handling force session sync command"
        );

        let missing = self
            .force_conversation_sync(ctx, &command.conversation_ids, command.reason.as_deref())
            .await?;

        Ok(missing)
    }

    /// 处理管理参与者命令
    pub async fn handle_manage_participants(
        &self,
        ctx: &Context,
        command: ManageParticipantsCommand,
    ) -> Result<Vec<crate::domain::ConversationParticipant>> {
        debug!(
            conversation_id = %command.conversation_id,
            to_add = command.to_add.len(),
            to_remove = command.to_remove.len(),
            "Handling manage participants command"
        );

        let participants = self
            .manage_participants(
                ctx,
                &command.conversation_id,
                command.to_add,
                command.to_remove,
                command.role_updates,
            )
            .await?;

        debug!(conversation_id = %command.conversation_id, "Participants managed");
        Ok(participants)
    }

    /// 处理更新游标命令
    pub async fn handle_update_cursor(
        &self,
        ctx: &Context,
        command: UpdateCursorCommand,
    ) -> Result<()> {
        let user_id = require_user_id(ctx)?;

        debug!(
            user_id = %user_id,
            conversation_id = %command.conversation_id,
            sync_seq = command.sync_seq,
            "Handling update cursor command"
        );

        self.update_cursor(ctx, &command.conversation_id, command.sync_seq)
            .await?;

        Ok(())
    }

    /// 标记会话已读（编排 → 领域 `mark_as_read`）
    pub async fn handle_mark_conversation_as_read(
        &self,
        ctx: &Context,
        command: MarkConversationAsReadCommand,
    ) -> Result<()> {
        let user_id = require_user_id(ctx)?;

        debug!(
            user_id = %user_id,
            conversation_id = %command.conversation_id,
            read_seq = command.read_seq,
            "Handling mark conversation as read"
        );

        self.mark_as_read(ctx, &command.conversation_id, command.read_seq)
            .await?;

        Ok(())
    }

    pub async fn handle_update_conversation_user_settings(
        &self,
        ctx: &Context,
        command: UpdateConversationUserSettingsCommand,
    ) -> Result<crate::domain::ConversationUserSettings> {
        let user_id = require_user_id(ctx)?;
        debug!(
            user_id = %user_id,
            conversation_id = %command.conversation_id,
            base_settings_version = command.base_settings_version,
            "Handling update conversation user settings"
        );
        self.update_user_settings(
            ctx,
            &crate::domain::UpdateConversationUserSettingsPatch {
                conversation_id: command.conversation_id,
                is_mention_only: command.is_mention_only,
                is_pinned: command.is_pinned,
                is_muted: command.is_muted,
                is_archived: command.is_archived,
                draft: command.draft,
                base_settings_version: command.base_settings_version,
                clear_history_through_seq: command.clear_history_through_seq,
                notify_all: command.notify_all,
            },
        )
        .await
    }

    /// 部分更新调用者本人的用户级通知设置：请求字段先校验成领域补丁（至少改一项、勿扰时段不能
    /// 既设又取消、取值在已知范围内），再按 `base_settings_version` 做乐观并发写入。
    pub async fn handle_update_user_notification_settings(
        &self,
        ctx: &Context,
        command: UpdateUserNotificationSettingsCommand,
    ) -> Result<crate::domain::UserNotificationSettings> {
        let user_id = settings_owner(ctx)?;
        let patch = crate::domain::UserNotificationSettingsPatch::from_request(
            command.quiet_hours,
            command.clear_quiet_hours,
            command.preview,
            command.multi_device,
            command.switches,
            command.base_settings_version,
        )?;
        debug!(
            user_id = %user_id,
            base_settings_version = command.base_settings_version,
            "Handling update user notification settings"
        );
        self.update_user_notification_settings(ctx, user_id, &patch)
            .await
    }

    /// 处理更新设备状态命令
    pub async fn handle_update_presence(
        &self,
        ctx: &Context,
        command: UpdatePresenceCommand,
    ) -> Result<()> {
        let user_id = require_user_id(ctx)?;

        debug!(
            user_id = %user_id,
            device_id = %command.device_id,
            state = ?command.state,
            "Handling update presence command"
        );

        self.update_presence(
            ctx,
            &command.device_id,
            command.device_platform,
            command.state,
            command.conflict_resolution,
            command.notify_conflict,
            command.conflict_reason,
        )
        .await?;

        Ok(())
    }

    /// 处理更新会话命令
    pub async fn handle_update_conversation(
        &self,
        ctx: &Context,
        command: UpdateConversationCommand,
    ) -> Result<crate::domain::Conversation> {
        debug!(
            conversation_id = %command.conversation_id,
            "Handling update conversation command"
        );

        let conversation = self
            .update_conversation(
                ctx,
                &command.conversation_id,
                command.display_name,
                command.attributes,
                command.visibility,
                command.lifecycle_state,
            )
            .await?;

        debug!(conversation_id = %command.conversation_id, "Conversation updated");
        Ok(conversation)
    }
}
