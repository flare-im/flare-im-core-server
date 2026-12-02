//! 会话生命周期：建会话（含幂等补成员）、改、删、清除历史、管理成员。

use std::collections::HashMap;

use flare_im_server_runtime::context::Context;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};
use flare_im_transport::conversation::validate_conversation_id;
use tracing::debug;

use crate::domain::aggregate::{
    generate_conversation_id, history_purge_boundary, participants_for_ensure,
    resolve_channel_route,
};
use crate::domain::{
    Conversation, ConversationLifecycleState, ConversationParticipant, ConversationType,
    ConversationUpdate, ConversationVisibility,
};

use super::ConversationCommandHandler;
use crate::application::policy;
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
    /// 创建会话（业务逻辑）
    ///
    /// 如果 attributes 中包含 "conversation_id" 且会话不存在，则使用指定的 conversation_id
    /// 否则生成新的 UUID 作为 conversation_id
    ///
    /// 如果会话已存在，则更新参与者，确保所有参与者都在会话中
    #[allow(clippy::too_many_arguments)]
    pub async fn create_conversation(
        &self,
        ctx: &Context,
        conversation_type: ConversationType,
        business_type: String,
        participants: Vec<ConversationParticipant>,
        mut attributes: HashMap<String, String>,
        visibility: ConversationVisibility,
        stored_channel_id: String,
    ) -> Result<Conversation> {
        // 新会话的租户只取上下文：缺租户即拒绝，不再按租户 "0" 建会话、生成系统会话 ID（W12-T）。
        // 仓储写入同样要求上下文租户，这里在读写仓储之前就拒绝。显式的租户 "0" 照常。
        let tenant_id = ctx
            .tenant_id()
            .filter(|tenant_id| !tenant_id.trim().is_empty())
            .ok_or_else(|| {
                ErrorBuilder::new(
                    ErrorCode::InvalidParameter,
                    "tenant required to create a conversation",
                )
                .build_error()
            })?;
        let stored_channel_id = stored_channel_id.trim().to_string();
        let (resolved_channel_route_id, normalized_channel_id) =
            resolve_channel_route(conversation_type, &attributes, &stored_channel_id)?;
        // 尝试从 attributes 中提取指定的 conversation_id
        if let Some(requested_conversation_id) = attributes.remove("conversation_id") {
            let requested_conversation_id = requested_conversation_id.trim().to_string();
            if let Err(e) = validate_conversation_id(&requested_conversation_id) {
                return Err(ErrorBuilder::new(
                    ErrorCode::InvalidParameter,
                    format!("invalid conversation_id: {e}"),
                )
                .details(format!("conversation_id={requested_conversation_id}"))
                .build_error());
            }

            // 检查会话是否已存在
            if let Ok(Some(existing_session)) = self
                .conversation_repo
                .get_conversation(ctx, &requested_conversation_id)
                .await
            {
                // 会话已存在，更新参与者（确保所有参与者都在会话中）
                self.ensure_participants_on_existing(
                    ctx,
                    conversation_type,
                    &existing_session,
                    participants,
                    &requested_conversation_id,
                )
                .await?;

                // 返回现有会话
                Ok(existing_session)
            } else {
                // 会话不存在，使用指定的 conversation_id 创建新会话
                debug!(
                    conversation_id = %requested_conversation_id,
                    "Creating new session with provided conversation_id from attributes"
                );
                let session = Conversation {
                    tenant_id: tenant_id.to_string(),
                    conversation_id: requested_conversation_id.clone(),
                    conversation_type,
                    business_type,
                    channel_id: normalized_channel_id,
                    display_name: None,
                    attributes,
                    participants,
                    visibility,
                    lifecycle_state: ConversationLifecycleState::Active,
                    policy: None,
                    created_at: chrono::Utc::now(),
                    updated_at: chrono::Utc::now(),
                };

                self.conversation_repo
                    .create_conversation(ctx, &session)
                    .await?;
                debug!(conversation_id = %requested_conversation_id, "Conversation created with provided conversation_id");
                Ok(session)
            }
        } else {
            // 没有指定 conversation_id，根据会话类型生成
            let conversation_id = generate_conversation_id(
                ctx.user_id(),
                tenant_id,
                conversation_type,
                &participants,
                &attributes,
                resolved_channel_route_id.as_deref(),
            )?;

            let session = Conversation {
                tenant_id: tenant_id.to_string(),
                conversation_id: conversation_id.clone(),
                conversation_type,
                business_type,
                channel_id: normalized_channel_id,
                display_name: None,
                attributes,
                participants,
                visibility,
                lifecycle_state: ConversationLifecycleState::Active,
                policy: None,
                created_at: chrono::Utc::now(),
                updated_at: chrono::Utc::now(),
            };

            self.conversation_repo
                .create_conversation(ctx, &session)
                .await?;
            debug!(
                conversation_id = %conversation_id,
                "Conversation created with generated conversation_id"
            );
            Ok(session)
        }
    }

    /// 已存在的会话补齐缺失成员；单聊活跃时把本人带回列表。
    async fn ensure_participants_on_existing(
        &self,
        ctx: &Context,
        conversation_type: ConversationType,
        existing_session: &Conversation,
        participants: Vec<ConversationParticipant>,
        requested_conversation_id: &str,
    ) -> Result<()> {
        debug!(
            conversation_id = %requested_conversation_id,
            participant_count = participants.len(),
            "Conversation already exists, ensuring all participants are added"
        );

        // 获取需要添加的参与者（不在现有参与者列表中的）
        let reopen_user = if conversation_type == ConversationType::Single
            && existing_session.conversation_type == ConversationType::Single
            && existing_session.lifecycle_state == ConversationLifecycleState::Active
        {
            policy::member_read_viewer(ctx)
        } else {
            None
        };
        let participants_to_add =
            participants_for_ensure(&existing_session.participants, participants, reopen_user);

        if !participants_to_add.is_empty() {
            debug!(
                conversation_id = %requested_conversation_id,
                new_participants = participants_to_add.len(),
                "Adding new participants to existing session"
            );
            self.conversation_repo
                .manage_participants(
                    ctx,
                    requested_conversation_id,
                    &participants_to_add,
                    &[],
                    &[],
                )
                .await?;
        }
        Ok(())
    }

    /// 更新会话（业务逻辑）
    pub async fn update_conversation(
        &self,
        ctx: &Context,
        conversation_id: &str,
        display_name: Option<String>,
        attributes: Option<HashMap<String, String>>,
        visibility: Option<ConversationVisibility>,
        lifecycle_state: Option<ConversationLifecycleState>,
    ) -> Result<Conversation> {
        self.conversation_repo
            .update_conversation(
                ctx,
                conversation_id,
                &ConversationUpdate {
                    display_name,
                    attributes,
                    visibility,
                    lifecycle_state,
                },
            )
            .await?;
        let conversation = self
            .conversation_repo
            .get_conversation(ctx, conversation_id)
            .await?
            .ok_or_else(|| {
                ErrorBuilder::new(ErrorCode::MessageNotFound, "conversation not found")
                    .details(format!("conversation_id={}", conversation_id))
                    .build_error()
            })?;

        debug!(conversation_id = %conversation_id, "Conversation updated");
        Ok(conversation)
    }

    /// 删除会话（业务逻辑）
    pub async fn delete_conversation(
        &self,
        ctx: &Context,
        conversation_id: &str,
        hard_delete: bool,
    ) -> Result<()> {
        self.conversation_repo
            .delete_conversation(ctx, conversation_id, hard_delete)
            .await?;
        debug!(conversation_id = %conversation_id, hard_delete = hard_delete, "Conversation deleted");
        Ok(())
    }

    /// 清除会话早于某服务端时刻的历史（业务逻辑）
    ///
    /// 边界是调用方给的服务端时间（Unix 毫秒），必须为正：0 或负值在旧协议里表示「没给」，
    /// 若当成「删到 1970 年」会静默成为空操作，调用方会误以为已经清过。
    pub async fn purge_history_before(
        &self,
        ctx: &Context,
        conversation_id: &str,
        before_ms: i64,
    ) -> Result<crate::domain::ConversationHistoryPurge> {
        self.purge_history(ctx, conversation_id, before_ms, "", 0)
            .await
    }

    pub async fn clear_history_for_everyone(
        &self,
        ctx: &Context,
        conversation_id: &str,
        through_seq: u64,
    ) -> Result<u64> {
        if conversation_id.trim().is_empty() {
            return Err(ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                "conversation_id is required",
            )
            .build_error());
        }
        let through_seq = i64::try_from(through_seq)
            .ok()
            .filter(|seq| *seq > 0)
            .ok_or_else(|| {
                ErrorBuilder::new(
                    ErrorCode::InvalidParameter,
                    "through_seq must be a positive conversation seq",
                )
                .build_error()
            })?;
        self.conversation_repo
            .clear_history_for_everyone(ctx, conversation_id, through_seq)
            .await
    }

    /// 清除会话历史（业务逻辑），可带纪元围栏。
    ///
    /// `before_epoch == 0`：只按时间边界，`before_ms` 必须为正，`epoch_attribute` 必须为空。
    /// `before_epoch > 0`：消息 attributes 里 `epoch_attribute` 是非负整数的，纪元小于
    /// `before_epoch` 才删，与时间无关；其余消息回落到 `before_ms`，此时 `before_ms` 可以为 0
    /// （这类消息一条不删）。负的纪元或时间一律是参数错误。
    pub async fn purge_history(
        &self,
        ctx: &Context,
        conversation_id: &str,
        before_ms: i64,
        epoch_attribute: &str,
        before_epoch: i64,
    ) -> Result<crate::domain::ConversationHistoryPurge> {
        let boundary = history_purge_boundary(before_ms, epoch_attribute, before_epoch)?;
        self.conversation_repo
            .purge_history(ctx, conversation_id, &boundary)
            .await
    }

    /// 管理参与者（业务逻辑）
    pub async fn manage_participants(
        &self,
        ctx: &Context,
        conversation_id: &str,
        to_add: Vec<ConversationParticipant>,
        to_remove: Vec<String>,
        role_updates: Vec<(String, Vec<String>)>,
    ) -> Result<Vec<ConversationParticipant>> {
        let mut participants = self
            .conversation_repo
            .manage_participants(ctx, conversation_id, &to_add, &to_remove, &role_updates)
            .await?;
        crate::domain::keep_personal_settings_of(
            &mut participants,
            policy::member_read_viewer(ctx),
        );
        debug!(
            conversation_id = %conversation_id,
            added = to_add.len(),
            removed = to_remove.len(),
            role_updates = role_updates.len(),
            "Participants managed"
        );
        Ok(participants)
    }
}
