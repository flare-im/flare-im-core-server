//! 名单可见性：名单由业务系统管理的群，成员名单、已读名单与会话摘要里的成员预览只在名册策略
//! 放行时给出（M6：查看者相关的裁剪在查询侧做一次）。可信内部读者（Core 服务、系统）不受限。

use std::collections::HashSet;

use flare_im_core_service_kit::roster_policy::trusted_internal_reader;
use flare_im_server_runtime::context::Context;
use flare_im_server_runtime::error::{FlareError, Result};
use flare_im_transport::conversation::is_group_chat_conversation;

use super::ConversationQueryHandler;
use crate::domain::aggregate::canonical_group_route;
use crate::domain::ports::{MessageProvider, PresenceRepository, RosterDisclosure};
use crate::domain::read_repo::{
    ConversationReadRepository, ConversationRosterOwnerRepository,
    NotificationSettingsReadRepository,
};
use crate::domain::{ConversationSummary, ConversationType};

// Fail closed: a failed check discloses no roster. Say so once per failure, with the
// error code and the number of channels only (no ids, no provider text).
fn allowed_or_closed(checked: Result<HashSet<String>>, channels: usize) -> HashSet<String> {
    checked.unwrap_or_else(|error: FlareError| {
        tracing::warn!(
            code = ?error.code(),
            channels,
            "conversation roster policy check failed; hiding these group rosters"
        );
        HashSet::new()
    })
}

impl<CR, PR, MP> ConversationQueryHandler<CR, PR, MP>
where
    CR: ConversationReadRepository
        + NotificationSettingsReadRepository
        + ConversationRosterOwnerRepository,
    PR: PresenceRepository,
    MP: MessageProvider,
{
    fn policy_configured(&self) -> bool {
        self.roster_policy.as_ref().is_some_and(|p| p.configured())
    }

    async fn allowed_channels(
        &self,
        ctx: &Context,
        channels: &[(String, bool)],
        disclosure: RosterDisclosure,
    ) -> HashSet<String> {
        if channels.is_empty() {
            return HashSet::new();
        }
        let checked = match &self.roster_policy {
            Some(policy) => policy.allowed_channels(ctx, channels, disclosure).await,
            None => Err(flare_im_server_runtime::error::ErrorBuilder::new(
                flare_im_server_runtime::error::ErrorCode::ServiceUnavailable,
                "conversation roster policy unavailable",
            )
            .build_error()),
        };
        allowed_or_closed(checked, channels.len())
    }

    /// 调用者能否看这个会话的完整名单。
    pub(super) async fn can_disclose_roster(
        &self,
        ctx: &Context,
        conversation_id: &str,
    ) -> Result<bool> {
        self.can_disclose(ctx, conversation_id, RosterDisclosure::Full)
            .await
    }

    pub(super) async fn can_disclose(
        &self,
        ctx: &Context,
        conversation_id: &str,
        disclosure: RosterDisclosure,
    ) -> Result<bool> {
        if trusted_internal_reader(ctx) || !is_group_chat_conversation(conversation_id) {
            return Ok(disclosure != RosterDisclosure::OtherUnread);
        }
        let Some((channel_id, explicitly_external)) = self
            .conversation_repo
            .external_roster_channel(
                ctx,
                conversation_id,
                &self.external_roster_business_types,
                self.policy_configured(),
            )
            .await?
        else {
            return Ok(disclosure != RosterDisclosure::OtherUnread);
        };
        if !canonical_group_route(conversation_id, &channel_id) {
            return Ok(false);
        }
        let allowed = self
            .allowed_channels(
                ctx,
                &[(channel_id.clone(), explicitly_external)],
                disclosure,
            )
            .await;
        Ok(allowed.contains(&channel_id))
    }

    /// 摘要里的成员预览（与系统消息的预览、发送者）只在名单可见时保留。策略服务不可达时摘要照给，
    /// 只有明确「不受管」的回答才放行本地名单。
    pub(super) async fn protect_member_previews(
        &self,
        ctx: &Context,
        rows: &mut [ConversationSummary],
    ) {
        if trusted_internal_reader(ctx) {
            return;
        }
        let configured = self.policy_configured();
        let explicitly_external = |row: &ConversationSummary| {
            row.business_type.as_deref().is_some_and(|kind| {
                self.external_roster_business_types
                    .iter()
                    .any(|t| t == kind)
            })
        };
        let needs_policy_check = |row: &ConversationSummary| {
            explicitly_external(row)
                || (configured && row.conversation_type == ConversationType::Group)
        };
        let system_message = |row: &ConversationSummary| {
            row.last_message_type
                == Some(flare_im_core_protocol::common::MessageType::System as i32)
        };
        let guarded = |row: &ConversationSummary| {
            needs_policy_check(row) && (!row.member_preview.is_empty() || system_message(row))
        };
        let mut channels: Vec<_> = rows
            .iter()
            .filter(|row| {
                guarded(row) && canonical_group_route(&row.conversation_id, &row.channel_id)
            })
            .map(|row| (row.channel_id.clone(), explicitly_external(row)))
            .collect();
        channels.sort_unstable();
        channels.dedup();
        let allowed = self
            .allowed_channels(ctx, &channels, RosterDisclosure::Full)
            .await;
        for row in rows.iter_mut() {
            if !guarded(row) {
                continue;
            }
            if !canonical_group_route(&row.conversation_id, &row.channel_id)
                || !allowed.contains(&row.channel_id)
            {
                row.member_preview.clear();
                if system_message(row) {
                    row.last_message_preview = None;
                    row.last_sender_id = None;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failed_policy_check_discloses_no_roster() {
        let error = flare_im_server_runtime::error::ErrorBuilder::new(
            flare_im_server_runtime::error::ErrorCode::ServiceUnavailable,
            "provider down",
        )
        .build_error();
        assert!(allowed_or_closed(Err(error), 2).is_empty());
    }
}
