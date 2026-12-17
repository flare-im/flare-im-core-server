//! 会话服务 wire 记录 → 同步编排的会话视图（出站调用的回包在这里转换，coding §1.1 M1）。

use flare_im_core_protocol::common::{
    ConversationParticipant, ConversationSummary, ConversationUserSettings as WireUserSettings,
};

use crate::domain::{BootstrapConversation, ConversationUserSettings, Participant};

impl From<ConversationParticipant> for Participant {
    fn from(p: ConversationParticipant) -> Self {
        Self {
            user_id: p.user_id,
            roles: p.roles,
            muted: p.muted,
            pinned: p.pinned,
            attributes: p.attributes,
            joined_at: p.joined_at,
            visible_from_seq: p.visible_from_seq,
            mention_only: p.mention_only,
            archived: p.archived,
        }
    }
}

impl From<ConversationSummary> for BootstrapConversation {
    fn from(s: ConversationSummary) -> Self {
        Self {
            conversation_id: s.conversation_id,
            conversation_type: s.conversation_type,
            channel_id: s.channel_id,
            unread_count: s.unread_count,
            max_conversation_seq: s.max_conversation_seq,
            last_read_seq: s.last_read_seq,
            is_muted: s.is_muted,
            is_mention_only: s.is_mention_only,
            notify_all: s.notify_all,
            is_pinned: s.is_pinned,
            is_archived: s.is_archived,
            user_settings_version: s.user_settings_version,
            draft: s.draft,
            visible_after_conversation_seq: s.visible_after_conversation_seq,
            updated_at: s.updated_at,
            participant_version: s.participant_version,
            member_preview: s
                .member_preview
                .into_iter()
                .map(Participant::from)
                .collect(),
            attributes: s.attributes,
        }
    }
}

impl From<WireUserSettings> for ConversationUserSettings {
    fn from(s: WireUserSettings) -> Self {
        Self {
            is_pinned: s.is_pinned,
            is_muted: s.is_muted,
            is_archived: s.is_archived,
            mute_until: s.mute_until,
            draft: s.draft,
            settings_version: s.settings_version,
            is_mention_only: s.is_mention_only,
            history_cleared_through_seq: s.history_cleared_through_seq,
            notify_all: s.notify_all,
        }
    }
}
