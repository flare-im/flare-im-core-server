//! 入站：客户端 `Sync` → 同步请求（coding §1.1 M1/M3）。

use flare_im_core_protocol_grpc_types::common::sync::Payload;
use flare_im_core_protocol_grpc_types::common::{
    EventReplayPreset as WireReplayPreset, MultiDeviceCursor, Sync,
};
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, FlareError};
use prost::Message as _;

use crate::application::commands::sync::{
    ConversationUserSettingsPatch, EnsureConversationCommand, UpdateSyncCursorCommand,
    UserNotificationSettingsPatch,
};
use crate::application::queries::sync::{
    ConversationDetailQuery, ConversationListQuery, EventReplayPreset, EventReplayQuery,
    MultiConversationQuery, ParticipantsQuery, SingleConversationQuery, SnapshotQuery,
    SyncCursorQuery, SyncRequest,
};
use crate::domain::SyncCursor;

fn invalid(message: impl Into<String>) -> FlareError {
    ErrorBuilder::new(ErrorCode::InvalidParameter, message.into()).build_error()
}

impl From<MultiDeviceCursor> for SyncCursor {
    fn from(cursor: MultiDeviceCursor) -> Self {
        Self {
            device_id: cursor.device_id,
            conversation_id: cursor.conversation_id,
            last_conversation_seq: cursor.last_conversation_seq,
            last_sync_at: cursor.last_sync_at,
            last_read_seq: cursor.last_read_seq,
            last_message_seq: cursor.last_message_seq,
        }
    }
}

impl TryFrom<i32> for EventReplayPreset {
    type Error = FlareError;

    fn try_from(value: i32) -> Result<Self, FlareError> {
        match WireReplayPreset::try_from(value) {
            Ok(WireReplayPreset::Unspecified) => Ok(Self::Unspecified),
            Ok(WireReplayPreset::CriticalOnly) => Ok(Self::CriticalOnly),
            Ok(WireReplayPreset::IncludeAggregatable) => Ok(Self::IncludeAggregatable),
            Ok(WireReplayPreset::AllPersisted) => Ok(Self::AllPersisted),
            Err(_) => Err(invalid(format!("replay_preset: unknown value {value}"))),
        }
    }
}

impl TryFrom<Sync> for SyncRequest {
    type Error = FlareError;

    fn try_from(sync: Sync) -> Result<Self, FlareError> {
        let payload = sync
            .payload
            .ok_or_else(|| invalid("sync payload is required"))?;
        Ok(match payload {
            Payload::SingleConversation(r) => Self::SingleConversation(SingleConversationQuery {
                conversation_id: r.conversation_id,
                after_conversation_seq: r.after_conversation_seq,
                before_conversation_seq: r.before_conversation_seq,
                limit: r.limit,
                cursor: r.cursor,
            }),
            Payload::MultiConversation(r) => Self::MultiConversation(MultiConversationQuery {
                conversation_ids: r.conversation_ids,
                last_conversation_seq_per_conversation: r.last_conversation_seq_per_conversation,
                limit_per_conversation: r.limit_per_conversation,
            }),
            Payload::Conversations(r) => Self::Conversations(ConversationListQuery {
                cursor: r.cursor,
                limit: r.limit,
                include_deleted: r.include_deleted,
            }),
            Payload::ConversationDetail(r) => Self::ConversationDetail(ConversationDetailQuery {
                conversation_id: r.conversation_id,
            }),
            Payload::QueryEvents(r) => Self::QueryEvents(EventReplayQuery {
                conversation_id: r.conversation_id,
                after_conversation_seq: r.after_conversation_seq,
                before_conversation_seq: r.before_conversation_seq,
                limit: r.limit,
                event_types: r.event_types,
                include_deleted: r.include_deleted,
                replay_preset: EventReplayPreset::try_from(r.replay_preset)?,
            }),
            Payload::GetSyncCursor(r) => Self::GetSyncCursor(SyncCursorQuery {
                device_id: r.device_id,
                conversation_id: r.conversation_id,
                known_conversation_versions: r
                    .known_conversation_versions
                    .into_iter()
                    .map(|version| (version.conversation_id, version.version))
                    .collect(),
            }),
            Payload::UpdateSyncCursor(r) => Self::UpdateSyncCursor(UpdateSyncCursorCommand {
                cursor: r.cursor.map(SyncCursor::from),
            }),
            Payload::ConversationUserSettings(r) => {
                Self::ConversationUserSettings(ConversationUserSettingsPatch {
                    conversation_id: r.conversation_id,
                    is_pinned: r.is_pinned,
                    is_muted: r.is_muted,
                    is_archived: r.is_archived,
                    draft: r.draft,
                    base_settings_version: r.base_settings_version,
                    clear_history_through_seq: r.clear_history_through_seq,
                    notify_all: r.notify_all,
                })
            }
            Payload::EventStreamAck(_) => Self::EventStreamAck,
            Payload::SyncSnapshot(r) => Self::SyncSnapshot(SnapshotQuery {
                conversation_ids: r.conversation_ids,
                messages_per_conversation: r.messages_per_conversation,
                include_deleted: r.include_deleted,
                include_conversations: r.include_conversations,
                snapshot_cursor: r.snapshot_cursor,
                newest_first: r.newest_first,
                conversation_page_limit: r.conversation_page_limit,
            }),
            Payload::ConversationParticipants(r) => {
                Self::ConversationParticipants(ParticipantsQuery {
                    conversation_id: r.conversation_id,
                    cursor: r.cursor,
                    limit: r.limit,
                    include_removed: r.include_removed,
                    known_participant_version: r.known_participant_version,
                })
            }
            Payload::EnsureConversation(r) => Self::EnsureConversation(EnsureConversationCommand {
                conversation_id: r.conversation_id,
                conversation_type: r.conversation_type,
                business_type: r.business_type,
                channel_id: r.channel_id,
                member_ids: r.member_ids,
            }),
            // 编排层不解释通知设置：补丁原样编码，由会话服务适配器解码。
            Payload::UserNotificationSettings(r) => {
                Self::UserNotificationSettings(UserNotificationSettingsPatch {
                    base_settings_version: r.base_settings_version,
                    encoded: r.encode_to_vec(),
                })
            }
            Payload::GetUserNotificationSettings(_) => Self::GetUserNotificationSettings,
            Payload::ConversationsIncremental(_)
            | Payload::ConversationsAll(_)
            | Payload::ConversationMaxSeq(_) => {
                return Err(invalid("sync payload is not supported by orchestrator"));
            }
        })
    }
}
