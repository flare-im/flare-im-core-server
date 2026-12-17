//! 出站：同步结果 → 客户端 `SyncRes`（coding §1.1 M1/M3）。
//!
//! 会话详情与用户通知设置是会话服务的不透明载荷，在这里解码回客户端记录；
//! 解码失败说明下游回包坏了，报内部错误。

use flare_im_core_protocol::common::sync_res::Payload;
use flare_im_core_protocol::common::sync_slice_item::Payload as SlicePayload;
use flare_im_core_protocol::common::{
    ConversationDetail, ConversationDetailSyncRes, ConversationParticipant,
    ConversationParticipantsSyncRes, ConversationSummary, ConversationSyncSlice,
    ConversationUserSettings as WireUserSettings, ConversationUserSettingsSyncRes,
    ConversationVersion, ConversationsSyncRes, EnsureConversationSyncRes, EventEnvelope,
    EventEnvelopeDeliveryMode, EventStreamAckSyncRes, GetSyncCursorSyncRes,
    GetUserNotificationSettingsSyncRes, MessagePreview as WirePreview, MultiConversationSyncRes,
    MultiDeviceCursor, QueryEventsSyncRes, SingleConversationSyncRes,
    SnapshotConversationRow as WireSnapshotRow, SyncRecoveryHint, SyncRes, SyncSessionHints,
    SyncSkipItem, SyncSliceItem, SyncSnapshotSyncRes, SyncStaleContext, SyncTombstoneItem,
    UpdateSyncCursorSyncRes, UserNotificationSettings, UserNotificationSettingsSyncRes,
};
use flare_im_server_runtime::error::FlareError;

use crate::application::queries::sync::{
    ConversationMessagesPage, ConversationSummaryView, EventReplayResult, MessagePreview,
    RecoveryHint, SnapshotConversationRow, StaleContext, SyncHints, SyncItem, SyncItemPayload,
    SyncReply,
};
use crate::domain::ports::ConversationVersionChange;
use crate::domain::{ConversationUserSettings, Participant, SyncCursor};

impl From<SyncCursor> for MultiDeviceCursor {
    fn from(cursor: SyncCursor) -> Self {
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

impl From<SyncItem> for SyncSliceItem {
    fn from(item: SyncItem) -> Self {
        let payload = match item.payload {
            SyncItemPayload::Message(message) => SlicePayload::Message(message),
            SyncItemPayload::Skip { reason } => SlicePayload::Skip(SyncSkipItem { reason }),
            SyncItemPayload::Tombstone {
                tombstone_id,
                reason,
            } => SlicePayload::Tombstone(SyncTombstoneItem {
                tombstone_id,
                reason,
            }),
        };
        Self {
            conversation_seq: item.conversation_seq,
            created_at: item.created_at,
            payload: Some(payload),
        }
    }
}

impl From<ConversationMessagesPage> for ConversationSyncSlice {
    fn from(page: ConversationMessagesPage) -> Self {
        Self {
            conversation_id: page.conversation_id,
            items: page.items.into_iter().map(SyncSliceItem::from).collect(),
            max_conversation_seq: page.max_conversation_seq,
            next_cursor: page.next_cursor,
            has_more: page.has_more,
        }
    }
}

impl From<Participant> for ConversationParticipant {
    fn from(p: Participant) -> Self {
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

impl From<MessagePreview> for WirePreview {
    fn from(p: MessagePreview) -> Self {
        Self {
            message_id: p.message_id,
            sender_id: p.sender_id,
            r#type: p.message_type,
            text: p.text,
            created_at: p.created_at,
        }
    }
}

impl From<ConversationSummaryView> for ConversationSummary {
    fn from(s: ConversationSummaryView) -> Self {
        Self {
            conversation_id: s.conversation_id,
            conversation_type: s.conversation_type,
            display_name: s.display_name,
            avatar_url: s.avatar_url,
            last_message: s.last_message.map(WirePreview::from),
            unread_count: s.unread_count,
            max_conversation_seq: s.max_conversation_seq,
            last_read_seq: s.last_read_seq,
            is_muted: s.is_muted,
            is_pinned: s.is_pinned,
            mute_until: None,
            updated_at: s.updated_at,
            created_at: 0,
            labels: Vec::new(),
            member_count: s.member_count,
            channel_id: s.channel_id,
            participant_version: s.participant_version,
            member_preview: s
                .member_preview
                .into_iter()
                .map(ConversationParticipant::from)
                .collect(),
            is_archived: s.is_archived,
            user_settings_version: s.user_settings_version,
            draft: s.draft,
            visible_after_conversation_seq: s.visible_after_conversation_seq,
            is_mention_only: s.is_mention_only,
            notify_all: s.notify_all,
            attributes: s.attributes,
        }
    }
}

impl From<SnapshotConversationRow> for WireSnapshotRow {
    fn from(row: SnapshotConversationRow) -> Self {
        Self {
            conversation_id: row.conversation_id,
            messages: row.messages,
            last_conversation_seq: row.last_conversation_seq,
            last_message_at: row.last_message_at,
            unread_count: row.unread_count,
            last_read_seq: row.last_read_seq,
            summary: row.summary.map(ConversationSummary::from),
        }
    }
}

fn recovery_hint(hint: RecoveryHint) -> i32 {
    match hint {
        RecoveryHint::None => SyncRecoveryHint::None,
        RecoveryHint::RefetchSnapshot => SyncRecoveryHint::RefetchSnapshot,
        RecoveryHint::ReplayEvents => SyncRecoveryHint::ReplayEvents,
        RecoveryHint::ResyncConversation => SyncRecoveryHint::ResyncConversation,
    }
    .into()
}

impl From<ConversationVersionChange> for ConversationVersion {
    fn from(change: ConversationVersionChange) -> Self {
        Self {
            conversation_id: change.conversation_id,
            version: change.version,
            max_conversation_seq: change.max_conversation_seq,
            updated_at: change.updated_at_ms,
        }
    }
}

impl From<SyncHints> for SyncSessionHints {
    fn from(hints: SyncHints) -> Self {
        Self {
            recovery_hint: recovery_hint(hints.recovery_hint),
            localization_key: hints.localization_key,
            localization_params: hints.localization_params,
            server_replay_max_conversation_seq: hints.server_replay_max_conversation_seq,
            conversation_versions: hints
                .conversation_versions
                .into_iter()
                .map(ConversationVersion::from)
                .collect(),
            ..Default::default()
        }
    }
}

impl From<StaleContext> for SyncStaleContext {
    fn from(stale: StaleContext) -> Self {
        Self {
            conversation_id: stale.conversation_id,
            client_reported_conversation_seq: stale.client_reported_conversation_seq,
            server_earliest_available_conversation_seq: stale
                .server_earliest_available_conversation_seq,
            recommended_action: recovery_hint(stale.recommended_action),
        }
    }
}

impl From<ConversationUserSettings> for WireUserSettings {
    fn from(s: ConversationUserSettings) -> Self {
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

fn decode_opaque<T: prost::Message + Default>(
    encoded: Option<Vec<u8>>,
    what: &str,
) -> Result<Option<T>, FlareError> {
    encoded
        .map(|bytes| {
            T::decode(bytes.as_slice())
                .map_err(|error| FlareError::system(format!("malformed {what} payload: {error}")))
        })
        .transpose()
}

impl From<EventReplayResult> for QueryEventsSyncRes {
    fn from(result: EventReplayResult) -> Self {
        Self {
            envelope: Some(EventEnvelope {
                events: result.envelope.events,
                max_conversation_seq: result.envelope.max_conversation_seq,
                has_more: result.envelope.has_more,
                next_cursor: result.envelope.next_cursor,
                window_id: String::new(),
                delivery_mode: EventEnvelopeDeliveryMode::Inline.into(),
                conversation_id: result.envelope.conversation_id,
                min_conversation_seq: result.envelope.min_conversation_seq,
                inline_events_truncated: false,
                attributes: Default::default(),
            }),
            hints: result.hints.map(SyncSessionHints::from),
            stale: result.stale.map(SyncStaleContext::from),
        }
    }
}

impl TryFrom<SyncReply> for SyncRes {
    type Error = FlareError;

    fn try_from(reply: SyncReply) -> Result<Self, FlareError> {
        let payload = match reply {
            SyncReply::SingleConversation(page) => {
                Payload::SingleConversation(SingleConversationSyncRes {
                    conversation_id: page.conversation_id,
                    items: page.items.into_iter().map(SyncSliceItem::from).collect(),
                    max_conversation_seq: page.max_conversation_seq,
                    next_cursor: page.next_cursor,
                    has_more: page.has_more,
                    hints: None,
                    stale: None,
                })
            }
            SyncReply::MultiConversation(page) => {
                Payload::MultiConversation(MultiConversationSyncRes {
                    slices: page
                        .slices
                        .into_iter()
                        .map(ConversationSyncSlice::from)
                        .collect(),
                    max_conversation_seq_per_conversation: page
                        .max_conversation_seq_per_conversation,
                    has_more: page.has_more,
                    hints: None,
                })
            }
            SyncReply::Conversations(page) => Payload::Conversations(ConversationsSyncRes {
                conversations: page
                    .conversations
                    .into_iter()
                    .map(ConversationSummary::from)
                    .collect(),
                next_cursor: page.next_cursor,
                has_more: page.has_more,
                hints: None,
            }),
            SyncReply::ConversationDetail(detail) => {
                Payload::ConversationDetail(ConversationDetailSyncRes {
                    detail: decode_opaque::<ConversationDetail>(detail, "conversation detail")?,
                    ..Default::default()
                })
            }
            SyncReply::QueryEvents(result) => Payload::QueryEvents(result.into()),
            SyncReply::GetSyncCursor(result) => Payload::GetSyncCursor(GetSyncCursorSyncRes {
                cursor: result.cursor.map(MultiDeviceCursor::from),
                hints: result.hints.map(SyncSessionHints::from),
            }),
            SyncReply::UpdateSyncCursor(result) => {
                Payload::UpdateSyncCursor(UpdateSyncCursorSyncRes {
                    cursor: result.cursor.map(MultiDeviceCursor::from),
                    hints: result.hints.map(SyncSessionHints::from),
                })
            }
            SyncReply::ConversationUserSettings(settings) => {
                Payload::ConversationUserSettings(ConversationUserSettingsSyncRes {
                    settings: settings.map(WireUserSettings::from),
                })
            }
            SyncReply::EventStreamAck => Payload::EventStreamAckRes(EventStreamAckSyncRes {}),
            SyncReply::SyncSnapshot(snapshot) => Payload::SyncSnapshotRes(SyncSnapshotSyncRes {
                conversations: snapshot
                    .conversations
                    .into_iter()
                    .map(WireSnapshotRow::from)
                    .collect(),
                snapshot_version: snapshot.snapshot_version,
                snapshot_at: snapshot.snapshot_at,
                next_cursor: snapshot.next_cursor,
                has_more: snapshot.has_more,
            }),
            SyncReply::ConversationParticipants(page) => {
                Payload::ConversationParticipants(ConversationParticipantsSyncRes {
                    conversation_id: page.conversation_id,
                    participants: page
                        .participants
                        .into_iter()
                        .map(ConversationParticipant::from)
                        .collect(),
                    next_cursor: page.next_cursor,
                    has_more: page.has_more,
                    participant_version: page.participant_version,
                    member_count: page.member_count,
                })
            }
            SyncReply::EnsureConversation(result) => {
                Payload::EnsureConversation(EnsureConversationSyncRes {
                    conversation_id: result.conversation_id,
                    ok: result.ok,
                    error: result.error,
                    member_count: result.member_count,
                })
            }
            SyncReply::UserNotificationSettings(settings) => {
                Payload::UserNotificationSettings(UserNotificationSettingsSyncRes {
                    settings: decode_opaque::<UserNotificationSettings>(
                        settings,
                        "user notification settings",
                    )?,
                })
            }
            SyncReply::GetUserNotificationSettings(settings) => {
                Payload::GetUserNotificationSettings(GetUserNotificationSettingsSyncRes {
                    settings: decode_opaque::<UserNotificationSettings>(
                        settings,
                        "user notification settings",
                    )?,
                })
            }
        };
        Ok(Self {
            payload: Some(payload),
        })
    }
}
