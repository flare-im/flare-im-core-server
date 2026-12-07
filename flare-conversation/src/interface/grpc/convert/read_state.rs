//! 成员自身状态的 wire 转换：同步游标、已读、会话级个人设置、在线状态。

use flare_im_core_protocol_grpc::conversation::{
    MarkConversationAsReadRequest, UpdateConversationUserSettingsRequest, UpdateCursorRequest,
    UpdatePresenceRequest,
};
use flare_im_core_protocol_grpc_types::common::DeviceState as ProtoDeviceState;

use super::conversation::non_empty;
use crate::application::commands::{
    MarkConversationAsReadCommand, UpdateConversationUserSettingsCommand, UpdateCursorCommand,
    UpdatePresenceCommand,
};
use crate::domain::{ConflictResolutionPolicy, ConversationUserSettings, DeviceState};

impl From<UpdateCursorRequest> for UpdateCursorCommand {
    fn from(req: UpdateCursorRequest) -> Self {
        Self {
            conversation_id: req.conversation_id,
            sync_seq: req.sync_seq,
        }
    }
}

impl From<MarkConversationAsReadRequest> for MarkConversationAsReadCommand {
    fn from(req: MarkConversationAsReadRequest) -> Self {
        Self {
            conversation_id: req.conversation_id,
            read_seq: req.read_seq,
        }
    }
}

impl From<UpdateConversationUserSettingsRequest> for UpdateConversationUserSettingsCommand {
    fn from(req: UpdateConversationUserSettingsRequest) -> Self {
        Self {
            conversation_id: req.conversation_id,
            is_mention_only: req.is_mention_only,
            is_pinned: req.is_pinned,
            is_muted: req.is_muted,
            is_archived: req.is_archived,
            draft: req.draft,
            base_settings_version: req.base_settings_version,
            clear_history_through_seq: req.clear_history_through_seq,
            notify_all: req.notify_all,
        }
    }
}

impl From<ConversationUserSettings>
    for flare_im_core_protocol_grpc_types::common::ConversationUserSettings
{
    fn from(settings: ConversationUserSettings) -> Self {
        Self {
            is_pinned: settings.is_pinned,
            is_muted: settings.is_muted,
            is_archived: settings.is_archived,
            mute_until: None,
            draft: settings.draft.unwrap_or_default(),
            settings_version: settings.settings_version,
            is_mention_only: settings.is_mention_only,
            history_cleared_through_seq: Some(settings.history_cleared_through_seq),
            notify_all: settings.notify_all,
        }
    }
}

impl From<UpdatePresenceRequest> for UpdatePresenceCommand {
    /// 未知的状态码当作未指定；未指定的冲突策略即「不给」。
    fn from(req: UpdatePresenceRequest) -> Self {
        let state = match ProtoDeviceState::try_from(req.state).ok() {
            Some(ProtoDeviceState::Unspecified) | None => DeviceState::Unspecified,
            Some(ProtoDeviceState::Online) => DeviceState::Online,
            Some(ProtoDeviceState::Offline) => DeviceState::Offline,
            Some(ProtoDeviceState::Conflict) => DeviceState::Conflict,
        };
        let resolution = ConflictResolutionPolicy::from_code(req.resolution);
        Self {
            device_id: req.device_id,
            device_platform: non_empty(req.device_platform),
            state,
            conflict_resolution: (resolution != ConflictResolutionPolicy::Unspecified)
                .then_some(resolution),
            notify_conflict: req.notify_conflict,
            conflict_reason: non_empty(req.conflict_reason),
        }
    }
}
