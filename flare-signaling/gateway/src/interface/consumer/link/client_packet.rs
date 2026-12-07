//! 上行 `DataPacket` → 领域 [`ClientPacket`]：网关要看的字段拆出来，其余保持已编码的原样。

use flare_im_core_protocol_grpc_types::common::DataPacket;
use flare_im_core_protocol_grpc_types::common::data_packet::Payload as DataPayload;
use flare_im_core_protocol_grpc_types::common::realtime_control_packet::Payload as RealtimePayload;
use flare_im_core_protocol_grpc_types::common::sync::Payload as SyncPayload;
use flare_im_transport::ErrorCode;
use flare_im_transport::error::TransportError;
use prost::Message;

use crate::domain::aggregate::{
    ClientPacket, RealtimeControl, RealtimeKind, SyncKind, SyncRequest,
};

impl TryFrom<DataPacket> for ClientPacket {
    type Error = TransportError;

    fn try_from(packet: DataPacket) -> Result<Self, Self::Error> {
        let raw = match &packet.payload {
            Some(DataPayload::RealtimeControl(_)) => packet.encode_to_vec(),
            _ => Vec::new(),
        };
        match packet.payload {
            Some(DataPayload::SyncRequest(sync)) => Ok(Self::Sync(SyncRequest {
                kind: sync_kind(sync.payload.as_ref()),
                body: sync.encode_to_vec(),
            })),
            Some(DataPayload::UserCustom(data)) => Ok(Self::UserCustom(data.encode_to_vec())),
            Some(DataPayload::Capability(_)) => Ok(Self::Capability),
            Some(DataPayload::RealtimeControl(rc)) => Ok(Self::RealtimeControl(RealtimeControl {
                conversation_id: rc.conversation_id,
                kind: match rc.payload {
                    Some(RealtimePayload::Typing(typing)) => RealtimeKind::Typing {
                        conversation_id: typing.conversation_id,
                        user_id: typing.user_id,
                        typing: typing.typing,
                    },
                    Some(RealtimePayload::TypingAggregate(_)) => RealtimeKind::TypingAggregate,
                    _ => RealtimeKind::Opaque,
                },
                raw,
            })),
            Some(DataPayload::SyncResponse(_)) => {
                Err(format_error("uplink DataPacket must not use sync_response"))
            }
            // App notices only travel downlink, from Core's notice channel.
            Some(DataPayload::AppNotice(_)) => {
                Err(format_error("uplink DataPacket must not use app_notice"))
            }
            None => Err(format_error("DataPacket.payload is required")),
        }
    }
}

fn format_error(reason: &'static str) -> TransportError {
    TransportError::localized(ErrorCode::MessageFormatError, reason)
}

fn sync_kind(payload: Option<&SyncPayload>) -> SyncKind {
    match payload {
        Some(SyncPayload::SingleConversation(_)) => SyncKind::SingleConversation,
        Some(SyncPayload::MultiConversation(_)) => SyncKind::MultiConversation,
        Some(SyncPayload::ConversationsIncremental(_)) => SyncKind::ConversationsIncremental,
        Some(SyncPayload::ConversationsAll(_)) => SyncKind::ConversationsAll,
        Some(SyncPayload::ConversationDetail(_)) => SyncKind::ConversationDetail,
        Some(SyncPayload::QueryEvents(_)) => SyncKind::QueryEvents,
        Some(SyncPayload::GetSyncCursor(_)) => SyncKind::GetSyncCursor,
        Some(SyncPayload::UpdateSyncCursor(_)) => SyncKind::UpdateSyncCursor,
        Some(SyncPayload::EventStreamAck(_)) => SyncKind::EventStreamAck,
        Some(SyncPayload::SyncSnapshot(_)) => SyncKind::SyncSnapshot,
        Some(SyncPayload::ConversationMaxSeq(_)) => SyncKind::ConversationMaxSeq,
        Some(SyncPayload::Conversations(_)) => SyncKind::Conversations,
        Some(SyncPayload::ConversationParticipants(_)) => SyncKind::ConversationParticipants,
        Some(SyncPayload::ConversationUserSettings(req)) => SyncKind::ConversationUserSettings {
            conversation_id: req.conversation_id.clone(),
            changes_notify_all: req.notify_all.is_some(),
        },
        Some(SyncPayload::EnsureConversation(_)) => SyncKind::EnsureConversation,
        Some(SyncPayload::UserNotificationSettings(_)) => SyncKind::UserNotificationSettings,
        Some(SyncPayload::GetUserNotificationSettings(_)) => SyncKind::GetUserNotificationSettings,
        None => SyncKind::Unspecified,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flare_im_core_protocol_grpc_types::common::{
        ConversationUserSettingsSync, RealtimeControlPacket, Sync,
    };

    fn sync_packet(payload: SyncPayload) -> DataPacket {
        DataPacket {
            payload: Some(DataPayload::SyncRequest(Sync {
                device_id: String::new(),
                payload: Some(payload),
            })),
        }
    }

    #[test]
    fn only_a_notify_all_write_marks_the_conversation_settings_kind() {
        for (notify_all, expected) in [(Some(true), true), (None, false)] {
            let packet = sync_packet(SyncPayload::ConversationUserSettings(
                ConversationUserSettingsSync {
                    conversation_id: "2G1".to_string(),
                    notify_all,
                    is_pinned: Some(true),
                    ..Default::default()
                },
            ));
            let Ok(ClientPacket::Sync(sync)) = ClientPacket::try_from(packet.clone()) else {
                panic!("expected a sync request");
            };
            assert_eq!(
                sync.kind,
                SyncKind::ConversationUserSettings {
                    conversation_id: "2G1".to_string(),
                    changes_notify_all: expected,
                }
            );
            let DataPayload::SyncRequest(original) = packet.payload.unwrap() else {
                unreachable!()
            };
            assert_eq!(
                sync.body,
                original.encode_to_vec(),
                "body is forwarded as is"
            );
        }
    }

    #[test]
    fn realtime_control_keeps_the_whole_packet_for_opaque_relay() {
        let packet = DataPacket {
            payload: Some(DataPayload::RealtimeControl(RealtimeControlPacket {
                control_type: "presence".to_string(),
                conversation_id: Some("conv-1".to_string()),
                ..Default::default()
            })),
        };
        let Ok(ClientPacket::RealtimeControl(rc)) = ClientPacket::try_from(packet.clone()) else {
            panic!("expected realtime control");
        };
        assert_eq!(rc.kind, RealtimeKind::Opaque);
        assert_eq!(rc.conversation_id(), "conv-1");
        assert_eq!(rc.raw, packet.encode_to_vec());
    }

    #[test]
    fn downlink_only_and_empty_packets_are_rejected() {
        for packet in [
            DataPacket {
                payload: Some(DataPayload::SyncResponse(Default::default())),
            },
            DataPacket { payload: None },
        ] {
            assert!(ClientPacket::try_from(packet).is_err());
        }
    }
}
