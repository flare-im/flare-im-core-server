//! 把一条轻量信令广播给**其余**网关节点（服务发现里除自己以外的实例）。
//!
//! 走的是 `AccessGatewayService.RelayRealtimeControl`，与消息的统一读扩散同一套连接池与服务发现，
//! 但载荷刻意不同：那条路运的是有 seq、会推进水位的 messages/events，这条路运的是不落库、
//! 不占 seq 的瞬时帧。

use std::sync::Arc;

use async_trait::async_trait;
use flare_im_core_contracts::Ctx;
use flare_im_core_protocol_grpc::access_gateway::RelayRealtimeControlRequest;
use flare_im_core_protocol_grpc_types::common::data_packet::Payload as DataPayload;
use flare_im_core_protocol_grpc_types::common::realtime_control_packet::Payload as RealtimePayload;
use flare_im_core_protocol_grpc_types::common::{
    CustomData, DataPacket, RealtimeControlPacket, TypingAggregatePacket, UserSettingsChanged,
};
use flare_im_core_service_kit::gateway::GatewayRouter;
use flare_im_server_runtime::{SignedActorType, SignedContextIdentity, SignedContextSigner};
use prost::Message;

use crate::domain::aggregate::{
    AuthenticatedConnectionOrigin, RealtimeFrame, SettingsScope, TypingAggregate,
};
use crate::domain::ports::IRealtimeBroadcastPort;

/// 用户设置变更信号的 `CustomData.type`（见 sync.proto 的 `UserSettingsChanged`）。
const USER_SETTINGS_CHANGED_TYPE: &str = "flare.user_settings_changed";

/// 网关生成的帧 → 下行 `DataPacket.realtime_control` 的编码。
fn encode_realtime_frame(frame: &RealtimeFrame) -> Vec<u8> {
    let rc = match frame {
        RealtimeFrame::TypingAggregate(aggregate) => typing_aggregate_packet(aggregate),
        // 收件箱上的信号帧：`custom.type` 为 [`USER_SETTINGS_CHANGED_TYPE`]，
        // `custom.payload` 是 `UserSettingsChanged` 的编码（用户级设置的会话 ID 为空）。
        RealtimeFrame::SettingsChanged { inbox, signal } => {
            let changed = UserSettingsChanged {
                conversation_id: match &signal.scope {
                    SettingsScope::User => String::new(),
                    SettingsScope::Conversation(id) => id.clone(),
                },
                settings_version: signal.settings_version,
                notify_all: signal.notify_all,
            };
            RealtimeControlPacket {
                control_type: "custom".to_string(),
                conversation_id: Some(inbox.clone()),
                correlation_id: None,
                attributes: Default::default(),
                payload: Some(RealtimePayload::Custom(CustomData {
                    r#type: USER_SETTINGS_CHANGED_TYPE.to_string(),
                    payload: changed.encode_to_vec(),
                    attributes: Default::default(),
                })),
            }
        }
    };
    DataPacket {
        payload: Some(DataPayload::RealtimeControl(rc)),
    }
    .encode_to_vec()
}

fn typing_aggregate_packet(aggregate: &TypingAggregate) -> RealtimeControlPacket {
    RealtimeControlPacket {
        control_type: "typing_aggregate".to_string(),
        conversation_id: Some(aggregate.conversation_id.clone()),
        correlation_id: None,
        attributes: Default::default(),
        payload: Some(RealtimePayload::TypingAggregate(TypingAggregatePacket {
            conversation_id: aggregate.conversation_id.clone(),
            typing_user_ids: aggregate.typing_user_ids.clone(),
            typing_count: aggregate.typing_count,
            occurred_at: Some(aggregate.occurred_at_ms),
        })),
    }
}

/// 不广播：单节点部署，或还没接上服务发现时的行为——本地直转已经覆盖了全部在线订阅者。
pub struct NoRealtimeBroadcast;

#[async_trait]
impl IRealtimeBroadcastPort for NoRealtimeBroadcast {
    fn encode_frame(&self, frame: &RealtimeFrame) -> Vec<u8> {
        encode_realtime_frame(frame)
    }

    async fn broadcast(&self, _tx: &Ctx, _conversation_id: &str, _packet: Vec<u8>) {}
}

pub struct GatewayRealtimeBroadcast {
    router: Arc<GatewayRouter>,
    /// 本节点的实例 id：发起节点已经转给过自己的连接，广播时要跳过自己。
    local_gateway_id: String,
    signer: SignedContextSigner,
}

impl GatewayRealtimeBroadcast {
    pub fn new(
        router: Arc<GatewayRouter>,
        local_gateway_id: String,
        signer: SignedContextSigner,
    ) -> Self {
        Self {
            router,
            local_gateway_id,
            signer,
        }
    }
}

#[async_trait]
impl IRealtimeBroadcastPort for GatewayRealtimeBroadcast {
    fn encode_frame(&self, frame: &RealtimeFrame) -> Vec<u8> {
        encode_realtime_frame(frame)
    }

    async fn broadcast(&self, tx: &Ctx, conversation_id: &str, packet: Vec<u8>) {
        if conversation_id.is_empty() || packet.is_empty() {
            return;
        }
        let Some(origin) = tx.get_data::<AuthenticatedConnectionOrigin>() else {
            tracing::warn!("realtime broadcast denied: authenticated connection origin missing");
            return;
        };
        if tx.app_id() != Some(origin.app_id()) || tx.user_id() != Some(origin.user_id()) {
            tracing::warn!("realtime broadcast denied: connection identity mismatch");
            return;
        }
        let identity = SignedContextIdentity::new(
            SignedActorType::User,
            origin.user_id(),
            origin.app_id(),
            crate::domain::ports::relay_body_request_id(conversation_id, &packet),
        )
        .with_credential_id("signaling-gateway");
        let Ok(token) = self.signer.sign(&identity) else {
            tracing::warn!("realtime broadcast denied: cannot sign connection identity");
            return;
        };
        self.router
            .broadcast_relay_realtime_control(
                RelayRealtimeControlRequest {
                    conversation_id: conversation_id.to_string(),
                    packet,
                },
                Some(&self.local_gateway_id),
                &token,
            )
            .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::aggregate::SettingsChanged;

    fn decode_rc(bytes: &[u8]) -> RealtimeControlPacket {
        let packet = DataPacket::decode(bytes).expect("decode DataPacket");
        let Some(DataPayload::RealtimeControl(rc)) = packet.payload else {
            panic!("expected realtime_control");
        };
        rc
    }

    #[test]
    fn typing_aggregate_encodes_as_a_typing_aggregate_packet() {
        let rc = decode_rc(&encode_realtime_frame(&RealtimeFrame::TypingAggregate(
            TypingAggregate {
                conversation_id: "conv-1".to_string(),
                typing_user_ids: vec!["u1".to_string()],
                typing_count: 1,
                occurred_at_ms: 42,
            },
        )));
        assert_eq!(rc.control_type, "typing_aggregate");
        assert_eq!(rc.conversation_id.as_deref(), Some("conv-1"));
        let Some(RealtimePayload::TypingAggregate(agg)) = rc.payload else {
            panic!("expected typing_aggregate payload");
        };
        assert_eq!(agg.typing_user_ids, ["u1"]);
        assert_eq!(agg.typing_count, 1);
        assert_eq!(agg.occurred_at, Some(42));
    }

    #[test]
    fn settings_signal_encodes_on_the_inbox_with_an_empty_user_scope() {
        for (scope, conversation_id) in [
            (SettingsScope::User, ""),
            (SettingsScope::Conversation("2G1".to_string()), "2G1"),
        ] {
            let rc = decode_rc(&encode_realtime_frame(&RealtimeFrame::SettingsChanged {
                inbox: "inbox:alice".to_string(),
                signal: SettingsChanged {
                    scope,
                    settings_version: 6,
                    notify_all: true,
                },
            }));
            assert_eq!(rc.control_type, "custom");
            assert_eq!(rc.conversation_id.as_deref(), Some("inbox:alice"));
            let Some(RealtimePayload::Custom(custom)) = rc.payload else {
                panic!("expected a custom payload");
            };
            assert_eq!(custom.r#type, USER_SETTINGS_CHANGED_TYPE);
            let signal =
                UserSettingsChanged::decode(custom.payload.as_slice()).expect("decode signal");
            assert_eq!(signal.conversation_id, conversation_id);
            assert_eq!(signal.settings_version, 6);
            assert!(signal.notify_all);
        }
    }
}
