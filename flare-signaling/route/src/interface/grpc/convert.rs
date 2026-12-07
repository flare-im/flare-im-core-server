//! 上行 gRPC 包转成路由透传的领域载荷（M1、M3）。

use flare_im_core_protocol_grpc_types::common::ack::Payload as AckPayload;
use flare_im_core_protocol_grpc_types::common::{Ack, CustomData};
use prost::Message;

use crate::domain::aggregate::{ClientAck, ClientAckKind, CustomDataUplink};

impl From<Ack> for ClientAck {
    fn from(ack: Ack) -> Self {
        let kind = ack.payload.as_ref().map(|payload| match payload {
            AckPayload::Send(_) => ClientAckKind::Send,
            AckPayload::Event(_) => ClientAckKind::Event,
            AckPayload::Push(_) => ClientAckKind::Push,
            AckPayload::Conversation(_) => ClientAckKind::Conversation,
            AckPayload::Read(_) => ClientAckKind::Read,
            AckPayload::Batch(_) => ClientAckKind::Batch,
        });
        Self {
            kind,
            encoded: ack.encode_to_vec(),
        }
    }
}

impl From<CustomData> for CustomDataUplink {
    fn from(data: CustomData) -> Self {
        Self {
            encoded: data.encode_to_vec(),
            kind: data.r#type,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flare_im_core_protocol_grpc_types::common::{ReadAck, SendAck};

    #[test]
    fn the_ack_kind_follows_its_payload_and_the_body_round_trips() {
        let read = Ack {
            payload: Some(AckPayload::Read(ReadAck::default())),
            ..Default::default()
        };
        let uplink = ClientAck::from(read.clone());
        assert_eq!(uplink.kind, Some(ClientAckKind::Read));
        assert_eq!(Ack::decode(uplink.encoded.as_slice()).unwrap(), read);

        let send = Ack {
            payload: Some(AckPayload::Send(SendAck::default())),
            ..Default::default()
        };
        assert_eq!(ClientAck::from(send).kind, Some(ClientAckKind::Send));
        assert_eq!(ClientAck::from(Ack::default()).kind, None);
    }
}
