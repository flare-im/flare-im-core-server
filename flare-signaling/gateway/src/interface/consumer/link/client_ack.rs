//! 上行 `Ack` → 领域 [`ClientAck`]：送达确认拆出来在网关消化，其余部分编码好原样上报路由。
//!
//! 上行只允许 `push` / `conversation` / `read` / `batch`（见 `common/ack.proto`）；`send` / `event`
//! 是下行回执语义，不得经本路径上行。

use flare_im_core_protocol_grpc_types::common::ack::Payload as AckPayload;
use flare_im_core_protocol_grpc_types::common::{Ack, ConversationAck};
use flare_im_transport::error::TransportError;
use prost::Message;

use crate::domain::aggregate::{ClientAck, DeliveryAck};

impl TryFrom<Ack> for ClientAck {
    type Error = TransportError;

    fn try_from(ack: Ack) -> Result<Self, Self::Error> {
        let Some(payload) = ack.payload else {
            return Ok(Self::default());
        };
        match payload {
            AckPayload::Conversation(conversation_ack) => Ok(Self {
                delivered: vec![delivery_ack(conversation_ack)],
                upstream: None,
            }),
            AckPayload::Batch(mut batch) => {
                let delivered = std::mem::take(&mut batch.conversation_acks)
                    .into_iter()
                    .map(delivery_ack)
                    .collect();
                let rest_is_empty = batch.push_acks.is_empty()
                    && batch.send_acks.is_empty()
                    && batch.event_acks.is_empty()
                    && batch.read_acks.is_empty();
                Ok(Self {
                    delivered,
                    upstream: (!rest_is_empty)
                        .then(|| upstream(None, None, AckPayload::Batch(batch))),
                })
            }
            AckPayload::Push(push_ack) => Ok(Self {
                delivered: Vec::new(),
                upstream: Some(upstream(
                    push_ack.ack_id.clone(),
                    push_ack.ack_at,
                    AckPayload::Push(push_ack),
                )),
            }),
            AckPayload::Read(read_ack) => Ok(Self {
                delivered: Vec::new(),
                upstream: Some(upstream(
                    read_ack.ack_id.clone(),
                    None,
                    AckPayload::Read(read_ack),
                )),
            }),
            AckPayload::Send(_) => Err(TransportError::system(
                "uplink Ack.payload.send is invalid: SendAck is for downlink send receipt only",
            )),
            AckPayload::Event(_) => Err(TransportError::system(
                "uplink Ack.payload.event is invalid: use EVENT channel for events",
            )),
        }
    }
}

fn delivery_ack(ack: ConversationAck) -> DeliveryAck {
    DeliveryAck {
        conversation_id: ack.conversation_id,
        last_delivered_seq: ack.last_delivered_seq,
        server_msg_ids: ack.server_msg_ids,
    }
}

fn upstream(ack_id: Option<String>, ack_at: Option<i64>, payload: AckPayload) -> Vec<u8> {
    Ack {
        ack_id,
        ack_at,
        payload: Some(payload),
    }
    .encode_to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;
    use flare_im_core_protocol_grpc_types::common::{AckBatch, PushAck, ReadAck, SendAck};

    fn ack(payload: AckPayload) -> Ack {
        Ack {
            ack_id: None,
            ack_at: None,
            payload: Some(payload),
        }
    }

    fn delivered(conversation_id: &str, last_delivered_seq: u64) -> ConversationAck {
        ConversationAck {
            conversation_id: conversation_id.to_string(),
            last_delivered_seq,
            ..Default::default()
        }
    }

    fn read(conversation_id: &str, read_seq: u64) -> ReadAck {
        ReadAck {
            conversation_id: conversation_id.to_string(),
            read_seq,
            ..Default::default()
        }
    }

    /// 引擎回送达确认的形态：`AckBatch` 只填 `conversation_acks`，整批没有要上报的。
    #[test]
    fn a_batch_of_delivery_confirmations_has_nothing_upstream() {
        let client = ClientAck::try_from(ack(AckPayload::Batch(AckBatch {
            conversation_acks: vec![delivered("g1", 5), delivered("g2", 3)],
            device_id: Some("dev-u1".to_string()),
            ..Default::default()
        })))
        .expect("batch accepted");
        assert_eq!(client.upstream, None);
        assert_eq!(
            client
                .delivered
                .iter()
                .map(|ack| (ack.conversation_id.as_str(), ack.last_delivered_seq))
                .collect::<Vec<_>>(),
            [("g1", 5), ("g2", 3)]
        );
        let single = ClientAck::try_from(ack(AckPayload::Conversation(delivered("g1", 6))))
            .expect("delivery ack accepted");
        assert_eq!(single.upstream, None);
        assert_eq!(single.delivered.len(), 1);
    }

    /// 批里还带别的回执：上报路由的是去掉送达确认后的那一批。
    #[test]
    fn a_mixed_batch_forwards_only_the_parts_that_are_not_delivery_confirmations() {
        let push_ack = PushAck {
            window_id: "w1".to_string(),
            ack_seq: 3,
            ..Default::default()
        };
        let client = ClientAck::try_from(ack(AckPayload::Batch(AckBatch {
            conversation_acks: vec![delivered("g1", 6)],
            read_acks: vec![read("g1", 6)],
            push_acks: vec![push_ack.clone()],
            device_id: Some("dev-u1".to_string()),
            ..Default::default()
        })))
        .expect("batch accepted");
        assert_eq!(client.delivered.len(), 1);
        assert_eq!(
            Ack::decode(client.upstream.expect("upstream").as_slice()).unwrap(),
            ack(AckPayload::Batch(AckBatch {
                read_acks: vec![read("g1", 6)],
                push_acks: vec![push_ack],
                device_id: Some("dev-u1".to_string()),
                ..Default::default()
            }))
        );
    }

    #[test]
    fn read_and_push_acks_pass_through_and_downlink_receipts_are_refused() {
        let read_ack = ClientAck::try_from(ack(AckPayload::Read(read("g1", 4)))).unwrap();
        assert_eq!(
            Ack::decode(read_ack.upstream.expect("upstream").as_slice()).unwrap(),
            ack(AckPayload::Read(read("g1", 4)))
        );
        let push = PushAck {
            window_id: "w1".to_string(),
            ack_seq: 3,
            ..Default::default()
        };
        let push_ack = ClientAck::try_from(ack(AckPayload::Push(push.clone()))).unwrap();
        assert_eq!(
            Ack::decode(push_ack.upstream.expect("upstream").as_slice()).unwrap(),
            ack(AckPayload::Push(push))
        );
        assert!(ClientAck::try_from(ack(AckPayload::Send(SendAck::default()))).is_err());
        assert_eq!(
            ClientAck::try_from(Ack::default()).unwrap(),
            ClientAck::default()
        );
    }
}
