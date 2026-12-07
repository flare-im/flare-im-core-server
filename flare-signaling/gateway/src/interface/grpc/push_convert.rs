//! Access Gateway 推送请求 → 应用层命令与领域过滤条件。

use flare_im_core_protocol_grpc::access_gateway::deliver_to_conversation_request::Payload;
use flare_im_core_protocol_grpc::access_gateway::{DeliverToConversationRequest, PushOptions};

use crate::application::commands::{ConversationPayload, DeliverToConversationCommand};
use crate::domain::aggregate::ConnectionFilter;

impl From<PushOptions> for ConnectionFilter {
    fn from(options: PushOptions) -> Self {
        Self {
            device_ids: options.device_ids,
            platforms: options.platforms,
        }
    }
}

impl From<DeliverToConversationRequest> for DeliverToConversationCommand {
    fn from(request: DeliverToConversationRequest) -> Self {
        let payload = request.payload.map(|payload| match payload {
            Payload::Messages(delivery) => ConversationPayload::Messages(delivery.messages),
            Payload::Events(delivery) => ConversationPayload::Events {
                events: delivery.events,
                delivery_mode: delivery.delivery_mode,
                inline_events_truncated: delivery.inline_events_truncated,
            },
            Payload::Ping(ping) => ConversationPayload::Ping {
                max_conversation_seq: ping.max_conversation_seq,
                delivery_mode: ping.delivery_mode,
                inline_events_truncated: ping.inline_events_truncated,
            },
        });
        Self {
            conversation_id: request.conversation_id,
            payload,
        }
    }
}
