//! Main-stream consumer for plugin message events: decodes the accepted main envelope into a
//! business-neutral [`PluginMessageEvent`] and hands it to [`MessageEventHandler`].
use crate::application::handlers::command::message_events::MessageEventHandler;
use flare_im_core_capability_core::plugin::{event::*, runtime::digest_bytes};
use flare_im_core_protocol_grpc_types::common::{
    ConversationType, MessageSource, MessageType, MqEnvelope, MqPayloadKind, message_content,
    mq_envelope,
};
use flare_im_server_runtime::mq::consumer::{
    ConsumerError, Message, MessageHandler, MessageResult,
};

/// Only original member text messages. App and actor come from ingest's MQ context;
/// neither message attributes nor plugin JSON can establish them.
pub fn decode_message_event(
    message: &Message,
) -> Result<Option<PluginMessageEvent>, ConsumerError> {
    let envelope = message
        .decode_protobuf::<MqEnvelope>()
        .map_err(|_| ConsumerError::DeadLetter("invalid main envelope".into()))?;
    if envelope.payload_kind != MqPayloadKind::Message as i32 || envelope.push_only {
        return Ok(None);
    }
    let Some(mq_envelope::Payload::Message(raw)) = envelope.payload else {
        return Ok(None);
    };
    if raw.source != MessageSource::User as i32 || raw.message_type != MessageType::Text as i32 {
        return Ok(None);
    }
    let Some(message_content::Content::Text(text)) = raw.content.and_then(|c| c.content) else {
        return Ok(None);
    };
    let mut headers = message.context.headers.clone();
    for (key, value) in envelope.headers {
        headers.insert(key, value);
    }
    let context = flare_im_core_contracts::context_from_mq_metadata(&headers);
    let app = context
        .app_id()
        .filter(|id| !id.is_empty() && *id != "*")
        .ok_or_else(|| ConsumerError::DeadLetter("message event app missing".into()))?;
    if context.user_id() != Some(raw.sender_id.as_str())
        || envelope.conversation_id != raw.conversation_id
    {
        return Err(ConsumerError::DeadLetter(
            "message event actor or conversation mismatch".into(),
        ));
    }
    let kind = match ConversationType::try_from(raw.conversation_type) {
        Ok(ConversationType::Group) => "group",
        Ok(ConversationType::Single) => "single",
        _ => return Ok(None),
    };
    let identity = format!("{app}\0{}", raw.server_id);
    let event = PluginMessageEvent {
        id: format!(
            "message:{}",
            digest_bytes(identity.as_bytes()).trim_start_matches("sha256:")
        ),
        event_type: MESSAGE_CREATED.into(),
        schema_version: 1,
        app: app.into(),
        time: raw.created_at,
        data: MessageCreatedData {
            server_message_id: raw.server_id,
            conversation_id: raw.conversation_id,
            actor_id: raw.sender_id,
            conversation_type: kind.into(),
            text: Some(text.text),
        },
    };
    event
        .validate()
        .map_err(|_| ConsumerError::DeadLetter("invalid message event".into()))?;
    Ok(Some(event))
}
#[async_trait::async_trait]
impl MessageHandler for MessageEventHandler {
    async fn handle(&self, message: Message) -> Result<MessageResult, ConsumerError> {
        if let Some(event) = decode_message_event(&message)? {
            self.deliver(event).await?;
        }
        Ok(MessageResult::Ack)
    }
    fn name(&self) -> &str {
        "plugin-message-events"
    }
}

#[cfg(test)]
#[path = "message_events_tests.rs"]
mod tests;
