//! `flare.message.v1.NotificationService`: a trusted integration's notice to user inboxes
//! (`inbox:<user_id>`). Each recipient gets one Notification message through the normal ingest
//! path; the inbox takes no conversation seq and is not kept for sync, so the notice is delivered
//! online and handed to offline push only.

use flare_grpc_proto::message::notification_service_server::NotificationService;
use flare_grpc_proto::message::{
    NotificationDelivery, SendNotificationRequest, SendNotificationResponse,
};
use flare_im_core_contracts::constants::user_inbox::user_inbox_conversation_id;
use flare_im_server_runtime::auth::SignedActorType;
use flare_im_server_runtime::error::grpc::IntoGrpc;
use flare_im_server_runtime::grpc::middleware::signed_context::VerifiedContext;
use flare_proto::common::{
    ConversationType, Message, MessageContent, MessageSource, MessageStatus, MessageType,
    NotificationContent, message_content::Content,
};
use tonic::{Request, Response, Status};

use super::MessageSendGrpcHandler;
use crate::application::commands::SendMessageCommand;

/// Recipients of one call; below the ingest batch bound.
pub const MAX_NOTIFICATION_RECIPIENTS: usize = 1000;
const MAX_ID_BYTES: usize = 128;

fn valid_id(value: &str) -> bool {
    !value.is_empty() && value.len() <= MAX_ID_BYTES && !value.chars().any(char::is_control)
}

/// One inbox message per distinct recipient, in request order.
fn inbox_messages(
    actor_id: &str,
    request: SendNotificationRequest,
) -> Result<Vec<Message>, Status> {
    let mut notice = request
        .notification
        .ok_or_else(|| Status::invalid_argument("notification required"))?;
    let mut seen = std::collections::HashSet::new();
    let recipients: Vec<String> = request
        .user_ids
        .iter()
        .map(|id| id.trim())
        .filter(|id| !id.is_empty() && seen.insert(*id))
        .map(str::to_owned)
        .collect();
    if recipients.is_empty()
        || recipients.len() > MAX_NOTIFICATION_RECIPIENTS
        || !recipients.iter().all(|id| valid_id(id))
    {
        return Err(Status::invalid_argument(
            "user_ids must name 1..=1000 recipients",
        ));
    }
    let sender_id = match request.sender_id.trim() {
        "" => actor_id.to_owned(),
        sender => sender.to_owned(),
    };
    let key = request.idempotency_key.trim();
    if !valid_id(&sender_id) || (!key.is_empty() && !valid_id(key)) {
        return Err(Status::invalid_argument(
            "invalid sender_id or idempotency_key",
        ));
    }
    // The inbox is not synced: a stored copy could never be read back, and it is never listed.
    notice.persistent = false;
    notice.show_in_list = false;
    notice.notify_all = false;
    notice.target_role_id.clear();
    let now = chrono::Utc::now().timestamp_millis();
    Ok(recipients
        .into_iter()
        .map(|user_id| Message {
            server_id: uuid::Uuid::new_v4().to_string(),
            conversation_id: user_inbox_conversation_id(&user_id),
            // Ingest folds a retry per sender, conversation and client id: one key, one per inbox.
            client_msg_id: if key.is_empty() {
                uuid::Uuid::new_v4().to_string()
            } else {
                key.to_owned()
            },
            sender_id: sender_id.clone(),
            source: MessageSource::System as i32,
            created_at: now,
            conversation_type: ConversationType::Single as i32,
            message_type: MessageType::Notification as i32,
            channel_id: user_id.clone(),
            status: MessageStatus::Sent as i32,
            content: Some(MessageContent {
                content: Some(Content::Notification(NotificationContent {
                    target_user_ids: vec![user_id],
                    ..notice.clone()
                })),
            }),
            ..Default::default()
        })
        .collect())
}

#[tonic::async_trait]
impl NotificationService for MessageSendGrpcHandler {
    async fn send_notification(
        &self,
        request: Request<SendNotificationRequest>,
    ) -> Result<Response<SendNotificationResponse>, Status> {
        let ctx = self.verified_send_ctx(&request)?;
        let claims = ctx
            .get_data::<VerifiedContext>()
            .and_then(|verified| verified.claims())
            .ok_or_else(|| Status::unauthenticated("signed service identity required"))?;
        if claims.actor_type != SignedActorType::Service
            || !self.trusted_integrations.contains(&claims.actor_id)
        {
            return Err(Status::permission_denied(
                "actor not permitted to send notifications",
            ));
        }
        let messages = inbox_messages(&claims.actor_id.clone(), request.into_inner())?;
        let mut commands = Vec::with_capacity(messages.len());
        for message in messages {
            super::send_handler::authorize_message(
                &ctx,
                &message,
                false,
                &self.trusted_integrations,
            )?;
            commands.push(SendMessageCommand {
                conversation_id: message.conversation_id.clone(),
                message,
                burn_enabled: false,
                burn_after_read_seconds: None,
            });
        }
        let user_ids: Vec<String> = commands
            .iter()
            .map(|cmd| cmd.message.channel_id.clone())
            .collect();
        let results = self
            .message_ingest_handler
            .batch_send_message(&ctx, commands)
            .await
            .into_grpc()?;
        let deliveries = user_ids
            .into_iter()
            .zip(results)
            .map(|(user_id, result)| match result {
                Ok(outcome) => NotificationDelivery {
                    user_id,
                    message_id: outcome.message_id,
                    code: 0,
                    error_message: String::new(),
                },
                Err(error) => NotificationDelivery {
                    user_id,
                    message_id: String::new(),
                    code: error.code().map(|code| code.as_u32() as i32).unwrap_or(1),
                    error_message: error.to_string(),
                },
            })
            .collect();
        Ok(Response::new(SendNotificationResponse { deliveries }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(user_ids: &[&str]) -> SendNotificationRequest {
        SendNotificationRequest {
            user_ids: user_ids.iter().map(|id| id.to_string()).collect(),
            sender_id: String::new(),
            notification: Some(NotificationContent {
                title: "t".into(),
                body: "b".into(),
                notification_type: "relation.request".into(),
                persistent: true,
                show_in_list: true,
                show_badge: true,
                ..Default::default()
            }),
            idempotency_key: "event-1".into(),
        }
    }

    #[test]
    fn each_recipient_gets_one_inbox_notice() {
        let messages = inbox_messages("integration", request(&["u1", " u2 ", "u1", ""])).unwrap();
        assert_eq!(
            messages
                .iter()
                .map(|m| m.conversation_id.as_str())
                .collect::<Vec<_>>(),
            vec!["inbox:u1", "inbox:u2"]
        );
        for message in &messages {
            assert_eq!(message.sender_id, "integration");
            assert_eq!(message.client_msg_id, "event-1");
            assert_eq!(message.source, MessageSource::System as i32);
            assert_eq!(message.message_type, MessageType::Notification as i32);
            let Some(Content::Notification(notice)) =
                message.content.as_ref().and_then(|c| c.content.as_ref())
            else {
                panic!("not a notification");
            };
            assert!(!notice.persistent && !notice.show_in_list && notice.show_badge);
            assert_eq!(notice.target_user_ids, vec![message.channel_id.clone()]);
        }
    }

    #[test]
    fn empty_oversized_or_unkeyed_requests_are_refused() {
        assert!(inbox_messages("integration", request(&[""])).is_err());
        let many: Vec<String> = (0..=MAX_NOTIFICATION_RECIPIENTS)
            .map(|i| format!("u{i}"))
            .collect();
        let many: Vec<&str> = many.iter().map(String::as_str).collect();
        assert!(inbox_messages("integration", request(&many)).is_err());
        let mut missing = request(&["u1"]);
        missing.notification = None;
        assert!(inbox_messages("integration", missing).is_err());
        let mut bad_key = request(&["u1"]);
        bad_key.idempotency_key = "k\u{0}x".into();
        assert!(inbox_messages("integration", bad_key).is_err());
    }
}
