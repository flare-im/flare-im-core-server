//! `flare.message.v1.NotificationService`: a trusted integration's notice to user inboxes
//! (`inbox:<user_id>`). The interface verifies the caller and the request; the fan-out to one
//! Notification message per recipient is the application's `send_notification`.

use flare_im_core_protocol_grpc::message::notification_service_server::NotificationService;
use flare_im_core_protocol_grpc::message::{
    NotificationDelivery, SendNotificationRequest, SendNotificationResponse,
};
use flare_im_server_runtime::auth::SignedActorType;
use flare_im_server_runtime::error::grpc::IntoGrpc;
use flare_im_server_runtime::grpc::middleware::signed_context::VerifiedContext;
use tonic::{Request, Response, Status};

use super::MessageSendGrpcHandler;
use crate::application::commands::SendNotificationCommand;
use crate::application::handlers::command::MessageIngestHandler;

/// Recipients of one call; below the ingest batch bound.
pub const MAX_NOTIFICATION_RECIPIENTS: usize = 1000;
const MAX_ID_BYTES: usize = 128;

fn valid_id(value: &str) -> bool {
    !value.is_empty() && value.len() <= MAX_ID_BYTES && !value.chars().any(char::is_control)
}

/// Validates the request: distinct recipients in request order, the sender defaulting to the caller.
fn notification_command(
    actor_id: &str,
    request: SendNotificationRequest,
) -> Result<SendNotificationCommand, Status> {
    let notification = request
        .notification
        .ok_or_else(|| Status::invalid_argument("notification required"))?;
    let mut seen = std::collections::HashSet::new();
    let user_ids: Vec<String> = request
        .user_ids
        .iter()
        .map(|id| id.trim())
        .filter(|id| !id.is_empty() && seen.insert(*id))
        .map(str::to_owned)
        .collect();
    if user_ids.is_empty()
        || user_ids.len() > MAX_NOTIFICATION_RECIPIENTS
        || !user_ids.iter().all(|id| valid_id(id))
    {
        return Err(Status::invalid_argument(
            "user_ids must name 1..=1000 recipients",
        ));
    }
    let sender_id = match request.sender_id.trim() {
        "" => actor_id.to_owned(),
        sender => sender.to_owned(),
    };
    let idempotency_key = request.idempotency_key.trim().to_owned();
    if !valid_id(&sender_id) || (!idempotency_key.is_empty() && !valid_id(&idempotency_key)) {
        return Err(Status::invalid_argument(
            "invalid sender_id or idempotency_key",
        ));
    }
    Ok(SendNotificationCommand {
        sender_id,
        user_ids,
        idempotency_key,
        notification,
        offline_push_info: request.offline_push_info,
    })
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
        let cmd = notification_command(&claims.actor_id.clone(), request.into_inner())?;
        // Send authorization reads only the caller and the recipient-independent fields, so the
        // shared envelope authorizes every inbox message the handler derives from it.
        super::send_handler::authorize_message(
            &ctx,
            &MessageIngestHandler::notification_envelope(&cmd),
            false,
            &self.trusted_integrations,
        )?;
        let deliveries = self
            .message_ingest_handler
            .send_notification(&ctx, cmd)
            .await
            .into_grpc()?
            .into_iter()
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
    use flare_im_core_protocol::common::NotificationContent;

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
            offline_push_info: None,
        }
    }

    #[test]
    fn recipients_are_trimmed_deduplicated_and_the_sender_defaults_to_the_caller() {
        let cmd = notification_command("integration", request(&["u1", " u2 ", "u1", ""])).unwrap();
        assert_eq!(cmd.user_ids, vec!["u1", "u2"]);
        assert_eq!(cmd.sender_id, "integration");
        assert_eq!(cmd.idempotency_key, "event-1");
    }

    #[test]
    fn empty_oversized_or_unkeyed_requests_are_refused() {
        assert!(notification_command("integration", request(&[""])).is_err());
        let many: Vec<String> = (0..=MAX_NOTIFICATION_RECIPIENTS)
            .map(|i| format!("u{i}"))
            .collect();
        let many: Vec<&str> = many.iter().map(String::as_str).collect();
        assert!(notification_command("integration", request(&many)).is_err());
        let mut missing = request(&["u1"]);
        missing.notification = None;
        assert!(notification_command("integration", missing).is_err());
        let mut bad_key = request(&["u1"]);
        bad_key.idempotency_key = "k\u{0}x".into();
        assert!(notification_command("integration", bad_key).is_err());
    }
}
