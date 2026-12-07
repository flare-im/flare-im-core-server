use super::{MessageSendGrpcHandler, MessageSendService};
use flare_im_core_protocol_grpc::message::{
    SendMessageRequest, SendServiceSystemMessageRequest, SendServiceSystemMessageResponse,
    SendSystemMessageRequest, SendUserMessageRequest, SendUserMessageResponse,
    message_service_account_service_server::MessageServiceAccountService,
    message_user_service_server::MessageUserService,
};
use flare_im_core_protocol_grpc_types::common::{
    ConversationType, CustomContent, Message, MessageContent, MessageSource, MessageStatus,
    MessageType, SystemContent, message_content::Content,
};
use tonic::{Request, Response, Status};

#[tonic::async_trait]
impl MessageUserService for MessageSendGrpcHandler {
    async fn send(
        &self,
        request: Request<SendUserMessageRequest>,
    ) -> Result<Response<SendUserMessageResponse>, Status> {
        let ctx = self.verified_send_ctx(&request)?;
        let sender = sender(&ctx)?;
        let input = request.get_ref();
        let client_msg_id = input.client_msg_id.clone();
        if client_msg_id.is_empty()
            || client_msg_id.len() > 256
            || !client_msg_id.bytes().all(|b| b.is_ascii_graphic())
        {
            return Err(Status::invalid_argument("client_msg_id is required"));
        }
        let content = input
            .content
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("content is required"))?;
        if content.utf8.len() > 65536
            || serde_json::from_slice::<serde_json::Value>(&content.utf8).is_err()
        {
            return Err(Status::invalid_argument("invalid message content"));
        }
        let content = content.utf8.clone();
        let output = MessageSendService::send_message(
            self,
            request.map(|input| {
                let message = Message {
                    conversation_id: input.conversation_id.clone(),
                    client_msg_id: input.client_msg_id,
                    sender_id: sender.into(),
                    source: MessageSource::User as i32,
                    conversation_type: input.conversation_type,
                    message_type: input.message_type,
                    channel_id: input.channel_id,
                    sender_name: input.sender_name,
                    sender_avatar: input.sender_avatar,
                    content: Some(MessageContent {
                        content: Some(Content::Custom(CustomContent {
                            r#type: "http.json".into(),
                            payload: content,
                            ..Default::default()
                        })),
                    }),
                    status: MessageStatus::Created as i32,
                    ..Default::default()
                };
                SendMessageRequest {
                    conversation_id: input.conversation_id,
                    message: Some(message),
                    svid: input.svid,
                    sync: false,
                }
            }),
        )
        .await?
        .into_inner();
        Ok(Response::new(SendUserMessageResponse {
            server_msg_id: output.server_msg_id,
            seq: output.conversation_seq.to_string(),
            success: output.success,
            client_msg_id,
        }))
    }
}

#[tonic::async_trait]
impl MessageServiceAccountService for MessageSendGrpcHandler {
    async fn send_system(
        &self,
        request: Request<SendServiceSystemMessageRequest>,
    ) -> Result<Response<SendServiceSystemMessageResponse>, Status> {
        let ctx = self.verified_send_ctx(&request)?;
        let sender = sender(&ctx)?;
        let input = request.get_ref();
        let client_msg_id = input.client_msg_id.clone();
        let message = system_message(input, sender)?;
        let output = MessageSendService::send_system_message(
            self,
            request.map(|input| SendSystemMessageRequest {
                conversation_id: input.conversation_id,
                message: Some(message),
                system_message_type: format!("platform.{}", input.kind),
            }),
        )
        .await?
        .into_inner();
        Ok(Response::new(SendServiceSystemMessageResponse {
            accepted: output.success,
            message_id: output.message_id,
            client_msg_id,
        }))
    }
}

fn sender(ctx: &flare_im_server_runtime::context::Ctx) -> Result<&str, Status> {
    ctx.get_data::<flare_im_server_runtime::VerifiedContext>()
        .and_then(flare_im_server_runtime::VerifiedContext::claims)
        .map(|claims| claims.actor_id.as_str())
        .ok_or_else(|| Status::unauthenticated("verified sender required"))
}

fn system_message(
    input: &SendServiceSystemMessageRequest,
    sender: &str,
) -> Result<Message, Status> {
    let channel = input
        .conversation_id
        .strip_prefix("group:")
        .filter(|id| identifier(id, 128))
        .ok_or_else(|| Status::invalid_argument("invalid conversation identifier"))?;
    if !uuid::Uuid::parse_str(&input.client_msg_id).is_ok_and(|id| id.get_version_num() == 4)
        || !identifier(&input.kind, 64)
        || input.body.trim().is_empty()
        || input.body.len() > 8192
    {
        return Err(Status::invalid_argument("invalid system message"));
    }
    Ok(Message {
        client_msg_id: input.client_msg_id.clone(),
        conversation_id: input.conversation_id.clone(),
        channel_id: channel.into(),
        sender_id: sender.into(),
        source: MessageSource::System as i32,
        message_type: MessageType::System as i32,
        conversation_type: ConversationType::Group as i32,
        created_at: chrono::Utc::now().timestamp_millis(),
        status: MessageStatus::Sent as i32,
        content: Some(MessageContent {
            content: Some(Content::System(SystemContent {
                event_kind: format!("platform.{}", input.kind),
                body: input.body.clone(),
                ..Default::default()
            })),
        }),
        ..Default::default()
    })
}

fn identifier(value: &str, maximum: usize) -> bool {
    !value.is_empty()
        && value.len() <= maximum
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}
