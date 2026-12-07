use flare_im_server_runtime::error::Result;
use tonic::transport::Channel;

use crate::clients::Ctx;
use flare_im_core_protocol_grpc::conversation::conversation_manage_service_client::ConversationManageServiceClient;
use flare_im_core_protocol_grpc::conversation::conversation_read_service_client::ConversationReadServiceClient;
use flare_im_core_protocol_grpc::conversation::message_read_receipt_service_client::MessageReadReceiptServiceClient;
use flare_im_core_protocol_grpc::conversation::*;

/// 会话与群聊已读回执客户端，共用用户态签名上下文。
#[derive(Clone)]
pub struct ConversationReadServiceClientWrapper {
    client: ConversationReadServiceClient<Channel>,
    read_receipts: MessageReadReceiptServiceClient<Channel>,
}

impl ConversationReadServiceClientWrapper {
    /// 元数据由 `ctx` 编码，须与签名同一身份（会话读接口拒绝不一致的元数据）。`signed` 是调用方
    /// 刚为已认证身份签的令牌；没有时转发 `ctx` 里入站验过签的令牌；都没有就不发：会话读接口只收
    /// 签名的调用。
    fn request_with_ctx<T>(
        ctx: &Ctx,
        signed: Option<&str>,
        payload: T,
    ) -> Result<tonic::Request<T>> {
        let mut request = flare_im_server_runtime::request_with_context(payload, ctx);
        match signed {
            Some(token) => flare_im_server_runtime::set_signed_context_token(&mut request, token)?,
            None => {
                if !flare_im_server_runtime::forward_signed_context(&mut request, ctx)? {
                    return Err(super::unsigned_read());
                }
            }
        }
        Ok(request)
    }

    pub fn from_channel(channel: Channel) -> Self {
        Self {
            client: ConversationReadServiceClient::new(channel.clone()),
            read_receipts: MessageReadReceiptServiceClient::new(channel),
        }
    }

    pub async fn list_conversations_with_ctx(
        &mut self,
        ctx: &Ctx,
        signed: Option<&str>,
        request: ListConversationsRequest,
    ) -> Result<ListConversationsResponse> {
        let response = self
            .client
            .list_conversations(Self::request_with_ctx(ctx, signed, request)?)
            .await?;
        Ok(response.into_inner())
    }

    pub async fn get_conversation_detail_with_ctx(
        &mut self,
        ctx: &Ctx,
        signed: Option<&str>,
        request: GetConversationDetailRequest,
    ) -> Result<GetConversationDetailResponse> {
        let response = self
            .client
            .get_conversation_detail(Self::request_with_ctx(ctx, signed, request)?)
            .await?;
        Ok(response.into_inner())
    }

    pub async fn list_conversation_participants_with_ctx(
        &mut self,
        ctx: &Ctx,
        signed: Option<&str>,
        request: ListConversationParticipantsRequest,
    ) -> Result<ListConversationParticipantsResponse> {
        let response = self
            .client
            .list_conversation_participants(Self::request_with_ctx(ctx, signed, request)?)
            .await?;
        Ok(response.into_inner())
    }

    pub async fn get_message_read_summaries_with_ctx(
        &mut self,
        ctx: &Ctx,
        signed: Option<&str>,
        request: GetMessageReadSummariesRequest,
    ) -> Result<GetMessageReadSummariesResponse> {
        let response = self
            .read_receipts
            .get_message_read_summaries(Self::request_with_ctx(ctx, signed, request)?)
            .await?;
        Ok(response.into_inner())
    }

    pub async fn list_message_readers_with_ctx(
        &mut self,
        ctx: &Ctx,
        signed: Option<&str>,
        request: ListMessageReadersRequest,
    ) -> Result<ListMessageReadersResponse> {
        let response = self
            .read_receipts
            .list_message_readers(Self::request_with_ctx(ctx, signed, request)?)
            .await?;
        Ok(response.into_inner())
    }
}

#[derive(Clone)]
pub struct ConversationManageServiceClientWrapper {
    client: ConversationManageServiceClient<Channel>,
}

impl ConversationManageServiceClientWrapper {
    fn request_with_ctx<T>(ctx: &Ctx, payload: T) -> tonic::Request<T> {
        flare_im_server_runtime::request_with_context(payload, ctx)
    }

    pub fn from_channel(channel: Channel) -> Self {
        Self {
            client: ConversationManageServiceClient::new(channel),
        }
    }

    pub async fn manage_participants_with_ctx(
        &mut self,
        ctx: &Ctx,
        request: ManageParticipantsRequest,
    ) -> Result<ManageParticipantsResponse> {
        let response = self
            .client
            .manage_participants(Self::request_with_ctx(ctx, request))
            .await?;
        Ok(response.into_inner())
    }

    pub async fn update_conversation_with_ctx(
        &mut self,
        ctx: &Ctx,
        request: UpdateConversationRequest,
    ) -> Result<UpdateConversationResponse> {
        let response = self
            .client
            .update_conversation(Self::request_with_ctx(ctx, request))
            .await?;
        Ok(response.into_inner())
    }
}
