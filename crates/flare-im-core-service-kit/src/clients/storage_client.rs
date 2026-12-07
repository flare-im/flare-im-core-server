use flare_im_server_runtime::error::Result;
use tonic::transport::Channel;

use crate::clients::Ctx;
use flare_im_core_protocol_grpc::storage::storage_reader_service_client::StorageReaderServiceClient;
use flare_im_core_protocol_grpc::storage::{
    GetConversationMessageHeadRequest, GetConversationMessageHeadResponse,
};

#[derive(Clone)]
pub struct StorageReaderServiceClientWrapper {
    client: StorageReaderServiceClient<Channel>,
}

impl StorageReaderServiceClientWrapper {
    /// 调用方元数据，另把 `ctx` 里入站验过签的 `x-flare-ctx` 原样转发（Storage Reader 的读接口
    /// 以签名为准，两者一致）。入站没有签名时不发：Storage Reader 只收签名的调用。
    fn request_with_ctx<T>(ctx: &Ctx, payload: T) -> Result<tonic::Request<T>> {
        let mut request = flare_im_server_runtime::request_with_context(payload, ctx);
        if !flare_im_server_runtime::forward_signed_context(&mut request, ctx)? {
            return Err(super::unsigned_read());
        }
        Ok(request)
    }

    pub fn from_channel(channel: Channel) -> Self {
        Self {
            client: StorageReaderServiceClient::new(channel),
        }
    }

    /// 查询会话在持久化存储中的权威消息头（含 `max_seq`）。
    pub async fn get_conversation_message_head_with_ctx(
        &mut self,
        ctx: &Ctx,
        request: GetConversationMessageHeadRequest,
    ) -> Result<GetConversationMessageHeadResponse> {
        let response = self
            .client
            .get_conversation_message_head(Self::request_with_ctx(ctx, request)?)
            .await?;
        Ok(response.into_inner())
    }
}
