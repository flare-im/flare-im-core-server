//! gRPC：`StorageReaderService` 协议适配。

mod convert;
mod storage_reader_handler;

pub use storage_reader_handler::StorageReaderGrpcHandler;

use flare_im_core_protocol_grpc::storage::storage_message_lookup_service_server::StorageMessageLookupServiceServer;
use flare_im_core_protocol_grpc::storage::storage_reader_service_server::StorageReaderServiceServer;
use flare_im_server_runtime::{SignedIdentityLayer, SignedIdentityService};
use tonic::server::NamedService;

use crate::domain::read_repo::MessageStorage;

/// 内部消息定位由处理器验证调用方。消息操作使用 Service 身份，附件签发转发 Core 管理网关签出的
/// Staff 上下文。处理器复核权限码，应用与操作人取自签名。
pub const ADMIN_TOKEN_METHODS: [&str; 1] = ["GetMessage"];

/// 套上读接口身份边界的 `StorageReaderService`（见 `flare_im_core_service_kit::signed_read`）：
/// 消息、窗口、标签、编辑历史、已读、标记、反应、会话事件与会话头这些读，带签名的
/// `x-flare-ctx` 决定应用与身份，与签名不一致的裸 `x-app-id`、`x-user-id` 一律拒绝，未签名调用
/// 一律拒绝。管理检索（[`ADMIN_TOKEN_METHODS`]）只认转发的
/// Staff 上下文。
pub fn signed_read_service<M>(
    handler: StorageReaderGrpcHandler<M>,
    layer: &SignedIdentityLayer,
) -> SignedIdentityService<StorageReaderServiceServer<StorageReaderGrpcHandler<M>>>
where
    M: MessageStorage + Send + Sync + Clone + 'static,
{
    let service = <StorageReaderServiceServer<StorageReaderGrpcHandler<M>> as NamedService>::NAME;
    ADMIN_TOKEN_METHODS
        .iter()
        .fold(layer.clone(), |layer, method| {
            layer.exempt_method(format!("/{service}/{method}"))
        })
        .layer(StorageReaderServiceServer::new(handler))
}

/// `StorageMessageLookupService`：按 ID 批量定位消息，只认 Orchestrator 自己签的 Service 上下文
/// （与 `GetMessage` 的消息操作读同一个身份，处理器里验），不经读接口身份边界，其他调用一律拒绝。
pub fn message_lookup_service<M>(
    handler: StorageReaderGrpcHandler<M>,
) -> StorageMessageLookupServiceServer<StorageReaderGrpcHandler<M>>
where
    M: MessageStorage + Send + Sync + Clone + 'static,
{
    StorageMessageLookupServiceServer::new(handler)
}
