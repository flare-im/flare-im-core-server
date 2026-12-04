//! gRPC：`ConversationReadService`（只读原子）+ `ConversationManageService`（写与侧效应）。
//! 不提供聚合型「Sync*」RPC；跨域同步编排由 `flare.sync.v1.SyncService` 完成。

mod admin_service;
mod internal_read_service;
mod manage_service;
mod notification_settings_service;
#[cfg(test)]
mod participant_lookup_pg_tests;
#[cfg(test)]
mod read_receipt_pg_tests;
mod read_receipt_service;
mod read_service;
mod roster_policy;
mod service_readers;
mod shared;

pub use admin_service::ConversationAdminGrpcHandler;

use std::sync::Arc;

use flare_grpc_proto::conversation::conversation_internal_read_service_server::ConversationInternalReadServiceServer;
use flare_grpc_proto::conversation::conversation_read_service_server::ConversationReadServiceServer;
use flare_grpc_proto::conversation::message_read_receipt_service_server::MessageReadReceiptServiceServer;
use flare_grpc_proto::conversation::user_notification_settings_service_server::UserNotificationSettingsServiceServer;
use flare_im_core_service_kit::trusted_integration::TrustedIntegrationPrincipals;
use flare_im_server_runtime::auth::SignedContextVerifier;
use flare_im_server_runtime::{SignedActorType, SignedIdentityLayer, SignedIdentityService};

use crate::application::handlers::{
    ConversationAdapters, ConversationCommandHandler, ConversationCommandHandlerOf,
    ConversationQueryHandler, ConversationQueryHandlerOf,
};

/// The conversation gRPC services over the adapters `A` (bootstrap picks the production set).
pub struct ConversationGrpcHandler<A: ConversationAdapters> {
    pub(crate) command_handler: Arc<ConversationCommandHandlerOf<A>>,
    pub(crate) query_handler: Arc<ConversationQueryHandlerOf<A>>,
    /// `PurgeConversationHistory` 的签名验证器（`FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY`）。没有时该 RPC
    /// fail closed，见 [`manage_service::authorize_purge_history`]。
    pub(crate) purge_verifier: Option<SignedContextVerifier>,
    pub(crate) roster_policy_endpoint: Option<String>,
    /// 进程级 gRPC 通道解析器（连名册策略服务）。
    pub(crate) channels: Arc<flare_im_core_service_kit::discovery::GrpcChannelResolver>,
    /// 部署信任的业务集成服务身份（`FLARE_CORE_TRUSTED_INTEGRATION_PRINCIPALS`）：只有它们能清除历史。
    pub(crate) trusted_integrations: TrustedIntegrationPrincipals,
    /// 名单由业务系统管理的会话 business_type（`FLARE_CORE_EXTERNAL_ROSTER_BUSINESS_TYPES`）。
    pub(crate) external_roster_business_types: Vec<String>,
}

impl<A: ConversationAdapters> Clone for ConversationGrpcHandler<A> {
    fn clone(&self) -> Self {
        Self {
            command_handler: self.command_handler.clone(),
            query_handler: self.query_handler.clone(),
            purge_verifier: self.purge_verifier.clone(),
            roster_policy_endpoint: self.roster_policy_endpoint.clone(),
            channels: Arc::clone(&self.channels),
            trusted_integrations: self.trusted_integrations.clone(),
            external_roster_business_types: self.external_roster_business_types.clone(),
        }
    }
}

impl<CR, PR, MP> ConversationGrpcHandler<(CR, PR, MP)>
where
    (CR, PR, MP): ConversationAdapters<Conversations = CR, Presence = PR, Messages = MP>,
{
    pub fn new(
        command_handler: Arc<ConversationCommandHandler<CR, PR>>,
        query_handler: Arc<ConversationQueryHandler<CR, PR, MP>>,
    ) -> Self {
        Self {
            command_handler,
            query_handler,
            purge_verifier: None,
            roster_policy_endpoint: None,
            // 占位：生产装配随后经 `with_channels` / `with_roster_policy_endpoint` 注入进程共享的解析器。
            channels: Default::default(),
            trusted_integrations: TrustedIntegrationPrincipals::default(),
            external_roster_business_types: Vec::new(),
        }
    }
}

impl<A: ConversationAdapters> ConversationGrpcHandler<A> {
    /// 设置 `PurgeConversationHistory` 的签名验证器。
    pub fn with_purge_verifier(mut self, verifier: Option<SignedContextVerifier>) -> Self {
        self.purge_verifier = verifier;
        self
    }

    /// 设置部署信任的业务集成服务身份。
    pub fn with_trusted_integrations(mut self, trusted: TrustedIntegrationPrincipals) -> Self {
        self.trusted_integrations = trusted;
        self
    }

    /// 设置名单由业务系统管理的会话 business_type。
    pub fn with_external_roster_business_types(mut self, business_types: Vec<String>) -> Self {
        self.external_roster_business_types = business_types;
        self
    }

    /// 名册策略服务的地址，以及取它通道用的进程级解析器。
    pub fn with_roster_policy_endpoint(
        mut self,
        endpoint: Option<String>,
        channels: Arc<flare_im_core_service_kit::discovery::GrpcChannelResolver>,
    ) -> Self {
        self.roster_policy_endpoint = endpoint;
        self.channels = channels;
        self
    }
}

/// 套上读接口身份边界的 `ConversationReadService`（见 `flare_im_core_service_kit::signed_read`）：
/// 带签名的 `x-flare-ctx` 决定应用与身份——网关代签的用户、应用管理员，或白名单内的服务（Core 服务、
/// 部署信任的业务集成服务、只读成员名单的开放平台 API key，见 `service_readers`；服务按应用与会话读
/// 成员，不要求是成员）；与签名不一致的裸 `x-app-id`、`x-user-id` 一律拒绝。
/// 未签名调用一律被拒。
pub fn signed_read_service<A: ConversationAdapters>(
    handler: ConversationGrpcHandler<A>,
    layer: &SignedIdentityLayer,
) -> SignedIdentityService<ConversationReadServiceServer<ConversationGrpcHandler<A>>> {
    layer.layer(ConversationReadServiceServer::new(handler))
}

/// 套上读接口身份边界的 `MessageReadReceiptService`：只认网关代签的用户（已读摘要与名单只回答
/// 调用者自己发送的消息）。与 [`signed_read_service`] 共用验签器。
pub fn signed_read_receipt_service<A: ConversationAdapters>(
    handler: ConversationGrpcHandler<A>,
    layer: &SignedIdentityLayer,
) -> SignedIdentityService<MessageReadReceiptServiceServer<ConversationGrpcHandler<A>>> {
    layer
        .clone()
        .layer(MessageReadReceiptServiceServer::new(handler))
}

/// 套上身份边界的 `ConversationInternalReadService`：与 [`signed_read_service`] 共用验签器，只放行
/// Cell 内服务。这个服务按请求体里的 `user_id` 读别人有哪些未读会话。
pub fn signed_internal_read_service<A: ConversationAdapters>(
    handler: ConversationGrpcHandler<A>,
    layer: &SignedIdentityLayer,
) -> SignedIdentityService<ConversationInternalReadServiceServer<ConversationGrpcHandler<A>>> {
    layer
        .clone()
        .allow_actor_types([SignedActorType::Service])
        .layer(ConversationInternalReadServiceServer::new(handler))
}

/// 套上身份边界的 `UserNotificationSettingsService`：与 [`signed_read_service`] 共用验签器（同步编排
/// 转发网关代签的用户上下文），只放行用户身份：读写的是调用者本人的设置，服务与管理员都没有「本人」。
pub fn signed_notification_settings_service<A: ConversationAdapters>(
    handler: ConversationGrpcHandler<A>,
    layer: &SignedIdentityLayer,
) -> SignedIdentityService<UserNotificationSettingsServiceServer<ConversationGrpcHandler<A>>> {
    layer
        .clone()
        .allow_actor_types([SignedActorType::User])
        .layer(UserNotificationSettingsServiceServer::new(handler))
}
mod gateway_routes;
