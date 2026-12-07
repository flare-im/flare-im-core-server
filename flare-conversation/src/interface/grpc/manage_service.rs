//! `ConversationManageService`：会话写命令与侧效应（游标、已读、在线等）

use flare_im_core_contracts::app::normalize_app_id;
use flare_im_core_protocol_grpc::conversation::conversation_manage_service_server::ConversationManageService;
use flare_im_core_protocol_grpc::conversation::{
    ClearConversationHistoryRequest, ClearConversationHistoryResponse, CreateConversationRequest,
    CreateConversationResponse, DeleteConversationRequest, ForceConversationSyncRequest,
    ManageParticipantsRequest, ManageParticipantsResponse, MarkConversationAsReadRequest,
    PurgeConversationHistoryRequest, PurgeConversationHistoryResponse, SearchConversationsRequest,
    SearchConversationsResponse, UpdateConversationRequest, UpdateConversationResponse,
    UpdateConversationUserSettingsRequest, UpdateConversationUserSettingsResponse,
    UpdateCursorRequest, UpdatePresenceRequest,
};
use flare_im_core_service_kit::trusted_integration::TrustedIntegrationPrincipals;
use flare_im_server_runtime::auth::{SignedActorType, SignedContextVerifier};
use flare_im_server_runtime::context::Ctx;
use flare_im_server_runtime::error::grpc::IntoGrpc;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode};
use flare_im_server_runtime::grpc::middleware::signed_context::{
    VerifiedContext, verify_signed_context_metadata,
};
use flare_im_server_runtime::require_ctx_from_request;
use tonic::metadata::MetadataMap;
use tonic::{Request, Response, Status};

use super::ConversationGrpcHandler;
use super::convert::search_pagination;
use crate::application::handlers::ConversationAdapters;
use crate::application::queries::SearchConversationsQuery;

/// 受信业务集成的逐 RPC 验签：`PurgeConversationHistory`、`ClearConversationHistory`（REL-03 会话
/// 管理验签第 ② 步）与带 `external_key` 的 `CreateConversation`。
///
/// 清除历史是破坏性操作，按业务键建会话决定会话 ID，都只有业务集成服务调用：验 `x-flare-ctx`（与 message ingest 同一把
/// `FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY`），只收部署信任的业务集成服务身份
/// （`FLARE_CORE_TRUSTED_INTEGRATION_PRINCIPALS`），应用只取签名里的，调用方
/// 元数据里的 `x-app-id`、`x-user-id` 不起作用。没配验证器时 fail closed（UNAVAILABLE）。
/// 以前这个 RPC 与其余会话管理 RPC 一样只看调用方自报的元数据，只靠网络隔离保护。其余 RPC
/// 仍按元数据（第 ③④ 步）。
pub(crate) fn authorize_trusted_integration(
    metadata: &MetadataMap,
    verifier: Option<&SignedContextVerifier>,
    trusted: &TrustedIntegrationPrincipals,
) -> Result<Ctx, Status> {
    let verifier = verifier.ok_or_else(|| {
        Status::unavailable("trusted integration identity verifier not configured")
    })?;
    let ctx = verify_signed_context_metadata(metadata, verifier)?;
    let claims = ctx
        .get_data::<VerifiedContext>()
        .and_then(|verified| verified.claims())
        .ok_or_else(|| Status::unauthenticated("signed integration identity required"))?;
    if claims.actor_type != SignedActorType::Service || !trusted.contains(&claims.actor_id) {
        return Err(Status::permission_denied(
            "actor is not a trusted integration principal",
        ));
    }
    if claims.app_id.trim().is_empty() || claims.app_id != normalize_app_id(&claims.app_id) {
        return Err(Status::permission_denied("non-canonical app identity"));
    }
    Ok(ctx)
}

#[tonic::async_trait]
impl<A: ConversationAdapters> ConversationManageService for ConversationGrpcHandler<A> {
    async fn create_conversation(
        &self,
        request: Request<CreateConversationRequest>,
    ) -> Result<Response<CreateConversationResponse>, Status> {
        // 带业务键的建会话决定会话 ID，只有受信业务集成能调。
        let ctx = if request.get_ref().external_key.is_empty() {
            require_ctx_from_request(&request)?
        } else {
            authorize_trusted_integration(
                request.metadata(),
                self.purge_verifier.as_ref(),
                &self.trusted_integrations,
            )?
        };
        let conv = self
            .command_handler
            .handle_create_conversation(&ctx, request.into_inner().into())
            .await
            .into_grpc()?;
        Ok(Response::new(CreateConversationResponse {
            conversation: Some(conv.into()),
        }))
    }

    async fn update_conversation(
        &self,
        request: Request<UpdateConversationRequest>,
    ) -> Result<Response<UpdateConversationResponse>, Status> {
        let ctx = require_ctx_from_request(&request)?;
        let conv = self
            .command_handler
            .handle_update_conversation(&ctx, request.into_inner().into())
            .await
            .into_grpc()?;
        Ok(Response::new(UpdateConversationResponse {
            conversation: Some(conv.into()),
        }))
    }

    async fn delete_conversation(
        &self,
        request: Request<DeleteConversationRequest>,
    ) -> Result<Response<()>, Status> {
        let ctx = require_ctx_from_request(&request)?;
        self.command_handler
            .handle_delete_conversation(&ctx, request.into_inner().into())
            .await
            .into_grpc()?;
        Ok(Response::new(()))
    }

    async fn purge_conversation_history(
        &self,
        request: Request<PurgeConversationHistoryRequest>,
    ) -> Result<Response<PurgeConversationHistoryResponse>, Status> {
        let ctx = authorize_trusted_integration(
            request.metadata(),
            self.purge_verifier.as_ref(),
            &self.trusted_integrations,
        )?;
        let purged = self
            .command_handler
            .handle_purge_conversation_history(&ctx, request.into_inner().into())
            .await
            .into_grpc()?;
        Ok(Response::new(PurgeConversationHistoryResponse {
            purged_messages: purged.purged_messages,
            max_purged_seq: purged.max_purged_seq,
        }))
    }

    async fn clear_conversation_history(
        &self,
        request: Request<ClearConversationHistoryRequest>,
    ) -> Result<Response<ClearConversationHistoryResponse>, Status> {
        let ctx = authorize_trusted_integration(
            request.metadata(),
            self.purge_verifier.as_ref(),
            &self.trusted_integrations,
        )?;
        let request = request.into_inner();
        let cleared_through_seq = self
            .command_handler
            .handle_clear_history_for_everyone(&ctx, &request.conversation_id, request.through_seq)
            .await
            .into_grpc()?;
        Ok(Response::new(ClearConversationHistoryResponse {
            cleared_through_seq,
        }))
    }

    async fn manage_participants(
        &self,
        request: Request<ManageParticipantsRequest>,
    ) -> Result<Response<ManageParticipantsResponse>, Status> {
        let ctx = require_ctx_from_request(&request)?;
        let participants = self
            .command_handler
            .handle_manage_participants(&ctx, request.into_inner().into())
            .await
            .into_grpc()?;
        Ok(Response::new(ManageParticipantsResponse {
            participants: participants.into_iter().map(Into::into).collect(),
        }))
    }

    async fn search_conversations(
        &self,
        request: Request<SearchConversationsRequest>,
    ) -> Result<Response<SearchConversationsResponse>, Status> {
        let ctx = require_ctx_from_request(&request)?;
        let query = SearchConversationsQuery::from(request.into_inner());
        let (summaries, total) = self
            .query_handler
            .handle_search_conversations(&ctx, query.clone())
            .await
            .into_grpc()?;
        Ok(Response::new(SearchConversationsResponse {
            conversations: summaries.into_iter().map(Into::into).collect(),
            pagination: Some(search_pagination(&query, total)),
        }))
    }

    async fn update_cursor(
        &self,
        request: Request<UpdateCursorRequest>,
    ) -> Result<Response<()>, Status> {
        let ctx = require_ctx_from_request(&request)?;
        self.command_handler
            .handle_update_cursor(&ctx, request.into_inner().into())
            .await
            .into_grpc()?;
        Ok(Response::new(()))
    }

    async fn mark_conversation_as_read(
        &self,
        request: Request<MarkConversationAsReadRequest>,
    ) -> Result<Response<()>, Status> {
        let ctx = require_ctx_from_request(&request)?;
        self.command_handler
            .handle_mark_conversation_as_read(&ctx, request.into_inner().into())
            .await
            .into_grpc()?;
        Ok(Response::new(()))
    }

    async fn update_conversation_user_settings(
        &self,
        request: Request<UpdateConversationUserSettingsRequest>,
    ) -> Result<Response<UpdateConversationUserSettingsResponse>, Status> {
        let ctx = require_ctx_from_request(&request)?;
        let settings = self
            .command_handler
            .handle_update_conversation_user_settings(&ctx, request.into_inner().into())
            .await
            .into_grpc()?;
        Ok(Response::new(UpdateConversationUserSettingsResponse {
            settings: Some(settings.into()),
        }))
    }

    async fn update_presence(
        &self,
        request: Request<UpdatePresenceRequest>,
    ) -> Result<Response<()>, Status> {
        let ctx = require_ctx_from_request(&request)?;
        self.command_handler
            .handle_update_presence(&ctx, request.into_inner().into())
            .await
            .into_grpc()?;
        Ok(Response::new(()))
    }

    async fn force_conversation_sync(
        &self,
        request: Request<ForceConversationSyncRequest>,
    ) -> Result<Response<()>, Status> {
        let ctx = require_ctx_from_request(&request)?;
        let missing = self
            .command_handler
            .handle_force_conversation_sync(&ctx, request.into_inner().into())
            .await
            .into_grpc()?;

        if !missing.is_empty() {
            return Err(ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                format!("unknown conversations: {}", missing.join(",")),
            )
            .build_error()
            .into());
        }

        Ok(Response::new(()))
    }
}

#[cfg(test)]
mod purge_authorization_tests {
    //! `PurgeConversationHistory` 的验签与身份规则（REL-03 第 ② 步）。

    use super::*;
    use ed25519_dalek::SigningKey;
    use ed25519_dalek::pkcs8::{EncodePrivateKey, EncodePublicKey};
    use flare_im_server_runtime::{SignedContextIdentity, SignedContextSigner};

    /// 测试部署信任的业务集成服务身份。
    const INTEGRATION: &str = "business-integration";

    fn trusted() -> TrustedIntegrationPrincipals {
        TrustedIntegrationPrincipals::parse(INTEGRATION)
    }

    fn keys(seed: u8) -> (SignedContextSigner, SignedContextVerifier) {
        let key = SigningKey::from_bytes(&[seed; 32]);
        let private = key.to_pkcs8_pem(Default::default()).unwrap();
        let public = key
            .verifying_key()
            .to_public_key_pem(Default::default())
            .unwrap();
        (
            SignedContextSigner::from_private_key(&private).unwrap(),
            SignedContextVerifier::from_public_key(&public).unwrap(),
        )
    }

    fn metadata(token: Option<&str>) -> MetadataMap {
        let mut metadata = MetadataMap::new();
        // 调用方自报的元数据不起作用。
        metadata.insert("x-app-id", "app-forged".parse().unwrap());
        metadata.insert("x-user-id", "mallory".parse().unwrap());
        if let Some(token) = token {
            metadata.insert("x-flare-ctx", token.parse().unwrap());
        }
        metadata
    }

    fn token(
        signer: &SignedContextSigner,
        actor_type: SignedActorType,
        actor: &str,
        app: &str,
    ) -> String {
        signer
            .sign(&SignedContextIdentity::new(
                actor_type,
                actor,
                app,
                "req-purge",
            ))
            .unwrap()
    }

    #[test]
    fn the_bridge_service_identity_is_accepted_with_the_signed_app() {
        let (signer, verifier) = keys(51);
        let bridge = token(&signer, SignedActorType::Service, INTEGRATION, "app-a");
        let ctx =
            authorize_trusted_integration(&metadata(Some(&bridge)), Some(&verifier), &trusted())
                .expect("bridge identity");
        assert_eq!(ctx.app_id(), Some("app-a"));
        assert_eq!(ctx.user_id(), None);
    }

    #[test]
    fn a_missing_token_is_unauthenticated() {
        let (_, verifier) = keys(51);
        let status = authorize_trusted_integration(&metadata(None), Some(&verifier), &trusted())
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::Unauthenticated);
    }

    #[test]
    fn a_token_from_another_key_is_unauthenticated() {
        let (_, verifier) = keys(51);
        let (other_signer, _) = keys(52);
        let forged = token(
            &other_signer,
            SignedActorType::Service,
            INTEGRATION,
            "app-a",
        );
        let status =
            authorize_trusted_integration(&metadata(Some(&forged)), Some(&verifier), &trusted())
                .unwrap_err();
        assert_eq!(status.code(), tonic::Code::Unauthenticated);
    }

    #[test]
    fn users_and_other_services_are_denied() {
        let (signer, verifier) = keys(51);
        for (actor_type, actor) in [
            (SignedActorType::User, "alice"),
            (SignedActorType::User, INTEGRATION),
            (SignedActorType::Service, "flare-api-gateway"),
            (SignedActorType::System, INTEGRATION),
            (SignedActorType::AppAdmin, "admin-1"),
        ] {
            let other = token(&signer, actor_type, actor, "app-a");
            let status =
                authorize_trusted_integration(&metadata(Some(&other)), Some(&verifier), &trusted())
                    .unwrap_err();
            assert_eq!(
                status.code(),
                tonic::Code::PermissionDenied,
                "{actor_type:?} {actor}"
            );
        }
    }

    #[test]
    fn a_non_canonical_app_is_denied() {
        let (signer, verifier) = keys(51);
        let bridge = token(&signer, SignedActorType::Service, INTEGRATION, "default");
        let status =
            authorize_trusted_integration(&metadata(Some(&bridge)), Some(&verifier), &trusted())
                .unwrap_err();
        assert_eq!(status.code(), tonic::Code::PermissionDenied);
    }

    /// 部署没列出任何业务集成服务时，没有服务能清除历史。
    #[test]
    fn no_service_is_trusted_unless_the_deployment_lists_it() {
        let (signer, verifier) = keys(51);
        let bridge = token(&signer, SignedActorType::Service, INTEGRATION, "app-a");
        let status = authorize_trusted_integration(
            &metadata(Some(&bridge)),
            Some(&verifier),
            &TrustedIntegrationPrincipals::default(),
        )
        .unwrap_err();
        assert_eq!(status.code(), tonic::Code::PermissionDenied);
    }

    /// 没配验证器时 fail closed，带了合法令牌也一样。
    #[test]
    fn a_missing_verifier_fails_closed() {
        let (signer, _) = keys(51);
        let bridge = token(&signer, SignedActorType::Service, INTEGRATION, "app-a");
        let status =
            authorize_trusted_integration(&metadata(Some(&bridge)), None, &trusted()).unwrap_err();
        assert_eq!(status.code(), tonic::Code::Unavailable);
    }
}
