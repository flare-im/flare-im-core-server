//! 基于 storage-reader 的 [`SeqFloorProvider`] 实现。
//!
//! 通过 `StorageReaderService.GetConversationMessageHead` 读取会话在**消息存储中的权威
//! `max_seq`**，作为 seq 分配的 floor 下限（自愈 Redis 高水位丢失导致的 seq 回退）。
//! 选用消息存储的权威 MAX(seq) 而非会话服务的异步投影，避免投影滞后导致 floor 偏低撞号。

use std::future::Future;
use std::pin::Pin;

use flare_grpc_proto::storage::GetConversationMessageHeadRequest;
use flare_grpc_proto::storage::storage_reader_service_client::StorageReaderServiceClient;
use flare_im_core_contracts::Ctx;
use flare_im_server_runtime::SignedContextSigner;
use flare_im_server_runtime::context::{ActorContext, ActorType, Context};
use flare_im_server_runtime::error::{FlareError, Result};
use tonic::transport::Channel;

use flare_im_core_seq::SeqFloorProvider;

/// storage-reader 支撑的会话持久化 max_seq 提供者。
#[derive(Clone)]
pub struct StorageSeqFloorProvider {
    client: StorageReaderServiceClient<Channel>,
    /// 读者自己的 Service 身份（Cell 私钥与 actor id）：floor 是本服务按租户与会话做的读，不是
    /// 哪个用户的读。
    signer: SignedContextSigner,
    actor_id: &'static str,
}

impl std::fmt::Debug for StorageSeqFloorProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StorageSeqFloorProvider")
            .field("actor_id", &self.actor_id)
            .finish_non_exhaustive()
    }
}

impl StorageSeqFloorProvider {
    /// 用已连接（可懒连接）的 storage-reader gRPC channel 构造；floor 查询以 `actor_id` 的 Service
    /// 身份为会话租户签名（Cell 私钥）。
    pub fn new(channel: Channel, signer: SignedContextSigner, actor_id: &'static str) -> Self {
        Self {
            client: StorageReaderServiceClient::new(channel),
            signer,
            actor_id,
        }
    }

    /// floor 查询的请求身份：以本服务的 Service 身份为 `tenant_id`（派生的消息租户）签名，元数据也只
    /// 写这个服务身份。入站签名的租户可能与派生的租户不同（转发了 Storage Reader 判为冲突，
    /// `message_ingest_seq_floor_tenant_conflict_total` 的来源），入站也可能没有签名（WAL 重放），
    /// 所以从不转发入站签名。
    fn floor_request(
        &self,
        ctx: &Ctx,
        tenant_id: &str,
        conversation_id: String,
    ) -> Result<tonic::Request<GetConversationMessageHeadRequest>> {
        let payload = GetConversationMessageHeadRequest { conversation_id };
        let token = crate::signed_read::sign_service_read(
            &self.signer,
            self.actor_id,
            tenant_id,
            ctx.request_id(),
        )?;
        let mut service_ctx = Context::with_request_id(ctx.request_id())
            .with_tenant_id(tenant_id)
            .with_actor(ActorContext::new(self.actor_id).with_type(ActorType::Service));
        if !ctx.trace_id().is_empty() {
            service_ctx = service_ctx.with_trace_id(ctx.trace_id());
        }
        let mut request = flare_im_server_runtime::request_with_context(payload, &service_ctx);
        flare_im_server_runtime::set_signed_context_token(&mut request, &token)
            .map_err(|status| FlareError::system(status.message().to_string()))?;
        Ok(request)
    }
}

impl SeqFloorProvider for StorageSeqFloorProvider {
    fn persisted_max_seq<'a>(
        &'a self,
        ctx: &'a Ctx,
        tenant_id: &'a str,
        conversation_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<u64>> + Send + 'a>> {
        let mut client = self.client.clone();
        let request = self.floor_request(ctx, tenant_id, conversation_id.to_string());
        Box::pin(async move {
            let response = client.get_conversation_message_head(request?).await?;
            // max_seq 为 i64（无历史时为 0 或负值兜底），转成非负 u64 高水位。
            Ok(response.into_inner().max_seq.max(0) as u64)
        })
    }
}

#[cfg(test)]
mod tests {
    use ed25519_dalek::SigningKey;
    use ed25519_dalek::pkcs8::{EncodePrivateKey, EncodePublicKey};
    use flare_im_server_runtime::grpc::middleware::signed_context::{
        VerifiedContext, verify_signed_context_metadata,
    };
    use flare_im_server_runtime::{
        SignedActorType, SignedContextIdentity, SignedContextVerifier, set_signed_context_token,
    };
    use std::sync::Arc;

    use super::*;

    fn keys() -> (SignedContextSigner, SignedContextVerifier) {
        let key = SigningKey::from_bytes(&[41; 32]);
        (
            SignedContextSigner::from_private_key(&key.to_pkcs8_pem(Default::default()).unwrap())
                .unwrap(),
            SignedContextVerifier::from_public_key(
                &key.verifying_key()
                    .to_public_key_pem(Default::default())
                    .unwrap(),
            )
            .unwrap(),
        )
    }

    fn provider(signer: SignedContextSigner) -> StorageSeqFloorProvider {
        StorageSeqFloorProvider::new(
            Channel::from_static("http://127.0.0.1:9").connect_lazy(),
            signer,
            "flare-message-ingest",
        )
    }

    /// 入站验过签的用户上下文（租户 `tenant`）。
    fn signed_user(tenant: &str, verifier: &SignedContextVerifier) -> (Ctx, String) {
        let (signer, _) = keys();
        let token = signer
            .sign(&SignedContextIdentity::new(
                SignedActorType::User,
                "alice",
                tenant,
                "req-floor",
            ))
            .unwrap();
        let mut inbound = tonic::Request::new(());
        set_signed_context_token(&mut inbound, &token).unwrap();
        let ctx = verify_signed_context_metadata(inbound.metadata(), verifier).unwrap();
        (ctx, token)
    }

    fn claims<T>(
        request: &tonic::Request<T>,
        verifier: &SignedContextVerifier,
    ) -> flare_im_server_runtime::SignedContextClaims {
        verify_signed_context_metadata(request.metadata(), verifier)
            .unwrap()
            .get_data::<VerifiedContext>()
            .and_then(VerifiedContext::claims)
            .cloned()
            .unwrap()
    }

    /// 摄入派生的消息租户与入站签名的租户不同时，floor 查询以摄入自己的 Service 身份为派生租户签名，
    /// 元数据与签名一致，Storage Reader 不再判为冲突（W14-R (e)）。修复前原样转发入站签名
    /// （租户 tenant-a）而元数据是 tenant-b，Reader 回 PERMISSION_DENIED，自愈失效。
    #[tokio::test]
    async fn the_floor_read_is_signed_as_the_ingest_service_for_the_derived_tenant() {
        let (signer, verifier) = keys();
        let (ctx, inbound_token) = signed_user("tenant-a", &verifier);
        let request = provider(signer)
            .floor_request(&ctx, "tenant-b", "conv-1".into())
            .unwrap();

        let signed = claims(&request, &verifier);
        assert_eq!(signed.actor_type, SignedActorType::Service);
        assert_eq!(signed.actor_id, "flare-message-ingest");
        assert_eq!(signed.tenant_id, "tenant-b");
        assert_eq!(signed.request_id, "req-floor");
        let metadata = request.metadata();
        assert_ne!(
            metadata.get("x-flare-ctx").unwrap(),
            inbound_token.as_str(),
            "the other tenant's signature is not forwarded"
        );
        assert_eq!(metadata.get("x-tenant-id").unwrap(), "tenant-b");
        assert_eq!(metadata.get("x-actor-id").unwrap(), "flare-message-ingest");
        assert!(metadata.get("x-user-id").is_none());
        // 元数据与签名一致：签名优先的服务端入口（SignedFirstContextLayer）照收。
        let verified = verify_signed_context_metadata(metadata, &verifier).unwrap();
        assert_eq!(verified.tenant_id(), Some("tenant-b"));

        // 同租户与没有入站签名（WAL 重放）同样以服务身份签名。
        let (same, _) = signed_user("tenant-b", &verifier);
        let (signer, _) = keys();
        let replay: Ctx = Arc::new(Context::with_request_id("req-wal").with_tenant_id("tenant-b"));
        for ctx in [same, replay] {
            let request = provider(signer.clone())
                .floor_request(&ctx, "tenant-b", "conv-1".into())
                .unwrap();
            let signed = claims(&request, &verifier);
            assert_eq!(signed.actor_type, SignedActorType::Service);
            assert_eq!(signed.tenant_id, "tenant-b");
        }
    }
}
