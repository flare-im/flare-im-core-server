//! 同步会话确保的错误语义：会话服务不答复时回可重试的 ServiceUnavailable，没配会话仓储时是配置错误；
//! 两者经 gRPC 边界分别映射为 UNAVAILABLE 与 INTERNAL。

use std::sync::Arc;
use std::time::Duration;

use flare_im_core_contracts::Ctx;
use flare_im_core_message_pipeline::{ConversationClient, ConversationType};
use flare_im_server_runtime::context::Context;
use flare_im_server_runtime::error::ErrorCode;
use flare_message_ingest::application::handlers::command::{
    ConversationEnsureRequest, ConversationEnsureService,
};
use flare_message_ingest::domain::aggregate::SessionCreationMode;

/// `conversation_ensure.rs` 的 `SYNC_ENSURE_TIMEOUT`：同步模式下等会话服务确保会话的上限。
const SYNC_ENSURE_TIMEOUT: Duration = Duration::from_secs(2);

fn group_request() -> ConversationEnsureRequest {
    ConversationEnsureRequest {
        conversation_id: "grp-1".to_string(),
        conversation_type: ConversationType::Group.as_int(),
        business_type: String::new(),
        participants: vec!["u1".to_string(), "u2".to_string()],
        stored_channel_id: "grp-1".to_string(),
        tenant_id: "tenant-a".to_string(),
    }
}

/// 同步模式下会话服务不答复：2 s 后回可重试的 ServiceUnavailable（摄入 gRPC UNAVAILABLE，
/// 网关 503），走不走单飞缓存都一样，失败不缓存（W13-R2）。以前是 system 错误（INTERNAL，
/// 网关 500）。会话服务是一个只建连、从不答复的回环端口。
#[tokio::test]
async fn sync_ensure_timeout_is_retryable_unavailable() {
    let black_hole = std::net::TcpListener::bind("127.0.0.1:0").expect("bind black hole");
    let address = black_hole.local_addr().expect("black hole address");
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
        .expect("endpoint")
        .connect_lazy();
    let ctx: Ctx = Arc::new(Context::with_request_id("req").with_tenant_id("tenant-a"));
    for cache_capacity in [100, 0] {
        let service = ConversationEnsureService::with_cache(
            Some(Arc::new(ConversationClient::new(channel.clone()))),
            SessionCreationMode::Sync,
            None,
            cache_capacity,
            Duration::from_secs(30),
        );
        let started = std::time::Instant::now();
        let error = tokio::time::timeout(
            Duration::from_secs(10),
            service.ensure_conversation(&ctx, &group_request()),
        )
        .await
        .expect("the ensure timeout fires first")
        .expect_err("the conversation service never answers");
        assert!(
            started.elapsed() >= SYNC_ENSURE_TIMEOUT,
            "cache {cache_capacity}"
        );
        assert_eq!(
            error.code(),
            Some(ErrorCode::ServiceUnavailable),
            "cache {cache_capacity}: {error}"
        );
        assert!(error.is_retryable(), "cache {cache_capacity}: {error}");
        assert_eq!(
            tonic::Status::from(error).code(),
            tonic::Code::Unavailable,
            "cache {cache_capacity}"
        );
    }
    drop(black_hole);
}

/// 同步模式没配会话仓储仍是不可重试的配置错误（INTERNAL，网关 500），不因上面的改动变成 503。
#[tokio::test]
async fn sync_ensure_without_a_repository_is_a_configuration_error() {
    let ctx: Ctx = Arc::new(Context::with_request_id("req").with_tenant_id("tenant-a"));
    for cache_capacity in [100, 0] {
        let service = ConversationEnsureService::with_cache(
            None,
            SessionCreationMode::Sync,
            None,
            cache_capacity,
            Duration::from_secs(30),
        );
        let error = service
            .ensure_conversation(&ctx, &group_request())
            .await
            .expect_err("no repository");
        assert_eq!(
            error.code(),
            Some(ErrorCode::ConfigurationError),
            "cache {cache_capacity}: {error}"
        );
        assert!(!error.is_retryable(), "cache {cache_capacity}: {error}");
        assert_eq!(
            tonic::Status::from(error).code(),
            tonic::Code::Internal,
            "cache {cache_capacity}"
        );
    }
}
