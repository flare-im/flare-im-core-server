//! 消息发送链路的会话生成服务
//!
//! 提供统一的会话确保能力，被 `MessageIngestHandler` 在上行消息发送主链中使用。
//!
//! ## 设计
//! - 支持同步（gRPC）和异步（事件）两种模式
//! - 幂等性保证：多次调用不会重复创建

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use flare_im_core_contracts::Ctx;
use flare_im_core_message_pipeline::rpc::ConversationRpcClient;
use flare_im_server_runtime::context::Context;
use moka::future::Cache;

use crate::domain::enums::SessionCreationMode;
use crate::domain::repository::ConversationClient;
use flare_im_server_runtime::error::{ErrorCode, FlareError, Result};

/// 同步模式下等会话服务确保会话的上限。
const SYNC_ENSURE_TIMEOUT: Duration = Duration::from_secs(2);

/// 会话生成服务
///
/// ## 职责
/// 1. 确保会话存在（不存在则创建）
/// 2. 支持同步/异步两种模式
pub struct ConversationEnsureService {
    /// 会话仓储（可选，用于同步模式）
    conversation_repository: Option<Arc<ConversationClient>>,
    /// 会话生成模式
    session_creation_mode: SessionCreationMode,
    /// 事件发布器（用于异步模式）
    event_publisher: Option<Arc<dyn ConversationEventPublisher>>,
    /// 高频单聊 ensure 成功缓存，避免每条单聊消息都打 Conversation 服务或 MQ。
    ensure_cache: Option<Cache<String, ()>>,
}

/// 会话事件发布器（用于异步模式）
///
/// ## Rust 2024 兼容性
/// 使用 `Pin<Box<dyn Future>>` 返回类型以支持 `dyn Trait`
pub trait ConversationEventPublisher: Send + Sync {
    /// 发布会话确保事件
    fn publish_conversation_ensure<'a>(
        &'a self,
        conversation_id: &'a str,
        tenant_id: &'a str,
        conversation_type: i32,
        business_type: &'a str,
        participants: Vec<String>,
        stored_channel_id: String,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;
}

/// 会话确保请求
pub struct ConversationEnsureRequest {
    pub conversation_id: String,
    pub conversation_type: i32,
    pub business_type: String,
    pub participants: Vec<String>,
    pub stored_channel_id: String,
    pub tenant_id: String,
}

impl ConversationEnsureService {
    /// 创建会话生成服务
    pub fn new(
        conversation_repository: Option<Arc<ConversationClient>>,
        session_creation_mode: SessionCreationMode,
        event_publisher: Option<Arc<dyn ConversationEventPublisher>>,
    ) -> Self {
        Self::with_cache(
            conversation_repository,
            session_creation_mode,
            event_publisher,
            100_000,
            Duration::from_secs(30),
        )
    }

    pub fn with_cache(
        conversation_repository: Option<Arc<ConversationClient>>,
        session_creation_mode: SessionCreationMode,
        event_publisher: Option<Arc<dyn ConversationEventPublisher>>,
        cache_capacity: u64,
        cache_ttl: Duration,
    ) -> Self {
        let ensure_cache = if cache_capacity == 0 || cache_ttl.is_zero() {
            None
        } else {
            Some(
                Cache::builder()
                    .max_capacity(cache_capacity)
                    .time_to_live(cache_ttl)
                    .build(),
            )
        };
        Self {
            conversation_repository,
            session_creation_mode,
            event_publisher,
            ensure_cache,
        }
    }

    /// 确保会话存在
    ///
    /// ## 策略
    /// - Sync: 同步调用 Conversation 服务，强一致
    /// - Async: 发布 conversation.ensure 事件，最终一致
    ///
    pub async fn ensure_conversation(
        &self,
        ctx: &Ctx,
        request: &ConversationEnsureRequest,
    ) -> Result<()> {
        // 命中缓存即跳过 + **单飞(single-flight)**:同一会话的并发 ensure(大群冷启动时 N 个发送者的
        // 首条消息同时触发建群)合并为一次 CreateConversation,否则 N×O(成员) 的并发建群会击穿管线(万级群实测雪崩)。
        // try_get_with 对同 key 的并发调用只跑一次 init,成功结果按 TTL 缓存;失败不缓存(后续可重试)。
        // 失败原样交回(单飞的各等待方共享同一个 Arc,取出或克隆):错误码决定网关回的状态,
        // 以前包成 system 错误,会话服务的 NOT_FOUND/PERMISSION_DENIED/UNAVAILABLE 都成了 500。
        if let (Some(cache), Some(key)) = (&self.ensure_cache, self.cache_key(request)) {
            return cache
                .try_get_with(key, async {
                    match self.session_creation_mode {
                        SessionCreationMode::Sync => {
                            self.ensure_conversation_sync(ctx, request).await
                        }
                        SessionCreationMode::Async => {
                            self.ensure_conversation_async(ctx, request).await
                        }
                    }
                    .map(|_ensured| ())
                })
                .await
                .map_err(Arc::<FlareError>::unwrap_or_clone);
        }

        match self.session_creation_mode {
            SessionCreationMode::Sync => self.ensure_conversation_sync(ctx, request).await?,
            SessionCreationMode::Async => self.ensure_conversation_async(ctx, request).await?,
        };
        Ok(())
    }

    fn cache_key(&self, request: &ConversationEnsureRequest) -> Option<String> {
        if request.conversation_id.trim().is_empty() {
            return None;
        }
        let mut participants = request.participants.clone();
        participants.retain(|id| !id.trim().is_empty());
        participants.sort();
        participants.dedup();

        if request.conversation_type == flare_proto::common::ConversationType::Single as i32 {
            // 单聊：按参与者对缓存（会话由首消息创建、成员固定）。
            if participants.len() < 2 {
                return None;
            }
            return Some(format!(
                "{}|{}|{}|{}",
                request.tenant_id,
                request.conversation_id,
                request.business_type,
                participants.join(",")
            ));
        }

        // 群/频道等成员制会话：按 conversation_id 缓存 + 单飞。让已存在的群跳过每消息 CreateConversation
        // (其对已存在会话会加载全部成员 = O(成员),是大群发送热路径瓶颈),并让冷启动时的并发建群合并为一次。
        // 注意:带 group_member_ids(member-add)的首条消息也走此 key —— 故成员变更在缓存 TTL 内会被合并/延后
        // (≤TTL)。ad-hoc 用户集合群成员恒定(conversation_id=hash(成员集))不受影响;命名群的成员管理应走
        // 显式成员操作而非每消息携带,TTL 兜底其最终一致。
        Some(format!(
            "grp|{}|{}|{}",
            request.tenant_id, request.conversation_id, request.business_type
        ))
    }

    /// 同步模式：调用 Conversation 服务
    async fn ensure_conversation_sync(
        &self,
        ctx: &Ctx,
        request: &ConversationEnsureRequest,
    ) -> Result<bool> {
        // 没配会话仓储是部署配置错误：重试也不会好，不可重试（网关 500）。
        let Some(conversation_repo) = &self.conversation_repository else {
            tracing::trace!(
                conversation_id = %request.conversation_id,
                "Conversation repository not configured, cannot sync ensure"
            );
            return Err(FlareError::localized(
                ErrorCode::ConfigurationError,
                "conversation repository not configured for sync ensure",
            ));
        };

        // 构建上下文
        let mut ensure_ctx = (**ctx).clone();
        if ensure_ctx.tenant_id().is_none() {
            ensure_ctx = ensure_ctx.with_tenant_id(request.tenant_id.clone());
        }
        if ensure_ctx.request_id().is_empty() {
            use uuid::Uuid;
            let new_request_id = Uuid::new_v4().to_string();
            let trace_id = ensure_ctx.trace_id().to_string();
            ensure_ctx = Context::with_request_id(new_request_id);
            if !trace_id.is_empty() {
                ensure_ctx = ensure_ctx.with_trace_id(trace_id);
            }
            if let Some(t) = ctx.tenant_id() {
                ensure_ctx = ensure_ctx.with_tenant_id(t);
            } else {
                ensure_ctx = ensure_ctx.with_tenant_id(request.tenant_id.clone());
            }
        }

        // 调用会话服务（带超时）
        let ensure_result = tokio::time::timeout(SYNC_ENSURE_TIMEOUT, {
            use crate::domain::model::ConversationType;
            let conversation_type = ConversationType::from_proto(request.conversation_type);

            conversation_repo.ensure_conversation(
                &ensure_ctx,
                &request.conversation_id,
                conversation_type,
                &request.business_type,
                request.participants.clone(),
                request.stored_channel_id.clone(),
            )
        })
        .await;

        match ensure_result {
            Ok(Ok(_)) => {
                tracing::trace!(
                    conversation_id = %request.conversation_id,
                    "Conversation ensured (sync)"
                );
                Ok(true)
            }
            Ok(Err(e)) => {
                tracing::warn!(
                    error = %e,
                    conversation_id = %request.conversation_id,
                    "Failed to ensure conversation (sync), block message send"
                );
                Err(e)
            }
            // 会话服务没在时限内答复与它不可达同属暂时不可用：回可重试的 ServiceUnavailable（摄入
            // gRPC UNAVAILABLE，HTTP 发送 503，调用方带同一 client_msg_id 退避重试），与必需 Hook
            // 超时一致。以前是 system 错误，网关回 500，调用方无从判断能否重试。
            Err(_) => {
                tracing::warn!(
                    conversation_id = %request.conversation_id,
                    timeout_ms = SYNC_ENSURE_TIMEOUT.as_millis() as u64,
                    "Timeout ensuring conversation, block message send"
                );
                Err(FlareError::localized(
                    ErrorCode::ServiceUnavailable,
                    "conversation ensure timed out",
                ))
            }
        }
    }

    /// 异步模式：发布 conversation.ensure 事件
    async fn ensure_conversation_async(
        &self,
        _ctx: &Ctx,
        request: &ConversationEnsureRequest,
    ) -> Result<bool> {
        let Some(publisher) = &self.event_publisher else {
            tracing::trace!(
                conversation_id = %request.conversation_id,
                "Event publisher not configured, skip async ensure"
            );
            return Ok(false);
        };

        if let Err(e) = publisher
            .publish_conversation_ensure(
                &request.conversation_id,
                &request.tenant_id,
                request.conversation_type,
                &request.business_type,
                request.participants.clone(),
                request.stored_channel_id.clone(),
            )
            .await
        {
            tracing::warn!(
                error = %e,
                conversation_id = %request.conversation_id,
                "Failed to publish conversation.ensure event (async), block message send"
            );
            Err(e)
        } else {
            tracing::trace!(
                conversation_id = %request.conversation_id,
                "Published conversation.ensure event (async)"
            );
            Ok(true)
        }
    }
}

/// 辅助函数：从消息构建会话确保请求
pub fn build_conversation_ensure_request_from_message(
    message: &flare_proto::common::Message,
    tenant_id: &str,
) -> ConversationEnsureRequest {
    let mut participants = vec![message.sender_id.clone()];

    // 单聊时，channel_id 是对方 user_id；如果客户端误传成自己，不能创建单人成员会话。
    if message.conversation_type == flare_proto::common::ConversationType::Single as i32
        && !message.channel_id.is_empty()
        && message.channel_id != message.sender_id
    {
        participants.push(message.channel_id.clone());
    }
    if message.conversation_type == flare_proto::common::ConversationType::Group as i32
        && let Some(member_ids) = message.attributes.get("group_member_ids")
    {
        participants.extend(parse_group_member_ids(member_ids));
    }
    participants.retain(|id| !id.trim().is_empty());
    participants.sort();
    participants.dedup();

    let business_type = message
        .attributes
        .get("business_type")
        .cloned()
        .unwrap_or_default();
    let stored_channel_id =
        persisted_conversation_channel_id(message.conversation_type, message.channel_id.as_str());

    ConversationEnsureRequest {
        conversation_id: message.conversation_id.clone(),
        conversation_type: message.conversation_type,
        business_type,
        participants,
        stored_channel_id,
        tenant_id: tenant_id.to_string(),
    }
}

fn parse_group_member_ids(raw: &str) -> Vec<String> {
    raw.split([',', ';', ' ', '\n', '\t'])
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

/// 写入会话表 `channel_id`：单聊须空；群/频道等取消息 `channel_id`
fn persisted_conversation_channel_id(conversation_type: i32, message_channel_id: &str) -> String {
    match flare_proto::common::ConversationType::try_from(conversation_type) {
        Ok(flare_proto::common::ConversationType::Single) => String::new(),
        _ => message_channel_id.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// 每次都返回同一个预置错误、并记下调用次数的会话事件发布器。
    struct ScriptedPublisher {
        failure: FlareError,
        calls: AtomicUsize,
    }

    impl ConversationEventPublisher for ScriptedPublisher {
        fn publish_conversation_ensure<'a>(
            &'a self,
            _conversation_id: &'a str,
            _tenant_id: &'a str,
            _conversation_type: i32,
            _business_type: &'a str,
            _participants: Vec<String>,
            _stored_channel_id: String,
        ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let failure = self.failure.clone();
            Box::pin(async move { Err(failure) })
        }
    }

    fn service(
        failure: FlareError,
        cache_capacity: u64,
    ) -> (ConversationEnsureService, Arc<ScriptedPublisher>) {
        let publisher = Arc::new(ScriptedPublisher {
            failure,
            calls: AtomicUsize::new(0),
        });
        let service = ConversationEnsureService::with_cache(
            None,
            SessionCreationMode::Async,
            Some(publisher.clone()),
            cache_capacity,
            Duration::from_secs(30),
        );
        (service, publisher)
    }

    fn group_request() -> ConversationEnsureRequest {
        ConversationEnsureRequest {
            conversation_id: "grp-1".to_string(),
            conversation_type: flare_proto::common::ConversationType::Group as i32,
            business_type: String::new(),
            participants: vec!["u1".to_string(), "u2".to_string()],
            stored_channel_id: "grp-1".to_string(),
            tenant_id: "tenant-a".to_string(),
        }
    }

    /// 经单飞缓存的会话确保失败时保留原错误分类（W12-R）：修复前包成 system 错误，错误码丢失，
    /// 网关只能回 500。与不走缓存的路径结果一致；失败不缓存，下一次照常重试。
    #[tokio::test]
    async fn cached_ensure_failures_keep_their_error_code() {
        let ctx: Ctx = Arc::new(Context::with_request_id("req").with_tenant_id("tenant-a"));
        for code in [
            ErrorCode::ServiceUnavailable,
            ErrorCode::PermissionDenied,
            ErrorCode::InvalidParameter,
        ] {
            for cache_capacity in [100, 0] {
                let (service, publisher) =
                    service(FlareError::localized(code, "ensure failed"), cache_capacity);
                for attempt in 1..=2 {
                    let error = service
                        .ensure_conversation(&ctx, &group_request())
                        .await
                        .expect_err("publisher fails");
                    assert_eq!(error.code(), Some(code), "cache {cache_capacity}: {error}");
                    assert_eq!(error.reason(), "ensure failed");
                    assert_eq!(publisher.calls.load(Ordering::SeqCst), attempt);
                }
            }
        }

        let (service, _) = service(FlareError::system("broker closed"), 100);
        let error = service
            .ensure_conversation(&ctx, &group_request())
            .await
            .expect_err("publisher fails");
        assert!(matches!(error, FlareError::System(ref reason) if reason == "broker closed"));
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
}
