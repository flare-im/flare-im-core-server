//! 同步领域服务（DATA `DataPacket` / `sync_request`）
//!
//! 网关 **零解析**：补全 `device_id` 后透传 [`ISyncPort::forward_sync`]；语义校验与 `SyncRes` 组装全部由 sync-orchestrator 负责。

use std::sync::Arc;

use flare_im_core_contracts::Ctx;
use flare_im_core_service_kit::tenant_runtime::TenantRuntimeCache;
use flare_im_transport::common::ErrorCode;
use flare_im_transport::common::error::{Result, TransportError};
use flare_proto::common::sync::Payload as SyncPayload;
use flare_proto::common::{Sync, SyncRes};

use crate::domain::ports::ISyncPort;
use crate::domain::service::SyncPullLimiter;

pub struct SyncService {
    port: Arc<dyn ISyncPort>,
    pull_limiter: Option<Arc<SyncPullLimiter>>,
    /// 租户投影：`quota.core.sync_pull_qps` 优先于全局 tenant 阈值（0 = 回落）。
    tenant_runtime: TenantRuntimeCache,
}

impl SyncService {
    pub fn new(port: Arc<dyn ISyncPort>) -> Self {
        Self {
            port,
            pull_limiter: None,
            tenant_runtime: TenantRuntimeCache::disabled(),
        }
    }

    pub fn with_pull_limiter(mut self, limiter: Arc<SyncPullLimiter>) -> Self {
        self.pull_limiter = Some(limiter);
        self
    }

    pub fn with_tenant_runtime(mut self, tenant_runtime: TenantRuntimeCache) -> Self {
        self.tenant_runtime = tenant_runtime;
        self
    }

    /// 处理同步：仅连接态补全 → 下游返回 `SyncRes`；传输/RPC 失败返回领域错误。
    pub async fn execute(&self, tx: &Ctx, connection_id: &str, mut sync: Sync) -> Result<SyncRes> {
        if sync.device_id.is_empty() {
            sync.device_id = tx.device_id().map(str::to_string).unwrap_or_default();
        }
        if is_pull_sync(&sync)
            && let Some(limiter) = &self.pull_limiter
        {
            // 拉取限流按连接上下文的租户计配额（认证时已绑定）。缺租户即拒绝，不再记在租户 "0"
            // 的配额上（W12-T）；下游 sync-orchestrator 同样拒绝缺租户的同步。
            let tenant_id = tx
                .tenant_id()
                .filter(|tenant_id| !tenant_id.trim().is_empty())
                .ok_or_else(|| {
                    TransportError::localized(
                        ErrorCode::InvalidParameter,
                        "tenant required to sync",
                    )
                })?;
            let user_id = tx.user_id().unwrap_or(connection_id);
            let tenant_sync_pull_qps = self
                .tenant_runtime
                .core_quota(tenant_id)
                .await
                .sync_pull_qps;
            if !limiter
                .try_acquire(tenant_id, user_id, tenant_sync_pull_qps)
                .await
            {
                return Err(TransportError::localized(
                    ErrorCode::MessageRateLimitExceeded,
                    "sync pull rate limit exceeded",
                ));
            }
        }

        self.port
            .forward_sync(tx, sync)
            .await
            .map_err(crate::error::server_error_to_core)
    }
}

fn is_pull_sync(sync: &Sync) -> bool {
    matches!(
        sync.payload.as_ref(),
        Some(SyncPayload::SingleConversation(_))
            | Some(SyncPayload::MultiConversation(_))
            | Some(SyncPayload::ConversationsIncremental(_))
            | Some(SyncPayload::ConversationsAll(_))
            | Some(SyncPayload::ConversationDetail(_))
            | Some(SyncPayload::QueryEvents(_))
            | Some(SyncPayload::SyncSnapshot(_))
            | Some(SyncPayload::ConversationMaxSeq(_))
            | Some(SyncPayload::Conversations(_))
            | Some(SyncPayload::ConversationParticipants(_))
            | Some(SyncPayload::ConversationUserSettings(_))
            | Some(SyncPayload::UserNotificationSettings(_))
            | Some(SyncPayload::GetUserNotificationSettings(_))
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::domain::service::SyncPullRateLimitConfig;
    use async_trait::async_trait;
    use flare_proto::common::{EventStreamAckSync, SingleConversationSync};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct CountingSyncPort {
        calls: AtomicUsize,
    }

    #[async_trait]
    impl ISyncPort for CountingSyncPort {
        async fn forward_sync(
            &self,
            _tx: &Ctx,
            _sync: Sync,
        ) -> flare_im_server_runtime::error::Result<SyncRes> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(SyncRes::default())
        }
    }

    struct RejectingSyncPort(flare_im_server_runtime::error::ErrorCode);

    #[async_trait]
    impl ISyncPort for RejectingSyncPort {
        async fn forward_sync(
            &self,
            _tx: &Ctx,
            _sync: Sync,
        ) -> flare_im_server_runtime::error::Result<SyncRes> {
            Err(flare_im_server_runtime::error::FlareError::localized(
                self.0,
                "typed sync failure",
            ))
        }
    }

    fn context() -> Ctx {
        Arc::new(
            flare_im_server_runtime::Context::root()
                .with_tenant_id("t1")
                .with_user_id("u1")
                .with_device_id("d1"),
        )
    }

    #[tokio::test]
    async fn sync_forward_preserves_authorization_and_dependency_error_types() {
        use flare_im_server_runtime::error::ErrorCode as ServerCode;
        for (server_code, expected) in [
            (ServerCode::PermissionDenied, ErrorCode::PermissionDenied),
            (
                ServerCode::ServiceUnavailable,
                ErrorCode::ServiceUnavailable,
            ),
            (ServerCode::OperationTimeout, ErrorCode::OperationTimeout),
        ] {
            let service = SyncService::new(Arc::new(RejectingSyncPort(server_code)));
            let error = service
                .execute(&context(), "conn-1", Sync::default())
                .await
                .unwrap_err();
            assert_eq!(error.code(), Some(expected));
            assert_eq!(error.reason(), "typed sync failure");
        }
    }

    #[tokio::test]
    async fn pull_sync_is_rate_limited_before_forwarding() {
        let port = Arc::new(CountingSyncPort::default());
        let sync_port: Arc<dyn ISyncPort> = port.clone();
        let service = SyncService::new(sync_port).with_pull_limiter(Arc::new(
            SyncPullLimiter::new(SyncPullRateLimitConfig {
                enabled: true,
                user_requests_per_second: 1,
                user_burst: 1,
                tenant_requests_per_second: 100,
                tenant_burst: 100,
            }),
        ));
        let sync = Sync {
            device_id: String::new(),
            payload: Some(SyncPayload::SingleConversation(
                SingleConversationSync::default(),
            )),
        };

        service
            .execute(&context(), "conn-1", sync.clone())
            .await
            .expect("first pull should pass");
        let error = service
            .execute(&context(), "conn-1", sync)
            .await
            .expect_err("second pull should be rate limited");

        assert!(error.to_string().contains("sync pull rate limit"));
        assert_eq!(port.calls.load(Ordering::Relaxed), 1);
    }

    /// 拉取同步在上下文缺租户（含空白）时拒绝，不转发、也不占租户 "0" 的配额（W12-T）。
    /// 以前按租户 "0" 计限流后照常转发。
    #[tokio::test]
    async fn pull_sync_without_a_context_tenant_is_rejected_not_counted_as_tenant_zero() {
        let port = Arc::new(CountingSyncPort::default());
        let sync_port: Arc<dyn ISyncPort> = port.clone();
        let service = SyncService::new(sync_port).with_pull_limiter(Arc::new(
            SyncPullLimiter::new(SyncPullRateLimitConfig {
                enabled: true,
                user_requests_per_second: 100,
                user_burst: 100,
                tenant_requests_per_second: 100,
                tenant_burst: 100,
            }),
        ));
        let sync = Sync {
            device_id: String::new(),
            payload: Some(SyncPayload::SingleConversation(
                SingleConversationSync::default(),
            )),
        };
        for ctx in [
            flare_im_server_runtime::Context::root().with_user_id("u1"),
            flare_im_server_runtime::Context::root()
                .with_user_id("u1")
                .with_tenant_id("  "),
        ] {
            let ctx: Ctx = Arc::new(ctx);
            let error = service
                .execute(&ctx, "conn-1", sync.clone())
                .await
                .expect_err("no tenant, no pull");
            assert!(error.to_string().contains("tenant required"), "{error}");
        }
        assert_eq!(port.calls.load(Ordering::Relaxed), 0);

        service
            .execute(&context(), "conn-1", sync)
            .await
            .expect("a pull with a tenant passes");
        assert_eq!(port.calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn event_stream_ack_bypasses_pull_rate_limit() {
        let port = Arc::new(CountingSyncPort::default());
        let sync_port: Arc<dyn ISyncPort> = port.clone();
        let service = SyncService::new(sync_port).with_pull_limiter(Arc::new(
            SyncPullLimiter::new(SyncPullRateLimitConfig {
                enabled: true,
                user_requests_per_second: 1,
                user_burst: 1,
                tenant_requests_per_second: 1,
                tenant_burst: 1,
            }),
        ));
        let sync = Sync {
            device_id: String::new(),
            payload: Some(SyncPayload::EventStreamAck(EventStreamAckSync::default())),
        };

        service
            .execute(&context(), "conn-1", sync.clone())
            .await
            .expect("first ack should pass");
        service
            .execute(&context(), "conn-1", sync)
            .await
            .expect("ack should not consume pull quota");

        assert_eq!(port.calls.load(Ordering::Relaxed), 2);
    }
}
