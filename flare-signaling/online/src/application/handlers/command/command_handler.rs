//! 命令处理器（编排层）- 轻量级，只负责编排领域服务

use std::sync::Arc;

use flare_im_server_runtime::context::Context;
use flare_im_server_runtime::error::{ErrorCode, Result, map_infra_error};
use tracing::{instrument, warn};

use crate::application::commands::{
    HeartbeatCommand, LoginCommand, LogoutCommand, ReportDeviceStateCommand,
};
use crate::application::handlers::command::{OnlineStatusService, SubscriptionService};
use crate::domain::aggregate::{LoginOutcome, OnlineStatusRecord};
use crate::domain::ports::presence::{PresenceChangeEvent, PresencePublisher, UserPresenceChange};
use crate::domain::write_repo::{SubscriptionRepository, kick_reason};

/// 在线状态命令处理器（编排层）
pub struct OnlineCommandHandler<CR, SR, PP>
where
    CR: crate::domain::write_repo::ConversationRepository + Send + Sync,
    SR: SubscriptionRepository + Send + Sync,
    PP: PresencePublisher + Send + Sync,
{
    online_domain_service: Arc<OnlineStatusService<CR>>,
    subscription_domain_service: Arc<SubscriptionService<SR, PP>>,
}

impl<CR, SR, PP> OnlineCommandHandler<CR, SR, PP>
where
    CR: crate::domain::write_repo::ConversationRepository + Send + Sync,
    SR: SubscriptionRepository + Send + Sync,
    PP: PresencePublisher + Send + Sync,
{
    pub fn new(
        online_domain_service: Arc<OnlineStatusService<CR>>,
        subscription_domain_service: Arc<SubscriptionService<SR, PP>>,
    ) -> Self {
        Self {
            online_domain_service,
            subscription_domain_service,
        }
    }

    /// 处理登录命令
    // Record only identifying fields, never the command as a whole.
    #[instrument(
        skip_all,
        fields(user_id = %command.attempt.user_id, device_id = %command.attempt.device_id)
    )]
    pub async fn handle_login(&self, ctx: &Context, command: LoginCommand) -> Result<LoginOutcome> {
        let attempt = command.attempt;
        let outcome = self
            .online_domain_service
            .login(ctx, attempt.clone())
            .await
            .map_err(login_error)?;

        if !attempt.user_id.trim().is_empty() {
            let status = OnlineStatusRecord {
                online: true,
                server_id: attempt.server_id,
                gateway_id: Some(attempt.gateway_id.unwrap_or_default()),
                cluster_id: None,
                last_seen: Some(chrono::Utc::now()),
                device_id: Some(attempt.device_id),
                device_platform: Some(attempt.device_platform),
            };
            self.publish_presence(ctx, &attempt.user_id, status, "login")
                .await;
        }
        Ok(outcome)
    }

    /// 处理登出命令
    #[instrument(
        skip_all,
        fields(user_id = %command.user_id, conversation_id = %command.conversation_id)
    )]
    pub async fn handle_logout(&self, ctx: &Context, command: LogoutCommand) -> Result<()> {
        self.disconnect(ctx, command, "logout").await
    }

    /// 连接所在网关已宕机（租约缺失）：由清扫器代替网关注销这条连接。与正常断开同一路径——
    /// 移除会话、发布 presence 快照（用户没有别的连接时即离线事件），只是原因标为 `gateway_lost`。
    #[instrument(
        skip_all,
        fields(user_id = %command.user_id, conversation_id = %command.conversation_id)
    )]
    pub async fn handle_gateway_lost(&self, ctx: &Context, command: LogoutCommand) -> Result<()> {
        self.disconnect(ctx, command, "gateway_lost").await
    }

    async fn disconnect(&self, ctx: &Context, command: LogoutCommand, reason: &str) -> Result<()> {
        self.online_domain_service
            .logout(ctx, &command.user_id, &command.conversation_id)
            .await
            .map_err(|e| map_infra_error(e, ErrorCode::InternalError, "Failed to logout"))?;

        self.publish_presence_snapshot(ctx, &command.user_id, reason)
            .await;
        Ok(())
    }

    /// 处理心跳命令
    #[instrument(
        skip_all,
        fields(conversation_id = %command.conversation_id, user_id = %command.user_id)
    )]
    pub async fn handle_heartbeat(&self, ctx: &Context, command: HeartbeatCommand) -> Result<()> {
        self.online_domain_service
            .heartbeat(
                ctx,
                &command.conversation_id,
                &command.user_id,
                command.quality,
            )
            .await
            .map_err(|e| map_infra_error(e, ErrorCode::InternalError, "Failed to heartbeat"))
    }

    /// 处理设备状态上报命令；返回会话是否还在。
    #[instrument(
        skip_all,
        fields(conversation_id = %command.conversation_id, user_id = %command.user_id)
    )]
    pub async fn handle_report_device_state(
        &self,
        ctx: &Context,
        command: ReportDeviceStateCommand,
    ) -> Result<bool> {
        self.online_domain_service
            .report_device_state(
                ctx,
                &command.user_id,
                &command.conversation_id,
                command.update,
            )
            .await
            .map_err(|e| {
                map_infra_error(e, ErrorCode::InternalError, "Failed to report device state")
            })
    }

    async fn publish_presence_snapshot(&self, ctx: &Context, user_id: &str, reason: &str) {
        let user_id = user_id.trim();
        if user_id.is_empty() {
            return;
        }
        let status = match self
            .online_domain_service
            .get_online_status(ctx, &[user_id.to_string()])
            .await
        {
            Ok(mut statuses) => statuses.remove(user_id),
            Err(err) => {
                warn!(%err, user_id = %user_id, "query presence snapshot after logout failed");
                None
            }
        }
        .unwrap_or_else(|| OnlineStatusRecord {
            last_seen: Some(chrono::Utc::now()),
            ..OnlineStatusRecord::offline()
        });
        self.publish_presence(ctx, user_id, status, reason).await;
    }

    /// 发布一条在线状态事件与对应的上下线简报；发布失败只记日志。
    async fn publish_presence(
        &self,
        ctx: &Context,
        user_id: &str,
        status: OnlineStatusRecord,
        reason: &str,
    ) {
        let Some(tenant_id) = ctx.tenant_id() else {
            return;
        };
        let occurred_at = chrono::Utc::now();
        let user_presence = UserPresenceChange {
            user_id: user_id.to_string(),
            is_online: status.online,
            device_id: status.device_id.clone().unwrap_or_default(),
            occurred_at,
        };
        let presence = PresenceChangeEvent {
            user_id: user_id.to_string(),
            status,
            occurred_at,
            conflict_action: None,
            reason: Some(reason.to_string()),
        };
        if let Err(err) = self
            .subscription_domain_service
            .publish_presence_event(tenant_id, presence)
            .await
        {
            warn!(%err, user_id = %user_id, reason, "publish presence event failed");
        }
        if let Err(err) = self
            .subscription_domain_service
            .publish_user_presence_event(tenant_id, user_presence)
            .await
        {
            warn!(%err, user_id = %user_id, reason, "publish user presence event failed");
        }
    }
}

/// 登录失败的对外错误。租户闸门的拒绝（`PermissionDenied` + `TENANT_UNAVAILABLE`）是确定的业务
/// 结论，原样交给网关，网关据此告诉客户端租户不可用；其余错误仍按内部错误上报，明细放进 details。
fn login_error(
    error: flare_im_server_runtime::error::FlareError,
) -> flare_im_server_runtime::error::FlareError {
    if error.code() == Some(ErrorCode::PermissionDenied)
        && error.reason() == kick_reason::TENANT_UNAVAILABLE
    {
        return error;
    }
    map_infra_error(error, ErrorCode::InternalError, "Failed to login")
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::application::handlers::command::online_status_service::NoopConversationRepository;
    use crate::domain::aggregate::DeviceConflictStrategy;
    use crate::domain::aggregate::LoginAttempt;

    struct NoopSubscriptions;

    impl SubscriptionRepository for NoopSubscriptions {
        async fn add_subscription(&self, _: &str, _: String, _: String) -> Result<()> {
            Ok(())
        }
        async fn remove_subscription(&self, _: &Context, _: &[String]) -> Result<()> {
            Ok(())
        }
        async fn get_user_subscriptions(
            &self,
            _: &Context,
        ) -> Result<Vec<(String, HashMap<String, String>)>> {
            Ok(Vec::new())
        }
        async fn get_topic_subscribers(&self, _: &str, _: &str) -> Result<Vec<String>> {
            Ok(Vec::new())
        }
    }

    struct NoopPresence;

    impl PresencePublisher for NoopPresence {
        async fn publish_presence_event(&self, _: &str, _: PresenceChangeEvent) -> Result<()> {
            Ok(())
        }
        async fn publish_user_presence_event(&self, _: &str, _: UserPresenceChange) -> Result<()> {
            Ok(())
        }
    }

    /// 租户闸门的拒绝原样交给网关（PERMISSION_DENIED，reason `TENANT_UNAVAILABLE`）；
    /// 其余登录失败仍折叠成内部错误，不把领域错误码带出去。
    #[test]
    fn only_the_tenant_rejection_keeps_its_code_and_reason() {
        let tenant = login_error(flare_im_server_runtime::flare_err!(
            ErrorCode::PermissionDenied,
            kick_reason::TENANT_UNAVAILABLE
        ));
        assert_eq!(tenant.code(), Some(ErrorCode::PermissionDenied));
        assert_eq!(tenant.reason(), kick_reason::TENANT_UNAVAILABLE);

        for other in [
            flare_im_server_runtime::flare_err!(
                ErrorCode::PermissionDenied,
                "verified tenant is required"
            ),
            flare_im_server_runtime::flare_err!(
                ErrorCode::InvalidParameter,
                "device_id is required"
            ),
        ] {
            let mapped = login_error(other);
            assert_eq!(mapped.code(), Some(ErrorCode::InternalError));
            assert_eq!(mapped.reason(), "Failed to login");
        }
    }

    /// 投影库读不到（如 PG 抖动）时登记失败，但交给网关的不是租户拒绝：错误码既不是
    /// PERMISSION_DENIED 也不带 `TENANT_UNAVAILABLE`，网关按「Online 不可用」处理，客户端照常重连，
    /// 而不是收到终止会话的 KICKED `TENANT_UNAVAILABLE`。
    #[tokio::test]
    async fn a_projection_outage_reaches_the_gateway_as_a_transient_failure() {
        use flare_im_core_contracts::domain::tenant::TenantRuntimeSnapshot;
        use flare_im_core_service_kit::tenant_runtime::{
            TenantAccessPolicy, TenantRuntimeCache, TenantRuntimeCacheOptions, TenantRuntimeSource,
        };

        struct UnreachableProjection;

        #[async_trait::async_trait]
        impl TenantRuntimeSource for UnreachableProjection {
            async fn load(
                &self,
                _tenant_id: &str,
            ) -> std::result::Result<Option<TenantRuntimeSnapshot>, String> {
                Err("connection refused".to_string())
            }
        }

        let handler = OnlineCommandHandler::new(
            Arc::new(
                OnlineStatusService::<_>::new(
                    Arc::new(NoopConversationRepository),
                    "gateway-test".to_string(),
                )
                .with_tenant_runtime(
                    TenantRuntimeCache::with_source(
                        Arc::new(UnreachableProjection),
                        TenantRuntimeCacheOptions::default(),
                    ),
                    TenantAccessPolicy::Lenient,
                    0,
                ),
            ),
            Arc::new(SubscriptionService::new(
                Arc::new(NoopSubscriptions),
                Arc::new(NoopPresence),
            )),
        );
        let ctx = Context::root()
            .with_tenant_id("tenant-a")
            .with_user_id("alice");
        let attempt = LoginAttempt {
            user_id: "alice".to_string(),
            device_id: "device-a".to_string(),
            device_platform: "web".to_string(),
            conflict_strategy: Some(DeviceConflictStrategy::Coexist),
            gateway_connection_id: Some("conn-a".to_string()),
            ..Default::default()
        };

        let error = handler
            .handle_login(&ctx, LoginCommand { attempt })
            .await
            .expect_err("login must fail closed while the projection is unreachable");

        assert_ne!(error.code(), Some(ErrorCode::PermissionDenied), "{error:?}");
        assert_ne!(error.reason(), kick_reason::TENANT_UNAVAILABLE, "{error:?}");
    }
}
