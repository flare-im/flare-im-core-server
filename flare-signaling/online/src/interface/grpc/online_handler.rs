//! OnlineService gRPC 适配（`interface::grpc`）
//!
//! 仅将请求映射为命令/查询并编排 `application::handlers`，不直连领域或基础设施实现。

use std::sync::Arc;

use flare_grpc_proto::signaling::online::*;
use prost_types::Timestamp;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

use flare_im_core_service_kit::control_auth::{
    PlatformActorKind, PlatformAssertionVerifier, require_platform_assertion,
};
use flare_im_core_service_kit::staff_context::{VerifiedStaff, require_staff, require_staff_any};
use flare_im_server_runtime::auth::core_admin::permission::{TENANT_KICK, USERS_KICK, USERS_READ};
use flare_im_server_runtime::auth::{SignedActorType, SignedContextClaims, SignedContextVerifier};
use flare_im_server_runtime::context::Ctx;
use flare_im_server_runtime::error::grpc::IntoGrpc;
use flare_im_server_runtime::flare_err;
use flare_im_server_runtime::grpc::middleware::signed_context::{
    VerifiedContext, verify_signed_context_metadata,
};

use crate::application::commands::{
    HeartbeatCommand, LoginCommand, LogoutCommand, ReportDeviceStateCommand,
};
use crate::application::queries::GetOnlineStatusQuery;
use flare_im_core_service_kit::audit_effects::durable::StaffAudit;
use flare_im_core_service_kit::trusted_integration::TrustedIntegrationPrincipals;

use crate::application::handlers::{
    OnlineCommandHandler, OnlinePresenceWatcherHandler, OnlineQueryHandler, OnlineUserHandler,
};
use crate::domain::repository::{
    ConversationRepository, PresencePublisher, PresenceWatcher, SubscriptionRepository,
};

pub struct OnlineHandler<CR, SR, PP, PW>
where
    CR: ConversationRepository + Send + Sync,
    SR: SubscriptionRepository + Send + Sync,
    PP: PresencePublisher + Send + Sync,
    PW: PresenceWatcher + Send + Sync,
{
    command_handler: Arc<OnlineCommandHandler<CR, SR, PP>>,
    query_handler: Arc<OnlineQueryHandler<CR>>,
    user_handler: Arc<OnlineUserHandler<CR>>,
    presence_watcher_handler: Arc<OnlinePresenceWatcherHandler<PW>>,
    /// 平台公钥（`FLARE_CORE_PLATFORM_PUBLIC_KEY`）：只验 `KickTenant` 的调度器断言。
    control_verifier: Option<PlatformAssertionVerifier>,
    /// Cell 公钥集：用户态 RPC 的签名上下文。
    identity_verifier: Option<SignedContextVerifier>,
    /// Cell 公钥集，Staff 钉死 `kid=gateway`：admin-gateway 转发的员工上下文。
    staff_verifier: Option<SignedContextVerifier>,
    tenant_kick_fence: Option<flare_im_core_service_kit::tenant_kick_fence::TenantKickFence>,
    /// 部署信任的业务集成服务身份：只有它们能吊销身份会话。
    trusted_integrations: TrustedIntegrationPrincipals,
}

impl<CR, SR, PP, PW> Clone for OnlineHandler<CR, SR, PP, PW>
where
    CR: ConversationRepository + Send + Sync,
    SR: SubscriptionRepository + Send + Sync,
    PP: PresencePublisher + Send + Sync,
    PW: PresenceWatcher + Send + Sync,
{
    fn clone(&self) -> Self {
        Self {
            command_handler: self.command_handler.clone(),
            query_handler: self.query_handler.clone(),
            user_handler: self.user_handler.clone(),
            presence_watcher_handler: self.presence_watcher_handler.clone(),
            control_verifier: self.control_verifier.clone(),
            identity_verifier: self.identity_verifier.clone(),
            staff_verifier: self.staff_verifier.clone(),
            tenant_kick_fence: self.tenant_kick_fence.clone(),
            trusted_integrations: self.trusted_integrations.clone(),
        }
    }
}

impl<CR, SR, PP, PW> OnlineHandler<CR, SR, PP, PW>
where
    CR: ConversationRepository + Send + Sync,
    SR: SubscriptionRepository + Send + Sync,
    PP: PresencePublisher + Send + Sync,
    PW: PresenceWatcher + Send + Sync,
{
    pub fn new(
        command_handler: Arc<OnlineCommandHandler<CR, SR, PP>>,
        query_handler: Arc<OnlineQueryHandler<CR>>,
        user_handler: Arc<OnlineUserHandler<CR>>,
        presence_watcher_handler: Arc<OnlinePresenceWatcherHandler<PW>>,
    ) -> Self {
        Self {
            command_handler,
            query_handler,
            user_handler,
            presence_watcher_handler,
            control_verifier: None,
            identity_verifier: None,
            staff_verifier: None,
            tenant_kick_fence: None,
            trusted_integrations: TrustedIntegrationPrincipals::default(),
        }
    }

    pub fn with_control_verifier(mut self, verifier: Option<PlatformAssertionVerifier>) -> Self {
        self.control_verifier = verifier;
        self
    }

    pub fn with_tenant_kick_fence(
        mut self,
        fence: Option<flare_im_core_service_kit::tenant_kick_fence::TenantKickFence>,
    ) -> Self {
        self.tenant_kick_fence = fence;
        self
    }

    pub fn with_identity_verifier(mut self, verifier: Option<SignedContextVerifier>) -> Self {
        self.identity_verifier = verifier;
        self
    }

    pub fn with_staff_verifier(mut self, verifier: Option<SignedContextVerifier>) -> Self {
        self.staff_verifier = verifier;
        self
    }

    pub fn with_trusted_integrations(mut self, trusted: TrustedIntegrationPrincipals) -> Self {
        self.trusted_integrations = trusted;
        self
    }

    fn verified_identity<T>(
        &self,
        request: &Request<T>,
    ) -> Result<(Ctx, SignedContextClaims), Status> {
        let verifier = self
            .identity_verifier
            .as_ref()
            .ok_or_else(|| Status::unavailable("online identity verifier not configured"))?;
        let ctx = verify_signed_context_metadata(request.metadata(), verifier)?;
        let claims = ctx
            .get_data::<VerifiedContext>()
            .and_then(|marker| marker.claims())
            .cloned()
            .ok_or_else(|| Status::unauthenticated("online identity required"))?;
        if claims.tenant_id
            != flare_im_core_contracts::utils::normalize_tenant_id(&claims.tenant_id)
        {
            return Err(Status::permission_denied("non-canonical online tenant"));
        }
        Ok((ctx, claims))
    }

    fn require_user(claims: &SignedContextClaims, user_id: &str) -> Result<(), Status> {
        if claims.actor_type != SignedActorType::User || claims.actor_id != user_id {
            return Err(Status::permission_denied("online user identity mismatch"));
        }
        Ok(())
    }

    fn require_query_actor(claims: &SignedContextClaims) -> Result<(), Status> {
        if claims.actor_type == SignedActorType::User
            || (claims.actor_type == SignedActorType::Service
                && matches!(
                    claims.actor_id.as_str(),
                    "flare-push-server" | "flare-push-worker"
                ))
        {
            return Ok(());
        }
        Err(Status::permission_denied(
            "online query actor not permitted",
        ))
    }

    pub async fn handle_login(
        &self,
        request: Request<LoginRequest>,
    ) -> Result<Response<LoginResponse>, Status> {
        let (ctx, claims) = self.verified_identity(&request)?;
        Self::require_user(&claims, &request.get_ref().user_id)?;
        if claims.credential_id.as_deref() != Some("signaling-gateway")
            || request
                .get_ref()
                .metadata
                .get("connection_id")
                .map(String::as_str)
                != Some(claims.request_id.as_str())
        {
            return Err(Status::permission_denied(
                "authenticated signaling connection required for Online login",
            ));
        }
        if request
            .get_ref()
            .metadata
            .get("identity_session_id")
            .map(String::as_str)
            != claims.session_id.as_deref()
        {
            return Err(Status::permission_denied(
                "authenticated identity session mismatch",
            ));
        }
        if request
            .get_ref()
            .metadata
            .get("tenant_id")
            .is_some_and(|tenant| tenant != &claims.tenant_id)
            || request
                .get_ref()
                .metadata
                .get("x-tenant-id")
                .is_some_and(|tenant| tenant != &claims.tenant_id)
        {
            return Err(Status::permission_denied("online login tenant mismatch"));
        }
        let command = LoginCommand {
            request: request.into_inner(),
            ctx: ctx.as_ref().clone(),
        };
        let response = self
            .command_handler
            .handle_login(&ctx, command)
            .await
            .into_grpc()?;
        Ok(Response::new(response))
    }

    pub async fn handle_logout(
        &self,
        request: Request<LogoutRequest>,
    ) -> Result<Response<LogoutResponse>, Status> {
        let (ctx, claims) = self.verified_identity(&request)?;
        Self::require_user(&claims, &request.get_ref().user_id)?;
        let command = LogoutCommand {
            request: request.into_inner(),
            ctx: ctx.as_ref().clone(),
        };
        let response = self
            .command_handler
            .handle_logout(&ctx, command)
            .await
            .into_grpc()?;
        Ok(Response::new(response))
    }

    pub async fn handle_heartbeat(
        &self,
        request: Request<HeartbeatRequest>,
    ) -> Result<Response<HeartbeatResponse>, Status> {
        let (ctx, claims) = self.verified_identity(&request)?;
        Self::require_user(&claims, &request.get_ref().user_id)?;
        let command = HeartbeatCommand {
            request: request.into_inner(),
            ctx: ctx.as_ref().clone(),
        };
        let response = self
            .command_handler
            .handle_heartbeat(&ctx, command)
            .await
            .into_grpc()?;
        Ok(Response::new(response))
    }

    /// 设备状态上报：与心跳同一个调用方（网关替这位用户签的上下文）、同一个租户边界，
    /// 租户取自签名。
    pub async fn handle_report_device_state(
        &self,
        request: Request<ReportDeviceStateRequest>,
    ) -> Result<Response<ReportDeviceStateResponse>, Status> {
        let (ctx, claims) = self.verified_identity(&request)?;
        Self::require_user(&claims, &request.get_ref().user_id)?;
        let command = ReportDeviceStateCommand {
            request: request.into_inner(),
            ctx: ctx.as_ref().clone(),
        };
        let response = self
            .command_handler
            .handle_report_device_state(&ctx, command)
            .await
            .into_grpc()?;
        Ok(Response::new(response))
    }

    pub async fn handle_get_online_status(
        &self,
        request: Request<GetOnlineStatusRequest>,
    ) -> Result<Response<GetOnlineStatusResponse>, Status> {
        let (_, claims) = self.verified_identity(&request)?;
        Self::require_query_actor(&claims)?;
        let query = GetOnlineStatusQuery {
            request: request.into_inner(),
        };
        let response = self
            .query_handler
            .get_online_status(&claims.tenant_id, query)
            .await
            .into_grpc()?;
        Ok(Response::new(response))
    }

    pub async fn handle_watch_presence(
        &self,
        request: Request<WatchPresenceRequest>,
    ) -> Result<Response<ReceiverStream<Result<PresenceEvent, Status>>>, Status> {
        let (_, claims) = self.verified_identity(&request)?;
        Self::require_query_actor(&claims)?;
        let req = request.into_inner();
        let user_ids = req.user_ids;

        if user_ids.is_empty() {
            return Err(flare_err!(
                flare_im_server_runtime::error::ErrorCode::InvalidParameter,
                "user_ids is empty"
            )
            .into());
        }

        let mut receiver = self
            .presence_watcher_handler
            .watch_presence(&claims.tenant_id, &user_ids)
            .await
            .into_grpc()?;

        let (stream_tx, stream_rx) = mpsc::channel(100);

        tokio::spawn(async move {
            loop {
                match receiver.recv().await {
                    Some(Ok(event)) => {
                        let presence_event = PresenceEvent {
                            user_id: event.user_id,
                            status: Some(OnlineStatus {
                                online: event.status.online,
                                server_id: event.status.server_id,
                                cluster_id: event.status.cluster_id.unwrap_or_default(),
                                last_seen: event.status.last_seen.as_ref().map(|dt| Timestamp {
                                    seconds: dt.timestamp(),
                                    nanos: dt.timestamp_subsec_nanos() as i32,
                                }),
                                device_id: event.status.device_id.unwrap_or_default(),
                                device_platform: event.status.device_platform.unwrap_or_default(),
                                gateway_id: event.status.gateway_id.unwrap_or_default(),
                            }),
                            occurred_at: Some(Timestamp {
                                seconds: event.occurred_at.timestamp(),
                                nanos: event.occurred_at.timestamp_subsec_nanos() as i32,
                            }),
                            conflict_action: event.conflict_action.unwrap_or(0),
                            reason: event.reason.unwrap_or_default(),
                        };

                        if stream_tx.send(Ok(presence_event)).await.is_err() {
                            break;
                        }
                    }
                    Some(Err(err)) => {
                        let _ = stream_tx
                            .send(Err(Status::internal(format!(
                                "presence watcher failed: {err}"
                            ))))
                            .await;
                        break;
                    }
                    None => break,
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(stream_rx)))
    }

    pub async fn handle_get_user_presence(
        &self,
        request: Request<GetUserPresenceRequest>,
    ) -> Result<Response<GetUserPresenceResponse>, Status> {
        let (_, claims) = self.verified_identity(&request)?;
        Self::require_query_actor(&claims)?;
        let response = self
            .user_handler
            .get_user_presence(&claims.tenant_id, request.into_inner())
            .await
            .into_grpc()?;
        Ok(Response::new(response))
    }

    pub async fn handle_batch_get_user_presence(
        &self,
        request: Request<BatchGetUserPresenceRequest>,
    ) -> Result<Response<BatchGetUserPresenceResponse>, Status> {
        let (_, claims) = self.verified_identity(&request)?;
        Self::require_query_actor(&claims)?;
        let response = self
            .user_handler
            .batch_get_user_presence(&claims.tenant_id, request.into_inner())
            .await
            .into_grpc()?;
        Ok(Response::new(response))
    }

    pub async fn handle_subscribe_user_presence(
        &self,
        request: Request<SubscribeUserPresenceRequest>,
    ) -> Result<Response<ReceiverStream<Result<UserPresenceEvent, Status>>>, Status> {
        let (_, claims) = self.verified_identity(&request)?;
        Self::require_query_actor(&claims)?;
        let req = request.into_inner();
        let user_ids = req.user_ids;

        if user_ids.is_empty() {
            return Err(flare_err!(
                flare_im_server_runtime::error::ErrorCode::InvalidParameter,
                "user_ids is empty"
            )
            .into());
        }

        let mut receiver = self
            .presence_watcher_handler
            .watch_presence(&claims.tenant_id, &user_ids)
            .await
            .into_grpc()?;

        let (stream_tx, stream_rx) = mpsc::channel(100);

        tokio::spawn(async move {
            loop {
                match receiver.recv().await {
                    Some(Ok(event)) => {
                        let presence_event = UserPresenceEvent {
                            user_id: event.user_id.clone(),
                            is_online: event.status.online,
                            device_id: event.status.device_id.unwrap_or_default(),
                            timestamp: Some(Timestamp {
                                seconds: event.occurred_at.timestamp(),
                                nanos: event.occurred_at.timestamp_subsec_nanos() as i32,
                            }),
                        };

                        if stream_tx.send(Ok(presence_event)).await.is_err() {
                            break;
                        }
                    }
                    Some(Err(err)) => {
                        let _ = stream_tx
                            .send(Err(Status::internal(format!(
                                "presence watcher failed: {err}"
                            ))))
                            .await;
                        break;
                    }
                    None => break,
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(stream_rx)))
    }

    pub async fn handle_list_user_devices(
        &self,
        request: Request<ListUserDevicesRequest>,
    ) -> Result<Response<ListUserDevicesResponse>, Status> {
        let (_, claims) = self.verified_identity(&request)?;
        if claims.actor_type == SignedActorType::User {
            Self::require_user(&claims, &request.get_ref().user_id)?;
        } else if claims.actor_type != SignedActorType::Service
            || claims.actor_id != "flare-push-worker"
        {
            return Err(Status::permission_denied("device list actor not permitted"));
        }
        let response = self
            .user_handler
            .list_user_devices(&claims.tenant_id, request.into_inner())
            .await
            .into_grpc()?;
        Ok(Response::new(response))
    }

    /// 管理员分支：只认 admin-gateway 原样转发的 Staff `x-flare-ctx`（网关 admin 分区签，
    /// `kid=gateway`），按 RPC 族复核签名里的权限码；租户取自签名。
    fn staff<T>(&self, request: &Request<T>, permission: &str) -> Result<VerifiedStaff, Status> {
        let verifier = self
            .staff_verifier
            .as_ref()
            .ok_or_else(|| Status::unauthenticated("staff context verifier not configured"))?;
        require_staff(request, verifier, permission)
    }

    /// [`Self::staff`] admitting any of `codes`.
    fn staff_any<T>(&self, request: &Request<T>, codes: &[&str]) -> Result<VerifiedStaff, Status> {
        let verifier = self
            .staff_verifier
            .as_ref()
            .ok_or_else(|| Status::unauthenticated("staff context verifier not configured"))?;
        require_staff_any(request, verifier, codes)
    }

    fn require_admin_user_id(user_id: &str) -> Result<(), Status> {
        if user_id.trim().is_empty() || user_id.trim() != user_id {
            return Err(Status::invalid_argument("user_id required"));
        }
        Ok(())
    }

    pub async fn handle_admin_list_user_devices(
        &self,
        request: Request<AdminListUserDevicesRequest>,
    ) -> Result<Response<ListUserDevicesResponse>, Status> {
        // 设备列表既是只读查询（`core:users:read`），也是整用户踢线（`core:users:kick`）的
        // 第一步：admin-gateway 先列设备再逐台 KickDevice，转发的是同一个 kick 上下文。
        let staff = self.staff_any(&request, &[USERS_READ, USERS_KICK])?;
        let user_id = request.into_inner().user_id;
        Self::require_admin_user_id(&user_id)?;
        tracing::info!(actor_id = %staff.actor_id, tenant_id = %staff.tenant_id, request_id = %staff.request_id, "admin list_user_devices");
        let response = self
            .user_handler
            .list_user_devices(&staff.tenant_id, ListUserDevicesRequest { user_id })
            .await
            .into_grpc()?;
        Ok(Response::new(response))
    }

    pub async fn handle_admin_get_user_presence(
        &self,
        request: Request<AdminGetUserPresenceRequest>,
    ) -> Result<Response<GetUserPresenceResponse>, Status> {
        let staff = self.staff(&request, USERS_READ)?;
        let user_id = request.into_inner().user_id;
        Self::require_admin_user_id(&user_id)?;
        tracing::info!(actor_id = %staff.actor_id, tenant_id = %staff.tenant_id, request_id = %staff.request_id, "admin get_user_presence");
        let response = self
            .user_handler
            .get_user_presence(&staff.tenant_id, GetUserPresenceRequest { user_id })
            .await
            .into_grpc()?;
        Ok(Response::new(response))
    }

    pub async fn handle_kick_device(
        &self,
        request: Request<KickDeviceRequest>,
    ) -> Result<Response<KickDeviceResponse>, Status> {
        // admin-gateway 转发的 Staff 上下文（`core:users:kick`）；租户取自签名，会话须属于它。
        let staff = self.staff(&request, USERS_KICK)?;
        tracing::info!(actor_id = %staff.actor_id, tenant_id = %staff.tenant_id, request_id = %staff.request_id, "staff kick_device authorized");
        let response = self
            .user_handler
            .kick_device(request.into_inner(), &staff.tenant_id)
            .staff_audit(&staff.ctx, "signaling-online")
            .await
            .into_grpc()?;
        Ok(Response::new(response))
    }

    pub async fn handle_self_kick_device(
        &self,
        request: Request<KickDeviceRequest>,
    ) -> Result<Response<KickDeviceResponse>, Status> {
        let (_, claims) = self.verified_identity(&request)?;
        Self::require_user(&claims, &request.get_ref().user_id)?;
        let response = self
            .user_handler
            .kick_device(request.into_inner(), &claims.tenant_id)
            .await
            .into_grpc()?;
        Ok(Response::new(response))
    }

    pub async fn handle_kick_tenant(
        &self,
        request: Request<KickTenantRequest>,
    ) -> Result<Response<KickTenantResponse>, Status> {
        // 两条分支：admin-gateway 转发的 Staff 上下文（`core:tenant:kick`，签名租户须等于请求
        // 租户），或平台调度器的控制断言（`FLARE_CORE_PLATFORM_PUBLIC_KEY`，租户须等于请求租户）。
        // 带 `x-flare-ctx` 的调用走 Staff 分支，否则走调度器分支；两边各自 fail closed。
        let tenant_id = request.get_ref().tenant_id.clone();
        let mut audit_ctx = None;
        if request.metadata().contains_key("x-flare-ctx") {
            let staff = self.staff(&request, TENANT_KICK)?;
            staff.require_tenant(&tenant_id)?;
            audit_ctx = Some(staff.ctx.clone());
            tracing::info!(actor_id = %staff.actor_id, tenant_id = %staff.tenant_id, request_id = %staff.request_id, "staff kick_tenant authorized");
        } else {
            let actor = require_platform_assertion(&request, self.control_verifier.as_ref())?;
            actor.require_kind(PlatformActorKind::Scheduler)?;
            actor.require_tenant(&tenant_id)?;
            if request.get_ref().expected_tenant_version.is_none() {
                return Err(Status::invalid_argument(
                    "scheduler kick requires tenant version",
                ));
            }
            tracing::info!(actor_id = %actor.subject, tenant_id = %actor.tenant_id, "scheduler kick_tenant authorized");
        }
        let lease = if let Some(version) = request.get_ref().expected_tenant_version {
            let fence = self
                .tenant_kick_fence
                .as_ref()
                .ok_or_else(|| Status::failed_precondition("tenant fence not configured"))?;
            match fence.acquire(&tenant_id, version).await? {
                Some(lease) => Some(lease),
                None => {
                    return Ok(Response::new(KickTenantResponse {
                        kicked: 0,
                        superseded: true,
                    }));
                }
            }
        } else {
            None
        };
        let response = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let work = self.user_handler.kick_tenant(request.into_inner());
            match audit_ctx {
                Some(ctx) => work.staff_audit(&ctx, "signaling-online").await,
                None => work.await,
            }
        })
        .await
        .map_err(|_| Status::deadline_exceeded("tenant kick deadline"))?
        .into_grpc()?;
        if let Some(lease) = lease {
            lease.finish().await?;
        }
        Ok(Response::new(response))
    }

    /// Private durable identity-owner effect. Staff and ordinary Service contexts
    /// cannot use it, even when they can kick a device through another route.
    pub async fn handle_revoke_identity_sessions(
        &self,
        request: Request<flare_grpc_proto::auth_revoke::RevokeIdentitySessionsRequest>,
    ) -> Result<Response<flare_grpc_proto::auth_revoke::RevokeIdentitySessionsResponse>, Status>
    {
        let (_, claims) = self.verified_identity(&request)?;
        if claims.actor_type != SignedActorType::Service
            || !self.trusted_integrations.contains(&claims.actor_id)
            || claims.roles.as_slice() != ["identity.revoke"]
            || claims.permission.is_some()
        {
            return Err(Status::permission_denied(
                "identity revocation owner required",
            ));
        }
        let input = request.into_inner();
        let now = chrono::Utc::now().timestamp_millis();
        if input.user_id.is_empty()
            || input.user_id.len() > 128
            || input.user_id.chars().any(char::is_control)
            || uuid::Uuid::parse_str(&input.revocation_id).is_err()
            || input.cutoff_ms <= 0
            || input.cutoff_ms > now.saturating_add(30_000)
            || input.session_ids.len() > 100
            || input
                .session_ids
                .iter()
                .any(|sid| uuid::Uuid::parse_str(sid).is_err())
        {
            return Err(Status::invalid_argument(
                "invalid identity revocation intent",
            ));
        }
        let kicked = self
            .user_handler
            .revoke_identity_sessions(
                &claims.tenant_id,
                &input.user_id,
                &input.session_ids,
                input.cutoff_ms,
                &claims.request_id,
                &claims.actor_id,
                &claims.kid,
            )
            .await
            .into_grpc()?;
        Ok(Response::new(
            flare_grpc_proto::auth_revoke::RevokeIdentitySessionsResponse { kicked },
        ))
    }

    pub async fn handle_get_device(
        &self,
        request: Request<GetDeviceRequest>,
    ) -> Result<Response<GetDeviceResponse>, Status> {
        let (_, claims) = self.verified_identity(&request)?;
        Self::require_user(&claims, &request.get_ref().user_id)?;
        let response = self
            .user_handler
            .get_device(&claims.tenant_id, request.into_inner())
            .await
            .into_grpc()?;
        Ok(Response::new(response))
    }
}

#[cfg(test)]
mod admin_branch_tests;
