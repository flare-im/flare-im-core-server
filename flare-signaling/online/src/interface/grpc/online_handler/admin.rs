use super::*;
use crate::domain::write_repo::staff_kick::{KickTarget, StaffKick};
use flare_im_core_service_kit::audit_effects::target::AuditTarget;
use flare_im_core_service_kit::staff_context::{audit_management_read, management_app_staff};
use flare_im_server_runtime::error::ErrorCode;
use flare_im_server_runtime_gateway::errors::GatewayError;
use tonic::Code;

impl<CR, SR, PP, PW> OnlineHandler<CR, SR, PP, PW>
where
    CR: ConversationRepository + Send + Sync,
    SR: SubscriptionRepository + Send + Sync,
    PP: PresencePublisher + Send + Sync,
    PW: PresenceWatcher + Send + Sync,
{
    pub async fn handle_admin_list_user_devices(
        &self,
        request: Request<AdminListUserDevicesRequest>,
    ) -> Result<Response<AdminUserDevices>, Status> {
        let staff = management_app_staff(&request, USERS_READ)?;
        let user_id = request.into_inner().user_id;
        Self::require_admin_user_id(&user_id)?;
        audit_management_read(&staff, "users.devices", &user_id);
        let sessions = self
            .user_handler
            .list_user_devices(&staff.app_id, user_id.clone())
            .await
            .into_grpc()?;
        Ok(Response::new(AdminUserDevices {
            user_id,
            devices: devices(&sessions).into_iter().map(admin_device).collect(),
        }))
    }

    pub async fn handle_admin_get_user_presence(
        &self,
        request: Request<AdminGetUserPresenceRequest>,
    ) -> Result<Response<AdminUserPresence>, Status> {
        let staff = management_app_staff(&request, USERS_READ)?;
        let user_id = request.into_inner().user_id;
        Self::require_admin_user_id(&user_id)?;
        audit_management_read(&staff, "users.presence", &user_id);
        let presence: UserPresence = self
            .user_handler
            .get_user_presence(&staff.app_id, &user_id)
            .await
            .into_grpc()?
            .into();
        Ok(Response::new(AdminUserPresence {
            user_id,
            online: Some(presence.is_online),
            last_seen_at: presence.last_seen.map(timestamp_ms),
            devices: presence.devices.into_iter().map(admin_device).collect(),
        }))
    }

    async fn staff_kick<T>(
        &self,
        request: &Request<T>,
        staff: &VerifiedStaff,
        target: KickTarget<'_>,
        audit_target: AuditTarget,
    ) -> Result<Vec<String>, Status> {
        let key = request
            .metadata()
            .get("idempotency-key")
            .and_then(|value| value.to_str().ok())
            .filter(|key| !key.is_empty())
            .ok_or_else(|| Status::invalid_argument("idempotency key required"))?;
        let reason = staff
            .reason
            .as_deref()
            .filter(|reason| !reason.is_empty())
            .ok_or_else(|| Status::permission_denied("audit reason required"))?;
        let route = match target {
            KickTarget::App => "app.kick_all",
            KickTarget::User { .. } => "users.kick",
            KickTarget::Device { .. } => "devices.kick",
        };
        tracing::info!(
            target: "admin_audit",
            access = "write",
            route,
            actor_id = %staff.actor_id,
            app_id = %staff.app_id,
            request_id = %staff.request_id,
            target = %audit_target.as_str(),
            audit_reason = %reason.escape_debug(),
            idempotency_key = %key,
            "admin command accepted"
        );
        self.user_handler
            .staff_kick(StaffKick {
                app: &staff.app_id,
                employee: &staff.actor_id,
                key,
                reason,
                target,
            })
            .staff_audit(&staff.ctx, "signaling-online")
            .await
            .map_err(|error| {
                if error.code() == Some(ErrorCode::HttpConflict) {
                    GatewayError::rpc_status(
                        Code::AlreadyExists,
                        "IDEMPOTENCY_CONFLICT",
                        "key already used with another command",
                    )
                } else {
                    error.into()
                }
            })
    }

    pub async fn handle_admin_kick_user(
        &self,
        request: Request<AdminKickUserRequest>,
    ) -> Result<Response<AdminUserKickResult>, Status> {
        let staff = management_app_staff(&request, USERS_KICK)?;
        let user = &request.get_ref().user_id;
        Self::require_admin_user_id(user)?;
        let kicked = self
            .staff_kick(
                &request,
                &staff,
                KickTarget::User { user },
                AuditTarget::id(user),
            )
            .await?;
        Ok(Response::new(AdminUserKickResult {
            user_id: user.clone(),
            kicked,
            already_offline: Vec::new(),
        }))
    }

    pub async fn handle_admin_kick_device(
        &self,
        request: Request<AdminKickDeviceRequest>,
    ) -> Result<Response<AdminDeviceKickResult>, Status> {
        let staff = management_app_staff(&request, USERS_KICK)?;
        let AdminKickDeviceRequest {
            user_id: user,
            device_id: device,
        } = request.get_ref();
        Self::require_admin_user_id(user)?;
        Self::require_admin_user_id(device)?;
        let kicked = self
            .staff_kick(
                &request,
                &staff,
                KickTarget::Device { user, device },
                AuditTarget::pair(user, device),
            )
            .await?;
        if kicked.is_empty() {
            return Err(Status::not_found("device is not online"));
        }
        Ok(Response::new(AdminDeviceKickResult {
            user_id: user.clone(),
            device_id: device.clone(),
            kicked: true,
        }))
    }

    pub async fn handle_admin_kick_app(
        &self,
        request: Request<AdminKickAppRequest>,
    ) -> Result<Response<AdminAppKickResult>, Status> {
        let staff = management_app_staff(&request, APP_KICK)?;
        let kicked = self
            .staff_kick(
                &request,
                &staff,
                KickTarget::App,
                AuditTarget::id(&staff.app_id),
            )
            .await?;
        Ok(Response::new(AdminAppKickResult {
            app_id: staff.app_id,
            kicked: u32::try_from(kicked.len()).unwrap_or(u32::MAX),
        }))
    }
}

fn timestamp_ms(timestamp: prost_types::Timestamp) -> i64 {
    timestamp
        .seconds
        .saturating_mul(1000)
        .saturating_add(i64::from(timestamp.nanos) / 1_000_000)
}

fn admin_device(device: DeviceInfo) -> AdminDevice {
    use flare_im_core_protocol_grpc_types::common::DevicePriority;
    let priority = match device.priority() {
        DevicePriority::Low => "low",
        DevicePriority::Normal => "normal",
        DevicePriority::High => "high",
        DevicePriority::Critical => "critical",
        DevicePriority::Unspecified => "unspecified",
    };
    AdminDevice {
        priority: priority.into(),
        device_id: device.device_id,
        platform: device.platform,
        model: device.model,
        os_version: device.os_version,
        token_version: device.token_version.to_string(),
        last_active_at: device.last_active_time.map(timestamp_ms),
        gateway_id: device.gateway_id,
        server_id: device.server_id,
    }
}
