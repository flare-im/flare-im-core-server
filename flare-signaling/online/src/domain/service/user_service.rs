//! 用户领域服务 - 包含所有业务逻辑实现

use std::sync::Arc;

use chrono::{DateTime, Utc};
use flare_grpc_proto::signaling::online::{
    BatchGetUserPresenceRequest, BatchGetUserPresenceResponse, DeviceInfo, GetDeviceRequest,
    GetDeviceResponse, GetUserPresenceRequest, GetUserPresenceResponse, KickDeviceRequest,
    KickDeviceResponse, KickTenantRequest, KickTenantResponse, ListUserDevicesRequest,
    ListUserDevicesResponse, UserPresence,
};
use flare_im_core_contracts::domain::tenant::is_valid_tenant_id;
use flare_im_core_contracts::utils::normalize_tenant_id;
use flare_im_server_runtime::error::{ErrorCode, Result, map_infra_error};
use flare_im_server_runtime::flare_err;
use prost_types::Timestamp;
use tracing::{info, warn};

use super::loggable_reason;
use crate::domain::aggregate::Connection;
use crate::domain::push_binding::{
    BindingRevocation, BindingRevocationReason, BindingRevocationSink,
};
use crate::domain::repository::{
    ConversationRepository, is_kick_pending_confirmation, kick_reason, parse_tenant_session_member,
};
use crate::domain::value_object::UserId;

const ONLINE_SESSION_FRESHNESS_SECONDS: i64 = 90;
/// `KickTenant` 每页 SSCAN 的成员数。
const KICK_TENANT_SCAN_PAGE: usize = 256;
/// 请求未带原因时日志里记的原因。连接端收到的始终是类型化的
/// [`kick_reason::TENANT_UNAVAILABLE`]，与建连拒绝、HTTP 拒绝同一个错误码，客户端据此判断租户不可用；
/// 请求里的原因是运维说明，只进日志。
const KICK_TENANT_DEFAULT_REASON: &str = "TENANT_UNAVAILABLE";

/// 一次踢线针对的范围。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KickScope {
    /// 点名踢一台设备：运维踢，或用户踢自己的设备。
    Device,
    /// 踢整个租户时按在线索引逐台踢。
    Tenant,
}

impl KickScope {
    /// 下发给被踢连接的类型化原因。
    fn wire_reason(self) -> &'static str {
        match self {
            Self::Device => kick_reason::DEVICE_KICKED,
            Self::Tenant => kick_reason::TENANT_UNAVAILABLE,
        }
    }

    /// 吊销被踢设备推送绑定的原因。
    fn binding_reason(self) -> BindingRevocationReason {
        match self {
            Self::Device => BindingRevocationReason::Kicked,
            Self::Tenant => BindingRevocationReason::TenantKicked,
        }
    }
}

/// 用户领域服务 - 包含所有业务逻辑（泛型仓储，避免 `dyn` 异步 trait）
pub struct UserService<R: ConversationRepository + Send + Sync> {
    conversation_repository: Arc<R>,
    /// 推送绑定吊销的出口；没接推送通道时为空，踢线与身份吊销都不吊销绑定。
    binding_revocations: Option<Arc<dyn BindingRevocationSink>>,
}

impl<R: ConversationRepository + Send + Sync> UserService<R> {
    pub fn new(conversation_repository: Arc<R>) -> Self {
        Self {
            conversation_repository,
            binding_revocations: None,
        }
    }

    /// 接上推送绑定吊销的出口：踢设备、踢租户、吊销身份会话时，吊销被结束的设备的绑定。
    pub fn with_binding_revocations(
        mut self,
        sink: Option<Arc<dyn BindingRevocationSink>>,
    ) -> Self {
        self.binding_revocations = sink;
        self
    }

    /// 吊销一台被踢设备的推送绑定。只提交请求，不等推送侧。
    ///
    /// 登记时刻的上限取提交的这一刻：踢线已经生效（或已经登记、必然生效），在这之前登记的绑定
    /// 都属于被踢掉的那次登录；设备之后重新登录登记的绑定不在范围内，吊销送得再晚也不会清掉它。
    fn revoke_device_bindings(
        &self,
        tenant_id: &str,
        user_id: &str,
        device_id: &str,
        reason: BindingRevocationReason,
    ) {
        if let Some(sink) = self.binding_revocations.as_ref() {
            let kicked_at_ms = Utc::now().timestamp_millis();
            sink.submit(BindingRevocation::device(
                tenant_id,
                user_id,
                device_id,
                reason,
                kicked_at_ms,
            ));
        }
    }

    /// 身份会话被吊销的设备，推送绑定一并吊销。
    ///
    /// 在仓储结束这些会话之前算出涉及的设备并提交：会话一旦移除就再也对不上设备。身份侧的吊销
    /// 此时已成事实，哪怕这一次网关还没确认断开（仓储返回错误、调用方稍后重试），绑定也该吊销；
    /// 重试会重复提交，吊销可以重复执行。
    ///
    /// - 请求没有点名会话：这次吊销针对该用户的全部登录，凡是还留着的绑定都失效，一次吊销他在
    ///   本租户下全部设备的绑定。
    /// - 请求点名了会话：只吊销被这次吊销结束的在线会话所属的设备。已托管的设备没有在线会话，
    ///   这里对不上它属于哪个身份会话，不会被吊销；要覆盖它，推送绑定得先带上身份会话 ID。
    ///
    /// 登记时刻的上限是身份侧吊销发生的时刻，即请求的 `cutoff_ms`：调用方重投时它不变，用户在那
    /// 之后重新登录登记的绑定不受影响。请求没带截止时刻时退到收到请求的时刻 `received_at_ms`。
    async fn revoke_bindings_of_identity_sessions(
        &self,
        tenant: &str,
        user: &UserId,
        sessions: &[String],
        cutoff_ms: i64,
        received_at_ms: i64,
    ) -> Result<()> {
        let Some(sink) = self.binding_revocations.as_ref() else {
            return Ok(());
        };
        let registered_before_ms = if cutoff_ms > 0 {
            cutoff_ms
        } else {
            received_at_ms
        };
        if sessions.is_empty() {
            sink.submit(BindingRevocation::all_devices(
                tenant,
                user.as_str(),
                BindingRevocationReason::IdentityRevoked,
                registered_before_ms,
            ));
            return Ok(());
        }
        let live = self
            .conversation_repository
            .get_user_connections(tenant, user)
            .await?;
        let mut devices: Vec<&str> = live
            .iter()
            .filter(|connection| connection.ended_by_identity_revocation(sessions, cutoff_ms))
            .map(|connection| connection.device_id().as_str())
            .collect();
        // 一台设备可以同时挂着几条连接，只报一次。
        devices.sort_unstable();
        devices.dedup();
        for device_id in devices {
            sink.submit(BindingRevocation::device(
                tenant,
                user.as_str(),
                device_id,
                BindingRevocationReason::IdentityRevoked,
                registered_before_ms,
            ));
        }
        Ok(())
    }

    /// 查询用户在线状态
    pub async fn get_user_presence(
        &self,
        tenant_id: &str,
        request: GetUserPresenceRequest,
    ) -> Result<GetUserPresenceResponse> {
        let user_id = &request.user_id;

        // 获取用户的所有会话
        let user_id_vo = UserId::new(user_id.to_string()).map_err(|e| {
            flare_err!(
                ErrorCode::InvalidParameter,
                format!("invalid user_id: {}", e)
            )
        })?;
        let sessions = self
            .conversation_repository
            .get_user_connections(tenant_id, &user_id_vo)
            .await
            .map_err(|e| {
                map_infra_error(
                    e,
                    ErrorCode::DatabaseError,
                    "Failed to get user connections",
                )
            })?;
        let now = Utc::now();
        let sessions = sessions
            .into_iter()
            .filter(|s| {
                now.signed_duration_since(s.last_heartbeat_at())
                    .num_seconds()
                    <= ONLINE_SESSION_FRESHNESS_SECONDS
            })
            .collect::<Vec<_>>();

        // 计算在线状态
        let is_online = !sessions.is_empty();
        let last_seen = sessions
            .iter()
            .map(|s| s.last_heartbeat_at())
            .max()
            .unwrap_or_else(Utc::now);

        let presence = UserPresence {
            user_id: user_id.clone(),
            is_online,
            devices: sessions.iter().map(device_info).collect(),
            last_seen: Some(timestamp(last_seen)),
        };

        Ok(GetUserPresenceResponse {
            presence: Some(presence),
        })
    }

    /// 批量查询在线状态
    pub async fn batch_get_user_presence(
        &self,
        tenant_id: &str,
        request: BatchGetUserPresenceRequest,
    ) -> Result<BatchGetUserPresenceResponse> {
        let user_ids = &request.user_ids;

        if user_ids.is_empty() {
            return Ok(BatchGetUserPresenceResponse {
                presences: std::collections::HashMap::new(),
            });
        }

        if user_ids.len() > 100 {
            return Err(flare_err!(
                ErrorCode::InvalidParameter,
                "maximum 100 user_ids allowed"
            ));
        }

        let mut presences = std::collections::HashMap::new();

        for user_id in user_ids {
            match self
                .get_user_presence(
                    tenant_id,
                    GetUserPresenceRequest {
                        user_id: user_id.clone(),
                    },
                )
                .await
            {
                Ok(response) => {
                    if let Some(presence) = response.presence {
                        presences.insert(user_id.clone(), presence);
                    }
                }
                Err(err) => {
                    warn!(user_id = %user_id, error = %err, "failed to get user presence");
                }
            }
        }

        Ok(BatchGetUserPresenceResponse { presences })
    }

    pub async fn list_user_devices(
        &self,
        tenant_id: &str,
        request: ListUserDevicesRequest,
    ) -> Result<ListUserDevicesResponse> {
        let user_id = request.user_id;

        let user_id_vo = crate::domain::value_object::UserId::new(user_id)
            .map_err(|e| flare_im_server_runtime::error::FlareError::system((e).to_string()))?;
        let sessions = self
            .conversation_repository
            .get_user_connections(tenant_id, &user_id_vo)
            .await?;
        let now = Utc::now();
        let sessions = sessions
            .into_iter()
            .filter(|s| {
                now.signed_duration_since(s.last_heartbeat_at())
                    .num_seconds()
                    <= ONLINE_SESSION_FRESHNESS_SECONDS
            })
            .collect::<Vec<_>>();

        Ok(ListUserDevicesResponse {
            devices: sessions.iter().map(device_info).collect(),
        })
    }

    /// Private identity-owner effect; no Staff impersonation or device-wide wildcard kick.
    #[allow(clippy::too_many_arguments)]
    pub async fn revoke_identity_sessions(
        &self,
        tenant: &str,
        user: &str,
        sessions: &[String],
        cutoff_ms: i64,
        request_id: &str,
        actor_id: &str,
        signing_key_id: &str,
    ) -> Result<u32> {
        let received_at_ms = Utc::now().timestamp_millis();
        let user = crate::domain::value_object::UserId::new(user.to_owned()).map_err(|error| {
            flare_im_server_runtime::error::FlareError::system(error.to_string())
        })?;
        self.revoke_bindings_of_identity_sessions(
            tenant,
            &user,
            sessions,
            cutoff_ms,
            received_at_ms,
        )
        .await?;
        self.conversation_repository
            .revoke_identity_sessions(
                tenant,
                &user,
                sessions,
                cutoff_ms,
                request_id,
                actor_id,
                signing_key_id,
            )
            .await
    }

    /// 踢出设备（运维操作，或用户踢自己的设备）：连接端收到 [`kick_reason::DEVICE_KICKED`]，请求
    /// 里的原因只进日志。被踢设备的推送绑定一并吊销，设备当时不在线也一样。
    pub async fn kick_device(
        &self,
        request: KickDeviceRequest,
        expected_tenant_id: &str,
    ) -> Result<KickDeviceResponse> {
        self.kick_device_because(request, expected_tenant_id, KickScope::Device)
            .await
    }

    /// `scope` 决定下发给被踢连接的原因、吊销推送绑定的原因，以及设备没有在线会话时吊不吊销。
    async fn kick_device_because(
        &self,
        request: KickDeviceRequest,
        expected_tenant_id: &str,
        scope: KickScope,
    ) -> Result<KickDeviceResponse> {
        let wire_reason = scope.wire_reason();
        let binding_reason = scope.binding_reason();
        let user_id = &request.user_id;
        let device_id = &request.device_id;

        // 查找设备对应的会话
        let user_vo = crate::domain::value_object::UserId::new(user_id.to_string())
            .map_err(|e| flare_im_server_runtime::error::FlareError::system((e).to_string()))?;
        let device_vo = crate::domain::value_object::DeviceId::new(device_id.to_string())
            .map_err(|e| flare_im_server_runtime::error::FlareError::system((e).to_string()))?;
        let session = self
            .conversation_repository
            .get_connection_by_device(expected_tenant_id, &user_vo, &device_vo)
            .await?;

        if let Some(session) = session {
            if session.tenant_id() != expected_tenant_id {
                return Err(flare_err!(
                    ErrorCode::PermissionDenied,
                    "device tenant does not match control identity"
                ));
            }
            // 删除会话
            let physical = match self
                .conversation_repository
                .remove_connection_for_kick(expected_tenant_id, session.id(), &user_vo, wire_reason)
                .await
            {
                Ok(physical) => physical,
                Err(error) => {
                    // 踢线已经持久登记、只是网关还没确认：这条会话必然结束，但结束时不再经过
                    // 这里，绑定现在就吊销。其余失败会话还在，绑定不动。
                    if is_kick_pending_confirmation(&error) {
                        self.revoke_device_bindings(
                            expected_tenant_id,
                            user_id,
                            device_id,
                            binding_reason,
                        );
                    }
                    return Err(error);
                }
            };
            // 同设备的新连接在移除之前接替了它：设备仍然在线，没有被踢，绑定不动。
            let Some(physical) = physical else {
                return Ok(KickDeviceResponse { success: false });
            };
            // 被踢的设备可能根本收不到踢线通知（不在线、连接半死），不会自己吊销绑定。
            self.revoke_device_bindings(expected_tenant_id, user_id, device_id, binding_reason);

            info!(
                user_id = %user_id,
                device_id = %device_id,
                conversation_id = %session.id().as_str(),
                connection_id = %physical,
                reason = %loggable_reason(&request.reason),
                "device kicked"
            );

            Ok(KickDeviceResponse { success: true })
        } else {
            // 点名踢的设备没有在线会话（已托管、已断开）：它收不到踢线，推送却还在往它的绑定上发，
            // 这正是踢它要止住的。绑定照样吊销，调用方拿到的仍是「设备不存在」。
            // 踢租户时走到这里的是只剩索引的陈旧成员，不是谁点名要踢的设备，不吊销。
            if scope == KickScope::Device {
                self.revoke_device_bindings(expected_tenant_id, user_id, device_id, binding_reason);
            }
            Err(flare_err!(ErrorCode::UserNotFound, "device not found"))
        }
    }

    /// 踢出整个租户：按 `tenant:sessions:{tenant}` 索引分页 SSCAN，每个成员复用 `kick_device`；
    /// 陈旧索引以条件删除清理；只通知旧物理连接，绝不广播踢整个用户。
    pub async fn kick_tenant(&self, request: KickTenantRequest) -> Result<KickTenantResponse> {
        let tenant_id = normalize_tenant_id(&request.tenant_id);
        if !is_valid_tenant_id(&tenant_id) {
            return Err(flare_err!(
                ErrorCode::InvalidParameter,
                format!("invalid tenant_id: {}", request.tenant_id)
            ));
        }
        let reason = match request.reason.trim() {
            "" => KICK_TENANT_DEFAULT_REASON,
            reason => reason,
        };

        let mut cursor = 0u64;
        let mut kicked = 0u32;
        let mut stale = 0u32;
        let mut failed = 0u32;
        loop {
            let (next, members) = self
                .conversation_repository
                .scan_tenant_sessions(&tenant_id, cursor, KICK_TENANT_SCAN_PAGE)
                .await?;
            for member in members {
                let Some((user_id, device_id)) = parse_tenant_session_member(&member) else {
                    warn!(tenant_id = %tenant_id, member = %member, "malformed tenant session member; dropping");
                    self.conversation_repository
                        .unindex_tenant_session(&tenant_id, &member)
                        .await?;
                    continue;
                };
                match self
                    .kick_device_because(
                        KickDeviceRequest {
                            user_id: user_id.to_string(),
                            device_id: device_id.to_string(),
                            reason: reason.to_string(),
                        },
                        &tenant_id,
                        KickScope::Tenant,
                    )
                    .await
                {
                    Ok(response) if response.success => {
                        kicked = kicked.saturating_add(1);
                    }
                    Ok(_) => {} // Replaced before removal: keep the replacement's index.
                    Err(error) if error.code() == Some(ErrorCode::UserNotFound) => {
                        // 会话已经过期 / 被别处删掉，只剩索引成员。
                        stale = stale.saturating_add(1);
                        self.conversation_repository
                            .unindex_tenant_session(&tenant_id, &member)
                            .await?;
                    }
                    Err(error) => {
                        failed = failed.saturating_add(1);
                        warn!(tenant_id = %tenant_id, member = %member, %error, "kick device failed; continuing");
                    }
                }
            }
            if next == 0 {
                break;
            }
            cursor = next;
        }

        info!(
            tenant_id = %tenant_id,
            reason = %loggable_reason(reason),
            kicked,
            stale,
            failed,
            "tenant kicked"
        );
        if failed > 0 {
            return Err(flare_err!(
                ErrorCode::ServiceUnavailable,
                "tenant kick incomplete"
            ));
        }
        Ok(KickTenantResponse {
            kicked,
            superseded: false,
        })
    }

    pub async fn get_device(
        &self,
        tenant_id: &str,
        request: GetDeviceRequest,
    ) -> Result<GetDeviceResponse> {
        let user_id = request.user_id.as_str();
        let device_id = &request.device_id;

        let user_id_vo = crate::domain::value_object::UserId::new(user_id.to_string())
            .map_err(|e| flare_im_server_runtime::error::FlareError::system((e).to_string()))?;
        let device_vo = crate::domain::value_object::DeviceId::new(device_id.to_string())
            .map_err(|e| flare_im_server_runtime::error::FlareError::system((e).to_string()))?;
        let session = self
            .conversation_repository
            .get_connection_by_device(tenant_id, &user_id_vo, &device_vo)
            .await?;

        if let Some(session) = session {
            Ok(GetDeviceResponse {
                device: Some(device_info(&session)),
            })
        } else {
            Err(flare_err!(ErrorCode::InvalidParameter, "device not found"))
        }
    }
}

/// 一条会话对外的设备信息：设备列表、在线状态与单设备查询（含管理员入口）共用这一处，
/// 设备可达状态（应用状态、注意力、进入当前状态的时刻、角标）随会话记录带出。
fn device_info(session: &Connection) -> DeviceInfo {
    DeviceInfo {
        device_id: session.device_id().as_str().to_string(),
        platform: session.device_platform().to_string(),
        model: String::new(),
        os_version: String::new(),
        last_active_time: Some(timestamp(session.last_heartbeat_at())),
        priority: session.device_priority() as i32,
        token_version: session.token_version().value(),
        connection_quality: session.connection_quality().cloned().map(|cq| cq.into()),
        conversation_id: session.id().as_str().to_string(),
        gateway_id: session.gateway_id().to_string(),
        server_id: session.server_id().to_string(),
        app_state: session.app_state().to_proto() as i32,
        attention: session.attention().to_proto() as i32,
        state_since: Some(timestamp(session.state_since())),
        badge: session.badge(),
    }
}

fn timestamp(at: DateTime<Utc>) -> Timestamp {
    Timestamp {
        seconds: at.timestamp(),
        nanos: at.timestamp_subsec_nanos() as i32,
    }
}

#[cfg(test)]
mod tests;
