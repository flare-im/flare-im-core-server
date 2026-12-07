//! `OnlineService` 的线上类型与应用层命令、领域结果互转。

use std::collections::HashMap;

use flare_im_core_protocol_grpc::signaling::online::{
    DeviceConflictStrategy as ProtoStrategy, DeviceInfo, GetOnlineStatusRequest,
    GetOnlineStatusResponse, HeartbeatRequest, KickAppRequest, KickAppResponse, KickDeviceRequest,
    LoginRequest, LoginResponse, LogoutRequest, OnlineStatus, ReportDeviceStateRequest,
    UserPresence as ProtoUserPresence, UserPresenceEvent,
};
use flare_im_core_protocol_grpc_types::common::{
    DeviceAppState as ProtoDeviceAppState, DeviceAttention as ProtoDeviceAttention,
};

use crate::application::commands::{
    HeartbeatCommand, KickAppCommand, LoginCommand, LogoutCommand, ReportDeviceStateCommand,
    RevokeIdentitySessionsCommand,
};
use crate::application::handlers::command::DeviceKick;
use crate::application::queries::GetOnlineStatusQuery;
use crate::domain::aggregate::Connection;
use crate::domain::aggregate::{
    ConnectionQuality, DeviceAppState, DeviceAttention, DeviceConflictStrategy, DevicePriority,
    DeviceStateUpdate, TokenVersion,
};
use crate::domain::aggregate::{LoginAttempt, LoginOutcome, OnlineStatusRecord, UserPresence};
use crate::domain::ports::presence::PresenceChangeEvent;
use crate::domain::ports::{AppKickFenceError, SessionRevocation};

/// 领域时刻转线上时间戳。
fn timestamp(at: chrono::DateTime<chrono::Utc>) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: at.timestamp(),
        nanos: i32::try_from(at.timestamp_subsec_nanos()).unwrap_or(i32::MAX),
    }
}

/// 未指定（或本版本不认识）的策略为空，由登录用例拒绝。
fn conflict_strategy(strategy: ProtoStrategy) -> Option<DeviceConflictStrategy> {
    match strategy {
        ProtoStrategy::Unspecified => None,
        ProtoStrategy::Exclusive => Some(DeviceConflictStrategy::Exclusive),
        ProtoStrategy::PlatformExclusive => Some(DeviceConflictStrategy::PlatformExclusive),
        ProtoStrategy::Coexist => Some(DeviceConflictStrategy::Coexist),
    }
}

impl From<DeviceConflictStrategy> for ProtoStrategy {
    fn from(strategy: DeviceConflictStrategy) -> Self {
        match strategy {
            DeviceConflictStrategy::Exclusive => Self::Exclusive,
            DeviceConflictStrategy::PlatformExclusive => Self::PlatformExclusive,
            DeviceConflictStrategy::Coexist => Self::Coexist,
        }
    }
}

/// 未指定按前台处理：建连时客户端可以不带状态，本版本不认识的取值经 prost 的访问器也落在
/// 未指定上。
impl From<ProtoDeviceAppState> for DeviceAppState {
    fn from(state: ProtoDeviceAppState) -> Self {
        match state {
            ProtoDeviceAppState::Unspecified | ProtoDeviceAppState::Active => Self::Active,
            ProtoDeviceAppState::Standby => Self::Standby,
            ProtoDeviceAppState::Parking => Self::Parking,
            ProtoDeviceAppState::Deferred => Self::Deferred,
        }
    }
}

impl From<DeviceAppState> for ProtoDeviceAppState {
    fn from(state: DeviceAppState) -> Self {
        match state {
            DeviceAppState::Active => Self::Active,
            DeviceAppState::Standby => Self::Standby,
            DeviceAppState::Parking => Self::Parking,
            DeviceAppState::Deferred => Self::Deferred,
        }
    }
}

impl From<ProtoDeviceAttention> for DeviceAttention {
    fn from(attention: ProtoDeviceAttention) -> Self {
        match attention {
            ProtoDeviceAttention::Unspecified => Self::Unspecified,
            ProtoDeviceAttention::Attentive => Self::Attentive,
            ProtoDeviceAttention::Idle => Self::Idle,
        }
    }
}

impl From<DeviceAttention> for ProtoDeviceAttention {
    fn from(attention: DeviceAttention) -> Self {
        match attention {
            DeviceAttention::Unspecified => Self::Unspecified,
            DeviceAttention::Attentive => Self::Attentive,
            DeviceAttention::Idle => Self::Idle,
        }
    }
}

impl From<LoginRequest> for LoginCommand {
    fn from(request: LoginRequest) -> Self {
        let conflict_strategy = conflict_strategy(request.desired_conflict_strategy());
        let app_state = request.app_state().into();
        let attention = request.attention().into();
        let mut metadata = request.metadata;
        Self {
            attempt: LoginAttempt {
                user_id: request.user_id,
                device_id: request.device_id,
                device_platform: request.device_platform,
                server_id: request.server_id,
                conflict_strategy,
                device_priority: DevicePriority::from_i32(request.device_priority),
                token_version: TokenVersion::from(request.token_version),
                // 质量数据不合法时当作没带，不影响登录。
                initial_quality: request
                    .initial_quality
                    .and_then(|q| ConnectionQuality::try_from(q).ok()),
                app_state,
                attention,
                gateway_id: metadata.remove("gateway_id"),
                identity_session_id: metadata.remove("identity_session_id"),
                gateway_connection_id: metadata.remove("connection_id"),
            },
        }
    }
}

impl From<LoginOutcome> for LoginResponse {
    fn from(outcome: LoginOutcome) -> Self {
        Self {
            success: true,
            conversation_id: outcome.conversation_id,
            route_server: outcome.route_server,
            error_message: String::new(),
            applied_conflict_strategy: ProtoStrategy::from(outcome.applied_strategy).into(),
        }
    }
}

impl From<LogoutRequest> for LogoutCommand {
    fn from(request: LogoutRequest) -> Self {
        Self {
            user_id: request.user_id,
            conversation_id: request.conversation_id,
        }
    }
}

impl From<HeartbeatRequest> for HeartbeatCommand {
    fn from(request: HeartbeatRequest) -> Self {
        Self {
            user_id: request.user_id,
            conversation_id: request.conversation_id,
            quality: request
                .current_quality
                .and_then(|q| ConnectionQuality::try_from(q).ok()),
        }
    }
}

impl From<ReportDeviceStateRequest> for ReportDeviceStateCommand {
    fn from(request: ReportDeviceStateRequest) -> Self {
        let update = DeviceStateUpdate {
            app_state: request.app_state().into(),
            attention: request.attention().into(),
            badge: request.badge,
        };
        Self {
            user_id: request.user_id,
            conversation_id: request.conversation_id,
            update,
        }
    }
}

impl From<GetOnlineStatusRequest> for GetOnlineStatusQuery {
    fn from(request: GetOnlineStatusRequest) -> Self {
        Self {
            user_ids: request.user_ids,
        }
    }
}

pub fn online_statuses(statuses: HashMap<String, OnlineStatusRecord>) -> GetOnlineStatusResponse {
    GetOnlineStatusResponse {
        statuses: statuses
            .into_iter()
            .map(|(user_id, status)| (user_id, OnlineStatus::from(status)))
            .collect(),
    }
}

impl From<KickDeviceRequest> for DeviceKick {
    fn from(request: KickDeviceRequest) -> Self {
        Self {
            user_id: request.user_id,
            device_id: request.device_id,
            reason: request.reason,
        }
    }
}

/// 一条会话对外的设备信息：设备列表、在线状态与单设备查询（含管理员入口）共用这一处，
/// 设备可达状态（应用状态、注意力、进入当前状态的时刻、角标）随会话记录带出。
impl From<&Connection> for DeviceInfo {
    fn from(session: &Connection) -> Self {
        Self {
            device_id: session.device_id().as_str().to_string(),
            platform: session.device_platform().to_string(),
            model: String::new(),
            os_version: String::new(),
            last_active_time: Some(timestamp(session.last_heartbeat_at())),
            priority: session.device_priority().as_i32(),
            token_version: session.token_version().value(),
            connection_quality: session.connection_quality().cloned().map(Into::into),
            conversation_id: session.id().as_str().to_string(),
            gateway_id: session.gateway_id().to_string(),
            server_id: session.server_id().to_string(),
            app_state: ProtoDeviceAppState::from(session.app_state()).into(),
            attention: ProtoDeviceAttention::from(session.attention()).into(),
            state_since: Some(timestamp(session.state_since())),
            badge: session.badge(),
        }
    }
}

pub fn devices(sessions: &[Connection]) -> Vec<DeviceInfo> {
    sessions.iter().map(DeviceInfo::from).collect()
}

impl From<UserPresence> for ProtoUserPresence {
    fn from(presence: UserPresence) -> Self {
        Self {
            user_id: presence.user_id,
            is_online: presence.is_online,
            devices: devices(&presence.devices),
            last_seen: Some(timestamp(presence.last_seen)),
        }
    }
}

impl TryFrom<KickAppRequest> for KickAppCommand {
    type Error = tonic::Status;

    fn try_from(request: KickAppRequest) -> Result<Self, Self::Error> {
        Ok(Self {
            expected_app_version: request.expected_app_version.ok_or_else(|| {
                tonic::Status::invalid_argument("scheduler kick requires app version")
            })?,
            app_id: request.app_id,
            reason: request.reason,
        })
    }
}

impl From<AppKickFenceError> for tonic::Status {
    fn from(error: AppKickFenceError) -> Self {
        match error {
            AppKickFenceError::InvalidArgument(reason) => Self::invalid_argument(reason),
            AppKickFenceError::Busy(reason) => Self::resource_exhausted(reason),
            AppKickFenceError::Unavailable(reason) => Self::unavailable(reason),
            AppKickFenceError::NotReady(reason) => Self::failed_precondition(reason),
            AppKickFenceError::Deadline(reason) => Self::deadline_exceeded(reason),
            AppKickFenceError::Kick(error) => error.into(),
        }
    }
}

/// `None` 表示应用版本已被取代，没有踢线。
pub fn kick_app_response(kicked: Option<u32>) -> KickAppResponse {
    KickAppResponse {
        kicked: kicked.unwrap_or(0),
        superseded: kicked.is_none(),
    }
}

/// 订阅流里的单条在线状态变化。
pub fn user_presence_event(event: PresenceChangeEvent) -> UserPresenceEvent {
    UserPresenceEvent {
        user_id: event.user_id,
        is_online: event.status.online,
        device_id: event.status.device_id.unwrap_or_default(),
        timestamp: Some(timestamp(event.occurred_at)),
    }
}

/// 已复核的吊销请求：应用、请求与签名方取自签名上下文。
pub fn revoke_identity_sessions_command(
    input: flare_im_core_protocol_grpc::auth_revoke::RevokeIdentitySessionsRequest,
    claims: flare_im_server_runtime::auth::SignedContextClaims,
    signed_context: String,
) -> RevokeIdentitySessionsCommand {
    RevokeIdentitySessionsCommand {
        revocation: SessionRevocation {
            app_id: claims.app_id,
            user_id: input.user_id,
            revocation_id: input.revocation_id,
            session_ids: input.session_ids,
            cutoff_ms: input.cutoff_ms,
            signed_context,
        },
        request_id: claims.request_id,
        actor_id: claims.actor_id,
        signing_key_id: claims.kid,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 未指定的应用状态按前台处理；注意力的未指定原样保留；其余取值来回转换不变。
    #[test]
    fn device_state_round_trips_and_unspecified_app_state_is_active() {
        assert_eq!(
            DeviceAppState::from(ProtoDeviceAppState::Unspecified),
            DeviceAppState::Active
        );
        assert_eq!(DeviceAppState::default(), DeviceAppState::Active);
        assert_eq!(
            DeviceAttention::from(ProtoDeviceAttention::Unspecified),
            DeviceAttention::Unspecified
        );
        for state in [
            DeviceAppState::Active,
            DeviceAppState::Standby,
            DeviceAppState::Parking,
            DeviceAppState::Deferred,
        ] {
            assert_eq!(
                DeviceAppState::from(ProtoDeviceAppState::from(state)),
                state
            );
        }
        assert_eq!(
            ProtoDeviceAppState::from(DeviceAppState::Deferred),
            ProtoDeviceAppState::Deferred
        );
        for attention in [
            DeviceAttention::Unspecified,
            DeviceAttention::Attentive,
            DeviceAttention::Idle,
        ] {
            assert_eq!(
                DeviceAttention::from(ProtoDeviceAttention::from(attention)),
                attention
            );
        }
    }

    /// 未指定的冲突策略不猜默认值，交给登录用例拒绝。
    #[test]
    fn an_unspecified_conflict_strategy_stays_empty() {
        assert_eq!(conflict_strategy(ProtoStrategy::Unspecified), None);
        for strategy in [
            DeviceConflictStrategy::Exclusive,
            DeviceConflictStrategy::PlatformExclusive,
            DeviceConflictStrategy::Coexist,
        ] {
            assert_eq!(
                conflict_strategy(ProtoStrategy::from(strategy)),
                Some(strategy)
            );
        }
    }
}
