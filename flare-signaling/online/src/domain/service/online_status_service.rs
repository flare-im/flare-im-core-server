//! 在线状态领域服务 - 包含所有业务逻辑实现

use std::collections::HashMap;
use std::sync::Arc;

use flare_grpc_proto::signaling::online::{
    DeviceConflictStrategy, GetOnlineStatusResponse, HeartbeatResponse, LoginRequest,
    LoginResponse, LogoutRequest, LogoutResponse, OnlineStatus, ReportDeviceStateRequest,
    ReportDeviceStateResponse,
};
use flare_im_core_contracts::ConnectionEvent;
use flare_im_core_contracts::domain::tenant::is_valid_tenant_id;
use flare_im_core_service_kit::tenant_runtime::{
    TenantAccessPolicy, TenantLookup, TenantRuntimeCache,
};
use flare_im_server_runtime::context::Context;
use flare_im_server_runtime::error::{ErrorCode, Result, map_infra_error};
use flare_im_server_runtime::flare_err;
use prost_types::Timestamp;
use tokio::sync::RwLock;
use tracing::{info, warn};

use crate::domain::aggregate::{Connection, ConnectionCreateParams};
use crate::domain::connection_event_publisher::{
    ConnectionEventPublisher, NoopConnectionEventPublisher,
};
use crate::domain::model::OnlineStatusRecord;
use crate::domain::push_binding::{
    BindingRevocation, BindingRevocationReason, BindingRevocationSink,
};
use crate::domain::repository::{
    ConversationRepository, EvictedConnection, EvictionCause, kick_reason,
};
use crate::domain::value_object::{
    ConnectionId, ConnectionQuality, DeviceAppState, DeviceAttention, DeviceId, DevicePriority,
    DeviceStateUpdate, TokenVersion, UserId,
};

#[derive(Debug, Clone)]
struct InMemoryConnection {
    session: Connection,
}

/// 在线状态领域服务 - 包含所有业务逻辑
///
/// 使用泛型参数以支持 Rust 2024 原生 async fn in traits（禁止 `dyn` 异步 trait）
pub struct OnlineStatusService<CR, P = NoopConnectionEventPublisher> {
    repository: Arc<CR>,
    sessions: Arc<RwLock<HashMap<String, InMemoryConnection>>>,
    gateway_id: String,
    connection_event_publisher: Option<Arc<P>>,
    tenant_runtime: TenantRuntimeCache,
    tenant_policy: TenantAccessPolicy,
    max_online_devices_per_user: u32,
    /// 推送绑定吊销的出口；没接推送通道时为空，登录不吊销任何绑定。
    binding_revocations: Option<Arc<dyn BindingRevocationSink>>,
}

impl<CR, P> OnlineStatusService<CR, P>
where
    CR: ConversationRepository + Send + Sync,
    P: ConnectionEventPublisher + Send + Sync,
{
    pub fn new(repository: Arc<CR>, gateway_id: String) -> Self {
        Self {
            repository,
            sessions: Arc::new(RwLock::new(HashMap::new())),
            gateway_id,
            connection_event_publisher: None,
            tenant_runtime: TenantRuntimeCache::disabled(),
            tenant_policy: TenantAccessPolicy::Lenient,
            max_online_devices_per_user: 0,
            binding_revocations: None,
        }
    }

    /// 接上推送绑定吊销的出口：登录把别的设备顶下线时，吊销那台设备的绑定。
    pub fn with_binding_revocations(
        mut self,
        sink: Option<Arc<dyn BindingRevocationSink>>,
    ) -> Self {
        self.binding_revocations = sink;
        self
    }

    /// 冲突策略（互斥，或平台互斥下的同平台）把同一用户的另一台设备顶下线：那台设备的登录到此
    /// 为止，它的推送绑定一并吊销。
    ///
    /// 同设备接替（重连、重新登录）不吊销：还是这台设备，绑定仍然是它的。超出设备数上限被挤掉
    /// 的也不吊销：它收到的是 SESSION_REPLACED，可以再连回来，登录仍然有效。
    fn revoke_bindings_of_displaced_devices(
        &self,
        tenant_id: &str,
        user_id: &str,
        new_device_id: &str,
        evicted: &[EvictedConnection],
    ) {
        let Some(sink) = self.binding_revocations.as_ref() else {
            return;
        };
        let mut devices: Vec<&str> = evicted
            .iter()
            .filter(|old| {
                old.cause == EvictionCause::DeviceConflict && old.device_id != new_device_id
            })
            .map(|old| old.device_id.as_str())
            .collect();
        // 一台设备可以同时挂着几条连接，只报一次。
        devices.sort_unstable();
        devices.dedup();
        // 顶下线发生的时刻，这次登录挤掉的设备共用一个：只吊销在这之前登记的绑定，被顶掉的设备
        // 之后重新登录登记的不受影响。
        let displaced_at_ms = chrono::Utc::now().timestamp_millis();
        for device_id in devices {
            sink.submit(BindingRevocation::device(
                tenant_id,
                user_id,
                device_id,
                BindingRevocationReason::DeviceReplaced,
                displaced_at_ms,
            ));
        }
    }

    pub fn with_connection_event_publisher(mut self, publisher: Option<Arc<P>>) -> Self {
        self.connection_event_publisher = publisher;
        self
    }

    pub fn with_tenant_runtime(
        mut self,
        tenant_runtime: TenantRuntimeCache,
        tenant_policy: TenantAccessPolicy,
        max_online_devices_per_user: u32,
    ) -> Self {
        self.tenant_runtime = tenant_runtime;
        self.tenant_policy = tenant_policy;
        self.max_online_devices_per_user = max_online_devices_per_user;
        self
    }

    async fn remove_memory_evicted(&self, evicted: &[EvictedConnection]) {
        let mut map = self.sessions.write().await;
        for item in evicted {
            map.remove(&item.conversation_id);
        }
    }

    pub async fn login(&self, ctx: &Context, request: LoginRequest) -> Result<LoginResponse> {
        let tenant_id = required_tenant(ctx)?;
        tracing::trace!(
            trace_id = %ctx.trace_id(),
            user_id = %request.user_id,
            device_id = %request.device_id,
            "Handling login request"
        );

        // 参数验证
        if request.user_id.is_empty() {
            return Err(flare_err!(
                ErrorCode::InvalidParameter,
                "user_id is required"
            ));
        }
        if request.device_id.is_empty() {
            return Err(flare_err!(
                ErrorCode::InvalidParameter,
                "device_id is required"
            ));
        }

        let user_id = &request.user_id;
        let device_id = &request.device_id;
        let device_platform = request.device_platform.as_str();
        let desired_strategy = request.desired_conflict_strategy();
        if !matches!(
            desired_strategy,
            DeviceConflictStrategy::Exclusive
                | DeviceConflictStrategy::PlatformExclusive
                | DeviceConflictStrategy::Coexist
        ) {
            return Err(flare_err!(
                ErrorCode::InvalidParameter,
                "desired_conflict_strategy is required"
            ));
        }
        let applied_strategy = desired_strategy;

        let user_vo = UserId::new(user_id.clone()).map_err(|e| {
            flare_err!(
                ErrorCode::InvalidParameter,
                format!("invalid user_id: {}", e)
            )
        })?;
        let lookup = self.tenant_runtime.lookup(tenant_id).await;
        match &lookup {
            // 投影读不到（数据库抖动等）：不论策略都拒绝登记（fail-closed），但这是暂时故障，
            // 不是租户结论。不能用 `TENANT_UNAVAILABLE`：客户端收到它会终止会话、不再重连；
            // 这里按服务不可用上报，网关照常按内部错误关连接，客户端随后重连。与 HTTP 租户门
            // 回 503 而不是 403 一致。
            TenantLookup::Unavailable => {
                return Err(flare_err!(
                    ErrorCode::ServiceUnavailable,
                    "tenant runtime projection unavailable"
                ));
            }
            // 已知的停用 / 删除中租户，或严格策略下没有投影的租户：类型化原因，网关据此在
            // CONNECT_ACK 之后给客户端下发 KICKED `TENANT_UNAVAILABLE`，与建连拒绝、踢线、
            // HTTP 拒绝是同一个错误码。
            _ if !lookup.admits_connection(self.tenant_policy) => {
                return Err(flare_err!(
                    ErrorCode::PermissionDenied,
                    kick_reason::TENANT_UNAVAILABLE
                ));
            }
            _ => {}
        }
        let projected_cap = lookup.core_quota().max_online_devices_per_user;
        let max_devices = if projected_cap > 0 {
            projected_cap
        } else {
            self.max_online_devices_per_user
        };

        // 从 metadata 中提取 gateway_id（用于跨地区路由）
        // 如果 metadata 中没有 gateway_id，使用配置的默认值
        let gateway_id = request
            .metadata
            .get("gateway_id")
            .cloned()
            .unwrap_or_else(|| self.gateway_id.clone());

        // 提取设备优先级（默认为普通优先级=2）
        let device_priority = request.device_priority;

        // 提取 Token 版本（默认为0）
        let token_version = request.token_version;

        // 提取初始链接质量
        let connection_quality = request
            .initial_quality
            .as_ref()
            .and_then(|q| ConnectionQuality::from_proto(q).ok());

        // 创建新会话
        let device_vo = DeviceId::new(device_id.clone()).map_err(|e| {
            flare_err!(
                ErrorCode::InvalidParameter,
                format!("invalid device_id: {}", e)
            )
        })?;
        let priority_vo = DevicePriority::from_i32(device_priority);
        let token_vo = TokenVersion::from(token_version);
        let params = ConnectionCreateParams {
            user_id: user_vo.clone(),
            device_id: device_vo.clone(),
            tenant_id: tenant_id.to_owned(),
            device_platform: device_platform.to_string(),
            server_id: request.server_id.clone(),
            gateway_id: gateway_id.clone(),
            device_priority: priority_vo,
            token_version: token_vo,
            initial_quality: connection_quality.clone(),
            // CONNECT 元数据带来的初始状态；没带（未指定）就是前台。
            app_state: DeviceAppState::from_proto(request.app_state()),
            attention: DeviceAttention::from_proto(request.attention()),
        };
        let identity_session_id = request.metadata.get("identity_session_id").cloned();
        if identity_session_id
            .as_ref()
            .is_some_and(|sid| uuid::Uuid::parse_str(sid).is_err())
        {
            return Err(flare_err!(
                ErrorCode::PermissionDenied,
                "invalid authenticated identity session"
            ));
        }
        let session = Connection::create(params).with_identity_session_id(identity_session_id);
        let conversation_id = session.id().as_str().to_string();

        let gateway_connection_id = request.metadata.get("connection_id").ok_or_else(|| {
            flare_err!(
                ErrorCode::PermissionDenied,
                "authenticated gateway connection ID required"
            )
        })?;
        let evicted = self
            .repository
            .admit_connection(
                &session,
                gateway_connection_id,
                applied_strategy,
                max_devices,
            )
            .await
            .map_err(|error| {
                map_infra_error(
                    error,
                    ErrorCode::DatabaseError,
                    "Failed to atomically admit Online connection",
                )
            })?;
        self.remove_memory_evicted(&evicted).await;
        for old in &evicted {
            // 原因随挤掉的缘由：冲突策略挤掉的其他设备收到 DEVICE_CONFLICT，结束会话、不再重连。
            // 多网关时新设备所在网关的设备管理器不认识旧设备，旧设备只会收到这一条踢线；若报成
            // SESSION_REPLACED，它会自动重连回来再把新设备挤掉，两台设备来回互踢。
            if let Err(error) = self
                .repository
                .broadcast_user_kick(
                    tenant_id,
                    user_id,
                    Some(&old.device_id),
                    Some(&old.connection_id),
                    old.cause.kick_reason(),
                )
                .await
            {
                // Redis admission is already committed. Returning a login error
                // would leave the new physical socket registered with no
                // conversation ID at the gateway. The old session is gone from
                // authoritative storage and its next heartbeat will fail.
                warn!(tenant_id, user_id, connection_id = %old.connection_id, %error, "old connection kick publish failed after admission");
            }
        }
        // 准入已经提交：被顶下线的设备不论踢线通知有没有送到，绑定都要吊销。
        self.revoke_bindings_of_displaced_devices(tenant_id, user_id, device_id, &evicted);

        {
            let mut map = self.sessions.write().await;
            map.insert(
                conversation_id.clone(),
                InMemoryConnection {
                    session: session.clone(),
                },
            );
        }

        if let (Some(publisher), Some(_connection_id)) = (
            &self.connection_event_publisher,
            request.metadata.get("connection_id"),
        ) {
            let event = ConnectionEvent {
                user_id: user_id.clone(),
                device_id: Some(device_id.clone()),
                state: "registered".to_string(),
            };
            if let Err(e) = publisher.publish(&event).await {
                warn!(error = %e, "Failed to publish ConnectionRegistered event");
            }
        }

        info!(
            user_id = %user_id,
            tenant_id = %tenant_id,
            conversation_id = %conversation_id,
            device_id = %device_id,
            gateway_id = %gateway_id,
            "User logged in successfully"
        );

        Ok(LoginResponse {
            success: true,
            conversation_id,
            route_server: request.server_id,
            error_message: String::new(),
            applied_conflict_strategy: applied_strategy as i32,
        })
    }

    pub async fn logout(&self, ctx: &Context, request: LogoutRequest) -> Result<LogoutResponse> {
        let tenant_id = required_tenant(ctx)?;
        tracing::trace!(
            trace_id = %ctx.trace_id(),
            user_id = %request.user_id,
            conversation_id = %request.conversation_id,
            "Handling logout request"
        );

        let user_id = request.user_id.trim();
        let conversation_id = request.conversation_id.trim();
        if user_id.is_empty() {
            return Err(flare_err!(
                ErrorCode::InvalidParameter,
                "user_id is required"
            ));
        }
        let user_vo = UserId::new(user_id.to_string()).map_err(|e| {
            flare_err!(
                ErrorCode::InvalidParameter,
                format!("invalid user_id: {}", e)
            )
        })?;

        if conversation_id.is_empty() {
            return Err(flare_err!(
                ErrorCode::InvalidParameter,
                "conversation_id is required"
            ));
        }

        let session_vo = ConnectionId::from_string(conversation_id.to_string()).map_err(|e| {
            flare_err!(
                ErrorCode::InvalidParameter,
                format!("invalid conversation_id: {}", e)
            )
        })?;
        {
            let mut map = self.sessions.write().await;
            if map.get(conversation_id).is_some_and(|entry| {
                entry.session.tenant_id() == tenant_id
                    && entry.session.user_id().as_str() == user_id
            }) {
                map.remove(conversation_id);
            }
        }
        self.repository
            .remove_connection(tenant_id, &session_vo, &user_vo)
            .await
            .map_err(|e| {
                map_infra_error(e, ErrorCode::DatabaseError, "Failed to remove connection")
            })?;

        info!(
            user_id = %user_id,
            conversation_id = %conversation_id,
            "User logged out successfully"
        );

        Ok(LogoutResponse { success: true })
    }

    pub async fn heartbeat(
        &self,
        ctx: &Context,
        conversation_id: &str,
        user_id: &str,
        connection_quality: Option<&flare_proto::common::ConnectionQuality>,
    ) -> Result<HeartbeatResponse> {
        let tenant_id = required_tenant(ctx)?;
        tracing::trace!(
            trace_id = %ctx.trace_id(),
            user_id = %user_id,
            conversation_id = %conversation_id,
            "Handling heartbeat request"
        );

        {
            let mut map = self.sessions.write().await;
            if let Some(session) = map.get_mut(conversation_id).filter(|entry| {
                entry.session.tenant_id() == tenant_id
                    && entry.session.user_id().as_str() == user_id
            }) {
                let quality_opt =
                    connection_quality.and_then(|q| ConnectionQuality::from_proto(q).ok());
                session
                    .session
                    .refresh_heartbeat(quality_opt)
                    .map_err(|e| {
                        flare_im_server_runtime::error::FlareError::system((e).to_string())
                    })?;
            }
        }

        let user_vo = UserId::new(user_id.to_string()).map_err(|e| {
            flare_err!(
                ErrorCode::InvalidParameter,
                format!("invalid user_id: {}", e)
            )
        })?;
        let session_vo = ConnectionId::from_string(conversation_id.to_string()).map_err(|e| {
            flare_err!(
                ErrorCode::InvalidParameter,
                format!("invalid conversation_id: {}", e)
            )
        })?;
        self.repository
            .touch_connection(tenant_id, &session_vo, &user_vo)
            .await
            .map_err(|e| {
                map_infra_error(e, ErrorCode::DatabaseError, "Failed to touch connection")
            })?;

        Ok(HeartbeatResponse { success: true })
    }

    /// 记录客户端上报的设备状态（网关转发 DEVICE_STATE）。
    ///
    /// 只改这条会话的应用状态、注意力与角标，不算心跳：不续 TTL、不动最后活跃时间。会话已不存在
    /// 时 `success = false`，网关据此知道这条连接在 Online 已经没有记录。
    pub async fn report_device_state(
        &self,
        ctx: &Context,
        request: &ReportDeviceStateRequest,
    ) -> Result<ReportDeviceStateResponse> {
        let tenant_id = required_tenant(ctx)?;
        let user_id = request.user_id.as_str();
        let conversation_id = request.conversation_id.as_str();
        tracing::trace!(
            trace_id = %ctx.trace_id(),
            user_id = %user_id,
            conversation_id = %conversation_id,
            "Handling device state report"
        );

        let user_vo = UserId::new(user_id.to_string()).map_err(|e| {
            flare_err!(
                ErrorCode::InvalidParameter,
                format!("invalid user_id: {}", e)
            )
        })?;
        let session_vo = ConnectionId::from_string(conversation_id.to_string()).map_err(|e| {
            flare_err!(
                ErrorCode::InvalidParameter,
                format!("invalid conversation_id: {}", e)
            )
        })?;
        let update = DeviceStateUpdate {
            app_state: DeviceAppState::from_proto(request.app_state()),
            attention: DeviceAttention::from_proto(request.attention()),
            badge: request.badge,
        };

        let recorded = self
            .repository
            .report_device_state(tenant_id, &session_vo, &user_vo, update)
            .await
            .map_err(|e| {
                map_infra_error(e, ErrorCode::DatabaseError, "Failed to record device state")
            })?;

        if recorded {
            let mut map = self.sessions.write().await;
            if let Some(entry) = map.get_mut(conversation_id).filter(|entry| {
                entry.session.tenant_id() == tenant_id
                    && entry.session.user_id().as_str() == user_id
            }) {
                entry
                    .session
                    .report_device_state(update, chrono::Utc::now());
            }
        }

        Ok(ReportDeviceStateResponse { success: recorded })
    }

    pub async fn get_online_status(
        &self,
        ctx: &Context,
        user_ids: &[String],
    ) -> Result<GetOnlineStatusResponse> {
        let tenant_id = required_tenant(ctx)?;
        tracing::trace!(
            trace_id = %ctx.trace_id(),
            user_count = %user_ids.len(),
            "Handling get online status request"
        );

        let statuses = self
            .repository
            .fetch_statuses(tenant_id, user_ids)
            .await
            .map_err(|e| {
                map_infra_error(e, ErrorCode::DatabaseError, "Failed to fetch statuses")
            })?;

        let mut result = HashMap::new();
        for user_id in user_ids {
            let status = statuses
                .get(user_id)
                .cloned()
                .unwrap_or_else(|| OnlineStatusRecord {
                    online: false,
                    server_id: String::new(),
                    gateway_id: None,
                    cluster_id: None,
                    last_seen: None,
                    device_id: None,
                    device_platform: None,
                });
            result.insert(
                user_id.clone(),
                OnlineStatus {
                    online: status.online,
                    server_id: status.server_id,
                    cluster_id: status.cluster_id.unwrap_or_default(),
                    last_seen: status.last_seen.as_ref().map(|dt| Timestamp {
                        seconds: dt.timestamp(),
                        nanos: dt.timestamp_subsec_nanos() as i32,
                    }),
                    device_id: status.device_id.unwrap_or_default(),
                    device_platform: status.device_platform.unwrap_or_default(),
                    gateway_id: status.gateway_id.unwrap_or_default(), // 返回 gateway_id 用于跨地区路由
                },
            );
        }

        Ok(GetOnlineStatusResponse { statuses: result })
    }
}

fn required_tenant(ctx: &Context) -> Result<&str> {
    let tenant_id = ctx
        .tenant_id()
        .ok_or_else(|| flare_err!(ErrorCode::PermissionDenied, "verified tenant is required"))?;
    if !is_valid_tenant_id(tenant_id) {
        return Err(flare_err!(
            ErrorCode::PermissionDenied,
            "invalid tenant in context"
        ));
    }
    Ok(tenant_id)
}

/// Noop ConversationRepository 实现
pub struct NoopConversationRepository;

impl ConversationRepository for NoopConversationRepository {
    async fn save_connection(
        &self,
        _connection: &Connection,
    ) -> flare_im_server_runtime::error::Result<()> {
        Ok(())
    }
    async fn admit_connection(
        &self,
        _connection: &Connection,
        _gateway_connection_id: &str,
        _strategy: DeviceConflictStrategy,
        _max_devices: u32,
    ) -> flare_im_server_runtime::error::Result<Vec<EvictedConnection>> {
        Ok(Vec::new())
    }
    async fn remove_connection(
        &self,
        _tenant_id: &str,
        _conversation_id: &ConnectionId,
        _user_id: &UserId,
    ) -> flare_im_server_runtime::error::Result<()> {
        Ok(())
    }
    async fn touch_connection(
        &self,
        _tenant_id: &str,
        _conversation_id: &ConnectionId,
        _user_id: &UserId,
    ) -> flare_im_server_runtime::error::Result<()> {
        Ok(())
    }
    async fn fetch_statuses(
        &self,
        _tenant_id: &str,
        _user_ids: &[String],
    ) -> flare_im_server_runtime::error::Result<HashMap<String, OnlineStatusRecord>> {
        Ok(HashMap::new())
    }
    async fn get_user_connections(
        &self,
        _tenant_id: &str,
        _user_id: &UserId,
    ) -> flare_im_server_runtime::error::Result<Vec<Connection>> {
        Ok(vec![])
    }
    async fn remove_user_connections(
        &self,
        _tenant_id: &str,
        _user_id: &UserId,
        _device_ids: Option<&[DeviceId]>,
    ) -> flare_im_server_runtime::error::Result<()> {
        Ok(())
    }
    async fn get_connection_by_device(
        &self,
        _tenant_id: &str,
        _user_id: &UserId,
        _device_id: &DeviceId,
    ) -> flare_im_server_runtime::error::Result<Option<Connection>> {
        Ok(None)
    }
    async fn list_user_connections(
        &self,
        _ctx: &Context,
    ) -> flare_im_server_runtime::error::Result<Vec<Connection>> {
        Ok(vec![])
    }
    async fn scan_tenant_sessions(
        &self,
        _tenant_id: &str,
        _cursor: u64,
        _count: usize,
    ) -> flare_im_server_runtime::error::Result<(u64, Vec<String>)> {
        Ok((0, vec![]))
    }
    async fn unindex_tenant_session(
        &self,
        _tenant_id: &str,
        _member: &str,
    ) -> flare_im_server_runtime::error::Result<()> {
        Ok(())
    }
    async fn broadcast_user_kick(
        &self,
        _tenant_id: &str,
        _user_id: &str,
        _device_id: Option<&str>,
        _connection_id: Option<&str>,
        _reason: &str,
    ) -> flare_im_server_runtime::error::Result<()> {
        Ok(())
    }
}

/// 默认的在线状态服务类型
pub type DefaultOnlineStatusService =
    OnlineStatusService<NoopConversationRepository, NoopConnectionEventPublisher>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::repository::EvictionCause;
    use flare_im_core_contracts::domain::tenant::{TenantRuntimeSnapshot, TenantStatus};
    use flare_im_core_service_kit::tenant_runtime::{
        TenantRuntimeCacheOptions, TenantRuntimeSource,
    };

    struct OneTenant(TenantStatus);

    #[async_trait::async_trait]
    impl TenantRuntimeSource for OneTenant {
        async fn load(
            &self,
            tenant_id: &str,
        ) -> std::result::Result<Option<TenantRuntimeSnapshot>, String> {
            Ok(Some(TenantRuntimeSnapshot {
                tenant_id: tenant_id.to_string(),
                status: self.0,
                quota: Default::default(),
                version: 1,
            }))
        }
    }

    /// 控制面从没投影过这个租户。
    struct NoProjection;

    #[async_trait::async_trait]
    impl TenantRuntimeSource for NoProjection {
        async fn load(
            &self,
            _tenant_id: &str,
        ) -> std::result::Result<Option<TenantRuntimeSnapshot>, String> {
            Ok(None)
        }
    }

    /// 投影库读不到（如 PG 抖动）。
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

    fn service_with(
        source: impl TenantRuntimeSource,
        policy: TenantAccessPolicy,
    ) -> DefaultOnlineStatusService {
        DefaultOnlineStatusService::new(
            Arc::new(NoopConversationRepository),
            "gateway-test".to_string(),
        )
        .with_tenant_runtime(
            TenantRuntimeCache::with_source(Arc::new(source), TenantRuntimeCacheOptions::default()),
            policy,
            0,
        )
    }

    async fn login_alice(service: &DefaultOnlineStatusService) -> Result<LoginResponse> {
        let ctx = Context::root()
            .with_tenant_id("tenant-a")
            .with_user_id("alice");
        service
            .login(
                &ctx,
                LoginRequest {
                    user_id: "alice".to_string(),
                    device_id: "device-a".to_string(),
                    device_platform: "web".to_string(),
                    desired_conflict_strategy: DeviceConflictStrategy::Coexist as i32,
                    metadata: HashMap::from([("connection_id".to_string(), "conn-a".to_string())]),
                    ..Default::default()
                },
            )
            .await
    }

    /// 停用 / 删除中的租户登记会话被拒，原因是类型化的 `TENANT_UNAVAILABLE`：网关据此在 CONNECT_ACK
    /// 之后给客户端下发同一个原因，而不是无原因关连接。
    #[tokio::test]
    async fn login_of_an_unavailable_tenant_is_rejected_with_a_typed_reason() {
        for status in [TenantStatus::Suspended, TenantStatus::Deleting] {
            let service = service_with(OneTenant(status), TenantAccessPolicy::Lenient);

            let error = login_alice(&service)
                .await
                .expect_err("unavailable tenant must not log in");

            assert_eq!(
                error.code(),
                Some(ErrorCode::PermissionDenied),
                "{status:?}"
            );
            assert_eq!(
                error.reason(),
                kick_reason::TENANT_UNAVAILABLE,
                "{status:?}"
            );
        }
    }

    /// 没有投影的租户：严格策略按租户不可用拒绝（类型化原因），宽松策略放行。
    #[tokio::test]
    async fn an_unprojected_tenant_follows_the_policy() {
        let strict = service_with(NoProjection, TenantAccessPolicy::Strict);
        let error = login_alice(&strict)
            .await
            .expect_err("strict policy rejects an unprojected tenant");
        assert_eq!(error.code(), Some(ErrorCode::PermissionDenied));
        assert_eq!(error.reason(), kick_reason::TENANT_UNAVAILABLE);

        let lenient = service_with(NoProjection, TenantAccessPolicy::Lenient);
        login_alice(&lenient)
            .await
            .expect("lenient policy admits an unprojected tenant");
    }

    /// 一次踢线广播：`(device_id, connection_id, reason)`。
    type Kick = (Option<String>, Option<String>, String);

    /// 准入挤掉的连接各按缘由收到踢线；其余操作与 [`NoopConversationRepository`] 相同。
    struct EvictingRepository {
        evicted: Vec<EvictedConnection>,
        kicks: std::sync::Mutex<Vec<Kick>>,
    }

    impl ConversationRepository for EvictingRepository {
        async fn save_connection(&self, connection: &Connection) -> Result<()> {
            NoopConversationRepository.save_connection(connection).await
        }
        async fn admit_connection(
            &self,
            _connection: &Connection,
            _gateway_connection_id: &str,
            _strategy: DeviceConflictStrategy,
            _max_devices: u32,
        ) -> Result<Vec<EvictedConnection>> {
            Ok(self.evicted.clone())
        }
        async fn remove_connection(
            &self,
            tenant_id: &str,
            conversation_id: &ConnectionId,
            user_id: &UserId,
        ) -> Result<()> {
            NoopConversationRepository
                .remove_connection(tenant_id, conversation_id, user_id)
                .await
        }
        async fn touch_connection(
            &self,
            tenant_id: &str,
            conversation_id: &ConnectionId,
            user_id: &UserId,
        ) -> Result<()> {
            NoopConversationRepository
                .touch_connection(tenant_id, conversation_id, user_id)
                .await
        }
        async fn fetch_statuses(
            &self,
            tenant_id: &str,
            user_ids: &[String],
        ) -> Result<HashMap<String, OnlineStatusRecord>> {
            NoopConversationRepository
                .fetch_statuses(tenant_id, user_ids)
                .await
        }
        async fn get_user_connections(
            &self,
            tenant_id: &str,
            user_id: &UserId,
        ) -> Result<Vec<Connection>> {
            NoopConversationRepository
                .get_user_connections(tenant_id, user_id)
                .await
        }
        async fn remove_user_connections(
            &self,
            tenant_id: &str,
            user_id: &UserId,
            device_ids: Option<&[DeviceId]>,
        ) -> Result<()> {
            NoopConversationRepository
                .remove_user_connections(tenant_id, user_id, device_ids)
                .await
        }
        async fn get_connection_by_device(
            &self,
            tenant_id: &str,
            user_id: &UserId,
            device_id: &DeviceId,
        ) -> Result<Option<Connection>> {
            NoopConversationRepository
                .get_connection_by_device(tenant_id, user_id, device_id)
                .await
        }
        async fn list_user_connections(&self, ctx: &Context) -> Result<Vec<Connection>> {
            NoopConversationRepository.list_user_connections(ctx).await
        }
        async fn scan_tenant_sessions(
            &self,
            tenant_id: &str,
            cursor: u64,
            count: usize,
        ) -> Result<(u64, Vec<String>)> {
            NoopConversationRepository
                .scan_tenant_sessions(tenant_id, cursor, count)
                .await
        }
        async fn unindex_tenant_session(&self, tenant_id: &str, member: &str) -> Result<()> {
            NoopConversationRepository
                .unindex_tenant_session(tenant_id, member)
                .await
        }
        async fn broadcast_user_kick(
            &self,
            _tenant_id: &str,
            _user_id: &str,
            device_id: Option<&str>,
            connection_id: Option<&str>,
            reason: &str,
        ) -> Result<()> {
            self.kicks.lock().unwrap().push((
                device_id.map(str::to_owned),
                connection_id.map(str::to_owned),
                reason.to_owned(),
            ));
            Ok(())
        }
    }

    fn evicted(device: &str, physical: &str, cause: EvictionCause) -> EvictedConnection {
        EvictedConnection {
            conversation_id: format!("session-{physical}"),
            device_id: device.to_string(),
            connection_id: physical.to_string(),
            cause,
        }
    }

    /// 冲突策略挤掉的其他设备收到 DEVICE_CONFLICT（结束会话、不再重连），同设备接替与超出设备数
    /// 上限收到 SESSION_REPLACED。多网关时新设备所在网关不认识旧设备，旧设备只收到这一条踢线：
    /// 报成 SESSION_REPLACED 的话它会重连回来再挤掉新设备，两台设备来回互踢。
    #[tokio::test]
    async fn evicted_connections_are_kicked_with_the_reason_for_their_eviction() {
        let repository = Arc::new(EvictingRepository {
            evicted: vec![
                evicted("pc-old", "conn-pc-old", EvictionCause::DeviceConflict),
                evicted("device-a", "conn-a-old", EvictionCause::Replaced),
                evicted("web-oldest", "conn-web-oldest", EvictionCause::DeviceCap),
            ],
            kicks: std::sync::Mutex::new(Vec::new()),
        });
        let service = OnlineStatusService::<_, NoopConnectionEventPublisher>::new(
            Arc::clone(&repository),
            "gateway-test".to_string(),
        )
        .with_tenant_runtime(
            TenantRuntimeCache::with_source(
                Arc::new(NoProjection),
                TenantRuntimeCacheOptions::default(),
            ),
            TenantAccessPolicy::Lenient,
            0,
        );
        let ctx = Context::root()
            .with_tenant_id("tenant-a")
            .with_user_id("alice");

        service
            .login(
                &ctx,
                LoginRequest {
                    user_id: "alice".to_string(),
                    device_id: "device-a".to_string(),
                    device_platform: "pc".to_string(),
                    desired_conflict_strategy: DeviceConflictStrategy::PlatformExclusive as i32,
                    metadata: HashMap::from([("connection_id".to_string(), "conn-a".to_string())]),
                    ..Default::default()
                },
            )
            .await
            .expect("login admits the new device");

        let kick = |device: &str, physical: &str, reason: &str| {
            (
                Some(device.to_string()),
                Some(physical.to_string()),
                reason.to_string(),
            )
        };
        assert_eq!(
            *repository.kicks.lock().unwrap(),
            vec![
                kick("pc-old", "conn-pc-old", kick_reason::DEVICE_CONFLICT),
                kick("device-a", "conn-a-old", kick_reason::SESSION_REPLACED),
                kick(
                    "web-oldest",
                    "conn-web-oldest",
                    kick_reason::SESSION_REPLACED
                ),
            ]
        );
    }

    /// 记下提交的推送绑定吊销请求。
    #[derive(Default)]
    struct RecordedRevocations(std::sync::Mutex<Vec<BindingRevocation>>);

    impl BindingRevocationSink for RecordedRevocations {
        fn submit(&self, revocation: BindingRevocation) {
            self.0.lock().unwrap().push(revocation);
        }
    }

    /// 准入时挤掉 `evicted` 的服务，吊销请求记进 `revocations`。
    fn evicting_service(
        evicted: Vec<EvictedConnection>,
        revocations: &Arc<RecordedRevocations>,
    ) -> OnlineStatusService<EvictingRepository> {
        OnlineStatusService::<_, NoopConnectionEventPublisher>::new(
            Arc::new(EvictingRepository {
                evicted,
                kicks: std::sync::Mutex::new(Vec::new()),
            }),
            "gateway-test".to_string(),
        )
        .with_binding_revocations(Some(revocations.clone() as Arc<dyn BindingRevocationSink>))
    }

    /// alice 的 `device-a`（PC）以平台互斥策略登录。
    async fn login_device_a(service: &OnlineStatusService<EvictingRepository>) -> LoginResponse {
        let ctx = Context::root()
            .with_tenant_id("tenant-a")
            .with_user_id("alice");
        service
            .login(
                &ctx,
                LoginRequest {
                    user_id: "alice".to_string(),
                    device_id: "device-a".to_string(),
                    device_platform: "pc".to_string(),
                    desired_conflict_strategy: DeviceConflictStrategy::PlatformExclusive as i32,
                    metadata: HashMap::from([("connection_id".to_string(), "conn-a".to_string())]),
                    ..Default::default()
                },
            )
            .await
            .expect("login admits the new device")
    }

    /// 冲突策略把另一台设备顶下线：吊销那台设备的推送绑定，一台设备只报一次。同设备接替与超出
    /// 设备数上限被挤掉的不吊销。
    #[tokio::test]
    async fn a_login_that_displaces_another_device_revokes_its_push_bindings() {
        let revocations = Arc::new(RecordedRevocations::default());
        let service = evicting_service(
            vec![
                evicted("pc-old", "conn-pc-old", EvictionCause::DeviceConflict),
                evicted("pc-old", "conn-pc-old-2", EvictionCause::DeviceConflict),
                evicted("device-a", "conn-a-old", EvictionCause::Replaced),
                evicted("web-oldest", "conn-web-oldest", EvictionCause::DeviceCap),
            ],
            &revocations,
        );

        let before_ms = chrono::Utc::now().timestamp_millis();
        login_device_a(&service).await;
        let after_ms = chrono::Utc::now().timestamp_millis();

        let recorded = revocations.0.lock().unwrap().clone();
        assert_eq!(recorded.len(), 1);
        // 登记时刻的上限是顶下线发生的那一刻。
        let displaced_at_ms = recorded[0].registered_before_ms;
        assert!((before_ms..=after_ms).contains(&displaced_at_ms));
        assert_eq!(
            recorded,
            vec![BindingRevocation::device(
                "tenant-a",
                "alice",
                "pc-old",
                BindingRevocationReason::DeviceReplaced,
                displaced_at_ms,
            )]
        );
    }

    /// 同一台设备重新登录（重连接替旧连接）：绑定还是这台设备的，什么都不吊销。
    #[tokio::test]
    async fn a_relogin_of_the_same_device_revokes_nothing() {
        let revocations = Arc::new(RecordedRevocations::default());
        let service = evicting_service(
            vec![
                evicted("device-a", "conn-a-old", EvictionCause::Replaced),
                // 即便被报成设备冲突，同一个设备 ID 也不吊销。
                evicted("device-a", "conn-a-older", EvictionCause::DeviceConflict),
            ],
            &revocations,
        );

        login_device_a(&service).await;

        assert!(revocations.0.lock().unwrap().is_empty());
    }

    /// 没挤掉任何设备的登录、之后的正常登出：都不吊销绑定。登出的设备登录仍可能有效（客户端
    /// 主动登出时自己吊销），断开更不是登出。
    #[tokio::test]
    async fn a_plain_login_and_logout_revoke_nothing() {
        let revocations = Arc::new(RecordedRevocations::default());
        let service = evicting_service(Vec::new(), &revocations);
        let ctx = Context::root()
            .with_tenant_id("tenant-a")
            .with_user_id("alice");

        let login = login_device_a(&service).await;
        service
            .logout(
                &ctx,
                LogoutRequest {
                    user_id: "alice".to_string(),
                    conversation_id: login.conversation_id,
                },
            )
            .await
            .expect("logout removes the session");

        assert!(revocations.0.lock().unwrap().is_empty());
    }

    /// 投影库读不到时仍然拒绝登记（两种策略都是），但报的是暂时故障，不是 `TENANT_UNAVAILABLE`：
    /// 后者会让客户端终止会话、不再重连，一次数据库抖动就会把这段时间里连进来的客户端全部挂在离线。
    #[tokio::test]
    async fn a_projection_outage_fails_the_login_transiently() {
        for policy in [TenantAccessPolicy::Lenient, TenantAccessPolicy::Strict] {
            let service = service_with(UnreachableProjection, policy);

            let error = login_alice(&service)
                .await
                .expect_err("login must fail closed while the projection is unreachable");

            assert_eq!(
                error.code(),
                Some(ErrorCode::ServiceUnavailable),
                "{policy:?}"
            );
            assert_ne!(
                error.reason(),
                kick_reason::TENANT_UNAVAILABLE,
                "{policy:?}"
            );
        }
    }
}
