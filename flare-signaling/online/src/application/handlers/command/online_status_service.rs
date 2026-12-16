//! 在线状态领域服务 - 包含所有业务逻辑实现

use std::collections::HashMap;
use std::sync::Arc;

use flare_im_core_contracts::ConnectionEvent;
use flare_im_core_contracts::domain::app::is_valid_app_id;
use flare_im_core_service_kit::app_runtime::{AppAccessPolicy, AppLookup, AppRuntimeCache};
use flare_im_server_runtime::context::Context;
use flare_im_server_runtime::error::{ErrorCode, Result, map_infra_error};
use flare_im_server_runtime::flare_err;
use tokio::sync::RwLock;
use tracing::{info, warn};

use crate::domain::aggregate::{Connection, ConnectionCreateParams};
use crate::domain::aggregate::{
    ConnectionId, ConnectionQuality, DeviceConflictStrategy, DeviceId, DeviceStateUpdate, UserId,
};
use crate::domain::aggregate::{LoginAttempt, LoginOutcome, OnlineStatusRecord};
use crate::domain::ports::connection_event_publisher::{
    ConnectionEventPublisher, NoopConnectionEventPublisher,
};
use crate::domain::ports::push_binding::{
    BindingRevocation, BindingRevocationReason, BindingRevocationSink,
};
use crate::domain::write_repo::{
    ConversationRepository, EvictedConnection, EvictionCause, kick_reason,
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
    app_runtime: AppRuntimeCache,
    app_policy: AppAccessPolicy,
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
            app_runtime: AppRuntimeCache::disabled(),
            app_policy: AppAccessPolicy::Lenient,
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
        app_id: &str,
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
                app_id,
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

    pub fn with_app_runtime(
        mut self,
        app_runtime: AppRuntimeCache,
        app_policy: AppAccessPolicy,
        max_online_devices_per_user: u32,
    ) -> Self {
        self.app_runtime = app_runtime;
        self.app_policy = app_policy;
        self.max_online_devices_per_user = max_online_devices_per_user;
        self
    }

    async fn remove_memory_evicted(&self, evicted: &[EvictedConnection]) {
        let mut map = self.sessions.write().await;
        for item in evicted {
            map.remove(&item.conversation_id);
        }
    }

    pub async fn login(&self, ctx: &Context, attempt: LoginAttempt) -> Result<LoginOutcome> {
        let app_id = required_app(ctx)?;
        tracing::trace!(
            trace_id = %ctx.trace_id(),
            user_id = %attempt.user_id,
            device_id = %attempt.device_id,
            "Handling login request"
        );
        let applied_strategy = validate_login(&attempt)?;
        let user_vo = UserId::new(attempt.user_id.clone()).map_err(|e| {
            flare_err!(
                ErrorCode::InvalidParameter,
                format!("invalid user_id: {}", e)
            )
        })?;
        let max_devices = self.admitted_device_cap(app_id).await?;
        let gateway_id = attempt
            .gateway_id
            .clone()
            .unwrap_or_else(|| self.gateway_id.clone());
        let session = new_connection(app_id, user_vo, &gateway_id, &attempt)?;
        let conversation_id = session.id().as_str().to_string();
        let user_id = attempt.user_id.as_str();
        let device_id = attempt.device_id.as_str();

        let gateway_connection_id = attempt.gateway_connection_id.as_deref().ok_or_else(|| {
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
        self.kick_evicted(app_id, user_id, &evicted).await;
        // 准入已经提交：被顶下线的设备不论踢线通知有没有送到，绑定都要吊销。
        self.revoke_bindings_of_displaced_devices(app_id, user_id, device_id, &evicted);

        self.sessions.write().await.insert(
            conversation_id.clone(),
            InMemoryConnection {
                session: session.clone(),
            },
        );

        if let Some(publisher) = &self.connection_event_publisher {
            let event = ConnectionEvent {
                user_id: user_id.to_string(),
                device_id: Some(device_id.to_string()),
                state: "registered".to_string(),
            };
            if let Err(e) = publisher.publish(&event).await {
                warn!(error = %e, "Failed to publish ConnectionRegistered event");
            }
        }

        info!(
            user_id = %user_id,
            app_id = %app_id,
            conversation_id = %conversation_id,
            device_id = %device_id,
            gateway_id = %gateway_id,
            "User logged in successfully"
        );

        Ok(LoginOutcome {
            conversation_id,
            route_server: attempt.server_id,
            applied_strategy,
        })
    }

    /// 应用闸门放行后这位用户可同时在线的设备数：投影里配了就用投影的，否则用本服务的配置。
    async fn admitted_device_cap(&self, app_id: &str) -> Result<u32> {
        let lookup = self.app_runtime.lookup(app_id).await;
        match &lookup {
            // 投影读不到（数据库抖动等）：不论策略都拒绝登记（fail-closed），但这是暂时故障，
            // 不是应用结论。不能用 `APP_UNAVAILABLE`：客户端收到它会终止会话、不再重连；
            // 这里按服务不可用上报，网关照常按内部错误关连接，客户端随后重连。与 HTTP 应用门
            // 回 503 而不是 403 一致。
            AppLookup::Unavailable => {
                return Err(flare_err!(
                    ErrorCode::ServiceUnavailable,
                    "app runtime projection unavailable"
                ));
            }
            // 已知的停用 / 删除中应用，或严格策略下没有投影的应用：类型化原因，网关据此在
            // CONNECT_ACK 之后给客户端下发 KICKED `APP_UNAVAILABLE`，与建连拒绝、踢线、
            // HTTP 拒绝是同一个错误码。
            _ if !lookup.admits_connection(self.app_policy) => {
                return Err(flare_err!(
                    ErrorCode::PermissionDenied,
                    kick_reason::APP_UNAVAILABLE
                ));
            }
            _ => {}
        }
        let projected_cap = lookup.core_quota().max_online_devices_per_user;
        Ok(if projected_cap > 0 {
            projected_cap
        } else {
            self.max_online_devices_per_user
        })
    }

    /// 通知准入挤掉的旧连接下线。
    async fn kick_evicted(&self, app_id: &str, user_id: &str, evicted: &[EvictedConnection]) {
        for old in evicted {
            // 原因随挤掉的缘由：冲突策略挤掉的其他设备收到 DEVICE_CONFLICT，结束会话、不再重连。
            // 多网关时新设备所在网关的设备管理器不认识旧设备，旧设备只会收到这一条踢线；若报成
            // SESSION_REPLACED，它会自动重连回来再把新设备挤掉，两台设备来回互踢。
            if let Err(error) = self
                .repository
                .broadcast_user_kick(
                    app_id,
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
                warn!(app_id, user_id, connection_id = %old.connection_id, %error, "old connection kick publish failed after admission");
            }
        }
    }

    pub async fn logout(&self, ctx: &Context, user_id: &str, conversation_id: &str) -> Result<()> {
        let app_id = required_app(ctx)?;
        tracing::trace!(
            trace_id = %ctx.trace_id(),
            user_id = %user_id,
            conversation_id = %conversation_id,
            "Handling logout request"
        );

        let user_id = user_id.trim();
        let conversation_id = conversation_id.trim();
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
                entry.session.app_id() == app_id && entry.session.user_id().as_str() == user_id
            }) {
                map.remove(conversation_id);
            }
        }
        self.repository
            .remove_connection(app_id, &session_vo, &user_vo)
            .await
            .map_err(|e| {
                map_infra_error(e, ErrorCode::DatabaseError, "Failed to remove connection")
            })?;
        self.announce_attention(app_id, &user_vo).await;

        info!(
            user_id = %user_id,
            conversation_id = %conversation_id,
            "User logged out successfully"
        );

        Ok(())
    }

    pub async fn heartbeat(
        &self,
        ctx: &Context,
        conversation_id: &str,
        user_id: &str,
        connection_quality: Option<ConnectionQuality>,
    ) -> Result<()> {
        let app_id = required_app(ctx)?;
        tracing::trace!(
            trace_id = %ctx.trace_id(),
            user_id = %user_id,
            conversation_id = %conversation_id,
            "Handling heartbeat request"
        );

        {
            let mut map = self.sessions.write().await;
            if let Some(session) = map.get_mut(conversation_id).filter(|entry| {
                entry.session.app_id() == app_id && entry.session.user_id().as_str() == user_id
            }) {
                session
                    .session
                    .refresh_heartbeat(connection_quality)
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
            .touch_connection(app_id, &session_vo, &user_vo)
            .await
            .map_err(|e| {
                map_infra_error(e, ErrorCode::DatabaseError, "Failed to touch connection")
            })?;

        Ok(())
    }

    /// 记录客户端上报的设备状态（网关转发 DEVICE_STATE）。
    ///
    /// 只改这条会话的应用状态、注意力与角标，不算心跳：不续 TTL、不动最后活跃时间。会话已不存在
    /// 时返回 `false`，网关据此知道这条连接在 Online 已经没有记录。
    pub async fn report_device_state(
        &self,
        ctx: &Context,
        user_id: &str,
        conversation_id: &str,
        update: DeviceStateUpdate,
    ) -> Result<bool> {
        let app_id = required_app(ctx)?;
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
        let recorded = self
            .repository
            .report_device_state(app_id, &session_vo, &user_vo, update)
            .await
            .map_err(|e| {
                map_infra_error(e, ErrorCode::DatabaseError, "Failed to record device state")
            })?;

        if recorded {
            let mut map = self.sessions.write().await;
            if let Some(entry) = map.get_mut(conversation_id).filter(|entry| {
                entry.session.app_id() == app_id && entry.session.user_id().as_str() == user_id
            }) {
                entry
                    .session
                    .report_device_state(update, chrono::Utc::now());
            }
            self.announce_attention(app_id, &user_vo).await;
        }

        Ok(recorded)
    }

    /// 把用户此刻在用的设备（[`Connection::attentive`]）广播给各网关，网关告诉这个用户的每条连接
    /// 有没有别的设备在用，链路在线的设备据此按多端策略提醒。尽力而为：失败只记日志，这个用户下一次
    /// 上报或登出时再发。
    ///
    /// shortcut: 踢线、网关失联清扫、TTL 过期移除的会话不广播，在用的设备这样消失后，别的设备要等
    /// 这个用户下一次上报或登出才知道；要补就在那几处移除之后也调这里。
    async fn announce_attention(&self, app_id: &str, user_id: &UserId) {
        let connections = match self.repository.get_user_connections(app_id, user_id).await {
            Ok(connections) if !connections.is_empty() => connections,
            Ok(_) => return,
            Err(error) => {
                warn!(app_id, user_id = %user_id.as_str(), %error, "reading devices for attention failed");
                return;
            }
        };
        let attentive: Vec<String> = connections
            .iter()
            .filter(|connection| connection.attentive())
            .map(|connection| connection.device_id().as_str().to_owned())
            .collect();
        if let Err(error) = self
            .repository
            .broadcast_device_attention(app_id, user_id.as_str(), &attentive)
            .await
        {
            warn!(app_id, user_id = %user_id.as_str(), %error, "device attention broadcast failed");
        }
    }

    pub async fn get_online_status(
        &self,
        ctx: &Context,
        user_ids: &[String],
    ) -> Result<HashMap<String, OnlineStatusRecord>> {
        let app_id = required_app(ctx)?;
        tracing::trace!(
            trace_id = %ctx.trace_id(),
            user_count = %user_ids.len(),
            "Handling get online status request"
        );

        let statuses = self
            .repository
            .fetch_statuses(app_id, user_ids)
            .await
            .map_err(|e| {
                map_infra_error(e, ErrorCode::DatabaseError, "Failed to fetch statuses")
            })?;

        Ok(user_ids
            .iter()
            .map(|user_id| {
                let status = statuses
                    .get(user_id)
                    .cloned()
                    .unwrap_or_else(OnlineStatusRecord::offline);
                (user_id.clone(), status)
            })
            .collect())
    }
}

fn required_app(ctx: &Context) -> Result<&str> {
    let app_id = ctx
        .app_id()
        .ok_or_else(|| flare_err!(ErrorCode::PermissionDenied, "verified app is required"))?;
    if !is_valid_app_id(app_id) {
        return Err(flare_err!(
            ErrorCode::PermissionDenied,
            "invalid app in context"
        ));
    }
    Ok(app_id)
}

/// 登录请求里必须有的：用户、设备与冲突策略。返回这次登录采用的策略。
fn validate_login(attempt: &LoginAttempt) -> Result<DeviceConflictStrategy> {
    if attempt.user_id.is_empty() {
        return Err(flare_err!(
            ErrorCode::InvalidParameter,
            "user_id is required"
        ));
    }
    if attempt.device_id.is_empty() {
        return Err(flare_err!(
            ErrorCode::InvalidParameter,
            "device_id is required"
        ));
    }
    attempt.conflict_strategy.ok_or_else(|| {
        flare_err!(
            ErrorCode::InvalidParameter,
            "desired_conflict_strategy is required"
        )
    })
}

/// 这次登录要登记的会话。
fn new_connection(
    app_id: &str,
    user_id: UserId,
    gateway_id: &str,
    attempt: &LoginAttempt,
) -> Result<Connection> {
    let device_id = DeviceId::new(attempt.device_id.clone()).map_err(|e| {
        flare_err!(
            ErrorCode::InvalidParameter,
            format!("invalid device_id: {}", e)
        )
    })?;
    let identity_session_id = attempt.identity_session_id.clone();
    if identity_session_id
        .as_ref()
        .is_some_and(|sid| uuid::Uuid::parse_str(sid).is_err())
    {
        return Err(flare_err!(
            ErrorCode::PermissionDenied,
            "invalid authenticated identity session"
        ));
    }
    let params = ConnectionCreateParams {
        user_id,
        device_id,
        app_id: app_id.to_owned(),
        device_platform: attempt.device_platform.clone(),
        server_id: attempt.server_id.clone(),
        gateway_id: gateway_id.to_owned(),
        device_priority: attempt.device_priority,
        token_version: attempt.token_version,
        initial_quality: attempt.initial_quality.clone(),
        // CONNECT 元数据带来的初始状态；没带（未指定）就是前台。
        app_state: attempt.app_state,
        attention: attempt.attention,
    };
    Ok(Connection::create(params).with_identity_session_id(identity_session_id))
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
        _app_id: &str,
        _conversation_id: &ConnectionId,
        _user_id: &UserId,
    ) -> flare_im_server_runtime::error::Result<()> {
        Ok(())
    }
    async fn touch_connection(
        &self,
        _app_id: &str,
        _conversation_id: &ConnectionId,
        _user_id: &UserId,
    ) -> flare_im_server_runtime::error::Result<()> {
        Ok(())
    }
    async fn fetch_statuses(
        &self,
        _app_id: &str,
        _user_ids: &[String],
    ) -> flare_im_server_runtime::error::Result<HashMap<String, OnlineStatusRecord>> {
        Ok(HashMap::new())
    }
    async fn get_user_connections(
        &self,
        _app_id: &str,
        _user_id: &UserId,
    ) -> flare_im_server_runtime::error::Result<Vec<Connection>> {
        Ok(vec![])
    }
    async fn remove_user_connections(
        &self,
        _app_id: &str,
        _user_id: &UserId,
        _device_ids: Option<&[DeviceId]>,
    ) -> flare_im_server_runtime::error::Result<()> {
        Ok(())
    }
    async fn get_connection_by_device(
        &self,
        _app_id: &str,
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
    async fn scan_app_sessions(
        &self,
        _app_id: &str,
        _cursor: u64,
        _count: usize,
    ) -> flare_im_server_runtime::error::Result<(u64, Vec<String>)> {
        Ok((0, vec![]))
    }
    async fn unindex_app_session(
        &self,
        _app_id: &str,
        _member: &str,
    ) -> flare_im_server_runtime::error::Result<()> {
        Ok(())
    }
    async fn broadcast_user_kick(
        &self,
        _app_id: &str,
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
    use crate::domain::write_repo::EvictionCause;
    use flare_im_core_contracts::domain::app::{AppRuntimeSnapshot, AppStatus};
    use flare_im_core_service_kit::app_runtime::{AppRuntimeCacheOptions, AppRuntimeSource};

    struct OneApp(AppStatus);

    #[async_trait::async_trait]
    impl AppRuntimeSource for OneApp {
        async fn load(
            &self,
            app_id: &str,
        ) -> std::result::Result<Option<AppRuntimeSnapshot>, String> {
            Ok(Some(AppRuntimeSnapshot {
                app_id: app_id.to_string(),
                status: self.0,
                quota: Default::default(),
                version: 1,
            }))
        }
    }

    /// 控制面从没投影过这个应用。
    struct NoProjection;

    #[async_trait::async_trait]
    impl AppRuntimeSource for NoProjection {
        async fn load(
            &self,
            _app_id: &str,
        ) -> std::result::Result<Option<AppRuntimeSnapshot>, String> {
            Ok(None)
        }
    }

    /// 投影库读不到（如 PG 抖动）。
    struct UnreachableProjection;

    #[async_trait::async_trait]
    impl AppRuntimeSource for UnreachableProjection {
        async fn load(
            &self,
            _app_id: &str,
        ) -> std::result::Result<Option<AppRuntimeSnapshot>, String> {
            Err("connection refused".to_string())
        }
    }

    fn service_with(
        source: impl AppRuntimeSource,
        policy: AppAccessPolicy,
    ) -> DefaultOnlineStatusService {
        DefaultOnlineStatusService::new(
            Arc::new(NoopConversationRepository),
            "gateway-test".to_string(),
        )
        .with_app_runtime(
            AppRuntimeCache::with_source(Arc::new(source), AppRuntimeCacheOptions::default()),
            policy,
            0,
        )
    }

    async fn login_alice(service: &DefaultOnlineStatusService) -> Result<LoginOutcome> {
        let ctx = Context::root().with_app_id("app-a").with_user_id("alice");
        service
            .login(
                &ctx,
                LoginAttempt {
                    user_id: "alice".to_string(),
                    device_id: "device-a".to_string(),
                    device_platform: "web".to_string(),
                    conflict_strategy: Some(DeviceConflictStrategy::Coexist),
                    gateway_connection_id: Some("conn-a".to_string()),
                    ..Default::default()
                },
            )
            .await
    }

    /// 停用 / 删除中的应用登记会话被拒，原因是类型化的 `APP_UNAVAILABLE`：网关据此在 CONNECT_ACK
    /// 之后给客户端下发同一个原因，而不是无原因关连接。
    #[tokio::test]
    async fn login_of_an_unavailable_app_is_rejected_with_a_typed_reason() {
        for status in [AppStatus::Suspended, AppStatus::Deleting] {
            let service = service_with(OneApp(status), AppAccessPolicy::Lenient);

            let error = login_alice(&service)
                .await
                .expect_err("unavailable app must not log in");

            assert_eq!(
                error.code(),
                Some(ErrorCode::PermissionDenied),
                "{status:?}"
            );
            assert_eq!(error.reason(), kick_reason::APP_UNAVAILABLE, "{status:?}");
        }
    }

    /// 没有投影的应用：严格策略按应用不可用拒绝（类型化原因），宽松策略放行。
    #[tokio::test]
    async fn an_unprojected_app_follows_the_policy() {
        let strict = service_with(NoProjection, AppAccessPolicy::Strict);
        let error = login_alice(&strict)
            .await
            .expect_err("strict policy rejects an unprojected app");
        assert_eq!(error.code(), Some(ErrorCode::PermissionDenied));
        assert_eq!(error.reason(), kick_reason::APP_UNAVAILABLE);

        let lenient = service_with(NoProjection, AppAccessPolicy::Lenient);
        login_alice(&lenient)
            .await
            .expect("lenient policy admits an unprojected app");
    }

    /// 一次踢线广播：`(device_id, connection_id, reason)`。
    type Kick = (Option<String>, Option<String>, String);

    /// 准入挤掉的连接各按缘由收到踢线；设备状态上报都记得下，用户的会话是 `connections`，在用设备
    /// 的广播记进 `attention`；其余操作与 [`NoopConversationRepository`] 相同。
    #[derive(Default)]
    struct EvictingRepository {
        evicted: Vec<EvictedConnection>,
        kicks: std::sync::Mutex<Vec<Kick>>,
        connections: Vec<Connection>,
        attention: std::sync::Mutex<Vec<Vec<String>>>,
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
            app_id: &str,
            conversation_id: &ConnectionId,
            user_id: &UserId,
        ) -> Result<()> {
            NoopConversationRepository
                .remove_connection(app_id, conversation_id, user_id)
                .await
        }
        async fn touch_connection(
            &self,
            app_id: &str,
            conversation_id: &ConnectionId,
            user_id: &UserId,
        ) -> Result<()> {
            NoopConversationRepository
                .touch_connection(app_id, conversation_id, user_id)
                .await
        }
        async fn fetch_statuses(
            &self,
            app_id: &str,
            user_ids: &[String],
        ) -> Result<HashMap<String, OnlineStatusRecord>> {
            NoopConversationRepository
                .fetch_statuses(app_id, user_ids)
                .await
        }
        async fn report_device_state(
            &self,
            _app_id: &str,
            _conversation_id: &ConnectionId,
            _user_id: &UserId,
            _update: DeviceStateUpdate,
        ) -> Result<bool> {
            Ok(true)
        }
        async fn get_user_connections(
            &self,
            _app_id: &str,
            _user_id: &UserId,
        ) -> Result<Vec<Connection>> {
            Ok(self.connections.clone())
        }
        async fn remove_user_connections(
            &self,
            app_id: &str,
            user_id: &UserId,
            device_ids: Option<&[DeviceId]>,
        ) -> Result<()> {
            NoopConversationRepository
                .remove_user_connections(app_id, user_id, device_ids)
                .await
        }
        async fn get_connection_by_device(
            &self,
            app_id: &str,
            user_id: &UserId,
            device_id: &DeviceId,
        ) -> Result<Option<Connection>> {
            NoopConversationRepository
                .get_connection_by_device(app_id, user_id, device_id)
                .await
        }
        async fn list_user_connections(&self, ctx: &Context) -> Result<Vec<Connection>> {
            NoopConversationRepository.list_user_connections(ctx).await
        }
        async fn scan_app_sessions(
            &self,
            app_id: &str,
            cursor: u64,
            count: usize,
        ) -> Result<(u64, Vec<String>)> {
            NoopConversationRepository
                .scan_app_sessions(app_id, cursor, count)
                .await
        }
        async fn unindex_app_session(&self, app_id: &str, member: &str) -> Result<()> {
            NoopConversationRepository
                .unindex_app_session(app_id, member)
                .await
        }
        async fn broadcast_user_kick(
            &self,
            _app_id: &str,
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
        async fn broadcast_device_attention(
            &self,
            _app_id: &str,
            _user_id: &str,
            attentive_devices: &[String],
        ) -> Result<()> {
            self.attention
                .lock()
                .unwrap()
                .push(attentive_devices.to_vec());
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
            ..Default::default()
        });
        let service = OnlineStatusService::<_, NoopConnectionEventPublisher>::new(
            Arc::clone(&repository),
            "gateway-test".to_string(),
        )
        .with_app_runtime(
            AppRuntimeCache::with_source(Arc::new(NoProjection), AppRuntimeCacheOptions::default()),
            AppAccessPolicy::Lenient,
            0,
        );
        let ctx = Context::root().with_app_id("app-a").with_user_id("alice");

        service
            .login(
                &ctx,
                LoginAttempt {
                    user_id: "alice".to_string(),
                    device_id: "device-a".to_string(),
                    device_platform: "pc".to_string(),
                    conflict_strategy: Some(DeviceConflictStrategy::PlatformExclusive),
                    gateway_connection_id: Some("conn-a".to_string()),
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
                ..Default::default()
            }),
            "gateway-test".to_string(),
        )
        .with_binding_revocations(Some(revocations.clone() as Arc<dyn BindingRevocationSink>))
    }

    /// alice 的 `device-a`（PC）以平台互斥策略登录。
    async fn login_device_a(service: &OnlineStatusService<EvictingRepository>) -> LoginOutcome {
        let ctx = Context::root().with_app_id("app-a").with_user_id("alice");
        service
            .login(
                &ctx,
                LoginAttempt {
                    user_id: "alice".to_string(),
                    device_id: "device-a".to_string(),
                    device_platform: "pc".to_string(),
                    conflict_strategy: Some(DeviceConflictStrategy::PlatformExclusive),
                    gateway_connection_id: Some("conn-a".to_string()),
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
                "app-a",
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
        let ctx = Context::root().with_app_id("app-a").with_user_id("alice");

        let login = login_device_a(&service).await;
        service
            .logout(&ctx, "alice", &login.conversation_id)
            .await
            .expect("logout removes the session");

        assert!(revocations.0.lock().unwrap().is_empty());
    }

    /// 设备状态上报与登出之后，把这个用户此刻在用的设备广播给各网关：只算前台且在用的设备。
    #[tokio::test]
    async fn reports_and_logouts_announce_the_attentive_devices() {
        let device = |id: &str, app_state, attention| {
            Connection::create(ConnectionCreateParams {
                user_id: UserId::new("alice".to_string()).unwrap(),
                device_id: DeviceId::new(id.to_string()).unwrap(),
                app_id: "app-a".to_string(),
                device_platform: "pc".to_string(),
                server_id: "server-1".to_string(),
                gateway_id: "gateway-test".to_string(),
                device_priority: Default::default(),
                token_version: crate::domain::aggregate::TokenVersion::new(1).unwrap(),
                initial_quality: None,
                app_state,
                attention,
            })
        };
        use crate::domain::aggregate::{DeviceAppState, DeviceAttention};
        let repository = Arc::new(EvictingRepository {
            connections: vec![
                device("desk", DeviceAppState::Active, DeviceAttention::Attentive),
                device("laptop", DeviceAppState::Active, DeviceAttention::Idle),
                device("phone", DeviceAppState::Standby, DeviceAttention::Attentive),
            ],
            ..Default::default()
        });
        let service = OnlineStatusService::<_, NoopConnectionEventPublisher>::new(
            Arc::clone(&repository),
            "gateway-test".to_string(),
        );
        let ctx = Context::root().with_app_id("app-a").with_user_id("alice");
        let session = ConnectionId::new().into_inner();

        let recorded = service
            .report_device_state(
                &ctx,
                "alice",
                &session,
                DeviceStateUpdate {
                    app_state: DeviceAppState::Active,
                    attention: DeviceAttention::Attentive,
                    badge: 0,
                },
            )
            .await
            .expect("the report is recorded");
        assert!(recorded);
        service
            .logout(&ctx, "alice", &session)
            .await
            .expect("logout removes the session");

        assert_eq!(
            *repository.attention.lock().unwrap(),
            vec![vec!["desk".to_string()], vec!["desk".to_string()]]
        );
    }

    /// 投影库读不到时仍然拒绝登记（两种策略都是），但报的是暂时故障，不是 `APP_UNAVAILABLE`：
    /// 后者会让客户端终止会话、不再重连，一次数据库抖动就会把这段时间里连进来的客户端全部挂在离线。
    #[tokio::test]
    async fn a_projection_outage_fails_the_login_transiently() {
        for policy in [AppAccessPolicy::Lenient, AppAccessPolicy::Strict] {
            let service = service_with(UnreachableProjection, policy);

            let error = login_alice(&service)
                .await
                .expect_err("login must fail closed while the projection is unreachable");

            assert_eq!(
                error.code(),
                Some(ErrorCode::ServiceUnavailable),
                "{policy:?}"
            );
            assert_ne!(error.reason(), kick_reason::APP_UNAVAILABLE, "{policy:?}");
        }
    }
}
