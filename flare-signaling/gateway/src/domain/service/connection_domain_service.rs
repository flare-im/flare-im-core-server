//! 连接管理领域服务
//!
//! 封装连接管理的核心业务逻辑

use flare_grpc_proto::signaling::{
    DeviceConflictStrategy, HeartbeatRequest, LoginRequest, LogoutRequest, ReportDeviceStateRequest,
};
use flare_im_core_contracts::Ctx;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};
use std::sync::Arc;
use tracing::{info, instrument, warn};

use crate::domain::model::{ConnectionDomainServiceConfig, DeviceLinkState};
use crate::domain::ports::IConnectionPort;
use crate::domain::service::ConnectionQualityService;

/// 连接管理领域服务
///
/// 职责：
/// - 封装连接注册/注销逻辑
/// - 封装心跳管理逻辑
/// - 提供连接生命周期管理
pub struct ConnectionDomainService {
    connection_port: Arc<dyn IConnectionPort>,
    quality_service: Arc<ConnectionQualityService>,
    config: ConnectionDomainServiceConfig,
}

impl ConnectionDomainService {
    pub fn new(
        connection_port: Arc<dyn IConnectionPort>,
        quality_service: Arc<ConnectionQualityService>,
        config: ConnectionDomainServiceConfig,
    ) -> Self {
        Self {
            connection_port,
            quality_service,
            config,
        }
    }

    /// 注册连接（在线状态）
    ///
    /// 将用户的连接信息注册到 Signaling Online 服务
    #[instrument(skip(self), fields(user_id, device_id))]
    pub async fn register_connection(
        &self,
        ctx: &Ctx,
        user_id: &str,
        device_id: &str,
        device_platform: Option<&str>,
        connection_id: Option<&str>,
        connection_metadata: Option<&std::collections::HashMap<String, String>>,
    ) -> Result<String> {
        let user_id = user_id.trim();
        let tenant_id = verified_tenant_id(ctx, user_id)?;
        let (device_id, device_platform) =
            validate_device_fields(user_id, device_id, device_platform)?;
        let server_id = self.config.gateway_id.clone();

        let metadata = login_metadata(
            &self.config.gateway_id,
            tenant_id,
            connection_id,
            connection_metadata,
        );
        let desired_conflict_strategy = connection_metadata
            .map(resolve_desired_conflict_strategy)
            .unwrap_or(DeviceConflictStrategy::PlatformExclusive as i32);
        let client = ClientBuildFields::collect(&metadata, connection_metadata);
        // 建连时的设备状态（CONNECT 里的 `device_state`，随设备元数据进连接元数据）：Online 据此
        // 登记这台设备是前台还是后台，没带时是前台。
        let device_state = DeviceLinkState::from_connection_metadata(connection_metadata);

        let login_request = LoginRequest {
            user_id: user_id.to_string(),
            token: String::new(),
            device_id: device_id.to_string(),
            server_id: server_id.clone(),
            metadata,
            device_platform: device_platform.to_string(),
            app_version: client.app_version.clone(),
            desired_conflict_strategy,
            device_priority: 2, // Normal 优先级
            token_version: 0,
            initial_quality: None,
            resume_conversation_id: String::new(),
            app_state: device_state.app_state as i32,
            attention: device_state.attention as i32,
        };

        // 通过连接仓储调用登录，添加超时保护
        let login_result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            self.connection_port.login(ctx, login_request),
        )
        .await;

        login_outcome(login_result, user_id, &client)
    }

    /// 注销连接（离线状态）
    ///
    /// 通知 Signaling Online 服务注销用户连接
    #[instrument(skip(self), fields(user_id))]
    pub async fn unregister_connection(
        &self,
        ctx: &Ctx,
        user_id: &str,
        conversation_id: &str,
    ) -> Result<()> {
        let logout_request = LogoutRequest {
            user_id: user_id.to_string(),
            conversation_id: conversation_id.to_string(),
        };

        if let Err(e) = self.connection_port.logout(ctx, logout_request).await {
            warn!(
                ?e,
                user_id = %user_id,
                "Failed to call signaling logout"
            );
            return Err(ErrorBuilder::new(
                ErrorCode::InternalError,
                format!("Signaling logout failed: {}", e),
            )
            .build_error());
        }

        info!(
            user_id = %user_id,
            "Connection unregistered successfully"
        );
        Ok(())
    }

    /// 上报设备状态
    ///
    /// 把客户端经 DEVICE_STATE 报来的状态转给 Signaling Online，按登录时拿到的会话 ID 定位。
    /// 会话已不存在（连接刚断开）时 Online 回 `success = false`，这里按失败返回。
    #[instrument(skip(self, ctx))]
    pub async fn report_device_state(
        &self,
        ctx: &Ctx,
        user_id: &str,
        conversation_id: &str,
        state: DeviceLinkState,
        badge: u32,
    ) -> Result<()> {
        let request = ReportDeviceStateRequest {
            user_id: user_id.to_string(),
            conversation_id: conversation_id.to_string(),
            app_state: state.app_state as i32,
            attention: state.attention as i32,
            badge,
        };
        match tokio::time::timeout(
            std::time::Duration::from_secs(3),
            self.connection_port.report_device_state(ctx, request),
        )
        .await
        {
            Ok(Ok(response)) if response.success => Ok(()),
            Ok(Ok(_)) => Err(ErrorBuilder::new(
                ErrorCode::OperationFailed,
                "online session not found for device state report",
            )
            .build_error()),
            Ok(Err(e)) => Err(e),
            Err(_) => Err(ErrorBuilder::new(
                ErrorCode::OperationTimeout,
                "Device state report timeout",
            )
            .build_error()),
        }
    }

    /// 刷新连接心跳
    ///
    /// 向 Signaling Online 服务发送心跳，保持连接活跃。
    /// `connection_id` 可选，用于从质量服务获取该连接的 RTT/丢包率并上报。
    #[instrument(skip(self), fields(user_id))]
    pub async fn refresh_heartbeat(
        &self,
        ctx: &Ctx,
        user_id: &str,
        conversation_id: &str,
        connection_id: Option<&str>,
    ) -> Result<()> {
        // 从链接质量服务获取当前连接质量（按 connection_id 查）
        let current_quality = match connection_id {
            Some(cid) => self.quality_service.get_quality(cid).await,
            None => None,
        };
        let current_quality = current_quality.map(|metrics| {
            // 将单调时钟的测量时刻（last_update）换算为墙钟 epoch 毫秒。
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .unwrap_or(0);
            let last_measured_at =
                (now_ms - metrics.last_update.elapsed().as_millis() as i64).max(0);
            flare_proto::common::ConnectionQuality {
                rtt_ms: metrics.rtt_ms,
                packet_loss_rate: metrics.packet_loss_rate,
                last_measured_at,
                network_type: metrics.network_type,
                // 服务端质量服务仅采集 RTT/丢包；无线信号强度属客户端设备指标，
                // 服务端不可得，0 表示「不可用」（非「信号极差」）。
                signal_strength: 0,
            }
        });

        let heartbeat_request = HeartbeatRequest {
            user_id: user_id.to_string(),
            conversation_id: conversation_id.to_string(),
            current_quality,
        };

        // 添加超时保护
        match tokio::time::timeout(
            std::time::Duration::from_secs(3),
            self.connection_port.heartbeat(ctx, heartbeat_request),
        )
        .await
        {
            Ok(Ok(_)) => {
                tracing::trace!(
                    user_id = %user_id,
                    conversation_id = %conversation_id,
                    "Heartbeat sent successfully"
                );
                Ok(())
            }
            Ok(Err(e)) => {
                warn!(
                    error = %e,
                    user_id = %user_id,
                    conversation_id = %conversation_id,
                    "Failed to send heartbeat"
                );
                Err(
                    ErrorBuilder::new(ErrorCode::InternalError, format!("Heartbeat failed: {}", e))
                        .build_error(),
                )
            }
            Err(_) => {
                warn!(
                    user_id = %user_id,
                    conversation_id = %conversation_id,
                    "Timeout sending heartbeat (3s)"
                );
                Err(
                    ErrorBuilder::new(ErrorCode::OperationTimeout, "Heartbeat timeout")
                        .build_error(),
                )
            }
        }
    }
}

/// 连接元数据里的身份必须与已验证的上下文一致，返回该身份的租户。
fn verified_tenant_id(ctx: &Ctx, user_id: &str) -> Result<String> {
    let tenant_id = match ctx.tenant_id() {
        Some(tenant_id) if ctx.user_id() == Some(user_id) => tenant_id.to_string(),
        _ => {
            return Err(ErrorBuilder::new(
                ErrorCode::PermissionDenied,
                "verified online identity mismatch",
            )
            .build_error());
        }
    };
    Ok(tenant_id)
}

/// 校验 user_id / device_id / device_platform 均已给出，返回去空白后的设备 ID 与平台。
fn validate_device_fields<'a>(
    user_id: &str,
    device_id: &'a str,
    device_platform: Option<&'a str>,
) -> Result<(&'a str, &'a str)> {
    if user_id.is_empty() {
        return Err(
            ErrorBuilder::new(ErrorCode::InvalidParameter, "user_id is required").build_error(),
        );
    }
    let device_id = device_id.trim();
    if device_id.is_empty() || device_id.eq_ignore_ascii_case("unknown") {
        return Err(
            ErrorBuilder::new(ErrorCode::InvalidParameter, "device_id is required").build_error(),
        );
    }
    let device_platform = device_platform.unwrap_or("").trim();
    if device_platform.is_empty() || device_platform.eq_ignore_ascii_case("unknown") {
        return Err(
            ErrorBuilder::new(ErrorCode::InvalidParameter, "device_platform is required")
                .build_error(),
        );
    }
    Ok((device_id, device_platform))
}

/// 构建 metadata，包含 gateway_id、租户、连接 ID 与已认证的设备元数据。
fn login_metadata(
    gateway_id: &str,
    tenant_id: String,
    connection_id: Option<&str>,
    connection_metadata: Option<&std::collections::HashMap<String, String>>,
) -> std::collections::HashMap<String, String> {
    let mut metadata = std::collections::HashMap::new();
    metadata.insert("gateway_id".to_string(), gateway_id.to_string());
    metadata.insert("tenant_id".to_string(), tenant_id);
    if let Some(connection_id) = connection_id {
        metadata.insert("connection_id".to_string(), connection_id.to_string());
    }
    if let Some(connection_metadata) = connection_metadata {
        for key in [
            "identity_session_id", // authenticated ConnectionIdentity metadata only
            "app_version",
            "system_version",
            "model",
            "desired_conflict_strategy",
        ] {
            if let Some(value) = connection_metadata.get(key)
                && !value.trim().is_empty()
            {
                metadata.insert(key.to_string(), value.clone());
            }
        }
    }
    metadata
}

/// 构建号与分发渠道只进日志（按客户端版本排查连接问题），不改 Online 登录请求。
struct ClientBuildFields {
    app_version: String,
    app_build: String,
    distribution: String,
    connection_epoch: String,
    access_serial: String,
}

impl ClientBuildFields {
    fn collect(
        metadata: &std::collections::HashMap<String, String>,
        connection_metadata: Option<&std::collections::HashMap<String, String>>,
    ) -> Self {
        let client_build = |key: &str| {
            connection_metadata
                .and_then(|connection_metadata| connection_metadata.get(key))
                .cloned()
                .unwrap_or_default()
        };
        Self {
            app_version: metadata.get("app_version").cloned().unwrap_or_default(),
            app_build: client_build("app_build"),
            distribution: client_build("distribution"),
            connection_epoch: client_build("connection_epoch"),
            access_serial: client_build("access_serial"),
        }
    }
}

/// 把（带超时的）Online 登录结果映射成会话 ID 或对外错误。
fn login_outcome(
    login_result: std::result::Result<
        Result<flare_grpc_proto::signaling::LoginResponse>,
        tokio::time::error::Elapsed,
    >,
    user_id: &str,
    client: &ClientBuildFields,
) -> Result<String> {
    match login_result {
        Ok(Ok(response)) => {
            if response.success {
                info!(
                    user_id = %user_id,
                    conversation_id = %response.conversation_id,
                    app_version = %client.app_version,
                    app_build = %client.app_build,
                    distribution = %client.distribution,
                    connection_epoch = %client.connection_epoch,
                    access_serial = %client.access_serial,
                    "Connection registered successfully"
                );
                Ok(response.conversation_id)
            } else {
                warn!(
                    user_id = %user_id,
                    error = %response.error_message,
                    "Failed to register connection"
                );
                Err(ErrorBuilder::new(
                    ErrorCode::OperationFailed,
                    format!("Failed to register connection: {}", response.error_message),
                )
                .build_error())
            }
        }
        // Online 明确拒绝（如租户不可用）：原样上抛，flare-im-transport 据此把原因下发给客户端
        Ok(Err(e)) if e.code() == Some(ErrorCode::PermissionDenied) => {
            warn!(
                user_id = %user_id,
                reason = %e.reason(),
                "signaling login rejected"
            );
            Err(e)
        }
        Ok(Err(e)) => {
            warn!(
                ?e,
                user_id = %user_id,
                "Failed to call signaling login"
            );
            Err(ErrorBuilder::new(
                ErrorCode::InternalError,
                format!("Signaling login failed: {}", e),
            )
            .build_error())
        }
        Err(_) => {
            warn!(
                user_id = %user_id,
                "Timeout while calling signaling login (5s)"
            );
            Err(
                ErrorBuilder::new(ErrorCode::OperationTimeout, "Signaling login timeout")
                    .build_error(),
            )
        }
    }
}

fn resolve_desired_conflict_strategy(metadata: &std::collections::HashMap<String, String>) -> i32 {
    let Some(raw) = metadata
        .get("desired_conflict_strategy")
        .or_else(|| metadata.get("device_conflict_strategy"))
    else {
        return DeviceConflictStrategy::PlatformExclusive as i32;
    };

    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "exclusive" => DeviceConflictStrategy::Exclusive as i32,
        "2" | "platform_exclusive" | "platform-exclusive" | "platformexclusive" => {
            DeviceConflictStrategy::PlatformExclusive as i32
        }
        "3" | "coexist" => DeviceConflictStrategy::Coexist as i32,
        _ => DeviceConflictStrategy::PlatformExclusive as i32,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::model::ConnectionInfo;
    use crate::domain::ports::IConnectionPort;
    use async_trait::async_trait;
    use flare_grpc_proto::signaling::{
        GetOnlineStatusRequest, GetOnlineStatusResponse, HeartbeatRequest, HeartbeatResponse,
        LoginResponse, LogoutRequest, LogoutResponse, ReportDeviceStateResponse,
    };
    use flare_im_core_contracts::Ctx;
    use flare_proto::common::{DeviceAppState, DeviceAttention};
    use std::collections::HashMap;
    use tokio::sync::Mutex;

    #[derive(Default)]
    struct CapturingConnectionPort {
        last_login: Mutex<Option<LoginRequest>>,
        last_device_state: Mutex<Option<ReportDeviceStateRequest>>,
        /// 设了就让 Online 登录按这个错误失败
        login_error: Option<(ErrorCode, &'static str)>,
        /// Online 找不到这条会话（设备状态上报回 `success = false`）
        session_gone: bool,
    }

    #[async_trait]
    impl IConnectionPort for CapturingConnectionPort {
        async fn login(&self, _ctx: &Ctx, request: LoginRequest) -> Result<LoginResponse> {
            *self.last_login.lock().await = Some(request.clone());
            if let Some((code, reason)) = self.login_error {
                return Err(ErrorBuilder::new(code, reason).build_error());
            }
            Ok(LoginResponse {
                success: true,
                conversation_id: "presence-session-1".to_string(),
                route_server: "gateway-test".to_string(),
                error_message: String::new(),
                applied_conflict_strategy: request.desired_conflict_strategy,
            })
        }

        async fn logout(&self, _ctx: &Ctx, _request: LogoutRequest) -> Result<LogoutResponse> {
            Ok(LogoutResponse::default())
        }

        async fn heartbeat(
            &self,
            _ctx: &Ctx,
            _request: HeartbeatRequest,
        ) -> Result<HeartbeatResponse> {
            Ok(HeartbeatResponse::default())
        }

        async fn report_device_state(
            &self,
            _ctx: &Ctx,
            request: ReportDeviceStateRequest,
        ) -> Result<ReportDeviceStateResponse> {
            *self.last_device_state.lock().await = Some(request);
            Ok(ReportDeviceStateResponse {
                success: !self.session_gone,
            })
        }

        async fn get_online_status(
            &self,
            _ctx: &Ctx,
            _request: GetOnlineStatusRequest,
        ) -> Result<GetOnlineStatusResponse> {
            Ok(GetOnlineStatusResponse::default())
        }

        async fn list_user_connections(
            &self,
            _tenant_id: &str,
            _user_id: &str,
        ) -> Result<Vec<ConnectionInfo>> {
            Ok(Vec::new())
        }

        async fn get_connection_info(&self, connection_id: &str) -> Result<ConnectionInfo> {
            Ok(ConnectionInfo::new(
                connection_id.to_string(),
                "u1".to_string(),
                "0".to_string(),
                "d1".to_string(),
            ))
        }

        async fn get_connection_metadata(
            &self,
            _connection_id: &str,
        ) -> Result<HashMap<String, String>> {
            Ok(HashMap::new())
        }

        async fn build_ctx(&self, _connection_id: &str) -> Result<Ctx> {
            Ok(std::sync::Arc::new(flare_im_server_runtime::Context::root()))
        }
    }

    fn service_with_port(port: std::sync::Arc<CapturingConnectionPort>) -> ConnectionDomainService {
        let trait_port: std::sync::Arc<dyn IConnectionPort> = port;
        ConnectionDomainService::new(
            trait_port,
            std::sync::Arc::new(ConnectionQualityService::new()),
            ConnectionDomainServiceConfig {
                gateway_id: "gateway-test".to_string(),
            },
        )
    }

    #[test]
    fn conflict_strategy_defaults_to_platform_exclusive() {
        let metadata = HashMap::new();

        assert_eq!(
            resolve_desired_conflict_strategy(&metadata),
            DeviceConflictStrategy::PlatformExclusive as i32
        );
    }

    #[test]
    fn conflict_strategy_parses_core_sdk_metadata() {
        let mut metadata = HashMap::new();
        metadata.insert(
            "desired_conflict_strategy".to_string(),
            "platform_exclusive".to_string(),
        );

        assert_eq!(
            resolve_desired_conflict_strategy(&metadata),
            DeviceConflictStrategy::PlatformExclusive as i32
        );
    }

    #[tokio::test]
    async fn register_connection_passes_conflict_strategy_to_online_login() {
        let port = std::sync::Arc::new(CapturingConnectionPort::default());
        let service = service_with_port(port.clone());
        let mut metadata = HashMap::new();
        metadata.insert(
            "desired_conflict_strategy".to_string(),
            "platform_exclusive".to_string(),
        );
        metadata.insert("tenant_id".to_string(), "forged".to_string());
        let ctx = std::sync::Arc::new(
            flare_im_server_runtime::Context::root()
                .with_tenant_id("acme")
                .with_user_id("u1"),
        );

        service
            .register_connection(
                &ctx,
                "u1",
                "d1",
                Some("web"),
                Some("conn-1"),
                Some(&metadata),
            )
            .await
            .expect("register connection should succeed");

        let request = port
            .last_login
            .lock()
            .await
            .clone()
            .expect("login request should be captured");
        assert_eq!(
            request.desired_conflict_strategy,
            DeviceConflictStrategy::PlatformExclusive as i32
        );
        assert_eq!(
            request.metadata.get("desired_conflict_strategy"),
            Some(&"platform_exclusive".to_string())
        );
        assert_eq!(request.metadata.get("tenant_id"), Some(&"acme".to_string()));
        // 客户端没带设备状态：按前台登记。
        assert_eq!(request.app_state, DeviceAppState::Active as i32);
        assert_eq!(request.attention, DeviceAttention::Unspecified as i32);
    }

    /// 建连时的设备状态（连接元数据里那一份）随 Online 登录带上：后台建连的设备一登记就是后台，
    /// 声明了提示交给推送通道的设备一登记就是 `Deferred`。
    #[tokio::test]
    async fn register_connection_passes_the_initial_device_state_to_online_login() {
        for (connect_state, app_state, attention) in [
            ("active", DeviceAppState::Active, DeviceAttention::Attentive),
            (
                "standby",
                DeviceAppState::Standby,
                DeviceAttention::Unspecified,
            ),
            (
                "deferred",
                DeviceAppState::Deferred,
                DeviceAttention::Unspecified,
            ),
        ] {
            let port = std::sync::Arc::new(CapturingConnectionPort::default());
            let service = service_with_port(port.clone());
            let metadata = HashMap::from([(
                crate::domain::constants::METADATA_KEY_DEVICE_STATE.to_string(),
                connect_state.to_string(),
            )]);

            service
                .register_connection(
                    &acme_user(),
                    "u1",
                    "d1",
                    Some("android"),
                    Some("conn-1"),
                    Some(&metadata),
                )
                .await
                .expect("register connection should succeed");

            let request = port
                .last_login
                .lock()
                .await
                .clone()
                .expect("login request should be captured");
            assert_eq!(request.app_state, app_state as i32, "{connect_state}");
            assert_eq!(request.attention, attention as i32, "{connect_state}");
        }
    }

    /// 设备状态上报按登录会话 ID 定位，状态、注意力与角标原样带给 Online；会话已不在时按失败返回。
    #[tokio::test]
    async fn device_state_reports_carry_the_session_and_fail_when_it_is_gone() {
        let parking = DeviceLinkState {
            app_state: DeviceAppState::Parking,
            attention: DeviceAttention::Idle,
        };
        let port = std::sync::Arc::new(CapturingConnectionPort::default());
        let service = service_with_port(port.clone());
        service
            .report_device_state(&acme_user(), "u1", "presence-session-1", parking, 7)
            .await
            .expect("report accepted");
        assert_eq!(
            port.last_device_state.lock().await.clone(),
            Some(ReportDeviceStateRequest {
                user_id: "u1".to_string(),
                conversation_id: "presence-session-1".to_string(),
                app_state: DeviceAppState::Parking as i32,
                attention: DeviceAttention::Idle as i32,
                badge: 7,
            })
        );

        let gone = std::sync::Arc::new(CapturingConnectionPort {
            session_gone: true,
            ..Default::default()
        });
        let error = service_with_port(gone)
            .report_device_state(&acme_user(), "u1", "presence-session-1", parking, 0)
            .await
            .expect_err("Online no longer has the session");
        assert_eq!(error.code(), Some(ErrorCode::OperationFailed));
    }

    fn acme_user() -> Ctx {
        std::sync::Arc::new(
            flare_im_server_runtime::Context::root()
                .with_tenant_id("acme")
                .with_user_id("u1"),
        )
    }

    /// Online 拒绝登记会话（租户不可用）时原样上抛权限拒绝和原因，不再折叠成
    /// `InternalError "Signaling login failed"`；换到 flare-im-transport 的错误后原因仍在，
    /// flare-im-transport 据此在 CONNECT_ACK 之后下发 KICKED `TENANT_UNAVAILABLE`。
    #[tokio::test]
    async fn online_tenant_rejection_reaches_flare_core_with_its_reason() {
        let port = std::sync::Arc::new(CapturingConnectionPort {
            login_error: Some((ErrorCode::PermissionDenied, "TENANT_UNAVAILABLE")),
            ..Default::default()
        });
        let service = service_with_port(port);

        let error = service
            .register_connection(&acme_user(), "u1", "d1", Some("web"), Some("conn-1"), None)
            .await
            .expect_err("Online rejected the session");

        assert_eq!(error.code(), Some(ErrorCode::PermissionDenied));
        assert_eq!(error.reason(), "TENANT_UNAVAILABLE");
        let core = crate::error::server_error_to_core(error);
        assert_eq!(
            core.code(),
            Some(flare_im_transport::common::error::ErrorCode::PermissionDenied)
        );
        assert_eq!(core.reason(), "TENANT_UNAVAILABLE");
    }

    /// Online 不可用仍是内部错误，底层错误文本不会成为下发给客户端的原因。
    #[tokio::test]
    async fn online_outage_is_still_an_internal_error() {
        let port = std::sync::Arc::new(CapturingConnectionPort {
            login_error: Some((ErrorCode::ServiceUnavailable, "signaling login failed")),
            ..Default::default()
        });
        let service = service_with_port(port);

        let error = service
            .register_connection(&acme_user(), "u1", "d1", Some("web"), Some("conn-1"), None)
            .await
            .expect_err("Online unavailable");

        assert_eq!(error.code(), Some(ErrorCode::InternalError));
    }
}
