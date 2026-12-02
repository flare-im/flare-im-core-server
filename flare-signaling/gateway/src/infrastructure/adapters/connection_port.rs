//! [`IConnectionPort`] 基础设施实现（与 `domain/ports/connection_port.rs` 对应）
//!
//! - RPC（login/logout/heartbeat/get_online_status）：服务发现连接 Signaling Online。
//! - 本地连接信息：从 `ConnectionRegistry` 读取并映射为领域 `ConnectionInfo`。

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use flare_grpc_proto::signaling::online::online_service_client::OnlineServiceClient;
use flare_grpc_proto::signaling::online::{
    DeviceConflictStrategy, HeartbeatRequest, LoginRequest, LogoutRequest, ReportDeviceStateRequest,
};

use crate::domain::aggregate::{
    DeviceConflict, DeviceStateReport, LoginVerdict, OnlineHeartbeat, OnlineLogin, OnlineLogout,
};
use flare_im_core_contracts::service_names::{SIGNALING_ONLINE, get_service_name};
use flare_im_core_contracts::tenant::normalize_tenant_id;
use flare_im_core_service_kit::ServiceClient;
use flare_im_core_service_kit::discovery::GrpcChannelResolver;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};
use flare_im_server_runtime::{
    SignedActorType, SignedContextIdentity, SignedContextSigner, set_signed_context_token,
};
use flare_im_transport::server::DeviceOwner;
use flare_im_transport::server::connection::{ConnectionEntry, ConnectionRegistryPort};
use tokio::sync::Mutex;
use tonic::transport::Channel;

use flare_im_core_contracts::Ctx;

use crate::domain::aggregate::AuthenticatedConnectionOrigin;
use crate::domain::aggregate::ConnectionInfo as DomainConnectionInfo;
use crate::domain::ports::IConnectionPort;
use crate::domain::{
    AUTH_FAILURE_MSG_TENANT_UNAVAILABLE, METADATA_KEY_DEVICE_STATE, METADATA_KEY_TENANT_ID,
};

pub struct ConnectionRepository {
    connection_manager: Arc<dyn ConnectionRegistryPort>,
    service_name: String,
    service_client: Mutex<Option<ServiceClient>>,
    client: Mutex<Option<OnlineServiceClient<Channel>>>,
    default_tenant_id: String,
    signer: SignedContextSigner,
    static_online_endpoint: Option<String>,
    /// 进程级 gRPC 通道解析器（经注册中心发现，失败回退静态地址）。
    channels: Arc<GrpcChannelResolver>,
}

fn static_online_fallback<'a>(service_name: &str, endpoint: Option<&'a str>) -> Option<&'a str> {
    if service_name == SIGNALING_ONLINE {
        endpoint
    } else {
        None
    }
}

impl ConnectionRepository {
    pub(crate) fn resolve_online_static_endpoint(
        app: &flare_im_core_service_kit::config::FlareAppConfig,
        static_registry_mode: bool,
    ) -> Result<Option<String>> {
        if !static_registry_mode {
            return Ok(None);
        }
        // Resolve the same typed service and environment precedence as Online's
        // listener; its generic development port is only the final default.
        let service = app.signaling_online_service();
        let mut address = flare_im_core_service_kit::build_service_runtime_plan(
            app,
            &service.runtime,
            SIGNALING_ONLINE,
            "SIGNALING_ONLINE",
            50061,
        )?
        .address;
        if address.port() == 0 {
            return Err(ErrorBuilder::new(
                ErrorCode::ConfigurationError,
                "static Signaling Online requires a nonzero port",
            )
            .build_error());
        }
        if address.ip().is_unspecified() {
            address.set_ip(if address.is_ipv4() {
                std::net::Ipv4Addr::LOCALHOST.into()
            } else {
                std::net::Ipv6Addr::LOCALHOST.into()
            });
        }
        Ok(Some(format!("http://{address}")))
    }

    pub fn new(
        connection_manager: Arc<dyn ConnectionRegistryPort>,
        default_tenant_id: String,
        signer: SignedContextSigner,
        channels: Arc<GrpcChannelResolver>,
    ) -> Self {
        let service_name = get_service_name(SIGNALING_ONLINE);
        Self {
            connection_manager,
            service_name,
            service_client: Mutex::new(None),
            client: Mutex::new(None),
            default_tenant_id,
            signer,
            static_online_endpoint: None,
            channels,
        }
    }

    pub fn with_static_online_endpoint(mut self, endpoint: Option<String>) -> Self {
        self.static_online_endpoint = endpoint;
        self
    }

    fn signed_request<T>(
        &self,
        ctx: &Ctx,
        payload: T,
        expected_user_id: &str,
    ) -> Result<tonic::Request<T>> {
        let origin = ctx
            .get_data::<AuthenticatedConnectionOrigin>()
            .ok_or_else(|| {
                ErrorBuilder::new(
                    ErrorCode::PermissionDenied,
                    "authenticated online connection required",
                )
                .build_error()
            })?;
        if origin.user_id() != expected_user_id
            || ctx.user_id() != Some(expected_user_id)
            || ctx.tenant_id() != Some(origin.tenant_id())
        {
            return Err(ErrorBuilder::new(
                ErrorCode::PermissionDenied,
                "online connection identity mismatch",
            )
            .build_error());
        }
        let signer = &self.signer;
        let identity = SignedContextIdentity::new(
            SignedActorType::User,
            origin.user_id(),
            origin.tenant_id(),
            origin.connection_id(),
        )
        .with_credential_id("signaling-gateway");
        let identity = if let Some(sid) = origin.identity_session_id() {
            identity.with_session_id(sid)
        } else {
            identity
        };
        let token = signer.sign(&identity).map_err(|_| {
            ErrorBuilder::new(
                ErrorCode::PermissionDenied,
                "unable to sign online identity",
            )
            .build_error()
        })?;
        let mut request = tonic::Request::new(payload);
        set_signed_context_token(&mut request, &token).map_err(|_| {
            ErrorBuilder::new(
                ErrorCode::PermissionDenied,
                "unable to encode online identity",
            )
            .build_error()
        })?;
        Ok(request)
    }

    async fn ensure_client(&self) -> Result<OnlineServiceClient<Channel>> {
        let mut guard = self.client.lock().await;
        if let Some(client) = guard.as_ref() {
            return Ok(client.clone());
        }
        if let Some(uri) =
            static_online_fallback(&self.service_name, self.static_online_endpoint.as_deref())
        {
            let channel = flare_im_core_service_kit::discovery::connect_static_channel(uri)
                .await
                .map_err(|e| {
                    ErrorBuilder::new(
                        ErrorCode::ServiceUnavailable,
                        "signaling online unavailable",
                    )
                    .details(format!("Failed to connect to static Signaling Online: {e}"))
                    .build_error()
                })?;
            let client = OnlineServiceClient::new(channel);
            *guard = Some(client.clone());
            return Ok(client);
        }
        let mut service_client_guard = self.service_client.lock().await;
        if service_client_guard.is_none() {
            let discover = flare_im_core_service_kit::discovery::create_discover(
                self.channels.consul(),
                &self.service_name,
            )
            .await
            .map_err(|e| {
                ErrorBuilder::new(
                    ErrorCode::ServiceUnavailable,
                    "signaling online service unavailable",
                )
                .details(format!(
                    "Failed to create service discover for {}: {}",
                    self.service_name, e
                ))
                .build_error()
            })?;
            let Some(discover) = discover else {
                return Err(flare_im_server_runtime::error::FlareError::system(
                    "Service discovery not configured; explicit static Signaling Online route unavailable",
                ));
            };
            *service_client_guard = Some(ServiceClient::new(discover));
        }
        let service_client = service_client_guard.as_mut().ok_or_else(|| {
            flare_im_server_runtime::error::FlareError::system(
                "Service client not initialized".to_string(),
            )
        })?;
        let channel = self
            .channels
            .discovered_channel_with_timeout(&self.service_name, service_client)
            .await
            .map_err(|e| {
                ErrorBuilder::new(
                    ErrorCode::ServiceUnavailable,
                    "signaling online unavailable",
                )
                .details(format!("Failed to get channel: {}", e))
                .build_error()
            })?;
        tracing::trace!(service_name = %self.service_name, "ConnectionRepository: got channel from service discovery");
        let client = OnlineServiceClient::new(channel);
        *guard = Some(client.clone());
        Ok(client)
    }
}

#[async_trait]
impl IConnectionPort for ConnectionRepository {
    async fn login(&self, ctx: &Ctx, login: OnlineLogin) -> Result<LoginVerdict> {
        let request = LoginRequest::from(login);
        let origin = ctx
            .get_data::<AuthenticatedConnectionOrigin>()
            .ok_or_else(|| {
                ErrorBuilder::new(
                    ErrorCode::PermissionDenied,
                    "authenticated connection required",
                )
                .build_error()
            })?;
        if request.metadata.get("connection_id").map(String::as_str) != Some(origin.connection_id())
            || request
                .metadata
                .get("identity_session_id")
                .map(String::as_str)
                != origin.identity_session_id()
        {
            return Err(ErrorBuilder::new(
                ErrorCode::PermissionDenied,
                "online login connection mismatch",
            )
            .build_error());
        }
        let request = self.signed_request(ctx, request.clone(), &request.user_id)?;
        let mut client = self.ensure_client().await?;
        let response = client
            .login(request)
            .await
            .map(|resp| resp.into_inner())
            .map_err(online_login_error)?;
        Ok(if response.success {
            LoginVerdict::Registered {
                conversation_id: response.conversation_id,
            }
        } else {
            LoginVerdict::Refused {
                reason: response.error_message,
            }
        })
    }

    async fn logout(&self, ctx: &Ctx, logout: OnlineLogout) -> Result<()> {
        let request = LogoutRequest {
            user_id: logout.user_id,
            conversation_id: logout.conversation_id,
        };
        let request = self.signed_request(ctx, request.clone(), &request.user_id)?;
        let mut client = self.ensure_client().await?;
        client.logout(request).await.map(|_| ()).map_err(|status| {
            ErrorBuilder::new(ErrorCode::ServiceUnavailable, "signaling logout failed")
                .details(status.to_string())
                .build_error()
        })
    }

    async fn heartbeat(&self, ctx: &Ctx, heartbeat: OnlineHeartbeat) -> Result<()> {
        let request = HeartbeatRequest {
            user_id: heartbeat.user_id,
            conversation_id: heartbeat.conversation_id,
            current_quality: heartbeat.quality.map(Into::into),
        };
        let request = self.signed_request(ctx, request.clone(), &request.user_id)?;
        let mut client = self.ensure_client().await?;
        client
            .heartbeat(request)
            .await
            .map(|_| ())
            .map_err(|status| {
                ErrorBuilder::new(ErrorCode::ServiceUnavailable, "signaling heartbeat failed")
                    .details(status.to_string())
                    .build_error()
            })
    }

    async fn report_device_state(&self, ctx: &Ctx, report: DeviceStateReport) -> Result<bool> {
        let request = ReportDeviceStateRequest {
            user_id: report.user_id,
            conversation_id: report.conversation_id,
            app_state: report.state.app_state as i32,
            attention: report.state.attention as i32,
            badge: report.badge,
        };
        let request = self.signed_request(ctx, request.clone(), &request.user_id)?;
        let mut client = self.ensure_client().await?;
        client
            .report_device_state(request)
            .await
            .map(|resp| resp.into_inner().success)
            .map_err(|status| {
                ErrorBuilder::new(
                    ErrorCode::ServiceUnavailable,
                    "signaling report_device_state failed",
                )
                .details(status.to_string())
                .build_error()
            })
    }

    async fn list_user_connections(
        &self,
        tenant_id: &str,
        user_id: &str,
    ) -> Result<Vec<DomainConnectionInfo>> {
        // flare-im-transport 的用户索引按（租户，用户）建立，这里只拿到本租户的连接；下面仍逐条核对认证状态与租户
        let connection_ids = self
            .connection_manager
            .get_user_connections(&DeviceOwner::new(Some(tenant_id), user_id))
            .await;
        let mut list = Vec::with_capacity(connection_ids.len());
        for connection_id in connection_ids {
            if let Some((_, core_info)) =
                self.connection_manager.get_connection(&connection_id).await
            {
                if !core_info.authenticated
                    || core_info.user_id.as_deref() != Some(user_id)
                    || core_info
                        .metadata
                        .get(METADATA_KEY_TENANT_ID)
                        .map(String::as_str)
                        != Some(tenant_id)
                {
                    continue;
                }
                list.push(core_info_to_domain(
                    connection_id,
                    &core_info,
                    &self.default_tenant_id,
                ));
            }
        }
        Ok(list)
    }

    async fn get_connection_info(&self, connection_id: &str) -> Result<DomainConnectionInfo> {
        let (_, core_info) = self
            .connection_manager
            .get_connection(connection_id)
            .await
            .ok_or_else(|| {
                ErrorBuilder::new(ErrorCode::InvalidParameter, "connection not found")
                    .details(format!("connection_id={}", connection_id))
                    .build_error()
            })?;
        Ok(core_info_to_domain(
            connection_id.to_string(),
            &core_info,
            &self.default_tenant_id,
        ))
    }

    async fn get_connection_metadata(
        &self,
        connection_id: &str,
    ) -> Result<HashMap<String, String>> {
        let (_, core_info) = self
            .connection_manager
            .get_connection(connection_id)
            .await
            .ok_or_else(|| {
                ErrorBuilder::new(ErrorCode::InvalidParameter, "connection not found")
                    .details(format!("connection_id={}", connection_id))
                    .build_error()
            })?;
        Ok(core_info.metadata)
    }

    async fn build_ctx(&self, connection_id: &str) -> Result<Ctx> {
        let (_, core_info) = self
            .connection_manager
            .get_connection(connection_id)
            .await
            .ok_or_else(|| {
                ErrorBuilder::new(ErrorCode::InvalidParameter, "connection not found").build_error()
            })?;
        let user_id = core_info.user_id.as_deref().unwrap_or_default();
        let metadata_user = core_info.metadata.get("user_id").map(String::as_str);
        let tenant_id = core_info
            .metadata
            .get(METADATA_KEY_TENANT_ID)
            .map(String::as_str);
        let tenant_id = match tenant_id {
            Some(tenant)
                if core_info.authenticated
                    && !user_id.is_empty()
                    && metadata_user == Some(user_id)
                    && !tenant.is_empty()
                    && normalize_tenant_id(tenant) == tenant =>
            {
                tenant
            }
            _ => {
                return Err(ErrorBuilder::new(
                    ErrorCode::PermissionDenied,
                    "authenticated connection required",
                )
                .build_error());
            }
        };
        let connection_info = core_info_to_domain(
            connection_id.to_string(),
            &core_info,
            &self.default_tenant_id,
        );
        let ctx = super::context_resolver::build_gateway_ctx_from_info(
            &connection_info,
            &self.default_tenant_id,
        );
        Ok(Arc::new(
            (*ctx).clone().insert_data(
                crate::domain::aggregate::AuthenticatedConnectionOrigin::new(
                    connection_id.to_owned(),
                    user_id.to_owned(),
                    tenant_id.to_owned(),
                )
                .with_identity_session_id(core_info.metadata.get("identity_session_id").cloned()),
            ),
        ))
    }
}

/// 将 flare_core trait 侧 `ConnectionInfo`（[`ConnectionEntry`]）转为领域 [`DomainConnectionInfo`]
pub(crate) fn core_info_to_domain(
    connection_id: String,
    core_info: &ConnectionEntry,
    default_tenant_id: &str,
) -> DomainConnectionInfo {
    let user_id = core_info.user_id.clone().unwrap_or_default();
    let device_id = core_info
        .device_info
        .as_ref()
        .map(|d| d.device_id.clone())
        .unwrap_or_else(|| "unknown".to_string());
    let platform = core_info
        .device_info
        .as_ref()
        .map(|d| d.platform.as_str().to_string());
    let mut metadata = core_info.metadata.clone();
    if let Some(device_info) = core_info.device_info.as_ref() {
        if let Some(app_version) = device_info.app_version.as_ref()
            && !app_version.trim().is_empty()
        {
            metadata.insert("app_version".to_string(), app_version.clone());
        }
        if let Some(system_version) = device_info.system_version.as_ref()
            && !system_version.trim().is_empty()
        {
            metadata.insert("system_version".to_string(), system_version.clone());
        }
        if let Some(model) = device_info.model.as_ref()
            && !model.trim().is_empty()
        {
            metadata.insert("model".to_string(), model.clone());
        }
        merge_client_build_metadata(&mut metadata, &device_info.metadata);
    }
    let tenant_id = core_info
        .metadata
        .get(METADATA_KEY_TENANT_ID)
        .map(normalize_tenant_id)
        .unwrap_or_else(|| normalize_tenant_id(default_tenant_id));
    let mut info = DomainConnectionInfo::new(connection_id, user_id, tenant_id, device_id);
    if let Some(p) = platform {
        info = info.with_platform(p);
    }
    info.with_metadata(metadata)
}

/// 客户端在 CONNECT 的 `DeviceDescriptor.metadata` 里带构建号（`app_build`）与分发渠道（`distribution`），
/// 用于按版本排查连接问题；链路监督者还带上连接代数（`connection_epoch`）与接入清单 serial
/// （`access_serial`），用于排查切换与清单下发；以及建连时的应用状态（`device_state`，前台或两种后台），
/// 登记 Online 会话与送达确认跟踪据此起步。只取这几个键并校验格式：其余客户端自报的键不进连接
/// 元数据（里面还有租户等服务端写入的键，不能被客户端覆盖），连接元数据里已有同名键时也不覆盖。
fn merge_client_build_metadata(
    metadata: &mut HashMap<String, String>,
    device_metadata: &HashMap<String, String>,
) {
    for (key, valid) in [
        ("app_build", is_app_build as fn(&str) -> bool),
        ("distribution", is_distribution),
        ("connection_epoch", is_app_build),
        ("access_serial", is_app_build),
        (METADATA_KEY_DEVICE_STATE, is_connect_device_state),
    ] {
        if !metadata.contains_key(key)
            && let Some(value) = device_metadata.get(key).map(|value| value.trim())
            && valid(value)
        {
            metadata.insert(key.to_string(), value.to_string());
        }
    }
}

/// 构建号：十进制整数字符串（最多 20 位，装得下 u64）。
fn is_app_build(value: &str) -> bool {
    (1..=20).contains(&value.len()) && value.bytes().all(|byte| byte.is_ascii_digit())
}

/// 建连时的应用状态：只认小写的 `active`、`standby` 与 `deferred`，其余不进连接元数据
/// （按前台处理）。
fn is_connect_device_state(value: &str) -> bool {
    matches!(value, "active" | "standby" | "deferred")
}

/// 分发渠道：短标识（如 `appstore`、`testflight`、`enterprise`），只允许字母数字与 `._-`，
/// 防止客户端往日志里塞换行或超长串。
fn is_distribution(value: &str) -> bool {
    (1..=64).contains(&value.len())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

/// Online 登录失败的网关侧错误。租户闸门的拒绝（PERMISSION_DENIED，`TENANT_UNAVAILABLE`）保留为
/// 类型化的权限拒绝，一路交给 flare-im-transport，由它在 CONNECT_ACK 之后给客户端下发同一个原因；其余失败
/// 仍按「Online 不可用」处理，状态文本只进 details，不会下发给客户端。
fn online_login_error(status: tonic::Status) -> flare_im_server_runtime::error::FlareError {
    if status.code() == tonic::Code::PermissionDenied
        && status.message() == AUTH_FAILURE_MSG_TENANT_UNAVAILABLE
    {
        return ErrorBuilder::new(
            ErrorCode::PermissionDenied,
            AUTH_FAILURE_MSG_TENANT_UNAVAILABLE,
        )
        .build_error();
    }
    ErrorBuilder::new(ErrorCode::ServiceUnavailable, "signaling login failed")
        .details(status.to_string())
        .build_error()
}

#[cfg(test)]
mod static_route_tests {
    use super::*;

    /// Online 的租户拒绝保留为 PERMISSION_DENIED `TENANT_UNAVAILABLE`；别的权限拒绝和不可用
    /// 仍是「Online 不可用」，原文只进 details。
    #[test]
    fn online_tenant_rejection_stays_typed() {
        let tenant = online_login_error(tonic::Status::permission_denied(
            AUTH_FAILURE_MSG_TENANT_UNAVAILABLE,
        ));
        assert_eq!(tenant.code(), Some(ErrorCode::PermissionDenied));
        assert_eq!(tenant.reason(), AUTH_FAILURE_MSG_TENANT_UNAVAILABLE);

        for status in [
            tonic::Status::permission_denied("online login tenant mismatch"),
            tonic::Status::unavailable("connection refused"),
            tonic::Status::internal(AUTH_FAILURE_MSG_TENANT_UNAVAILABLE),
            // Online 读不到租户投影时的登录失败：暂时故障，客户端应当重连
            tonic::Status::internal("Failed to login"),
        ] {
            let error = online_login_error(status);
            assert_eq!(error.code(), Some(ErrorCode::ServiceUnavailable));
            assert_eq!(error.reason(), "signaling login failed");
        }
    }

    /// 构建号与分发渠道从 DeviceDescriptor.metadata 带进连接元数据；格式不对的、其他键、以及会覆盖已有
    /// 键的都不带。
    #[test]
    fn client_build_and_distribution_enter_connection_metadata() {
        let device: HashMap<String, String> = [
            ("app_build", " 20261104 "),
            ("distribution", "testflight"),
            ("tenant_id", "spoofed"),
            ("identity_session_id", "spoofed-session"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let mut metadata = HashMap::from([("tenant_id".to_string(), "acme".to_string())]);
        merge_client_build_metadata(&mut metadata, &device);
        assert_eq!(
            metadata.get("app_build").map(String::as_str),
            Some("20261104")
        );
        assert_eq!(
            metadata.get("distribution").map(String::as_str),
            Some("testflight")
        );
        assert_eq!(metadata.get("tenant_id").map(String::as_str), Some("acme"));
        assert!(!metadata.contains_key("identity_session_id"));

        let link: HashMap<String, String> = [("connection_epoch", "7"), ("access_serial", "0")]
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let mut metadata = HashMap::new();
        merge_client_build_metadata(&mut metadata, &link);
        assert_eq!(
            metadata.get("connection_epoch").map(String::as_str),
            Some("7")
        );
        assert_eq!(metadata.get("access_serial").map(String::as_str), Some("0"));

        let invalid: HashMap<String, String> = [
            ("app_build", "1.2.3"),
            ("distribution", "app store\nforged=1"),
            ("connection_epoch", "-1"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let mut metadata = HashMap::new();
        merge_client_build_metadata(&mut metadata, &invalid);
        assert!(metadata.is_empty(), "{metadata:?}");

        let mut existing = HashMap::from([("app_build".to_string(), "7".to_string())]);
        merge_client_build_metadata(&mut existing, &device);
        assert_eq!(existing.get("app_build").map(String::as_str), Some("7"));
    }

    /// 建连时的应用状态（`active` / `standby` / `deferred`）从 DeviceDescriptor.metadata 带进连接
    /// 元数据；别的取值不带，连接按前台处理。
    #[test]
    fn the_connect_device_state_enters_connection_metadata() {
        for (reported, carried) in [
            ("standby", Some("standby")),
            (" active ", Some("active")),
            ("deferred", Some("deferred")),
            ("Standby", None),
            ("parking", None),
            ("", None),
        ] {
            let device =
                HashMap::from([(METADATA_KEY_DEVICE_STATE.to_string(), reported.to_string())]);
            let mut metadata = HashMap::new();
            merge_client_build_metadata(&mut metadata, &device);
            assert_eq!(
                metadata.get(METADATA_KEY_DEVICE_STATE).map(String::as_str),
                carried,
                "{reported:?}"
            );
        }
    }

    #[test]
    fn static_online_route_requires_explicit_mode_and_exact_service_name() {
        assert_eq!(
            static_online_fallback(SIGNALING_ONLINE, Some("http://127.0.0.1:50061")),
            Some("http://127.0.0.1:50061")
        );
        assert_eq!(static_online_fallback(SIGNALING_ONLINE, None), None);
        assert_eq!(
            static_online_fallback("renamed-signaling-online", Some("http://127.0.0.1:50061")),
            None
        );
    }
}

#[cfg(test)]
#[path = "connection_static_endpoint_tests.rs"]
mod connection_static_endpoint_tests;

/// 建连登录：固定字段（无令牌、普通优先级、无初始质量、不续会话）在这里补齐。
impl From<OnlineLogin> for LoginRequest {
    fn from(login: OnlineLogin) -> Self {
        let conflict = match login.conflict {
            DeviceConflict::Exclusive => DeviceConflictStrategy::Exclusive,
            DeviceConflict::PlatformExclusive => DeviceConflictStrategy::PlatformExclusive,
            DeviceConflict::Coexist => DeviceConflictStrategy::Coexist,
        };
        Self {
            user_id: login.user_id,
            token: String::new(),
            device_id: login.device_id,
            server_id: login.server_id,
            metadata: login.metadata,
            device_platform: login.device_platform,
            app_version: login.app_version,
            desired_conflict_strategy: i32::from(conflict),
            device_priority: 2, // Normal 优先级
            token_version: 0,
            initial_quality: None,
            resume_conversation_id: String::new(),
            app_state: login.device_state.app_state as i32,
            attention: login.device_state.attention as i32,
        }
    }
}

/// 心跳里上报给 Online 的服务端测量。
impl From<crate::domain::aggregate::QualitySample> for flare_proto::common::ConnectionQuality {
    fn from(sample: crate::domain::aggregate::QualitySample) -> Self {
        Self {
            rtt_ms: sample.rtt_ms,
            packet_loss_rate: sample.packet_loss_rate,
            last_measured_at: sample.last_measured_at_ms,
            network_type: sample.network_type,
            // 服务端质量服务仅采集 RTT/丢包；无线信号强度属客户端设备指标，
            // 服务端不可得，0 表示「不可用」（非「信号极差」）。
            signal_strength: 0,
        }
    }
}
