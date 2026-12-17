#![allow(dead_code)]

pub mod descriptor;
use descriptor::{descriptor_permission, rpc_pair};

use std::sync::{Arc, Mutex};
use std::time::{Duration, UNIX_EPOCH};

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use ed25519_dalek::SigningKey;
use ed25519_dalek::pkcs8::{EncodePrivateKey, EncodePublicKey};
use flare_im_core_protocol::common::{
    ConversationDetail, ConversationLifecycleState, ConversationParticipant,
    ConversationVisibility, DevicePriority,
};
use flare_im_core_protocol_grpc::capability::capability_admin_service_server::{
    CapabilityAdminService, CapabilityAdminServiceServer,
};
use flare_im_core_protocol_grpc::capability::*;
use flare_im_core_protocol_grpc::conversation::conversation_admin_service_server::{
    ConversationAdminService, ConversationAdminServiceServer,
};
use flare_im_core_protocol_grpc::conversation::{
    AdminGetConversationRequest, AdminGetConversationResponse, AdminListConversationsRequest,
    AdminListConversationsResponse, AdminListParticipantsRequest, AdminListParticipantsResponse,
};
use flare_im_core_protocol_grpc::push::push_admin_service_server::{
    PushAdminService, PushAdminServiceServer,
};
use flare_im_core_protocol_grpc::push::{
    AdminQueryPushHealthRequest, AdminQueryPushHealthResponse, AdminQueryPushTraceRequest,
    AdminQueryPushTraceResponse, AdminSendTestPushRequest, AdminSendTestPushResponse,
    PushHealthCounts, PushProviderHealth, PushTraceEntryView, PushTraceView, TestPushResult,
};
use flare_im_core_protocol_grpc::signaling::online::online_admin_service_server::{
    OnlineAdminService, OnlineAdminServiceServer,
};
use flare_im_core_protocol_grpc::signaling::online::*;
use flare_im_core_service_kit::staff_context::{
    VerifiedStaff, require_staff_any, required_internal_context_verifier,
};
use flare_im_server_runtime::auth::kid;
use flare_im_server_runtime::auth::management::permission::{
    APP_KICK, APP_READ, CAPABILITIES_READ, CAPABILITIES_WRITE, CONVERSATIONS_READ, PLUGINS_READ,
    PLUGINS_WRITE, PUSH_READ, PUSH_WRITE, USERS_KICK, USERS_READ,
};
use flare_im_server_runtime::{
    SignedActorType, SignedContextIdentity, SignedContextSigner, SignedContextVerifier,
};
use tonic::transport::Channel;
use tonic::{Request as GrpcRequest, Response as GrpcResponse, Status};
use tower::ServiceExt;

pub const EMPLOYEE: &str = "employee-1";
pub const APP: &str = "app-a";
pub const OTHER_APP: &str = "app-b";
/// 一次下游调用：方法名、收到的 `x-flare-ctx`、`authorization`、所有 `x-*` 元数据键、请求摘要。
#[derive(Debug, Clone)]
pub struct Call {
    pub method: &'static str,
    pub signed_context: Vec<String>,
    pub authorization: Vec<String>,
    pub x_metadata: Vec<String>,
    pub request: String,
}

#[derive(Clone, Default)]
pub struct Recorder(Arc<Mutex<Vec<Call>>>);

impl Recorder {
    fn record<T>(&self, method: &'static str, request: &GrpcRequest<T>, summary: String) {
        let metadata = request.metadata();
        let values = |name: &str| -> Vec<String> {
            metadata
                .get_all(name)
                .iter()
                .map(|value| value.to_str().unwrap_or("<non-ascii>").to_string())
                .collect()
        };
        let x_metadata = metadata
            .keys()
            .map(|key| match key {
                tonic::metadata::KeyRef::Ascii(key) => key.as_str().to_string(),
                tonic::metadata::KeyRef::Binary(key) => key.as_str().to_string(),
            })
            .filter(|key| key.starts_with("x-") && key != "x-flare-ctx")
            .collect();
        self.0.lock().unwrap().push(Call {
            method,
            signed_context: values("x-flare-ctx"),
            authorization: values("authorization"),
            x_metadata,
            request: summary,
        });
    }

    pub fn calls(&self) -> Vec<Call> {
        self.0.lock().unwrap().clone()
    }

    pub fn clear(&self) {
        self.0.lock().unwrap().clear();
    }
}

/// prost 的 Timestamp 实现了 `From<SystemTime>`；按字段类型推断，测试不必依赖 prost-types。
fn at<T: From<std::time::SystemTime>>(seconds: u64) -> T {
    (UNIX_EPOCH + Duration::from_secs(seconds)).into()
}

#[derive(Clone)]
pub struct Fakes {
    pub recorder: Recorder,
    /// The Cell key set the real downstreams hold: the gateway's verifier.
    verifier: SignedContextVerifier,
    rpc_verifier: SignedContextVerifier,
}

impl Fakes {
    /// The real service's admin gate for one RPC: the forwarded Staff context, verified with
    /// the Cell key set, carrying one of `codes` (the set that RPC admits in the real service).
    fn gate<T>(&self, request: &GrpcRequest<T>, codes: &[&str]) -> Result<VerifiedStaff, Status> {
        require_staff_any(request, &self.verifier, codes)
    }

    /// [`Self::gate`] plus the app check of an RPC whose request names an app.
    fn gate_app<T>(
        &self,
        request: &GrpcRequest<T>,
        codes: &[&str],
        app_id: &str,
    ) -> Result<VerifiedStaff, Status> {
        let staff = self.gate(request, codes)?;
        staff.require_app(app_id)?;
        Ok(staff)
    }

    /// Capability's plugin route book: the code, platform staff for registration, the app.
    fn gate_plugins<T>(
        &self,
        request: &GrpcRequest<T>,
        code: &str,
        app_id: &str,
    ) -> Result<VerifiedStaff, Status> {
        let staff = self.gate_app(request, &[code], app_id)?;
        if code == PLUGINS_WRITE && !staff.is_deployment_staff() {
            return Err(Status::permission_denied(
                "plugin registration is for platform staff only",
            ));
        }
        Ok(staff)
    }
}

/// The hook administer operations Capability reads and writes (its `READ_OPERATIONS` and
/// `WRITE_OPERATIONS`): reads need `core:hooks:read`, writes `core:hooks:write`.
const HOOK_WRITE_OPERATIONS: [&str; 4] = [
    "flare.extension.v1.hook_config.create",
    "flare.extension.v1.hook_config.update",
    "flare.extension.v1.hook_config.delete",
    "flare.extension.v1.hook_config.set_status",
];

fn conversation(conversation_id: &str) -> ConversationDetail {
    let mut attributes = std::collections::HashMap::new();
    attributes.insert("topic".to_string(), "ops".to_string());
    ConversationDetail {
        conversation_id: conversation_id.to_string(),
        conversation_type: "group".to_string(),
        display_name: "Ops".to_string(),
        avatar_url: "https://cdn.example/ops.png".to_string(),
        description: "operations".to_string(),
        visibility: ConversationVisibility::App as i32,
        lifecycle_state: ConversationLifecycleState::ConversationLifecycleActive as i32,
        created_at: 1_700_000_000_000,
        updated_at: 1_700_000_100_000,
        member_count: 3,
        channel_id: "g-1".to_string(),
        attributes,
        ..Default::default()
    }
}

fn downstream_failure(key: &str) -> Option<Status> {
    match key {
        "missing" | "d-gone" => Some(Status::not_found("not here: id-secret-1")),
        "denied" | "d-foreign" => Some(Status::permission_denied("app id-secret-1")),
        "down" | "d-down" => Some(Status::unavailable("backend id-secret-1")),
        "slow" => Some(Status::deadline_exceeded("backend id-secret-1")),
        _ => None,
    }
}

#[tonic::async_trait]
impl ConversationAdminService for Fakes {
    async fn admin_list_conversations(
        &self,
        request: GrpcRequest<AdminListConversationsRequest>,
    ) -> Result<GrpcResponse<AdminListConversationsResponse>, Status> {
        let r = request.get_ref();
        let summary = format!(
            "cursor={} limit={} include_deleted={}",
            r.cursor, r.limit, r.include_deleted
        );
        self.recorder
            .record("AdminListConversations", &request, summary);
        require_staff_any(&request, &self.rpc_verifier, &[CONVERSATIONS_READ])?;
        if r.limit < 0 {
            return Err(Status::invalid_argument("negative page size"));
        }
        Ok(GrpcResponse::new(AdminListConversationsResponse {
            conversations: vec![conversation("c1")],
            next_cursor: "c1:next".to_string(),
            has_more: true,
            limit: if r.limit == 0 { 50 } else { r.limit.min(200) },
        }))
    }

    async fn admin_get_conversation(
        &self,
        request: GrpcRequest<AdminGetConversationRequest>,
    ) -> Result<GrpcResponse<AdminGetConversationResponse>, Status> {
        let id = request.get_ref().conversation_id.clone();
        self.recorder.record(
            "AdminGetConversation",
            &request,
            format!("conversation_id={id}"),
        );
        require_staff_any(&request, &self.rpc_verifier, &[CONVERSATIONS_READ])?;
        if let Some(status) = downstream_failure(&id) {
            return Err(status);
        }
        Ok(GrpcResponse::new(AdminGetConversationResponse {
            detail: Some(conversation(&id)),
        }))
    }

    async fn admin_list_participants(
        &self,
        request: GrpcRequest<AdminListParticipantsRequest>,
    ) -> Result<GrpcResponse<AdminListParticipantsResponse>, Status> {
        let r = request.get_ref().clone();
        let summary = format!(
            "conversation_id={} cursor={} limit={} include_removed={}",
            r.conversation_id, r.cursor, r.limit, r.include_removed
        );
        self.recorder
            .record("AdminListParticipants", &request, summary);
        let staff = require_staff_any(&request, &self.rpc_verifier, &[CONVERSATIONS_READ])?;
        tracing::info!(
            target: "admin_audit",
            access = "read",
            route = "conversations.participants",
            actor_id = %staff.actor_id,
            app_id = %staff.app_id,
            request_id = %staff.request_id,
            target = %r.conversation_id.chars().take(128).collect::<String>().escape_debug(),
            audit_reason = %staff.reason.as_deref().unwrap_or_default().escape_debug(),
            "admin sensitive read accepted"
        );
        if let Some(status) = downstream_failure(&r.conversation_id) {
            return Err(status);
        }
        Ok(GrpcResponse::new(AdminListParticipantsResponse {
            conversation_id: r.conversation_id,
            participants: vec![ConversationParticipant {
                user_id: "u1".to_string(),
                roles: vec!["owner".to_string()],
                muted: false,
                pinned: false,
                attributes: Default::default(),
                joined_at: 1_700_000_000_000,
                visible_from_seq: i64::MAX,
                mention_only: false,
                archived: false,
            }],
            next_cursor: String::new(),
            has_more: false,
            member_count: 1,
            limit: if r.limit == 0 { 200 } else { r.limit.min(500) },
        }))
    }
}

fn device(device_id: &str) -> DeviceInfo {
    DeviceInfo {
        device_id: device_id.to_string(),
        platform: "ios".to_string(),
        model: "iPhone".to_string(),
        os_version: "18.0".to_string(),
        last_active_time: Some((UNIX_EPOCH + Duration::from_millis(1_700_000_000_250)).into()),
        priority: DevicePriority::High as i32,
        token_version: 4,
        connection_quality: None,
        conversation_id: "conn-internal".to_string(),
        gateway_id: "gw-1".to_string(),
        server_id: "srv-1".to_string(),
        ..Default::default()
    }
}

/// 用户 → 在线设备：`u1` 两台，其中 `d-gone` 在列出后、踢之前已下线。
fn devices_of(user_id: &str) -> Vec<DeviceInfo> {
    match user_id {
        "u1" => vec![device("d1"), device("d-gone")],
        "u-foreign" => vec![device("d1"), device("d-foreign")],
        _ => Vec::new(),
    }
}

fn unimplemented<T>() -> Result<GrpcResponse<T>, Status> {
    Err(Status::unimplemented("not used by admin-gateway"))
}

/// Push Proxy 的管理员接口：与真实服务一样只认 `core:users:read`，应用取自签名。`u1` 有一条
/// 消息 `m-9` 的决策链；按别的消息查是空的。
#[tonic::async_trait]
impl PushAdminService for Fakes {
    async fn admin_query_push_trace(
        &self,
        request: GrpcRequest<AdminQueryPushTraceRequest>,
    ) -> Result<GrpcResponse<AdminQueryPushTraceResponse>, Status> {
        let r = request.get_ref();
        let user_id = r.user_id.clone();
        let summary = format!(
            "user_id={user_id} message_id={} limit={}",
            r.message_id.as_deref().unwrap_or("-"),
            r.limit
                .map_or_else(|| "-".to_owned(), |limit| limit.to_string())
        );
        self.recorder
            .record("AdminQueryPushTrace", &request, summary);
        let staff = require_staff_any(&request, &self.rpc_verifier, &[USERS_READ])?;
        if r.limit == Some(0) {
            return Err(Status::invalid_argument("limit must be at least 1"));
        }
        flare_im_core_service_kit::staff_context::audit_management_read(
            &staff,
            "users.push_traces",
            &user_id,
        );
        if let Some(status) = downstream_failure(&user_id) {
            return Err(status);
        }
        let wanted = request.get_ref().message_id.as_deref();
        let traces = if user_id == "u1" && wanted.is_none_or(|message_id| message_id == "m-9") {
            vec![PushTraceView {
                trace_key: "m-9".into(),
                conversation_id: "c1".into(),
                first_at_ms: 1_700_000_000_000,
                entries: vec![
                    PushTraceEntryView {
                        at_ms: 1_700_000_000_000,
                        stage: "route".into(),
                        device_id: "d1".into(),
                        fields: std::collections::HashMap::from([
                            ("conv".to_string(), "c1".to_string()),
                            ("state".to_string(), "parked".to_string()),
                            ("path".to_string(), "direct".to_string()),
                        ]),
                    },
                    PushTraceEntryView {
                        at_ms: 1_700_000_000_900,
                        stage: "receipt".into(),
                        device_id: "d1".into(),
                        fields: std::collections::HashMap::from([
                            ("conv".to_string(), "c1".to_string()),
                            ("provider".to_string(), "apns".to_string()),
                        ]),
                    },
                ],
            }]
        } else {
            Vec::new()
        };
        Ok(GrpcResponse::new(AdminQueryPushTraceResponse {
            user_id,
            traces,
        }))
    }

    /// 与真实服务一样只认 `core:push:read`：fcm 有一次失败，其余厂商全零。
    async fn admin_query_push_health(
        &self,
        request: GrpcRequest<AdminQueryPushHealthRequest>,
    ) -> Result<GrpcResponse<AdminQueryPushHealthResponse>, Status> {
        self.recorder
            .record("AdminQueryPushHealth", &request, String::new());
        let staff = require_staff_any(&request, &self.rpc_verifier, &[PUSH_READ])?;
        flare_im_core_service_kit::staff_context::audit_management_read(
            &staff,
            "push.health",
            &staff.app_id,
        );
        let row = |provider: &str, failure: u32, code: &str| PushProviderHealth {
            provider: provider.into(),
            last_hour: Some(PushHealthCounts {
                success: 2,
                failure,
                dead_tokens: 0,
            }),
            last_day: Some(PushHealthCounts {
                success: 20,
                failure,
                dead_tokens: failure,
            }),
            last_error_code: code.into(),
            last_error_at_ms: if code.is_empty() {
                0
            } else {
                1_700_000_000_000
            },
        };
        Ok(GrpcResponse::new(AdminQueryPushHealthResponse {
            providers: vec![
                row("apns", 0, ""),
                row("fcm", 1, "UNREGISTERED"),
                row("getui", 0, ""),
                row("jpush", 0, ""),
            ],
        }))
    }

    /// 与真实服务一样只认 `core:push:write`：`u1` 有一台手机，`u-none` 没有绑定，`u-busy` 被限频。
    async fn admin_send_test_push(
        &self,
        request: GrpcRequest<AdminSendTestPushRequest>,
    ) -> Result<GrpcResponse<AdminSendTestPushResponse>, Status> {
        let r = request.get_ref();
        let summary = format!(
            "user_id={} device_id={}",
            r.user_id,
            r.device_id.as_deref().unwrap_or("-")
        );
        self.recorder.record("AdminSendTestPush", &request, summary);
        require_staff_any(&request, &self.rpc_verifier, &[PUSH_WRITE])?;
        let refusal = |code, reason: &str| {
            flare_im_server_runtime::gateway::errors::GatewayError::rpc_status(code, reason, "")
        };
        match r.user_id.as_str() {
            "u-none" => Err(refusal(tonic::Code::NotFound, "PUSH_TEST_NO_BINDING")),
            "u-busy" => Err(refusal(
                tonic::Code::ResourceExhausted,
                "PUSH_TEST_RATE_LIMITED",
            )),
            _ => Ok(GrpcResponse::new(AdminSendTestPushResponse {
                results: vec![TestPushResult {
                    device_id: "d1".into(),
                    provider: "fcm".into(),
                    outcome: "accepted".into(),
                    code: String::new(),
                }],
                pending: false,
            })),
        }
    }
}

fn admin_device(device: DeviceInfo) -> AdminDevice {
    AdminDevice {
        device_id: device.device_id,
        platform: device.platform,
        model: device.model,
        os_version: device.os_version,
        priority: "high".into(),
        token_version: device.token_version.to_string(),
        last_active_at: device
            .last_active_time
            .map(|ts| ts.seconds * 1000 + i64::from(ts.nanos) / 1_000_000),
        gateway_id: device.gateway_id,
        server_id: device.server_id,
    }
}

#[tonic::async_trait]
impl OnlineAdminService for Fakes {
    async fn admin_list_user_devices(
        &self,
        request: GrpcRequest<AdminListUserDevicesRequest>,
    ) -> Result<GrpcResponse<AdminUserDevices>, Status> {
        let staff = require_staff_any(&request, &self.rpc_verifier, &[USERS_READ])?;
        let user_id = request.get_ref().user_id.clone();
        self.recorder.record(
            "AdminListUserDevices",
            &request,
            format!("user_id={user_id}"),
        );
        flare_im_core_service_kit::staff_context::audit_management_read(
            &staff,
            "users.devices",
            &user_id,
        );
        if let Some(status) = downstream_failure(&user_id) {
            return Err(status);
        }
        Ok(GrpcResponse::new(AdminUserDevices {
            devices: devices_of(&user_id).into_iter().map(admin_device).collect(),
            user_id,
        }))
    }

    async fn admin_get_user_presence(
        &self,
        request: GrpcRequest<AdminGetUserPresenceRequest>,
    ) -> Result<GrpcResponse<AdminUserPresence>, Status> {
        let staff = require_staff_any(&request, &self.rpc_verifier, &[USERS_READ])?;
        let user_id = request.get_ref().user_id.clone();
        self.recorder.record(
            "AdminGetUserPresence",
            &request,
            format!("user_id={user_id}"),
        );
        flare_im_core_service_kit::staff_context::audit_management_read(
            &staff,
            "users.presence",
            &user_id,
        );
        let online = user_id == "u1";
        Ok(GrpcResponse::new(AdminUserPresence {
            user_id,
            online: Some(online),
            devices: online
                .then(|| admin_device(device("d1")))
                .into_iter()
                .collect(),
            last_seen_at: online.then_some(1_700_000_000_000),
        }))
    }

    async fn admin_kick_user(
        &self,
        request: GrpcRequest<AdminKickUserRequest>,
    ) -> Result<GrpcResponse<AdminUserKickResult>, Status> {
        let staff = require_staff_any(&request, &self.rpc_verifier, &[USERS_KICK])?;
        let user = &request.get_ref().user_id;
        self.recorder.record(
            "AdminKickUser",
            &request,
            format!(
                "user_id={user} reason={}",
                staff.reason.as_deref().unwrap_or_default()
            ),
        );
        if user == "u-foreign" {
            return Err(Status::permission_denied("foreign test session"));
        }
        Ok(GrpcResponse::new(AdminUserKickResult {
            user_id: user.clone(),
            kicked: if user == "u1" {
                vec!["d1".into()]
            } else {
                Vec::new()
            },
            already_offline: Vec::new(),
        }))
    }

    async fn admin_kick_device(
        &self,
        request: GrpcRequest<AdminKickDeviceRequest>,
    ) -> Result<GrpcResponse<AdminDeviceKickResult>, Status> {
        let staff = require_staff_any(&request, &self.rpc_verifier, &[USERS_KICK])?;
        let r = request.get_ref();
        let reason = staff.reason.as_deref().unwrap_or_default();
        self.recorder.record(
            "AdminKickDevice",
            &request,
            format!(
                "user_id={} device_id={} reason={reason}",
                r.user_id, r.device_id
            ),
        );
        tracing::info!(target: "admin_audit", access = "write", route = "devices.kick", actor_id = %staff.actor_id, app_id = %staff.app_id, request_id = %staff.request_id, target = %format!("{}/{}", r.user_id, r.device_id), audit_reason = %reason, idempotency_key = request.metadata().get("idempotency-key").unwrap().to_str().unwrap(), "test kick");
        if let Some(status) = downstream_failure(&r.device_id) {
            return Err(status);
        }
        Ok(GrpcResponse::new(AdminDeviceKickResult {
            user_id: r.user_id.clone(),
            device_id: r.device_id.clone(),
            kicked: true,
        }))
    }

    async fn admin_kick_app(
        &self,
        request: GrpcRequest<AdminKickAppRequest>,
    ) -> Result<GrpcResponse<AdminAppKickResult>, Status> {
        let staff = require_staff_any(&request, &self.rpc_verifier, &[APP_KICK])?;
        let app = staff.app_id;
        self.recorder.record(
            "AdminKickApp",
            &request,
            format!(
                "app_id={app} reason={}",
                staff.reason.as_deref().unwrap_or_default()
            ),
        );
        Ok(GrpcResponse::new(AdminAppKickResult {
            app_id: app,
            kicked: 3,
        }))
    }
}

#[tonic::async_trait]
impl CapabilityAdminService for Fakes {
    async fn list_app_capability_switches(
        &self,
        request: GrpcRequest<ListAppCapabilitySwitchesRequest>,
    ) -> Result<GrpcResponse<AppCapabilityStates>, Status> {
        self.recorder
            .record("ListAppCapabilitySwitches", &request, String::new());
        require_staff_any(&request, &self.rpc_verifier, &[CAPABILITIES_READ])?;
        Ok(GrpcResponse::new(AppCapabilityStates {
            app_id: APP.to_string(),
            switches: vec![
                AppCapabilityState {
                    capability_id: "example.poll".to_string(),
                    enabled: Some(true),
                    updated_at: Some(1_700_000_000_000),
                },
                AppCapabilityState {
                    capability_id: "translate".to_string(),
                    enabled: Some(false),
                    updated_at: None,
                },
            ],
        }))
    }

    async fn get_app_runtime(
        &self,
        request: GrpcRequest<GetAppRuntimeRequest>,
    ) -> Result<GrpcResponse<AdminAppRuntime>, Status> {
        self.recorder
            .record("GetAppRuntime", &request, String::new());
        require_staff_any(&request, &self.rpc_verifier, &[APP_READ])?;
        Ok(GrpcResponse::new(AdminAppRuntime {
            app_id: APP.to_string(),
            projected: Some(true),
            name: "App A".to_string(),
            status: "suspended".into(),
            quota: Some(AdminAppQuota {
                max_users: 100,
                max_groups: 10,
                max_group_members: 500,
                send_qps: 20,
                sync_pull_qps: 40,
                max_online_devices_per_user: 3,
            }),
            settings_json: r#"{"locale":"zh-CN"}"#.to_string(),
            version: "9".into(),
            projected_at: Some(1_700_000_000_000),
            updated_at: Some(1_700_000_001_000),
        }))
    }
    async fn list_capabilities(
        &self,
        request: GrpcRequest<ListCapabilitiesRequest>,
    ) -> Result<GrpcResponse<ListCapabilitiesResponse>, Status> {
        self.recorder
            .record("ListCapabilities", &request, String::new());
        require_staff_any(&request, &self.rpc_verifier, &[CAPABILITIES_READ])?;
        Ok(GrpcResponse::new(ListCapabilitiesResponse {
            capabilities: ["ai.summary", "example.poll"]
                .into_iter()
                .map(|id| CapabilityDescriptor {
                    capability_id: id.to_string(),
                    plugin_id: "builtin".to_string(),
                    version: "1.0".to_string(),
                    scope: "app".to_string(),
                    visibility: "public".to_string(),
                    permissions: vec!["call".to_string()],
                    message_types: Vec::new(),
                    timeout_ms: 3000,
                    description: format!("{id} capability"),
                })
                .collect(),
        }))
    }

    async fn set_app_capability_switch(
        &self,
        request: GrpcRequest<AdminCapabilitySwitchRequest>,
    ) -> Result<GrpcResponse<AdminCapabilitySwitchResult>, Status> {
        let staff = require_staff_any(&request, &self.rpc_verifier, &[CAPABILITIES_WRITE])?;
        let r = request.get_ref();
        let enabled = r
            .enabled
            .ok_or_else(|| Status::invalid_argument("enabled required"))?;
        let app = staff.app_id;
        self.recorder.record(
            "SetAppCapabilitySwitch",
            &request,
            format!(
                "app_id={app} capability_id={} enabled={enabled}",
                r.capability_id
            ),
        );
        if let Some(status) = downstream_failure(&r.capability_id) {
            return Err(status);
        }
        tracing::info!(target: "admin_audit", access = "write", route = "capabilities.app.switch", actor_id = %staff.actor_id, app_id = %app, request_id = %staff.request_id, target = %r.capability_id, audit_reason = %staff.reason.as_deref().unwrap_or_default(), "test switch");
        Ok(GrpcResponse::new(AdminCapabilitySwitchResult {
            app_id: app,
            capability_id: r.capability_id.clone(),
            enabled: Some(enabled),
            message: "app capability switch updated".into(),
        }))
    }

    async fn list_registered_plugins(
        &self,
        request: GrpcRequest<AdminPluginListRequest>,
    ) -> Result<GrpcResponse<AdminPluginList>, Status> {
        let staff = require_staff_any(&request, &self.rpc_verifier, &[PLUGINS_READ])?;
        let app = staff.app_id;
        self.recorder.record(
            "ListRegisteredPlugins",
            &request,
            format!(
                "app_id={app} capability_id={}",
                request
                    .get_ref()
                    .capability_id
                    .as_deref()
                    .unwrap_or_default()
            ),
        );
        let plugins = ["plugin-a", "plugin-b"]
            .into_iter()
            .map(|plugin_id| AdminPluginInstance {
                plugin_id: plugin_id.into(),
                capability_id: "example.poll".into(),
                grpc_authority: "discovery://flare-poll".into(),
                plugin_version: "1.2.0".into(),
                api_version: "v2".into(),
                manifest_sha256: "ab".repeat(32),
                declared_operations: vec!["example.poll".into()],
                unverified: Some(false),
                labels: Default::default(),
            })
            .collect();
        Ok(GrpcResponse::new(AdminPluginList {
            app_id: app,
            plugins,
        }))
    }
}

/// 替身的 Hook 配置：`hook-missing` 不存在。
pub async fn spawn_fakes(verifier: SignedContextVerifier) -> (std::net::SocketAddr, Recorder) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    assert!(address.ip().is_loopback());
    let fakes = Fakes {
        recorder: Recorder::default(),
        verifier,
        rpc_verifier: rpc_pair().1,
    };
    let recorder = fakes.recorder.clone();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(ConversationAdminServiceServer::new(fakes.clone()))
            .add_service(OnlineAdminServiceServer::new(fakes.clone()))
            .add_service(PushAdminServiceServer::new(fakes.clone()))
            .add_service(CapabilityAdminServiceServer::new(fakes))
            .serve_with_incoming(tonic::transport::server::TcpIncoming::from(listener)),
    );
    (address, recorder)
}

fn pem_pair(seed: u8) -> (String, String) {
    let key = SigningKey::from_bytes(&[seed; 32]);
    (
        key.to_pkcs8_pem(Default::default()).unwrap().to_string(),
        key.verifying_key()
            .to_public_key_pem(Default::default())
            .unwrap(),
    )
}

/// The IM Server staff gateway, as the signer of the staff context: it holds the Cell
/// key registered as `kid=gateway`. The verifier the Admin Gateway (and every stand-in
/// downstream) gets is built by the production constructor from a key-set spec that also holds
/// a hook key, so a Staff context signed with the wrong component key is refused by kid.
pub struct Gateway {
    signer: SignedContextSigner,
    hook_signer: SignedContextSigner,
    pub verifier: SignedContextVerifier,
    http: descriptor::DescriptorFixture,
}

impl Gateway {
    pub fn new() -> Self {
        Self::new_with_seed(73)
    }

    /// Another Cell key pair: a context it signs must be refused by the gateway's verifier.
    pub fn new_with_seed(seed: u8) -> Self {
        let (gateway_private, gateway_public) = pem_pair(seed);
        let (hook_private, hook_public) = pem_pair(seed.wrapping_add(100));
        let keys_spec = serde_json::to_string(&std::collections::BTreeMap::from([
            (kid::GATEWAY, gateway_public.as_str()),
            (kid::HOOK, hook_public.as_str()),
        ]))
        .unwrap();
        Self {
            signer: SignedContextSigner::from_private_key(&gateway_private)
                .unwrap()
                .with_kid(kid::GATEWAY)
                .unwrap(),
            hook_signer: SignedContextSigner::from_private_key(&hook_private)
                .unwrap()
                .with_kid(kid::HOOK)
                .unwrap(),
            http: descriptor::DescriptorFixture::new(seed),
            verifier: required_internal_context_verifier(
                "admin-gateway",
                Some(keys_spec.as_str()),
                None,
            )
            .unwrap()
            .require_staff_kid([kid::GATEWAY]),
        }
    }

    fn identity(subject: &str, app: &str, permission: &str) -> SignedContextIdentity {
        SignedContextIdentity::new(SignedActorType::Staff, subject, app, "req-staff-1")
            .with_staff_grant(
                Some("tenant-1".to_string()),
                Some(permission.to_string()),
                3,
            )
            .with_trace_id("trace-staff-1")
    }

    /// An tenant staff context for `app` carrying `permission`.
    pub fn staff_token(&self, subject: &str, app: &str, permission: &str) -> String {
        self.signer
            .sign(&Self::identity(subject, app, permission))
            .unwrap()
    }

    /// A platform staff context (no tenant) for `app` carrying `permission`.
    pub fn deployment_staff_token(&self, subject: &str, app: &str, permission: &str) -> String {
        self.signer
            .sign(
                &SignedContextIdentity::new(SignedActorType::Staff, subject, app, "req-staff-1")
                    .with_staff_grant(None, Some(permission.to_string()), 3)
                    .with_trace_id("trace-staff-1"),
            )
            .unwrap()
    }

    /// The staff context for one admin route: the route's permission code, as the admin
    /// partition would sign it.
    pub fn token_for(&self, method: &str, path: &str) -> String {
        self.token_for_app(method, path, APP)
    }

    pub fn token_for_app(&self, method: &str, path: &str, app: &str) -> String {
        let permission = descriptor_permission(method, path)
            .unwrap_or_else(|| panic!("{method} {path} is not a Core management route"));
        self.conversation_token(method, path, app, &permission)
    }

    pub fn conversation_token(
        &self,
        method: &str,
        path: &str,
        app: &str,
        permission: &str,
    ) -> String {
        self.http
            .sign(&Self::identity(EMPLOYEE, app, permission), method, path)
    }

    /// A Staff context signed with the hook key: valid signature, wrong component.
    pub fn hook_signed_staff_token(&self, app: &str, permission: &str) -> String {
        self.hook_signer
            .sign(&Self::identity(EMPLOYEE, app, permission))
            .unwrap()
    }

    /// An tenant staff context for `app` with no permission claim at all: it verifies,
    /// but no route's code matches it.
    pub fn staff_token_without_permission(&self, subject: &str, app: &str) -> String {
        self.signer
            .sign(
                &SignedContextIdentity::new(SignedActorType::Staff, subject, app, "req-staff-1")
                    .with_staff_grant(Some("tenant-1".to_string()), None, 3)
                    .with_trace_id("trace-staff-1"),
            )
            .unwrap()
    }

    /// A non-staff context signed with the gateway key.
    pub fn service_token(&self, app: &str) -> String {
        self.signer
            .sign(&SignedContextIdentity::new(
                SignedActorType::Service,
                "flare-im-bridge",
                app,
                "req-service-1",
            ))
            .unwrap()
    }
}

impl Default for Gateway {
    fn default() -> Self {
        Self::new()
    }
}

pub struct Harness {
    pub router: Router,
    pub recorder: Recorder,
    pub gateway: Gateway,
    pub downstream: std::net::SocketAddr,
}

pub async fn harness(capability: bool) -> Harness {
    let gateway = Gateway::new();
    let (address, recorder) = spawn_fakes(gateway.verifier.clone()).await;
    let channel = Channel::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_lazy();
    let router = gateway.http.router(channel, capability);
    Harness {
        router,
        recorder,
        gateway,
        downstream: address,
    }
}

/// ADM-01 路由：(方法, 路径)。写操作是三个 POST。
pub const OPS_ROUTES: &[(&str, &str)] = &[
    ("GET", "/api/v1/admin/conversations"),
    ("GET", "/api/v1/admin/conversations/c1"),
    ("GET", "/api/v1/admin/conversations/c1/participants"),
    ("GET", "/api/v1/admin/users/u1/devices"),
    ("GET", "/api/v1/admin/users/u1/presence"),
    ("GET", "/api/v1/admin/users/u1/push-traces"),
    ("GET", "/api/v1/admin/push/health"),
    ("POST", "/api/v1/admin/push/tests"),
    ("POST", "/api/v1/admin/users/u1/kick"),
    ("POST", "/api/v1/admin/users/u1/devices/d1/kick"),
    ("POST", "/api/v1/admin/app/kick-all"),
    ("GET", "/api/v1/admin/app/runtime"),
    ("GET", "/api/v1/admin/capabilities/app"),
    ("GET", "/api/v1/admin/plugins"),
];

/// R3-2 新增的 Capability 路由：目录、能力开关、插件登记与 Hook 治理（方法, 路径, JSON 请求体）。
pub const WRITE_HEADERS: &[(&str, &str)] = &[
    ("x-audit-reason", "incident-42 containment"),
    ("idempotency-key", "idem-1"),
];

/// 写方法（按共享路由表：GET 以外都是写，两个只读查询 POST 除外）。
pub fn is_write(method: &str, path: &str) -> bool {
    descriptor::descriptor_write(method, path)
}

/// 带 Staff 上下文的请求构造器；`extra` 追加其他头，`body` 为 JSON 请求体。
pub fn request_with_body(
    method: &str,
    path: &str,
    token: Option<&str>,
    extra: &[(&str, &str)],
    body: Option<&str>,
) -> Request<Body> {
    let mut builder = Request::builder().method(method).uri(path);
    if let Some(token) = token {
        builder = builder.header("x-flare-ctx", token);
    }
    for (name, value) in extra {
        builder = builder.header(*name, *value);
    }
    match body {
        Some(body) => builder
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
        None => builder.body(Body::empty()).unwrap(),
    }
}

/// 带 Staff 上下文的请求构造器；`extra` 追加其他头。
pub fn request(
    method: &str,
    path: &str,
    token: Option<&str>,
    extra: &[(&str, &str)],
) -> Request<Body> {
    request_with_body(method, path, token, extra, None)
}

/// 管理员请求：按路由签对应权限码的 Staff 上下文，写路由自动带齐审计头。
pub fn admin_request(method: &str, path: &str, gateway: &Gateway) -> Request<Body> {
    admin_request_with_body(method, path, gateway, None)
}

pub fn admin_request_with_body(
    method: &str,
    path: &str,
    gateway: &Gateway,
    body: Option<&str>,
) -> Request<Body> {
    let extra = if is_write(method, path) {
        WRITE_HEADERS
    } else {
        &[]
    };
    let token = gateway.token_for(method, path);
    request_with_body(method, path, Some(&token), extra, body)
}

pub async fn send(router: &Router, request: Request<Body>) -> (StatusCode, serde_json::Value) {
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let json = if body.is_empty() {
        serde_json::Value::Null
    } else {
        serde_json::from_slice(&body).unwrap_or_else(|_| {
            serde_json::Value::String(String::from_utf8_lossy(&body).into_owned())
        })
    };
    (status, json)
}

/// `data` 对象的字段名集合（排好序），用于钉住响应形状。
pub fn keys(value: &serde_json::Value) -> Vec<String> {
    let mut keys: Vec<String> = value
        .as_object()
        .unwrap_or_else(|| panic!("expected an object, got {value}"))
        .keys()
        .cloned()
        .collect();
    keys.sort();
    keys
}

pub fn sorted(fields: &[&str]) -> Vec<String> {
    let mut fields: Vec<String> = fields.iter().map(|f| f.to_string()).collect();
    fields.sort();
    fields
}

/// 网关只把已验过的 Staff 上下文原样交给下游，不带 `authorization`，也不带任何 `x-*` 身份元数据
/// （消息检索路由另带请求号与追踪号，见 admin_messages_contract）。转发的上下文用网关的验签器
/// 验：员工、应用与权限码就是网关 admin 分区签进去的。
pub fn assert_forwarded_only_the_staff_context(
    call: &Call,
    gateway: &Gateway,
    app: &str,
    permission: &str,
) {
    assert_eq!(call.signed_context.len(), 1, "{}", call.method);
    let claims = gateway
        .verifier
        .verify(&call.signed_context[0])
        .unwrap_or_else(|_| panic!("{} forwarded a context that does not verify", call.method));
    assert_eq!(claims.actor_type, SignedActorType::Staff, "{}", call.method);
    assert_eq!(claims.actor_id, EMPLOYEE, "{}", call.method);
    assert_eq!(claims.app_id, app, "{}", call.method);
    assert_eq!(
        claims.permission.as_deref(),
        Some(permission),
        "{}",
        call.method
    );
    assert_eq!(claims.kid, kid::GATEWAY, "{}", call.method);
    assert!(
        call.authorization.is_empty(),
        "{} received a bearer {:?}",
        call.method,
        call.authorization
    );
    assert!(
        call.x_metadata.is_empty(),
        "{} received unsigned identity metadata {:?}",
        call.method,
        call.x_metadata
    );
}

/// [`assert_forwarded_only_the_staff_context`] for the route the request went to: the
/// forwarded permission is that route's code.
pub fn assert_forwarded_for_route(call: &Call, gateway: &Gateway, method: &str, path: &str) {
    let permission = descriptor_permission(method, path).expect("management permission");
    descriptor::assert_descriptor_context(call, &gateway.token_for(method, path), &permission);
}
