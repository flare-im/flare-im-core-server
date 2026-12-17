//! PushService gRPC：验身份 → 转命令 / 查询 → 调 `application::handlers` → 映射回 wire。

use std::sync::Arc;

use flare_im_core_protocol_grpc::push::push_service_server::PushService;
use flare_im_core_protocol_grpc::push::{
    InspectDevicePushBindingRequest, InspectDevicePushBindingResponse, PushCapabilityRequest,
    PushCapabilityResponse, PushCustomRequest, PushCustomResponse, PushMessageRequest,
    PushMessageResponse, PushNotificationRequest, PushNotificationResponse, QueryPushStatusRequest,
    QueryPushStatusResponse, RegisterDevicePushTokenRequest, RegisterDevicePushTokenResponse,
    ReportDeviceHandoffRequest, ReportDeviceHandoffResponse, ReportPushReceiptsRequest,
    ReportPushReceiptsResponse, RevokeDeviceBindingsRequest, RevokeDeviceBindingsResponse,
    RevokeDevicePushBindingRequest, RevokeDevicePushBindingResponse,
};
use flare_im_server_runtime::auth::SignedActorType;
use tonic::{Request, Response, Status};
use tracing::instrument;

use super::convert::device_binding::{
    binding_status, inspect_command, register_command, revoke_bindings_command,
};
use super::convert::push::{
    require_metadata_app, submission, validate_capability_request, validate_device_handoff,
};
use super::convert::receipt::receipts_command;
use crate::application::{PushProxyCommandHandler, PushProxyQueryHandler};
use crate::domain::PushSubmissionKind;
use identity::{
    require_app_id, require_binding_revoker, require_gateway_revoker, require_handoff_reporter,
    require_verified_actor, validate_registration_owner, verified_identity_session,
};

mod identity;
mod user_routes;

#[derive(Clone)]
pub struct PushServiceHandler {
    command_handler: Arc<PushProxyCommandHandler>,
    query_handler: Arc<PushProxyQueryHandler>,
    /// Why enqueue is refused (`None` = broker provenance is enforced); decided once at startup.
    delivery_refusal: Option<Arc<str>>,
}

impl PushServiceHandler {
    pub fn new(
        command_handler: Arc<PushProxyCommandHandler>,
        query_handler: Arc<PushProxyQueryHandler>,
        delivery_refusal: Option<String>,
    ) -> Self {
        Self {
            command_handler,
            query_handler,
            delivery_refusal: delivery_refusal.map(Arc::from),
        }
    }

    /// 登记绑定；另返回签名应用对这个通道能不能投递。
    async fn register_binding(
        &self,
        request: Request<RegisterDevicePushTokenRequest>,
    ) -> Result<(RegisterDevicePushTokenResponse, bool), Status> {
        let ctx = require_verified_actor(&request, SignedActorType::User)?;
        let req = request.into_inner();
        validate_registration_owner(&ctx, &req.user_id)?;
        let binding_id = req.binding_id.clone();
        let command =
            register_command(require_app_id(&ctx)?, verified_identity_session(&ctx)?, req)?;
        let deliverable = self
            .command_handler
            .register_device_binding(command)
            .await
            .map_err(binding_status)?;
        let response = RegisterDevicePushTokenResponse {
            success: true,
            binding_id,
            deliverable: None,
        };
        Ok((response, deliverable))
    }

    /// 查看绑定；另返回签名应用对这个通道能不能投递。
    async fn inspect_binding(
        &self,
        request: Request<InspectDevicePushBindingRequest>,
    ) -> Result<(InspectDevicePushBindingResponse, bool), Status> {
        let ctx = require_verified_actor(&request, SignedActorType::User)?;
        let req = request.into_inner();
        validate_registration_owner(&ctx, &req.user_id)?;
        let command = inspect_command(require_app_id(&ctx)?, req)?;
        let (row, deliverable) = self
            .command_handler
            .inspect_device_binding(command)
            .await
            .map_err(binding_status)?;
        let response = InspectDevicePushBindingResponse {
            version: row.version,
            current_binding_id: row.current_binding_id,
            state: row.state,
            deliverable: None,
        };
        Ok((response, deliverable))
    }

    /// Enqueue only when the Push consumers can run: acknowledging a task that no
    /// consumer may process would silently drop it.
    fn require_delivery_ready(&self) -> Result<(), Status> {
        match &self.delivery_refusal {
            None => Ok(()),
            Some(reason) => Err(Status::unavailable(reason.to_string())),
        }
    }
}

#[tonic::async_trait]
impl PushService for PushServiceHandler {
    #[instrument(skip(self, request))]
    async fn push_message(
        &self,
        request: Request<PushMessageRequest>,
    ) -> Result<Response<PushMessageResponse>, Status> {
        let ctx = require_verified_actor(&request, SignedActorType::Service)?;
        let app_id = require_app_id(&ctx)?;
        require_metadata_app(&request.get_ref().metadata, &app_id)?;
        if let Some(options) = request.get_ref().options.as_ref() {
            require_metadata_app(&options.metadata, &app_id)?;
        }
        self.require_delivery_ready()?;
        let req = request.into_inner();
        let mut response = PushMessageResponse::default();
        if !req.user_ids.is_empty() {
            response.task_id = self
                .command_handler
                .submit_push(
                    &ctx,
                    submission(PushSubmissionKind::Message, &req.user_ids, &req),
                )
                .await
                .map_err(|e| Status::internal(e.to_string()))?;
            response.success_count = req.user_ids.len() as i32;
        }
        Ok(Response::new(response))
    }

    #[instrument(skip(self, request))]
    async fn push_notification(
        &self,
        request: Request<PushNotificationRequest>,
    ) -> Result<Response<PushNotificationResponse>, Status> {
        let ctx = require_verified_actor(&request, SignedActorType::Service)?;
        let app_id = require_app_id(&ctx)?;
        require_metadata_app(&request.get_ref().metadata, &app_id)?;
        if let Some(options) = request.get_ref().options.as_ref() {
            require_metadata_app(&options.metadata, &app_id)?;
        }
        if let Some(notification) = request.get_ref().notification.as_ref() {
            require_metadata_app(&notification.metadata, &app_id)?;
        }
        self.require_delivery_ready()?;
        let req = request.into_inner();
        let mut response = PushNotificationResponse::default();
        if !req.user_ids.is_empty() {
            response.task_id = self
                .command_handler
                .submit_push(
                    &ctx,
                    submission(PushSubmissionKind::Notification, &req.user_ids, &req),
                )
                .await
                .map_err(|e| Status::internal(e.to_string()))?;
            response.success_count = req.user_ids.len() as i32;
        }
        Ok(Response::new(response))
    }

    #[instrument(skip(self, request))]
    async fn push_custom(
        &self,
        request: Request<PushCustomRequest>,
    ) -> Result<Response<PushCustomResponse>, Status> {
        let ctx = require_verified_actor(&request, SignedActorType::Service)?;
        let app_id = require_app_id(&ctx)?;
        require_metadata_app(&request.get_ref().metadata, &app_id)?;
        if let Some(options) = request.get_ref().options.as_ref() {
            require_metadata_app(&options.metadata, &app_id)?;
        }
        if let Some(custom_data) = request.get_ref().custom_data.as_ref() {
            require_metadata_app(&custom_data.attributes, &app_id)?;
        }
        self.require_delivery_ready()?;
        let req = request.into_inner();
        let mut response = PushCustomResponse::default();
        if !req.user_ids.is_empty() {
            response.task_id = self
                .command_handler
                .submit_push(
                    &ctx,
                    submission(PushSubmissionKind::Custom, &req.user_ids, &req),
                )
                .await
                .map_err(|e| Status::internal(e.to_string()))?;
            response.success_count = req.user_ids.len() as i32;
        }
        Ok(Response::new(response))
    }

    /// Online-only plugin realtime packet. No task status is kept: there is nothing to query
    /// for a packet that is dropped once delivered or expired.
    #[instrument(skip(self, request))]
    async fn push_capability(
        &self,
        request: Request<PushCapabilityRequest>,
    ) -> Result<Response<PushCapabilityResponse>, Status> {
        let ctx = require_verified_actor(&request, SignedActorType::Service)?;
        require_app_id(&ctx)?;
        validate_capability_request(request.get_ref())?;
        self.require_delivery_ready()?;
        let req = request.into_inner();
        self.command_handler
            .submit_push(
                &ctx,
                submission(PushSubmissionKind::Capability, &req.user_ids, &req),
            )
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        Ok(Response::new(PushCapabilityResponse {
            accepted_user_count: req.user_ids.len() as i32,
        }))
    }

    /// 内部 RPC 不带 `deliverable`，只有用户路由带（`user_routes`）。
    async fn register_device_push_token(
        &self,
        request: Request<RegisterDevicePushTokenRequest>,
    ) -> Result<Response<RegisterDevicePushTokenResponse>, Status> {
        let (response, _) = self.register_binding(request).await?;
        Ok(Response::new(response))
    }

    async fn inspect_device_push_binding(
        &self,
        request: Request<InspectDevicePushBindingRequest>,
    ) -> Result<Response<InspectDevicePushBindingResponse>, Status> {
        let (response, _) = self.inspect_binding(request).await?;
        Ok(Response::new(response))
    }

    async fn revoke_device_push_binding(
        &self,
        request: Request<RevokeDevicePushBindingRequest>,
    ) -> Result<Response<RevokeDevicePushBindingResponse>, Status> {
        let ctx = require_verified_actor(&request, SignedActorType::Service)?;
        require_gateway_revoker(&ctx)?;
        self.command_handler
            .revoke_device_binding(&request.into_inner().revocation_token)
            .await
            .map_err(binding_status)?;
        Ok(Response::new(RevokeDevicePushBindingResponse {
            success: true,
        }))
    }

    /// 设备交接入队。不在任何用户路径上：只有接入网关与 Online 的已验证服务身份可以上报，
    /// 否则任何能连到这个端口的进程都能替别人的设备触发推送。
    #[instrument(skip(self, request))]
    async fn report_device_handoff(
        &self,
        request: Request<ReportDeviceHandoffRequest>,
    ) -> Result<Response<ReportDeviceHandoffResponse>, Status> {
        let ctx = require_verified_actor(&request, SignedActorType::Service)?;
        let signed_app = require_handoff_reporter(&ctx)?;
        let handoff = request
            .into_inner()
            .handoff
            .ok_or_else(|| Status::invalid_argument("device handoff required"))?;
        validate_device_handoff(&handoff, Some(signed_app.as_str()))?;
        let handoff =
            flare_im_core_contracts::domain::device_handoff::DeviceHandoff::try_from(handoff)
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
        self.require_delivery_ready()?;
        self.command_handler
            .enqueue_device_handoff(&ctx, &handoff)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        Ok(Response::new(ReportDeviceHandoffResponse {
            accepted: true,
        }))
    }

    /// 服务端吊销推送绑定：设备、用户或应用被踢下线，设备被另一台设备顶替，或身份会话被吊销之后，
    /// 范围内的设备不该再收到任何推送。不在任何用户路径上，只有 Online 的已验证服务身份可以调用：
    /// 请求体点名了用户与设备，谁都能调就等于谁都能让别人的设备收不到推送。
    #[instrument(skip(self, request))]
    async fn revoke_device_bindings(
        &self,
        request: Request<RevokeDeviceBindingsRequest>,
    ) -> Result<Response<RevokeDeviceBindingsResponse>, Status> {
        let ctx = require_verified_actor(&request, SignedActorType::Service)?;
        let signed_app = require_binding_revoker(&ctx)?;
        let command = revoke_bindings_command(request.into_inner(), &signed_app)?;
        let revoked = self
            .command_handler
            .revoke_device_bindings(command)
            .await
            .map_err(binding_status)?;
        Ok(Response::new(RevokeDeviceBindingsResponse { revoked }))
    }

    /// 到达回执：只接受网关代签的用户身份，应用与用户必须等于签名。一条一条校验，认不出的跳过，
    /// 不让整批失败。回执是尽力而为的观测数据，不入队、不影响投递，所以不看 broker 的来源校验是否就绪。
    #[instrument(skip(self, request))]
    async fn report_push_receipts(
        &self,
        request: Request<ReportPushReceiptsRequest>,
    ) -> Result<Response<ReportPushReceiptsResponse>, Status> {
        let ctx = require_verified_actor(&request, SignedActorType::User)?;
        let app_id = require_app_id(&ctx)?;
        let req = request.into_inner();
        validate_registration_owner(&ctx, &req.user_id)?;
        let command = receipts_command(app_id, &req)?;
        let accepted = self.command_handler.report_push_receipts(command);
        Ok(Response::new(ReportPushReceiptsResponse { accepted }))
    }

    async fn query_push_status(
        &self,
        request: Request<QueryPushStatusRequest>,
    ) -> Result<Response<QueryPushStatusResponse>, Status> {
        let ctx = require_verified_actor(&request, SignedActorType::Service)?;
        let req = request.into_inner();
        let status = self
            .query_handler
            .task_status(&ctx, &req.task_id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .unwrap_or_else(|| "unknown".to_string());
        Ok(Response::new(QueryPushStatusResponse {
            task_id: req.task_id,
            status,
        }))
    }
}

#[cfg(test)]
mod identity_boundary_tests;

#[cfg(test)]
mod delivery_gate_tests;

#[cfg(test)]
mod deliverable_tests;
