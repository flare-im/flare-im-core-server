use flare_im_core_protocol_grpc::push::{
    DevicePushProvider, PushReceipt, UserInspectDeviceBindingRequest,
    UserRegisterDeviceTokenRequest, UserReportPushReceiptsRequest,
    push_user_service_server::PushUserService,
};

use super::*;

#[tonic::async_trait]
impl PushUserService for PushServiceHandler {
    async fn register_device_token(
        &self,
        request: Request<UserRegisterDeviceTokenRequest>,
    ) -> Result<Response<RegisterDevicePushTokenResponse>, Status> {
        let (user_id, device_id) = device_caller(&request, &request.get_ref().device_id, false)?;
        let provider = parse_provider(&request.get_ref().provider)?;
        if !request
            .get_ref()
            .platform
            .trim()
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        {
            return Err(Status::invalid_argument("invalid device platform"));
        }
        let (mut response, deliverable) = self
            .register_binding(request.map(|input| RegisterDevicePushTokenRequest {
                user_id,
                device_id,
                provider,
                platform: input.platform.trim().to_owned(),
                token: input.token.trim().to_owned(),
                binding_id: input.binding_id,
                expected_version: input.expected_version,
                expires_at_ms: input.expires_at_ms,
                app_bundle: input.app_bundle,
                environment: input.environment,
                locale: input.locale,
                time_zone: input.time_zone,
                app_version: input.app_version,
                capabilities: input.capabilities,
            }))
            .await?;
        response.deliverable = Some(deliverable);
        Ok(Response::new(response))
    }

    async fn inspect_device_binding(
        &self,
        request: Request<UserInspectDeviceBindingRequest>,
    ) -> Result<Response<InspectDevicePushBindingResponse>, Status> {
        let (user_id, device_id) = device_caller(&request, &request.get_ref().device_id, false)?;
        let provider = parse_provider(&request.get_ref().provider)?;
        let (mut response, deliverable) = self
            .inspect_binding(request.map(|input| InspectDevicePushBindingRequest {
                user_id,
                device_id,
                provider,
                binding_id: input.binding_id,
            }))
            .await?;
        response.deliverable = Some(deliverable);
        Ok(Response::new(response))
    }

    async fn revoke_device_binding(
        &self,
        request: Request<RevokeDevicePushBindingRequest>,
    ) -> Result<Response<RevokeDevicePushBindingResponse>, Status> {
        require_verified_actor(&request, SignedActorType::Guest)?;
        self.command_handler
            .revoke_device_binding(&request.into_inner().revocation_token)
            .await
            .map_err(binding_status)?;
        Ok(Response::new(RevokeDevicePushBindingResponse {
            success: true,
        }))
    }

    async fn report_receipts(
        &self,
        request: Request<UserReportPushReceiptsRequest>,
    ) -> Result<Response<ReportPushReceiptsResponse>, Status> {
        let (user_id, device_id) = device_caller(&request, &request.get_ref().device_id, true)?;
        PushService::report_push_receipts(
            self,
            request.map(|input| ReportPushReceiptsRequest {
                app_id: String::new(),
                user_id,
                device_id,
                app_version: input.app_version,
                receipts: input.receipts.into_iter().map(normalize_receipt).collect(),
            }),
        )
        .await
    }
}

fn device_caller<T>(
    request: &Request<T>,
    device_id: &str,
    require_bound_device: bool,
) -> Result<(String, String), Status> {
    let ctx = require_verified_actor(request, SignedActorType::User)?;
    let device = device_id.trim();
    if device.is_empty() || device.len() > 128 || device.chars().any(char::is_control) {
        return Err(Status::invalid_argument("invalid device id"));
    }
    let matches_device = ctx
        .device_id()
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map_or(!require_bound_device, |bound| bound == device);
    if !matches_device {
        return Err(Status::permission_denied(
            "the token is bound to a different device",
        ));
    }
    let user = ctx
        .user_id()
        .ok_or_else(|| Status::unauthenticated("user identity required"))?;
    Ok((user.to_owned(), device.to_owned()))
}

fn parse_provider(value: &str) -> Result<i32, Status> {
    let provider = match value.trim().to_ascii_lowercase().as_str() {
        "getui" => DevicePushProvider::Getui,
        "fcm" => DevicePushProvider::Fcm,
        "apns" => DevicePushProvider::Apns,
        "jpush" => DevicePushProvider::Jpush,
        _ => return Err(Status::invalid_argument("invalid push provider")),
    };
    Ok(provider as i32)
}

fn normalize_receipt(receipt: PushReceipt) -> PushReceipt {
    PushReceipt {
        conversation_id: receipt.conversation_id.trim().to_owned(),
        message_id: receipt.message_id.trim().to_owned(),
        collapse_id: receipt.collapse_id.trim().to_owned(),
        disposition: receipt.disposition.trim().to_owned(),
        provider: receipt.provider.trim().to_ascii_lowercase(),
        path: receipt.path.trim().to_ascii_lowercase(),
        ..receipt
    }
}
