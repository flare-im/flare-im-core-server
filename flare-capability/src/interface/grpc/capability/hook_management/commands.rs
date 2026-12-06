//! Hook configuration writes: verified Staff, audit reason and idempotency key, then one command.
//! The replay receipt, configuration version and audit commit together.
use flare_im_core_service_kit::audit_effects::durable::StaffAudit;
use flare_im_server_runtime::auth::management::permission::HOOKS_WRITE;
use prost::Message;
use sha2::{Digest, Sha256};

use super::*;
use crate::application::commands::hook_config::{
    CreateHookConfig, HookStaffCommand, UpdateHookConfig,
};

impl HookManagementGrpcServer {
    pub(super) async fn write<I, O>(
        &self,
        request: Request<I>,
        command: impl FnOnce(I) -> Result<HookConfigCommand, Status>,
    ) -> Result<Response<O>, Status>
    where
        I: Message,
        O: Message + Default,
    {
        let ctx = flare_im_server_runtime::require_ctx_from_request(&request)
            .map_err(|_| Status::unauthenticated("verified context required"))?;
        let deployment = ctx.app_id().is_none_or(str::is_empty);
        let permission = if deployment {
            HOOKS_DEPLOYMENT_WRITE
        } else {
            HOOKS_WRITE
        };
        let staff = management_staff(&request, permission)?;
        if deployment {
            require_deployment(&staff)?;
        }
        let reason = staff
            .reason
            .as_deref()
            .filter(|reason| !reason.trim().is_empty())
            .ok_or_else(|| Status::permission_denied("audit reason required"))?;
        let key = request
            .metadata()
            .get("idempotency-key")
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| Status::invalid_argument("idempotency key required"))?
            .to_owned();
        let input = request.into_inner();
        let mut fingerprint = Sha256::new();
        fingerprint.update((reason.len() as u64).to_be_bytes());
        fingerprint.update(reason);
        // HookTransportInput maps are ordered in the generated Rust message.
        fingerprint.update(input.encode_to_vec());
        let command = command(input)?;
        let receipt = self
            .commands()?
            .execute(
                HookStaffCommand {
                    grant: grant(&staff),
                    actor_id: staff.actor_id.clone(),
                    request_key: key,
                    fingerprint: fingerprint.finalize().into(),
                },
                command,
                encode_receipt,
            )
            .staff_audit(&staff.ctx, "flare-capability")
            .await
            .map_err(hook_status)?;
        O::decode(receipt.as_slice())
            .map(Response::new)
            .map_err(|_| Status::internal("invalid hook command receipt"))
    }
}

pub(super) fn create(input: CreateManagedHookRequest) -> Result<HookConfigCommand, Status> {
    Ok(HookConfigCommand::Create(CreateHookConfig {
        name: input.name,
        hook_type: input.hook_type,
        order: input.order,
        required: input.required.unwrap_or(false),
        transport: input.transport.map(transport_request),
        selector: input.selector.map(selector_config),
    }))
}

pub(super) fn update(input: UpdateManagedHookRequest) -> Result<HookConfigCommand, Status> {
    Ok(HookConfigCommand::Update(UpdateHookConfig {
        hook_id: input.hook_id,
        name: (!input.name.is_empty()).then_some(input.name),
        order: input.order,
        required: input.required,
        transport: input.transport.map(transport_request),
        selector: input.selector.map(selector_config),
    }))
}
