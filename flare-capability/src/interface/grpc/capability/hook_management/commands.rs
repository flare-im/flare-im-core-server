//! Hook configuration writes commit the replay receipt, configuration version and audit together.
use flare_im_core_service_kit::audit_effects::durable::StaffAudit;
use flare_im_server_runtime::auth::management::permission::HOOKS_WRITE;
use flare_im_server_runtime::storage::command_idempotency::{CommandError, CommandKey};
use flare_im_server_runtime_gateway::errors::GatewayError;
use prost::Message;
use sha2::{Digest, Sha256};
use tonic::Code;

use super::*;
use crate::domain::aggregate::hook_integration::validate_hook_item;
use crate::domain::aggregate::{HookConfigItem, administrable_hook_type, validate_hook_name};
use crate::infrastructure::postgres_write::hook_config::{
    HookConfigRow, management_commands::HookWriteTransaction,
};
use crate::interface::grpc::hooks::{
    APPLICATION_HOOKS_UNAVAILABLE, hook_config_item_to_protobuf, protobuf_to_hook_config_item,
    selector_config, updated_transport,
};

impl HookManagementGrpcServer {
    pub(super) async fn write<I, O>(
        &self,
        request: Request<I>,
        operation: &'static str,
        apply: impl for<'tx> AsyncFnOnce(
            HookWriteTransaction<'tx>,
            &VerifiedStaff,
            I,
        ) -> Result<O, Status>
        + Send,
    ) -> Result<Response<O>, Status>
    where
        I: Message + Send,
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

        let repository = self
            .repository
            .as_deref()
            .ok_or_else(|| Status::unavailable("hook command store unavailable"))?;
        let outcome = repository
            .run_staff_command(
                CommandKey {
                    app_id: &staff.app_id,
                    actor_kind: "staff",
                    actor_id: &staff.actor_id,
                    operation,
                    request_key: &key,
                },
                fingerprint.finalize().into(),
                async |tx| Ok(apply(tx, &staff, input).await?.encode_to_vec()),
            )
            .staff_audit(&staff.ctx, "flare-capability")
            .await
            .map_err(|error| match error {
                CommandError::Conflict => GatewayError::rpc_status(
                    Code::AlreadyExists,
                    "IDEMPOTENCY_CONFLICT",
                    "idempotency key already used",
                ),
                CommandError::InvalidKey => Status::invalid_argument("invalid idempotency key"),
                CommandError::Command(status) => status,
                _ => Status::unavailable("hook command store unavailable"),
            })?;
        O::decode(outcome.as_slice())
            .map(Response::new)
            .map_err(|_| Status::internal("invalid hook command receipt"))
    }
}

pub(super) async fn create(
    mut tx: HookWriteTransaction<'_>,
    staff: &VerifiedStaff,
    input: CreateManagedHookRequest,
) -> Result<ManagedHookDetail, Status> {
    if staff.app_id != DEPLOYMENT_SCOPE_APP {
        return Err(Status::failed_precondition(APPLICATION_HOOKS_UNAVAILABLE));
    }
    validate_hook_name(&input.name).map_err(Status::invalid_argument)?;
    administrable_hook_type(&input.hook_type).map_err(Status::invalid_argument)?;
    let transport = input
        .transport
        .ok_or_else(|| Status::invalid_argument("transport is required"))?;
    let request = CreateHookConfigRequest {
        name: input.name,
        hook_type: input.hook_type,
        order: input.order,
        required: input.required.unwrap_or(false),
        transport: Some(transport_from_http(transport)),
        selector: input.selector.map(selector_from_http),
        ..Default::default()
    };
    let item = protobuf_to_hook_config_item(&request, None)
        .map_err(|_| Status::invalid_argument("invalid hook config"))?;
    check_config(&item)?;
    reject_reserved_name(&mut tx, &request.hook_type, &item.name).await?;
    let id = tx
        .save(&request.hook_type, &item, &staff.actor_id)
        .await
        .map_err(store_error)?;
    detail(id, "", &request.hook_type, &item)
}

pub(super) async fn update(
    mut tx: HookWriteTransaction<'_>,
    staff: &VerifiedStaff,
    input: UpdateManagedHookRequest,
) -> Result<ManagedHookDetail, Status> {
    let (row, mut item) = load(&mut tx, staff, &input.hook_id).await?;
    if !input.name.is_empty() {
        validate_hook_name(&input.name).map_err(Status::invalid_argument)?;
        item.name = input.name;
    }
    if let Some(order) = input.order {
        item.order = order;
    }
    if let Some(required) = input.required {
        item.require_success = required;
    }
    if let Some(transport) = input.transport {
        let transport = transport_from_http(transport);
        item.transport =
            updated_transport(&transport, &item.transport).map_err(Status::invalid_argument)?;
        item.timeout_ms = u64::try_from(transport.timeout_ms)
            .map_err(|_| Status::invalid_argument("invalid hook timeout"))?;
    }
    if let Some(selector) = input.selector {
        item.selector = selector_config(&selector_from_http(selector));
    }
    check_config(&item)?;
    if row.app_id.is_some() || item.name != row.name {
        reject_reserved_name(&mut tx, &row.hook_type, &item.name).await?;
    }
    tx.update(row.id, &item).await.map_err(store_error)?;
    detail(
        row.id,
        row.app_id.as_deref().unwrap_or_default(),
        &row.hook_type,
        &item,
    )
}

pub(super) async fn delete(
    mut tx: HookWriteTransaction<'_>,
    staff: &VerifiedStaff,
    input: ManagedHookId,
) -> Result<DeleteManagedHookResult, Status> {
    let (row, _) = load(&mut tx, staff, &input.hook_id).await?;
    let deleted = tx.delete(row.id).await.map_err(store_error)?;
    Ok(DeleteManagedHookResult {
        hook_id: input.hook_id,
        deleted: Some(deleted),
    })
}

pub(super) async fn set_status(
    mut tx: HookWriteTransaction<'_>,
    staff: &VerifiedStaff,
    input: SetManagedHookStatusRequest,
) -> Result<ManagedHookStatus, Status> {
    let enabled = input
        .enabled
        .ok_or_else(|| Status::invalid_argument("enabled is required"))?;
    let (row, _) = load(&mut tx, staff, &input.hook_id).await?;
    let updated = tx.set_enabled(row.id, enabled).await.map_err(store_error)?;
    Ok(ManagedHookStatus {
        hook_id: input.hook_id,
        enabled: Some(enabled),
        updated: Some(updated),
    })
}

async fn load(
    tx: &mut HookWriteTransaction<'_>,
    staff: &VerifiedStaff,
    hook_id: &str,
) -> Result<(HookConfigRow, HookConfigItem), Status> {
    if hook_id.parse::<i64>().is_err()
        && !hook_id
            .split_once(':')
            .is_some_and(|(kind, name)| !kind.is_empty() && !name.is_empty())
    {
        return Err(Status::invalid_argument("invalid hook id"));
    }
    let scope = (staff.app_id != DEPLOYMENT_SCOPE_APP).then_some(staff.app_id.as_str());
    let (row, item) = tx
        .load(scope, hook_id)
        .await
        .map_err(store_error)?
        .ok_or_else(|| Status::not_found("hook config not found"))?;
    HookAdministrator::from_staff(staff)
        .require_scope(row.app_id.as_deref().unwrap_or_default(), Access::Write)?;
    Ok((row, item))
}

fn check_config(item: &HookConfigItem) -> Result<(), Status> {
    validate_hook_item(item).map_err(|_| Status::invalid_argument("invalid hook config"))
}

async fn reject_reserved_name(
    tx: &mut HookWriteTransaction<'_>,
    hook_type: &str,
    name: &str,
) -> Result<(), Status> {
    if tx
        .deployment_name_exists(hook_type, name)
        .await
        .map_err(store_error)?
    {
        return Err(Status::already_exists(
            "hook name is reserved by a deployment hook",
        ));
    }
    Ok(())
}

fn detail(
    id: i64,
    app: &str,
    kind: &str,
    item: &HookConfigItem,
) -> Result<ManagedHookDetail, Status> {
    let config = hook_config_item_to_protobuf(&id.to_string(), app, kind, item)
        .map_err(|_| Status::internal("invalid stored hook config"))?;
    Ok(ManagedHookDetail {
        hook: Some(hook_http(config)),
    })
}

fn selector_from_http(input: HookScopeSelector) -> HookSelector {
    HookSelector {
        apps: input.apps,
        conversation_types: input.conversation_types,
        message_types: input.message_types,
    }
}

fn store_error(_: flare_im_server_runtime::error::FlareError) -> Status {
    Status::unavailable("hook configuration store unavailable")
}
