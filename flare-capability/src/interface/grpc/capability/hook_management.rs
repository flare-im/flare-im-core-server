//! Typed management operations on Hook configuration and execution evidence.
mod commands;
mod views;

use std::sync::Arc;

use flare_im_core_protocol_grpc::capability::hook_management_service_server::HookManagementService;
use flare_im_core_protocol_grpc::capability::*;
use flare_im_core_service_kit::audit_effects::target::AuditTarget;
use flare_im_core_service_kit::staff_context::{VerifiedStaff, management_staff};
use flare_im_server_runtime::auth::management::{
    DEPLOYMENT_SCOPE_APP,
    permission::{HOOKS_DEPLOYMENT_WRITE, HOOKS_READ},
};
use flare_im_server_runtime::gateway::errors::GatewayError;
use tonic::{Code, Request, Response, Status};

use crate::application::commands::hook_config::{
    DeleteHookConfig, HookConfigCommand, ProbeHookTarget, SetHookStatus,
};
use crate::application::handlers::command::hook_config::HookConfigCommandHandler;
use crate::application::handlers::query::hook_config::HookConfigQueryHandler;
use crate::application::queries::hook_config::{
    GetHookConfig, GetHookStatistics, ListHookConfigs, ListHookExecutions,
};
use crate::domain::aggregate::{HookConfigError, HookScopeGrant};
use views::*;

#[derive(Clone)]
pub struct HookManagementGrpcServer {
    commands: Option<Arc<HookConfigCommandHandler>>,
    queries: Option<Arc<HookConfigQueryHandler>>,
}

impl HookManagementGrpcServer {
    /// Without a database both are absent and every call is unavailable.
    pub fn new(
        commands: Option<Arc<HookConfigCommandHandler>>,
        queries: Option<Arc<HookConfigQueryHandler>>,
    ) -> Self {
        Self { commands, queries }
    }

    fn queries(&self) -> Result<&HookConfigQueryHandler, Status> {
        self.queries
            .as_deref()
            .ok_or_else(|| Status::unavailable("hook governance unavailable"))
    }

    fn commands(&self) -> Result<&HookConfigCommandHandler, Status> {
        self.commands
            .as_deref()
            .ok_or_else(|| Status::unavailable("hook command store unavailable"))
    }
}

/// The scope the verified Staff context grants: its signed app, whether it is platform staff, and
/// the signed permission code.
fn grant(staff: &VerifiedStaff) -> HookScopeGrant {
    HookScopeGrant {
        app_id: staff.app_id.clone(),
        platform: staff.app_id == DEPLOYMENT_SCOPE_APP && staff.is_deployment_staff(),
        permission: staff.permission.clone(),
    }
}

fn hook_status(error: HookConfigError) -> Status {
    match error {
        HookConfigError::InvalidArgument(reason) => Status::invalid_argument(reason),
        HookConfigError::NotFound(reason) => Status::not_found(reason),
        HookConfigError::AlreadyExists(reason) => Status::already_exists(reason),
        HookConfigError::FailedPrecondition(reason) => Status::failed_precondition(reason),
        HookConfigError::PermissionDenied(reason) => Status::permission_denied(reason),
        HookConfigError::Unavailable(reason) => Status::unavailable(reason),
        HookConfigError::Internal(reason) => Status::internal(reason),
        HookConfigError::IdempotencyConflict => GatewayError::rpc_status(
            Code::AlreadyExists,
            "IDEMPOTENCY_CONFLICT",
            "idempotency key already used",
        ),
    }
}

#[tonic::async_trait]
impl HookManagementService for HookManagementGrpcServer {
    async fn list_hooks(
        &self,
        request: Request<ListManagedHooksRequest>,
    ) -> Result<Response<ManagedHooksPage>, Status> {
        let staff = management_staff(&request, HOOKS_READ)?;
        let query = request.into_inner();
        let limit = hook_page_limit(query.limit)?;
        let page = self
            .queries()?
            .list(ListHookConfigs {
                grant: grant(&staff),
                hook_type: query.hook_type.filter(|kind| !kind.is_empty()),
                enabled_only: query.enabled_only.unwrap_or(false),
                limit,
            })
            .await
            .map_err(hook_status)?;
        Ok(Response::new(hooks_page_http(page, limit)))
    }

    async fn get_hook(
        &self,
        request: Request<ManagedHookId>,
    ) -> Result<Response<ManagedHookDetail>, Status> {
        let staff = management_staff(&request, HOOKS_READ)?;
        let stored = self
            .queries()?
            .get(GetHookConfig {
                grant: grant(&staff),
                hook_id: request.into_inner().hook_id,
            })
            .await
            .map_err(hook_status)?;
        Ok(Response::new(ManagedHookDetail {
            hook: Some(hook_http(stored)),
        }))
    }

    async fn create_hook(
        &self,
        request: Request<CreateManagedHookRequest>,
    ) -> Result<Response<ManagedHookDetail>, Status> {
        self.write(request, commands::create).await
    }

    async fn update_hook(
        &self,
        request: Request<UpdateManagedHookRequest>,
    ) -> Result<Response<ManagedHookDetail>, Status> {
        self.write(request, commands::update).await
    }

    async fn delete_hook(
        &self,
        request: Request<ManagedHookId>,
    ) -> Result<Response<DeleteManagedHookResult>, Status> {
        self.write(request, |input: ManagedHookId| {
            Ok(HookConfigCommand::Delete(DeleteHookConfig {
                hook_id: input.hook_id,
            }))
        })
        .await
    }

    async fn set_hook_status(
        &self,
        request: Request<SetManagedHookStatusRequest>,
    ) -> Result<Response<ManagedHookStatus>, Status> {
        self.write(request, |input: SetManagedHookStatusRequest| {
            let enabled = input
                .enabled
                .ok_or_else(|| Status::invalid_argument("enabled is required"))?;
            Ok(HookConfigCommand::SetStatus(SetHookStatus {
                hook_id: input.hook_id,
                enabled,
            }))
        })
        .await
    }

    async fn get_hook_statistics(
        &self,
        request: Request<GetManagedHookStatisticsRequest>,
    ) -> Result<Response<ManagedHookStatistics>, Status> {
        let staff = management_staff(&request, HOOKS_READ)?;
        let query = request.into_inner();
        check_time_range(query.start_time, query.end_time)?;
        let statistics = self
            .queries()?
            .statistics(GetHookStatistics {
                grant: grant(&staff),
                hook_id: query.hook_id.clone(),
                start_ms: query.start_time,
                end_ms: query.end_time,
            })
            .await
            .map_err(hook_status)?;
        Ok(Response::new(statistics_http(query.hook_id, statistics)))
    }

    async fn list_hook_executions(
        &self,
        request: Request<ListManagedHookExecutionsRequest>,
    ) -> Result<Response<ManagedHookExecutionsPage>, Status> {
        let staff = management_staff(&request, HOOKS_READ)?;
        let query = request.into_inner();
        let limit = hook_page_limit(query.limit)?;
        check_time_range(query.start_time, query.end_time)?;
        let (executions, has_more) = self
            .queries()?
            .executions(ListHookExecutions {
                grant: grant(&staff),
                hook_id: query.hook_id.clone(),
                start_ms: query.start_time,
                end_ms: query.end_time,
                message_id: query.message_id,
                success_only: query.success_only.unwrap_or(false),
                limit,
            })
            .await
            .map_err(hook_status)?;
        Ok(Response::new(executions_page_http(
            query.hook_id,
            executions,
            has_more,
            limit,
        )))
    }

    async fn list_hook_points(
        &self,
        request: Request<ManagedHooksRequest>,
    ) -> Result<Response<ManagedHookPoints>, Status> {
        let staff = management_staff(&request, HOOKS_READ)?;
        require_deployment(&staff)?;
        Ok(Response::new(points_http(self.queries()?.points())))
    }

    async fn list_hook_profiles(
        &self,
        request: Request<ManagedHooksRequest>,
    ) -> Result<Response<ManagedHookProfiles>, Status> {
        let staff = management_staff(&request, HOOKS_READ)?;
        require_deployment(&staff)?;
        let profiles = self.queries()?.profiles().await.map_err(hook_status)?;
        Ok(Response::new(profiles_http(profiles)))
    }

    async fn probe_hook(
        &self,
        request: Request<ProbeManagedHookRequest>,
    ) -> Result<Response<ManagedHookProbeResult>, Status> {
        let staff = management_staff(&request, HOOKS_DEPLOYMENT_WRITE)?;
        require_deployment(&staff)?;
        let reason = staff
            .reason
            .as_deref()
            .ok_or_else(|| Status::permission_denied("audit reason required"))?;
        let input = request.into_inner();
        require_probe_target(&input)?;
        let target = if input.hook_id.is_empty() {
            "unsaved hook target"
        } else {
            &input.hook_id
        };
        tracing::info!(
            target: "admin_audit", access = "write", route = "hooks.test",
            actor_id = %staff.actor_id, app_id = %staff.app_id, request_id = %staff.request_id,
            target = %AuditTarget::id(target).as_str(), audit_reason = %reason,
            "hook probe accepted"
        );
        let report = self
            .commands()?
            .probe(ProbeHookTarget {
                grant: grant(&staff),
                hook_id: input.hook_id,
                hook_type: input.hook_type,
                transport: input.transport.map(transport_request),
                request_id: staff.request_id.clone(),
            })
            .await
            .map_err(hook_status)?;
        Ok(Response::new(test_http(report)))
    }
}

fn require_deployment(staff: &VerifiedStaff) -> Result<(), Status> {
    if staff.app_id == DEPLOYMENT_SCOPE_APP && staff.is_deployment_staff() {
        Ok(())
    } else {
        Err(Status::permission_denied("deployment scope required"))
    }
}
