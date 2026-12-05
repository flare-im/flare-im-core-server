//! Typed management operations on the local Hook service.
mod commands;
mod views;

use std::sync::Arc;

use flare_grpc_proto::capability::hook_management_service_server::HookManagementService;
use flare_grpc_proto::capability::*;
use flare_im_core_service_kit::audit_effects::target::AuditTarget;
use flare_im_core_service_kit::staff_context::{VerifiedStaff, management_staff};
use flare_im_server_runtime::auth::management::{
    DEPLOYMENT_SCOPE_APP,
    permission::{HOOKS_DEPLOYMENT_WRITE, HOOKS_READ},
};
use tonic::{Request, Response, Status};

use super::administer::{
    Access, HookAdministrator, require_evidence_scope, require_hook_scope, trusted_request,
};
use crate::infrastructure::postgres_write::hook_config::PostgresHookConfigRepository;
use crate::interface::grpc::hooks::HookServiceServer;
use views::*;

#[derive(Clone)]
pub struct HookManagementGrpcServer {
    inner: Option<Arc<HookServiceServer>>,
    repository: Option<Arc<PostgresHookConfigRepository>>,
}

impl HookManagementGrpcServer {
    pub fn new(
        inner: Option<Arc<HookServiceServer>>,
        repository: Option<Arc<PostgresHookConfigRepository>>,
    ) -> Self {
        Self { inner, repository }
    }

    fn governance(&self) -> Result<&HookServiceServer, Status> {
        self.inner
            .as_deref()
            .ok_or_else(|| Status::unavailable("hook governance unavailable"))
    }
}

#[tonic::async_trait]
impl HookManagementService for HookManagementGrpcServer {
    async fn list_hooks(
        &self,
        request: Request<ListManagedHooksRequest>,
    ) -> Result<Response<ManagedHooksPage>, Status> {
        let staff = management_staff(&request, HOOKS_READ)?;
        let app = if staff.app_id == DEPLOYMENT_SCOPE_APP {
            ""
        } else {
            &staff.app_id
        };
        let (input, limit) = build_list_request(app, request.get_ref())?;
        let actor = HookAdministrator::from_staff(&staff);
        actor.require_scope(app, Access::Read)?;
        let result = self
            .governance()?
            .grpc_list_hook_configs(trusted_request(input, &actor, &staff.request_id))
            .await?
            .into_inner();
        Ok(Response::new(hooks_page_http(result, limit)))
    }

    async fn get_hook(
        &self,
        request: Request<ManagedHookId>,
    ) -> Result<Response<ManagedHookDetail>, Status> {
        let staff = management_staff(&request, HOOKS_READ)?;
        let actor = HookAdministrator::from_staff(&staff);
        let input = GetHookConfigRequest {
            hook_id: request.into_inner().hook_id,
        };
        let result = self
            .governance()?
            .grpc_get_hook_config(trusted_request(input, &actor, &staff.request_id))
            .await?
            .into_inner();
        let config = result
            .config
            .ok_or_else(|| Status::not_found("hook not found"))?;
        actor.require_scope(&config.app_id, Access::Read)?;
        let hook = hook_http(config);
        Ok(Response::new(ManagedHookDetail { hook: Some(hook) }))
    }

    async fn create_hook(
        &self,
        request: Request<CreateManagedHookRequest>,
    ) -> Result<Response<ManagedHookDetail>, Status> {
        self.write(request, "hooks.create", commands::create).await
    }

    async fn update_hook(
        &self,
        request: Request<UpdateManagedHookRequest>,
    ) -> Result<Response<ManagedHookDetail>, Status> {
        self.write(request, "hooks.update", commands::update).await
    }

    async fn delete_hook(
        &self,
        request: Request<ManagedHookId>,
    ) -> Result<Response<DeleteManagedHookResult>, Status> {
        self.write(request, "hooks.delete", commands::delete).await
    }

    async fn set_hook_status(
        &self,
        request: Request<SetManagedHookStatusRequest>,
    ) -> Result<Response<ManagedHookStatus>, Status> {
        self.write(request, "hooks.set_status", commands::set_status)
            .await
    }

    async fn get_hook_statistics(
        &self,
        request: Request<GetManagedHookStatisticsRequest>,
    ) -> Result<Response<ManagedHookStatistics>, Status> {
        let staff = management_staff(&request, HOOKS_READ)?;
        let query = request.into_inner();
        let input = build_statistics_request(&query.hook_id, &query)?;
        let actor = HookAdministrator::from_staff(&staff);
        let governance = self.governance()?;
        require_evidence_scope(governance, &query.hook_id, &actor, &staff.request_id).await?;
        let result = governance
            .grpc_get_hook_statistics(trusted_request(input, &actor, &staff.request_id))
            .await?
            .into_inner();
        Ok(Response::new(statistics_http(
            query.hook_id,
            result.statistics,
        )))
    }

    async fn list_hook_executions(
        &self,
        request: Request<ListManagedHookExecutionsRequest>,
    ) -> Result<Response<ManagedHookExecutionsPage>, Status> {
        let staff = management_staff(&request, HOOKS_READ)?;
        let query = request.into_inner();
        let (input, limit) = build_executions_request(&query.hook_id, &query)?;
        let actor = HookAdministrator::from_staff(&staff);
        let governance = self.governance()?;
        require_evidence_scope(governance, &query.hook_id, &actor, &staff.request_id).await?;
        let result = governance
            .grpc_query_hook_executions(trusted_request(input, &actor, &staff.request_id))
            .await?
            .into_inner();
        Ok(Response::new(executions_page_http(
            query.hook_id,
            result,
            limit,
        )))
    }

    async fn list_hook_points(
        &self,
        request: Request<ManagedHooksRequest>,
    ) -> Result<Response<ManagedHookPoints>, Status> {
        let staff = management_staff(&request, HOOKS_READ)?;
        require_deployment(&staff)?;
        let result = self.governance()?.hook_points();
        Ok(Response::new(points_http(result)))
    }

    async fn list_hook_profiles(
        &self,
        request: Request<ManagedHooksRequest>,
    ) -> Result<Response<ManagedHookProfiles>, Status> {
        let staff = management_staff(&request, HOOKS_READ)?;
        require_deployment(&staff)?;
        let result = self.governance()?.hook_profiles().await?;
        Ok(Response::new(profiles_http(result)))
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
        let input = build_test_request(request.into_inner())?;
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
        let governance = self.governance()?;
        if !input.hook_id.is_empty() {
            let actor = HookAdministrator::from_staff(&staff);
            require_hook_scope(
                governance,
                &input.hook_id,
                &actor,
                &staff.request_id,
                Access::Write,
            )
            .await?;
        }
        let result = governance
            .test_hook_config(input, &staff.request_id)
            .await?;
        Ok(Response::new(test_http(result)))
    }
}

fn require_deployment(staff: &VerifiedStaff) -> Result<(), Status> {
    if staff.app_id == DEPLOYMENT_SCOPE_APP && staff.is_deployment_staff() {
        Ok(())
    } else {
        Err(Status::permission_denied("deployment scope required"))
    }
}
