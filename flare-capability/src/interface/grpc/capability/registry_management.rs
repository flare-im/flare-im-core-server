//! Staff registry operations use descriptor-bound grants and source-owned transactions.
mod views;

use flare_grpc_proto::capability::{
    plugin_registry_admin_service_server::PluginRegistryAdminService, *,
};
use flare_grpc_proto::flare::gateway::v1::JsonValue;
use flare_im_core_service_kit::{
    audit_effects::durable::StaffAudit,
    staff_context::{VerifiedStaff, management_staff},
};
use flare_im_server_runtime::auth::management::{
    DEPLOYMENT_SCOPE_APP,
    permission::{PLUGINS_DEPLOYMENT_WRITE, PLUGINS_READ, PLUGINS_WRITE},
};
use prost::Message;
use sha2::{Digest, Sha256};
use tonic::{Request, Response, Status};

use super::plugin_registry::{PluginRegistryApi, into_status};
use super::service::CapabilityGrpcServer;
use crate::domain::aggregate::JsonDocument;
use crate::domain::aggregate::plugin::{
    DeploymentFilter, DeploymentRegistration, DesiredAppState, DevRegistration, VersionFilter,
    VersionKey, VersionStateChange,
};
use crate::domain::write_repo::plugin_registry::{
    RegistryStaffEvidence, RegistryStaffOutcome, RegistryStaffWrite,
};
use views::*;

impl CapabilityGrpcServer {
    fn management_registry(&self) -> Result<&PluginRegistryApi, Status> {
        self.plugin_registry
            .as_deref()
            .ok_or_else(|| Status::unavailable("plugin registry needs a database"))
    }
}

fn deployment_staff<T>(request: &Request<T>, permission: &str) -> Result<VerifiedStaff, Status> {
    let staff = management_staff(request, permission)?;
    if staff.app_id != DEPLOYMENT_SCOPE_APP || !staff.is_deployment_staff() {
        return Err(Status::permission_denied("deployment scope required"));
    }
    Ok(staff)
}

fn application_staff<T>(request: &Request<T>, permission: &str) -> Result<VerifiedStaff, Status> {
    let staff = management_staff(request, permission)?;
    if staff.app_id == DEPLOYMENT_SCOPE_APP {
        return Err(Status::permission_denied("application scope required"));
    }
    Ok(staff)
}

fn evidence<T: Message>(
    request: &Request<T>,
    staff: &VerifiedStaff,
) -> Result<RegistryStaffEvidence, Status> {
    let reason = staff
        .reason
        .as_ref()
        .filter(|reason| !reason.trim().is_empty())
        .ok_or_else(|| Status::permission_denied("audit reason required"))?;
    let key = request
        .metadata()
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| Status::invalid_argument("idempotency key required"))?;
    let mut fingerprint = Sha256::new();
    fingerprint.update((reason.len() as u64).to_be_bytes());
    fingerprint.update(reason);
    fingerprint.update(request.get_ref().encode_to_vec());
    Ok(RegistryStaffEvidence {
        scope: staff.app_id.clone(),
        actor: staff.actor_id.clone(),
        request_id: staff.request_id.clone(),
        reason: reason.clone(),
        key: key.to_owned(),
        fingerprint: fingerprint.finalize().into(),
    })
}

async fn execute(
    registry: &PluginRegistryApi,
    staff: VerifiedStaff,
    command: RegistryStaffWrite,
    evidence: RegistryStaffEvidence,
) -> Result<RegistryStaffOutcome, Status> {
    registry
        .commands
        .staff_write(command, evidence)
        .staff_audit(&staff.ctx, "flare-capability")
        .await
        .map_err(into_status)
}

fn configuration(json: JsonValue) -> Result<JsonDocument, Status> {
    let mut value: serde_json::Value = serde_json::from_slice(&json.utf8)
        .map_err(|_| Status::invalid_argument("configuration must be a JSON object"))?;
    if !value.is_object() {
        return Err(Status::invalid_argument(
            "configuration must be a JSON object",
        ));
    }
    value.sort_all_objects();
    Ok(value.into())
}

fn canonical_configuration(json: &mut Option<JsonValue>) -> Result<(), Status> {
    if let Some(json) = json {
        let value = configuration(json.clone())?;
        json.utf8 = value.as_str().as_bytes().to_vec();
    }
    Ok(())
}

fn require_development(registry: &PluginRegistryApi) -> Result<(), Status> {
    if registry.development {
        Ok(())
    } else {
        Err(Status::permission_denied(
            "plugin development mode is not enabled",
        ))
    }
}

fn invalid_receipt() -> Status {
    Status::internal("invalid registry command receipt")
}

#[tonic::async_trait]
impl PluginRegistryAdminService for CapabilityGrpcServer {
    async fn list_versions(
        &self,
        request: Request<ListRegistryVersionsRequest>,
    ) -> Result<Response<RegistryVersions>, Status> {
        deployment_staff(&request, PLUGINS_READ)?;
        let input = request.into_inner();
        let rows = self
            .management_registry()?
            .queries
            .versions(VersionFilter {
                plugin_id: input.plugin_id,
                query: input.query,
                updated_since: None,
                limit: i64::from(input.limit.unwrap_or(200)),
                offset: i64::from(input.offset.unwrap_or_default()),
            })
            .await
            .map_err(into_status)?;
        Ok(Response::new(RegistryVersions {
            items: rows.into_iter().map(version_view).collect(),
        }))
    }

    async fn get_version(
        &self,
        request: Request<RegistryVersionId>,
    ) -> Result<Response<PluginPackageVersion>, Status> {
        deployment_staff(&request, PLUGINS_READ)?;
        let input = request.into_inner();
        let version = self
            .management_registry()?
            .queries
            .version(&VersionKey::Release {
                plugin_id: input.plugin_id,
                plugin_version: input.version,
            })
            .await
            .map_err(into_status)?;
        Ok(Response::new(super::plugin_package_admin::version(version)))
    }

    async fn set_version_state(
        &self,
        request: Request<SetRegistryVersionStateRequest>,
    ) -> Result<Response<RegistryVersionView>, Status> {
        let staff = deployment_staff(&request, PLUGINS_DEPLOYMENT_WRITE)?;
        let evidence = evidence(&request, &staff)?;
        let input = request.into_inner();
        let command = RegistryStaffWrite::VersionState {
            plugin_id: input.plugin_id,
            version: input.version,
            change: VersionStateChange {
                published: input.published,
                revoked: input.revoked,
                suspended: input.suspended,
            },
        };
        match execute(self.management_registry()?, staff, command, evidence).await? {
            RegistryStaffOutcome::Version(version) => Ok(Response::new(version_view(version))),
            _ => Err(invalid_receipt()),
        }
    }

    async fn list_deployments(
        &self,
        request: Request<ListRegistryDeploymentsRequest>,
    ) -> Result<Response<RegistryDeployments>, Status> {
        deployment_staff(&request, PLUGINS_READ)?;
        let input = request.into_inner();
        let rows = self
            .management_registry()?
            .queries
            .deployments(&DeploymentFilter {
                plugin_id: input.plugin_id,
                plugin_version: input.plugin_version,
                limit: input.limit.map(i64::from),
                ..Default::default()
            })
            .await
            .map_err(into_status)?;
        Ok(Response::new(RegistryDeployments {
            items: rows.into_iter().map(deployment_view).collect(),
        }))
    }

    async fn register_deployment(
        &self,
        request: Request<RegisterRegistryDeploymentRequest>,
    ) -> Result<Response<RegistryDeployment>, Status> {
        let staff = deployment_staff(&request, PLUGINS_DEPLOYMENT_WRITE)?;
        let evidence = evidence(&request, &staff)?;
        let input = request.into_inner();
        let command = RegistryStaffWrite::RegisterDeployment(DeploymentRegistration {
            deployment_id: input.deployment_id,
            plugin_id: input.plugin_id,
            plugin_version: input.plugin_version,
            grpc_authority: input.grpc_authority,
        });
        match execute(self.management_registry()?, staff, command, evidence).await? {
            RegistryStaffOutcome::Deployment(row) => Ok(Response::new(deployment_view(row))),
            _ => Err(invalid_receipt()),
        }
    }

    async fn get_app_status(
        &self,
        request: Request<RegistryAppStatusRequest>,
    ) -> Result<Response<RegistryAppStates>, Status> {
        let staff = application_staff(&request, PLUGINS_READ)?;
        let rows = self
            .management_registry()?
            .queries
            .states(&[staff.app_id], None)
            .await
            .map_err(into_status)?;
        Ok(Response::new(RegistryAppStates {
            items: rows.into_iter().map(state_view).collect(),
        }))
    }

    async fn get_config(
        &self,
        request: Request<RegistryBindingId>,
    ) -> Result<Response<RegistryAppState>, Status> {
        let staff = application_staff(&request, PLUGINS_READ)?;
        let row = self
            .management_registry()?
            .queries
            .state(&staff.app_id, &request.into_inner().binding_id)
            .await
            .map_err(into_status)?;
        Ok(Response::new(state_view(row)))
    }

    async fn put_config(
        &self,
        mut request: Request<PutRegistryConfigRequest>,
    ) -> Result<Response<RegistryAppState>, Status> {
        let staff = application_staff(&request, PLUGINS_WRITE)?;
        canonical_configuration(&mut request.get_mut().configuration)?;
        let evidence = evidence(&request, &staff)?;
        let input = request.into_inner();
        let revision = input
            .revision
            .parse::<i64>()
            .ok()
            .filter(|value| *value > 0 && value.to_string() == input.revision)
            .ok_or_else(|| {
                Status::invalid_argument("revision must be a positive decimal integer")
            })?;
        let command = RegistryStaffWrite::PutConfig(DesiredAppState {
            app_id: staff.app_id.clone(),
            binding_id: input.binding_id,
            plugin_id: input.plugin_id,
            plugin_version: input.plugin_version,
            manifest_digest: input.manifest_digest,
            revision,
            enabled: input
                .enabled
                .ok_or_else(|| Status::invalid_argument("enabled required"))?,
            configured: input
                .configured
                .ok_or_else(|| Status::invalid_argument("configured required"))?,
            configuration: configuration(
                input
                    .configuration
                    .ok_or_else(|| Status::invalid_argument("configuration required"))?,
            )?,
            secrets_from: None,
        });
        match execute(self.management_registry()?, staff, command, evidence).await? {
            RegistryStaffOutcome::State(row) => Ok(Response::new(state_view(*row))),
            _ => Err(invalid_receipt()),
        }
    }

    async fn register_development(
        &self,
        mut request: Request<RegisterDevelopmentPluginRequest>,
    ) -> Result<Response<DevelopmentPluginRegistration>, Status> {
        let staff = application_staff(&request, PLUGINS_WRITE)?;
        staff.require_app(&request.get_ref().app_id)?;
        let registry = self.management_registry()?;
        require_development(registry)?;
        canonical_configuration(&mut request.get_mut().configuration)?;
        let evidence = evidence(&request, &staff)?;
        let input = request.into_inner();
        let release = DevRegistration {
            app_id: input.app_id,
            manifest_json: input.manifest_json,
            deployment_id: input.deployment_id,
            grpc_authority: input.grpc_authority,
            configuration: input
                .configuration
                .map(configuration)
                .transpose()?
                .unwrap_or_else(JsonDocument::empty_object),
        }
        .release()
        .map_err(into_status)?;
        let command = RegistryStaffWrite::RegisterDevelopment(Box::new(release));
        match execute(registry, staff, command, evidence).await? {
            RegistryStaffOutcome::Development(row) => Ok(Response::new(development_view(row))),
            _ => Err(invalid_receipt()),
        }
    }

    async fn flag_development_app(
        &self,
        request: Request<FlagDevelopmentAppRequest>,
    ) -> Result<Response<RegistryCommandCompleted>, Status> {
        let staff = deployment_staff(&request, PLUGINS_DEPLOYMENT_WRITE)?;
        let registry = self.management_registry()?;
        require_development(registry)?;
        let evidence = evidence(&request, &staff)?;
        let input = request.into_inner();
        let command = RegistryStaffWrite::FlagDevelopment {
            app_id: input.app_id,
            enabled: input
                .development
                .ok_or_else(|| Status::invalid_argument("development required"))?,
        };
        match execute(registry, staff, command, evidence).await? {
            RegistryStaffOutcome::Completed => Ok(Response::new(RegistryCommandCompleted {})),
            _ => Err(invalid_receipt()),
        }
    }
}
