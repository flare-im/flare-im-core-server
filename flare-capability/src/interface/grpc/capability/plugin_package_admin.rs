use flare_im_core_protocol_grpc::capability::{
    PluginPackageAsset, PluginPackageReference, PluginPackageUpload, PluginPackageVersion,
    RegisterPluginPackageRequest, plugin_package_admin_service_server::PluginPackageAdminService,
};
use flare_im_core_service_kit::control_auth::{CORE_PROJECTION_AUDIENCE, require_control_ticket};
use flare_im_server_runtime::gateway::errors::GatewayError;
use flare_im_server_runtime::{
    grpc::middleware::signed_context::verify_signed_context_metadata, require_staff_permission,
};
use tonic::{Code, Request, Response, Status};

use super::CapabilityGrpcServer;
use crate::{
    application::commands::PluginRegistryCommands,
    domain::{
        aggregate::plugin::{PluginRegistryError, PluginVersionDetail},
        ports::plugin_package::{
            PackageError, PackageReference, RegistrationEvidence, UPLOAD_TTL_SECONDS,
        },
    },
};

const PREPARE: &str = "/flare.capability.v1.PluginPackageAdminService/PrepareUpload";
const VERIFY: &str = "/flare.capability.v1.PluginPackageAdminService/VerifyPackage";
const REGISTER: &str = "/flare.capability.v1.PluginPackageAdminService/RegisterPackage";
const PERMISSION: &str = "core:plugins:deployment:write";
const DISABLED: &str = "CORE_PLUGIN_PACKAGE_REGISTRATION_UNAVAILABLE";
const STAGING_UNAVAILABLE: &str = "CORE_PLUGIN_PACKAGE_STAGING_UNAVAILABLE";

struct Caller {
    kind: &'static str,
    actor_id: String,
    request_id: String,
    signed_reason: Option<String>,
}

impl CapabilityGrpcServer {
    fn package_caller<T>(&self, request: &Request<T>, operation: &str) -> Result<Caller, Status> {
        if request.metadata().contains_key("authorization") {
            if request.metadata().contains_key("x-flare-ctx") {
                return Err(Status::unauthenticated("one credential is required"));
            }
            let actor = require_control_ticket(
                request,
                self.control_verifier.as_ref(),
                CORE_PROJECTION_AUDIENCE,
                operation,
            )?;
            if actor.app_id != "*" {
                return Err(Status::permission_denied("deployment workload required"));
            }
            return Ok(Caller {
                kind: "service",
                actor_id: actor.subject,
                request_id: uuid::Uuid::new_v4().to_string(),
                signed_reason: None,
            });
        }
        if operation == VERIFY {
            return Err(Status::unauthenticated("deployment workload required"));
        }
        let verifier = self
            .staff_verifier
            .as_ref()
            .ok_or_else(|| Status::unauthenticated("staff verifier is not configured"))?;
        let verifier = verifier
            .clone()
            .require_staff_kid([flare_im_server_runtime::auth::kid::ADMIN_GATEWAY]);
        let ctx = verify_signed_context_metadata(request.metadata(), &verifier)?;
        let claims = require_staff_permission(&ctx, PERMISSION)?;
        if !claims.app_id.is_empty() || claims.tenant_id.is_some() {
            return Err(Status::permission_denied("deployment staff required"));
        }
        Ok(Caller {
            kind: "staff",
            actor_id: claims.actor_id.clone(),
            request_id: claims.request_id.clone(),
            signed_reason: claims.reason.clone(),
        })
    }

    fn package_commands(&self) -> Result<&PluginRegistryCommands, Status> {
        self.plugin_registry
            .as_ref()
            .map(|registry| &registry.commands)
            .ok_or_else(|| package_status(PackageError::Disabled))
    }
}

fn register_evidence(
    request: &Request<RegisterPluginPackageRequest>,
    caller: Caller,
) -> Result<RegistrationEvidence, Status> {
    let reason = if caller.kind == "staff" {
        if request.get_ref().audit_reason.is_some() || request.get_ref().audit_operator.is_some() {
            return Err(Status::invalid_argument(
                "staff audit reason must come from the signed context",
            ));
        }
        caller.signed_reason
    } else {
        request.get_ref().audit_reason.clone()
    }
    .filter(|reason| {
        !reason.is_empty()
            && reason.trim() == reason
            && reason.len() <= 512
            && !reason.chars().any(char::is_control)
    })
    .ok_or_else(|| Status::invalid_argument("audit reason required"))?;

    let mut keys = request.metadata().get_all("idempotency-key").iter();
    let key = keys
        .next()
        .and_then(|value| value.to_str().ok())
        .filter(|key| {
            !key.is_empty() && key.len() <= 128 && key.bytes().all(|byte| byte.is_ascii_graphic())
        })
        .ok_or_else(|| Status::invalid_argument("valid idempotency key required"))?;
    if keys.next().is_some() {
        return Err(Status::invalid_argument("one idempotency key required"));
    }
    let operator = request.get_ref().audit_operator.clone();
    if operator.as_deref().is_some_and(|id| {
        id.is_empty() || id.len() > 128 || id.trim() != id || id.chars().any(char::is_control)
    }) {
        return Err(Status::invalid_argument("invalid audit operator"));
    }
    Ok(RegistrationEvidence {
        operator,
        actor_kind: caller.kind,
        actor_id: caller.actor_id,
        request_id: caller.request_id,
        reason,
        idempotency_key: key.to_owned(),
    })
}

fn reference(wire: PluginPackageReference) -> Result<PackageReference, Status> {
    PackageReference::new(wire.sha256, wire.size_bytes).map_err(package_status)
}

fn package_status(error: PackageError) -> Status {
    let (code, reason, message) = match error {
        PackageError::Disabled => {
            return GatewayError::rpc_configuration_unavailable(
                DISABLED,
                "package registration is disabled",
            );
        }
        PackageError::Unavailable => (
            Code::Unavailable,
            STAGING_UNAVAILABLE,
            "package staging is unavailable",
        ),
        PackageError::Missing => (
            Code::NotFound,
            "CORE_PLUGIN_PACKAGE_NOT_STAGED",
            "upload the package before registering",
        ),
        PackageError::InvalidReference => (
            Code::InvalidArgument,
            "CORE_PLUGIN_PACKAGE_REFERENCE_INVALID",
            "invalid package digest or size",
        ),
        PackageError::ContentMismatch => (
            Code::InvalidArgument,
            "CORE_PLUGIN_PACKAGE_CONTENT_MISMATCH",
            "the staged package does not match its reference",
        ),
        PackageError::Registry(PluginRegistryError::Invalid(_)) => (
            Code::InvalidArgument,
            "CORE_PLUGIN_PACKAGE_INVALID",
            "invalid plugin package or registration request",
        ),
        PackageError::Registry(
            PluginRegistryError::Conflict(_) | PluginRegistryError::IdempotencyConflict,
        ) => (
            Code::AlreadyExists,
            "CORE_PLUGIN_PACKAGE_REGISTRATION_CONFLICT",
            "conflicting plugin package registration",
        ),
        PackageError::Registry(PluginRegistryError::Denied(_)) => (
            Code::PermissionDenied,
            "CORE_PLUGIN_PACKAGE_REGISTRATION_DENIED",
            "plugin registration denied",
        ),
        PackageError::Registry(PluginRegistryError::NotFound) => (
            Code::NotFound,
            "CORE_PLUGIN_PACKAGE_NOT_FOUND",
            "plugin package not found",
        ),
        PackageError::Registry(PluginRegistryError::Unavailable) => (
            Code::Unavailable,
            "CORE_PLUGIN_REGISTRY_UNAVAILABLE",
            "plugin registry unavailable",
        ),
    };
    GatewayError::rpc_status(code, reason, message)
}

pub(super) fn version(detail: PluginVersionDetail) -> PluginPackageVersion {
    let row = detail.version;
    PluginPackageVersion {
        plugin_id: row.plugin_id,
        plugin_version: row.plugin_version,
        display_name: row.display_name,
        publisher_id: row.publisher_id,
        manifest_digest: row.manifest_digest,
        kind: row.kind,
        published: row.published,
        revoked: row.revoked,
        suspended: row.suspended,
        created_at: row.created_at,
        updated_at: row.updated_at,
        manifest_json: detail.manifest_json,
        key_id: detail.key_id,
        signature: detail.signature,
        readme: detail.readme,
        changelog: detail.changelog,
        assets: detail
            .assets
            .into_iter()
            .map(|asset| PluginPackageAsset {
                path: asset.path,
                digest: asset.digest,
                media_type: asset.media_type,
                size: u32::try_from(asset.size).unwrap_or_default(),
            })
            .collect(),
        created: detail.created,
    }
}

#[tonic::async_trait]
impl PluginPackageAdminService for CapabilityGrpcServer {
    async fn prepare_upload(
        &self,
        request: Request<PluginPackageReference>,
    ) -> Result<Response<PluginPackageUpload>, Status> {
        self.package_caller(&request, PREPARE)?;
        let upload = self
            .package_commands()?
            .prepare_package(&reference(request.into_inner())?)
            .await
            .map_err(package_status)?;
        Ok(Response::new(PluginPackageUpload {
            url: upload.url,
            headers: upload.headers,
            expires_in: UPLOAD_TTL_SECONDS,
        }))
    }

    async fn verify_package(
        &self,
        request: Request<PluginPackageReference>,
    ) -> Result<Response<PluginPackageVersion>, Status> {
        self.package_caller(&request, VERIFY)?;
        let detail = self
            .package_commands()?
            .verify_package(&reference(request.into_inner())?)
            .await
            .map_err(package_status)?;
        Ok(Response::new(version(detail)))
    }

    async fn register_package(
        &self,
        request: Request<RegisterPluginPackageRequest>,
    ) -> Result<Response<PluginPackageVersion>, Status> {
        let evidence = register_evidence(&request, self.package_caller(&request, REGISTER)?)?;
        let package = request
            .into_inner()
            .package
            .ok_or_else(|| package_status(PackageError::InvalidReference))?;
        let result = self
            .package_commands()?
            .register_package(&reference(package)?, &evidence)
            .await
            .map_err(package_status)?;
        Ok(Response::new(version(result)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::ports::plugin_package::MAX_PACKAGE_BYTES;

    #[test]
    fn registration_and_staging_have_distinct_unavailable_reasons() {
        let disabled = GatewayError::from_rpc(package_status(PackageError::Disabled));
        let unavailable = GatewayError::from_rpc(package_status(PackageError::Unavailable));
        assert_eq!(disabled.status.as_u16(), 503);
        assert_eq!(unavailable.status.as_u16(), 503);
        assert_eq!(disabled.reason, DISABLED);
        assert_eq!(unavailable.reason, STAGING_UNAVAILABLE);
    }

    #[test]
    fn package_reference_rejects_paths_wrong_hex_and_excess_size() {
        assert!(
            reference(PluginPackageReference {
                sha256: "a".repeat(64),
                size_bytes: 1
            })
            .is_ok()
        );
        for (sha256, size_bytes) in [
            ("../plugins".into(), 1),
            ("Z".repeat(64), 1),
            ("a".repeat(64), 0),
            ("a".repeat(64), MAX_PACKAGE_BYTES + 1),
        ] {
            assert_eq!(
                reference(PluginPackageReference { sha256, size_bytes })
                    .unwrap_err()
                    .code(),
                Code::InvalidArgument
            );
        }
    }
}
