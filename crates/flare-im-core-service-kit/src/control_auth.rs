//! Control-plane ticket admission. Each trusted issuer names its subjects, audiences,
//! operations, and application grants in deployment configuration.

use flare_im_core_contracts::{app::normalize_app_id, domain::app::is_valid_app_id};
use flare_im_server_runtime::config::Secret;
use flare_im_server_runtime::{
    auth::workload::{VerifiedWorkload, WorkloadGrant, WorkloadIssuer, WorkloadRegistry},
    error::{FlareError, Result},
};
use serde::Deserialize;
use tonic::{Request, Status};

pub use flare_im_server_runtime::base::control_plane::{
    CORE_BUILD_STATS_AUDIENCE, CORE_PROJECTION_AUDIENCE,
};

pub const KICK_APP_OPERATION: &str = "/flare.signaling.online.v1.OnlineService/KickApp";
pub const GATEWAY_CREDENTIAL_AUDIENCE: &str = "flare-core-gateway-credentials";
pub const GATEWAY_CREDENTIAL_SNAPSHOT: &str =
    "/flare.control.v1.GatewayCredentialSnapshotService/Snapshot";
pub const GATEWAY_CREDENTIAL_WATCH: &str =
    "/flare.control.v1.GatewayCredentialSnapshotService/Watch";
pub const APPLICATION_TOKEN_MATERIAL_AUDIENCE: &str = "flare-core-application-token-material";
pub const APPLICATION_TOKEN_SNAPSHOT: &str =
    "/flare.control.v1.ApplicationTokenMaterialService/Snapshot";
pub const APPLICATION_TOKEN_WATCH: &str = "/flare.control.v1.ApplicationTokenMaterialService/Watch";
pub const APPLICATION_TOKEN_PUBLISHER_AUDIENCE: &str = "flare-core-application-token-publisher";
pub const REGISTER_VERIFICATION_KEY: &str =
    "/flare.control.v1.ApplicationTokenProjectionService/RegisterVerificationKey";
pub const RETIRE_VERIFICATION_KEY: &str =
    "/flare.control.v1.ApplicationTokenProjectionService/RetireVerificationKey";
pub const CONNECTION_BUILDS_OPERATION: &str =
    "/flare.control.v1.ClientBuildStatsService/GetConnectionBuilds";
pub const PROJECTION_OPERATIONS: &[&str] = &[
    "/flare.control.v1.AppProjectionService/UpsertApp",
    "/flare.control.v1.AppProjectionService/UpsertFeatureFlags",
    "/flare.control.v1.AppProjectionService/UpsertCredentials",
    "/flare.control.v1.AppProjectionService/UpsertPlugins",
    "/flare.control.v1.AppProjectionService/UpsertClientPolicy",
    "/flare.control.v1.AppProjectionService/GetVersions",
];

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlIssuerConfig {
    pub issuer: String,
    pub public_key: Secret,
    pub grants: Vec<WorkloadGrant>,
}

#[derive(Clone)]
pub struct ControlTicketVerifier(WorkloadRegistry);

#[derive(Debug)]
pub struct VerifiedControlActor {
    pub subject: String,
    pub app_id: String,
}

impl VerifiedControlActor {
    pub fn require_app(&self, app_id: &str) -> std::result::Result<(), Status> {
        if !is_valid_app_id(app_id) || app_id != normalize_app_id(app_id) || self.app_id != app_id {
            return Err(Status::permission_denied("control app mismatch"));
        }
        Ok(())
    }
}

impl ControlTicketVerifier {
    pub fn from_config(issuers: &[ControlIssuerConfig]) -> Result<Option<Self>> {
        if issuers.is_empty() {
            return Ok(None);
        }
        Self::new(issuers.iter().map(|issuer| WorkloadIssuer {
            issuer: issuer.issuer.clone(),
            public_key: issuer.public_key.expose().to_owned(),
            grants: issuer.grants.clone(),
        }))
        .map(Some)
    }

    pub fn new(issuers: impl IntoIterator<Item = WorkloadIssuer>) -> Result<Self> {
        WorkloadRegistry::new(issuers).map(Self).map_err(|error| {
            FlareError::system(format!("invalid control ticket issuer registry: {error}"))
        })
    }
}

pub fn require_control_ticket<T>(
    request: &Request<T>,
    verifier: Option<&ControlTicketVerifier>,
    audience: &str,
    operation: &str,
) -> std::result::Result<VerifiedControlActor, Status> {
    let VerifiedWorkload { subject, app_id } = verifier
        .ok_or_else(|| Status::unauthenticated("control ticket issuers not configured"))?
        .0
        .verify_grpc(request, audience, operation)?;
    if app_id != "*" && (!is_valid_app_id(&app_id) || normalize_app_id(&app_id) != app_id) {
        return Err(Status::unauthenticated("invalid control application"));
    }
    Ok(VerifiedControlActor { subject, app_id })
}

#[cfg(any(test, feature = "test-support"))]
pub mod fixtures {
    use super::*;

    pub const ISSUER: &str = "example-control";
    pub const PROJECTION_SUBJECT: &str = "projector";
    pub const SCHEDULER_SUBJECT: &str = "scheduler";

    pub fn verifier(public_key: &str) -> Result<ControlTicketVerifier> {
        let registry_ops = [
            "/flare.capability.v1.PluginPackageAdminService/PrepareUpload",
            "/flare.capability.v1.PluginPackageAdminService/VerifyPackage",
            "/flare.capability.v1.PluginPackageAdminService/RegisterPackage",
            "flare.extension.v1.plugin_version.set_state",
            "flare.extension.v1.plugin_version.list",
            "flare.extension.v1.plugin_version.get",
            "flare.extension.v1.plugin_version.asset",
            "flare.extension.v1.plugin_web_bundle.attach",
            "flare.extension.v1.plugin_web_bundle.withdraw",
            "flare.extension.v1.plugin_web_bundle.list",
            "flare.extension.v1.plugin_deployment.register",
            "flare.extension.v1.plugin_deployment.list",
            "flare.extension.v1.plugin_config.put",
            "flare.extension.v1.plugin_config.get",
            "flare.extension.v1.plugin_app_status.get",
            "flare.extension.v1.plugin_runtime.apply",
            "flare.extension.v1.plugin_data.call",
            "flare.extension.v1.plugin_dev.register",
            "flare.extension.v1.plugin_dev.flag_app",
        ];
        let grant =
            |subject: &str, audience: &str, operations: &[&str], deployment_scope| WorkloadGrant {
                subject: subject.to_owned(),
                audience: audience.to_owned(),
                operations: operations
                    .iter()
                    .map(|value| (*value).to_string())
                    .collect(),
                apps: ["*".to_string()].into_iter().collect(),
                deployment_scope,
            };
        let project_ops: Vec<_> = PROJECTION_OPERATIONS
            .iter()
            .copied()
            .chain(registry_ops)
            .collect();
        ControlTicketVerifier::new([WorkloadIssuer {
            issuer: ISSUER.into(),
            public_key: public_key.into(),
            grants: vec![
                grant(
                    PROJECTION_SUBJECT,
                    CORE_PROJECTION_AUDIENCE,
                    &project_ops,
                    true,
                ),
                grant(
                    PROJECTION_SUBJECT,
                    CORE_BUILD_STATS_AUDIENCE,
                    &[CONNECTION_BUILDS_OPERATION],
                    false,
                ),
                grant(
                    SCHEDULER_SUBJECT,
                    CORE_PROJECTION_AUDIENCE,
                    &[KICK_APP_OPERATION],
                    false,
                ),
            ],
        }])
    }
}

#[cfg(test)]
mod tests {
    use ed25519_dalek::{
        SigningKey,
        pkcs8::{EncodePrivateKey, EncodePublicKey},
    };
    use flare_im_server_runtime::TokenService;

    use super::{fixtures::*, *};

    #[test]
    fn registered_issuers_are_scoped_by_subject_audience_operation_and_application() {
        let key = SigningKey::from_bytes(&[43; 32]);
        let public = key
            .verifying_key()
            .to_public_key_pem(Default::default())
            .unwrap();
        let private = key.to_pkcs8_pem(Default::default()).unwrap();
        let signer = TokenService::from_ed25519_private_key(&private, ISSUER, 60).unwrap();
        let registry = verifier(&public).unwrap();
        let request = |subject, application, audience| {
            let token = signer
                .generate_with_ed25519(subject, Some(application), "control", audience)
                .unwrap();
            let mut request = Request::new(());
            request
                .metadata_mut()
                .insert("authorization", format!("Bearer {token}").parse().unwrap());
            request
        };
        let projection = request(PROJECTION_SUBJECT, "app-a", CORE_PROJECTION_AUDIENCE);
        let actor = require_control_ticket(
            &projection,
            Some(&registry),
            CORE_PROJECTION_AUDIENCE,
            PROJECTION_OPERATIONS[0],
        )
        .unwrap();
        assert!(actor.require_app("app-a").is_ok());
        assert!(actor.require_app("app-b").is_err());
        assert!(
            require_control_ticket(
                &projection,
                Some(&registry),
                CORE_PROJECTION_AUDIENCE,
                KICK_APP_OPERATION
            )
            .is_err()
        );
        assert!(
            require_control_ticket(
                &projection,
                Some(&registry),
                CORE_BUILD_STATS_AUDIENCE,
                CONNECTION_BUILDS_OPERATION
            )
            .is_err()
        );
        let scheduler = request(SCHEDULER_SUBJECT, "app-a", CORE_PROJECTION_AUDIENCE);
        assert!(
            require_control_ticket(
                &scheduler,
                Some(&registry),
                CORE_PROJECTION_AUDIENCE,
                KICK_APP_OPERATION
            )
            .is_ok()
        );
        let deployment = request(SCHEDULER_SUBJECT, "*", CORE_PROJECTION_AUDIENCE);
        assert!(
            require_control_ticket(
                &deployment,
                Some(&registry),
                CORE_PROJECTION_AUDIENCE,
                KICK_APP_OPERATION
            )
            .is_err()
        );
    }
}
