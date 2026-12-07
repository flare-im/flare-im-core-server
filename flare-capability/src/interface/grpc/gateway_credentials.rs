use std::sync::Arc;

use flare_im_core_protocol_grpc::control::{
    CredentialKey, GatewayCredentialGrant, GatewayCredentialSnapshot,
    GatewayCredentialSnapshotRequest, GatewayCredentialVersion, GatewayCredentialWatchRequest,
    gateway_credential_snapshot_service_server::GatewayCredentialSnapshotService,
};
use flare_im_core_service_kit::control_auth::{
    ControlTicketVerifier, GATEWAY_CREDENTIAL_AUDIENCE, GATEWAY_CREDENTIAL_SNAPSHOT,
    GATEWAY_CREDENTIAL_WATCH, require_control_ticket,
};
use flare_im_server_runtime::auth::credential_snapshot::CredentialKeyRecord;
use tonic::{Request, Response, Status};

use crate::application::handlers::query::gateway_credentials::{
    CredentialPageError, GatewayCredentialQueryHandler,
};

pub struct GatewayCredentials {
    credentials: Arc<GatewayCredentialQueryHandler>,
    verifier: Option<ControlTicketVerifier>,
}

impl GatewayCredentials {
    pub fn new(
        credentials: Arc<GatewayCredentialQueryHandler>,
        verifier: Option<ControlTicketVerifier>,
    ) -> Self {
        Self {
            credentials,
            verifier,
        }
    }

    fn authorize<T>(&self, request: &Request<T>, operation: &str) -> Result<(), Status> {
        let actor = require_control_ticket(
            request,
            self.verifier.as_ref(),
            GATEWAY_CREDENTIAL_AUDIENCE,
            operation,
        )?;
        if actor.app_id != "*" {
            return Err(Status::permission_denied("deployment scope required"));
        }
        Ok(())
    }
}

#[tonic::async_trait]
impl GatewayCredentialSnapshotService for GatewayCredentials {
    async fn snapshot(
        &self,
        request: Request<GatewayCredentialSnapshotRequest>,
    ) -> Result<Response<GatewayCredentialSnapshot>, Status> {
        self.authorize(&request, GATEWAY_CREDENTIAL_SNAPSHOT)?;
        let request = request.into_inner();
        let after = request.after_key_id;
        if request.version > i64::MAX as u64
            || (request.version == 0) != after.is_empty()
            || (!after.is_empty() && !valid_key_id(&after))
        {
            return Err(Status::invalid_argument(
                "invalid credential snapshot cursor",
            ));
        }
        let version = (request.version > 0).then_some(request.version);
        let page = self
            .credentials
            .page(version, &after)
            .await
            .map_err(|error| match error {
                CredentialPageError::Unavailable => unavailable(),
                CredentialPageError::VersionChanged => {
                    Status::aborted("credential snapshot version changed")
                }
            })?;
        Ok(Response::new(GatewayCredentialSnapshot {
            version: page.version,
            keys: page.keys.into_iter().map(grant).collect(),
            next_key_id: page.next_key_id.unwrap_or_default(),
        }))
    }

    async fn watch(
        &self,
        request: Request<GatewayCredentialWatchRequest>,
    ) -> Result<Response<GatewayCredentialVersion>, Status> {
        self.authorize(&request, GATEWAY_CREDENTIAL_WATCH)?;
        let version = self
            .credentials
            .watch(request.into_inner().after_version)
            .await
            .ok()
            .flatten()
            .ok_or_else(unavailable)?;
        Ok(Response::new(GatewayCredentialVersion { version }))
    }
}

fn unavailable() -> Status {
    Status::unavailable("credential snapshot unavailable")
}

fn valid_key_id(value: &str) -> bool {
    value.len() == 12
        && value
            .bytes()
            .all(|byte| matches!(byte, b'A'..=b'Z' | b'2'..=b'7'))
}

fn grant((app_id, key): (String, CredentialKeyRecord)) -> GatewayCredentialGrant {
    GatewayCredentialGrant {
        app_id,
        key: Some(CredentialKey {
            key_id: key.key_id,
            service_account_id: key.service_account_id,
            mode: i32::from(key.mode),
            hash: key.hash.to_vec(),
            pepper_fingerprint: key.pepper_fingerprint.to_vec(),
            scopes: key.scopes,
            expires_at_ms: key.expires_at_ms,
            ip_allow: key.ip_allow,
            revoked: key.revoked,
            service_account_enabled: key.service_account_enabled,
        }),
    }
}
