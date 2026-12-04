use std::{sync::Arc, time::Duration};

use flare_grpc_proto::control::{
    CredentialKey, GatewayCredentialGrant, GatewayCredentialSnapshot,
    GatewayCredentialSnapshotRequest, GatewayCredentialVersion, GatewayCredentialWatchRequest,
    gateway_credential_snapshot_service_server::GatewayCredentialSnapshotService,
};
use flare_im_core_service_kit::control_auth::{
    ControlTicketVerifier, GATEWAY_CREDENTIAL_AUDIENCE, GATEWAY_CREDENTIAL_SNAPSHOT,
    GATEWAY_CREDENTIAL_WATCH, require_control_ticket,
};
use flare_im_server_runtime::auth::credential_snapshot::CredentialKeyRecord;
use tokio::time::{Instant, sleep, timeout};
use tonic::{Request, Response, Status};

use crate::domain::read_repo::GatewayCredentialReader;

const WATCH_HEARTBEAT: Duration = Duration::from_secs(15);
const WATCH_DEADLINE: Duration = Duration::from_secs(18);

pub struct GatewayCredentials {
    reader: Arc<dyn GatewayCredentialReader>,
    verifier: Option<ControlTicketVerifier>,
}

impl GatewayCredentials {
    pub fn new(
        reader: Arc<dyn GatewayCredentialReader>,
        verifier: Option<ControlTicketVerifier>,
    ) -> Self {
        Self { reader, verifier }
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

    async fn wait_for_version(&self, after_version: u64) -> Result<u64, Status> {
        let heartbeat = Instant::now() + WATCH_HEARTBEAT;
        loop {
            let version = self.reader.version().await.map_err(|_| unavailable())?;
            if version != after_version || Instant::now() >= heartbeat {
                return Ok(version);
            }
            sleep(Duration::from_secs(1)).await;
        }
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
            .reader
            .page(version, &after)
            .await
            .map_err(|_| unavailable())?;
        if version.is_some_and(|version| version != page.version) {
            return Err(Status::aborted("credential snapshot version changed"));
        }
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
        let version = timeout(
            WATCH_DEADLINE,
            self.wait_for_version(request.into_inner().after_version),
        )
        .await
        .map_err(|_| unavailable())??;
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
