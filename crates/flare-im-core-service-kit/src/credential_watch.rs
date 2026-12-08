//! A deployment-scoped subscriber to the credential projection owner's Watch.

use std::{collections::HashMap, sync::Arc, time::Duration};

use flare_im_core_protocol_grpc::control::{
    CredentialKey, GatewayCredentialSnapshot, GatewayCredentialSnapshotRequest,
    GatewayCredentialVersion, GatewayCredentialWatchRequest,
};
use flare_im_server_runtime::auth::{
    TOKEN_USE_CONTROL, TokenService, api_key_policy::ApiKeyGrant,
    credential_snapshot::CredentialKeyRecord,
};
use flare_im_server_runtime::gateway::{
    snapshot::{SnapshotSource, Versioned},
    transcode::BytesCodec,
};
use prost::{Message, bytes::Bytes};
use tonic::{Request, Status, client::Grpc, codegen::http::uri::PathAndQuery, transport::Channel};

use crate::control_auth::{
    GATEWAY_CREDENTIAL_AUDIENCE, GATEWAY_CREDENTIAL_SNAPSHOT, GATEWAY_CREDENTIAL_WATCH,
};

pub struct CredentialWatch {
    client: AuthMaterialFeed,
}

impl CredentialWatch {
    pub fn new(channel: Channel, signer: Arc<TokenService>, subject: String) -> Self {
        Self {
            client: AuthMaterialFeed::new(channel, signer, subject, GATEWAY_CREDENTIAL_AUDIENCE),
        }
    }
}

pub(crate) struct AuthMaterialFeed {
    channel: Channel,
    signer: Arc<TokenService>,
    subject: String,
    audience: &'static str,
}

impl AuthMaterialFeed {
    pub(crate) fn new(
        channel: Channel,
        signer: Arc<TokenService>,
        subject: String,
        audience: &'static str,
    ) -> Self {
        Self {
            channel,
            signer,
            subject,
            audience,
        }
    }

    pub(crate) async fn call<T: Message, R: Message + Default>(
        &self,
        rpc: &'static str,
        message: T,
        timeout: Duration,
    ) -> Result<R, Status> {
        let ticket = self
            .signer
            .generate_with_ed25519(&self.subject, Some("*"), TOKEN_USE_CONTROL, self.audience)
            .map_err(|_| Status::unauthenticated("credential subscriber ticket unavailable"))?;
        let credential = format!("Bearer {ticket}")
            .parse()
            .map_err(|_| Status::unauthenticated("invalid subscriber ticket"))?;
        let mut request = Request::new(Bytes::from(message.encode_to_vec()));
        request.metadata_mut().insert("authorization", credential);
        request.set_timeout(timeout);
        let mut client = Grpc::new(self.channel.clone());
        client
            .ready()
            .await
            .map_err(|_| Status::unavailable("credential projection unavailable"))?;
        let response = client
            .unary(request, PathAndQuery::from_static(rpc), BytesCodec)
            .await?;
        R::decode(response.into_inner()).map_err(|_| invalid_material())
    }
}

pub type CredentialGrants = HashMap<String, ApiKeyGrant>;

impl SnapshotSource<CredentialGrants> for CredentialWatch {
    async fn snapshot(&self) -> Result<Versioned<CredentialGrants>, Status> {
        let mut version = 0;
        let mut after_key_id = String::new();
        let mut credentials = HashMap::new();
        loop {
            let page: GatewayCredentialSnapshot = self
                .client
                .call(
                    GATEWAY_CREDENTIAL_SNAPSHOT,
                    GatewayCredentialSnapshotRequest {
                        version,
                        after_key_id: after_key_id.clone(),
                    },
                    Duration::from_secs(5),
                )
                .await?;
            if page.version == 0 || (version != 0 && page.version != version) {
                return Err(invalid_material());
            }
            version = page.version;
            for grant in page.keys {
                let record = decode_credential(grant.key.ok_or_else(invalid_material)?)?;
                let key = record.key_id.clone();
                if key <= after_key_id {
                    return Err(invalid_material());
                }
                let credential = record
                    .grant(&grant.app_id)
                    .map_err(|_| invalid_material())?;
                if credentials.insert(key, credential).is_some() {
                    return Err(invalid_material());
                }
            }
            if page.next_key_id.is_empty() {
                return Ok(Versioned {
                    version,
                    value: credentials,
                });
            }
            if page.next_key_id <= after_key_id || !credentials.contains_key(&page.next_key_id) {
                return Err(invalid_material());
            }
            after_key_id = page.next_key_id;
        }
    }

    async fn watch_version(&self, current: u64) -> Result<u64, Status> {
        let response: GatewayCredentialVersion = self
            .client
            .call(
                GATEWAY_CREDENTIAL_WATCH,
                GatewayCredentialWatchRequest {
                    after_version: current,
                },
                Duration::from_secs(20),
            )
            .await?;
        Ok(response.version)
    }
}

fn decode_credential(key: CredentialKey) -> Result<CredentialKeyRecord, Status> {
    Ok(CredentialKeyRecord {
        key_id: key.key_id,
        service_account_id: key.service_account_id,
        mode: u8::try_from(key.mode).map_err(|_| invalid_material())?,
        hash: key.hash.try_into().map_err(|_| invalid_material())?,
        pepper_fingerprint: key
            .pepper_fingerprint
            .try_into()
            .map_err(|_| invalid_material())?,
        scopes: key.scopes,
        expires_at_ms: key.expires_at_ms,
        ip_allow: key.ip_allow,
        revoked: key.revoked,
        service_account_enabled: key.service_account_enabled,
    })
}

fn invalid_material() -> Status {
    Status::data_loss("invalid credential snapshot")
}
