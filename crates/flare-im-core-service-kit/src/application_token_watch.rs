//! Application token verification shared by HTTP and the connection listener.

use std::{collections::HashMap, sync::Arc, time::Duration};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use ed25519_dalek::{Signature, VerifyingKey};
use flare_im_core_protocol_grpc::{
    control::{
        ApplicationTokenSnapshot, ApplicationTokenSnapshotRequest, GatewayCredentialVersion,
        GatewayCredentialWatchRequest, application_token_revocation::Target,
    },
    flare::gateway::v1::route::Audience,
};
use flare_im_server_runtime::config::{Registry, Secret};
use flare_im_server_runtime::gateway::{
    auth::{AuthProvider, AuthRequest, RpcAuthentication},
    errors::GatewayError,
    snapshot::{Snapshot, SnapshotSource, SnapshotUpdater, Versioned},
};
use flare_im_server_runtime::{
    AuthError, AuthenticatedPrincipal, SignedActorType, SignedContextIdentity, TokenService,
    TokenValidationRequest, TokenValidator,
    error::{FlareError, Result as FlareResult},
};
use serde::Deserialize;
use tonic::{Status, transport::Channel};

use crate::{
    control_auth::{
        APPLICATION_TOKEN_MATERIAL_AUDIENCE, APPLICATION_TOKEN_SNAPSHOT, APPLICATION_TOKEN_WATCH,
    },
    credential_watch::AuthMaterialFeed,
    discovery::{ConsulAgent, GrpcChannelResolver, RegistryView},
    service_names::CAPABILITY,
};

pub const TOKEN_SUBSCRIBER_ISSUER: &str = "flare-core-token-reader";
pub const MAX_APPLICATION_TOKEN_TTL_SECONDS: i64 = 3600;
// Watch polls the authority once per second. A newly published key can reach
// this replica after the caller reaches the gateway.
const KEY_PROPAGATION_BUDGET: Duration = Duration::from_secs(3);

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApplicationTokenSettings {
    pub signing_key: Secret,
}

impl ApplicationTokenSettings {
    pub async fn subscribe(
        &self,
        registry: &Registry,
        consul: &ConsulAgent,
        subject: &str,
    ) -> FlareResult<(
        ApplicationTokenWatch,
        impl Future<Output = ()> + Send + use<>,
    )> {
        let resolver = GrpcChannelResolver::new(consul.clone(), registry);
        let fallback = registry.static_endpoint(CAPABILITY).unwrap_or_default();
        let channel = resolver
            .connect_with_fallback(CAPABILITY, &fallback)
            .await
            .map_err(|_| FlareError::system("application token material endpoint unavailable"))?;
        let signer = TokenService::from_ed25519_private_key(
            self.signing_key.expose(),
            TOKEN_SUBSCRIBER_ISSUER,
            60,
        )
        .map_err(|_| FlareError::system("invalid application token subscriber key"))?;
        let (watch, updater) = ApplicationTokenWatch::channel();
        let feed = ApplicationTokenFeed::new(channel, Arc::new(signer), subject.into());
        Ok((watch, async move { updater.run(feed).await }))
    }
}

#[derive(Clone)]
pub struct ApplicationTokenWatch {
    material: Snapshot<TokenMaterial>,
}

pub struct ApplicationTokenFeed(AuthMaterialFeed);

impl ApplicationTokenFeed {
    pub fn new(channel: Channel, signer: Arc<TokenService>, subject: String) -> Self {
        Self(AuthMaterialFeed::new(
            channel,
            signer,
            subject,
            APPLICATION_TOKEN_MATERIAL_AUDIENCE,
        ))
    }
}

impl ApplicationTokenWatch {
    pub fn channel() -> (Self, SnapshotUpdater<TokenMaterial>) {
        let (material, updater) = Snapshot::channel();
        (Self { material }, updater)
    }

    async fn verify(
        &self,
        token: &str,
        material: Arc<Versioned<TokenMaterial>>,
    ) -> Result<AuthenticatedPrincipal, AuthError> {
        let token = PresentedToken::parse(token)?;
        let material = if material.value.has_key(&token) {
            material
        } else {
            self.material
                .wait_for_fresh(KEY_PROPAGATION_BUDGET, |material| material.has_key(&token))
                .await
                .map_err(|_| invalid_token())?
        };
        material.value.verify(token, epoch_seconds())
    }

    pub fn readiness_check(&self) -> Arc<dyn flare_im_server_runtime::lifecycle::HealthCheck> {
        crate::health::snapshot_check("application-token-material", self.material.clone())
    }

    pub fn register_age_metric(
        &self,
        registry: &prometheus::Registry,
    ) -> Result<(), prometheus::Error> {
        self.material
            .register_age_metric(registry, "application_tokens")
    }
}

impl SnapshotSource<TokenMaterial> for ApplicationTokenFeed {
    async fn snapshot(&self) -> Result<Versioned<TokenMaterial>, Status> {
        let result: ApplicationTokenSnapshot = self
            .0
            .call(
                APPLICATION_TOKEN_SNAPSHOT,
                ApplicationTokenSnapshotRequest {},
                Duration::from_secs(5),
            )
            .await?;
        Ok(Versioned {
            version: result.version,
            value: TokenMaterial::from_snapshot(result)?,
        })
    }

    async fn watch_version(&self, current: u64) -> Result<u64, Status> {
        let result: GatewayCredentialVersion = self
            .0
            .call(
                APPLICATION_TOKEN_WATCH,
                GatewayCredentialWatchRequest {
                    after_version: current,
                },
                Duration::from_secs(20),
            )
            .await?;
        Ok(result.version)
    }
}

#[derive(Default)]
pub struct TokenMaterial {
    applications: HashMap<(String, String), Issuer>,
}

#[derive(Default)]
struct Issuer {
    keys: HashMap<String, VerificationKey>,
    token_ids: std::collections::HashSet<String>,
    session_ids: std::collections::HashSet<String>,
    user_cutoffs: HashMap<String, i64>,
    unbound_user_cutoffs: HashMap<String, i64>,
}

struct VerificationKey {
    key: VerifyingKey,
    audience: String,
    token_use: String,
}

impl TokenMaterial {
    fn from_snapshot(snapshot: ApplicationTokenSnapshot) -> Result<Self, Status> {
        if snapshot.version == 0 {
            return Err(invalid_material());
        }
        let mut material = Self::default();
        for item in snapshot.keys {
            if item.issuer.is_empty()
                || item.audience.is_empty()
                || item.token_use.is_empty()
                || !flare_im_server_runtime::auth::valid_kid(&item.key_id)
                || !flare_im_core_contracts::domain::app::is_valid_app_id(&item.app_id)
            {
                return Err(invalid_material());
            }
            let key = item
                .ed25519_public_key
                .try_into()
                .map_err(|_| invalid_material())?;
            let key = VerifyingKey::from_bytes(&key).map_err(|_| invalid_material())?;
            let issuer = material
                .applications
                .entry((item.app_id, item.issuer))
                .or_default();
            if issuer
                .keys
                .insert(
                    item.key_id,
                    VerificationKey {
                        key,
                        audience: item.audience,
                        token_use: item.token_use,
                    },
                )
                .is_some()
            {
                return Err(invalid_material());
            }
        }
        for row in snapshot.revocations {
            let issuer = material
                .applications
                .entry((row.app_id, row.issuer))
                .or_default();
            match row.target.ok_or_else(invalid_material)? {
                Target::TokenId(id) => {
                    issuer.token_ids.insert(id);
                }
                Target::SessionId(id) => {
                    issuer.session_ids.insert(id);
                }
                Target::User(user) => {
                    issuer
                        .user_cutoffs
                        .entry(user.user_id)
                        .and_modify(|at| *at = (*at).max(user.issued_at_or_before))
                        .or_insert(user.issued_at_or_before);
                }
                Target::UnboundUser(user) => {
                    issuer
                        .unbound_user_cutoffs
                        .entry(user.user_id)
                        .and_modify(|at| *at = (*at).max(user.issued_at_or_before))
                        .or_insert(user.issued_at_or_before);
                }
            }
        }
        Ok(material)
    }

    fn issuer(&self, claims: &Claims) -> Option<&Issuer> {
        self.applications
            .get(&(claims.app_id.clone(), claims.iss.clone()))
    }

    fn has_key(&self, token: &PresentedToken<'_>) -> bool {
        self.issuer(&token.claims)
            .is_some_and(|issuer| issuer.keys.contains_key(&token.kid))
    }

    fn verify(
        &self,
        token: PresentedToken<'_>,
        now: i64,
    ) -> Result<AuthenticatedPrincipal, AuthError> {
        let PresentedToken {
            kid,
            claims,
            signed,
            signature,
        } = token;
        let issuer = self.issuer(&claims).ok_or_else(invalid_token)?;
        let key = issuer.keys.get(&kid).ok_or_else(invalid_token)?;
        key.key
            .verify_strict(signed.as_bytes(), &signature)
            .map_err(|_| invalid_token())?;
        if claims.iat > now + 60
            || claims.exp <= claims.iat
            || claims.exp.saturating_sub(claims.iat) > MAX_APPLICATION_TOKEN_TTL_SECONDS
            || claims.sub.trim().is_empty()
            || claims.token_use != key.token_use
            || !claims.aud.includes(&key.audience)
            || claims
                .sid
                .as_deref()
                .is_some_and(|id| uuid::Uuid::parse_str(id).is_err())
            || issuer.revokes(&claims)
            || self
                .applications
                .get(&(claims.app_id.clone(), String::new()))
                .is_some_and(|app| app.revokes(&claims))
        {
            return Err(AuthError::Forbidden(
                "application token claims rejected".into(),
            ));
        }
        if claims.exp <= now {
            return Err(AuthError::expired_token("application token expired"));
        }
        Ok(claims.into_principal())
    }
}

impl Issuer {
    fn revokes(&self, claims: &Claims) -> bool {
        claims
            .jti
            .as_ref()
            .is_some_and(|jti| self.token_ids.contains(jti))
            || claims
                .sid
                .as_ref()
                .is_some_and(|sid| self.session_ids.contains(sid))
            || self
                .user_cutoffs
                .get(&claims.sub)
                .is_some_and(|cutoff| claims.iat <= *cutoff)
            || (claims.sid.is_none()
                && self
                    .unbound_user_cutoffs
                    .get(&claims.sub)
                    .is_some_and(|cutoff| claims.iat <= *cutoff))
    }
}

struct PresentedToken<'a> {
    kid: String,
    claims: Claims,
    signed: &'a str,
    signature: Signature,
}

impl<'a> PresentedToken<'a> {
    fn parse(token: &'a str) -> Result<Self, AuthError> {
        if token.len() > 4096 {
            return Err(invalid_token());
        }
        let (signed, signature) = token.rsplit_once('.').ok_or_else(invalid_token)?;
        let (header, payload) = signed.split_once('.').ok_or_else(invalid_token)?;
        let descriptor: Header = unpack(header)?;
        if descriptor.alg != "EdDSA"
            || !flare_im_server_runtime::auth::valid_kid(&descriptor.kid)
            || descriptor.crit.is_some()
            || descriptor.jku.is_some()
            || descriptor.jwk.is_some()
            || descriptor.x5u.is_some()
        {
            return Err(invalid_token());
        }
        let claims: Claims = unpack(payload)?;
        if !flare_im_core_contracts::domain::app::is_valid_app_id(&claims.app_id)
            || claims.iss.is_empty()
        {
            return Err(invalid_token());
        }
        let bytes = URL_SAFE_NO_PAD
            .decode(signature)
            .map_err(|_| invalid_token())?;
        let signature = Signature::from_slice(&bytes).map_err(|_| invalid_token())?;
        Ok(Self {
            kid: descriptor.kid,
            claims,
            signed,
            signature,
        })
    }
}

#[derive(Deserialize)]
struct Header {
    alg: String,
    kid: String,
    crit: Option<serde_json::Value>,
    jku: Option<serde_json::Value>,
    jwk: Option<serde_json::Value>,
    x5u: Option<serde_json::Value>,
}

#[derive(Deserialize)]
struct Claims {
    iss: String,
    aud: TokenAudience,
    sub: String,
    app_id: String,
    iat: i64,
    exp: i64,
    jti: Option<String>,
    sid: Option<String>,
    device_id: Option<String>,
    token_use: String,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum TokenAudience {
    One(String),
    Many(Vec<String>),
}

impl TokenAudience {
    fn includes(&self, expected: &str) -> bool {
        match self {
            Self::One(audience) => audience == expected,
            Self::Many(audiences) => audiences.iter().any(|audience| audience == expected),
        }
    }
}

impl Claims {
    fn into_principal(self) -> AuthenticatedPrincipal {
        let metadata = self
            .sid
            .map(|sid| {
                HashMap::from([
                    ("identity_issuer".to_owned(), self.iss),
                    ("identity_session_id".to_owned(), sid),
                ])
            })
            .unwrap_or_default();
        AuthenticatedPrincipal {
            user_id: self.sub,
            app_id: Some(self.app_id),
            device_id: self.device_id.filter(|id| !id.is_empty()),
            expires_at: Some(self.exp),
            scopes: Vec::new(),
            metadata,
        }
    }
}

#[async_trait::async_trait]
impl TokenValidator for ApplicationTokenWatch {
    async fn validate(
        &self,
        request: TokenValidationRequest,
    ) -> Result<AuthenticatedPrincipal, AuthError> {
        let material = self
            .material
            .require_fresh()
            .map_err(|error| AuthError::ProviderUnavailable(error.reason))?;
        self.verify(&request.token, material).await
    }
}

#[async_trait::async_trait]
impl AuthProvider for ApplicationTokenWatch {
    async fn authenticate(
        &self,
        request: AuthRequest<'_>,
    ) -> Result<SignedContextIdentity, GatewayError> {
        Ok(self.authenticate_for_rpc(request).await?.identity)
    }

    async fn authenticate_for_rpc(
        &self,
        request: AuthRequest<'_>,
    ) -> Result<RpcAuthentication, GatewayError> {
        if request.options.audience() != Audience::User {
            return Err(GatewayError::from_rpc(Status::permission_denied(
                "application token required",
            )));
        }
        let material = self.material.require_fresh()?;
        let token = crate::extract_bearer_token(request.headers).map_err(gateway_auth_error)?;
        let principal = self
            .verify(&token, material)
            .await
            .map_err(gateway_auth_error)?;
        let app = principal
            .app_id
            .ok_or_else(|| gateway_auth_error(invalid_token()))?;
        let mut identity = SignedContextIdentity::new(
            SignedActorType::User,
            principal.user_id,
            app,
            request.request_id,
        );
        let expiry = principal
            .expires_at
            .and_then(|exp| u64::try_from(exp).ok())
            .ok_or_else(|| gateway_auth_error(invalid_token()))?;
        if let Some(device) = principal.device_id {
            identity = identity.with_device_id(device);
        }
        if let Some(session) = principal.metadata.get("identity_session_id") {
            identity = identity.with_session_id(session);
        }
        Ok(RpcAuthentication::until(identity, expiry))
    }
}

fn unpack<T: serde::de::DeserializeOwned>(encoded: &str) -> Result<T, AuthError> {
    let raw = URL_SAFE_NO_PAD
        .decode(encoded)
        .map_err(|_| invalid_token())?;
    serde_json::from_slice(&raw).map_err(|_| invalid_token())
}

fn gateway_auth_error(error: AuthError) -> GatewayError {
    if error.is_expired_token() {
        return GatewayError::from_rpc(GatewayError::rpc_status(
            tonic::Code::Unauthenticated,
            flare_im_server_runtime::auth::principal::TOKEN_EXPIRED_REASON,
            "application token expired",
        ));
    }
    let status = match error {
        AuthError::Forbidden(_) => Status::permission_denied("application token rejected"),
        AuthError::ProviderUnavailable(_) => {
            Status::unavailable("application token material unavailable")
        }
        _ => Status::unauthenticated("invalid application token"),
    };
    GatewayError::from_rpc(status)
}

fn invalid_material() -> Status {
    Status::data_loss("invalid application token snapshot")
}

fn invalid_token() -> AuthError {
    AuthError::InvalidToken("invalid application token".to_owned())
}

fn epoch_seconds() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |duration| duration.as_secs() as i64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{SigningKey, pkcs8::EncodePrivateKey};
    use flare_im_core_protocol_grpc::control::ApplicationVerificationKey;
    use flare_im_server_runtime::auth::{TokenClaims, token::application::ApplicationTokenSigner};

    #[tokio::test]
    async fn first_connection_waits_for_the_published_exchange_key() {
        let (watch, updater) = ApplicationTokenWatch::channel();
        assert!(updater.publish(Versioned {
            version: 1,
            value: TokenMaterial::default(),
        }));
        let private = SigningKey::from_bytes(&[61; 32])
            .to_pkcs8_pem(Default::default())
            .unwrap();
        let signer = ApplicationTokenSigner::new(&private, "application-1").unwrap();
        let now = epoch_seconds() as usize;
        let token = signer
            .sign(
                TokenClaims {
                    sub: "first-user".into(),
                    iss: "flare-core-application".into(),
                    iat: now,
                    exp: now + 15,
                    jti: uuid::Uuid::new_v4().to_string(),
                    device_id: Some("first-device".into()),
                    app_id: Some("first-app".into()),
                    token_use: Some("access".into()),
                },
                "flare-core",
                &uuid::Uuid::new_v4().to_string(),
            )
            .unwrap();
        let login = watch.validate(TokenValidationRequest {
            token: token.clone(),
            trace_id: None,
            request_id: None,
            path: None,
            method: None,
        });
        tokio::pin!(login);
        tokio::select! {
            biased;
            response = &mut login => panic!("connection used the previous snapshot: {response:?}"),
            () = tokio::task::yield_now() => {}
        }
        assert!(
            updater.publish(Versioned {
                version: 2,
                value: TokenMaterial::from_snapshot(ApplicationTokenSnapshot {
                    version: 2,
                    keys: vec![ApplicationVerificationKey {
                        app_id: "first-app".into(),
                        issuer: "flare-core-application".into(),
                        audience: "flare-core".into(),
                        token_use: "access".into(),
                        key_id: "application-1".into(),
                        ed25519_public_key: signer.public_key().to_vec(),
                    }],
                    revocations: vec![],
                })
                .unwrap(),
            })
        );
        let principal = login.await.unwrap();
        assert_eq!(principal.user_id, "first-user");
        assert_eq!(principal.app_id.as_deref(), Some("first-app"));
        let mut headers = axum::http::HeaderMap::new();
        headers.insert("authorization", format!("Bearer {token}").parse().unwrap());
        let options = flare_im_core_protocol_grpc::flare::gateway::v1::Route {
            audience: Audience::User as i32,
            ..Default::default()
        };
        let caller = watch
            .authenticate_for_rpc(AuthRequest {
                options: &options,
                method: &axum::http::Method::POST,
                path: "/api/v1/medias/image-variants/resolve",
                headers: &headers,
                request_id: "short-login",
                app: Some("first-app"),
                captures: &[],
                source_ip: None,
            })
            .await
            .unwrap();
        let internal_key = SigningKey::from_bytes(&[73; 32])
            .to_pkcs8_pem(Default::default())
            .unwrap();
        let (issuer, verifier) =
            flare_im_server_runtime::SignedContextSigner::local_pair(&internal_key, "test-cell")
                .unwrap();
        let claims = verifier.verify(&caller.sign(&issuer).unwrap()).unwrap();
        assert_eq!(claims.exp, (now + 15) as u64);
    }
}
