use std::{collections::HashMap, sync::Arc, time::Duration};

use axum::Router;
use flare_im_core_protocol_grpc::{FILE_DESCRIPTOR_SET, flare::gateway::v1::route::Audience};
use flare_im_core_service_kit::{
    application_token_watch::ApplicationTokenWatch,
    clients::{DownstreamGrpcResolver, DownstreamKind},
    credential_watch::{CredentialGrants, CredentialWatch},
    discovery::{ConsulAgent, GrpcChannelResolver},
    gateway::{GatewayScope, capability_downstream},
    metrics::REGISTRY,
    platform_send::PLATFORM_API_KID,
    service_names::{API_GATEWAY, CAPABILITY},
};
use flare_im_core_usage::UsageRecorder;
use flare_im_server_runtime::config::Registry;
use flare_im_server_runtime::gateway::{
    AudienceConfig, Gateway,
    admission::{Budget, BudgetConfig},
    auth::{ApiKeyProvider, AuthProvider, AuthRequest, RpcAuthentication},
    errors::GatewayError,
    routes::{Routes, descriptor_digest},
    snapshot::{Snapshot, SnapshotUpdater},
};
use flare_im_server_runtime::{
    SignedContextIdentity, SignedContextSigner, TokenService,
    auth::{api_key::ApiKeyPepper, trusted_proxy::TrustedProxyChain},
    error::{FlareError, Result},
};
use tonic::transport::Channel;

use super::config::{ApiGatewaySection, ServiceAudienceSettings};

const APPLICATION_TOKENS: &str = "flare.control.v1.ApplicationTokenService";
const CAPABILITY_USER: &str = "flare.capability.v1.CapabilityUserService";
const CREDENTIAL_ISSUER: &str = "flare-core-api-credential-reader";

const USER_SERVICES: &[(&str, DownstreamKind)] = &[
    ("flare.media.v1.MediaUserService", DownstreamKind::Media),
    ("flare.push.v1.PushUserService", DownstreamKind::PushProxy),
    (
        "flare.message.v1.MessageUserService",
        DownstreamKind::MessageIngest,
    ),
    (
        "flare.message.v1.MessageUserActionService",
        DownstreamKind::MessageOrchestrator,
    ),
    (
        "flare.message.v1.MessageUserEventService",
        DownstreamKind::MessageOrchestrator,
    ),
    (
        "flare.conversation.v1.ConversationUserService",
        DownstreamKind::Conversation,
    ),
    (
        "flare.conversation.v1.MessageReadReceiptService",
        DownstreamKind::Conversation,
    ),
    (
        "flare.signaling.online.v1.OnlineUserService",
        DownstreamKind::SignalingOnline,
    ),
];

const ACCOUNT_SERVICES: &[(&str, DownstreamKind)] = &[
    (
        "flare.message.v1.MessageServiceAccountService",
        DownstreamKind::MessageIngest,
    ),
    (
        "flare.conversation.v1.ConversationServiceAccountService",
        DownstreamKind::Conversation,
    ),
];

type CredentialSubscription = (
    CredentialWatch,
    SnapshotUpdater<CredentialGrants>,
    Arc<dyn flare_im_server_runtime::lifecycle::HealthCheck>,
);

pub fn public_routes(capability_dispatch: bool) -> Result<Routes> {
    let mut services: Vec<_> = USER_SERVICES
        .iter()
        .chain(ACCOUNT_SERVICES)
        .map(|(name, _)| *name)
        .collect();
    services.push(APPLICATION_TOKENS);
    if capability_dispatch {
        services.push(CAPABILITY_USER);
    }
    Routes::load(FILE_DESCRIPTOR_SET, descriptor_digest(FILE_DESCRIPTOR_SET))
        .map_err(|error| FlareError::system(error.to_string()))
        .map(|routes| routes.for_services(&services))
}

pub(super) async fn router(
    service: &ApiGatewaySection,
    registry: &Registry,
    consul: &ConsulAgent,
    tokens: ApplicationTokenWatch,
    usage: UsageRecorder,
) -> Result<(Router, Option<CredentialSubscription>)> {
    let limits = service
        .max_body_size
        .unwrap_or_else(|| GatewayScope::Api.default_max_body_size());
    let routes = public_routes(service.capability_dispatch)?.with_limits(
        limits,
        service.grpc.request_timeout_secs.map(Duration::from_secs),
    );
    let user_resolver = resolver(service, registry, consul);
    let capability = capability_channel(&user_resolver, registry).await?;
    let mut upstreams = connect(&user_resolver, USER_SERVICES).await?;
    upstreams.insert(APPLICATION_TOKENS.into(), capability.clone());
    if service.capability_dispatch {
        upstreams.insert(CAPABILITY_USER.into(), capability);
    }
    let mut audiences = HashMap::from([(
        Audience::User,
        AudienceConfig {
            auth: Arc::new(MeteredUser { tokens, usage }),
            signer: SignedContextSigner::from_private_key(service.ctx_private_key.expose())
                .map_err(|_| FlareError::system("invalid API gateway context key"))?,
            upstreams,
            budgets: budgets(&routes, service, Audience::User)?,
        },
    )]);
    let subscription = match &service.platform {
        Some(settings) => {
            let (account, subscription) =
                service_audience(settings, service, registry, consul, &routes).await?;
            audiences.insert(Audience::Service, account);
            Some(subscription)
        }
        None => None,
    };
    let gateway = Gateway::new(routes, audiences, vec![])
        .map_err(|error| FlareError::system(error.to_string()))?;
    Ok((gateway.router(), subscription))
}

async fn service_audience(
    settings: &ServiceAudienceSettings,
    service: &ApiGatewaySection,
    registry: &Registry,
    consul: &ConsulAgent,
    routes: &Routes,
) -> Result<(AudienceConfig, CredentialSubscription)> {
    let signer = SignedContextSigner::from_private_key(settings.signing_key.expose())
        .and_then(|signer| signer.with_kid(PLATFORM_API_KID))
        .map_err(|_| FlareError::system("invalid service audience context key"))?;
    let workload = TokenService::from_ed25519_private_key(
        settings.credential_signing_key.expose(),
        CREDENTIAL_ISSUER,
        60,
    )
    .map_err(|_| FlareError::system("invalid API credential subscriber key"))?;
    let resolver = resolver(service, registry, consul);
    let channel = capability_channel(&resolver, registry).await?;
    let source = CredentialWatch::new(channel, Arc::new(workload), API_GATEWAY.into());
    let (material, updater) = Snapshot::channel();
    material
        .register_age_metric(&REGISTRY, "api_keys")
        .map_err(|error| FlareError::system(error.to_string()))?;
    let check =
        flare_im_core_service_kit::health::snapshot_check("api-key-material", material.clone());
    let auth = ApiKeyProvider {
        material,
        pepper: ApiKeyPepper::from_base64url(settings.api_key_pepper.expose())
            .map_err(|error| FlareError::system(error.to_string()))?,
        trusted_proxies: TrustedProxyChain::new(&settings.trusted_proxy_cidrs)
            .map_err(|error| FlareError::system(error.to_string()))?,
    };
    Ok((
        AudienceConfig {
            auth: Arc::new(auth),
            signer,
            upstreams: connect(&resolver, ACCOUNT_SERVICES).await?,
            budgets: budgets(routes, service, Audience::Service)?,
        },
        (source, updater, check),
    ))
}

fn resolver(
    service: &ApiGatewaySection,
    registry: &Registry,
    consul: &ConsulAgent,
) -> DownstreamGrpcResolver {
    DownstreamGrpcResolver::new(
        Arc::new(registry.clone()),
        service.grpc.downstream(GatewayScope::Api, registry),
        Arc::new(GrpcChannelResolver::new(consul.clone(), registry)),
    )
}

async fn capability_channel(
    resolver: &DownstreamGrpcResolver,
    registry: &Registry,
) -> Result<Channel> {
    let route = capability_downstream(registry);
    resolver
        .connect_route(
            "capability",
            CAPABILITY,
            &route.service_url,
            &route.static_fallback,
        )
        .await
}

async fn connect(
    resolver: &DownstreamGrpcResolver,
    services: &[(&str, DownstreamKind)],
) -> Result<HashMap<String, Channel>> {
    let mut upstreams = HashMap::with_capacity(services.len());
    for &(service, kind) in services {
        upstreams.insert(service.into(), resolver.connect(kind).await?);
    }
    Ok(upstreams)
}

fn budgets(
    routes: &Routes,
    service: &ApiGatewaySection,
    audience: Audience,
) -> Result<HashMap<String, Budget>> {
    let mut budgets = HashMap::new();
    for route in routes
        .bindings()
        .iter()
        .filter(|route| route.options.audience() == audience)
    {
        let name = &route.options.budget;
        if budgets.contains_key(name) {
            continue;
        }
        let max_in_flight = match name.as_str() {
            "media_streams" | "presence_watch" => 64,
            "token_commands" | "media_commands" => 16,
            _ => 32,
        };
        let rate = &service.rate_limit;
        let budget = Budget::new(
            "core-api",
            BudgetConfig {
                max_in_flight,
                requests_per_second: if rate.enabled {
                    rate.requests_per_second
                } else {
                    u32::MAX
                },
                burst: if rate.enabled {
                    rate.burst_capacity.max(1)
                } else {
                    u32::MAX
                },
                failure_threshold: 5,
                open_for: Duration::from_secs(2),
            },
        )
        .map_err(|error| FlareError::system(error.to_string()))?;
        budgets.insert(name.clone(), budget);
    }
    Ok(budgets)
}

struct MeteredUser {
    tokens: ApplicationTokenWatch,
    usage: UsageRecorder,
}

#[async_trait::async_trait]
impl AuthProvider for MeteredUser {
    async fn authenticate(
        &self,
        request: AuthRequest<'_>,
    ) -> std::result::Result<SignedContextIdentity, GatewayError> {
        Ok(self.authenticate_for_rpc(request).await?.identity)
    }

    async fn authenticate_for_rpc(
        &self,
        request: AuthRequest<'_>,
    ) -> std::result::Result<RpcAuthentication, GatewayError> {
        let group = match request
            .path
            .strip_prefix("/api/v1/")
            .and_then(|path| path.split('/').next())
        {
            Some("medias") => "media",
            Some("messages") => "messages",
            Some("conversations") => "conversations",
            Some("presence") => "presence",
            Some("devices") => "devices",
            _ => "other",
        };
        let caller = self.tokens.authenticate_for_rpc(request).await?;
        self.usage.api_call(&caller.identity.app_id, group);
        Ok(caller)
    }
}
