//! Configuration for `services.api_gateway`.

use std::net::SocketAddr;

use flare_im_core_service_kit::{
    application_token_watch::ApplicationTokenSettings,
    config::{ServiceMetrics, nats_url},
    gateway::{GatewayGrpcSettings, RateLimitConfig, validate_max_body_size},
};
use flare_im_server_runtime::config::{
    ConfigError, ConfigTree, Nats, Problems, ResourceRef, RuntimeSections, Secret, ServiceSection,
    Validate, ValidateContext, collect,
};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiGatewaySection {
    pub listen: Option<SocketAddr>,
    pub metrics: Option<ServiceMetrics>,
    #[serde(default)]
    pub health_targets: Vec<String>,
    pub max_body_size: Option<usize>,
    #[serde(default)]
    pub grpc: GatewayGrpcSettings,
    #[serde(default)]
    pub rate_limit: RateLimitConfig,
    pub application_tokens: ApplicationTokenSettings,
    #[serde(default = "default_ctx_private_key")]
    pub ctx_private_key: Secret,
    pub usage: Option<ResourceRef<Nats>>,
    pub usage_window_secs: Option<u64>,
    #[serde(default)]
    pub capability_dispatch: bool,
    pub platform: Option<ServiceAudienceSettings>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServiceAudienceSettings {
    #[serde(default = "default_api_key_pepper")]
    pub api_key_pepper: Secret,
    #[serde(default = "default_service_signing_key")]
    pub signing_key: Secret,
    #[serde(default = "default_credential_signing_key")]
    pub credential_signing_key: Secret,
    #[serde(default)]
    pub trusted_proxy_cidrs: Vec<String>,
}

fn default_ctx_private_key() -> Secret {
    Secret::env_default("FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY")
}

fn default_api_key_pepper() -> Secret {
    Secret::env_default("FLARE_CORE_API_KEY_PEPPER")
}

fn default_service_signing_key() -> Secret {
    Secret::env_default("FLARE_CORE_API_GATEWAY_CTX_PRIVATE_KEY")
}

fn default_credential_signing_key() -> Secret {
    Secret::env_default("FLARE_CORE_API_CREDENTIAL_SIGNING_KEY")
}

impl ServiceSection for ApiGatewaySection {
    const KEY: &'static str = "api_gateway";
}

impl Validate for ApiGatewaySection {
    fn validate(&self, cx: &ValidateContext<'_>, out: &mut Problems) {
        validate_max_body_size(self.max_body_size, out);
        out.nested("grpc", &self.grpc, cx);
        out.nested("rate_limit", &self.rate_limit, cx);
        if self
            .usage_window_secs
            .is_some_and(|s| !(10..=3600).contains(&s))
        {
            out.push("usage_window_secs", "must be 10..=3600");
        }
    }
}

pub struct ApiGatewayConfig {
    pub runtime: RuntimeSections,
    pub service: ApiGatewaySection,
    pub usage_url: Option<String>,
}

impl ApiGatewayConfig {
    pub fn load(tree: &ConfigTree) -> Result<Self, ConfigError> {
        collect(|problems| {
            let service: ApiGatewaySection = problems.take(tree.service())?;
            let usage_url = match &service.usage {
                Some(resource) => Some(problems.take(nats_url(tree, resource))?),
                None => None,
            };
            Some(Self {
                runtime: tree.runtime().clone(),
                service,
                usage_url,
            })
        })
    }
}
