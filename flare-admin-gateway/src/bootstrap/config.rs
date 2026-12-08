//! `services.admin_gateway`：Admin Gateway 的私有段与加载。

use std::{collections::HashSet, net::SocketAddr};

use flare_im_core_service_kit::config::ServiceMetrics;
use flare_im_core_service_kit::gateway::{GatewayGrpcSettings, validate_max_body_size};
use flare_im_server_runtime::config::{
    ConfigError, ConfigTree, Problems, RuntimeSections, Secret, ServiceSection, Validate,
    ValidateContext,
};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdminGatewaySection {
    /// 管理面监听地址；本机开发只听环回（`127.0.0.1:50051`），私有网络部署才放开。
    pub listen: Option<SocketAddr>,
    pub metrics: Option<ServiceMetrics>,
    /// 请求体上限（字节），缺省 10 MiB。
    pub max_body_size: Option<usize>,
    #[serde(default)]
    pub grpc: GatewayGrpcSettings,
    /// Trust registry for HTTP requests addressed to the management gateway.
    #[serde(default)]
    pub issuers: Vec<StaffIssuerConfig>,
    pub rpc_signing_key: Option<Secret>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StaffIssuerConfig {
    pub kid: String,
    pub public_key: Secret,
    pub permission_prefixes: Vec<String>,
    pub apps: HashSet<String>,
    #[serde(default)]
    pub deployment_scope: bool,
}

impl ServiceSection for AdminGatewaySection {
    const KEY: &'static str = "admin_gateway";
}

impl Validate for AdminGatewaySection {
    fn validate(&self, cx: &ValidateContext<'_>, out: &mut Problems) {
        validate_max_body_size(self.max_body_size, out);
        out.nested("grpc", &self.grpc, cx);
        if self.rpc_signing_key.is_none() {
            out.push(
                "rpc_signing_key",
                "required to sign downstream RPC contexts",
            );
        }
        if self.issuers.is_empty() {
            out.push("issuers", "at least one HTTP signer is required");
        }
    }
}

pub struct AdminGatewayConfig {
    pub runtime: RuntimeSections,
    pub service: AdminGatewaySection,
}

impl AdminGatewayConfig {
    pub fn load(tree: &ConfigTree) -> Result<Self, ConfigError> {
        Ok(Self {
            service: tree.service()?,
            runtime: tree.runtime().clone(),
        })
    }
}
