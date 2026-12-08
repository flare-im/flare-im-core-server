pub mod config;
mod wire;
pub use wire::{management_routes, router};

use std::sync::Arc;

use flare_im_core_service_kit::{
    ImServiceRuntimePlan,
    discovery::{ConsulAgent, GrpcChannelResolver, register_runtime_service},
    gateway::serve_http,
    health::Readiness,
    service_names::ADMIN_GATEWAY,
};
use flare_im_server_runtime::error::Result;
use tokio::net::TcpListener;
use tracing::info;

use self::config::{AdminGatewayConfig, AdminGatewaySection};

pub async fn run() -> Result<()> {
    let startup = flare_im_core_service_kit::config::start(AdminGatewayConfig::load);
    let _tracing = startup.tracing;
    let service = &startup.config.service;
    let registry = startup.config.runtime.registry;
    let plan = ImServiceRuntimePlan::for_service::<AdminGatewaySection>(
        &startup.tree,
        service.listen,
        service.metrics.as_ref(),
    );
    let address = plan.address;
    let consul = ConsulAgent::new();
    let channels = GrpcChannelResolver::new(consul.clone(), &registry);
    let app = router(service, &registry, &channels, address).await?.layer(
        flare_im_core_service_kit::metrics::HttpMetricsLayer::new(ADMIN_GATEWAY),
    );

    // Router assembly has validated the complete static issuer registry and RPC signing key.
    let readiness = Arc::new(Readiness::default());
    let runtime = plan.service_runtime().add_spawn_with_shutdown(
        "admin-gateway-http",
        move |shutdown| async move {
            let listener = TcpListener::bind(address).await?;
            info!(%address, "Admin Gateway HTTP service is listening");
            serve_http(listener, app, readiness, shutdown)
                .await
                .map_err(Into::into)
        },
    );
    Ok(runtime
        .run_with_registration(|address| {
            Box::pin(async move {
                register_runtime_service(&consul, &registry, &plan.service_name, address, None)
                    .await
            })
        })
        .await?)
}

pub fn admin_openapi() -> Result<serde_json::Value> {
    use flare_im_core_protocol_grpc::flare::gateway::v1::route::Audience;
    use flare_im_server_runtime::gateway::catalog::Catalog;
    Ok(Catalog::new(&management_routes()?, &[Audience::Staff])
        .map_err(|error| flare_im_server_runtime::error::FlareError::system(error.to_string()))?
        .openapi()
        .clone())
}
