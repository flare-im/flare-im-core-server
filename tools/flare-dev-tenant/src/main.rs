//! Development only: project the default tenant `"0"` into a freshly reset Core, the way the
//! control plane projects every application. The initial model carries no business rows, so a
//! local stack has no tenant until something projects one.
//!
//! Needs `FLARE_CORE_DEV_PLATFORM_PRIVATE_KEY` (the development platform key whose public half
//! Capability reads from `FLARE_CORE_PLATFORM_PUBLIC_KEY`) and `FLARE_CORE_DEV_CAPABILITY_URL`
//! (default `http://127.0.0.1:50110`).
use flare_grpc_proto::control::tenant_projection_service_client::TenantProjectionServiceClient;
use flare_grpc_proto::control::{TenantProjectionUpsert, TenantStatus};
use flare_im_core_service_kit::control_auth::{
    CORE_PROJECTION_AUDIENCE, PLATFORM_ISSUER, PROJECTION_WORKER_SUBJECT,
};
use flare_im_server_runtime::TokenService;
use flare_im_server_runtime::error::{FlareError, Result};

const DEV_TENANT: &str = "0";

#[tokio::main]
async fn main() -> Result<()> {
    let key = std::env::var("FLARE_CORE_DEV_PLATFORM_PRIVATE_KEY")
        .map_err(|_| FlareError::system("FLARE_CORE_DEV_PLATFORM_PRIVATE_KEY is required"))?;
    let url = std::env::var("FLARE_CORE_DEV_CAPABILITY_URL")
        .unwrap_or_else(|_| "http://127.0.0.1:50110".into());
    let token = TokenService::from_ed25519_private_key(&key, PLATFORM_ISSUER, 60)
        .and_then(|signer| {
            signer.generate_with_ed25519(
                PROJECTION_WORKER_SUBJECT,
                Some(DEV_TENANT),
                "control",
                CORE_PROJECTION_AUDIENCE,
            )
        })
        .map_err(|_| FlareError::system("invalid development platform key"))?;
    let mut request = tonic::Request::new(TenantProjectionUpsert {
        im_tenant_id: DEV_TENANT.into(),
        name: "default".into(),
        status: TenantStatus::Active as i32,
        version: 1,
        ..Default::default()
    });
    request.metadata_mut().insert(
        "authorization",
        format!("Bearer {token}")
            .parse()
            .map_err(|_| FlareError::system("unencodable platform assertion"))?,
    );
    let ack = TenantProjectionServiceClient::connect(url)
        .await
        .map_err(|e| FlareError::system(format!("capability unreachable: {e}")))?
        .upsert_tenant(request)
        .await
        .map_err(|status| FlareError::system(format!("tenant projection refused: {status}")))?
        .into_inner();
    println!(
        "tenant {DEV_TENANT}: accepted={} version={}",
        ack.accepted, ack.current_version
    );
    Ok(())
}
