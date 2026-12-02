//! Development only: project the default app `"0"` into a freshly reset Core, the way the
//! control plane projects every application. The initial model carries no business rows, so a
//! local stack has no app until something projects one.
//!
//! Needs `FLARE_CORE_DEV_PLATFORM_PRIVATE_KEY` (the development platform key whose public half
//! Capability reads from `FLARE_CORE_PLATFORM_PUBLIC_KEY`) and `FLARE_CORE_DEV_CAPABILITY_URL`
//! (default `http://127.0.0.1:50110`).
use flare_grpc_proto::control::app_projection_service_client::AppProjectionServiceClient;
use flare_grpc_proto::control::{AppProjectionUpsert, AppStatus};
use flare_im_core_service_kit::control_auth::{
    CORE_PROJECTION_AUDIENCE, PLATFORM_ISSUER, PROJECTION_WORKER_SUBJECT,
};
use flare_im_server_runtime::TokenService;
use flare_im_server_runtime::error::{FlareError, Result};

const DEV_APP: &str = "0";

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
                Some(DEV_APP),
                "control",
                CORE_PROJECTION_AUDIENCE,
            )
        })
        .map_err(|_| FlareError::system("invalid development platform key"))?;
    let mut request = tonic::Request::new(AppProjectionUpsert {
        app_id: DEV_APP.into(),
        name: "default".into(),
        status: AppStatus::Active as i32,
        version: 1,
        ..Default::default()
    });
    request.metadata_mut().insert(
        "authorization",
        format!("Bearer {token}")
            .parse()
            .map_err(|_| FlareError::system("unencodable platform assertion"))?,
    );
    let ack = AppProjectionServiceClient::connect(url)
        .await
        .map_err(|e| FlareError::system(format!("capability unreachable: {e}")))?
        .upsert_app(request)
        .await
        .map_err(|status| FlareError::system(format!("app projection refused: {status}")))?
        .into_inner();
    println!(
        "app {DEV_APP}: accepted={} version={}",
        ack.accepted, ack.current_version
    );
    Ok(())
}
