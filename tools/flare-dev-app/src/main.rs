//! Development only: project the default app `"0"` into a freshly reset Core, the way the
//! control plane projects every application. The initial model carries no business rows, so a
//! local stack has no app until something projects one.
//!
//! Register the development issuer and subject in Capability before running this tool.
use flare_grpc_proto::control::app_projection_service_client::AppProjectionServiceClient;
use flare_grpc_proto::control::{AppProjectionUpsert, AppStatus};
use flare_im_core_service_kit::control_auth::CORE_PROJECTION_AUDIENCE;
use flare_im_server_runtime::TokenService;
use flare_im_server_runtime::error::{FlareError, Result};

const DEV_APP: &str = "0";

#[tokio::main]
async fn main() -> Result<()> {
    let required = |name| std::env::var(name).map_err(|_| FlareError::system(format!("{name} is required")));
    let key = required("FLARE_CORE_DEV_CONTROL_PRIVATE_KEY")?;
    let issuer = required("FLARE_CORE_DEV_CONTROL_ISSUER")?;
    let subject = required("FLARE_CORE_DEV_CONTROL_SUBJECT")?;
    let url = std::env::var("FLARE_CORE_DEV_CAPABILITY_URL")
        .unwrap_or_else(|_| "http://127.0.0.1:50110".into());
    let token = TokenService::from_ed25519_private_key(&key, &issuer, 60)
        .and_then(|signer| {
            signer.generate_with_ed25519(
                &subject,
                Some(DEV_APP),
                "control",
                CORE_PROJECTION_AUDIENCE,
            )
        })
        .map_err(|_| FlareError::system("invalid development control key"))?;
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
            .map_err(|_| FlareError::system("unencodable control ticket"))?,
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
