use std::{
    net::IpAddr,
    path::Path,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use flare_im_core_contracts::{app::normalize_app_id, domain::app::is_valid_app_id};
use flare_im_core_protocol_grpc::control::{
    AppProjectionUpsert, AppStatus, ApplicationVerificationKey,
    RegisterApplicationVerificationKeyRequest,
    app_projection_service_client::AppProjectionServiceClient,
    application_token_projection_service_client::ApplicationTokenProjectionServiceClient,
};
use flare_im_core_service_kit::control_auth::{
    APPLICATION_TOKEN_PUBLISHER_AUDIENCE, CORE_PROJECTION_AUDIENCE,
};
use flare_im_server_runtime::{
    TokenService,
    auth::{TokenClaims, token::TOKEN_USE_CONTROL, token::application::ApplicationTokenSigner},
    error::{ErrorCode, FlareError, Result},
};
use tonic::{
    Request,
    transport::{Channel, ClientTlsConfig, Endpoint},
};
use uuid::Uuid;
use zeroize::Zeroizing;

const USAGE: &str = "Usage: flare-dev-app CAPABILITY_URL CONTROL_ISSUER CONTROL_SUBJECT \
    file:/CONTROL_KEY APP_ID APP_VERSION file:/APP_KEY APP_KID USER_ID";
const APP_ISSUER: &str = "flare-dev-app";
const APP_AUDIENCE: &str = "flare-core";
const APP_TOKEN_USE: &str = "access";
const TOKEN_TTL: usize = 300;

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args == ["--help"] {
        println!("{USAGE}");
        return Ok(());
    }
    let [
        url,
        issuer,
        subject,
        control_key,
        app,
        version,
        app_key,
        key_id,
        user,
    ] = args.as_slice()
    else {
        return Err(invalid_argument(USAGE));
    };
    if !is_valid_app_id(app) || normalize_app_id(app) != *app {
        return Err(invalid_argument("invalid application id"));
    }
    if user.is_empty()
        || user.len() > 128
        || user.trim() != user
        || user.chars().any(char::is_control)
    {
        return Err(invalid_argument("invalid user id"));
    }
    let version = version
        .parse::<u64>()
        .map_err(|_| invalid_argument("invalid application version"))?;
    if version == 0 || i64::try_from(version).is_err() {
        return Err(invalid_argument("application version out of range"));
    }
    let control = TokenService::from_ed25519_private_key(&read_key(control_key)?, issuer, 60)
        .map_err(|_| invalid_argument("invalid control signing key"))?;
    let signer = ApplicationTokenSigner::new(&read_key(app_key)?, key_id)
        .map_err(|_| invalid_argument("invalid application signing key or key id"))?;
    let channel = connect(url).await?;

    let projection = AppProjectionUpsert {
        app_id: app.clone(),
        name: app.clone(),
        status: AppStatus::Active as i32,
        version,
        ..Default::default()
    };
    let ack = AppProjectionServiceClient::new(channel.clone())
        .upsert_app(ticket(
            &control,
            subject,
            app,
            CORE_PROJECTION_AUDIENCE,
            projection,
        )?)
        .await
        .map_err(|status| FlareError::system(format!("UpsertApp failed: {}", status.code())))?
        .into_inner();
    if ack.current_version != version {
        return Err(FlareError::system(format!(
            "application projection is at version {}, requested {version}",
            ack.current_version
        )));
    }
    eprintln!(
        "Application {app} projected at version {version} (accepted={})",
        ack.accepted
    );

    let registration = RegisterApplicationVerificationKeyRequest {
        key: Some(ApplicationVerificationKey {
            app_id: app.clone(),
            issuer: APP_ISSUER.into(),
            audience: APP_AUDIENCE.into(),
            token_use: APP_TOKEN_USE.into(),
            key_id: key_id.clone(),
            ed25519_public_key: signer.public_key().into(),
        }),
    };
    let ack = ApplicationTokenProjectionServiceClient::new(channel)
        .register_verification_key(ticket(
            &control,
            subject,
            app,
            APPLICATION_TOKEN_PUBLISHER_AUDIENCE,
            registration,
        )?)
        .await
        .map_err(|status| {
            FlareError::system(format!("RegisterVerificationKey failed: {}", status.code()))
        })?
        .into_inner();
    if !ack.accepted {
        return Err(FlareError::system(
            "application verification key was not accepted",
        ));
    }
    eprintln!(
        "Verification key {key_id} registered at material version {}",
        ack.current_version
    );
    println!("{}", issue_token(&signer, app, user)?);
    Ok(())
}

fn invalid_argument(reason: &str) -> FlareError {
    FlareError::localized(ErrorCode::InvalidParameter, reason)
}

fn read_key(reference: &str) -> Result<Zeroizing<String>> {
    let path = reference
        .strip_prefix("file:")
        .filter(|path| Path::new(path).is_absolute())
        .ok_or_else(|| invalid_argument("private keys require file:/absolute/path references"))?;
    Ok(Zeroizing::new(std::fs::read_to_string(path).map_err(
        |_| FlareError::io("cannot read signing key file"),
    )?))
}

async fn connect(url: &str) -> Result<Channel> {
    let endpoint = Endpoint::from_shared(url.to_owned())
        .map_err(|_| invalid_argument("invalid Capability endpoint"))?
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(10));
    let endpoint = match endpoint.uri().scheme_str() {
        Some("https") => endpoint.tls_config(ClientTlsConfig::new().with_native_roots())?,
        Some("http")
            if endpoint.uri().host().is_some_and(|host| {
                host.trim_matches(['[', ']'])
                    .parse::<IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
            }) =>
        {
            endpoint
        }
        _ => {
            return Err(invalid_argument(
                "Capability requires HTTPS or a loopback HTTP address",
            ));
        }
    };
    endpoint
        .connect()
        .await
        .map_err(|_| FlareError::connection_failed("Capability unreachable"))
}

fn ticket<T>(
    signer: &TokenService,
    subject: &str,
    app: &str,
    audience: &str,
    body: T,
) -> Result<Request<T>> {
    let token = signer
        .generate_with_ed25519(subject, Some(app), TOKEN_USE_CONTROL, audience)
        .map_err(|_| FlareError::system("cannot sign control-plane ticket"))?;
    let mut authorization: tonic::metadata::MetadataValue<_> = format!("Bearer {token}")
        .parse()
        .map_err(|_| FlareError::system("invalid signed ticket metadata"))?;
    authorization.set_sensitive(true);
    let mut request = Request::new(body);
    request
        .metadata_mut()
        .insert("authorization", authorization);
    Ok(request)
}

fn issue_token(signer: &ApplicationTokenSigner, app: &str, user: &str) -> Result<String> {
    let now = usize::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| FlareError::system("system time precedes the Unix epoch"))?
            .as_secs(),
    )?;
    signer
        .sign(
            TokenClaims {
                sub: user.into(),
                iss: APP_ISSUER.into(),
                iat: now,
                exp: now + TOKEN_TTL,
                jti: Uuid::new_v4().to_string(),
                device_id: Some("dev-device".into()),
                app_id: Some(app.into()),
                token_use: Some(APP_TOKEN_USE.into()),
            },
            APP_AUDIENCE,
            &Uuid::new_v4().to_string(),
        )
        .map_err(|_| FlareError::system("cannot sign application token"))
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn rejects_cleartext_control_plane_beyond_loopback() {
        let error = super::connect("http://192.0.2.10:50110").await.unwrap_err();
        assert_eq!(
            error.reason(),
            "Capability requires HTTPS or a loopback HTTP address"
        );
    }
}
