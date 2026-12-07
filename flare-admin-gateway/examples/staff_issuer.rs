//! Test issuer for the app-scoped management auth check.
use std::{fs, path::Path};

use flare_im_core_protocol_grpc::{CORE_MANAGEMENT_HTTP_AUDIENCE, CORE_MANAGEMENT_HTTP_PURPOSE};
use flare_im_server_runtime::{SignedActorType, SignedContextIdentity, SignedContextSigner};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [key_ref, kid, app] = args.as_slice() else {
        return Err("usage: staff_issuer file:/absolute/key.pem KID APP_ID".into());
    };
    let key_path = key_ref
        .strip_prefix("file:")
        .filter(|path| Path::new(path).is_absolute())
        .ok_or("expected a file:/absolute/path key reference")?;
    let signer = SignedContextSigner::from_private_key(&fs::read_to_string(key_path)?)?
        .with_kid(kid)?
        .with_scope(CORE_MANAGEMENT_HTTP_AUDIENCE, CORE_MANAGEMENT_HTTP_PURPOSE)?;
    let identity = SignedContextIdentity::new(
        SignedActorType::Staff,
        "sample-reader",
        app,
        "sample-request",
    )
    .with_staff_grant(None, Some("core:gateway:read".into()), 1);
    let token = signer.sign_http(&identity, "GET", "/api/v1/admin/auth/check")?;
    println!("x-flare-ctx: {token}");
    Ok(())
}
