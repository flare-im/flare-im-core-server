//! Register a signed smoke release using the same staff RPCs as an operator.

use std::{collections::BTreeMap, time::Duration};

use flare_im_core_capability_core::plugin::{
    PluginManifest,
    package::{PackageContents, PackageSignature, write_package},
    runtime::digest_bytes,
};
use flare_im_core_protocol_grpc::{
    capability::{
        PluginPackageReference, PutRegistryConfigRequest, RegisterPluginPackageRequest,
        RegisterRegistryDeploymentRequest, SetRegistryVersionStateRequest,
        plugin_package_admin_service_client::PluginPackageAdminServiceClient,
        plugin_registry_admin_service_client::PluginRegistryAdminServiceClient,
    },
    flare::gateway::v1::JsonValue,
};
use flare_im_server_runtime::{
    SignedActorType, SignedContextIdentity, SignedContextSigner,
    auth::management::permission::{PLUGINS_DEPLOYMENT_WRITE, PLUGINS_WRITE},
    grpc::client::set_signed_context_token,
};
use sha2::{Digest, Sha256};
use tonic::{Request, transport::Endpoint};

use super::{Options, Result, binding_id, read_key, request_id};

pub(super) async fn register(options: &Options) -> Result<()> {
    let manifest_json = std::fs::read(options.get("manifest")?)?;
    let manifest = PluginManifest::from_json(&manifest_json)?;
    let manifest_digest = digest_bytes(&manifest_json);
    let (signer, _) = SignedContextSigner::local_pair(
        &read_key(options.get("registry-key")?)?,
        flare_im_server_runtime::auth::kid::ADMIN_GATEWAY,
    )?;
    let channel = Endpoint::from_shared(options.get("capability")?.to_owned())?
        .timeout(Duration::from_secs(30))
        .connect()
        .await?;
    let mut packages = PluginPackageAdminServiceClient::new(channel.clone());
    let bytes = write_package(&PackageContents {
        manifest_json: &manifest_json,
        signature: &PackageSignature {
            key_id: options.get("publisher-kid")?.into(),
            signature: read_key(options.get("signature")?)?,
        },
        assets: &BTreeMap::new(),
        readme: None,
        changelog: None,
    })?;
    let package = PluginPackageReference {
        sha256: hex::encode(Sha256::digest(&bytes)),
        size_bytes: bytes.len().try_into()?,
    };
    let upload = packages
        .prepare_upload(staff_request(
            &signer,
            "",
            PLUGINS_DEPLOYMENT_WRITE,
            package.clone(),
        )?)
        .await?
        .into_inner();
    upload_package(upload, options.get("staging")?, bytes).await?;
    let registered = packages
        .register_package(staff_request(
            &signer,
            "",
            PLUGINS_DEPLOYMENT_WRITE,
            RegisterPluginPackageRequest {
                package: Some(package),
                ..Default::default()
            },
        )?)
        .await?
        .into_inner();
    if registered.manifest_digest != manifest_digest {
        return Err("registered package does not match the signed manifest".into());
    }
    let mut registry = PluginRegistryAdminServiceClient::new(channel);
    registry
        .set_version_state(staff_request(
            &signer,
            "",
            PLUGINS_DEPLOYMENT_WRITE,
            SetRegistryVersionStateRequest {
                plugin_id: manifest.plugin_id.clone(),
                version: manifest.version.clone(),
                published: Some(true),
                ..Default::default()
            },
        )?)
        .await?;
    registry
        .register_deployment(staff_request(
            &signer,
            "",
            PLUGINS_DEPLOYMENT_WRITE,
            RegisterRegistryDeploymentRequest {
                deployment_id: options.get("deployment")?.into(),
                plugin_id: manifest.plugin_id.clone(),
                plugin_version: manifest.version.clone(),
                grpc_authority: options.get("address")?.into(),
            },
        )?)
        .await?;
    registry
        .put_config(staff_request(
            &signer,
            options.get("app")?,
            PLUGINS_WRITE,
            PutRegistryConfigRequest {
                binding_id: binding_id(&manifest.plugin_id),
                plugin_id: manifest.plugin_id,
                plugin_version: manifest.version,
                manifest_digest,
                revision: "1".into(),
                enabled: Some(true),
                configured: Some(true),
                configuration: Some(JsonValue {
                    utf8: b"{}".to_vec(),
                }),
            },
        )?)
        .await?;
    Ok(())
}

async fn upload_package(
    upload: flare_im_core_protocol_grpc::capability::PluginPackageUpload,
    staging: &str,
    bytes: Vec<u8>,
) -> Result<()> {
    let url = reqwest::Url::parse(&upload.url)?;
    if url.origin() != reqwest::Url::parse(staging)?.origin() {
        return Err("package upload points outside the smoke staging origin".into());
    }
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(10))
        .build()?;
    let mut request = client.put(url).body(bytes);
    for (key, value) in upload.headers {
        request = request.header(key, value);
    }
    request
        .send()
        .await
        .map_err(reqwest::Error::without_url)?
        .error_for_status()
        .map_err(reqwest::Error::without_url)?;
    Ok(())
}

fn staff_request<T>(
    signer: &SignedContextSigner,
    app: &str,
    permission: &str,
    body: T,
) -> Result<Request<T>> {
    let id = request_id();
    let identity = SignedContextIdentity::new(SignedActorType::Staff, "plugin-smoke", app, &id)
        .with_staff_grant(None, Some(permission.into()), 1)
        .with_reason("Provision the disposable plugin lifecycle smoke fixture");
    let mut request = Request::new(body);
    set_signed_context_token(&mut request, &signer.sign(&identity)?)?;
    request
        .metadata_mut()
        .insert("idempotency-key", id.parse()?);
    Ok(request)
}
