//! `PluginRuntime` over gRPC: `Inspect` needs no credential, `ApplyApp` carries Core's ticket.
use std::time::Duration;

use flare_im_core_capability_core::plugin::data::{DataRequest, OPERATION as DATA_OPERATION};
use flare_im_core_capability_core::plugin::invocation::PLUGIN_CALL_HEADER;
use flare_im_core_protocol_grpc::capability::{
    GenericRequest, PluginAppState, PluginRuntimeInspectRequest,
    extension_plugin_service_client::ExtensionPluginServiceClient,
    plugin_runtime_service_client::PluginRuntimeServiceClient,
};
use serde_json::Value;
use tonic::metadata::MetadataValue;
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Request, Status};

use crate::domain::aggregate::plugin::reconcile::bounded_reason;
use crate::domain::aggregate::plugin::{AppDelivery, PluginDeploymentRecord};
use crate::domain::ports::plugin_runtime::{
    PluginRuntimeGateway, RuntimeAck, RuntimeFailure, RuntimeInspection,
};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const INSPECT_TIMEOUT: Duration = Duration::from_secs(4);
/// The host gives configuration validation 2 seconds of this.
const APPLY_TIMEOUT: Duration = Duration::from_secs(6);
/// An export or a snapshot writes its artifact before answering.
const DATA_TIMEOUT: Duration = Duration::from_secs(20);
const MAX_ANSWER_BYTES: usize = 128 * 1024;

#[derive(Debug, Default, Clone, Copy)]
pub struct GrpcPluginRuntime;

/// A host answer: refusals keep the plugin's own message, unknown outcomes stay retryable.
fn failure(status: Status) -> RuntimeFailure {
    match status.code() {
        Code::InvalidArgument
        | Code::FailedPrecondition
        | Code::PermissionDenied
        | Code::Unauthenticated
        | Code::OutOfRange
        | Code::AlreadyExists
        | Code::Unimplemented
        | Code::Internal => RuntimeFailure::Refused(bounded_reason(&format!(
            "{:?}: {}",
            status.code(),
            status.message()
        ))),
        _ => RuntimeFailure::Unavailable,
    }
}

async fn channel(
    deployment: &PluginDeploymentRecord,
    timeout: Duration,
) -> Result<Channel, RuntimeFailure> {
    let authority = deployment
        .serving_authority()
        .ok_or(RuntimeFailure::Unavailable)?;
    Endpoint::from_shared(authority.to_owned())
        .map_err(|_| RuntimeFailure::Refused("invalid plugin deployment address".into()))?
        .connect_timeout(CONNECT_TIMEOUT)
        .timeout(timeout)
        .connect()
        .await
        .map_err(|_| RuntimeFailure::Unavailable)
}

async fn client(
    deployment: &PluginDeploymentRecord,
    timeout: Duration,
) -> Result<PluginRuntimeServiceClient<Channel>, RuntimeFailure> {
    Ok(
        PluginRuntimeServiceClient::new(channel(deployment, timeout).await?)
            .max_decoding_message_size(MAX_ANSWER_BYTES),
    )
}

#[async_trait::async_trait]
impl PluginRuntimeGateway for GrpcPluginRuntime {
    async fn inspect(
        &self,
        deployment: &PluginDeploymentRecord,
    ) -> Result<RuntimeInspection, RuntimeFailure> {
        let call = async {
            let answer = client(deployment, INSPECT_TIMEOUT)
                .await?
                .inspect(PluginRuntimeInspectRequest {})
                .await
                .map_err(failure)?
                .into_inner();
            Ok(RuntimeInspection {
                deployment_id: answer.deployment_id,
                plugin_id: answer.plugin_id,
                plugin_version: answer.plugin_version,
                manifest_digest: answer.manifest_digest,
                artifact_digest: answer.artifact_digest,
                ready: answer.ready,
                draining: answer.draining,
                protocols: answer.protocols,
            })
        };
        tokio::time::timeout(INSPECT_TIMEOUT, call)
            .await
            .map_err(|_| RuntimeFailure::Unavailable)?
    }

    async fn apply(
        &self,
        deployment: &PluginDeploymentRecord,
        delivery: &AppDelivery,
        ticket: &str,
    ) -> Result<RuntimeAck, RuntimeFailure> {
        let mut request = Request::new(PluginAppState {
            tenant_id: delivery.tenant_id.clone(),
            deployment_id: delivery.deployment_id.clone(),
            app_id: delivery.app_id.clone(),
            grant_id: delivery.grant_id.clone(),
            revision: delivery.revision,
            manifest_digest: delivery.manifest_digest.clone(),
            configuration_json: serde_json::to_vec(&delivery.configuration)
                .map_err(|_| RuntimeFailure::Unavailable)?,
            configuration_digest: delivery.configuration_digest.clone(),
            enabled: delivery.enabled,
            valid_until_ms: delivery.valid_until_ms,
            validate_configuration: delivery.validate_configuration,
            approved_operations: delivery.approved_operations.clone(),
            permissions: delivery.permissions.clone(),
            data_scopes: delivery.data_scopes.clone(),
        });
        let mut credential =
            MetadataValue::try_from(ticket).map_err(|_| RuntimeFailure::Unavailable)?;
        credential.set_sensitive(true);
        request
            .metadata_mut()
            .insert(PLUGIN_CALL_HEADER, credential);
        let call = async {
            let answer = client(deployment, APPLY_TIMEOUT)
                .await?
                .apply_app(request)
                .await
                .map_err(failure)?
                .into_inner();
            Ok(RuntimeAck {
                revision: answer.revision,
                configuration_digest: answer.configuration_digest,
                enabled: answer.enabled,
            })
        };
        tokio::time::timeout(APPLY_TIMEOUT, call)
            .await
            .map_err(|_| RuntimeFailure::Unavailable)?
    }

    async fn data(
        &self,
        deployment: &PluginDeploymentRecord,
        request: &DataRequest,
        ticket: &str,
    ) -> Result<Value, RuntimeFailure> {
        let mut call = Request::new(GenericRequest {
            operation: DATA_OPERATION.to_owned(),
            request_id: request.job_id.clone(),
            payload: Some(prost_types::Any {
                type_url: "type.googleapis.com/flare.capability.v1.PayloadJson".to_owned(),
                value: serde_json::to_vec(request).map_err(|_| RuntimeFailure::Unavailable)?,
            }),
            ..Default::default()
        });
        let mut credential =
            MetadataValue::try_from(ticket).map_err(|_| RuntimeFailure::Unavailable)?;
        credential.set_sensitive(true);
        call.metadata_mut().insert(PLUGIN_CALL_HEADER, credential);
        let exchange = async {
            let answer =
                ExtensionPluginServiceClient::new(channel(deployment, DATA_TIMEOUT).await?)
                    .max_decoding_message_size(MAX_ANSWER_BYTES)
                    .call(call)
                    .await
                    .map_err(failure)?
                    .into_inner();
            if !answer.ok || answer.request_id != request.job_id {
                return Err(RuntimeFailure::Refused(bounded_reason(&answer.error_code)));
            }
            serde_json::from_slice(&answer.payload.ok_or(RuntimeFailure::Unavailable)?.value)
                .map_err(|_| RuntimeFailure::Unavailable)
        };
        tokio::time::timeout(DATA_TIMEOUT, exchange)
            .await
            .map_err(|_| RuntimeFailure::Unavailable)?
    }
}
