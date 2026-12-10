//! [`PluginEventDeliveryPort`] over gRPC: one `ExtensionPluginService.Call` with the event JSON as
//! `PayloadJson` and the event ticket in `x-flare-plugin-call`.

use std::time::Duration;

use flare_im_core_capability_core::plugin::event::MAX_EVENT_BYTES;
use flare_im_core_capability_core::plugin::invocation::PLUGIN_CALL_HEADER;
use flare_im_core_protocol_grpc::capability::GenericRequest;
use flare_im_core_protocol_grpc::capability::extension_plugin_service_client::ExtensionPluginServiceClient;
use flare_im_core_service_kit::discovery::PluginChannels;

use crate::domain::ports::capability::{
    PluginEventDelivery, PluginEventDeliveryError, PluginEventDeliveryPort,
};

/// Delivers events over the process's plugin channel resolver, the same pool TLS as invocation.
pub struct PluginEventGrpcAdapter {
    pub channels: std::sync::Arc<PluginChannels>,
}

#[cfg(test)]
impl PluginEventGrpcAdapter {
    pub(crate) fn plaintext_loopback_fixture() -> Self {
        Self {
            channels: std::sync::Arc::new(PluginChannels::new(None, true)),
        }
    }
}

#[async_trait::async_trait]
impl PluginEventDeliveryPort for PluginEventGrpcAdapter {
    async fn deliver(
        &self,
        delivery: PluginEventDelivery<'_>,
        timeout: Duration,
    ) -> Result<(), PluginEventDeliveryError> {
        tokio::time::timeout(timeout, async {
            let channel = self
                .channels
                .resolve(delivery.grpc_authority)
                .map_err(|_| PluginEventDeliveryError::Unavailable)?;
            let mut client = ExtensionPluginServiceClient::new(channel)
                .max_encoding_message_size(MAX_EVENT_BYTES + 4096)
                .max_decoding_message_size(8192);
            let mut request = tonic::Request::new(GenericRequest {
                operation: delivery.operation.to_string(),
                request_id: delivery.event_id.to_string(),
                payload: Some(prost_types::Any {
                    type_url: "type.googleapis.com/flare.capability.v1.PayloadJson".into(),
                    value: delivery.body,
                }),
                ..Default::default()
            });
            request.metadata_mut().insert(
                PLUGIN_CALL_HEADER,
                delivery
                    .ticket
                    .parse()
                    .map_err(|_| PluginEventDeliveryError::InvalidTicket)?,
            );
            let response = client
                .call(request)
                .await
                .map_err(|_| PluginEventDeliveryError::CallFailed)?
                .into_inner();
            if !response.ok || response.request_id != delivery.event_id {
                return Err(PluginEventDeliveryError::NotAcknowledged);
            }
            Ok(())
        })
        .await
        .map_err(|_| PluginEventDeliveryError::Deadline)?
    }
}
