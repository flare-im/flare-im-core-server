//! Bounded attachment authorization lookup as the original employee.
use crate::domain::ports::MessageAttachmentReader;
use flare_im_core_protocol_grpc::storage::{
    GetMessageRequest, storage_reader_service_client::StorageReaderServiceClient,
};
use flare_im_core_service_kit::ServiceClient;
use flare_im_server_runtime::{
    context::Context,
    error::{ErrorCode, Result},
};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tonic::transport::Channel;

enum Target {
    Static(Channel),
    Discovery(
        String,
        Box<Mutex<ServiceClient>>,
        Arc<flare_im_core_service_kit::discovery::GrpcChannelResolver>,
    ),
}
pub struct Reader {
    target: Target,
}

impl Reader {
    /// Storage Reader from the static address book (`registry.static.core.storage_reader`) in
    /// static mode, otherwise from discovery.
    pub async fn connect(
        channels: Arc<flare_im_core_service_kit::discovery::GrpcChannelResolver>,
        registry: &impl flare_im_core_service_kit::discovery::RegistryView,
    ) -> Result<Arc<Self>> {
        const STORAGE_READER: &str = "flare-storage-reader";
        let invalid = || {
            flare_im_server_runtime::flare_err!(
                ErrorCode::ConfigurationError,
                "invalid Media Storage Reader endpoint"
            )
        };
        let target = if registry.static_mode() {
            let url = registry.static_endpoint(STORAGE_READER)?;
            Target::Static(
                flare_im_core_service_kit::discovery::connect_static_channel_lazy(&url)
                    .map_err(|_| invalid())?,
            )
        } else {
            let discover = flare_im_core_service_kit::discovery::create_discover_from_config(
                channels.consul(),
                registry,
                STORAGE_READER,
            )
            .await
            .ok()
            .flatten()
            .ok_or_else(|| {
                flare_im_server_runtime::flare_err!(
                    ErrorCode::ConfigurationError,
                    "Media Storage Reader discovery unavailable"
                )
            })?;
            Target::Discovery(
                STORAGE_READER.to_string(),
                Box::new(Mutex::new(ServiceClient::new(discover))),
                channels,
            )
        };
        Ok(Arc::new(Self { target }))
    }
    async fn channel(&self) -> Result<Channel> {
        match &self.target {
            Target::Static(channel) => Ok(channel.clone()),
            Target::Discovery(name, client, channels) => {
                let mut client = client.lock().await;
                channels
                    .discovered_channel_with_timeout(name, &mut client)
                    .await
                    .map_err(|_| {
                        flare_im_server_runtime::flare_err!(
                            ErrorCode::ServiceUnavailable,
                            "message attachment reader unavailable"
                        )
                    })
            }
        }
    }
}

#[async_trait::async_trait]
impl MessageAttachmentReader for Reader {
    async fn read_staff_message(
        &self,
        ctx: &Context,
        message_id: &str,
    ) -> Result<Option<flare_im_core_protocol_grpc_types::common::Message>> {
        let unavailable = || {
            flare_im_server_runtime::flare_err!(
                ErrorCode::ServiceUnavailable,
                "message attachment reader unavailable"
            )
        };
        let call = async {
            let mut request = tonic::Request::new(GetMessageRequest {
                message_id: message_id.to_owned(),
            });
            if !flare_im_server_runtime::forward_signed_context(&mut request, ctx).unwrap_or(false)
            {
                return Err(flare_im_server_runtime::flare_err!(
                    ErrorCode::PermissionDenied,
                    "verified message reader context required"
                ));
            }
            match StorageReaderServiceClient::new(self.channel().await?)
                .get_message(request)
                .await
            {
                Ok(response) => Ok(response.into_inner().message),
                Err(status) if status.code() == tonic::Code::NotFound => Ok(None),
                Err(status) if status.code() == tonic::Code::PermissionDenied => {
                    Err(flare_im_server_runtime::flare_err!(
                        ErrorCode::PermissionDenied,
                        "message attachment is not readable"
                    ))
                }
                Err(_) => Err(unavailable()),
            }
        };
        tokio::time::timeout(Duration::from_secs(3), call)
            .await
            .map_err(|_| unavailable())?
    }
}
