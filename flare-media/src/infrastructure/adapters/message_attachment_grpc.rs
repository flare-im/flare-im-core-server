//! Bounded attachment authorization lookup as the original employee or user.
use crate::domain::ports::MessageAttachmentReader;
use flare_im_core_protocol::common::Message;
use flare_im_core_protocol_grpc::storage::{
    GetMessageRequest, QueryMessagesBySeqRequest,
    storage_reader_service_client::StorageReaderServiceClient,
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

fn unavailable() -> flare_im_server_runtime::error::FlareError {
    flare_im_server_runtime::flare_err!(
        ErrorCode::ServiceUnavailable,
        "message attachment reader unavailable"
    )
}

/// The request carries the caller's verified context unchanged; without one nothing is asked.
fn signed<T>(ctx: &Context, message: T) -> Result<tonic::Request<T>> {
    let mut request = tonic::Request::new(message);
    if !flare_im_server_runtime::forward_signed_context(&mut request, ctx).unwrap_or(false) {
        return Err(flare_im_server_runtime::flare_err!(
            ErrorCode::PermissionDenied,
            "verified message reader context required"
        ));
    }
    Ok(request)
}

fn refused(status: tonic::Status) -> flare_im_server_runtime::error::FlareError {
    if status.code() == tonic::Code::PermissionDenied {
        flare_im_server_runtime::flare_err!(
            ErrorCode::PermissionDenied,
            "message attachment is not readable"
        )
    } else {
        unavailable()
    }
}

async fn bounded<T>(call: impl std::future::Future<Output = Result<T>>) -> Result<T> {
    tokio::time::timeout(Duration::from_secs(3), call)
        .await
        .map_err(|_| unavailable())?
}

#[async_trait::async_trait]
impl MessageAttachmentReader for Reader {
    async fn read_staff_message(&self, ctx: &Context, message_id: &str) -> Result<Option<Message>> {
        bounded(async {
            let request = signed(
                ctx,
                GetMessageRequest {
                    message_id: message_id.to_owned(),
                },
            )?;
            match StorageReaderServiceClient::new(self.channel().await?)
                .get_message(request)
                .await
            {
                Ok(response) => Ok(response.into_inner().message),
                Err(status) if status.code() == tonic::Code::NotFound => Ok(None),
                Err(status) => Err(refused(status)),
            }
        })
        .await
    }

    async fn read_visible_message(
        &self,
        ctx: &Context,
        conversation_id: &str,
        seq: i64,
    ) -> Result<Option<Message>> {
        bounded(async {
            // An empty `user_id` binds to the signed user, so the reader applies that user's
            // participant row, history floor and visibility, and reads PostgreSQL directly.
            let request = signed(
                ctx,
                QueryMessagesBySeqRequest {
                    conversation_id: conversation_id.to_owned(),
                    after_seq: seq.saturating_sub(1),
                    before_seq: seq.saturating_add(1),
                    limit: 1,
                    user_id: String::new(),
                    include_burned_placeholder: false,
                },
            )?;
            let messages = StorageReaderServiceClient::new(self.channel().await?)
                .query_messages_by_seq(request)
                .await
                .map_err(refused)?
                .into_inner()
                .messages;
            Ok(messages.into_iter().find(|message| {
                i64::try_from(message.conversation_seq) == Ok(seq)
                    && message.conversation_id == conversation_id
            }))
        })
        .await
    }
}
