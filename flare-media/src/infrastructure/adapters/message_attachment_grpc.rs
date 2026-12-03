//! Bounded authoritative read under the original verified identity. User reads
//! keep participation/history checks; Staff inspection uses Reader's admin query
//! with the exact signed messages:read permission, never an impersonated User.
use crate::domain::ports::MessageAttachmentReader;
use flare_grpc_proto::storage::{
    QueryMessagesBySeqRequest, storage_reader_service_client::StorageReaderServiceClient,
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

    /// Staff inspection: Reader's admin search after the `core:messages:read` check.
    async fn read_as_staff(
        &self,
        ctx: &Context,
        conversation_id: &str,
        message_seq: i64,
    ) -> Result<Option<flare_proto::common::Message>> {
        let call = async {
            use flare_proto::common::{FilterExpression, FilterOperator, Pagination};
            let mut request =
                tonic::Request::new(flare_grpc_proto::storage::SearchMessagesRequest {
                    filters: [
                        ("conversation_id", conversation_id.to_owned()),
                        ("after_seq", (message_seq - 1).to_string()),
                        ("before_seq", (message_seq + 1).to_string()),
                    ]
                    .into_iter()
                    .map(|(field, value)| FilterExpression {
                        field: field.into(),
                        op: FilterOperator::Eq as i32,
                        values: vec![value],
                    })
                    .collect(),
                    pagination: Some(Pagination {
                        limit: 1,
                        ..Default::default()
                    }),
                    // Admin search otherwise defaults to the last 7 days.
                    // The exact conversation/sequence index is authoritative
                    // for older persisted attachments too; epoch + 1s avoids
                    // the Reader's zero-as-unspecified boundary.
                    time_range: Some(flare_proto::common::TimeRange {
                        start_time: Some(1_000),
                        end_time: None,
                    }),
                    ..Default::default()
                });
            if !flare_im_server_runtime::forward_signed_context(&mut request, ctx).unwrap_or(false)
            {
                return Err(flare_im_server_runtime::flare_err!(
                    ErrorCode::PermissionDenied,
                    "verified message reader context required"
                ));
            }
            let response = StorageReaderServiceClient::new(self.channel().await?)
                .search_messages(request)
                .await
                .map_err(|_| {
                    flare_im_server_runtime::flare_err!(
                        ErrorCode::ServiceUnavailable,
                        "message attachment reader unavailable"
                    )
                })?
                .into_inner();
            if response.messages.len() > 1 {
                return Err(flare_im_server_runtime::flare_err!(
                    ErrorCode::ServiceUnavailable,
                    "invalid message attachment reader response"
                ));
            }
            Ok(response.messages.into_iter().next())
        };
        tokio::time::timeout(Duration::from_secs(3), call)
            .await
            .map_err(|_| {
                flare_im_server_runtime::flare_err!(
                    ErrorCode::ServiceUnavailable,
                    "message attachment reader unavailable"
                )
            })?
    }

    /// User read: Reader applies participation and history checks for the signed User.
    async fn read_as_user(
        &self,
        ctx: &Context,
        conversation_id: &str,
        message_seq: i64,
    ) -> Result<Option<flare_proto::common::Message>> {
        let user = ctx.user_id().filter(|id| !id.is_empty()).ok_or_else(|| {
            flare_im_server_runtime::flare_err!(
                ErrorCode::PermissionDenied,
                "message attachment requires a User"
            )
        })?;
        let call = async {
            let mut request = tonic::Request::new(QueryMessagesBySeqRequest {
                conversation_id: conversation_id.into(),
                after_seq: message_seq - 1,
                before_seq: message_seq + 1,
                limit: 1,
                user_id: user.into(),
                include_burned_placeholder: false,
            });
            if !flare_im_server_runtime::forward_signed_context(&mut request, ctx).map_err(
                |_| {
                    flare_im_server_runtime::flare_err!(
                        ErrorCode::PermissionDenied,
                        "verified message reader context required"
                    )
                },
            )? {
                return Err(flare_im_server_runtime::flare_err!(
                    ErrorCode::PermissionDenied,
                    "verified message reader context required"
                ));
            }
            let mut client = StorageReaderServiceClient::new(self.channel().await?);
            let response = client
                .query_messages_by_seq(request)
                .await
                .map_err(|_| {
                    flare_im_server_runtime::flare_err!(
                        ErrorCode::ServiceUnavailable,
                        "message attachment reader unavailable"
                    )
                })?
                .into_inner();
            if response.messages.len() > 1 {
                return Err(flare_im_server_runtime::flare_err!(
                    ErrorCode::ServiceUnavailable,
                    "invalid message attachment reader response"
                ));
            }
            Ok(response.messages.into_iter().next())
        };
        tokio::time::timeout(Duration::from_secs(3), call)
            .await
            .map_err(|_| {
                flare_im_server_runtime::flare_err!(
                    ErrorCode::ServiceUnavailable,
                    "message attachment reader unavailable"
                )
            })?
    }
}

#[async_trait::async_trait]
impl MessageAttachmentReader for Reader {
    async fn read_visible_message(
        &self,
        ctx: &Context,
        conversation_id: &str,
        message_seq: i64,
    ) -> Result<Option<flare_proto::common::Message>> {
        if ctx.actor().is_some_and(|actor| {
            actor.actor_type == flare_im_server_runtime::context::ActorType::Staff
        }) {
            flare_im_server_runtime::require_staff_permission(ctx, "core:messages:read").map_err(
                |_| {
                    flare_im_server_runtime::flare_err!(
                        ErrorCode::PermissionDenied,
                        "message inspection permission required"
                    )
                },
            )?;
            return self.read_as_staff(ctx, conversation_id, message_seq).await;
        }
        self.read_as_user(ctx, conversation_id, message_seq).await
    }
}
