//! Public IM APIs plus an internal business-layer adapter. Core links no business-layer crate.
use crate::domain::capability::{CapabilityError, Result};
use crate::domain::repository::resource_access::{ResourceAccessBackend, ResourceActor};
use crate::infrastructure::capability::plugin_channel::resolve_plugin_channel;
use flare_grpc_proto::capability::{
    GenericRequest, plugin_resource_backend_service_client::PluginResourceBackendServiceClient,
};
use flare_grpc_proto::conversation::{
    GetConversationDetailRequest, ListConversationParticipantsRequest,
    conversation_read_service_client::ConversationReadServiceClient,
};
use flare_im_core_capability_core::plugin::resource::*;
use flare_im_server_runtime::{
    SignedActorType, SignedContextIdentity, SignedContextSigner, set_signed_context_token,
};
use serde_json::Value;
use std::sync::Arc;

#[cfg(test)]
#[path = "resource_access_tests.rs"]
mod tests;

/// Decoding bound of an IM read. Participants arrive with attributes the plugin
/// views drop, so a page of [`MAX_PARTICIPANTS_PAGE`] needs more than the
/// plugin-facing [`MAX_RESOURCE_BYTES`].
const IM_RESPONSE_BYTES: usize = 8 * MAX_RESOURCE_BYTES;
/// `ListConversationParticipantsRequest.ext` key of Conversation's member lookup by id
/// (`flare-conversation` `PARTICIPANT_MEMBERSHIP_EXT_KEY`): comma-separated user ids,
/// answered with the members among them in one page. A member is a participant who has
/// not left; one who hid the conversation from their own list still is, so an operation a
/// plugin gates on membership does not turn them away.
const PARTICIPANT_MEMBERSHIP_EXT_KEY: &str = "member_ids";
/// `ListConversationParticipantsRequest.ext` key asking Conversation's participant pages
/// for the same member scope (`flare-conversation` `PARTICIPANT_MEMBERS_SCOPE_EXT_KEY`);
/// without it Conversation pages only members who have not hidden the conversation.
const PARTICIPANT_MEMBERS_SCOPE_EXT_KEY: &str = "members";
/// Pages a members check may walk when Conversation ignores the lookup key and
/// pages every participant instead (an older Conversation during a rollout):
/// 200 000 members at [`MAX_PARTICIPANTS_PAGE`]. Past it the check is denied
/// rather than answered from a partial list.
const MAX_MEMBERS_CHECK_PAGES: usize = 400;

pub struct GrpcResourceAccess {
    pub conversation_authority: String,
    pub resource_authorities: ResourceAuthorities,
    pub signer: Arc<SignedContextSigner>,
}

/// Business resource authorities by namespace (`FLARE_CORE_PLUGIN_RESOURCE_AUTHORITIES`,
/// `<namespace>=<grpc authority>` pairs separated by commas, e.g. `im.group=http://group:50061`).
/// Core knows no business resource: a business read goes to the authority of the longest
/// registered namespace its capability id lies in, and to nothing when none is registered.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResourceAuthorities(Vec<(String, String)>);
impl ResourceAuthorities {
    /// Refuses a namespace Core reserves or serves itself ([`valid_authority_namespace`]), a
    /// namespace listed twice and an authority that is not a gRPC endpoint.
    pub fn parse(raw: &str) -> std::result::Result<Self, String> {
        let mut entries: Vec<(String, String)> = Vec::new();
        for entry in raw
            .split(',')
            .map(str::trim)
            .filter(|entry| !entry.is_empty())
        {
            let (namespace, authority) =
                entry
                    .split_once('=')
                    .map(|(n, a)| (n.trim(), a.trim()))
                    .ok_or_else(|| format!("resource authority entry without '=': {entry}"))?;
            if !valid_authority_namespace(namespace) {
                return Err(format!("invalid resource authority namespace: {namespace}"));
            }
            if !flare_im_core_capability_core::plugin::runtime::valid_grpc_authority(authority) {
                return Err(format!("invalid resource authority for {namespace}"));
            }
            if entries.iter().any(|(listed, _)| listed == namespace) {
                return Err(format!(
                    "resource authority namespace listed twice: {namespace}"
                ));
            }
            entries.push((namespace.to_owned(), authority.to_owned()));
        }
        Ok(Self(entries))
    }
    /// The authority serving `capability`, if a registered namespace holds it.
    pub fn route(&self, capability: &ResourceCapability) -> Option<&str> {
        self.0
            .iter()
            .filter(|(namespace, _)| capability.in_namespace(namespace))
            .max_by_key(|(namespace, _)| namespace.len())
            .map(|(_, authority)| authority.as_str())
    }
}
fn denied<T>(_: T) -> CapabilityError {
    CapabilityError::PolicyDenied("resource unavailable or access denied".into())
}
fn dependency_unavailable<T>(_: T) -> CapabilityError {
    tracing::warn!(stage = "channel", "plugin resource dependency unavailable");
    CapabilityError::System("resource dependency unavailable".into())
}
/// A transient dependency failure is still fail-closed, but must not tell a
/// member they left the conversation. Never expose the upstream status text.
fn resource_status(operation: &'static str, status: tonic::Status) -> CapabilityError {
    match status.code() {
        tonic::Code::DeadlineExceeded => {
            tracing::warn!(operation, code = ?status.code(), "plugin resource dependency unavailable");
            CapabilityError::Timeout("resource dependency deadline exceeded".into())
        }
        tonic::Code::Unavailable | tonic::Code::ResourceExhausted => {
            tracing::warn!(operation, code = ?status.code(), "plugin resource dependency unavailable");
            CapabilityError::System("resource dependency unavailable".into())
        }
        _ => denied(()),
    }
}
/// Actor id of the reads Capability makes as itself (no user), e.g. for a plugin runtime credential.
pub const CAPABILITY_SERVICE_ACTOR: &str = "flare-capability";

impl GrpcResourceAccess {
    fn request<T>(&self, actor: &ResourceActor, body: T) -> Result<tonic::Request<T>> {
        self.signed(
            &SignedContextIdentity::new(
                SignedActorType::User,
                &actor.user_id,
                &actor.tenant_id,
                &actor.request_id,
            ),
            body,
        )
    }
    fn signed<T>(&self, identity: &SignedContextIdentity, body: T) -> Result<tonic::Request<T>> {
        let token = self.signer.sign(identity).map_err(denied)?;
        let mut request = tonic::Request::new(body);
        set_signed_context_token(&mut request, &token).map_err(denied)?;
        Ok(request)
    }
}
/// The offset a participants cursor names: empty is the first page.
fn participant_offset(cursor: &str) -> Result<u64> {
    if cursor.is_empty() {
        return Ok(0);
    }
    // Digits only (validated); 128 of them can still overflow.
    cursor.parse::<u64>().map_err(denied)
}
impl GrpcResourceAccess {
    /// Which of `user_ids` are members of the ticket's conversation (not left; hiding the
    /// conversation does not matter).
    /// Conversation answers the lookup key in one page; an older Conversation
    /// pages every participant, which is walked until each id is found or the
    /// list ends, so the answer is the same either way.
    async fn active_members(
        &self,
        im: &mut ConversationReadServiceClient<tonic::transport::Channel>,
        identity: &SignedContextIdentity,
        conversation_id: &str,
        user_ids: &[String],
    ) -> Result<std::collections::BTreeSet<String>> {
        let wanted: std::collections::BTreeSet<&str> =
            user_ids.iter().map(String::as_str).collect();
        let mut found = std::collections::BTreeSet::new();
        let mut cursor = String::new();
        for _ in 0..MAX_MEMBERS_CHECK_PAGES {
            let page = im
                .list_conversation_participants(
                    self.signed(
                        identity,
                        ListConversationParticipantsRequest {
                            conversation_id: conversation_id.to_owned(),
                            cursor: cursor.clone(),
                            limit: MAX_PARTICIPANTS_PAGE as i32,
                            include_removed: false,
                            ext: [
                                ("skip_meta".to_string(), "1".to_string()),
                                (
                                    PARTICIPANT_MEMBERS_SCOPE_EXT_KEY.to_string(),
                                    "1".to_string(),
                                ),
                                (
                                    PARTICIPANT_MEMBERSHIP_EXT_KEY.to_string(),
                                    user_ids.join(","),
                                ),
                            ]
                            .into(),
                        },
                    )?,
                )
                .await
                .map_err(|status| resource_status("conversation_participants", status))?
                .into_inner();
            if page.conversation_id != conversation_id
                || page.participants.len() > MAX_PARTICIPANTS_PAGE as usize
            {
                return Err(denied(()));
            }
            found.extend(
                page.participants
                    .into_iter()
                    .map(|p| p.user_id)
                    .filter(|id| wanted.contains(id.as_str())),
            );
            if !page.has_more || found.len() == wanted.len() {
                return Ok(found);
            }
            if page.next_cursor.is_empty() || page.next_cursor == cursor {
                return Err(denied(()));
            }
            cursor = page.next_cursor;
        }
        Err(denied(()))
    }
}
#[async_trait::async_trait]
impl crate::domain::repository::realtime_delivery::ConversationAudience for GrpcResourceAccess {
    async fn active_members(
        &self,
        tenant_id: &str,
        conversation_id: &str,
        request_id: &str,
        limit: usize,
    ) -> Result<Option<Vec<String>>> {
        let channel = resolve_plugin_channel(&self.conversation_authority)
            .await
            .map_err(dependency_unavailable)?;
        let mut im = ConversationReadServiceClient::new(channel)
            .max_decoding_message_size(IM_RESPONSE_BYTES);
        let identity = SignedContextIdentity::new(
            SignedActorType::Service,
            CAPABILITY_SERVICE_ACTOR,
            tenant_id,
            request_id,
        );
        let mut members = Vec::new();
        let mut cursor = String::new();
        loop {
            let page = im
                .list_conversation_participants(
                    self.signed(
                        &identity,
                        ListConversationParticipantsRequest {
                            conversation_id: conversation_id.to_owned(),
                            cursor: cursor.clone(),
                            limit: MAX_PARTICIPANTS_PAGE as i32,
                            include_removed: false,
                            ext: [
                                ("skip_meta".to_string(), "1".to_string()),
                                (
                                    PARTICIPANT_MEMBERS_SCOPE_EXT_KEY.to_string(),
                                    "1".to_string(),
                                ),
                            ]
                            .into(),
                        },
                    )?,
                )
                .await
                .map_err(|status| resource_status("conversation_participants", status))?
                .into_inner();
            if page.conversation_id != conversation_id
                || page.participants.len() > MAX_PARTICIPANTS_PAGE as usize
            {
                return Err(denied(()));
            }
            members.extend(page.participants.into_iter().map(|p| p.user_id));
            if members.len() > limit {
                return Ok(None);
            }
            if !page.has_more {
                return Ok(Some(members));
            }
            if page.next_cursor.is_empty() || page.next_cursor == cursor {
                return Err(denied(()));
            }
            cursor = page.next_cursor;
        }
    }
}
#[async_trait::async_trait]
impl ResourceAccessBackend for GrpcResourceAccess {
    async fn read(&self, actor: &ResourceActor, request: &ResourceRequest) -> Result<Value> {
        let channel = resolve_plugin_channel(&self.conversation_authority)
            .await
            .map_err(dependency_unavailable)?;
        let mut im = ConversationReadServiceClient::new(channel)
            .max_decoding_message_size(IM_RESPONSE_BYTES);
        // Existing public query checks active membership and history bounds.
        let detail = im
            .get_conversation_detail(self.request(
                actor,
                GetConversationDetailRequest {
                    conversation_id: actor.conversation_id.clone(),
                },
            )?)
            .await
            .map_err(|status| resource_status("conversation_detail", status))?
            .into_inner()
            .detail
            .ok_or_else(|| denied(()))?;
        if detail.conversation_id != actor.conversation_id || detail.member_count < 0 {
            return Err(denied(()));
        }
        match request {
            ResourceRequest::ConversationRead {} => serde_json::to_value(ConversationView {
                conversation_id: detail.conversation_id,
                conversation_type: detail.conversation_type,
                display_name: detail.display_name,
                member_count: detail.member_count as u32,
            })
            .map_err(denied),
            ResourceRequest::ConversationParticipantsRead { cursor, limit } => {
                // The plugin cursor is the decimal offset of the next participant
                // (the protocol allows digits only); Conversation reads a plain
                // number as an offset in its (joined_at, user_id) order, while its
                // own keyset cursor never reaches the plugin.
                let offset = participant_offset(cursor)?;
                let page = im
                    .list_conversation_participants(
                        self.request(
                            actor,
                            ListConversationParticipantsRequest {
                                conversation_id: actor.conversation_id.clone(),
                                cursor: if offset == 0 {
                                    String::new()
                                } else {
                                    offset.to_string()
                                },
                                limit: *limit as i32,
                                include_removed: false,
                                ext: [
                                    ("skip_meta".to_string(), "1".to_string()),
                                    (
                                        PARTICIPANT_MEMBERS_SCOPE_EXT_KEY.to_string(),
                                        "1".to_string(),
                                    ),
                                ]
                                .into(),
                            },
                        )?,
                    )
                    .await
                    .map_err(|status| resource_status("conversation_participants", status))?
                    .into_inner();
                if page.conversation_id != actor.conversation_id
                    || page.participants.len() > *limit as usize
                    || (page.has_more && page.participants.is_empty())
                {
                    return Err(denied(()));
                }
                let next_cursor = if page.has_more {
                    offset
                        .checked_add(page.participants.len() as u64)
                        .ok_or_else(|| denied(()))?
                        .to_string()
                } else {
                    String::new()
                };
                serde_json::to_value(ParticipantPage {
                    conversation_id: page.conversation_id,
                    participants: page
                        .participants
                        .into_iter()
                        .map(|p| ParticipantView {
                            user_id: p.user_id,
                            roles: p.roles,
                        })
                        .collect(),
                    next_cursor,
                    has_more: page.has_more,
                })
                .map_err(denied)
            }
            ResourceRequest::ConversationMembersCheck { user_ids } => {
                let identity = SignedContextIdentity::new(
                    SignedActorType::User,
                    &actor.user_id,
                    &actor.tenant_id,
                    &actor.request_id,
                );
                let members = self
                    .active_members(&mut im, &identity, &actor.conversation_id, user_ids)
                    .await?;
                serde_json::to_value(MembersCheckView::partition(user_ids, |id| {
                    members.contains(id)
                }))
                .map_err(denied)
            }
            ResourceRequest::Resource(read) => {
                let authority = self
                    .resource_authorities
                    .route(&read.capability)
                    .ok_or_else(|| denied(()))?;
                let channel = resolve_plugin_channel(authority)
                    .await
                    .map_err(dependency_unavailable)?;
                // The plugin's params travel with the conversation as Core read it for the
                // member; the authority decides what that conversation means for its resource.
                let payload = serde_json::to_vec(&ResourceAuthorityRequest {
                    conversation_id: detail.conversation_id.clone(),
                    conversation_type: detail.conversation_type.clone(),
                    channel_id: detail.channel_id.clone(),
                    params: read.params.clone(),
                })
                .map_err(denied)?;
                let response = PluginResourceBackendServiceClient::new(channel)
                    .max_decoding_message_size(MAX_RESOURCE_BYTES)
                    .call(self.request(
                        actor,
                        GenericRequest {
                            operation: read.capability.as_str().into(),
                            request_id: actor.request_id.clone(),
                            payload: Some(prost_types::Any {
                                type_url:
                                    "type.googleapis.com/flare.capability.v1.PayloadJson".into(),
                                value: payload,
                            }),
                            ..Default::default()
                        },
                    )?)
                    .await
                    .map_err(|status| resource_status("business_resource", status))?
                    .into_inner();
                if !response.ok || response.request_id != actor.request_id {
                    return Err(denied(()));
                }
                let answer: Value =
                    serde_json::from_slice(&response.payload.ok_or_else(|| denied(()))?.value)
                        .map_err(denied)?;
                if !answer.is_object() {
                    return Err(denied(()));
                }
                Ok(answer)
            }
        }
    }

    async fn tenant_members(
        &self,
        tenant_id: &str,
        conversation_id: &str,
        request_id: &str,
        user_ids: &[String],
    ) -> Result<std::collections::BTreeSet<String>> {
        let channel = resolve_plugin_channel(&self.conversation_authority)
            .await
            .map_err(dependency_unavailable)?;
        let mut im = ConversationReadServiceClient::new(channel)
            .max_decoding_message_size(IM_RESPONSE_BYTES);
        let identity = SignedContextIdentity::new(
            SignedActorType::Service,
            CAPABILITY_SERVICE_ACTOR,
            tenant_id,
            request_id,
        );
        self.active_members(&mut im, &identity, conversation_id, user_ids)
            .await
    }
}
