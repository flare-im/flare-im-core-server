//! Live authorization for identity-bearing views of an externally managed group.

use std::{collections::HashSet, time::Duration};

use flare_im_core_protocol_grpc::conversation::{
    CheckRosterVisibilityRequest,
    conversation_roster_policy_service_client::ConversationRosterPolicyServiceClient,
};
use flare_im_server_runtime::{
    SignedActorType, VerifiedContext, context::Context, set_signed_context_token,
};
use tonic::{Request, Status};

use crate::discovery::GrpcChannelResolver;

pub fn trusted_internal_reader(ctx: &Context) -> bool {
    ctx.get_data::<VerifiedContext>()
        .and_then(VerifiedContext::claims)
        .is_some_and(|claims| {
            matches!(
                claims.actor_type,
                SignedActorType::Service | SignedActorType::System
            )
        })
}

#[derive(Default)]
pub struct RosterVisibility {
    full_roster: HashSet<String>,
    unmanaged: HashSet<String>,
    unread_roster: HashSet<String>,
    sender_receipts: HashSet<String>,
}

impl RosterVisibility {
    pub fn allows_sender_receipts(&self, channel_id: &str, explicitly_external: bool) -> bool {
        if self.unmanaged.contains(channel_id) {
            return !explicitly_external;
        }
        self.full_roster.contains(channel_id) || self.sender_receipts.contains(channel_id)
    }

    /// Neither an ordinary roster grant nor Core ownership is sufficient.
    pub fn allows_unread_roster(&self, channel_id: &str) -> bool {
        self.unread_roster.contains(channel_id)
            && self.full_roster.contains(channel_id)
            && !self.unmanaged.contains(channel_id)
    }

    pub fn allows_full_roster(&self, channel_id: &str, explicitly_external: bool) -> bool {
        self.full_roster.contains(channel_id)
            || (!explicitly_external && self.unmanaged.contains(channel_id))
    }
}

pub async fn check_channels(
    channels: &GrpcChannelResolver,
    endpoint: Option<&str>,
    ctx: &Context,
    channel_ids: &[String],
) -> Result<RosterVisibility, Status> {
    if channel_ids.is_empty() {
        return Ok(RosterVisibility::default());
    }
    let token = ctx
        .get_data::<VerifiedContext>()
        .and_then(VerifiedContext::token)
        .ok_or_else(|| Status::permission_denied("verified roster viewer required"))?;
    let endpoint =
        endpoint.ok_or_else(|| Status::unavailable("conversation roster policy unavailable"))?;
    let fetch = async {
        let channel = channels
            .resolve(endpoint)
            .await
            .map_err(|_| Status::unavailable("conversation roster policy unavailable"))?;
        let mut client = ConversationRosterPolicyServiceClient::new(channel);
        let mut visibility = RosterVisibility::default();
        for ids in channel_ids.chunks(500) {
            let mut req = Request::new(CheckRosterVisibilityRequest {
                channel_ids: ids.to_vec(),
            });
            set_signed_context_token(&mut req, token)
                .map_err(|_| Status::permission_denied("invalid roster viewer"))?;
            let response = client.check_roster_visibility(req).await?.into_inner();
            visibility.sender_receipts.extend(
                response
                    .sender_receipt_channel_ids
                    .into_iter()
                    .filter(|id| ids.contains(id)),
            );
            visibility.unread_roster.extend(
                response
                    .unread_roster_channel_ids
                    .into_iter()
                    .filter(|id| ids.contains(id)),
            );
            visibility.full_roster.extend(
                response
                    .full_roster_channel_ids
                    .into_iter()
                    .filter(|id| ids.contains(id)),
            );
            visibility.unmanaged.extend(
                response
                    .unmanaged_channel_ids
                    .into_iter()
                    .filter(|id| ids.contains(id)),
            );
        }
        Ok(visibility)
    };
    tokio::time::timeout(Duration::from_millis(750), fetch)
        .await
        .map_err(|_| Status::unavailable("conversation roster policy timed out"))?
}

#[cfg(test)]
mod tests {
    use super::RosterVisibility;

    #[test]
    fn unread_roster_requires_an_explicit_matching_external_grant() {
        let visibility = RosterVisibility {
            full_roster: ["both".into(), "list".into(), "conflict".into()].into(),
            unmanaged: ["native".into(), "conflict".into()].into(),
            unread_roster: ["both".into(), "orphan".into(), "conflict".into()].into(),
            sender_receipts: ["sender".into(), "conflict".into()].into(),
        };
        assert!(visibility.allows_unread_roster("both"));
        for id in ["list", "orphan", "conflict", "native", "absent", "sender"] {
            assert!(!visibility.allows_unread_roster(id));
        }
        assert!(visibility.allows_sender_receipts("sender", true));
        assert!(!visibility.allows_full_roster("sender", true));
        assert!(!visibility.allows_sender_receipts("absent", true));
        assert!(!visibility.allows_sender_receipts("native", true));
        assert!(visibility.allows_sender_receipts("native", false));
        assert!(visibility.allows_sender_receipts("list", true));
    }

    #[test]
    fn explicit_unmanaged_does_not_override_external_ownership() {
        let visibility = RosterVisibility {
            full_roster: ["allowed".into()].into(),
            unmanaged: ["generic".into()].into(),
            ..Default::default()
        };
        assert!(visibility.allows_full_roster("allowed", true));
        assert!(visibility.allows_full_roster("allowed", false));
        assert!(visibility.allows_full_roster("generic", false));
        assert!(!visibility.allows_full_roster("generic", true));
        assert!(!visibility.allows_full_roster("omitted", false));
        assert!(!RosterVisibility::default().allows_full_roster("generic", false));
    }
}
