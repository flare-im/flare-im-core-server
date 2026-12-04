use std::time::Duration;

use flare_grpc_proto::{
    auth_revoke::{RevokeIdentitySessionsRequest, RevokeIdentitySessionsResponse},
    control::application_token_projection_service_client::ApplicationTokenProjectionServiceClient,
};
use flare_im_server_runtime::grpc::middleware::signed_context::SIGNED_CONTEXT_HEADER;
use tonic::{Request, Response, Status, transport::Channel};

use super::OnlineHandler;
use crate::domain::{
    ports::presence::{PresencePublisher, PresenceWatcher},
    write_repo::{ConversationRepository, SubscriptionRepository},
};

pub struct ProjectedRevocation<CR, SR, PP, PW>
where
    CR: ConversationRepository + Send + Sync,
    SR: SubscriptionRepository + Send + Sync,
    PP: PresencePublisher + Send + Sync,
    PW: PresenceWatcher + Send + Sync,
{
    pub online: OnlineHandler<CR, SR, PP, PW>,
    pub capability: Channel,
}

impl<CR, SR, PP, PW> ProjectedRevocation<CR, SR, PP, PW>
where
    CR: ConversationRepository + Send + Sync,
    SR: SubscriptionRepository + Send + Sync,
    PP: PresencePublisher + Send + Sync,
    PW: PresenceWatcher + Send + Sync,
{
    pub(crate) async fn project_and_apply(
        &self,
        request: Request<RevokeIdentitySessionsRequest>,
    ) -> Result<Response<RevokeIdentitySessionsResponse>, Status> {
        let claims = self.online.authorize_identity_revocation(&request)?;
        let proof = request
            .metadata()
            .get(SIGNED_CONTEXT_HEADER)
            .ok_or_else(|| Status::unauthenticated("identity revocation context required"))?;
        let mut projection = Request::new(request.get_ref().clone());
        projection
            .metadata_mut()
            .insert(SIGNED_CONTEXT_HEADER, proof.clone());
        projection.set_timeout(Duration::from_secs(1));
        ApplicationTokenProjectionServiceClient::new(self.capability.clone())
            .record_session_revocation(projection)
            .await?;
        self.online
            .apply_identity_revocation(request.into_inner(), claims)
            .await
    }
}
