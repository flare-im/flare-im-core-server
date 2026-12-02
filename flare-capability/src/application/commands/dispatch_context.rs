//! 验过来源的 dispatch 的应用上下文。

use std::sync::Arc;

use flare_im_server_runtime_base::context::{ActorContext, ActorType, Context, Ctx};

use crate::domain::aggregate::capability::VerifiedDispatchOrigin;

/// The application context of a verified dispatch; it carries the origin for the handlers.
pub(crate) fn dispatch_context(origin: VerifiedDispatchOrigin) -> Ctx {
    let mut actor = ActorContext::new(origin.actor_id()).with_type(ActorType::User);
    for role in origin.roles() {
        actor = actor.with_role(role);
    }
    Arc::new(
        Context::with_request_id(origin.request_id())
            .with_tenant_id(origin.tenant_id())
            .with_user_id(origin.actor_id())
            .with_actor(actor)
            .insert_data(origin),
    )
}
