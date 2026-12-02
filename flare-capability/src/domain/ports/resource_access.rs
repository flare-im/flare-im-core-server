//! Host reads remain behind domain-owned APIs. No plugin can supply an app,
//! actor, credential or backend URL in a resource request.
use crate::domain::aggregate::capability::Result;
use flare_im_core_capability_core::plugin::resource::ResourceRequest;
use serde_json::Value;
use std::collections::BTreeSet;

#[derive(Clone)]
pub struct ResourceActor {
    pub app_id: String,
    pub user_id: String,
    pub conversation_id: String,
    pub request_id: String,
}

#[async_trait::async_trait]
pub trait ResourceAccessBackend: Send + Sync {
    async fn read(&self, actor: &ResourceActor, request: &ResourceRequest) -> Result<Value>;

    /// The members (not left; hiding the conversation does not matter) among `user_ids` of
    /// `conversation_id`, read as Capability itself for `app_id` rather than as a user. The
    /// lookup is scoped to that app: a conversation of another app has no members.
    async fn app_members(
        &self,
        app_id: &str,
        conversation_id: &str,
        request_id: &str,
        user_ids: &[String],
    ) -> Result<BTreeSet<String>>;
}

#[async_trait::async_trait]
pub trait ResourceCallBudget: Send + Sync {
    /// Atomic across replicas, using the signed invocation identity, never a
    /// body-provided idempotency key. False is a definitive budget rejection.
    async fn reserve(
        &self,
        app: &str,
        plugin: &str,
        actor: &str,
        request: &str,
        expires_at_ms: i64,
    ) -> Result<bool>;
}
