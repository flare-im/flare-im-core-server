//! 内建：单聊接收者解析。

use async_trait::async_trait;
use flare_im_server_runtime::base::context::Ctx;

use crate::domain::aggregate::capability::{
    CapabilityError, ConversationKind, RecipientResolveRequest, RecipientResolveResult,
    ResolveTrigger, Result,
};
use crate::domain::ports::capability::RecipientResolver;

pub struct DirectConversationRecipientResolver {
    id: String,
}

impl Default for DirectConversationRecipientResolver {
    fn default() -> Self {
        Self::new()
    }
}

impl DirectConversationRecipientResolver {
    pub fn new() -> Self {
        Self {
            id: "builtin.direct_recipient".into(),
        }
    }
}

#[async_trait]
impl RecipientResolver for DirectConversationRecipientResolver {
    fn id(&self) -> &str {
        &self.id
    }

    fn supports(&self, kind: &ConversationKind, trigger: ResolveTrigger) -> bool {
        matches!(kind, ConversationKind::Direct) && trigger == ResolveTrigger::MessageDelivery
    }

    async fn resolve(
        &self,
        _ctx: &Ctx,
        req: &RecipientResolveRequest,
    ) -> Result<RecipientResolveResult> {
        let peer = req
            .direct_peer_user_id
            .clone()
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| {
                CapabilityError::NotRegistered(
                    "direct_peer_user_id missing for DirectConversationRecipientResolver".into(),
                )
            })?;
        Ok(RecipientResolveResult {
            recipient_user_ids: vec![peer],
            ext: serde_json::Value::Null,
        })
    }
}
