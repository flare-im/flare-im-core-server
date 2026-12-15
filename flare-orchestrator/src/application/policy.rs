//! Authorization of message operation events: edit and recall, and every other event that acts on
//! a stored message or a conversation.
//!
//! Every event reaches the Orchestrator through `EventHandler::handle_event`: the WebSocket uplink
//! (signaling gateway, route, `ExecuteEvent`), the HTTP and gRPC message actions
//! (`MessageActionService`, which builds the event and calls the same handler), custom events and
//! Capability's shared state. This policy runs there, after the event's shape is validated and
//! before it is given a conversation seq, so no entry can skip it.
//!
//! **Who operates.** The signed context (`x-flare-ctx`, verified by the service's signed identity
//! layer, which refuses every unsigned call) decides: a `User` (or `AppAdmin`) acts as that user; a `System` actor and the
//! business integration services the deployment trusts (`FLARE_CORE_TRUSTED_INTEGRATION_PRINCIPALS`,
//! see [`TrustedIntegrationPrincipals`]) act as trusted services. A context signed
//! with Capability's own key (`kid=capability`) may only publish plugin shared state. A context
//! without verified claims operates nothing: bare metadata is never an identity.
//!
//! **What each event may do.**
//! - Recall: the sender within [`RECALL_WINDOW_MS`] of sending, or a trusted service with a
//!   reason. The client's `time_limit_seconds` and `allow_admin_recall` grant nothing and are
//!   cleared.
//! - Edit: the sender within [`EDIT_WINDOW_MS`], or a trusted service; only a text, rich text or a
//!   reply whose current content is one of those is editable, and the new content must be one of
//!   those too. A plugin card (APP_CARD, or a Custom of the plugin card type, in any case or spacing)
//!   is never editable and no edit may produce one: a card's bytes are what the platform posted.
//! - Delete: a user-private soft delete only for the operator's own view; a conversation-wide soft
//!   delete by the sender (as a recall, within its window) or a trusted service; a hard delete by a
//!   trusted service only.
//! - Reaction, pin, unpin, mark, unmark, read receipt: the user the payload names must be the
//!   operator (an empty one is filled with the operator). A trusted service may act for a user.
//! - Message-targeted events (recall, edit, delete, reaction, pin, unpin, mark, unmark) are checked
//!   against the stored message: it must belong to the event's conversation. So is every message
//!   a read receipt names in `message_ids` (at most [`MAX_RECEIPT_MESSAGE_IDS`]), all of them in
//!   one batch lookup of their conversations.
//! - A user operates only in a conversation they are a member of (have not left; hiding the
//!   conversation does not matter), whatever the event (refused `MESSAGE_OPERATION_NOT_MEMBER`).
//!   The check looks up the operator alone, never the member list, so a read receipt in a
//!   100,000-member group costs what one in a chat does. Read receipts and reactions, frequent and
//!   of small effect, may take a recent answer (cached for seconds, see
//!   `CachedConversationMembership`); every other event (edit, recall, delete, pin, mark, custom,
//!   and event types added later) is checked against the conversation service now, so a member
//!   removed from the group can do none of them afterwards ([`membership_read`]). Trusted services
//!   are not members and need not be.
//! - Conversation update and delete, retention transitions and message events through this entry
//!   are trusted services only. Custom events: attributes naming a user must name the operator.
//!
//! **Group roles.** Core's participant rows carry a `roles` column, but nothing keeps it in step
//! with group roles owned by the business system (which never sends role updates), so Core does
//! not read it to let an owner or administrator recall another member's message. That decision
//! stays with the business system: it calls Core as its signed integration service identity, which
//! this policy trusts. `RecallHook` is not called on the event path for the same reason: it would
//! make every recall wait on an external hook to answer a question Core can answer itself; a
//! business group-admin recall comes in as a trusted service instead.
//!
//! Windows are platform constants until an app setting exists: Core has no per-app recall or
//! edit window today.
use std::sync::Arc;

use flare_im_core_contracts::Ctx;
use flare_im_core_protocol::common::event::Payload;
use flare_im_core_protocol::common::message_content::Content;
use flare_im_core_protocol::common::{Event, EventType, Message, MessageContent, MessageStatus};
use flare_im_core_service_kit::plugin_platform;
use flare_im_core_service_kit::trusted_integration::TrustedIntegrationPrincipals;
use flare_im_server_runtime::VerifiedContext;
use flare_im_server_runtime::auth::SignedActorType;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, FlareError, Result};

use crate::domain::ports::{
    ConversationMembershipRepository, MembershipRead, MessageTargetRepository,
};

/// How long after sending the sender may recall a message: 24 hours.
pub const RECALL_WINDOW_MS: i64 = 24 * 3600 * 1000;
/// How long after sending the sender may edit a message: 24 hours.
pub const EDIT_WINDOW_MS: i64 = 24 * 3600 * 1000;
/// The most messages one read receipt may name in `message_ids` (a visible page); all of them are
/// checked against their stored messages in one batch lookup.
pub const MAX_RECEIPT_MESSAGE_IDS: usize = 50;

/// A refusal reason (the `ErrorDetail.reason` the sender sees).
pub mod reason {
    pub const NOT_SENDER: &str = "MESSAGE_OPERATION_NOT_SENDER";
    pub const CONVERSATION_MISMATCH: &str = "MESSAGE_OPERATION_CONVERSATION_MISMATCH";
    pub const WINDOW_EXPIRED: &str = "MESSAGE_OPERATION_WINDOW_EXPIRED";
    pub const NOT_EDITABLE: &str = "MESSAGE_NOT_EDITABLE";
    pub const PLUGIN_CARD_NOT_EDITABLE: &str = "PLUGIN_CARD_NOT_EDITABLE";
    pub const IDENTITY_MISMATCH: &str = "MESSAGE_OPERATION_IDENTITY_MISMATCH";
    pub const FORBIDDEN: &str = "MESSAGE_OPERATION_FORBIDDEN";
    pub const REASON_REQUIRED: &str = "MESSAGE_OPERATION_REASON_REQUIRED";
    pub const NOT_MEMBER: &str = "MESSAGE_OPERATION_NOT_MEMBER";
}

/// Who asks for an operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Operator {
    /// A user, acting for themselves.
    User(String),
    /// A trusted service (signed `System` actor or a trusted business integration service).
    Trusted(String),
    /// Capability's plugin shared state publisher: nothing but plugin state.
    StatePublisher,
    /// No operator the policy accepts for anything but plugin state (which its own check gates).
    None,
}

impl Operator {
    /// The operator of `ctx` (see the module docs).
    pub fn of(ctx: &Ctx, trusted: &TrustedIntegrationPrincipals) -> Self {
        let Some(claims) = ctx
            .get_data::<VerifiedContext>()
            .and_then(VerifiedContext::claims)
        else {
            return Self::None;
        };
        if plugin_platform::is_card_post_context(claims) {
            return if plugin_platform::is_plugin_state_publisher(claims) {
                Self::StatePublisher
            } else {
                Self::None
            };
        }
        match claims.actor_type {
            SignedActorType::User | SignedActorType::AppAdmin if !claims.actor_id.is_empty() => {
                Self::User(claims.actor_id.clone())
            }
            SignedActorType::System if !claims.actor_id.is_empty() => {
                Self::Trusted(claims.actor_id.clone())
            }
            SignedActorType::Service if trusted.contains(&claims.actor_id) => {
                Self::Trusted(claims.actor_id.clone())
            }
            _ => Self::None,
        }
    }
}

fn denied(code: &str, details: &str) -> FlareError {
    ErrorBuilder::new(ErrorCode::PermissionDenied, code)
        .details(details)
        .build_error()
}

fn invalid(details: &str) -> FlareError {
    ErrorBuilder::new(ErrorCode::InvalidParameter, "MESSAGE_OPERATION_INVALID")
        .details(details)
        .build_error()
}

/// Whether `content` may be edited, or be the content of an edit: text, rich text, or a reply
/// whose current content is one of those.
fn editable(content: Option<&MessageContent>) -> bool {
    match content.and_then(|content| content.content.as_ref()) {
        Some(Content::Text(_) | Content::RichText(_)) => true,
        Some(Content::Quote(quote)) => matches!(
            quote
                .current_content
                .as_ref()
                .and_then(|c| c.content.as_ref()),
            Some(Content::Text(_) | Content::RichText(_))
        ),
        _ => false,
    }
}

/// How recent the operator's membership answer must be for `payload`: read receipts and reactions
/// may take a recent one; everything else, including payloads this code does not know yet, is
/// checked now.
pub fn membership_read(payload: Option<&Payload>) -> MembershipRead {
    match payload {
        Some(Payload::Read(_) | Payload::Reaction(_)) => MembershipRead::Recent,
        _ => MembershipRead::Current,
    }
}

/// The user field a payload names must be the operator; an empty one becomes the operator.
fn bind_user(field: &mut String, operator: &Operator) -> Result<()> {
    match operator {
        Operator::User(user) if field.is_empty() => {
            *field = user.clone();
            Ok(())
        }
        Operator::User(user) if field == user => Ok(()),
        Operator::User(_) => Err(denied(
            reason::IDENTITY_MISMATCH,
            "the event names another user than its operator",
        )),
        Operator::Trusted(_) if !field.is_empty() => Ok(()),
        Operator::Trusted(_) => Err(invalid("a trusted operation must name its user")),
        Operator::StatePublisher | Operator::None => Err(denied(
            reason::FORBIDDEN,
            "this identity may not operate on messages",
        )),
    }
}

pub struct MessageOperationPolicy {
    targets: Option<Arc<dyn MessageTargetRepository>>,
    members: Option<Arc<dyn ConversationMembershipRepository>>,
    trusted: TrustedIntegrationPrincipals,
    now_ms: fn() -> i64,
}

impl Default for MessageOperationPolicy {
    fn default() -> Self {
        Self::new(None)
    }
}

impl MessageOperationPolicy {
    /// Without `targets`, events that must be checked against their message are refused
    /// (retryable), never let through unchecked.
    pub fn new(targets: Option<Arc<dyn MessageTargetRepository>>) -> Self {
        Self {
            targets,
            members: None,
            trusted: TrustedIntegrationPrincipals::default(),
            now_ms: || chrono::Utc::now().timestamp_millis(),
        }
    }

    /// The conversation membership users are checked against. Without it, every user event is
    /// refused (retryable), never let through unchecked.
    pub fn with_members(
        mut self,
        members: Option<Arc<dyn ConversationMembershipRepository>>,
    ) -> Self {
        self.members = members;
        self
    }

    /// The business integration services trusted to operate on any message of their app.
    pub fn with_trusted_integrations(mut self, trusted: TrustedIntegrationPrincipals) -> Self {
        self.trusted = trusted;
        self
    }

    /// The same policy with a fixed clock (tests).
    pub fn with_clock(mut self, now_ms: fn() -> i64) -> Self {
        self.now_ms = now_ms;
        self
    }

    /// The stored message `server_msg_id` names, which must belong to the event's conversation.
    async fn target(
        &self,
        ctx: &Ctx,
        app_id: &str,
        conversation_id: &str,
        server_msg_id: &str,
    ) -> Result<Message> {
        if server_msg_id.trim().is_empty() {
            return Err(invalid("the event names no message"));
        }
        let targets = self.targets.as_ref().ok_or_else(|| {
            ErrorBuilder::new(
                ErrorCode::ServiceUnavailable,
                "message operation authorization unavailable",
            )
            .build_error()
        })?;
        let message = targets
            .message(ctx, app_id, server_msg_id, None)
            .await?
            // Delivered before it is stored: an operation right after sending is retried.
            .ok_or_else(|| {
                ErrorBuilder::new(ErrorCode::ServiceUnavailable, "message not stored yet")
                    .details("retry the operation shortly")
                    .build_error()
            })?;
        if message.server_id != server_msg_id {
            return Err(denied(
                reason::CONVERSATION_MISMATCH,
                "the event names no message of this conversation",
            ));
        }
        if message.conversation_id != conversation_id {
            return Err(denied(
                reason::CONVERSATION_MISMATCH,
                "the message belongs to another conversation",
            ));
        }
        Ok(message)
    }

    pub(crate) async fn retained_target(
        &self,
        ctx: &Ctx,
        conversation_id: &str,
        message_id: &str,
    ) -> Result<(String, String, Message)> {
        let refused = || denied(reason::FORBIDDEN, "retained message not available");
        // A service delegate or administrator must never spend a user's grant.
        let claims = ctx
            .get_data::<VerifiedContext>()
            .and_then(VerifiedContext::claims)
            .filter(|c| {
                c.actor_type == SignedActorType::User
                    && !c.actor_id.trim().is_empty()
                    && !c.app_id.trim().is_empty()
                    && ctx.app_id() == Some(c.app_id.as_str())
            })
            .ok_or_else(refused)?;
        let user = &claims.actor_id;
        let app = &claims.app_id;
        self.require_member(ctx, app, conversation_id, user, MembershipRead::Current)
            .await?;
        let targets = self.targets.as_ref().ok_or_else(|| {
            ErrorBuilder::new(
                ErrorCode::ServiceUnavailable,
                "message visibility unavailable",
            )
            .build_error()
        })?;
        let target = targets
            .message(ctx, app, message_id, Some(user))
            .await?
            .ok_or_else(|| {
                ErrorBuilder::new(
                    ErrorCode::ServiceUnavailable,
                    "retained message not available",
                )
                .build_error()
            })?;
        if target.server_id != message_id
            || target.conversation_id != conversation_id
            || target.sender_id.is_empty()
            || &target.sender_id == user
            || target.conversation_seq == 0
            || !matches!(
                target.status(),
                MessageStatus::Created | MessageStatus::Sent | MessageStatus::Persisted
            )
        {
            return Err(refused());
        }
        Ok((app.clone(), user.clone(), target))
    }

    /// `user` must be a member of `conversation_id`, by an answer as recent as `read`.
    async fn require_member(
        &self,
        ctx: &Ctx,
        app_id: &str,
        conversation_id: &str,
        user: &str,
        read: MembershipRead,
    ) -> Result<()> {
        let members = self.members.as_ref().ok_or_else(|| {
            ErrorBuilder::new(
                ErrorCode::ServiceUnavailable,
                "conversation membership unavailable",
            )
            .build_error()
        })?;
        if members
            .is_member(ctx, app_id, conversation_id, user, read)
            .await?
        {
            return Ok(());
        }
        Err(denied(
            reason::NOT_MEMBER,
            "the operator is not a member of this conversation",
        ))
    }

    /// Every message a read receipt names must be a stored message of the event's conversation:
    /// one lookup of all their conversations, however many the receipt names. One in another
    /// conversation refuses the receipt; one not stored yet is retried.
    async fn receipt_targets(
        &self,
        ctx: &Ctx,
        app_id: &str,
        conversation_id: &str,
        message_ids: &[String],
    ) -> Result<()> {
        if message_ids.len() > MAX_RECEIPT_MESSAGE_IDS {
            return Err(invalid(&format!(
                "a read receipt names at most {MAX_RECEIPT_MESSAGE_IDS} messages"
            )));
        }
        let mut distinct: Vec<String> = message_ids.to_vec();
        distinct.sort_unstable();
        distinct.dedup();
        if distinct.is_empty() {
            return Ok(());
        }
        if distinct.iter().any(|id| id.trim().is_empty()) {
            return Err(invalid("a read receipt names an empty message id"));
        }
        let targets = self.targets.as_ref().ok_or_else(|| {
            ErrorBuilder::new(
                ErrorCode::ServiceUnavailable,
                "message operation authorization unavailable",
            )
            .build_error()
        })?;
        let located = targets.conversations_of(ctx, app_id, &distinct).await?;
        let conversations: Vec<Option<&str>> = distinct
            .iter()
            .map(|id| located.get(id).map(String::as_str))
            .collect();
        if conversations
            .iter()
            .any(|found| found.is_some_and(|found| found != conversation_id))
        {
            return Err(denied(
                reason::CONVERSATION_MISMATCH,
                "the receipt names a message of another conversation",
            ));
        }
        if conversations.contains(&None) {
            // Delivered before it is stored: a receipt right after a message arrives is retried.
            return Err(
                ErrorBuilder::new(ErrorCode::ServiceUnavailable, "message not stored yet")
                    .details("retry the receipt shortly")
                    .build_error(),
            );
        }
        Ok(())
    }

    /// The sender of `message` acting within `window_ms` of sending it, or a trusted service.
    fn sender_within(&self, operator: &Operator, message: &Message, window_ms: i64) -> Result<()> {
        match operator {
            Operator::Trusted(_) => Ok(()),
            Operator::User(user) if *user == message.sender_id => {
                let age = (self.now_ms)().saturating_sub(message.created_at);
                if message.created_at <= 0 || age > window_ms {
                    return Err(denied(
                        reason::WINDOW_EXPIRED,
                        "the operation window of this message has passed",
                    ));
                }
                Ok(())
            }
            Operator::User(_) => Err(denied(
                reason::NOT_SENDER,
                "only the sender may do this to a message",
            )),
            Operator::StatePublisher | Operator::None => Err(denied(
                reason::FORBIDDEN,
                "this identity may not operate on messages",
            )),
        }
    }

    /// Authorize `event` from `ctx` (see the module docs) and return it normalized: user fields
    /// bound to the operator, client-claimed recall permissions cleared.
    pub async fn authorize(&self, ctx: &Ctx, app_id: &str, mut event: Event) -> Result<Event> {
        let operator = Operator::of(ctx, &self.trusted);
        let event_type = EventType::try_from(event.r#type).unwrap_or(EventType::Unspecified);
        // Shared state has its own gate (only the signed publisher); nothing else may use the
        // publisher's context, and the publisher may do nothing else.
        if event_type == EventType::EventMessagePluginState {
            return Ok(event);
        }
        if matches!(operator, Operator::StatePublisher | Operator::None) {
            return Err(denied(
                reason::FORBIDDEN,
                "this identity may not send message events",
            ));
        }
        let trusted = matches!(operator, Operator::Trusted(_));
        let conversation_id = event.conversation_id.clone();
        // A user operates only where they are a member. Events no user may send are refused below
        // without a lookup.
        if let Operator::User(user) = &operator
            && !matches!(
                event.payload,
                None | Some(
                    Payload::Message(_)
                        | Payload::Conversation(_)
                        | Payload::ConversationDelete(_)
                        | Payload::RetentionScheduled(_)
                        | Payload::RetentionExpired(_)
                        | Payload::RetentionPurged(_)
                        | Payload::PluginState(_)
                )
            )
        {
            let read = membership_read(event.payload.as_ref());
            self.require_member(ctx, app_id, &conversation_id, user, read)
                .await?;
        }
        match event.payload.as_mut() {
            Some(Payload::Recall(recall)) => {
                self.authorize_recall(ctx, app_id, &conversation_id, &operator, recall)
                    .await?;
            }
            Some(Payload::Edit(edit)) => {
                self.authorize_edit(ctx, app_id, &conversation_id, &operator, edit)
                    .await?;
            }
            Some(Payload::Delete(delete)) => {
                self.authorize_delete(ctx, app_id, &conversation_id, &operator, delete)
                    .await?;
            }
            Some(Payload::Reaction(reaction)) => {
                bind_user(&mut reaction.user_id, &operator)?;
                self.target(ctx, app_id, &conversation_id, &reaction.server_msg_id)
                    .await?;
            }
            Some(Payload::Pin(pin)) => {
                bind_user(&mut pin.pinned_by, &operator)?;
                self.target(ctx, app_id, &conversation_id, &pin.server_msg_id)
                    .await?;
            }
            Some(Payload::Unpin(unpin)) => {
                bind_user(&mut unpin.unpinned_by, &operator)?;
                self.target(ctx, app_id, &conversation_id, &unpin.server_msg_id)
                    .await?;
            }
            Some(Payload::Mark(mark)) => {
                bind_user(&mut mark.user_id, &operator)?;
                self.target(ctx, app_id, &conversation_id, &mark.server_msg_id)
                    .await?;
            }
            Some(Payload::Unmark(unmark)) => {
                bind_user(&mut unmark.user_id, &operator)?;
                self.target(ctx, app_id, &conversation_id, &unmark.server_msg_id)
                    .await?;
            }
            Some(Payload::Read(read)) => {
                bind_user(&mut read.user_id, &operator)?;
                if !read.conversation_id.is_empty() && read.conversation_id != conversation_id {
                    return Err(denied(
                        reason::CONVERSATION_MISMATCH,
                        "the receipt names another conversation",
                    ));
                }
                self.receipt_targets(ctx, app_id, &conversation_id, &read.message_ids)
                    .await?;
            }
            Some(Payload::Custom(custom)) => {
                check_custom_identity(&operator, custom)?;
            }
            Some(
                Payload::Message(_)
                | Payload::Conversation(_)
                | Payload::ConversationDelete(_)
                | Payload::RetentionScheduled(_)
                | Payload::RetentionExpired(_)
                | Payload::RetentionPurged(_),
            ) if !trusted => {
                return Err(denied(
                    reason::FORBIDDEN,
                    "only a trusted service sends this event",
                ));
            }
            Some(_) => {}
            None => return Err(invalid("the event carries no payload")),
        }
        Ok(event)
    }

    /// Recall: the sender within the window, or a trusted service with a reason.
    async fn authorize_recall(
        &self,
        ctx: &Ctx,
        app_id: &str,
        conversation_id: &str,
        operator: &Operator,
        recall: &mut flare_im_core_protocol::common::MessageRecallEvent,
    ) -> Result<()> {
        let message = self
            .target(ctx, app_id, conversation_id, &recall.server_msg_id)
            .await?;
        self.sender_within(operator, &message, RECALL_WINDOW_MS)?;
        if matches!(operator, Operator::Trusted(_)) && recall.reason.trim().is_empty() {
            return Err(denied(
                reason::REASON_REQUIRED,
                "a service recalling a message must say why",
            ));
        }
        recall.time_limit_seconds = None;
        recall.allow_admin_recall = None;

        Ok(())
    }

    /// Edit: text or rich text only, never a plugin card, by the sender within the window.
    async fn authorize_edit(
        &self,
        ctx: &Ctx,
        app_id: &str,
        conversation_id: &str,
        operator: &Operator,
        edit: &mut flare_im_core_protocol::common::MessageEditEvent,
    ) -> Result<()> {
        if plugin_platform::claims_plugin_card(edit.new_content.as_ref()) {
            return Err(denied(
                reason::PLUGIN_CARD_NOT_EDITABLE,
                "an edit may not produce a plugin card",
            ));
        }
        if !editable(edit.new_content.as_ref()) {
            return Err(denied(
                reason::NOT_EDITABLE,
                "only text and rich text can be the content of an edit",
            ));
        }
        let message = self
            .target(ctx, app_id, conversation_id, &edit.server_msg_id)
            .await?;
        if plugin_platform::message_claims_plugin_card(&message) {
            return Err(denied(
                reason::PLUGIN_CARD_NOT_EDITABLE,
                "a plugin card is never edited",
            ));
        }
        if message.retention_state.is_some()
            || !editable(message.content.as_ref())
            || message.status == MessageStatus::Recalled as i32
            || message.status == MessageStatus::Deleted as i32
        {
            return Err(denied(
                reason::NOT_EDITABLE,
                "only text and rich text messages can be edited",
            ));
        }
        self.sender_within(operator, &message, EDIT_WINDOW_MS)?;

        Ok(())
    }

    /// Delete: hard and conversation-wide deletes are checked as a recall; a private one binds the operator.
    async fn authorize_delete(
        &self,
        ctx: &Ctx,
        app_id: &str,
        conversation_id: &str,
        operator: &Operator,
        delete: &mut flare_im_core_protocol::common::MessageDeleteEvent,
    ) -> Result<()> {
        let hard =
            delete.delete_type == Some(flare_im_core_protocol::common::DeleteType::Hard as i32);
        let global = match delete.scope {
            Some(scope) => {
                scope == flare_im_core_protocol::common::DeleteScope::ConversationGlobal as i32
            }
            None => hard,
        };
        if hard && !matches!(operator, Operator::Trusted(_)) {
            return Err(denied(
                reason::FORBIDDEN,
                "a hard delete is a trusted service operation",
            ));
        }
        let message = self
            .target(ctx, app_id, conversation_id, &delete.server_msg_id)
            .await?;
        if global {
            self.sender_within(operator, &message, RECALL_WINDOW_MS)?;
        } else {
            let mut target = delete.target_user_id.clone().unwrap_or_default();
            bind_user(&mut target, operator)?;
            delete.target_user_id = Some(target);
        }

        Ok(())
    }
}

/// A user's custom event may not name another user as its operator.
fn check_custom_identity(
    operator: &Operator,
    custom: &flare_im_core_protocol::common::CustomEvent,
) -> Result<()> {
    if let Operator::User(user) = operator {
        for key in [
            "user_id",
            "userId",
            "operator_id",
            "operatorId",
            "x-user-id",
        ] {
            if custom
                .attributes
                .get(key)
                .is_some_and(|named| named != user)
            {
                return Err(denied(
                    reason::IDENTITY_MISMATCH,
                    "the event names another user than its operator",
                ));
            }
        }
    }

    Ok(())
}

#[cfg(test)]
#[path = "policy_tests.rs"]
mod tests;
