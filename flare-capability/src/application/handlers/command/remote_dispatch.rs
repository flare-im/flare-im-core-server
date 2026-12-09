//! 远程能力动态分发：按 `capability_id` 选择已注册插件并执行 `ExtensionPluginService.Call`。

use std::sync::Arc;
use std::time::Duration;

use flare_im_server_runtime::base::{
    context::Ctx,
    error::{ErrorBuilder, ErrorCode},
};
use serde_json::Value;

use crate::application::handlers::command::plugin_route_book::PluginRouteBook;
use crate::domain::aggregate::capability::{
    CapabilityDispatchCommand, CapabilityDispatchResult, CapabilityError, Result,
    VerifiedDispatchOrigin, require_dispatch_app,
};
use crate::domain::ports::capability::{
    CapabilityPolicyBackend, PluginCall, PluginInvocationPort, PluginRefusal, PluginReply,
};
use flare_im_core_capability_core::plugin::{
    authorization::PluginInvocation, invocation::PluginCallClaims, resource::HostCapability,
    runtime::PluginRuntimeSnapshot,
};
use flare_im_core_service_kit::plugin_platform::{PLUGIN_NOT_INSTALLED, PLUGIN_PROJECTION_LAPSED};

mod catalog;

/// The local control projection is the sole remote routing/authorization source.
/// No endpoint self-registration or diagnostic route can grant execution. A
/// business command is attempted once: uncertain delivery must be resolved by
/// its stable request id, especially for non-idempotent financial operations.
///
/// Authorization and the plugin call share `timeout`; posting the card a result carries
/// ([`super::plugin_card::PluginCardPoster`]) runs after it with its own bounded attempts.
pub(crate) async fn dispatch_remote(
    ctx: &Ctx,
    req: &CapabilityDispatchCommand,
    routes: &Arc<PluginRouteBook>,
    policy: &Arc<dyn CapabilityPolicyBackend>,
    timeout: Duration,
) -> Result<CapabilityDispatchResult> {
    let invoked = tokio::time::timeout(
        timeout,
        invoke_authorized(ctx, req, routes, policy, timeout),
    )
    .await
    .map_err(|_| {
        CapabilityError::Timeout("plugin authorization or invocation deadline exceeded".into())
    })??;
    match invoked {
        Invoked::Answered(result) => Ok(result),
        Invoked::Plugin(call) => complete_call(ctx, routes, req, *call).await,
    }
}

/// What the authorized part of a dispatch produced.
enum Invoked {
    /// Answered by Core itself (the client catalog).
    Answered(CapabilityDispatchResult),
    /// A plugin answered; its result may still post a card and publish shared state.
    Plugin(Box<InvokedCall>),
}

struct InvokedCall {
    result: CapabilityDispatchResult,
    app: String,
    /// The snapshot the call was authorized against, and the plugin's place in it.
    snapshot: Arc<flare_im_core_capability_core::plugin::runtime::PluginRuntimeSnapshot>,
    plugin: usize,
    declares_publish: bool,
}

fn plugin_denied(code: &str, message: &str) -> CapabilityError {
    CapabilityError::plugin(code, message)
}

fn projection_lapsed() -> CapabilityError {
    ErrorBuilder::new(ErrorCode::ServiceUnavailable, PLUGIN_PROJECTION_LAPSED)
        .details("the plugin projection of this application lapsed")
        .build_error()
        .into()
}

fn authorization_unavailable() -> CapabilityError {
    let code = ErrorCode::ServiceUnavailable;
    ErrorBuilder::new(code, code.as_str())
        .details("plugin authorization is unavailable")
        .build_error()
        .into()
}

/// An absent projection is only an empty installation if storage confirms it has not lapsed.
async fn read_plugin_snapshot(
    reader: &dyn crate::domain::read_repo::PluginAuthorizationReader,
    app: &str,
) -> Result<Option<Arc<PluginRuntimeSnapshot>>> {
    let snapshot = reader
        .plugin_snapshot(app)
        .await
        .map_err(|_| authorization_unavailable())?;
    if snapshot.is_none()
        && reader
            .plugin_projection_lapsed(app)
            .await
            .map_err(|_| authorization_unavailable())?
    {
        return Err(projection_lapsed());
    }
    Ok(snapshot)
}

fn validate_plugin_snapshot(snapshot: &PluginRuntimeSnapshot, now: i64) -> Result<()> {
    if snapshot.valid_until_ms <= now {
        return Err(projection_lapsed());
    }
    snapshot
        .validate(now)
        .map_err(|_| authorization_unavailable())
}

/// Operations a user ticket never invokes: the console's admin operations and the platform's
/// lifecycle callbacks (`entityLifecycle.unbound`).
pub(crate) fn restricted_operations(
    manifest: &flare_im_core_capability_core::plugin::PluginManifest,
) -> std::collections::BTreeSet<String> {
    let mut restricted = manifest.admin_operations();
    restricted.extend(manifest.service_operation_ids());
    restricted.extend(
        manifest
            .event_subscriptions
            .iter()
            .map(|s| s.operation.clone()),
    );
    restricted.extend(
        manifest
            .client_extensions
            .contributions
            .iter()
            .filter_map(|c| c.entity_lifecycle.as_ref().map(|l| l.unbound.clone())),
    );
    restricted
}

/// Where in `snapshot.plugins` the plugin is that a user may invoke `operation` of (plugin platform
/// v2 §2): the plugin is enabled for the app (in the projection, not revoked, inside its lease),
/// the operation is one of its user operations (neither an admin nor a lifecycle operation) and
/// approved by the installation, no emergency switch stops it, and no feature the application
/// closed or left unpublished gates it. The caller is the app's authenticated user (the verified dispatch origin). Every user of the app holds the
/// permissions the installation approved: who may do what inside the plugin (members, roles) is
/// the plugin's own rule, checked through the resource bridge. No per-user grant is read.
async fn authorize_user_operation(
    snapshot: &flare_im_core_capability_core::plugin::runtime::PluginRuntimeSnapshot,
    app: &str,
    user: &str,
    operation: &str,
    policy: &Arc<dyn CapabilityPolicyBackend>,
    now: i64,
) -> Result<usize> {
    use flare_im_core_service_kit::plugin_platform::{
        PLUGIN_DISABLED, PLUGIN_FEATURE_DISABLED, PLUGIN_NOT_INSTALLED, PLUGIN_PERMISSION_DENIED,
    };
    let mut denial = (
        PLUGIN_NOT_INSTALLED,
        "plugin is not installed for this application",
    );
    let mut found = None;
    for (index, projected) in snapshot.plugins.iter().enumerate() {
        if projected.manifest().operation(operation).is_none() {
            continue;
        }
        let grant = &projected.grant;
        if grant.revoked {
            continue;
        }
        if !grant.enabled || grant.suspended || !grant.in_effect(now) {
            denial = (PLUGIN_DISABLED, "plugin is disabled for this application");
            continue;
        }
        found = Some(index);
        break;
    }
    let index = found.ok_or_else(|| plugin_denied(denial.0, denial.1))?;
    let projected = &snapshot.plugins[index];
    if restricted_operations(projected.manifest()).contains(operation) {
        return Err(plugin_denied(
            PLUGIN_PERMISSION_DENIED,
            "operation is not a user operation of this plugin",
        ));
    }
    policy
        .ensure_not_suspended(app, operation)
        .await
        .map_err(|error| match error {
            CapabilityError::PolicyDenied(_) => {
                plugin_denied(PLUGIN_DISABLED, "plugin operation is stopped")
            }
            other => other,
        })?;
    projected
        .authorize(&PluginInvocation {
            app_id: app,
            actor_id: user,
            operation,
            actor_permissions: &projected.grant.approved_permissions,
            platform_enabled: true,
            now_ms: now,
        })
        .map_err(|_| {
            plugin_denied(
                PLUGIN_PERMISSION_DENIED,
                "operation is not approved for this application",
            )
        })?;
    if projected.closed().operations.contains(operation) {
        return Err(plugin_denied(
            PLUGIN_FEATURE_DISABLED,
            "feature is not open for this application",
        ));
    }
    Ok(index)
}

async fn invoke_authorized(
    ctx: &Ctx,
    req: &CapabilityDispatchCommand,
    routes: &Arc<PluginRouteBook>,
    policy: &Arc<dyn CapabilityPolicyBackend>,
    timeout: Duration,
) -> Result<Invoked> {
    let app = require_dispatch_app(req)?;
    let user = req
        .user_id
        .as_deref()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| CapabilityError::PolicyDenied("user identity required".into()))?;
    let request_id = req
        .request_id
        .as_deref()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| CapabilityError::PolicyDenied("request identity required".into()))?;
    let denied =
        |_| CapabilityError::PolicyDenied("plugin authorization is unavailable or denied".into());
    ctx.get_data::<VerifiedDispatchOrigin>()
        .ok_or_else(|| denied(()))?
        .require_user_binding(&app, user, request_id)
        .map_err(|_| denied(()))?;
    if req.capability_id == flare_im_core_capability_core::plugin::ui::UI_CATALOG_OPERATION {
        let descriptor = crate::application::handlers::query::catalog_selection::read_descriptor(
            req.payload.as_ref(),
            routes.catalog_selection.web_bundles(),
        )?;
        return catalog::client_ui_catalog(&app, request_id, routes, policy, &descriptor)
            .await
            .map(Invoked::Answered);
    }
    let reader = routes.authorization.as_ref().ok_or_else(|| denied(()))?;
    let Some(snapshot) = read_plugin_snapshot(reader.as_ref(), &app).await? else {
        return Err(plugin_denied(
            PLUGIN_NOT_INSTALLED,
            "no plugin is installed for this application",
        ));
    };
    let now = chrono::Utc::now().timestamp_millis();
    validate_plugin_snapshot(&snapshot, now)?;
    let plugin =
        authorize_user_operation(&snapshot, &app, user, &req.capability_id, policy, now).await?;
    let projected = &snapshot.plugins[plugin];
    let manifest = projected.manifest();
    let operation = manifest
        .operation(&req.capability_id)
        .ok_or_else(|| denied(()))?;
    let timeout = timeout.min(Duration::from_millis(u64::from(operation.timeout_ms)));
    let input = req.payload.as_ref().unwrap_or(&Value::Null);
    card_binding_guard(routes, &app, manifest, req, input).await?;
    let claims = PluginCallClaims {
        app_id: app.clone(),
        plugin_id: projected.grant.plugin_id.clone(),
        plugin_version: projected.grant.plugin_version.clone(),
        manifest_digest: projected.grant.manifest_digest.clone(),
        deployment_id: projected.deployment.deployment_id.clone(),
        grant_id: projected.grant.grant_id.clone(),
        grant_revision: projected.grant.revision,
        configuration_digest: projected.configuration_digest.clone(),
        actor_id: user.into(),
        operation: req.capability_id.clone(),
        request_id: request_id.into(),
        conversation_id: req.conversation_id.clone(),
        issued_at_ms: now,
        expires_at_ms: now
            .saturating_add(timeout.as_millis().min(120000) as i64)
            .min(projected.grant.valid_until_ms),
    };
    let ticket = routes
        .invocation_signer
        .as_ref()
        .ok_or_else(|| denied(()))?
        .sign(&claims, now)
        .map_err(|_| denied(()))?;
    let invocation = routes.plugin_invocation()?;
    let result = tokio::time::timeout(
        timeout,
        invoke_once(
            ctx,
            req,
            PluginEndpoint {
                plugin_id: &manifest.plugin_id,
                grpc_authority: &projected.deployment.grpc_authority,
            },
            invocation,
            timeout,
            &ticket,
        ),
    )
    .await
    .map_err(|_| CapabilityError::Timeout("plugin invocation deadline exceeded".into()))??;
    let declares_publish = operation
        .host_capabilities
        .contains(&HostCapability::EntityStatePublish);
    Ok(Invoked::Plugin(Box::new(InvokedCall {
        result,
        app,
        snapshot,
        plugin,
        declares_publish,
    })))
}

/// After a successful plugin call: post the card the result carries (`data.message`, replaced by
/// `data.posted`), then publish its `data.sharedState`.
async fn complete_call(
    ctx: &Ctx,
    routes: &PluginRouteBook,
    req: &CapabilityDispatchCommand,
    call: InvokedCall,
) -> Result<CapabilityDispatchResult> {
    let InvokedCall {
        mut result,
        app,
        snapshot,
        plugin,
        declares_publish,
    } = call;
    if !result.success {
        return Ok(result);
    }
    let manifest = snapshot.plugins[plugin].manifest();
    if result.data.get("message").is_some() {
        let unconfigured;
        let poster = match &routes.card_poster {
            Some(poster) => poster.as_ref(),
            None => {
                unconfigured = super::plugin_card::PluginCardPoster::new(
                    None,
                    routes.entity_bindings.clone(),
                    routes.lifecycle.clone(),
                );
                &unconfigured
            }
        };
        let data = std::mem::take(&mut result.data);
        result.data = poster
            .post_result(
                super::plugin_card::CardPostCall {
                    user_context: ctx
                        .get_data::<crate::application::commands::DispatchUserToken>()
                        .map(|token| token.0.as_str()),
                    app_id: &app,
                    user_id: req.user_id.as_deref().unwrap_or_default(),
                    conversation_id: req.conversation_id.as_deref(),
                    request_id: req.request_id.as_deref().unwrap_or_default(),
                    input: req.payload.as_ref().unwrap_or(&Value::Null),
                    manifest,
                },
                data,
            )
            .await?;
    }
    publish_call_result(
        routes,
        &app,
        &manifest.plugin_id,
        req.conversation_id.as_deref(),
        declares_publish,
        &result.data,
    );
    Ok(result)
}

/// A user call of an operation a card passes its entity to (some message-content contribution
/// with an `entityPath` binds it into an input of this operation: a card action, the detail
/// operation, or a detail action; see [`super::plugin_state::entity_inputs`]) is accepted only
/// from the card bound to that entity, in the call's conversation (plugin platform v2 §1):
///
/// 1. the call names its message (`message_id`), and that message is bound — looked up by the
///    message, not by the entity the input claims;
/// 2. the binding is this plugin's and in the call's conversation; a recalled card is
///    `PLUGIN_MESSAGE_RECALLED`;
/// 3. the input carries, at an input name the binding's own contribution uses, a valid entity id
///    equal to the bound entity, and every other entity input it fills names the same entity.
///
/// Anything else — no message, a forged or forwarded copy, another plugin's card, the entity
/// missing, malformed or naming another entity — is `PLUGIN_CARD_UNBOUND` before the plugin. An
/// operation no card passes an entity to (creating one) is not affected. The check fails closed:
/// without bindings it refuses.
async fn card_binding_guard(
    routes: &PluginRouteBook,
    app: &str,
    manifest: &flare_im_core_capability_core::plugin::PluginManifest,
    req: &CapabilityDispatchCommand,
    input: &Value,
) -> Result<()> {
    use flare_im_core_service_kit::plugin_platform::{
        PLUGIN_CARD_UNBOUND, PLUGIN_MESSAGE_RECALLED,
    };
    let inputs = super::plugin_state::entity_inputs(manifest, &req.capability_id);
    if inputs.is_empty() {
        return Ok(());
    }
    let unbound = || {
        plugin_denied(
            PLUGIN_CARD_UNBOUND,
            "the call does not come from the card bound to this entity",
        )
    };
    let store = routes.entity_bindings.as_ref().ok_or_else(|| {
        CapabilityError::System("plugin entity bindings are not configured".into())
    })?;
    let Some(message_id) = req.message_id.as_deref().filter(|id| !id.is_empty()) else {
        return Err(unbound());
    };
    let binding = store
        .binding_by_message(app, message_id)
        .await
        .map_err(|_| CapabilityError::System("plugin entity bindings unavailable".into()))?
        .filter(|binding| binding.plugin_id == manifest.plugin_id)
        .ok_or_else(unbound)?;
    if binding.recalled {
        return Err(plugin_denied(
            PLUGIN_MESSAGE_RECALLED,
            "the plugin card was recalled",
        ));
    }
    if req.conversation_id.as_deref() != Some(binding.conversation_id.as_str()) {
        return Err(unbound());
    }
    // Every entity input the call fills must name the bound entity (a plugin may read any of
    // them), and one of the binding contribution's own inputs must carry it.
    let mut carried = false;
    for (contribution, name) in &inputs {
        if input.get(name.as_str()).is_none() {
            continue;
        }
        match super::plugin_state::entity_at(input, name) {
            Some(entity) if entity == binding.entity => {
                carried |= *contribution == binding.contribution_id;
            }
            _ => return Err(unbound()),
        }
    }
    if carried { Ok(()) } else { Err(unbound()) }
}

/// Publish `data.sharedState` of a successful user call in the background: only for an operation
/// that declares `im.plugin.entity_state.publish`, bound to the ticket's conversation. Never
/// changes the call result; problems are logged and counted.
fn publish_call_result(
    routes: &PluginRouteBook,
    app: &str,
    plugin_id: &str,
    conversation_id: Option<&str>,
    declares_publish: bool,
    data: &Value,
) {
    use super::plugin_state::{PublishScope, PublishSource};
    use flare_im_core_capability_core::plugin::state::SharedState;
    let state = match SharedState::from_result(data) {
        Ok(None) => return,
        Ok(Some(state)) => state,
        Err(_) => {
            if let Some(publisher) = &routes.state_publisher {
                publisher
                    .metrics()
                    .record(PublishSource::Invocation, "invalid");
            }
            tracing::warn!(
                app,
                plugin_id,
                "plugin returned a malformed sharedState; not published"
            );
            return;
        }
    };
    let Some(publisher) = routes.state_publisher.clone() else {
        tracing::debug!(app, plugin_id, entity = %state.entity, "plugin shared state publishing is not configured");
        return;
    };
    if !declares_publish {
        publisher
            .metrics()
            .record(PublishSource::Invocation, "undeclared");
        tracing::warn!(app, plugin_id, entity = %state.entity, "operation does not declare im.plugin.entity_state.publish; sharedState not published");
        return;
    }
    let Some(conversation_id) = conversation_id.map(str::to_owned) else {
        publisher
            .metrics()
            .record(PublishSource::Invocation, "unbound");
        tracing::debug!(app, plugin_id, entity = %state.entity, "call without a conversation; sharedState not published");
        return;
    };
    let (app, plugin_id) = (app.to_owned(), plugin_id.to_owned());
    tokio::spawn(async move {
        let entity = state.entity.clone();
        let version = state.version;
        if let Err(error) = publisher
            .submit(
                &app,
                &plugin_id,
                PublishScope::Conversation(&conversation_id),
                state,
                PublishSource::Invocation,
            )
            .await
        {
            tracing::warn!(%error, %app, %plugin_id, %conversation_id, %entity, version, "call result sharedState not published");
        }
    });
}

#[cfg(test)]
#[path = "remote_dispatch_tests.rs"]
mod tests;

/// The plugin a dispatch was authorized to call.
#[derive(Clone, Copy)]
struct PluginEndpoint<'a> {
    plugin_id: &'a str,
    grpc_authority: &'a str,
}

async fn invoke_once(
    ctx: &Ctx,
    req: &CapabilityDispatchCommand,
    endpoint: PluginEndpoint<'_>,
    invocation: &dyn PluginInvocationPort,
    timeout: Duration,
    ticket: &str,
) -> Result<CapabilityDispatchResult> {
    let app_id = require_dispatch_app(req)?;
    let user_id = req.user_id.clone().unwrap_or_default();
    let request_id = req
        .request_id
        .clone()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let origin = ctx
        .get_data::<VerifiedDispatchOrigin>()
        .ok_or_else(|| CapabilityError::PolicyDenied("verified dispatch origin required".into()))?;
    origin
        .require_user_binding(&app_id, &user_id, &request_id)
        .map_err(|_| CapabilityError::PolicyDenied("dispatch identity mismatch".into()))?;
    call_plugin(
        invocation,
        PluginCall {
            grpc_authority: endpoint.grpc_authority,
            plugin_id: endpoint.plugin_id,
            operation: &req.capability_id,
            app_id: &app_id,
            user_id: (!user_id.is_empty()).then_some(user_id.as_str()),
            request_id: &request_id,
            trace_id: ctx.trace_id(),
            payload: req.payload.as_ref().unwrap_or(&Value::Null).into(),
            ticket,
            reauthentication_proof: None,
        },
        timeout,
    )
    .await
}

/// Sends `call` once. A plugin rejection is `success: false` with its `errorCode`, whether the
/// plugin answered `ok: false` or refused definitely (see [`PluginAnswer`]).
pub(crate) async fn call_plugin(
    invocation: &dyn PluginInvocationPort,
    call: PluginCall<'_>,
    timeout: Duration,
) -> Result<CapabilityDispatchResult> {
    let reply = invocation.invoke(&call, timeout).await?;
    Ok(match plugin_answer(&call, reply) {
        PluginAnswer::Answered(result) => result,
        PluginAnswer::Refused { reason, .. } => {
            rejection(call.request_id, call.plugin_id, call.operation, &reason, "")
        }
    })
}

/// How a plugin endpoint answered one call.
#[derive(Debug)]
pub(crate) enum PluginAnswer {
    /// The plugin ran the command: a result, or its own refusal (`ok: false`, `success: false`).
    Answered(CapabilityDispatchResult),
    /// The plugin, or its host before running the command, refused definitely (invalid input,
    /// failed precondition, not found, conflict, refused credential, unimplemented). `reason` is
    /// the refusal's machine reason (may be empty). A host refuses the ticket itself with
    /// `Unauthenticated` (it does not verify under the deployment's keys, or the header is missing
    /// or repeated) or `PermissionDenied` (it does not match the call): the command never ran. A
    /// host whose projection is not current answers not ready instead, which is not a refusal
    /// (the outcome stays open and is retried).
    Refused { code: PluginRefusal, reason: String },
}

impl PluginAnswer {
    /// A refusal of the host's ticket checks rather than of the plugin's business rules: the
    /// command never ran.
    pub(crate) fn is_credential_refusal(&self) -> bool {
        matches!(
            self,
            Self::Refused {
                code: PluginRefusal::Unauthenticated | PluginRefusal::PermissionDenied,
                ..
            }
        )
    }
}

/// What `call` answered, keeping a definite refusal apart from a plugin answer.
pub(crate) fn plugin_answer(call: &PluginCall<'_>, reply: PluginReply) -> PluginAnswer {
    match reply {
        PluginReply::Completed(data) => PluginAnswer::Answered(CapabilityDispatchResult::ok(
            call.request_id,
            call.plugin_id,
            call.operation,
            data.value(),
        )),
        PluginReply::Rejected {
            error_code,
            error_message,
        } => {
            // Only staff read a plugin's explanation; a member's dispatch answers the code alone.
            let message = if call.user_id.is_none() {
                error_message.as_str()
            } else {
                ""
            };
            PluginAnswer::Answered(rejection(
                call.request_id,
                call.plugin_id,
                call.operation,
                &error_code,
                message,
            ))
        }
        PluginReply::Refused { refusal, reason } => PluginAnswer::Refused {
            code: refusal,
            reason,
        },
    }
}

/// The code a plugin refusal is answered with: the plugin's own code when well formed and not in
/// the platform's namespaces, otherwise `PLUGIN_REJECTED`. `PLUGIN_` and `CAPABILITY_` codes are
/// the platform's (`PLUGIN_CARD_NOT_POSTED`, `PLUGIN_DISABLED`, `CAPABILITY_OUTCOME_UNKNOWN`):
/// clients act on them (roll back a pending card, drop the catalog, retry), so a plugin must not
/// be able to answer one.
pub(crate) fn plugin_error_code(error_code: &str) -> &str {
    use flare_im_core_service_kit::plugin_platform::{PLUGIN_REJECTED, is_error_code};
    if is_error_code(error_code)
        && !error_code.starts_with("PLUGIN_")
        && !error_code.starts_with("CAPABILITY_")
    {
        error_code
    } else {
        PLUGIN_REJECTED
    }
}

/// A rejection the plugin answered: `success: false` and its `errorCode` as
/// [`plugin_error_code`] keeps it, with the plugin's `errorMessage` as written when it is 1 to
/// 1024 bytes (Core does not read it; a longer one is dropped). Only an admin call (no user)
/// passes one. The API gateway answers it 422 with that code.
fn rejection(
    request_id: &str,
    plugin_id: &str,
    operation: &str,
    error_code: &str,
    error_message: &str,
) -> CapabilityDispatchResult {
    let mut data = serde_json::json!({ "errorCode": plugin_error_code(error_code) });
    if (1..=1024).contains(&error_message.len()) {
        data["errorMessage"] = Value::String(error_message.to_owned());
    }
    CapabilityDispatchResult {
        request_id: request_id.to_string(),
        plugin_id: plugin_id.to_string(),
        capability_id: operation.to_string(),
        success: false,
        data,
        error: Some("plugin command rejected".into()),
    }
}
