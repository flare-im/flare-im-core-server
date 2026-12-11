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
use crate::domain::ports::capability::{CapabilityPolicyBackend, PluginCall};
use flare_im_core_capability_core::plugin::{
    authorization::PluginInvocation,
    invocation::{PluginCallClaims, PluginCallSigner, input_sha256},
    manifest::{HttpAudience, HttpBinding},
    resource::HostCapability,
    runtime::{PluginRuntimeSnapshot, ResolvedPlugin},
};
use flare_im_core_service_kit::plugin_platform::{PLUGIN_NOT_INSTALLED, PLUGIN_PROJECTION_LAPSED};

use super::capability_dispatch::DispatchGuards;

mod catalog;
mod plugin_reply;
pub(super) use plugin_reply::{PluginAnswer, call_plugin, plugin_answer};

/// The local control projection is the sole remote routing/authorization source.
/// No endpoint self-registration or diagnostic route can grant execution. A
/// business command is attempted once: uncertain delivery must be resolved by
/// its stable request id, especially for non-idempotent financial operations.
///
/// Authorization and the plugin call share `timeout`; posting the card a result carries
/// ([`super::plugin_card::PluginCardPoster`]) runs after it with its own bounded attempts.
pub(super) async fn dispatch_remote_with_guards(
    ctx: &Ctx,
    req: &CapabilityDispatchCommand,
    routes: &Arc<PluginRouteBook>,
    policy: &Arc<dyn CapabilityPolicyBackend>,
    timeout: Duration,
    guards: &mut DispatchGuards<'_>,
) -> Result<CapabilityDispatchResult> {
    let invoked = tokio::time::timeout(
        timeout,
        invoke_authorized(ctx, req, routes, policy, timeout, guards),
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

#[cfg(test)]
pub(crate) async fn dispatch_remote(
    ctx: &Ctx,
    req: &CapabilityDispatchCommand,
    routes: &Arc<PluginRouteBook>,
    policy: &Arc<dyn CapabilityPolicyBackend>,
    timeout: Duration,
) -> Result<CapabilityDispatchResult> {
    dispatch_remote_with_guards(
        ctx,
        req,
        routes,
        policy,
        timeout,
        &mut DispatchGuards::default(),
    )
    .await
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

/// A user ticket authorizes only operations with a user HTTP binding.
pub(super) fn is_user_operation(
    op: &flare_im_core_capability_core::plugin::manifest::PluginOperation,
) -> bool {
    op.http
        .as_ref()
        .is_some_and(|binding| binding.audience == HttpAudience::User)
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
    resolved_plugin: &mut Option<String>,
) -> Result<usize> {
    use flare_im_core_service_kit::plugin_platform::{PLUGIN_DISABLED, PLUGIN_NOT_INSTALLED};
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
    *resolved_plugin = Some(snapshot.plugins[index].grant.plugin_id.clone());
    authorize_projected_user_operation(&snapshot.plugins[index], app, user, operation, policy, now)
        .await?;
    Ok(index)
}

async fn authorize_projected_user_operation(
    projected: &ResolvedPlugin,
    app: &str,
    user: &str,
    operation: &str,
    policy: &Arc<dyn CapabilityPolicyBackend>,
    now: i64,
) -> Result<()> {
    use flare_im_core_service_kit::plugin_platform::{
        PLUGIN_DISABLED, PLUGIN_FEATURE_DISABLED, PLUGIN_PERMISSION_DENIED,
    };
    if !projected
        .manifest()
        .operation(operation)
        .is_some_and(is_user_operation)
    {
        return Err(plugin_denied(
            PLUGIN_PERMISSION_DENIED,
            "operation is not a user operation of this plugin",
        ));
    }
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
    policy
        .ensure_not_suspended(app, operation)
        .await
        .map_err(|error| match error {
            CapabilityError::PolicyDenied(_) => {
                plugin_denied(PLUGIN_DISABLED, "plugin operation is stopped")
            }
            other => other,
        })?;
    if projected.closed().operations.contains(operation) {
        return Err(plugin_denied(
            PLUGIN_FEATURE_DISABLED,
            "feature is not open for this application",
        ));
    }
    Ok(())
}

pub(super) fn bounded_input(
    input: &Value,
    binding: &HttpBinding,
) -> Result<crate::domain::aggregate::JsonDocument> {
    let payload = crate::domain::aggregate::JsonDocument::from(input);
    if payload.as_str().len() > binding.body_limit() {
        return Err(plugin_denied(
            flare_im_core_service_kit::plugin_platform::CAPABILITY_INPUT_TOO_LARGE,
            "input exceeds the declared plugin route limit",
        ));
    }
    Ok(payload)
}

async fn invoke_authorized(
    ctx: &Ctx,
    req: &CapabilityDispatchCommand,
    routes: &Arc<PluginRouteBook>,
    policy: &Arc<dyn CapabilityPolicyBackend>,
    timeout: Duration,
    guards: &mut DispatchGuards<'_>,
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
        let request = crate::application::handlers::query::catalog_selection::read_catalog_request(
            req.payload.as_ref(),
            routes.catalog_selection.web_bundles(),
        )?;
        return catalog::client_ui_catalog(&app, user, request_id, routes, policy, &request)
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
    let declared_command = snapshot.plugins.iter().find(|projected| {
        projected
            .manifest()
            .operation(&req.capability_id)
            .is_some_and(|op| op.is_command())
    });
    guards.command_plugin = declared_command.map(|projected| projected.grant.plugin_id.clone());
    let plugin = authorize_user_operation(
        &snapshot,
        &app,
        user,
        &req.capability_id,
        policy,
        now,
        &mut guards.resolved_plugin,
    )
    .await?;
    let projected = &snapshot.plugins[plugin];
    let manifest = projected.manifest();
    let operation = manifest
        .operation(&req.capability_id)
        .ok_or_else(|| denied(()))?;
    guards.command_plugin = operation
        .is_command()
        .then(|| projected.grant.plugin_id.clone());
    guards.admit(&app, user, &projected.grant.plugin_id)?;
    let timeout = timeout.min(Duration::from_millis(u64::from(operation.timeout_ms)));
    let input = req.payload.as_ref().unwrap_or(&Value::Null);
    let binding = operation.http.as_ref().ok_or_else(|| denied(()))?;
    let payload = bounded_input(input, binding)?;
    card_binding_guard(routes, &app, manifest, req, input).await?;
    let ticket = sign_user_call(
        routes.invocation_signer.as_deref(),
        projected,
        req,
        user,
        request_id,
        timeout,
    )?;
    let invocation = routes.plugin_invocation()?;
    let result = tokio::time::timeout(
        timeout,
        call_plugin(
            invocation,
            PluginCall {
                grpc_authority: &projected.deployment.grpc_authority,
                plugin_id: &manifest.plugin_id,
                operation: &req.capability_id,
                app_id: &app,
                user_id: Some(user),
                request_id,
                trace_id: ctx.trace_id(),
                payload,
                ticket: &ticket,
                reauthentication_proof: None,
            },
            manifest,
            timeout,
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

fn sign_user_call(
    signer: Option<&PluginCallSigner>,
    projected: &ResolvedPlugin,
    request: &CapabilityDispatchCommand,
    user: &str,
    request_id: &str,
    timeout: Duration,
) -> Result<String> {
    let denied =
        || CapabilityError::PolicyDenied("plugin authorization is unavailable or denied".into());
    let now = chrono::Utc::now().timestamp_millis();
    let input = request.payload.as_ref().unwrap_or(&Value::Null);
    let input_sha256 = input_sha256(input).map_err(|_| {
        CapabilityError::from(
            ErrorBuilder::new(ErrorCode::InvalidParameter, "INVALID_CAPABILITY_REQUEST")
                .build_error(),
        )
    })?;
    let claims = PluginCallClaims {
        app_id: projected.grant.app_id.clone(),
        plugin_id: projected.grant.plugin_id.clone(),
        plugin_version: projected.grant.plugin_version.clone(),
        manifest_digest: projected.grant.manifest_digest.clone(),
        deployment_id: projected.deployment.deployment_id.clone(),
        grant_id: projected.grant.grant_id.clone(),
        grant_revision: projected.grant.revision,
        configuration_digest: projected.configuration_digest.clone(),
        actor_id: user.into(),
        operation: request.capability_id.clone(),
        request_id: request_id.into(),
        jti: uuid::Uuid::new_v4().to_string(),
        input_sha256,
        conversation_id: request.conversation_id.clone(),
        issued_at_ms: now,
        expires_at_ms: now
            .saturating_add(timeout.as_millis().min(120000) as i64)
            .min(projected.grant.valid_until_ms),
    };
    signer
        .ok_or_else(denied)?
        .sign(&claims, now)
        .map_err(|_| denied())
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
