//! 远程能力动态分发：按 `capability_id` 选择已注册插件并执行 `ExtensionPluginService.Call`。

use std::sync::Arc;
use std::time::Duration;

use flare_grpc_proto::capability::RegisteredPluginInstance;
use flare_im_server_runtime_base::context::Ctx;
use serde_json::Value;

use crate::application::handlers::PluginRouteBook;
use crate::domain::capability::CapabilityPolicyBackend;
use crate::domain::capability::{
    CapabilityDispatchCommand, CapabilityDispatchResult, CapabilityError, PluginCall,
    PluginInvocationPort, PluginRefusal, PluginReply, Result, VerifiedDispatchOrigin,
    require_dispatch_tenant,
};
use flare_im_core_capability_core::plugin::{
    authorization::PluginInvocation, invocation::PluginCallClaims, resource::HostCapability,
};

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
        Invoked::Plugin(call) => complete_call(routes, req, *call).await,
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
    tenant: String,
    /// The snapshot the call was authorized against, and the plugin's place in it.
    snapshot: Arc<flare_im_core_capability_core::plugin::runtime::PluginRuntimeSnapshot>,
    plugin: usize,
    declares_publish: bool,
}

fn plugin_denied(code: &str, message: &str) -> CapabilityError {
    CapabilityError::plugin(code, message)
}

/// No projection serves `tenant`. Either nothing is installed, or the control plane stopped
/// renewing the projection for a while (the platform stalled or restarted): the plugins are
/// still installed, so that is a temporary outage the client may retry, never "not installed".
async fn no_projection(
    reader: &dyn crate::domain::repository::PluginAuthorizationReader,
    tenant: &str,
) -> CapabilityError {
    match reader.plugin_projection_lapsed(tenant).await {
        Ok(false) => plugin_denied(
            flare_im_core_service_kit::plugin_platform::PLUGIN_NOT_INSTALLED,
            "no plugin is installed for this application",
        ),
        Ok(true) => CapabilityError::System(LAPSED_PROJECTION.into()),
        Err(_) => CapabilityError::System("plugin authorization is unavailable".into()),
    }
}

const LAPSED_PROJECTION: &str = "the plugin projection of this application lapsed";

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
/// v2 §2): the plugin is enabled for the tenant (in the projection, not revoked, inside its lease),
/// the operation is one of its user operations (neither an admin nor a lifecycle operation) and
/// approved by the installation, no emergency switch stops it, and no feature the application
/// closed or left unpublished gates it. The caller is the tenant's authenticated user (the verified dispatch origin). Every user of the tenant holds the
/// permissions the installation approved: who may do what inside the plugin (members, roles) is
/// the plugin's own rule, checked through the resource bridge. No per-user grant is read.
async fn authorize_user_operation(
    snapshot: &flare_im_core_capability_core::plugin::runtime::PluginRuntimeSnapshot,
    tenant: &str,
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
        .ensure_not_suspended(tenant, operation)
        .await
        .map_err(|error| match error {
            CapabilityError::PolicyDenied(_) => {
                plugin_denied(PLUGIN_DISABLED, "plugin operation is stopped")
            }
            other => other,
        })?;
    projected
        .authorize(&PluginInvocation {
            tenant_id: tenant,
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
    let tenant = require_dispatch_tenant(req)?;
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
        .require_user_binding(&tenant, user, request_id)
        .map_err(|_| denied(()))?;
    if req.capability_id == flare_im_core_capability_core::plugin::ui::UI_CATALOG_OPERATION {
        let descriptor = super::catalog_selection::read_descriptor(
            req.payload.as_ref(),
            routes.catalog_selection.web_bundles(),
        )?;
        return client_ui_catalog(&tenant, request_id, routes, policy, &descriptor)
            .await
            .map(Invoked::Answered);
    }
    let reader = routes.authorization.as_ref().ok_or_else(|| denied(()))?;
    let Some(snapshot) = reader
        .plugin_snapshot(&tenant)
        .await
        .map_err(|_| denied(()))?
    else {
        return Err(no_projection(reader.as_ref(), &tenant).await);
    };
    let now = chrono::Utc::now().timestamp_millis();
    snapshot.validate(now).map_err(|_| {
        plugin_denied(
            flare_im_core_service_kit::plugin_platform::PLUGIN_DISABLED,
            "the plugin projection of this application lapsed",
        )
    })?;
    let plugin =
        authorize_user_operation(&snapshot, &tenant, user, &req.capability_id, policy, now).await?;
    let projected = &snapshot.plugins[plugin];
    let manifest = projected.manifest();
    let operation = manifest
        .operation(&req.capability_id)
        .ok_or_else(|| denied(()))?;
    let timeout = timeout.min(Duration::from_millis(u64::from(operation.timeout_ms)));
    let input = req.payload.as_ref().unwrap_or(&Value::Null);
    card_binding_guard(routes, &tenant, manifest, req, input).await?;
    let claims = PluginCallClaims {
        tenant_id: tenant.clone(),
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
    let endpoint = RegisteredPluginInstance {
        plugin_id: manifest.plugin_id.clone(),
        plugin_version: manifest.version.clone(),
        api_version: manifest.api_version.clone(),
        manifest_sha256: projected
            .grant
            .manifest_digest
            .trim_start_matches("sha256:")
            .into(),
        declared_operations: manifest.operation_ids().into_iter().collect(),
        capability_id: req.capability_id.clone(),
        grpc_authority: projected.deployment.grpc_authority.clone(),
        unverified: false,
        labels: Default::default(),
    };
    let invocation = routes.plugin_invocation()?;
    let result = tokio::time::timeout(
        timeout,
        invoke_once(ctx, req, &endpoint, invocation, timeout, &ticket),
    )
    .await
    .map_err(|_| CapabilityError::Timeout("plugin invocation deadline exceeded".into()))??;
    let declares_publish = operation
        .host_capabilities
        .contains(&HostCapability::EntityStatePublish);
    Ok(Invoked::Plugin(Box::new(InvokedCall {
        result,
        tenant,
        snapshot,
        plugin,
        declares_publish,
    })))
}

/// After a successful plugin call: post the card the result carries (`data.message`, replaced by
/// `data.posted`), then publish its `data.sharedState`.
async fn complete_call(
    routes: &PluginRouteBook,
    req: &CapabilityDispatchCommand,
    call: InvokedCall,
) -> Result<CapabilityDispatchResult> {
    let InvokedCall {
        mut result,
        tenant,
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
                    tenant_id: &tenant,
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
        &tenant,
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
    tenant: &str,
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
        .binding_by_message(tenant, message_id)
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
    tenant: &str,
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
                tenant,
                plugin_id,
                "plugin returned a malformed sharedState; not published"
            );
            return;
        }
    };
    let Some(publisher) = routes.state_publisher.clone() else {
        tracing::debug!(tenant, plugin_id, entity = %state.entity, "plugin shared state publishing is not configured");
        return;
    };
    if !declares_publish {
        publisher
            .metrics()
            .record(PublishSource::Invocation, "undeclared");
        tracing::warn!(tenant, plugin_id, entity = %state.entity, "operation does not declare im.plugin.entity_state.publish; sharedState not published");
        return;
    }
    let Some(conversation_id) = conversation_id.map(str::to_owned) else {
        publisher
            .metrics()
            .record(PublishSource::Invocation, "unbound");
        tracing::debug!(tenant, plugin_id, entity = %state.entity, "call without a conversation; sharedState not published");
        return;
    };
    let (tenant, plugin_id) = (tenant.to_owned(), plugin_id.to_owned());
    tokio::spawn(async move {
        let entity = state.entity.clone();
        let version = state.version;
        if let Err(error) = publisher
            .submit(
                &tenant,
                &plugin_id,
                PublishScope::Conversation(&conversation_id),
                state,
                PublishSource::Invocation,
            )
            .await
        {
            tracing::warn!(%error, %tenant, %plugin_id, %conversation_id, %entity, version, "call result sharedState not published");
        }
    });
}

#[cfg(test)]
#[path = "remote_dispatch_tests.rs"]
mod tests;

async fn invoke_once(
    ctx: &Ctx,
    req: &CapabilityDispatchCommand,
    endpoint: &RegisteredPluginInstance,
    invocation: &dyn PluginInvocationPort,
    timeout: Duration,
    ticket: &str,
) -> Result<CapabilityDispatchResult> {
    let tenant_id = require_dispatch_tenant(req)?;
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
        .require_user_binding(&tenant_id, &user_id, &request_id)
        .map_err(|_| CapabilityError::PolicyDenied("dispatch identity mismatch".into()))?;
    call_plugin(
        invocation,
        PluginCall {
            grpc_authority: &endpoint.grpc_authority,
            plugin_id: &endpoint.plugin_id,
            operation: &req.capability_id,
            tenant_id: &tenant_id,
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

// Fail closed for command identities declared through properties, required,
// references or composed schemas. Payload keys are checked again by the host authority.
fn schema_has_command_identity(value: &Value) -> bool {
    match value {
        Value::Object(fields) => fields.iter().any(|(key, value)| {
            matches!(key.as_str(), "commandId" | "command_id") || schema_has_command_identity(value)
        }),
        Value::Array(items) => items.iter().any(schema_has_command_identity),
        Value::String(value) => matches!(value.as_str(), "commandId" | "command_id"),
        _ => false,
    }
}

/// Leased data from the local control projection; never from the marketplace.
///
/// Every authenticated user of the tenant sees the same catalog: each enabled plugin with the user
/// operations its installation approved (admin and lifecycle operations never reach clients) that
/// no emergency switch stops and no closed feature gates, and the client contributions those
/// operations keep, less the contributions a closed feature names. Plugins the
/// tenant has but the viewer cannot use are listed in `unavailable` with the reason (disabled,
/// not installed after a revocation, nothing offered), so a card of one
/// says why it is inert. One plugin's problem never fails the catalog.
///
/// Each contribution goes out as the first variant the client's `descriptor` satisfies, or as
/// an upgrade placeholder ([`super::catalog_selection`]); the selection is cached per projection
/// version and descriptor, the checks above run on every request.
async fn client_ui_catalog(
    tenant: &str,
    request_id: &str,
    routes: &PluginRouteBook,
    policy: &Arc<dyn CapabilityPolicyBackend>,
    descriptor: &flare_im_core_capability_core::plugin::ui::ClientUiDescriptor,
) -> Result<CapabilityDispatchResult> {
    use super::catalog_selection::CatalogSelectionMetrics;
    use flare_im_core_capability_core::plugin::ui::{
        UI_CATALOG_OPERATION, UiCatalog, UiUnavailablePlugin, UiUnavailableReason,
    };
    let metrics = CatalogSelectionMetrics::registered();
    let descriptor_hash = descriptor.hash();
    metrics.record_descriptor(&descriptor_hash);
    let now = chrono::Utc::now().timestamp_millis();
    let snapshot = catalog_snapshot(tenant, routes).await?;
    let mut result = UiCatalog {
        tenant_id: tenant.into(),
        version: 0,
        valid_until_ms: now + 30000,
        plugins: vec![],
        unavailable: vec![],
        payment_provider: None,
    };
    // Commands a reauthenticate host flow may call, listed only for a plugin that declares
    // that capability (decided once the plugin's surfaces are known).
    let mut authorized_transients: std::collections::BTreeMap<
        String,
        std::collections::BTreeSet<String>,
    > = Default::default();
    let mut unavailable: std::collections::BTreeMap<String, UiUnavailableReason> =
        Default::default();
    let mut note = |plugin_id: &str, reason: UiUnavailableReason| {
        // A disabled version says more than a revoked one.
        let entry = unavailable.entry(plugin_id.to_owned()).or_insert(reason);
        if reason == UiUnavailableReason::Disabled {
            *entry = reason;
        }
    };
    if let Some(snapshot) = snapshot {
        snapshot
            .validate(now)
            .map_err(|_| CapabilityError::PolicyDenied("plugin catalog expired".into()))?;
        result.version = snapshot.version;
        result.valid_until_ms = snapshot.valid_until_ms.min(now.saturating_add(30000));
        let selection =
            routes
                .catalog_selection
                .selection(tenant, &snapshot, descriptor, &descriptor_hash);
        for projected in &snapshot.plugins {
            let grant = &projected.grant;
            if grant.revoked {
                note(&grant.plugin_id, UiUnavailableReason::NotInstalled);
                continue;
            }
            if !grant.enabled || grant.suspended || !grant.in_effect(now) {
                note(&grant.plugin_id, UiUnavailableReason::Disabled);
                continue;
            }
            match catalog_plugin(tenant, policy, descriptor, projected, &selection).await {
                CatalogPluginEntry::Listed {
                    plugin,
                    transients,
                    outcomes,
                } => {
                    for outcome in outcomes {
                        metrics.record_outcome(outcome);
                    }
                    result.valid_until_ms = result.valid_until_ms.min(grant.valid_until_ms);
                    authorized_transients.insert(plugin.plugin_id.clone(), transients);
                    result.plugins.push(plugin);
                }
                CatalogPluginEntry::Unavailable(reason) => note(&grant.plugin_id, reason),
                CatalogPluginEntry::Hidden => {}
            }
        }
    }
    resolve_catalog_targets(&mut result.plugins, authorized_transients);
    let available: std::collections::BTreeSet<&str> = result
        .plugins
        .iter()
        .map(|p| p.plugin_id.as_str())
        .collect();
    result.unavailable = unavailable
        .into_iter()
        .filter(|(plugin_id, _)| !available.contains(plugin_id.as_str()))
        .map(|(plugin_id, reason)| UiUnavailablePlugin { plugin_id, reason })
        .collect();
    result.payment_provider = crate::domain::plugin::payment_provider::catalog_payment_provider(
        routes.payment_provider.as_deref(),
        &result.plugins,
    );
    let value = serde_json::to_value(result)
        .map_err(|_| CapabilityError::System("plugin UI encoding failed".into()))?;
    Ok(CapabilityDispatchResult::ok(
        request_id,
        "flare.plugin",
        UI_CATALOG_OPERATION,
        value,
    ))
}

/// The tenant's plugin projection for the catalog, or `None` when routing has no authorization
/// reader or the tenant has no projection.
async fn catalog_snapshot(
    tenant: &str,
    routes: &PluginRouteBook,
) -> Result<Option<Arc<flare_im_core_capability_core::plugin::runtime::PluginRuntimeSnapshot>>> {
    let Some(reader) = &routes.authorization else {
        return Ok(None);
    };
    let snapshot = reader
        .plugin_snapshot(tenant)
        .await
        .map_err(|_| CapabilityError::PolicyDenied("plugin catalog unavailable".into()))?;
    // An empty catalog would read as "nothing installed" on every client.
    if snapshot.is_none()
        && reader
            .plugin_projection_lapsed(tenant)
            .await
            .unwrap_or(true)
    {
        return Err(CapabilityError::System(LAPSED_PROJECTION.into()));
    }
    Ok(snapshot)
}

/// What one usable (enabled, in effect) plugin contributes to a client's catalog.
enum CatalogPluginEntry {
    Listed {
        plugin: flare_im_core_capability_core::plugin::ui::ClientPlugin,
        /// The commands a declared reauthenticate flow may call.
        transients: std::collections::BTreeSet<String>,
        outcomes: Vec<&'static str>,
    },
    Unavailable(flare_im_core_capability_core::plugin::ui::UiUnavailableReason),
    /// Declares no client surface: nothing to list and nothing to explain.
    Hidden,
}

async fn catalog_plugin(
    tenant: &str,
    policy: &Arc<dyn CapabilityPolicyBackend>,
    descriptor: &flare_im_core_capability_core::plugin::ui::ClientUiDescriptor,
    projected: &flare_im_core_capability_core::plugin::runtime::ResolvedPlugin,
    selection: &super::catalog_selection::SnapshotSelection,
) -> CatalogPluginEntry {
    use flare_im_core_capability_core::plugin::manifest::OperationMode;
    use flare_im_core_capability_core::plugin::ui::{ClientPlugin, UiUnavailableReason};
    let grant = &projected.grant;
    let manifest = projected.manifest();
    let (operations, permissions, stopped) = user_operations(tenant, policy, projected).await;
    let query_operations =
        operations_where(manifest, &operations, |op| op.mode == OperationMode::Query);
    let transients = operations_where(manifest, &operations, |op| {
        op.mode == OperationMode::Command && !schema_has_command_identity(&op.input_schema)
    });
    // Reached only through a host confirmation (a payment order's operation).
    let transient_operations = operations_where(manifest, &operations, |op| op.transient);
    let configuration = client_configuration(manifest, projected);
    let (declared_client_surfaces, extensions, outcomes) =
        catalog_extensions(descriptor, projected, selection, &permissions);
    if extensions.contributions.is_empty() {
        if !declared_client_surfaces {
            return CatalogPluginEntry::Hidden;
        }
        return CatalogPluginEntry::Unavailable(if stopped {
            UiUnavailableReason::Disabled
        } else {
            UiUnavailableReason::NoPermission
        });
    }
    CatalogPluginEntry::Listed {
        plugin: ClientPlugin {
            plugin_id: manifest.plugin_id.clone(),
            version: manifest.version.clone(),
            manifest_digest: grant.manifest_digest.clone(),
            grant_revision: grant.revision,
            extensions,
            operations,
            query_operations,
            transient_operations,
            configuration,
        },
        transients,
        outcomes,
    }
}

/// The user operations of `projected` a client may call: approved by the installation with all
/// their permissions, neither admin nor lifecycle, not closed by a feature and not stopped by an
/// emergency switch. Also the permissions those operations hold, and whether anything was
/// stopped (a closed contribution counts).
async fn user_operations(
    tenant: &str,
    policy: &Arc<dyn CapabilityPolicyBackend>,
    projected: &flare_im_core_capability_core::plugin::runtime::ResolvedPlugin,
) -> (
    std::collections::BTreeSet<String>,
    std::collections::BTreeSet<String>,
    bool,
) {
    let grant = &projected.grant;
    let manifest = projected.manifest();
    let restricted = restricted_operations(manifest);
    let closed = projected.closed();
    let mut operations = std::collections::BTreeSet::new();
    let mut permissions = std::collections::BTreeSet::new();
    let mut stopped = !closed.contributions.is_empty();
    for operation in manifest.operation_ids() {
        if restricted.contains(&operation)
            || !grant.approved_operations.contains(&operation)
            || !manifest.operation(&operation).is_some_and(|op| {
                op.permission_ids
                    .iter()
                    .all(|p| grant.approved_permissions.contains(p))
            })
        {
            continue;
        }
        if closed.operations.contains(&operation)
            || policy
                .ensure_not_suspended(tenant, &operation)
                .await
                .is_err()
        {
            stopped = true;
            continue;
        }
        if let Some(op) = manifest.operation(&operation) {
            permissions.extend(op.permission_ids.iter().cloned());
        }
        operations.insert(operation);
    }
    (operations, permissions, stopped)
}

/// The operations in `operations` whose manifest declaration satisfies `keep`.
fn operations_where(
    manifest: &flare_im_core_capability_core::plugin::PluginManifest,
    operations: &std::collections::BTreeSet<String>,
    keep: impl Fn(&flare_im_core_capability_core::plugin::manifest::PluginOperation) -> bool,
) -> std::collections::BTreeSet<String> {
    operations
        .iter()
        .filter(|operation| manifest.operation(operation).is_some_and(&keep))
        .cloned()
        .collect()
}

/// The client extensions of `projected` for this client: the selected contributions its
/// permissions allow and no closed feature names, with the web bundles they open. Also whether
/// the plugin declares any client surface for this client, and each kept contribution's
/// selection outcome.
fn catalog_extensions(
    descriptor: &flare_im_core_capability_core::plugin::ui::ClientUiDescriptor,
    projected: &flare_im_core_capability_core::plugin::runtime::ResolvedPlugin,
    selection: &super::catalog_selection::SnapshotSelection,
    permissions: &std::collections::BTreeSet<String>,
) -> (
    bool,
    flare_im_core_capability_core::plugin::manifest::ClientExtensions,
    Vec<&'static str>,
) {
    use super::catalog_selection::select_contributions;
    let grant = &projected.grant;
    let manifest = projected.manifest();
    let closed = projected.closed();
    // The variant this client renders, or its upgrade placeholder; identity, permissions
    // and the feature a contribution belongs to are the same in every variant.
    let selected = selection
        .get(&(grant.plugin_id.clone(), grant.manifest_digest.clone()))
        .cloned()
        .unwrap_or_else(|| {
            select_contributions(
                &manifest.client_extensions.contributions,
                descriptor,
                &projected.web_bundles,
            )
            .into()
        });
    let declared_client_surfaces = !selected.is_empty();
    let mut outcomes = Vec::new();
    let mut extensions = manifest.client_extensions.clone();
    extensions.contributions = selected
        .iter()
        .filter(|s| {
            !closed.contributions.contains(&s.contribution.id)
                && s.contribution
                    .required_permissions
                    .iter()
                    .all(|p| permissions.contains(p))
        })
        .map(|s| {
            outcomes.push(s.outcome);
            s.contribution.clone()
        })
        .collect();
    extensions.web_bundles = catalog_web_bundles(
        &extensions.contributions,
        &projected.web_bundles,
        descriptor.platform,
    );
    (declared_client_surfaces, extensions, outcomes)
}

/// Resolves page navigation only after every destination's installed grant,
/// operation permissions and emergency switches have been checked. A source
/// contribution cannot make an unavailable peer page visible.
fn resolve_catalog_targets(
    plugins: &mut [flare_im_core_capability_core::plugin::ui::ClientPlugin],
    mut authorized_transients: std::collections::BTreeMap<
        String,
        std::collections::BTreeSet<String>,
    >,
) {
    use flare_im_core_capability_core::plugin::ui::UiActionTarget;
    let pages: std::collections::BTreeSet<(String, String)> = plugins
        .iter()
        .flat_map(|plugin| {
            plugin
                .extensions
                .contributions
                .iter()
                .filter(|c| {
                    c.kind
                        == flare_im_core_capability_core::plugin::manifest::UiContributionKind::Page
                })
                .map(|c| (plugin.plugin_id.clone(), c.id.clone()))
        })
        .collect();
    for plugin in plugins.iter_mut() {
        for contribution in &mut plugin.extensions.contributions {
            contribution.retain_targets(|target| match target {
                UiActionTarget::Operation { operation } => plugin.operations.contains(operation),
                UiActionTarget::Page { plugin_id, page } => pages.contains(&(
                    plugin_id.as_ref().unwrap_or(&plugin.plugin_id).clone(),
                    page.clone(),
                )),
                // Selection already required every native capability of the variant.
                UiActionTarget::Native { .. } => true,
            });
        }
        // Next to the operations the manifest marks transient: the commands a declared
        // reauthenticate flow may call.
        if plugin
            .extensions
            .native_capabilities
            .contains(&flare_im_core_capability_core::plugin::ui::NativeCapability::Reauthenticate)
        {
            plugin.transient_operations.extend(
                authorized_transients
                    .remove(&plugin.plugin_id)
                    .unwrap_or_default(),
            );
        }
    }
}

/// The web bundles of a plugin's catalog entry: the served bundles (approved in the registry, not
/// withdrawn, projected with this application's addresses and approved bridge permissions) that a
/// selected contribution opens, in the order the version serves them, each once. The unpacked
/// files' base (`files`) goes to Web and Tauri only; the other clients read the `.fwb` file.
/// No bundle goes out that no contribution opens, so a client never fetches code it cannot reach.
pub(crate) fn catalog_web_bundles(
    contributions: &[flare_im_core_capability_core::plugin::manifest::UiContribution],
    served: &[flare_im_core_capability_core::plugin::bundle::WebBundleDecl],
    platform: flare_im_core_capability_core::plugin::manifest::ClientPlatform,
) -> Vec<flare_im_core_capability_core::plugin::bundle::WebBundleDecl> {
    use flare_im_core_capability_core::plugin::manifest::ClientPlatform;
    let opened: std::collections::BTreeSet<&str> = contributions
        .iter()
        .filter_map(|c| c.bundle.as_ref().map(|bundle| bundle.id.as_str()))
        .collect();
    let file_reader = matches!(platform, ClientPlatform::Web | ClientPlatform::Tauri);
    served
        .iter()
        .filter(|bundle| opened.contains(bundle.id.as_str()))
        .map(|bundle| {
            let mut entry = bundle.clone();
            if !file_reader {
                entry.files = None;
            }
            entry
        })
        .collect()
}

/// The client-visible configuration of a projected plugin: the projection's subset, kept to the
/// top-level keys the manifest marks `x-flare-client-visible` and to the protocol size limit. A
/// subset outside those bounds is dropped (logged), never sent partially.
fn client_configuration(
    manifest: &flare_im_core_capability_core::plugin::PluginManifest,
    projected: &flare_im_core_capability_core::plugin::runtime::ResolvedPlugin,
) -> serde_json::Map<String, Value> {
    if projected.client_configuration.is_empty() {
        return Default::default();
    }
    manifest
        .client_visible_configuration(&Value::Object(projected.client_configuration.clone()))
        .unwrap_or_else(|_| {
            tracing::warn!(
                plugin_id = %manifest.plugin_id,
                "client-visible plugin configuration exceeds its limit; not sent to clients"
            );
            Default::default()
        })
}
