//! Projects the approved plugin surfaces and navigation for one application's client catalog.

use std::collections::{BTreeMap, BTreeSet};

use flare_im_core_capability_core::plugin::{
    manifest::{TargetRef, UiContributionKind},
    runtime::PluginRuntimeSnapshot,
    ui::{ClientPlugin, UiActionTarget},
};

use super::{
    Arc, CapabilityDispatchResult, CapabilityError, CapabilityPolicyBackend, PluginRouteBook,
    Result, Value, read_plugin_snapshot, restricted_operations, validate_plugin_snapshot,
};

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
/// Every authenticated user of the app sees the same catalog: each enabled plugin with the user
/// operations its installation approved (admin and lifecycle operations never reach clients) that
/// no emergency switch stops and no closed feature gates, and the client contributions those
/// operations keep, less the contributions a closed feature names. Plugins the
/// app has but the viewer cannot use are listed in `unavailable` with the reason (disabled,
/// not installed after a revocation, nothing offered), so a card of one
/// says why it is inert. One plugin's problem never fails the catalog.
///
/// Each contribution goes out as the first variant the client's `descriptor` satisfies, or as
/// an upgrade placeholder ([`crate::application::handlers::query::catalog_selection`]); the selection is cached per projection
/// version and descriptor, the checks above run on every request.
pub(super) async fn client_ui_catalog(
    app: &str,
    request_id: &str,
    routes: &PluginRouteBook,
    policy: &Arc<dyn CapabilityPolicyBackend>,
    descriptor: &flare_im_core_capability_core::plugin::ui::ClientUiDescriptor,
) -> Result<CapabilityDispatchResult> {
    use crate::application::handlers::query::catalog_selection::CatalogSelectionMetrics;
    use flare_im_core_capability_core::plugin::ui::{
        UI_CATALOG_OPERATION, UiCatalog, UiUnavailablePlugin, UiUnavailableReason,
    };
    let metrics = CatalogSelectionMetrics::registered();
    let descriptor_hash = descriptor.hash();
    metrics.record_descriptor(&descriptor_hash);
    let snapshot = match &routes.authorization {
        Some(reader) => read_plugin_snapshot(reader.as_ref(), app).await?,
        None => None,
    };
    let now = chrono::Utc::now().timestamp_millis();
    let mut result = UiCatalog {
        app_id: app.into(),
        version: 0,
        valid_until_ms: now + 30000,
        plugins: vec![],
        unavailable: vec![],
        payment_provider: None,
    };
    // Commands a reauthenticate host flow may call, listed only for a plugin that declares
    // that capability (decided once the plugin's surfaces are known).
    let mut authorized_transients = BTreeMap::new();
    let mut unavailable = BTreeMap::new();
    let mut note = |plugin_id: &str, reason: UiUnavailableReason| {
        // A disabled version says more than a revoked one.
        let entry = unavailable.entry(plugin_id.to_owned()).or_insert(reason);
        if reason == UiUnavailableReason::Disabled {
            *entry = reason;
        }
    };
    if let Some(snapshot) = snapshot {
        validate_plugin_snapshot(&snapshot, now)?;
        result.version = snapshot.version;
        result.valid_until_ms = snapshot.valid_until_ms.min(now.saturating_add(30000));
        let selection =
            routes
                .catalog_selection
                .selection(app, &snapshot, descriptor, &descriptor_hash);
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
            match catalog_plugin(app, policy, descriptor, projected, &selection).await {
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
        resolve_catalog_targets(&mut result.plugins, &snapshot, now, authorized_transients);
    }
    let available: BTreeSet<&str> = result
        .plugins
        .iter()
        .map(|p| p.plugin_id.as_str())
        .collect();
    result.unavailable = unavailable
        .into_iter()
        .filter(|(plugin_id, _)| !available.contains(plugin_id.as_str()))
        .map(|(plugin_id, reason)| UiUnavailablePlugin { plugin_id, reason })
        .collect();
    result.payment_provider =
        crate::domain::aggregate::plugin::payment_provider::catalog_payment_provider(
            &routes.payment_provider,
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

/// What one usable (enabled, in effect) plugin contributes to a client's catalog.
#[allow(clippy::large_enum_variant)]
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
    app: &str,
    policy: &Arc<dyn CapabilityPolicyBackend>,
    descriptor: &flare_im_core_capability_core::plugin::ui::ClientUiDescriptor,
    projected: &flare_im_core_capability_core::plugin::runtime::ResolvedPlugin,
    selection: &crate::application::handlers::query::catalog_selection::SnapshotSelection,
) -> CatalogPluginEntry {
    use flare_im_core_capability_core::plugin::manifest::OperationMode;
    use flare_im_core_capability_core::plugin::ui::{ClientPlugin, UiUnavailableReason};
    let grant = &projected.grant;
    let manifest = projected.manifest();
    let (operations, permissions, stopped) = user_operations(app, policy, projected).await;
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
    app: &str,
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
            || policy.ensure_not_suspended(app, &operation).await.is_err()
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
    selection: &crate::application::handlers::query::catalog_selection::SnapshotSelection,
    permissions: &std::collections::BTreeSet<String>,
) -> (
    bool,
    flare_im_core_capability_core::plugin::manifest::ClientExtensions,
    Vec<&'static str>,
) {
    use crate::application::handlers::query::catalog_selection::select_contributions;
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

type CatalogPages = BTreeSet<(String, String)>;

fn catalog_pages(plugins: &[ClientPlugin]) -> CatalogPages {
    plugins
        .iter()
        .flat_map(|plugin| {
            plugin
                .extensions
                .contributions
                .iter()
                .filter(|c| c.kind == UiContributionKind::Page)
                .map(|c| (plugin.plugin_id.clone(), c.id.clone()))
        })
        .collect()
}

fn rewrite_alias_page(
    plugin_id: &mut Option<String>,
    page: &mut String,
    aliases: &BTreeMap<String, String>,
    pages: &CatalogPages,
) -> bool {
    let Some(reference) = plugin_id.as_deref() else {
        return true;
    };
    let alias = match TargetRef::parse(reference) {
        Some(TargetRef::Plugin(_)) => return true,
        Some(TargetRef::Dependency(alias)) => alias,
        None => return false,
    };
    let Some(id) = aliases.get(alias) else {
        return false;
    };
    let target = (id.clone(), format!("{id}.{page}"));
    if !pages.contains(&target) {
        return false;
    }
    let (id, full_page) = target;
    *plugin_id = Some(id);
    *page = full_page;
    true
}

/// Every destination's grant and permissions have been checked before rewriting
/// aliases and pruning unreachable targets and references to removed actions.
fn resolve_catalog_targets(
    plugins: &mut [ClientPlugin],
    snapshot: &PluginRuntimeSnapshot,
    now: i64,
    mut authorized_transients: BTreeMap<String, BTreeSet<String>>,
) {
    let pages = catalog_pages(plugins);
    let enabled: BTreeMap<_, _> = snapshot
        .plugins
        .iter()
        .filter(|projected| {
            let grant = &projected.grant;
            grant.enabled && !grant.revoked && !grant.suspended && grant.in_effect(now)
        })
        .map(|projected| (projected.grant.plugin_id.as_str(), projected.manifest()))
        .collect();
    for plugin in plugins {
        let aliases = enabled
            .get(plugin.plugin_id.as_str())
            .and_then(|manifest| {
                manifest
                    .resolve_choices(|id| enabled.get(id).map(|member| member.version.as_str()))
                    .ok()
            })
            .unwrap_or_default();
        for contribution in &mut plugin.extensions.contributions {
            contribution.retain_targets_with_pages(
                |target| match target {
                    UiActionTarget::Operation { operation } => {
                        plugin.operations.contains(operation)
                    }
                    UiActionTarget::Page { plugin_id, page } => pages.contains(&(
                        plugin_id.as_ref().unwrap_or(&plugin.plugin_id).clone(),
                        page.clone(),
                    )),
                    // Selection already required every native capability of the variant.
                    UiActionTarget::Native { .. } => true,
                },
                |plugin_id, page| rewrite_alias_page(plugin_id, page, &aliases, &pages),
            );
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
fn catalog_web_bundles(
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
