//! Projects the approved plugin surfaces and navigation for one application's client catalog.

use std::collections::{BTreeMap, BTreeSet};

use flare_im_core_capability_core::plugin::{
    manifest::{PluginOperation, UiContributionKind},
    ui::{ClientPlugin, UiCatalogRequest},
};

mod targets;

use super::{
    Arc, CapabilityDispatchResult, CapabilityError, CapabilityPolicyBackend, PluginRouteBook,
    Result, Value, authorize_projected_user_operation, projection_lapsed, read_plugin_snapshot,
    validate_plugin_snapshot,
};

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
/// The descriptor's variant selection is cached per projection. Authorization and target
/// pruning run on every request.
pub(super) async fn client_ui_catalog(
    app: &str,
    user: &str,
    request_id: &str,
    routes: &PluginRouteBook,
    policy: &Arc<dyn CapabilityPolicyBackend>,
    request: &UiCatalogRequest,
) -> Result<CapabilityDispatchResult> {
    use crate::application::handlers::query::catalog_selection::CatalogSelectionMetrics;
    use flare_im_core_capability_core::plugin::ui::{
        UI_CATALOG_OPERATION, UiCatalog, UiCatalogFull, UiCatalogResponse, UiCatalogUnchanged,
        UiUnavailablePlugin, UiUnavailableReason,
    };
    let descriptor = &request.descriptor;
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
    };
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
            let (entry, outcomes) =
                catalog_plugin((app, user), policy, descriptor, projected, &selection, now).await;
            for outcome in outcomes {
                metrics.record_outcome(outcome);
            }
            match entry {
                CatalogPluginEntry::Listed(plugin) => {
                    result.valid_until_ms = result.valid_until_ms.min(grant.valid_until_ms);
                    result.plugins.push(plugin);
                }
                CatalogPluginEntry::Unavailable(reason) => note(&grant.plugin_id, reason),
                CatalogPluginEntry::Hidden => {}
            }
        }
        targets::resolve_catalog_targets(&mut result.plugins, &snapshot, descriptor.platform, now);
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
    if result.valid_until_ms <= chrono::Utc::now().timestamp_millis() {
        return Err(projection_lapsed());
    }
    let encoding_failed = |_| CapabilityError::System("plugin UI encoding failed".into());
    let digest = result.digest().map_err(|_| encoding_failed(()))?;
    let response = if request.digest.as_deref() == Some(digest.as_str()) {
        UiCatalogResponse::Unchanged(UiCatalogUnchanged::new(
            result.version,
            result.valid_until_ms,
        ))
    } else {
        UiCatalogResponse::Full(UiCatalogFull {
            digest,
            catalog: result,
        })
    };
    let value = serde_json::to_value(response).map_err(|_| encoding_failed(()))?;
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
    Listed(ClientPlugin),
    Unavailable(flare_im_core_capability_core::plugin::ui::UiUnavailableReason),
    /// Declares no client surface: nothing to list and nothing to explain.
    Hidden,
}

async fn catalog_plugin(
    actor: (&str, &str),
    policy: &Arc<dyn CapabilityPolicyBackend>,
    descriptor: &flare_im_core_capability_core::plugin::ui::ClientUiDescriptor,
    projected: &flare_im_core_capability_core::plugin::runtime::ResolvedPlugin,
    selection: &crate::application::handlers::query::catalog_selection::SnapshotSelection,
    now: i64,
) -> (CatalogPluginEntry, Vec<&'static str>) {
    use flare_im_core_capability_core::plugin::ui::UiUnavailableReason;
    let grant = &projected.grant;
    let manifest = projected.manifest();
    let (operations, permissions, stopped) = user_operations(actor, policy, projected, now).await;
    let (declared_client_surfaces, extensions, outcomes) =
        catalog_extensions(descriptor, projected, selection, &permissions);
    if extensions.contributions.is_empty() && operations.is_empty() {
        let entry = if !declared_client_surfaces {
            CatalogPluginEntry::Hidden
        } else if stopped {
            CatalogPluginEntry::Unavailable(UiUnavailableReason::Disabled)
        } else {
            CatalogPluginEntry::Unavailable(UiUnavailableReason::NoPermission)
        };
        return (entry, outcomes);
    }
    let http_routes = operations
        .iter()
        .filter_map(|id| {
            let mut binding = manifest.operation(id)?.http.clone()?;
            binding.max_body_bytes = Some(binding.max_body_bytes.unwrap_or(
                flare_im_core_capability_core::plugin::manifest::DEFAULT_HTTP_BODY_BYTES,
            ));
            Some((id.clone(), binding))
        })
        .collect();
    let query_operations = operations_where(manifest, &operations, PluginOperation::is_query);
    let transient_operations = operations_where(manifest, &operations, |op| op.transient);
    let sealed_operations = operations
        .iter()
        .filter_map(|id| {
            let op = manifest.operation(id)?;
            if !op.is_command() {
                return None;
            }
            Some((id.clone(), op.sealed.clone()?))
        })
        .collect();
    (
        CatalogPluginEntry::Listed(ClientPlugin {
            plugin_id: manifest.plugin_id.clone(),
            version: manifest.version.clone(),
            manifest_digest: grant.manifest_digest.clone(),
            grant_revision: grant.revision,
            extensions,
            operations,
            http_routes,
            errors: manifest.errors.clone(),
            query_operations,
            transient_operations,
            sealed_operations,
            flow_targets: BTreeSet::new(),
            navigation_targets: BTreeSet::new(),
            dependency_aliases: BTreeMap::new(),
            configuration: client_configuration(manifest, projected),
        }),
        outcomes,
    )
}

/// The user operations of `projected` a client may call: approved by the installation with all
/// their permissions, neither admin nor lifecycle, not closed by a feature and not stopped by an
/// emergency switch. Also the permissions those operations hold, and whether anything was
/// stopped (a closed contribution counts).
async fn user_operations(
    (app, user): (&str, &str),
    policy: &Arc<dyn CapabilityPolicyBackend>,
    projected: &flare_im_core_capability_core::plugin::runtime::ResolvedPlugin,
    now: i64,
) -> (
    std::collections::BTreeSet<String>,
    std::collections::BTreeSet<String>,
    bool,
) {
    use flare_im_core_service_kit::plugin_platform::{PLUGIN_DISABLED, PLUGIN_FEATURE_DISABLED};
    let manifest = projected.manifest();
    let closed = projected.closed();
    let mut operations = std::collections::BTreeSet::new();
    let mut permissions = std::collections::BTreeSet::new();
    let mut stopped = !closed.contributions.is_empty();
    for operation in manifest.operation_ids() {
        if let Err(error) =
            authorize_projected_user_operation(projected, app, user, &operation, policy, now).await
        {
            stopped |= matches!(
                error.plugin_code(),
                Some(PLUGIN_DISABLED | PLUGIN_FEATURE_DISABLED)
            );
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
    use crate::application::handlers::query::catalog_selection::{
        OMITTED_WEB_ONLY, select_contributions,
    };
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
    let declared_client_surfaces = selected
        .iter()
        .any(|s| s.outcome != OMITTED_WEB_ONLY && s.contribution.kind != UiContributionKind::Flow);
    let eligible: Vec<_> = selected
        .iter()
        .filter(|s| {
            !closed.contributions.contains(&s.contribution.id)
                && s.contribution
                    .required_permissions
                    .iter()
                    .all(|p| permissions.contains(p))
        })
        .collect();
    let supports_platform = manifest
        .client_extensions
        .platforms
        .contains(&descriptor.platform);
    let ready_pages: BTreeMap<_, _> = eligible
        .iter()
        .filter_map(|s| {
            (supports_platform
                && s.contribution.kind == UiContributionKind::Page
                && s.contribution.upgrade.is_none())
            .then_some((s.contribution.id.as_str(), &s.contribution))
        })
        .collect();
    let mut outcomes = Vec::new();
    let mut extensions = manifest.client_extensions.clone();
    extensions.contributions = eligible
        .iter()
        .filter_map(|s| {
            if s.outcome == OMITTED_WEB_ONLY {
                outcomes.push(s.outcome);
                return None;
            }
            let mut contribution = s.contribution.clone();
            if contribution.kind == UiContributionKind::Flow {
                let entry = ready_pages.get(contribution.entry.as_deref()?)?;
                // The catalog reader identifies contributions by schema version and reads
                // their document. The journey borrows only its entry's display title.
                contribution.schema_version = entry.schema_version;
                contribution.schema.title.clone_from(&entry.schema.title);
            }
            outcomes.push(s.outcome);
            Some(contribution)
        })
        .collect();
    extensions.web_bundles = catalog_web_bundles(
        &extensions.contributions,
        &projected.web_bundles,
        descriptor.platform,
    );
    (declared_client_surfaces, extensions, outcomes)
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
