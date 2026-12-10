//! Resolve declarative and bridge targets against the authorized application catalog.

use std::collections::{BTreeMap, BTreeSet};

use flare_im_core_capability_core::plugin::{
    PluginManifest,
    manifest::{ClientPlatform, FlowRef, TargetRef, UiContribution, UiContributionKind},
    runtime::PluginRuntimeSnapshot,
    ui::{ClientPlugin, UiActionContinuation, UiActionTarget},
};

#[derive(Default)]
struct Destinations {
    pages: BTreeSet<String>,
    flows: BTreeSet<String>,
    flow_entries: BTreeSet<String>,
    navigable: bool,
}

impl Destinations {
    fn of(plugin: &ClientPlugin, platform: ClientPlatform) -> Self {
        let mut destinations = Self::default();
        let supports_platform = plugin.extensions.platforms.contains(&platform);
        for contribution in &plugin.extensions.contributions {
            match contribution.kind {
                UiContributionKind::Page => {
                    destinations.pages.insert(contribution.id.clone());
                    destinations.navigable |= supports_platform && contribution.upgrade.is_none();
                }
                UiContributionKind::Flow => {
                    destinations.flows.insert(contribution.id.clone());
                    destinations.flow_entries.extend(contribution.entry.clone());
                }
                _ => {}
            }
        }
        destinations
    }
}

type CatalogDestinations = BTreeMap<String, Destinations>;
type ResolvedFlows = BTreeMap<FlowRef, String>;

pub(super) fn resolve_catalog_targets(
    plugins: &mut [ClientPlugin],
    snapshot: &PluginRuntimeSnapshot,
    platform: ClientPlatform,
    now: i64,
) {
    let destinations = plugins
        .iter()
        .map(|plugin| (plugin.plugin_id.clone(), Destinations::of(plugin, platform)))
        .collect();
    let enabled: BTreeMap<_, _> = snapshot
        .plugins
        .iter()
        .filter(|projected| {
            let grant = &projected.grant;
            grant.enabled && !grant.revoked && !grant.suspended && grant.in_effect(now)
        })
        .map(|projected| (projected.grant.plugin_id.as_str(), projected.manifest()))
        .collect();
    let reachable_version = |id: &str| enabled.get(id).map(|member| member.version.as_str());
    for plugin in plugins {
        let manifest = enabled[plugin.plugin_id.as_str()];
        let aliases: BTreeMap<_, _> = manifest
            .dependency_choices
            .iter()
            .filter_map(|choice| {
                let id = manifest
                    .resolve_choice(&choice.alias, reachable_version)
                    .ok()?;
                Some((choice.alias.clone(), id.to_owned()))
            })
            .collect();
        let direct: BTreeSet<_> = manifest
            .dependencies
            .iter()
            .filter_map(|dependency| {
                let id = dependency.plugin_id.as_str();
                manifest.requires(id, reachable_version(id)?).then_some(id)
            })
            .collect();
        apply_targets(plugin, manifest, &destinations, aliases, &direct);
    }
}

fn apply_targets(
    plugin: &mut ClientPlugin,
    manifest: &PluginManifest,
    destinations: &CatalogDestinations,
    aliases: BTreeMap<String, String>,
    direct: &BTreeSet<&str>,
) {
    let navigable = |id: &str| destinations.get(id).is_some_and(|entry| entry.navigable);
    plugin.navigation_targets = direct
        .iter()
        .copied()
        .chain(aliases.values().map(String::as_str))
        .filter(|id| navigable(id))
        .map(str::to_owned)
        .chain(
            aliases
                .iter()
                .filter(|(_, id)| navigable(id))
                .map(|(alias, _)| format!("@{alias}")),
        )
        .collect();
    let flows = manifest_flow_references(manifest)
        .into_iter()
        .filter_map(|reference| {
            let provider = match TargetRef::parse(
                reference.plugin_id.as_deref().unwrap_or(&plugin.plugin_id),
            )? {
                TargetRef::Dependency(alias) => aliases.get(alias)?.as_str(),
                TargetRef::Plugin(id) if id == plugin.plugin_id || direct.contains(id) => id,
                TargetRef::Plugin(_) => return None,
            };
            let flow = format!("{provider}.{}", reference.flow);
            let provider = provider.to_owned();
            destinations
                .get(&provider)?
                .flows
                .contains(&flow)
                .then_some((reference, provider))
        })
        .collect::<ResolvedFlows>();
    prune_actions(plugin, destinations, &aliases, &flows);
    plugin.flow_targets = flows.into_keys().collect();
    plugin.dependency_aliases = aliases;
}

fn manifest_flow_references(manifest: &PluginManifest) -> BTreeSet<FlowRef> {
    let documents = manifest
        .client_extensions
        .contributions
        .iter()
        .flat_map(|contribution| {
            std::iter::once(&contribution.schema)
                .chain(contribution.detail.iter().map(|detail| &detail.document))
                .chain(contribution.variants.iter().flat_map(|variant| {
                    variant
                        .schema
                        .iter()
                        .chain(variant.detail.iter().map(|detail| &detail.document))
                }))
        });
    documents
        .flat_map(|document| &document.actions)
        .flat_map(|action| {
            let continuation = match &action.continuation {
                Some(UiActionContinuation::Flow(flow)) => Some(flow.flow_ref()),
                _ => None,
            };
            [flow_reference(&action.target), continuation]
                .into_iter()
                .flatten()
        })
        .chain(
            manifest
                .client_extensions
                .web_bundles
                .iter()
                .flat_map(|bundle| bundle.flows.iter().cloned()),
        )
        .collect()
}

fn flow_reference(target: &UiActionTarget) -> Option<FlowRef> {
    let UiActionTarget::Flow {
        plugin_id, flow, ..
    } = target
    else {
        return None;
    };
    Some(FlowRef {
        plugin_id: plugin_id.clone(),
        flow: flow.clone(),
    })
}

fn rewrite_flows(contribution: &mut UiContribution, flows: &ResolvedFlows) {
    // The selector expands the chosen variant and adopts its declarative fallback here.
    let documents = std::iter::once(&mut contribution.schema).chain(
        contribution
            .detail
            .iter_mut()
            .map(|detail| &mut detail.document),
    );
    for action in documents.flat_map(|document| &mut document.actions) {
        if let Some(provider) =
            flow_reference(&action.target).and_then(|reference| flows.get(&reference))
            && let UiActionTarget::Flow { plugin_id, .. } = &mut action.target
        {
            // The concrete provider and relative flow ID identify the contribution.
            *plugin_id = Some(provider.clone());
        }
        if let Some(UiActionContinuation::Flow(flow)) = &mut action.continuation
            && let Some(provider) = flows.get(&flow.flow_ref())
        {
            flow.plugin_id = Some(provider.clone());
        }
    }
}

fn prune_actions(
    plugin: &mut ClientPlugin,
    destinations: &CatalogDestinations,
    aliases: &BTreeMap<String, String>,
    flows: &ResolvedFlows,
) {
    let local = &destinations[&plugin.plugin_id];
    for contribution in &mut plugin.extensions.contributions {
        let is_entry = local.flow_entries.contains(&contribution.id);
        contribution.retain_targets_with_pages(
            |target| match target {
                UiActionTarget::Operation { operation } => plugin.operations.contains(operation),
                UiActionTarget::Flow { .. } => {
                    flow_reference(target).is_some_and(|reference| flows.contains_key(&reference))
                }
                UiActionTarget::Complete { .. } => is_entry,
                // Page mapping checks the destination. Selection checks native capabilities.
                UiActionTarget::Page { .. } | UiActionTarget::Native { .. } => true,
            },
            |plugin_id, page| {
                rewrite_page(plugin_id, page, &plugin.plugin_id, aliases, destinations)
            },
        );
        rewrite_flows(contribution, flows);
        contribution
            .tabs
            .retain(|tab| local.pages.contains(&tab.page));
    }
}

fn rewrite_page(
    plugin_id: &mut Option<String>,
    page: &mut String,
    source: &str,
    aliases: &BTreeMap<String, String>,
    destinations: &CatalogDestinations,
) -> bool {
    let contains_page = |id: &str, page: &str| {
        destinations
            .get(id)
            .is_some_and(|entry| entry.pages.contains(page))
    };
    match TargetRef::parse(plugin_id.as_deref().unwrap_or(source)) {
        Some(TargetRef::Plugin(id)) => contains_page(id, page),
        Some(TargetRef::Dependency(alias)) => {
            let Some(id) = aliases.get(alias) else {
                return false;
            };
            let full_page = format!("{id}.{page}");
            if !contains_page(id, &full_page) {
                return false;
            }
            *plugin_id = Some(id.clone());
            *page = full_page;
            true
        }
        None => false,
    }
}
