use super::ui_catalog_tests::board_entry;
use super::*;
use flare_im_core_capability_core::plugin::{
    bridge::{BridgeGrant, BridgePermission},
    bundle::BundleManifest,
    manifest::FlowRef,
    ui::{ClientPlugin, UI_CATALOG_OPERATION, UiCatalog},
};
use serde_json::json;

const SOURCE: &str = "plugin.example.source";
const PROVIDER: &str = "plugin.example.provider";
const DIRECT: &str = "plugin.example.direct";

fn manifest(id: &str, contributions: Vec<Value>) -> Value {
    let mut raw: Value =
        serde_json::from_str(&echo_manifest().replace("example.echo", id)).unwrap();
    raw["clientExtensions"] = json!({"platforms":["web"], "contributions":contributions});
    raw
}

fn resolve(raw: Value) -> ResolvedPlugin {
    let mut base = snapshot("http://127.0.0.1:1".into()).plugins.remove(0);
    let id = raw["pluginId"].as_str().unwrap();
    let version = raw["version"].as_str().unwrap();
    base.grant.grant_id = format!("grant-{id}");
    base.grant.plugin_id = id.into();
    base.grant.plugin_version = version.into();
    base.grant.approved_operations = [format!("{id}.run")].into();
    base.grant.approved_permissions = [format!("{id}.run")].into();
    base.deployment.deployment_id = format!("deployment-{id}");
    base.deployment.plugin_id = id.into();
    base.deployment.plugin_version = version.into();
    with_manifest(&base, &raw.to_string())
}

fn projection(mut plugins: Vec<ResolvedPlugin>) -> PluginRuntimeSnapshot {
    let mut projected = snapshot("http://127.0.0.1:1".into());
    for plugin in &mut plugins {
        plugin.grant.valid_from_ms = projected.issued_at_ms;
        plugin.grant.valid_until_ms = projected.valid_until_ms;
    }
    projected.plugins = plugins;
    projected
        .validate(chrono::Utc::now().timestamp_millis())
        .unwrap();
    projected
}

async fn request_catalog(routes: &Arc<PluginRouteBook>, bundle: bool) -> Value {
    let ctx = identity(SignedActorType::User);
    let backend: Arc<dyn CapabilityPolicyBackend> = policy();
    let mut request = command();
    request.capability_id = UI_CATALOG_OPERATION.into();
    request.payload = Some(catalog_payload(bundle));
    dispatch_remote(&ctx, &request, routes, &backend, Duration::from_secs(1))
        .await
        .unwrap()
        .data["catalog"]
        .clone()
}

async fn catalog(plugins: Vec<ResolvedPlugin>, bundle: bool) -> Value {
    let reader = Arc::new(Projection(Mutex::new(Some(projection(plugins)))));
    let routes = Arc::new(PluginRouteBook::new().with_runtime_authorization(reader, None));
    request_catalog(&routes, bundle).await
}

fn plugin<'a>(raw: &'a Value, id: &str) -> &'a Value {
    raw["plugins"]
        .as_array()
        .unwrap()
        .iter()
        .find(|plugin| plugin["pluginId"] == id)
        .unwrap()
}

fn contribution<'a>(plugin: &'a Value, id: &str) -> Option<&'a Value> {
    plugin["extensions"]["contributions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["id"] == id)
}

fn page(id: &str, name: &str, schema: Value) -> Value {
    json!({"kind":"page", "id":format!("{id}.page.{name}"), "schemaVersion":1, "schema":schema,
        "requiredPermissions":[format!("{id}.run")]})
}

fn flow(id: &str, name: &str, entry: &str) -> Value {
    json!({"kind":"flow", "id":format!("{id}.flow.{name}"), "entry":format!("{id}.page.{entry}"),
        "inputSchema":{"type":"object"}, "outputSchema":{"type":"object"}})
}

fn bundle_variant() -> Value {
    json!({"id":"web", "bundle":{"id":"board", "route":"/"}, "requires":{"bundle":{"id":"board", "bridge":1}}})
}

fn declared_bundle(flows: Value) -> Value {
    json!({"id":"board", "sha256":"ab".repeat(32), "size":4096, "bridge":1, "flows":flows})
}

fn source() -> ResolvedPlugin {
    source_with_candidates(true)
}

fn source_with_candidates(include_alternate: bool) -> ResolvedPlugin {
    let mut raw = manifest(
        SOURCE,
        vec![
            page(
                SOURCE,
                "home",
                json!({"title":"Home", "actions":[
            {"id":"local", "label":"Local", "target":{"kind":"flow", "flow":"flow.local"}},
            {"id":"direct", "label":"Direct", "target":{"kind":"flow", "pluginId":DIRECT, "flow":"flow.open"}},
            {"id":"alias", "label":"Alias", "target":{"kind":"flow", "pluginId":"@selected",
                "flow":"flow.open", "input":{"value":"example"}}}
        ], "translations":{"en-US":{"title":"Home", "actions":{"alias":"Alias"}}}}),
            ),
            flow(SOURCE, "local", "home"),
        ],
    );
    raw["dependencies"] = json!([{"pluginId":DIRECT, "versionRange":"^1", "optional":true}]);
    raw["dependencyChoices"] = json!([
        {"alias":"selected", "oneOf":[{"pluginId":PROVIDER,"versionRange":"^1"},
            {"pluginId":"plugin.example.alternate","versionRange":"^1"}]},
        {"alias":"missing", "oneOf":[{"pluginId":"plugin.example.missing_a","versionRange":"^1"},
            {"pluginId":"plugin.example.missing_b","versionRange":"^1"}]}
    ]);
    if !include_alternate {
        raw["dependencyChoices"][0]["oneOf"]
            .as_array_mut()
            .unwrap()
            .truncate(1);
    }
    let references = json!([{"pluginId":"@selected", "flow":"flow.bundle"},
        {"pluginId":"@selected", "flow":"flow.open"}]);
    raw["clientExtensions"]["webBundles"] = json!([declared_bundle(references.clone())]);
    let mut web = bundle_variant();
    web["requires"]["actions"] = json!(["flow"]);
    raw["clientExtensions"]["contributions"][0]["variants"] = json!([
        web, {"id":"plain", "requires":{"actions":["flow"]}}
    ]);
    let mut served = board_entry();
    served.flows = serde_json::from_value(references).unwrap();
    served.permissions.insert(BridgePermission::Flow);
    resolve(raw).with_web_bundles(vec![served]).unwrap()
}

fn provider(id: &str, flow_closed: bool) -> ResolvedPlugin {
    let mut open_flow = flow(id, "open", "entry");
    open_flow["requiredPermissions"] = json!([format!("{id}.extra")]);
    let mut raw = manifest(
        id,
        vec![
            page(
                id,
                "entry",
                json!({"title":"Entry", "actions":[
                    {"id":"finish","label":"Finish","target":{"kind":"complete","output":{"state":"ok"}}}
                ]}),
            ),
            open_flow,
            flow(id, "bundle", "entry"),
            flow(id, "unreferenced", "entry"),
        ],
    );
    let mut op = raw["capabilities"][0]["operations"][0].clone();
    op["id"] = json!("extra");
    op["http"]["path"] = json!("/extra");
    op["permissionIds"] = json!([format!("{id}.extra")]);
    raw["capabilities"][0]["operations"]
        .as_array_mut()
        .unwrap()
        .push(op);
    raw["permissions"]
        .as_array_mut()
        .unwrap()
        .push(json!({"id":format!("{id}.extra"),
        "description":"Extra", "dataScopes":[], "riskLevel":"low"}));
    raw["features"][0]["gates"]["operations"] = json!([format!("{id}.run"), format!("{id}.extra")]);
    if flow_closed {
        raw["features"]
            .as_array_mut()
            .unwrap()
            .push(json!({"id":"extra", "label":{"en-US":"Extra"},
            "gates":{"contributions":[format!("{id}.flow.open")]}}));
    }
    let mut resolved = resolve(raw);
    resolved
        .grant
        .approved_operations
        .insert(format!("{id}.extra"));
    resolved
        .grant
        .approved_permissions
        .insert(format!("{id}.extra"));
    resolved
}

#[tokio::test]
async fn catalog_lists_only_authorized_sealed_commands_and_preserves_prompt_translations() {
    let target = json!({"kind":"operation", "operation":format!("{SOURCE}.run")});
    let mut raw = manifest(
        SOURCE,
        vec![page(
            SOURCE,
            "home",
            json!({"title":"Home", "actions":[
                {"id":"run", "label":"Run", "target":target}
            ]}),
        )],
    );
    raw["clientExtensions"]["nativeCapabilities"] = json!(["reauthenticate"]);
    let run = &mut raw["capabilities"][0]["operations"][0];
    run["inputSchema"]["properties"]["code"] = json!({"type":"string"});
    let sealed = json!({"kind":"pin", "field":"code", "prompt":"Enter the code", "promptI18n":{"fr":"Saisir le code"}});
    run["sealed"] = sealed.clone();
    let mut other = run.clone();
    other["id"] = json!("other");
    other["http"]["path"] = json!("/other");
    raw["capabilities"][0]["operations"]
        .as_array_mut()
        .unwrap()
        .push(other);
    raw["features"][0]["gates"]["operations"]
        .as_array_mut()
        .unwrap()
        .push(json!(format!("{SOURCE}.other")));

    let result = catalog(vec![resolve(raw)], false).await;
    let projected = plugin(&result, SOURCE);
    assert_eq!(
        projected["sealedOperations"],
        json!({format!("{SOURCE}.run"):sealed})
    );
    assert!(projected.get("transientOperations").is_none());
    assert_eq!(projected["operations"], json!([format!("{SOURCE}.run")]));
    let home = contribution(projected, &format!("{SOURCE}.page.home")).unwrap();
    assert_eq!(home["schema"]["actions"][0]["target"], target);
}

fn continuation_source() -> ResolvedPlugin {
    let mut landing = page(SOURCE, "landing", json!({"title":"Landing"}));
    landing["variants"] = json!([bundle_variant()]);
    let mut raw = manifest(
        SOURCE,
        vec![
            page(
                SOURCE,
                "home",
                json!({"title":"Home", "actions":[
        {"id":"run", "label":"Run", "target":{"kind":"operation", "operation":format!("{SOURCE}.run")},
            "continuation":{"pluginId":"@selected", "flow":"flow.open", "input":{"ref":"/ref"},
                "next":{"page":format!("{SOURCE}.page.landing"), "input":{"ref":"/operation/ref","result":"/output/result"}}}}
    ], "translations":{"en-US":{"title":"Home","actions":{"run":"Run"}}}}),
            ),
            landing,
        ],
    );
    raw["dependencyChoices"] = json!([{"alias":"selected", "optional":true, "oneOf":[
        {"pluginId":PROVIDER,"versionRange":"^1"}, {"pluginId":"plugin.example.alternate","versionRange":"^1"}
    ]}]);
    raw["clientExtensions"]["webBundles"] = json!([declared_bundle(json!([]))]);
    resolve(raw).with_web_bundles(vec![board_entry()]).unwrap()
}

#[tokio::test]
async fn catalog_resolves_flow_continuations_and_requires_both_destinations() {
    let available = provider(PROVIDER, false);
    let mut unapproved = available.clone();
    unapproved
        .grant
        .approved_permissions
        .remove(&format!("{PROVIDER}.extra"));
    for (destination, bundle, flow_available) in [
        (available.clone(), true, true),
        (available, false, true),
        (unapproved, true, false),
    ] {
        let result = catalog(vec![continuation_source(), destination], bundle).await;
        let caller = plugin(&result, SOURCE);
        let flow_reference = json!([{"pluginId":"@selected", "flow":"flow.open"}]);
        assert_eq!(
            caller.get("flowTargets"),
            flow_available.then_some(&flow_reference)
        );
        let home = contribution(caller, &format!("{SOURCE}.page.home")).unwrap();
        let actions = home["schema"]["actions"].as_array().unwrap();
        if bundle && flow_available {
            assert_eq!(
                actions[0]["continuation"],
                json!({"pluginId":PROVIDER,"flow":"flow.open","input":{"ref":"/ref"},
                "next":{"page":format!("{SOURCE}.page.landing"),"input":{"ref":"/operation/ref","result":"/output/result"}}})
            );
        } else {
            assert!(actions.is_empty());
            assert!(
                home["schema"]["translations"]["en-US"]["actions"]
                    .get("run")
                    .is_none()
            );
        }
    }
}

#[tokio::test]
async fn catalog_rewrites_journey_actions_and_grants_signed_bundle_references() {
    for bundle in [false, true] {
        let result = catalog(
            vec![source(), provider(PROVIDER, false), provider(DIRECT, false)],
            bundle,
        )
        .await;
        let caller = plugin(&result, SOURCE);
        assert_eq!(caller["dependencyAliases"], json!({"selected":PROVIDER}));
        assert_eq!(
            caller["navigationTargets"],
            json!(["@selected", DIRECT, PROVIDER])
        );
        let home = contribution(caller, &format!("{SOURCE}.page.home")).unwrap();
        assert_eq!(
            home["schema"]["actions"][0]["target"],
            json!({"kind":"flow", "pluginId":SOURCE,"flow":"flow.local"})
        );
        assert_eq!(
            home["schema"]["actions"][1]["target"],
            json!({"kind":"flow", "pluginId":DIRECT,"flow":"flow.open"})
        );
        assert_eq!(
            home["schema"]["actions"][2]["target"],
            json!({"kind":"flow", "pluginId":PROVIDER,"flow":"flow.open","input":{"value":"example"}})
        );
        let parsed: UiCatalog = serde_json::from_value(result.clone()).unwrap();
        let rendered = parsed
            .action(
                "app-a",
                SOURCE,
                &format!("{SOURCE}.page.home"),
                "alias",
                catalog_descriptor(bundle).platform,
                &Default::default(),
                true,
                chrono::Utc::now().timestamp_millis(),
            )
            .unwrap();
        assert_eq!(
            serde_json::to_value(rendered).unwrap(),
            home["schema"]["actions"][2]["target"]
        );
        let raw_flow =
            contribution(plugin(&result, PROVIDER), &format!("{PROVIDER}.flow.open")).unwrap();
        use flare_im_core_capability_core::plugin::ui::lenient::{Prepared, prepare_contribution};
        let Prepared::Ready(flow) =
            prepare_contribution(raw_flow, &catalog_descriptor(bundle).vocabulary())
        else {
            panic!("the catalog reader must retain the journey");
        };
        assert_eq!(flow.entry, Some(format!("{PROVIDER}.page.entry")));
        assert_eq!(flow.input_schema, Some(json!({"type":"object"})));
        assert_eq!(flow.output_schema, Some(json!({"type":"object"})));
        let caller: ClientPlugin = serde_json::from_value(caller.clone()).unwrap();
        assert_eq!(caller.flow_targets, serde_json::from_value(json!([
            {"flow":"flow.local"}, {"pluginId":DIRECT, "flow":"flow.open"},
            {"pluginId":"@selected", "flow":"flow.open"}, {"pluginId":"@selected", "flow":"flow.bundle"}
        ])).unwrap());
        if bundle {
            let entry = caller.web_bundle("board").unwrap();
            let declared = BundleManifest::from_json(
                &json!({"id":"board", "bridge":1,
                "permissions":["flow"], "flows":entry.flows})
                .to_string()
                .into_bytes(),
            )
            .unwrap();
            let grant = BridgeGrant::new(&declared, entry, &caller, &Default::default());
            let reference = FlowRef {
                plugin_id: Some("@selected".into()),
                flow: "flow.bundle".into(),
            };
            assert_eq!(grant.resolve_flow_plugin_id(&reference), Some(PROVIDER));
        }
    }
}

#[tokio::test]
async fn catalog_binds_a_single_candidate_to_the_bundle_journey() {
    let result = catalog(
        vec![source_with_candidates(false), provider(PROVIDER, false)],
        true,
    )
    .await;
    let caller: ClientPlugin = serde_json::from_value(plugin(&result, SOURCE).clone()).unwrap();
    assert_eq!(
        caller
            .dependency_aliases
            .get("selected")
            .map(String::as_str),
        Some(PROVIDER)
    );
    let reference = FlowRef {
        plugin_id: Some("@selected".into()),
        flow: "flow.bundle".into(),
    };
    assert!(caller.flow_targets.contains(&reference));
    let entry = caller.web_bundle("board").unwrap();
    let declared = BundleManifest::from_json(
        &serde_json::to_vec(&json!({
            "id":"board", "bridge":1, "permissions":["flow"], "flows":entry.flows
        }))
        .unwrap(),
    )
    .unwrap();
    let grant = BridgeGrant::new(&declared, entry, &caller, &Default::default());
    assert_eq!(grant.resolve_flow_plugin_id(&reference), Some(PROVIDER));
}

#[tokio::test]
async fn catalog_prunes_unapproved_closed_and_disabled_journeys() {
    let mut unapproved = provider(PROVIDER, false);
    unapproved
        .grant
        .approved_permissions
        .remove(&format!("{PROVIDER}.extra"));
    let mut disabled = provider(PROVIDER, false);
    disabled.grant.enabled = false;
    let closed = provider(PROVIDER, true);
    for (destination, available) in [(unapproved, true), (closed, true), (disabled, false)] {
        let result = catalog(vec![source(), destination], true).await;
        let caller = plugin(&result, SOURCE);
        let home = contribution(caller, &format!("{SOURCE}.page.home")).unwrap();
        assert_eq!(home["schema"]["actions"].as_array().unwrap().len(), 1);
        assert!(
            home["schema"]["translations"]["en-US"]["actions"]
                .get("alias")
                .is_none()
        );
        if available {
            assert!(
                contribution(plugin(&result, PROVIDER), &format!("{PROVIDER}.flow.open")).is_none()
            );
            assert_eq!(
                caller["flowTargets"],
                json!([{"flow":"flow.local"}, {"pluginId":"@selected", "flow":"flow.bundle"}])
            );
        } else {
            assert_eq!(caller["flowTargets"], json!([{"flow":"flow.local"}]));
            assert!(caller.get("dependencyAliases").is_none());
            assert!(caller.get("navigationTargets").is_none());
        }
    }
}

#[tokio::test]
async fn catalog_rejects_ambiguous_choices_and_incompatible_direct_dependencies() {
    let direct = provider(DIRECT, false);
    let mut raw = serde_json::to_value(direct.manifest()).unwrap();
    raw["version"] = json!("2.0.0");
    let incompatible = resolve(raw);
    let result = catalog(
        vec![
            source(),
            provider(PROVIDER, false),
            provider("plugin.example.alternate", false),
            incompatible,
        ],
        true,
    )
    .await;
    let caller = plugin(&result, SOURCE);
    assert!(caller.get("dependencyAliases").is_none());
    assert!(caller.get("navigationTargets").is_none());
    assert_eq!(caller["flowTargets"], json!([{"flow":"flow.local"}]));
    let home = contribution(caller, &format!("{SOURCE}.page.home")).unwrap();
    assert_eq!(home["schema"]["actions"].as_array().unwrap().len(), 1);
}

fn web_only_plugin() -> ResolvedPlugin {
    let mut entry = page(PROVIDER, "entry", json!({"title":"Entry"}));
    entry["variants"] = json!([bundle_variant()]);
    let home = page(
        PROVIDER,
        "home",
        json!({"title":"Home", "actions":[
            {"id":"page", "label":"Page", "target":{"kind":"page", "page":format!("{PROVIDER}.page.entry")}},
            {"id":"flow", "label":"Flow", "target":{"kind":"flow", "flow":"flow.open"}},
            {"id":"next", "label":"Next", "target":{"kind":"operation", "operation":format!("{PROVIDER}.run")},
                "continuation":{"page":format!("{PROVIDER}.page.entry")}}
        ]}),
    );
    let mut web_detail = bundle_variant();
    web_detail["detail"] =
        json!({"operation":format!("{PROVIDER}.run"), "document":{"title":"Detail"}});
    let card = json!({"kind":"message-content", "id":format!("{PROVIDER}.card"), "schemaVersion":1,
        "schema":{"title":"Card"}, "variants":[web_detail, {"id":"plain"}]});
    let composer = json!({"kind":"composer-action", "id":format!("{PROVIDER}.composer"), "schemaVersion":1,
        "schema":{"title":"Form"}, "variants":[bundle_variant()]});
    let mut raw = manifest(
        PROVIDER,
        vec![home, entry, flow(PROVIDER, "open", "entry"), card, composer],
    );
    raw["clientExtensions"]["webBundles"] = json!([declared_bundle(json!([]))]);
    resolve(raw)
}

fn assert_web_only_surfaces(result: &Value, visible: bool) {
    let provider = plugin(result, PROVIDER);
    let home = contribution(provider, &format!("{PROVIDER}.page.home")).unwrap();
    assert_eq!(
        home["schema"]["actions"].as_array().unwrap().len(),
        if visible { 3 } else { 0 }
    );
    for suffix in ["page.entry", "flow.open", "composer"] {
        assert_eq!(
            contribution(provider, &format!("{PROVIDER}.{suffix}")).is_some(),
            visible,
            "{suffix}"
        );
    }
    let card = contribution(provider, &format!("{PROVIDER}.card")).unwrap();
    assert_eq!(card["variant"], if visible { "web" } else { "plain" });
    assert_eq!(card.get("bundle").is_some(), visible);
    assert_eq!(card.get("detail").is_some(), visible);
}

fn digest(mut catalog: Value) -> String {
    // The engine's CatalogRecord hashes the raw reply without its rolling lease.
    catalog.as_object_mut().unwrap().remove("validUntilMs");
    digest_bytes(catalog.to_string().as_bytes())
}

#[tokio::test]
async fn catalog_hides_web_only_surfaces_and_invalidates_selection_on_withdrawal() {
    let unpublished = projection(vec![web_only_plugin()]);
    let reader = Arc::new(Projection(Mutex::new(Some(unpublished.clone()))));
    let routes = Arc::new(PluginRouteBook::new().with_runtime_authorization(reader.clone(), None));
    let before = request_catalog(&routes, true).await;
    assert_web_only_surfaces(&before, false);
    let mut published = unpublished.clone();
    published.plugins[0] = published.plugins[0]
        .clone()
        .with_web_bundles(vec![board_entry()])
        .unwrap();
    *reader.0.lock().unwrap() = Some(published);
    let no_runtime = request_catalog(&routes, false).await;
    assert_web_only_surfaces(&no_runtime, false);
    let ready = request_catalog(&routes, true).await;
    assert_web_only_surfaces(&ready, true);
    assert_eq!(ready["version"], before["version"]);
    assert_ne!(digest(ready.clone()), digest(before.clone()));
    assert_eq!(digest(ready), digest(request_catalog(&routes, true).await));

    *reader.0.lock().unwrap() = Some(unpublished);
    let withdrawn = request_catalog(&routes, true).await;
    assert_web_only_surfaces(&withdrawn, false);
    assert_eq!(digest(before), digest(withdrawn));
    assert_eq!(routes.catalog_selection.cached(), 3);
}

#[tokio::test]
async fn catalog_content_digest_changes_for_authority_at_the_same_projection_version() {
    let installed = vec![source(), provider(PROVIDER, false)];
    let reader = Arc::new(Projection(Mutex::new(Some(projection(installed)))));
    let routes = Arc::new(PluginRouteBook::new().with_runtime_authorization(reader.clone(), None));
    let before = request_catalog(&routes, true).await;
    let mut changed = reader.0.lock().unwrap().clone().unwrap();
    changed.plugins[1]
        .grant
        .approved_permissions
        .remove(&format!("{PROVIDER}.extra"));
    *reader.0.lock().unwrap() = Some(changed);
    let after = request_catalog(&routes, true).await;
    assert_eq!(routes.catalog_selection.cached(), 1);
    assert_eq!(before["version"], after["version"]);
    assert_ne!(digest(before.clone()), digest(after));
    assert!(serde_json::from_value::<UiCatalog>(before).is_ok());
}
