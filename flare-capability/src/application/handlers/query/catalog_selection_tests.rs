use super::*;
use flare_im_core_capability_core::plugin::manifest::ClientPlatform;
use flare_im_core_capability_core::plugin::ui::{
    BundleRuntime, MAX_UI_DESCRIPTOR_BYTES, engine_vocabulary,
};

fn descriptor(bundle: bool) -> ClientUiDescriptor {
    ClientUiDescriptor::new(
        &engine_vocabulary(),
        ClientPlatform::Web,
        1,
        "web",
        bundle.then(|| BundleRuntime {
            bridge: 1,
            engine: "browser".into(),
            engine_major: 120,
        }),
    )
}

fn is_invalid_argument(error: &CapabilityError) -> bool {
    matches!(error, CapabilityError::Flare(error) if error.code() == Some(ErrorCode::InvalidParameter))
}

fn snapshot(app: &str, version: u64) -> PluginRuntimeSnapshot {
    PluginRuntimeSnapshot {
        app_id: app.into(),
        tenant_id: None,
        version,
        issued_at_ms: 0,
        valid_until_ms: 0,
        plugins: vec![],
    }
}

#[test]
fn web_only_upgrade_requires_a_usable_bundle_on_the_minimum_build() {
    use serde_json::json;

    let page: UiContribution = serde_json::from_value(json!({
        "kind":"page", "id":"plugin.example.page.home", "schemaVersion":1,
        "schema":{"title":"Home"}, "minClient":{"web":5},
        "variants":[{"id":"web", "bundle":{"id":"page", "route":"/"}}]
    }))
    .unwrap();
    let entry: WebBundleDecl = serde_json::from_value(json!({
        "id":"page", "sha256":"ab".repeat(32), "size":4096, "bridge":1
    }))
    .unwrap();
    let pages = [page];
    let bundles = [entry];
    let selected = |descriptor, bundles: &[WebBundleDecl]| {
        select_contributions(&pages, &descriptor, bundles).remove(0)
    };
    assert_eq!(
        selected(descriptor(false), &bundles).outcome,
        OMITTED_WEB_ONLY
    );
    assert_eq!(selected(descriptor(true), &[]).outcome, OMITTED_WEB_ONLY);
    let upgrade = selected(descriptor(true), &bundles);
    assert_eq!(upgrade.outcome, "upgrade");
    assert_eq!(upgrade.contribution.upgrade.unwrap().min_build, Some(5));
    let mut current = descriptor(true);
    current.app_build = 5;
    assert_eq!(selected(current, &bundles).outcome, "variant");
}

#[test]
fn a_catalog_request_needs_a_valid_descriptor_and_digest_field() {
    let valid = serde_json::json!({"descriptor": descriptor(true), "digest": null});
    assert_eq!(
        read_catalog_request(Some(&valid), true).unwrap().descriptor,
        descriptor(true)
    );
    for payload in [
        None,
        Some(Value::Null),
        Some(serde_json::json!({})),
        Some(serde_json::json!({"descriptor": descriptor(true)})),
        Some(serde_json::json!({"descriptor": descriptor(true), "digest": "bad"})),
        Some(serde_json::json!({"descriptor": null, "digest": null})),
        Some(serde_json::json!({"descriptor": {"vocabulary": 2}, "digest": null})),
    ] {
        let error = read_catalog_request(payload.as_ref(), true).unwrap_err();
        assert!(is_invalid_argument(&error), "{payload:?}: {error}");
    }
    // Out of bounds: a channel with a space.
    let mut bad = serde_json::to_value(descriptor(false)).unwrap();
    bad["distribution"] = serde_json::json!("Play Store");
    let error = read_catalog_request(
        Some(&serde_json::json!({"descriptor": bad, "digest": null})),
        true,
    )
    .unwrap_err();
    assert!(is_invalid_argument(&error));
    // A newer client may say more than this Core reads.
    let mut newer = serde_json::to_value(descriptor(false)).unwrap();
    newer["gestures"] = serde_json::json!(["swipe"]);
    let read = read_catalog_request(
        Some(&serde_json::json!({"descriptor": newer, "digest": null})),
        true,
    )
    .unwrap();
    assert_eq!(read.descriptor.hash(), descriptor(false).hash());
}

#[test]
fn web_bundles_switched_off_drop_the_bundle_runtime() {
    let payload = serde_json::json!({"descriptor": descriptor(true), "digest": null});
    let read = read_catalog_request(Some(&payload), false).unwrap();
    assert!(read.descriptor.bundle.is_none());
    assert_eq!(
        read.descriptor.hash(),
        descriptor(false).hash(),
        "clients differing only in their bundle runtime share one selection"
    );
    assert!(
        read_catalog_request(Some(&payload), true)
            .unwrap()
            .descriptor
            .bundle
            .is_some()
    );
}

#[test]
fn the_selection_cache_is_keyed_by_app_version_and_descriptor_and_bounded() {
    let selection = CatalogSelection::new(true, 2);
    let with = descriptor(true);
    let without = descriptor(false);
    let first = selection.selection("app-a", &snapshot("app-a", 1), &with, &with.hash());
    let again = selection.selection("app-a", &snapshot("app-a", 1), &with, &with.hash());
    assert!(Arc::ptr_eq(&first, &again), "same key, same selection");
    assert_eq!(selection.cached(), 1);
    // Another descriptor and another projection version are other keys.
    let other = selection.selection("app-a", &snapshot("app-a", 1), &without, &without.hash());
    assert!(!Arc::ptr_eq(&first, &other));
    assert_eq!(selection.cached(), 2);
    // Touch the first; a third key evicts the least recently used (the second).
    let _ = selection.selection("app-a", &snapshot("app-a", 1), &with, &with.hash());
    let _ = selection.selection("app-a", &snapshot("app-a", 2), &with, &with.hash());
    assert_eq!(selection.cached(), 2);
    let kept = selection.selection("app-a", &snapshot("app-a", 1), &with, &with.hash());
    assert!(Arc::ptr_eq(&first, &kept), "recently used entry survives");
    let recomputed = selection.selection("app-a", &snapshot("app-a", 1), &without, &without.hash());
    assert!(
        !Arc::ptr_eq(&other, &recomputed),
        "evicted entry is recomputed"
    );
    // Apps never share an entry.
    let app_b = selection.selection("app-b", &snapshot("app-b", 1), &with, &with.hash());
    assert!(!Arc::ptr_eq(&first, &app_b));
    assert_eq!(selection.cached(), 2);
}

#[test]
fn one_app_cycling_builds_evicts_only_its_own_selections() {
    let selection = CatalogSelection::new(true, SELECTION_CACHE_PER_APP * 4);
    let steady = descriptor(false);
    let kept = selection.selection("app-b", &snapshot("app-b", 1), &steady, &steady.hash());
    for build in 0..(SELECTION_CACHE_PER_APP as u64 * 3) {
        let mut cycled = descriptor(false);
        cycled.app_build = build + 2;
        let _ = selection.selection("app-a", &snapshot("app-a", 1), &cycled, &cycled.hash());
    }
    assert_eq!(selection.cached(), SELECTION_CACHE_PER_APP + 1);
    let again = selection.selection("app-b", &snapshot("app-b", 1), &steady, &steady.hash());
    assert!(
        Arc::ptr_eq(&kept, &again),
        "another app's selection survives"
    );
}

#[test]
fn the_descriptor_size_bound_counts_what_was_sent() {
    let mut padded = serde_json::to_value(descriptor(false)).unwrap();
    padded["padding"] = serde_json::json!("x".repeat(MAX_UI_DESCRIPTOR_BYTES));
    let error = read_catalog_request(
        Some(&serde_json::json!({"descriptor": padded, "digest": null})),
        true,
    )
    .unwrap_err();
    assert!(is_invalid_argument(&error));
}

#[test]
fn descriptor_hash_labels_are_bounded() {
    let mut seen = HashSet::new();
    let hash = |i: usize| format!("sha256:{i:012x}{}", "0".repeat(52));
    for i in 0..MAX_DESCRIPTOR_LABELS {
        assert_eq!(
            descriptor_label(&hash(i), &mut seen).len(),
            DESCRIPTOR_LABEL_HEX
        );
    }
    assert_eq!(descriptor_label(&hash(0), &mut seen), "000000000000");
    assert_eq!(
        descriptor_label(&hash(MAX_DESCRIPTOR_LABELS), &mut seen),
        "other"
    );
    assert_eq!(descriptor_label("sha256:short", &mut seen), "other");
    assert_eq!(seen.len(), MAX_DESCRIPTOR_LABELS);
}
