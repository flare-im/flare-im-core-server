//! 界面目录：本地投影、客户端描述符、网页包、瞬时操作与跨插件页面。

use super::*;

#[tokio::test]
pub(super) async fn ui_catalog_uses_local_projection_and_strips_runtime_details() {
    let ctx = identity(SignedActorType::User);
    let mut projected = snapshot("http://127.0.0.1:1".into());
    let grant_deadline = chrono::Utc::now().timestamp_millis() + 5000;
    projected.plugins[0].grant.valid_until_ms = grant_deadline;
    let mut raw: Value = serde_json::from_str(&echo_manifest()).unwrap();
    raw["clientExtensions"] = serde_json::json!({"platforms":["web"],"contributions":[{"kind":"message-content","id":"example.echo.card","schemaVersion":1,"requiredPermissions":["example.echo.run"],"schema":{"title":"Echo","fields":[],"actions":[{"id":"run","label":"Run","target":{"kind":"operation","operation":"example.echo.run"}}]}}],"nativeCapabilities":[]});
    let mut other = raw["capabilities"][0]["operations"][0].clone();
    other["id"] = serde_json::json!("other");
    other["http"]["path"] = serde_json::json!("/other");
    raw["capabilities"][0]["operations"]
        .as_array_mut()
        .unwrap()
        .push(other);
    raw["clientExtensions"]["contributions"][0]["schema"]["actions"].as_array_mut().unwrap().push(serde_json::json!({"id":"other","label":"Other","target":{"kind":"operation","operation":"example.echo.other"}}));
    raw["clientExtensions"]["contributions"][0]["schema"]["translations"] = serde_json::json!({"en-US":{"title":"Echo","fields":[],"actions":{"run":"Run","other":"Other"}}});
    projected.plugins[0] =
        with_manifest(&projected.plugins[0], &serde_json::to_string(&raw).unwrap());
    let reader = Arc::new(Projection(Mutex::new(Some(projected.clone()))));
    let routes = Arc::new(PluginRouteBook::new().with_plugin_invocation(Arc::new(crate::infrastructure::adapters::plugin_invocation_grpc::PluginInvocationGrpcAdapter::plaintext_loopback_fixture())).with_runtime_authorization(reader.clone(), None));
    let mut command = command();
    command.capability_id = flare_im_core_capability_core::plugin::ui::UI_CATALOG_OPERATION.into();
    command.payload = Some(catalog_payload(false));
    let backend: Arc<dyn CapabilityPolicyBackend> = policy();
    let result = dispatch_remote(&ctx, &command, &routes, &backend, Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(
        result.data["catalog"]["plugins"][0]["pluginId"],
        "example.echo"
    );
    assert!(result.data.to_string().contains("example.echo.run"));
    assert!(!result.data.to_string().contains("grpcAuthority"));
    assert!(!result.data.to_string().contains("configurationDigest"));
    assert!(!result.data.to_string().contains("example.echo.other"));
    assert!(
        result.data["catalog"]["plugins"][0]
            .get("queryOperations")
            .is_none(),
        "no query operation is offered"
    );
    let catalog: flare_im_core_capability_core::plugin::ui::UiCatalog =
        serde_json::from_value(result.data["catalog"].clone()).unwrap();
    let schema = &catalog.plugins[0].extensions.contributions[0].schema;
    assert!(catalog.valid_until_ms <= grant_deadline);
    schema.validate().unwrap();
    assert!(!schema.translations["en-US"].actions.contains_key("other"));
    assert!(catalog.unavailable.is_empty());
    // Stopping the plugin's only offered operation leaves nothing to show: the plugin is listed
    // as disabled, so its cards say why they are inert.
    let stopped = policy();
    stopped.set_app_capability("app-a", "example.echo.run", false);
    let stopped: Arc<dyn CapabilityPolicyBackend> = stopped;
    let result = dispatch_remote(&ctx, &command, &routes, &stopped, Duration::from_secs(1))
        .await
        .unwrap();
    assert!(
        result.data["catalog"]["plugins"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        result.data["catalog"]["unavailable"],
        serde_json::json!([{"pluginId": "example.echo", "reason": "disabled"}])
    );
    // Disabled or revoked installations are listed with their reason.
    for (disable, reason) in [(true, "disabled"), (false, "not_installed")] {
        let mut value = projected.clone();
        if disable {
            value.plugins[0].grant.enabled = false;
        } else {
            value.plugins[0].grant.revoked = true;
        }
        *reader.0.lock().unwrap() = Some(value);
        let result = dispatch_remote(&ctx, &command, &routes, &backend, Duration::from_secs(1))
            .await
            .unwrap();
        assert!(
            result.data["catalog"]["plugins"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            result.data["catalog"]["unavailable"],
            serde_json::json!([{"pluginId": "example.echo", "reason": reason}])
        );
    }
}

/// There is no catalog without a client UI descriptor: a missing, unreadable or out-of-bounds
/// one is `INVALID_ARGUMENT`, before the projection is read.
#[tokio::test]
pub(super) async fn ui_catalog_requires_a_valid_client_ui_descriptor() {
    let ctx = identity(SignedActorType::User);
    let reader = Arc::new(Projection(Mutex::new(Some(snapshot(
        "http://127.0.0.1:1".into(),
    )))));
    let routes = Arc::new(PluginRouteBook::new().with_plugin_invocation(Arc::new(crate::infrastructure::adapters::plugin_invocation_grpc::PluginInvocationGrpcAdapter::plaintext_loopback_fixture())).with_runtime_authorization(reader, None));
    let backend: Arc<dyn CapabilityPolicyBackend> = policy();
    let mut bad = serde_json::to_value(catalog_descriptor(false)).unwrap();
    bad["appBuild"] = serde_json::json!(-1);
    // Unknown fields are ignored but still count toward the size bound.
    let mut padded = serde_json::to_value(catalog_descriptor(false)).unwrap();
    padded["padding"] = serde_json::json!("x".repeat(5000));
    for payload in [
        Some(serde_json::json!({"descriptor": padded, "digest": null})),
        None,
        Some(Value::Null),
        Some(serde_json::json!({})),
        Some(serde_json::json!({"descriptor": {"platform": "web"}, "digest": null})),
        Some(serde_json::json!({"descriptor": bad, "digest": null})),
    ] {
        let mut request = command();
        request.capability_id =
            flare_im_core_capability_core::plugin::ui::UI_CATALOG_OPERATION.into();
        request.payload = payload.clone();
        let error = dispatch_remote(&ctx, &request, &routes, &backend, Duration::from_secs(1))
            .await
            .unwrap_err();
        assert!(
            matches!(
                &error,
                CapabilityError::Flare(e)
                    if e.code() == Some(flare_im_server_runtime::error::ErrorCode::InvalidParameter)
            ),
            "{payload:?}: {error:?}"
        );
    }
    assert_eq!(routes.catalog_selection.cached(), 0);
}

/// The task board card of the plan in miniature: a web bundle variant, then the declarative
/// card. One projection, two descriptors, two variants; a `minClient` floor above the client's
/// build gives the upgrade placeholder; with web bundles switched off for the deployment a
/// client with a bundle runtime gets the declarative variant. Selections are cached per
/// projection version and descriptor.
#[tokio::test]
pub(super) async fn ui_catalog_selects_contribution_variants_per_client_descriptor() {
    use flare_im_core_capability_core::plugin::ui::{UiBundleRef, UiCatalog, UiUpgrade};
    let ctx = identity(SignedActorType::User);
    let manifest = |min_client: Option<Value>| {
        let mut raw: Value = serde_json::from_str(&echo_manifest()).unwrap();
        raw["clientExtensions"] = serde_json::json!({"platforms":["web"],"nativeCapabilities":[],
            "webBundles":[{"id":"board","sha256":"ab".repeat(32),"size":4096,"bridge":1}],
            // A page: message cards stay declarative and never take a bundle variant.
            "contributions":[{"kind":"page","id":"example.echo.board","schemaVersion":1,
                "requiredPermissions":["example.echo.run"],
                "schema":{"title":"Echo","fields":[],"actions":[{"id":"run","label":"Run",
                    "target":{"kind":"operation","operation":"example.echo.run"}}],
                    "translations":{"en-US":{"title":"Echo board","fields":[],"actions":{"run":"Run"}}}},
                "variants":[
                    {"id":"board","requires":{"bundle":{"id":"board","bridge":1}},
                     "bundle":{"id":"board","route":"/"}},
                    {"id":"basic","schema":{"title":"Echo",
                        "fields":[{"label":"Last","path":"/last"}],
                        "actions":[{"id":"run","label":"Run",
                            "target":{"kind":"operation","operation":"example.echo.run"}}],
                        "translations":{"en-US":{"title":"Echo board","fields":["Last"],
                            "actions":{"run":"Run"}}}}}]}]});
        if let Some(min_client) = min_client {
            raw["clientExtensions"]["contributions"][0]["minClient"] = min_client;
        }
        serde_json::to_string(&raw).unwrap()
    };
    let mut projected = snapshot("http://127.0.0.1:1".into());
    projected.plugins[0] = with_manifest(&projected.plugins[0], &manifest(None))
        .with_web_bundles(vec![board_entry()])
        .unwrap();
    let reader = Arc::new(Projection(Mutex::new(Some(projected.clone()))));
    let routes = Arc::new(PluginRouteBook::new().with_plugin_invocation(Arc::new(crate::infrastructure::adapters::plugin_invocation_grpc::PluginInvocationGrpcAdapter::plaintext_loopback_fixture())).with_runtime_authorization(reader.clone(), None));
    let backend: Arc<dyn CapabilityPolicyBackend> = policy();
    let catalog = |routes: Arc<PluginRouteBook>, bundle: bool| {
        let ctx = ctx.clone();
        let backend = backend.clone();
        async move {
            let mut request = command();
            request.capability_id =
                flare_im_core_capability_core::plugin::ui::UI_CATALOG_OPERATION.into();
            request.payload = Some(catalog_payload(bundle));
            let result = dispatch_remote(&ctx, &request, &routes, &backend, Duration::from_secs(1))
                .await
                .unwrap();
            let catalog: UiCatalog =
                serde_json::from_value(result.data["catalog"].clone()).unwrap();
            assert!(catalog.unavailable.is_empty());
            catalog.plugins[0].extensions.contributions[0].clone()
        }
    };

    let board = catalog(routes.clone(), true).await;
    assert_eq!(board.variant.as_deref(), Some("board"));
    assert_eq!(
        board.bundle,
        Some(UiBundleRef {
            id: "board".into(),
            route: "/".into()
        })
    );
    assert!(board.variants.is_empty() && board.min_client.is_empty() && board.upgrade.is_none());
    let basic = catalog(routes.clone(), false).await;
    assert_eq!(basic.variant.as_deref(), Some("basic"));
    assert!(basic.bundle.is_none(), "a bundle is never inherited");
    assert_eq!(basic.id, board.id, "identity is the same in every variant");
    assert_eq!(basic.schema.actions.len(), 1);
    // The bundle variant carries the declarative page a host draws when the bundle cannot run.
    assert_eq!(board.schema, basic.schema);
    assert_eq!(board.schema.fields.len(), 1);
    // One selection per descriptor of this projection version.
    assert_eq!(routes.catalog_selection.cached(), 2);
    let _ = catalog(routes.clone(), true).await;
    assert_eq!(
        routes.catalog_selection.cached(),
        2,
        "the same descriptor hits the cache"
    );

    // Web bundles switched off: only declarative variants, whatever the client offers.
    let declarative = Arc::new(
        PluginRouteBook::new().with_plugin_invocation(Arc::new(crate::infrastructure::adapters::plugin_invocation_grpc::PluginInvocationGrpcAdapter::plaintext_loopback_fixture()))
            .with_runtime_authorization(reader.clone(), None)
            .with_web_bundles(false),
    );
    let chosen = catalog(declarative.clone(), true).await;
    assert_eq!(chosen.variant.as_deref(), Some("basic"));
    assert!(chosen.bundle.is_none());
    assert_eq!(declarative.catalog_selection.cached(), 1);
    let _ = catalog(declarative.clone(), false).await;
    assert_eq!(
        declarative.catalog_selection.cached(),
        1,
        "without bundles both clients share one selection"
    );

    // A floor above the client's build: the upgrade placeholder, title and translations only.
    // A new projection version is a new selection.
    let mut floored = projected.clone();
    floored.version += 1;
    floored.plugins[0] = with_manifest(
        &floored.plugins[0],
        &manifest(Some(serde_json::json!({"web": 5}))),
    )
    .with_web_bundles(vec![board_entry()])
    .unwrap();
    *reader.0.lock().unwrap() = Some(floored);
    let placeholder = catalog(routes.clone(), true).await;
    assert_eq!(
        placeholder.upgrade,
        Some(UiUpgrade {
            min_build: Some(5),
            unsupported: false
        })
    );
    assert_eq!(placeholder.id, "example.echo.board");
    assert_eq!(placeholder.schema.title, "Echo");
    assert_eq!(placeholder.schema.translations["en-US"].title, "Echo board");
    assert!(placeholder.schema.actions.is_empty() && placeholder.bundle.is_none());
    assert_eq!(routes.catalog_selection.cached(), 3);
}

/// The served `board` bundle of the board manifests below: the manifest's declaration with the
/// application's mirror addresses, unpacked files and approved bridge permissions.
pub(super) fn board_entry() -> flare_im_core_capability_core::plugin::bundle::WebBundleDecl {
    use flare_im_core_capability_core::plugin::bridge::BridgePermission;
    flare_im_core_capability_core::plugin::bundle::WebBundleDecl {
        id: "board".into(),
        sha256: "ab".repeat(32),
        size: 4096,
        bridge: 1,
        flows: vec![],
        uploads: vec![],
        digital_goods: false,
        urls: vec![
            "https://m1.example.com/b/board.fwb".into(),
            "https://m2.example.net/b/board.fwb".into(),
        ],
        files: Some(format!("https://m1.example.com/b/{}/", "ab".repeat(32))),
        permissions: [BridgePermission::PluginHttp].into(),
    }
}

/// A board page with a web bundle variant and a declarative one.
pub(super) fn board_manifest(digital_goods: bool) -> String {
    let mut raw: Value = serde_json::from_str(&echo_manifest()).unwrap();
    raw["clientExtensions"] = serde_json::json!({"platforms":["web","android","ios"],"nativeCapabilities":[],
        "webBundles":[{"id":"board","sha256":"ab".repeat(32),"size":4096,"bridge":1,"digitalGoods":digital_goods}],
        "contributions":[{"kind":"page","id":"example.echo.board","schemaVersion":1,
            "requiredPermissions":["example.echo.run"],
            "schema":{"title":"Echo","fields":[],"actions":[{"id":"run","label":"Run",
                "target":{"kind":"operation","operation":"example.echo.run"}}]},
            "variants":[
                {"id":"board","requires":{"bundle":{"id":"board","bridge":1}},
                 "bundle":{"id":"board","route":"/"}},
                {"id":"basic"}]}]});
    serde_json::to_string(&raw).unwrap()
}

/// The catalog plugin a client of `platform` with a bundle runtime gets from `reader`.
pub(super) async fn bundle_catalog(
    reader: Arc<Projection>,
    platform: flare_im_core_capability_core::plugin::manifest::ClientPlatform,
) -> flare_im_core_capability_core::plugin::ui::ClientPlugin {
    use flare_im_core_capability_core::plugin::ui::{
        BundleRuntime, ClientUiDescriptor, UiCatalog, engine_vocabulary,
    };
    let ctx = identity(SignedActorType::User);
    let routes = Arc::new(PluginRouteBook::new().with_plugin_invocation(Arc::new(crate::infrastructure::adapters::plugin_invocation_grpc::PluginInvocationGrpcAdapter::plaintext_loopback_fixture())).with_runtime_authorization(reader, None));
    let backend: Arc<dyn CapabilityPolicyBackend> = policy();
    let descriptor = ClientUiDescriptor::new(
        &engine_vocabulary(),
        platform,
        1,
        "web",
        Some(BundleRuntime {
            bridge: 1,
            engine: "webview".into(),
            engine_major: 120,
        }),
    );
    let mut request = command();
    request.capability_id = flare_im_core_capability_core::plugin::ui::UI_CATALOG_OPERATION.into();
    request.payload = Some(serde_json::json!({ "descriptor": descriptor, "digest": null }));
    let result = dispatch_remote(&ctx, &request, &routes, &backend, Duration::from_secs(1))
        .await
        .unwrap();
    let catalog: UiCatalog = serde_json::from_value(result.data["catalog"].clone()).unwrap();
    catalog.plugins[0].clone()
}

/// `webBundles` in the catalog: the served bundle a selected contribution opens, with the
/// application's addresses and approved permissions; `files` only for Web and Tauri; nothing
/// when the bundle is not served (not approved, withdrawn or not projected), and the declarative
/// variant is chosen instead.
#[tokio::test]
pub(super) async fn ui_catalog_lists_the_served_web_bundles_a_selected_contribution_opens() {
    use flare_im_core_capability_core::plugin::manifest::ClientPlatform;
    let mut projected = snapshot("http://127.0.0.1:1".into());
    projected.plugins[0] = with_manifest(&projected.plugins[0], &board_manifest(false))
        .with_web_bundles(vec![board_entry()])
        .unwrap();
    let reader = Arc::new(Projection(Mutex::new(Some(projected.clone()))));

    let web = bundle_catalog(reader.clone(), ClientPlatform::Web).await;
    assert_eq!(
        web.extensions.contributions[0].variant.as_deref(),
        Some("board")
    );
    assert_eq!(web.extensions.web_bundles, vec![board_entry()]);

    let android = bundle_catalog(reader.clone(), ClientPlatform::Android).await;
    assert_eq!(
        android.extensions.contributions[0].variant.as_deref(),
        Some("board")
    );
    let mut entry = board_entry();
    entry.files = None;
    assert_eq!(
        android.extensions.web_bundles,
        vec![entry],
        "native clients read the .fwb file, not the unpacked copy"
    );

    // Withdrawn in the registry (or never approved): the resolution serves no bundle.
    let mut withdrawn = projected.clone();
    withdrawn.plugins[0] = with_manifest(&projected.plugins[0], &board_manifest(false));
    *reader.0.lock().unwrap() = Some(withdrawn);
    let fallback = bundle_catalog(reader.clone(), ClientPlatform::Web).await;
    assert_eq!(
        fallback.extensions.contributions[0].variant.as_deref(),
        Some("basic")
    );
    assert!(fallback.extensions.web_bundles.is_empty());
    assert!(fallback.extensions.contributions[0].bundle.is_none());
}

/// A bundle selling digital goods is never selected for iOS, and then not listed either.
#[tokio::test]
pub(super) async fn ui_catalog_keeps_digital_goods_bundles_away_from_ios() {
    use flare_im_core_capability_core::plugin::manifest::ClientPlatform;
    let mut projected = snapshot("http://127.0.0.1:1".into());
    let mut entry = board_entry();
    entry.digital_goods = true;
    projected.plugins[0] = with_manifest(&projected.plugins[0], &board_manifest(true))
        .with_web_bundles(vec![entry.clone()])
        .unwrap();
    let reader = Arc::new(Projection(Mutex::new(Some(projected))));
    let ios = bundle_catalog(reader.clone(), ClientPlatform::Ios).await;
    assert_eq!(
        ios.extensions.contributions[0].variant.as_deref(),
        Some("basic")
    );
    assert!(ios.extensions.web_bundles.is_empty());
    let web = bundle_catalog(reader, ClientPlatform::Web).await;
    assert_eq!(web.extensions.web_bundles, vec![entry]);
}

/// A served bundle must be the manifest's declaration: another digest is refused.
#[test]
pub(super) fn a_resolved_plugin_serves_only_declared_web_bundles() {
    let projected = snapshot("http://127.0.0.1:1".into());
    let plugin = with_manifest(&projected.plugins[0], &board_manifest(false));
    let mut other = board_entry();
    other.sha256 = "cd".repeat(32);
    assert!(plugin.clone().with_web_bundles(vec![other]).is_err());
    let mut unknown = board_entry();
    unknown.id = "other".into();
    assert!(plugin.clone().with_web_bundles(vec![unknown]).is_err());
    let mut no_urls = board_entry();
    no_urls.urls.clear();
    assert!(plugin.clone().with_web_bundles(vec![no_urls]).is_err());
    assert!(
        plugin
            .clone()
            .with_web_bundles(vec![board_entry(), board_entry()])
            .is_err()
    );
    assert!(plugin.with_web_bundles(vec![board_entry()]).is_ok());
}

/// Resolution serves a projected bundle only when the manifest declares it with that digest and
/// the registry holds it approved with that digest; an approval must match the manifest.
#[test]
pub(super) fn served_web_bundles_need_the_manifest_the_registry_and_the_projection_to_agree() {
    use crate::domain::aggregate::plugin::{WebBundleApproval, served_web_bundles};
    use flare_im_core_capability_core::plugin::bridge::BridgePermission;
    let manifest = PluginManifest::from_json(board_manifest(false).as_bytes()).unwrap();
    let projected = ProjectedWebBundle {
        id: "board".into(),
        sha256: "ab".repeat(32),
        urls: board_entry().urls,
        files: board_entry().files,
        permissions: [BridgePermission::PluginHttp].into(),
    };
    let approved: std::collections::BTreeMap<String, String> =
        [("board".to_owned(), "ab".repeat(32))].into();
    assert_eq!(
        served_web_bundles(&manifest, std::slice::from_ref(&projected), Some(&approved)),
        vec![board_entry()]
    );
    assert!(served_web_bundles(&manifest, std::slice::from_ref(&projected), None).is_empty());
    let stale: std::collections::BTreeMap<String, String> =
        [("board".to_owned(), "cd".repeat(32))].into();
    assert!(
        served_web_bundles(&manifest, std::slice::from_ref(&projected), Some(&stale)).is_empty(),
        "the registry approved other bytes"
    );
    let mut forged = projected.clone();
    forged.sha256 = "cd".repeat(32);
    assert!(
        served_web_bundles(&manifest, &[forged], Some(&stale)).is_empty(),
        "the manifest signs another digest"
    );
    let approval = |sha256: String, size: u64| WebBundleApproval {
        plugin_id: "example.echo".into(),
        plugin_version: "1.0.0".into(),
        bundle_id: "board".into(),
        sha256,
        size,
    };
    assert!(approval("ab".repeat(32), 4096).check(&manifest).is_ok());
    assert!(approval("cd".repeat(32), 4096).check(&manifest).is_err());
    assert!(approval("ab".repeat(32), 4097).check(&manifest).is_err());
    let mut other = approval("ab".repeat(32), 4096);
    other.bundle_id = "other".into();
    assert!(other.check(&manifest).is_err());
}

#[tokio::test]
pub(super) async fn ui_catalog_query_operations_are_only_authorized_signed_queries() {
    let ctx = identity(SignedActorType::User);
    let mut raw = serde_json::to_value(manifest_with_error()).unwrap();
    raw["clientExtensions"] = serde_json::json!({"platforms":["web"],"contributions":[{"kind":"message-content","id":"example.echo.card","schemaVersion":1,"requiredPermissions":[],"schema":{"title":"Echo","actions":[{"id":"run","label":"Run","target":{"kind":"operation","operation":"example.echo.run"}}]}}]});
    let original = raw["capabilities"][0]["operations"][0].clone();
    for id in [
        "allowed",
        "unapproved",
        "no-permission",
        "no-scope",
        "stopped",
        "staff",
        "workload",
    ] {
        let mut query = original.clone();
        query["id"] = serde_json::json!(id);
        query["http"] = serde_json::json!({"method":"GET","path":format!("/{id}")});
        if id == "allowed" {
            query["http"] = serde_json::json!({
                "method": "GET", "path": "/items/{itemId}", "maxBodyBytes": 512
            });
            query["inputSchema"] = serde_json::json!({
                "type": "object", "required": ["itemId"],
                "properties": {"itemId": {"type": "string"}}
            });
        }
        if id == "staff" {
            query["http"]["audience"] = "staff".into();
        }
        if id == "workload" {
            query.as_object_mut().unwrap().remove("http");
        }
        if id == "no-scope" {
            query["permissionIds"] = serde_json::json!(["example.echo.scoped"]);
        }
        if id == "no-permission" {
            query["permissionIds"] = serde_json::json!(["example.echo.private"]);
        }
        raw["capabilities"][0]["operations"]
            .as_array_mut()
            .unwrap()
            .push(query);
    }
    raw["workloadOperations"] = serde_json::json!(["example.echo.workload"]);
    raw["admin"] = serde_json::json!({
        "contractVersion": flare_im_core_capability_core::plugin::admin::ADMIN_CONTRACT_VERSION,
        "permissions":[{"id":"read","label":{"en-US":"Read"},"risk":"low"}],
        "operations":[{"id":"example.echo.staff","permission":"read"}]
    });
    let mut permission = raw["permissions"][0].clone();
    permission["id"] = "example.echo.scoped".into();
    permission["dataScopes"] = serde_json::json!(["example.echo.private"]);
    raw["permissions"]
        .as_array_mut()
        .unwrap()
        .push(permission.clone());
    permission["dataScopes"] = serde_json::json!([]);
    permission["id"] = serde_json::json!("example.echo.private");
    raw["permissions"].as_array_mut().unwrap().push(permission);
    raw["clientExtensions"]["contributions"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({
            "kind":"page","id":"example.echo.recovery","schemaVersion":1,"requiredPermissions":[],
            "schema":{"title":"Recovery","actions":[{"id":"observe","label":"Check original",
                "target":{"kind":"operation","operation":"example.echo.allowed"},
                "command":{"slot":"example.echo.workflow","mode":"observe"}}]}
        }));
    let mut projected = snapshot("http://127.0.0.1:1".into());
    projected.plugins[0] =
        with_manifest(&projected.plugins[0], &serde_json::to_string(&raw).unwrap());
    for id in [
        "allowed",
        "no-permission",
        "no-scope",
        "stopped",
        "staff",
        "workload",
    ] {
        projected.plugins[0]
            .grant
            .approved_operations
            .insert(format!("example.echo.{id}"));
    }
    projected.plugins[0]
        .grant
        .approved_permissions
        .insert("example.echo.scoped".into());
    let reader = Arc::new(Projection(Mutex::new(Some(projected))));
    let routes = Arc::new(PluginRouteBook::new().with_plugin_invocation(Arc::new(crate::infrastructure::adapters::plugin_invocation_grpc::PluginInvocationGrpcAdapter::plaintext_loopback_fixture())).with_runtime_authorization(reader, None));
    let backend_config = policy();
    backend_config.set_app_capability("app-a", "example.echo.stopped", false);
    let backend: Arc<dyn CapabilityPolicyBackend> = backend_config.clone();
    let mut request = command();
    request.capability_id = flare_im_core_capability_core::plugin::ui::UI_CATALOG_OPERATION.into();
    request.payload = Some(catalog_payload(false));
    let result = dispatch_remote(&ctx, &request, &routes, &backend, Duration::from_secs(1))
        .await
        .unwrap();
    let catalog: flare_im_core_capability_core::plugin::ui::UiCatalog =
        serde_json::from_value(result.data["catalog"].clone()).unwrap();
    let plugin = &catalog.plugins[0];
    assert_eq!(
        plugin.query_operations,
        ["example.echo.allowed".into()].into()
    );
    assert!(plugin.query_operations.is_subset(&plugin.operations));
    assert_eq!(
        plugin
            .http_routes
            .keys()
            .cloned()
            .collect::<std::collections::BTreeSet<_>>(),
        plugin.operations
    );
    assert_eq!(
        plugin.http_routes["example.echo.run"].max_body_bytes,
        Some(65536)
    );
    let allowed = &plugin.http_routes["example.echo.allowed"];
    assert_eq!(
        serde_json::to_value(allowed).unwrap(),
        serde_json::json!({
            "method": "GET", "path": "/items/{itemId}", "maxBodyBytes": 512, "audience": "user"
        })
    );
    assert_eq!(allowed.path_params("/items/abc").unwrap()["itemId"], "abc");
    assert_eq!(plugin.errors, manifest_with_error().errors);
    assert!(plugin.operations.contains("example.echo.run"));
    backend_config.set_app_capability("app-a", "example.echo.allowed", false);
    let closed = dispatch_remote(&ctx, &request, &routes, &backend, Duration::from_secs(1))
        .await
        .unwrap();
    assert!(
        closed.data["catalog"]["plugins"][0]
            .get("queryOperations")
            .is_none(),
        "a stopped query is not offered"
    );
}

#[tokio::test]
pub(super) async fn scan_catalog_authorizes_its_resolver_without_an_observe_action() {
    let ctx = identity(SignedActorType::User);
    let mut raw: Value = serde_json::from_str(&echo_manifest()).unwrap();
    let mut query = raw["capabilities"][0]["operations"][0].clone();
    query["id"] = serde_json::json!("resolve");
    query["http"] = serde_json::json!({"method":"GET","path":"/resolve"});
    raw["capabilities"][0]["operations"]
        .as_array_mut()
        .unwrap()
        .push(query);
    raw["clientExtensions"] = serde_json::json!({"platforms":["web"],"contributions":[
        {"kind":"page","id":"example.echo.scan-page","schemaVersion":1,
         "requiredPermissions":[],"schema":{"title":"Preview"}},
        {"kind":"scan-handler","id":"example.echo.scan-handler","schemaVersion":1,
         "requiredPermissions":[],"schema":{"title":"Scan"},"scan":{
            "routeKey":"echo","resolve":"example.echo.resolve",
            "pages":["example.echo.scan-page"],"sources":["camera","album"]}}
    ]});
    let mut projected = snapshot("http://127.0.0.1:1".into());
    projected.plugins[0] =
        with_manifest(&projected.plugins[0], &serde_json::to_string(&raw).unwrap());
    projected.plugins[0]
        .grant
        .approved_operations
        .insert("example.echo.resolve".into());
    let reader = Arc::new(Projection(Mutex::new(Some(projected))));
    let routes = Arc::new(PluginRouteBook::new().with_plugin_invocation(Arc::new(crate::infrastructure::adapters::plugin_invocation_grpc::PluginInvocationGrpcAdapter::plaintext_loopback_fixture())).with_runtime_authorization(reader, None));
    let backend_config = policy();
    let backend: Arc<dyn CapabilityPolicyBackend> = backend_config.clone();
    let mut request = command();
    request.capability_id = flare_im_core_capability_core::plugin::ui::UI_CATALOG_OPERATION.into();
    request.payload = Some(catalog_payload(false));
    let result = dispatch_remote(&ctx, &request, &routes, &backend, Duration::from_secs(1))
        .await
        .unwrap();
    let catalog: flare_im_core_capability_core::plugin::ui::UiCatalog =
        serde_json::from_value(result.data["catalog"].clone()).unwrap();
    assert_eq!(
        catalog.plugins[0].query_operations,
        ["example.echo.resolve".into()].into()
    );
    assert!(
        catalog.plugins[0]
            .extensions
            .contributions
            .iter()
            .any(|c| c.scan.is_some())
    );

    backend_config.set_app_capability("app-a", "example.echo.resolve", false);
    let closed = dispatch_remote(&ctx, &request, &routes, &backend, Duration::from_secs(1))
        .await
        .unwrap();
    let catalog: flare_im_core_capability_core::plugin::ui::UiCatalog =
        serde_json::from_value(closed.data["catalog"].clone()).unwrap();
    assert!(catalog.plugins[0].query_operations.is_empty());
    assert!(
        catalog.plugins[0]
            .extensions
            .contributions
            .iter()
            .all(|c| c.scan.is_none())
    );
}

#[tokio::test]
pub(super) async fn native_catalog_exposes_only_approved_transient_commands() {
    let ctx = identity(SignedActorType::User);
    let mut raw: Value = serde_json::from_str(&echo_manifest()).unwrap();
    let original = raw["capabilities"][0]["operations"][0].clone();
    for id in [
        "challenge",
        "durable",
        "nested",
        "query",
        "unapproved",
        "private",
        "stopped",
    ] {
        let mut op = original.clone();
        op["id"] = serde_json::json!(id);
        op["http"]["path"] = serde_json::json!(format!("/{id}"));
        if matches!(id, "challenge" | "unapproved" | "private" | "stopped") {
            op["transient"] = serde_json::json!(true);
        }
        if id == "query" {
            op["http"]["method"] = serde_json::json!("GET");
        }
        if id == "durable" {
            op["inputSchema"] =
                serde_json::json!({"type":"object","properties":{"commandId":{"type":"string"}}});
        }
        if id == "nested" {
            op["inputSchema"] = serde_json::json!({"type":"object","allOf":[{"type":"object","required":["command_id"]}]});
        }
        if id == "private" {
            op["permissionIds"] = serde_json::json!(["example.echo.private"]);
        }
        raw["capabilities"][0]["operations"]
            .as_array_mut()
            .unwrap()
            .push(op);
    }
    let mut private = raw["permissions"][0].clone();
    private["id"] = serde_json::json!("example.echo.private");
    raw["permissions"].as_array_mut().unwrap().push(private);
    raw["clientExtensions"] = serde_json::json!({"platforms":["web"],"nativeCapabilities":["reauthenticate"],
        "contributions":[{"kind":"page","id":"example.echo.security","schemaVersion":1,"requiredPermissions":[],
        "schema":{"title":"Security","actions":[{"id":"verify","label":"Verify",
            "target":{"kind":"native","capability":"reauthenticate"}}]}}]});
    let mut projected = snapshot("http://127.0.0.1:1".into());
    projected.plugins[0] =
        with_manifest(&projected.plugins[0], &serde_json::to_string(&raw).unwrap());
    for id in [
        "challenge",
        "durable",
        "nested",
        "query",
        "private",
        "stopped",
    ] {
        projected.plugins[0]
            .grant
            .approved_operations
            .insert(format!("example.echo.{id}"));
    }
    let reader = Arc::new(Projection(Mutex::new(Some(projected))));
    let routes = Arc::new(PluginRouteBook::new().with_plugin_invocation(Arc::new(crate::infrastructure::adapters::plugin_invocation_grpc::PluginInvocationGrpcAdapter::plaintext_loopback_fixture())).with_runtime_authorization(reader, None));
    let backend_config = policy();
    backend_config.set_app_capability("app-a", "example.echo.stopped", false);
    let backend: Arc<dyn CapabilityPolicyBackend> = backend_config;
    let mut request = command();
    request.capability_id = flare_im_core_capability_core::plugin::ui::UI_CATALOG_OPERATION.into();
    request.payload = Some(catalog_payload(false));
    let result = dispatch_remote(&ctx, &request, &routes, &backend, Duration::from_secs(1))
        .await
        .unwrap();
    let catalog: flare_im_core_capability_core::plugin::ui::UiCatalog =
        serde_json::from_value(result.data["catalog"].clone()).unwrap();
    assert_eq!(
        catalog.plugins[0].transient_operations,
        ["example.echo.challenge".into()].into()
    );
    assert!(
        catalog.plugins[0]
            .transient_operations
            .is_subset(&catalog.plugins[0].operations)
    );
    assert!(catalog.plugins[0].operations.contains("example.echo.run"));
}

#[tokio::test]
pub(super) async fn ui_catalog_lists_the_authorized_transient_operations() {
    let ctx = identity(SignedActorType::User);
    let mut raw: Value = serde_json::from_str(&echo_manifest()).unwrap();
    raw["clientExtensions"] = serde_json::json!({"platforms":["web"],"contributions":[{"kind":"message-content","id":"example.echo.card","schemaVersion":1,"requiredPermissions":[],"schema":{"title":"Echo","actions":[{"id":"run","label":"Run","target":{"kind":"operation","operation":"example.echo.run"}}]}}]});
    let original = raw["capabilities"][0]["operations"][0].clone();
    let sealed = serde_json::json!({"kind":"pin", "field":"code", "prompt":"Enter code",
        "confirmation":{"field":"repeatedCode", "prompt":"Confirm code"}});
    for id in ["transient", "unapproved-transient"] {
        let mut transient = original.clone();
        transient["id"] = serde_json::json!(id);
        transient["http"]["path"] = serde_json::json!(format!("/{id}"));
        transient["transient"] = serde_json::json!(true);
        transient["inputSchema"]["properties"]["code"] = serde_json::json!({"type":"string"});
        transient["inputSchema"]["properties"]["repeatedCode"] =
            serde_json::json!({"type":"string"});
        transient["sealed"] = sealed.clone();
        raw["capabilities"][0]["operations"]
            .as_array_mut()
            .unwrap()
            .push(transient);
    }
    let mut projected = snapshot("http://127.0.0.1:1".into());
    projected.plugins[0] =
        with_manifest(&projected.plugins[0], &serde_json::to_string(&raw).unwrap());
    projected.plugins[0]
        .grant
        .approved_operations
        .insert("example.echo.transient".into());
    let reader = Arc::new(Projection(Mutex::new(Some(projected))));
    let routes = Arc::new(PluginRouteBook::new().with_plugin_invocation(Arc::new(crate::infrastructure::adapters::plugin_invocation_grpc::PluginInvocationGrpcAdapter::plaintext_loopback_fixture())).with_runtime_authorization(reader, None));
    let backend: Arc<dyn CapabilityPolicyBackend> = policy();
    let mut request = command();
    request.capability_id = flare_im_core_capability_core::plugin::ui::UI_CATALOG_OPERATION.into();
    request.payload = Some(catalog_payload(false));
    let result = dispatch_remote(&ctx, &request, &routes, &backend, Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(
        result.data["catalog"]["plugins"][0]["transientOperations"],
        serde_json::json!(["example.echo.transient"])
    );
    assert_eq!(
        result.data["catalog"]["plugins"][0]["sealedOperations"],
        serde_json::json!({"example.echo.transient": sealed})
    );
    let catalog: flare_im_core_capability_core::plugin::ui::UiCatalog =
        serde_json::from_value(result.data["catalog"].clone()).unwrap();
    let plugin = &catalog.plugins[0];
    assert_eq!(
        plugin.transient_operations,
        ["example.echo.transient".into()].into()
    );
    assert!(plugin.transient_operations.is_subset(&plugin.operations));
    assert!(!plugin.transient_operations.contains("example.echo.run"));
    assert!(plugin.query_operations.is_empty());
}

/// Design 6.3: an action whose operation a closed feature gates leaves every surface, including a
/// page that stays open (an 「open account」 action on a plugin home page); reopening brings it back.
#[tokio::test]
pub(super) async fn a_closed_feature_drops_the_page_actions_targeting_its_operations() {
    let ctx = identity(SignedActorType::User);
    let mut raw: Value = serde_json::from_str(&echo_manifest()).unwrap();
    let mut other = raw["capabilities"][0]["operations"][0].clone();
    other["id"] = serde_json::json!("other");
    other["http"]["path"] = serde_json::json!("/other");
    let mut home = other.clone();
    home["id"] = serde_json::json!("home");
    home["http"] = serde_json::json!({"method":"GET","path":"/home"});
    raw["capabilities"][0]["operations"]
        .as_array_mut()
        .unwrap()
        .extend([other, home]);
    raw["clientExtensions"] = serde_json::json!({"platforms":["web"],"contributions":[{"kind":"page","id":"example.echo.page.home","schemaVersion":1,"requiredPermissions":["example.echo.run"],"source":{"operation":"example.echo.home"},"schema":{"title":"Home","fields":[],"actions":[{"id":"open","label":"Open","target":{"kind":"operation","operation":"example.echo.run"}},{"id":"other","label":"Other","target":{"kind":"operation","operation":"example.echo.other"}}],"translations":{"en-US":{"title":"Home","fields":[],"actions":{"open":"Open","other":"Other"}}}}}],"nativeCapabilities":[]});
    let mut projected = snapshot("http://127.0.0.1:1".into());
    projected.plugins[0] =
        with_manifest(&projected.plugins[0], &serde_json::to_string(&raw).unwrap());
    for operation in ["example.echo.other", "example.echo.home"] {
        projected.plugins[0]
            .grant
            .approved_operations
            .insert(operation.into());
    }
    let reader = Arc::new(Projection(Mutex::new(None)));
    let routes = Arc::new(PluginRouteBook::new().with_plugin_invocation(Arc::new(crate::infrastructure::adapters::plugin_invocation_grpc::PluginInvocationGrpcAdapter::plaintext_loopback_fixture())).with_runtime_authorization(reader.clone(), None));
    let mut request = command();
    request.capability_id = flare_im_core_capability_core::plugin::ui::UI_CATALOG_OPERATION.into();
    request.payload = Some(catalog_payload(false));
    let backend: Arc<dyn CapabilityPolicyBackend> = policy();
    for (open, expected) in [(false, vec!["other"]), (true, vec!["open", "other"])] {
        let mut value = projected.clone();
        value.plugins[0] = with_features(&value.plugins[0], [("run".to_owned(), open)].into());
        *reader.0.lock().unwrap() = Some(value);
        let result = dispatch_remote(&ctx, &request, &routes, &backend, Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(
            result.data["catalog"]["plugins"][0]["queryOperations"],
            serde_json::json!(["example.echo.home"]),
            "every authorized query is listed, Observe actions or not"
        );
        let catalog: flare_im_core_capability_core::plugin::ui::UiCatalog =
            serde_json::from_value(result.data["catalog"].clone()).unwrap();
        let plugin = &catalog.plugins[0];
        assert_eq!(
            plugin.operations.contains("example.echo.run"),
            open,
            "open={open}"
        );
        let page = &plugin.extensions.contributions[0];
        assert_eq!(page.id, "example.echo.page.home");
        let actions: Vec<&str> = page.schema.actions.iter().map(|a| a.id.as_str()).collect();
        assert_eq!(actions, expected, "open={open}");
        let translated: Vec<&str> = page.schema.translations["en-US"]
            .actions
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(translated, expected, "open={open}");
        page.schema.validate().unwrap();
    }
}

/// The platform stamps a changed projection with its database clock. With Core's clock 2.85 s
/// behind (V4 full stack), every plugin of the application read `PLUGIN_DISABLED` until Core
/// caught up, `status` and `claim` included. A start within the tolerated skew is in effect; one
/// beyond it, an expiry or a disable still closes the plugin.
#[tokio::test]
pub(super) async fn projection_issued_ahead_of_core_clock_keeps_plugins_in_effect() {
    use flare_im_core_capability_core::plugin::authorization::CLOCK_SKEW_MARGIN_MS;
    use flare_im_core_service_kit::plugin_platform::PLUGIN_DISABLED;
    let now = chrono::Utc::now().timestamp_millis();
    let mut value = snapshot("http://127.0.0.1:1".into());
    value.issued_at_ms = now + 2_850;
    value.valid_until_ms = now + 300_000;
    value.plugins[0].grant.valid_from_ms = value.issued_at_ms;
    value.plugins[0].grant.valid_until_ms = value.valid_until_ms;
    value.validate(now).unwrap();
    let backend: Arc<dyn CapabilityPolicyBackend> = policy();
    let mut resolved_plugin = None;
    assert_eq!(
        authorize_user_operation(
            &value,
            "app-a",
            "u1",
            "example.echo.run",
            &backend,
            now,
            &mut resolved_plugin
        )
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        resolved_plugin.as_deref(),
        Some(value.plugins[0].grant.plugin_id.as_str())
    );

    let ctx = identity(SignedActorType::User);
    let mut request = command();
    request.capability_id = flare_im_core_capability_core::plugin::ui::UI_CATALOG_OPERATION.into();
    request.payload = Some(catalog_payload(false));
    let reader = Arc::new(Projection(Mutex::new(Some(value.clone()))));
    let routes = Arc::new(PluginRouteBook::new().with_plugin_invocation(Arc::new(crate::infrastructure::adapters::plugin_invocation_grpc::PluginInvocationGrpcAdapter::plaintext_loopback_fixture())).with_runtime_authorization(reader, None));
    let catalog = dispatch_remote(&ctx, &request, &routes, &backend, Duration::from_secs(1))
        .await
        .unwrap();
    assert!(
        catalog.data["catalog"]["unavailable"]
            .as_array()
            .is_none_or(|unavailable| unavailable.is_empty()),
        "{}",
        catalog.data
    );

    for close in ["start beyond skew", "expired", "disabled"] {
        let mut closed = value.clone();
        let grant = &mut closed.plugins[0].grant;
        match close {
            "start beyond skew" => grant.valid_from_ms = now + CLOCK_SKEW_MARGIN_MS + 1,
            "expired" => grant.valid_until_ms = now,
            _ => grant.enabled = false,
        }
        let result = authorize_user_operation(
            &closed,
            "app-a",
            "u1",
            "example.echo.run",
            &backend,
            now,
            &mut None,
        )
        .await;
        let Err(error) = result else {
            panic!("{close} must close the plugin");
        };
        assert_eq!(error.plugin_code(), Some(PLUGIN_DISABLED), "{close}");
    }
}

fn navigation_plugin(id: &str, actions: Value, choices: Value) -> ResolvedPlugin {
    let base = snapshot("http://127.0.0.1:1".into()).plugins.remove(0);
    let mut raw: Value =
        serde_json::from_str(&echo_manifest().replace("example.echo", id)).unwrap();
    raw["dependencyChoices"] = choices;
    raw["clientExtensions"] = serde_json::json!({"platforms":["web"], "nativeCapabilities":[],
        "contributions":[{"kind":"page","id":format!("{id}.home"),"schemaVersion":1,
            "requiredPermissions":[format!("{id}.run")],
            "schema":{"title":"Home","fields":[],"actions":actions}}]});
    let raw = serde_json::to_string(&raw).unwrap();
    let digest = digest_bytes(raw.as_bytes());
    let mut grant = base.grant.clone();
    grant.plugin_id = id.into();
    grant.grant_id = format!("grant-{id}");
    grant.approved_operations = [format!("{id}.run")].into();
    grant.approved_permissions = [format!("{id}.run")].into();
    grant.manifest_digest = digest.clone();
    let mut deployment = base.deployment.clone();
    deployment.plugin_id = id.into();
    deployment.deployment_id = format!("deployment-{id}");
    deployment.manifest_digest = digest;
    ResolvedPlugin::new(
        grant,
        Arc::new(PluginManifest::from_json(raw.as_bytes()).unwrap()),
        deployment,
        base.configuration_digest.clone(),
        Default::default(),
        base.features.clone(),
    )
    .unwrap()
}

async fn navigation_catalog(
    plugins: Vec<ResolvedPlugin>,
    stopped: Option<&str>,
) -> Vec<flare_im_core_capability_core::plugin::ui::UiAction> {
    use flare_im_core_capability_core::plugin::ui::UiCatalog;

    let catalog: UiCatalog =
        serde_json::from_value(navigation_catalog_response(plugins, stopped, false).await).unwrap();
    catalog
        .plugins
        .into_iter()
        .find(|p| p.plugin_id == "example.echo")
        .unwrap()
        .extensions
        .contributions
        .remove(0)
        .schema
        .actions
}

async fn navigation_catalog_response(
    mut plugins: Vec<ResolvedPlugin>,
    stopped: Option<&str>,
    bundle: bool,
) -> Value {
    use flare_im_core_capability_core::plugin::ui::UI_CATALOG_OPERATION;

    let mut projected = snapshot("http://127.0.0.1:1".into());
    for plugin in &mut plugins {
        plugin.grant.valid_from_ms = projected.issued_at_ms;
        plugin.grant.valid_until_ms = projected.valid_until_ms;
    }
    projected.plugins = plugins;
    projected
        .validate(chrono::Utc::now().timestamp_millis())
        .unwrap();
    let reader = Arc::new(Projection(Mutex::new(Some(projected))));
    let routes = Arc::new(PluginRouteBook::new().with_runtime_authorization(reader, None));
    let backend = policy();
    if let Some(operation) = stopped {
        backend.set_app_capability("app-a", operation, false);
    }
    let backend: Arc<dyn CapabilityPolicyBackend> = backend;
    let ctx = identity(SignedActorType::User);
    let mut request = command();
    request.capability_id = UI_CATALOG_OPERATION.into();
    request.payload = Some(catalog_payload(bundle));
    let response = dispatch_remote(&ctx, &request, &routes, &backend, Duration::from_secs(1))
        .await
        .unwrap();
    for plugin in response.data["catalog"]["plugins"].as_array().unwrap() {
        assert_no_catalog_aliases(&plugin["extensions"]["contributions"]);
    }
    response.data["catalog"].clone()
}

fn assert_no_catalog_aliases(value: &Value) {
    match value {
        Value::String(value) => assert!(!value.starts_with('@'), "catalog leaked {value}"),
        Value::Array(items) => items.iter().for_each(assert_no_catalog_aliases),
        Value::Object(fields) => {
            for (key, value) in fields {
                assert!(!key.starts_with('@'), "catalog leaked key {key}");
                assert_no_catalog_aliases(value);
            }
        }
        _ => {}
    }
}

fn variant_navigation_plugin() -> ResolvedPlugin {
    use serde_json::json;

    let mut base = snapshot("http://127.0.0.1:1".into()).plugins.remove(0);
    let mut raw: Value = serde_json::from_str(&echo_manifest()).unwrap();
    let mut read = raw["capabilities"][0]["operations"][0].clone();
    read["id"] = json!("read");
    read["http"] = json!({"method":"GET","path":"/read"});
    raw["capabilities"][0]["operations"]
        .as_array_mut()
        .unwrap()
        .push(read);
    raw["features"][0]["gates"]["operations"]
        .as_array_mut()
        .unwrap()
        .push(json!("example.echo.read"));
    base.grant
        .approved_operations
        .insert("example.echo.read".into());
    raw["dependencyChoices"] = json!([{"alias":"pay","optional":true,"oneOf":[
        {"pluginId":"plugin.example.pay","versionRange":"^1"},
        {"pluginId":"plugin.example.ledger","versionRange":"^1"}
    ]}]);
    let open = json!({
        "id":"open", "label":"Open",
        "target":{"kind":"page","pluginId":"@pay","page":"home"}
    });
    raw["clientExtensions"] = json!({
        "platforms":["web"],
        "webBundles":[{"id":"board","sha256":"ab".repeat(32),"size":4096,"bridge":1}],
        "contributions":[
            {"kind":"page","id":"example.echo.compose","schemaVersion":1,
             "requiredPermissions":["example.echo.run"],"schema":{"title":"Compose"},
             "variants":[
                {"id":"bundle","bundle":{"id":"board","route":"/"},
                 "requires":{"bundle":{"id":"board","bridge":1}}},
                {"id":"plain","schema":{"title":"Compose","actions":[open,
                    {"id":"follow","label":"Continue",
                     "target":{"kind":"operation","operation":"example.echo.run"},
                     "continuation":{"pluginId":"@pay","page":"home","input":{"ref":"/result/id"}}},
                    {"id":"missing","label":"Continue",
                     "target":{"kind":"operation","operation":"example.echo.run"},
                     "continuation":{"pluginId":"@pay","page":"missing"}}
                ]}}]},
            {"kind":"message-content","id":"example.echo.card","schemaVersion":1,
             "requiredPermissions":["example.echo.run"],"schema":{"title":"Card"},
             "variants":[{"id":"plain","detail":{"operation":"example.echo.read",
                 "document":{"title":"Detail","actions":[open]}}}]}
        ]
    });
    with_manifest(&base, &raw.to_string())
        .with_web_bundles(vec![board_entry()])
        .unwrap()
}

#[tokio::test]
pub(super) async fn catalog_rewrites_selected_variant_and_fallback_pages() {
    use flare_im_core_capability_core::plugin::ui::lenient::{Prepared, prepare_contribution};
    use serde_json::json;

    let source = variant_navigation_plugin();
    let provider = |id| navigation_plugin(id, json!([]), json!([]));
    let pay = "plugin.example.pay";
    let ledger = "plugin.example.ledger";
    let mut blocked = provider(pay);
    blocked.grant.approved_permissions.clear();
    for bundle in [false, true] {
        let vocabulary = catalog_descriptor(bundle).vocabulary();
        for (providers, destination) in [
            (vec![provider(pay)], Some(pay)),
            (vec![provider(ledger)], Some(ledger)),
            (vec![], None),
            (vec![provider(pay), provider(ledger)], None),
            (vec![blocked.clone()], None),
        ] {
            let plugins = std::iter::once(source.clone()).chain(providers).collect();
            let catalog = navigation_catalog_response(plugins, None, bundle).await;
            let compose = &catalog["plugins"][0]["extensions"]["contributions"][0];
            let card = &catalog["plugins"][0]["extensions"]["contributions"][1];
            assert!(matches!(
                prepare_contribution(compose, &vocabulary),
                Prepared::Ready(_)
            ));
            assert!(matches!(
                prepare_contribution(card, &vocabulary),
                Prepared::Ready(_)
            ));
            assert_eq!(compose["variant"], if bundle { "bundle" } else { "plain" });
            assert!(compose.get("variants").is_none());
            let actions = compose["schema"]["actions"].as_array().unwrap();
            let detail_actions = card["detail"]["document"]["actions"].as_array().unwrap();
            if let Some(id) = destination {
                let page = format!("{id}.home");
                assert_eq!(actions.len(), 2);
                assert_eq!(detail_actions.len(), 1);
                let target = json!({"kind":"page","pluginId":id,"page":page});
                assert_eq!(actions[0]["target"], target);
                assert_eq!(detail_actions[0]["target"], target);
                assert_eq!(
                    actions[1]["continuation"],
                    json!({"pluginId":id,"page":page,"input":{"ref":"/result/id"}})
                );
            } else {
                assert!(actions.is_empty() && detail_actions.is_empty());
            }
        }
    }
}

#[tokio::test]
pub(super) async fn catalog_cross_plugin_pages_require_an_enabled_approved_destination() {
    let source = navigation_plugin(
        "example.echo",
        serde_json::json!([
            {"id":"local","label":"Local","target":{"kind":"page","page":"example.echo.home"}},
            {"id":"peer","label":"Peer","target":{"kind":"page","pluginId":"plugin.example.pay","page":"plugin.example.pay.home"}},
            {"id":"absent","label":"Absent","target":{"kind":"page","pluginId":"plugin.example.pay","page":"plugin.example.pay.missing"}},
            {"id":"alias","label":"Alias","target":{"kind":"page","pluginId":"@pay","page":"home"}},
            {"id":"follow","label":"Follow","target":{"kind":"operation","operation":"example.echo.run"},
                "continuation":{"pluginId":"@pay","page":"home","input":{"ref":"/result/id"}}},
            {"id":"missing","label":"Missing","target":{"kind":"operation","operation":"example.echo.run"},
                "continuation":{"pluginId":"@pay","page":"missing"}}
        ]),
        serde_json::json!([{"alias":"pay","optional":true,"oneOf":[
            {"pluginId":"plugin.example.pay","versionRange":"^1"},
            {"pluginId":"plugin.example.ledger","versionRange":"^1"}
        ]}]),
    );
    let peer = navigation_plugin(
        "plugin.example.pay",
        serde_json::json!([]),
        serde_json::json!([]),
    );
    let alternate = navigation_plugin(
        "plugin.example.ledger",
        serde_json::json!([]),
        serde_json::json!([]),
    );
    for reversed in [false, true] {
        for blocked in [
            "none",
            "absent",
            "disabled",
            "revoked",
            "permission",
            "operation",
            "switch",
            "ambiguous",
            "alternate",
        ] {
            let mut peer = peer.clone();
            match blocked {
                "disabled" => peer.grant.enabled = false,
                "revoked" => peer.grant.revoked = true,
                "permission" => peer.grant.approved_permissions.clear(),
                "operation" => peer.grant.approved_operations.clear(),
                _ => {}
            }
            let mut projected = vec![source.clone()];
            if !matches!(blocked, "absent" | "alternate") {
                projected.push(peer);
            }
            if matches!(blocked, "ambiguous" | "alternate") {
                projected.push(alternate.clone());
            }
            if reversed {
                projected.reverse();
            }
            let stopped = (blocked == "switch").then_some("plugin.example.pay.run");
            let actions = navigation_catalog(projected, stopped).await;
            assert_navigation_actions(&actions, blocked);
        }
    }
}

fn assert_navigation_actions(
    actions: &[flare_im_core_capability_core::plugin::ui::UiAction],
    blocked: &str,
) {
    use flare_im_core_capability_core::plugin::ui::{UiActionContinuation, UiActionTarget};
    let ids: Vec<_> = actions.iter().map(|action| action.id.as_str()).collect();
    assert_eq!(
        ids,
        match blocked {
            "none" => vec!["local", "peer", "alias", "follow"],
            "alternate" => vec!["local", "alias", "follow"],
            "ambiguous" => vec!["local", "peer"],
            _ => vec!["local"],
        },
        "destination {blocked}",
    );
    if matches!(blocked, "none" | "alternate") {
        let id = if blocked == "none" {
            "plugin.example.pay"
        } else {
            "plugin.example.ledger"
        };
        let page = format!("{id}.home");
        assert_eq!(
            actions[actions.len() - 2].target,
            UiActionTarget::Page {
                plugin_id: Some(id.into()),
                page: page.clone()
            },
        );
        let Some(UiActionContinuation::Page(transition)) = &actions.last().unwrap().continuation
        else {
            panic!("expected a page continuation");
        };
        assert_eq!(transition.plugin_id.as_deref(), Some(id));
        assert_eq!(transition.page, page);
        assert_eq!(transition.input["ref"], "/result/id");
    }
}
