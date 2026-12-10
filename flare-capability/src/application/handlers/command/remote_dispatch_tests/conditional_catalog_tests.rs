use super::*;
use flare_im_core_capability_core::plugin::ui::{UI_CATALOG_OPERATION, UiCatalogResponse};
use flare_im_core_service_kit::plugin_platform::PLUGIN_PROJECTION_LAPSED;
use serde_json::json;

async fn read_catalog(
    routes: &Arc<PluginRouteBook>,
    policy: &Arc<dyn CapabilityPolicyBackend>,
    digest: Option<&str>,
) -> Result<Value> {
    let mut request = command();
    request.capability_id = UI_CATALOG_OPERATION.into();
    request.payload = Some(json!({"descriptor": catalog_descriptor(false), "digest": digest}));
    dispatch_remote(
        &identity(SignedActorType::User),
        &request,
        routes,
        policy,
        Duration::from_secs(1),
    )
    .await
    .map(|response| response.data)
}

#[tokio::test]
async fn current_digest_returns_only_version_and_lease() {
    let mut snapshot = snapshot("http://127.0.0.1:1".into());
    let initial_expiry = snapshot.issued_at_ms + 5_000;
    snapshot.valid_until_ms = initial_expiry;
    snapshot.plugins[0].grant.valid_until_ms = initial_expiry;
    let reader = Arc::new(Projection(Mutex::new(Some(snapshot.clone()))));
    let routes = Arc::new(PluginRouteBook::new().with_runtime_authorization(reader.clone(), None));
    let policy: Arc<dyn CapabilityPolicyBackend> = policy();

    let first = read_catalog(&routes, &policy, None).await.unwrap();
    let UiCatalogResponse::Full(first) = serde_json::from_value(first).unwrap() else {
        panic!("first read must include the catalog");
    };
    assert_eq!(first.catalog.valid_until_ms, initial_expiry);
    assert_eq!(first.catalog.digest().unwrap(), first.digest);
    assert!(
        first.catalog.plugins[0]
            .http_routes
            .contains_key("example.echo.run")
    );

    let miss = read_catalog(
        &routes,
        &policy,
        Some(&format!("sha256:{}", "0".repeat(64))),
    )
    .await
    .unwrap();
    assert_eq!(miss["digest"], first.digest);
    assert_eq!(miss["catalog"]["appId"], "app-a");

    snapshot.version += 1;
    snapshot.valid_until_ms = initial_expiry + 5_000;
    snapshot.plugins[0].grant.valid_until_ms = snapshot.valid_until_ms;
    *reader.0.lock().unwrap() = Some(snapshot.clone());
    let hit = read_catalog(&routes, &policy, Some(&first.digest))
        .await
        .unwrap();
    assert_eq!(
        hit,
        json!({
            "unchanged": true, "version": snapshot.version, "validUntilMs": snapshot.valid_until_ms
        })
    );
    assert!(matches!(
        serde_json::from_value(hit).unwrap(),
        UiCatalogResponse::Unchanged(_)
    ));

    snapshot.valid_until_ms = chrono::Utc::now().timestamp_millis() - 1;
    *reader.0.lock().unwrap() = Some(snapshot);
    let lapsed = read_catalog(&routes, &policy, Some(&first.digest))
        .await
        .unwrap_err();
    assert_eq!(lapsed.into_flare().reason(), PLUGIN_PROJECTION_LAPSED);
}

#[tokio::test]
async fn authorization_changes_invalidate_digest_at_the_same_version() {
    let projected = snapshot("http://127.0.0.1:1".into());
    let reader = Arc::new(Projection(Mutex::new(Some(projected.clone()))));
    let routes = Arc::new(PluginRouteBook::new().with_runtime_authorization(reader.clone(), None));
    let switches = policy();
    let backend: Arc<dyn CapabilityPolicyBackend> = switches.clone();
    let first = read_catalog(&routes, &backend, None).await.unwrap();
    let digest = first["digest"].as_str().unwrap();

    switches.set_app_capability("app-a", "example.echo.run", false);
    let stopped = read_catalog(&routes, &backend, Some(digest)).await.unwrap();
    assert_catalog_changed(&stopped, &first);
    switches.set_app_capability("app-a", "example.echo.run", true);

    let mut revoked = projected.clone();
    revoked.plugins[0].grant.revoked = true;
    let mut disabled = projected.clone();
    disabled.plugins[0].grant.enabled = false;
    let mut feature_closed = projected;
    feature_closed.plugins[0] = with_features(
        &feature_closed.plugins[0],
        [("run".to_owned(), false)].into(),
    );
    for changed in [revoked, disabled, feature_closed] {
        *reader.0.lock().unwrap() = Some(changed);
        let response = read_catalog(&routes, &backend, Some(digest)).await.unwrap();
        assert_catalog_changed(&response, &first);
    }
}

fn assert_catalog_changed(changed: &Value, previous: &Value) {
    assert_ne!(changed["digest"], previous["digest"]);
    assert_eq!(
        changed["catalog"]["version"],
        previous["catalog"]["version"]
    );
    assert_eq!(changed["catalog"]["plugins"], json!([]));
    assert!(changed.get("unchanged").is_none());
}
