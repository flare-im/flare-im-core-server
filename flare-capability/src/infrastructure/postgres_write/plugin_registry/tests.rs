use std::sync::Arc;

use flare_im_core_capability_core::plugin::runtime::{ManifestCache, digest_bytes};
use sqlx::postgres::PgPoolOptions;

use super::PostgresPluginRegistry;
use crate::domain::aggregate::plugin::PluginRegistryError;
use crate::domain::write_repo::plugin_registry::PluginRegistryRepository;

const MANIFEST: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../flare-im-plugin-sdk/flare-im-plugin-protocol/tests/fixtures/plugin-ui-v2-manifest.json"
));

/// A registry whose database is unreachable: the pool is lazy and port 1 has no server.
fn registry() -> PostgresPluginRegistry {
    let pool = PgPoolOptions::new()
        .acquire_timeout(std::time::Duration::from_millis(200))
        .connect_lazy("postgres://flare@127.0.0.1:1/none")
        .unwrap();
    PostgresPluginRegistry::new(Arc::new(pool))
}

/// The authorization reader parsed this manifest into the process's cache; the registry serves
/// the same parse without reading or parsing it again.
#[tokio::test]
async fn the_registry_serves_a_manifest_from_the_shared_cache() {
    let digest = digest_bytes(MANIFEST.as_bytes());
    let shared = Arc::new(ManifestCache::default());
    let parsed = shared.insert(&digest, MANIFEST.as_bytes()).unwrap();

    let served = registry()
        .with_manifests(Arc::clone(&shared))
        .manifest(&digest)
        .await
        .unwrap();
    assert!(Arc::ptr_eq(&parsed, &served));

    // Without the shared cache it has to go to the database.
    assert!(matches!(
        registry().manifest(&digest).await,
        Err(PluginRegistryError::Unavailable)
    ));
}
