use std::time::Duration;

use flare_im_server_runtime::storage::command_idempotency::{self, CommandError, CommandKey};
use sha2::{Digest, Sha256};

use super::*;

const OPERATION: &str = "plugin_package.register";
const RECEIPT_SCOPE: &str = "deployment";
const RETENTION: Duration = Duration::from_secs(24 * 3600);

fn key(evidence: &RegistrationEvidence) -> CommandKey<'_> {
    CommandKey {
        app_id: RECEIPT_SCOPE,
        actor_kind: evidence.actor_kind,
        actor_id: &evidence.actor_id,
        operation: OPERATION,
        request_key: &evidence.idempotency_key,
    }
}

fn fingerprint(reference: &PackageReference, evidence: &RegistrationEvidence) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(reference.sha256());
    hash.update(reference.size_bytes().to_be_bytes());
    hash.update((evidence.reason.len() as u32).to_be_bytes());
    hash.update(evidence.reason.as_bytes());
    if let Some(operator) = &evidence.operator {
        hash.update(operator.as_bytes());
    }
    hash.finalize().into()
}

fn conflict() -> PluginRegistryError {
    PluginRegistryError::Conflict(
        "idempotency key already used for a different package or reason".into(),
    )
}

pub(super) async fn receipt(
    pool: &PgPool,
    reference: &PackageReference,
    evidence: &RegistrationEvidence,
) -> RegistryResult<Option<PluginVersionDetail>> {
    let key = key(evidence);
    let saved: Option<(Vec<u8>, Option<Vec<u8>>)> = sqlx::query_as(
        "SELECT fingerprint,outcome FROM command_idempotency
         WHERE app_id=$1 AND actor_kind=$2 AND actor_id=$3 AND operation=$4 AND request_key=$5
           AND expires_at > clock_timestamp()",
    )
    .bind(key.app_id)
    .bind(key.actor_kind)
    .bind(key.actor_id)
    .bind(key.operation)
    .bind(key.request_key)
    .fetch_optional(pool)
    .await
    .map_err(unavailable)?;
    let Some((saved_hash, saved_outcome)) = saved else {
        return Ok(None);
    };
    if saved_hash.as_slice() != fingerprint(reference, evidence) {
        return Err(conflict());
    }
    let bytes = saved_outcome.ok_or(PluginRegistryError::Unavailable)?;
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(|_| PluginRegistryError::Unavailable)
}

pub(super) async fn register(
    pool: &PgPool,
    version: &NewPluginVersion,
    reference: &PackageReference,
    evidence: &RegistrationEvidence,
) -> RegistryResult<PluginVersionDetail> {
    let outcome = command_idempotency::run(
        pool, key(evidence), fingerprint(reference, evidence), RETENTION,
        async |tx| {
            let detail = store_version(tx, version, reference.sha256()).await?;
            sqlx::query(
                "INSERT INTO capability_audit_log(action,app_id,actor_id,capability_id,detail)
                 VALUES ('plugin_registry',$1,$2,$3,$4)",
            ).bind(RECEIPT_SCOPE).bind(&evidence.actor_id).bind(OPERATION)
             .bind(serde_json::json!({
                 "requestId": evidence.request_id, "reason": evidence.reason, "operator": evidence.operator,
                 "manifestDigest": detail.version.manifest_digest,
                 "created": detail.created,
             }))
             .execute(tx).await.map_err(unavailable)?;
            serde_json::to_vec(&detail).map_err(|_| PluginRegistryError::Unavailable)
        },
    )
    .await
    .map_err(|error| match error {
        CommandError::Conflict => conflict(),
        CommandError::Command(error) => error,
        CommandError::InvalidKey => PluginRegistryError::Invalid("invalid command key".into()),
        _ => PluginRegistryError::Unavailable,
    })?;
    serde_json::from_slice(&outcome.payload).map_err(|_| PluginRegistryError::Unavailable)
}

async fn registration_detail(
    tx: &mut PgConnection,
    digest: &str,
    created: bool,
) -> RegistryResult<PluginVersionDetail> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {VERSION_COLUMNS},manifest_json,key_id,signature,readme,changelog
         FROM plugin_versions WHERE manifest_digest=$1 AND NOT development",
    )))
    .bind(digest)
    .fetch_one(&mut *tx)
    .await
    .map_err(unavailable)?;
    PostgresPluginRegistry::detail(tx, row, Some(created)).await
}

async fn store_version(
    tx: &mut PgConnection,
    version: &NewPluginVersion,
    package_sha256: &str,
) -> RegistryResult<PluginVersionDetail> {
    registry_lock(tx).await?;
    let owner: Option<String> = sqlx::query_scalar(
        "SELECT publisher_id FROM plugin_versions \
         WHERE plugin_id=$1 AND NOT development LIMIT 1",
    )
    .bind(&version.plugin_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(unavailable)?;
    if owner.is_some_and(|owner| owner != version.publisher_id) {
        return Err(PluginRegistryError::Conflict(
            "plugin identity belongs to another publisher".into(),
        ));
    }
    let existing: Option<(String, bool)> = sqlx::query_as(
        "SELECT manifest_digest,development FROM plugin_versions \
         WHERE plugin_id=$1 AND plugin_version=$2",
    )
    .bind(&version.plugin_id)
    .bind(&version.plugin_version)
    .fetch_optional(&mut *tx)
    .await
    .map_err(unavailable)?;
    if let Some((digest, development)) = existing {
        if development {
            return Err(PluginRegistryError::Conflict(
                "a development binding holds this version; stop it first".into(),
            ));
        }
        if digest != version.manifest_digest {
            return Err(PluginRegistryError::Conflict(
                "published plugin versions are immutable".into(),
            ));
        }
        return registration_detail(tx, &version.manifest_digest, false).await;
    }
    let owners: Vec<(String, String)> =
        sqlx::query_as("SELECT plugin_id,namespace FROM plugin_namespaces")
            .fetch_all(&mut *tx)
            .await
            .map_err(unavailable)?;
    for namespace in &version.namespaces {
        if owners
            .iter()
            .any(|(owner, held)| namespace_conflict(&version.plugin_id, owner, held, namespace))
        {
            return Err(PluginRegistryError::Conflict(
                "plugin capability namespace belongs to another plugin".into(),
            ));
        }
        sqlx::query(
            "INSERT INTO plugin_namespaces(namespace,plugin_id) VALUES($1,$2) \
             ON CONFLICT(namespace) DO NOTHING",
        )
        .bind(namespace)
        .bind(&version.plugin_id)
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
    }
    sqlx::query(
        "INSERT INTO plugin_versions(plugin_id,plugin_version,display_name,publisher_id,\
         manifest_json,manifest_digest,key_id,signature,kind,readme,changelog,package_sha256) \
         VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)",
    )
    .bind(&version.plugin_id)
    .bind(&version.plugin_version)
    .bind(&version.display_name)
    .bind(&version.publisher_id)
    .bind(&version.manifest_json)
    .bind(&version.manifest_digest)
    .bind(&version.key_id)
    .bind(&version.signature)
    .bind(version.kind)
    .bind(&version.readme)
    .bind(&version.changelog)
    .bind(package_sha256)
    .execute(&mut *tx)
    .await
    .map_err(unavailable)?;
    for asset in &version.assets {
        sqlx::query(
            "INSERT INTO plugin_version_assets(plugin_id,plugin_version,path,digest,\
             media_type,bytes) VALUES($1,$2,$3,$4,$5,$6)",
        )
        .bind(&version.plugin_id)
        .bind(&version.plugin_version)
        .bind(&asset.path)
        .bind(&asset.digest)
        .bind(asset.media_type)
        .bind(asset.bytes.as_slice())
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
    }
    registration_detail(tx, &version.manifest_digest, true).await
}
