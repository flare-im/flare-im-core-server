//! The runtime keys of plugin deployments, as runners and developers registered them.
use sqlx::PgPool;

/// `[{"key_id","deployment_id","public_key_base64"}]` for the runtime verifier; a deployment's key
/// id is its deployment id. Ordered, so an unchanged set reads the same.
pub async fn as_json(pool: &PgPool) -> Result<String, sqlx::Error> {
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT deployment_id,runtime_public_key FROM plugin_deployments \
         WHERE runtime_public_key IS NOT NULL ORDER BY deployment_id",
    )
    .fetch_all(pool)
    .await?;
    let keys: Vec<_> = rows
        .into_iter()
        .map(|(deployment_id, key)| {
            serde_json::json!({
                "key_id": deployment_id,
                "deployment_id": deployment_id,
                "public_key_base64": key,
            })
        })
        .collect();
    Ok(serde_json::Value::Array(keys).to_string())
}
