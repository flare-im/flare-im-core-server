//! What runners and the platform do to a released deployment after placing it: claim, report,
//! stop. Identity columns never change here.
use super::*;

/// The package digest of the deployment's version, beside its columns.
const PACKAGE_OF: &str = "(SELECT v.package_sha256 FROM plugin_versions v \
     WHERE v.plugin_id=plugin_deployments.plugin_id \
     AND v.plugin_version=plugin_deployments.plugin_version) AS package_sha256";

pub(super) async fn stop(
    tx: &mut PgConnection,
    deployment_id: &str,
) -> RegistryResult<PluginDeploymentRecord> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {DEPLOYMENT_COLUMNS} FROM plugin_deployments \
         WHERE deployment_id=$1 AND pool IS NOT NULL FOR UPDATE"
    )))
    .bind(deployment_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(unavailable)?
    .ok_or(PluginRegistryError::NotFound)?;
    let current = deployment_row(&row).map_err(unavailable)?;
    if current.desired == DeploymentDesired::Stopped {
        return Ok(current);
    }
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE plugin_deployments SET desired='stopped' WHERE deployment_id=$1 \
         RETURNING {DEPLOYMENT_COLUMNS}"
    )))
    .bind(deployment_id)
    .fetch_one(&mut *tx)
    .await
    .map_err(unavailable)?;
    // Routing reads leave it out from the next resolution.
    raise_revision(&mut *tx, GLOBAL_SCOPE).await?;
    deployment_row(&row).map_err(unavailable)
}

pub(super) async fn assigned(
    tx: &mut PgConnection,
    runner: &RunnerIdentity,
    after: Option<&str>,
    limit: i64,
) -> RegistryResult<Vec<(PluginDeploymentRecord, String)>> {
    if after.is_none() {
        sqlx::query(
            "UPDATE plugin_deployments SET runner=$1 \
             WHERE pool=$2 AND runner IS NULL AND desired='running'",
        )
        .bind(&runner.subject)
        .bind(&runner.pool)
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
    }
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {DEPLOYMENT_COLUMNS},{PACKAGE_OF} FROM plugin_deployments \
         WHERE runner=$1 AND NOT (desired='stopped' AND phase='stopped') \
         AND ($2::text IS NULL OR deployment_id>$2) ORDER BY deployment_id LIMIT $3"
    )))
    .bind(&runner.subject)
    .bind(after)
    .bind(limit.clamp(1, 100))
    .fetch_all(&mut *tx)
    .await
    .map_err(unavailable)?;
    rows.iter()
        .map(|row| {
            let package: Option<String> = row.try_get("package_sha256").map_err(unavailable)?;
            Ok((
                deployment_row(row).map_err(unavailable)?,
                // Placement refused versions without a package; the column never goes back.
                package.ok_or(PluginRegistryError::Unavailable)?,
            ))
        })
        .collect()
}

/// The deployment, locked, if this runner holds it.
pub(super) async fn held(
    tx: &mut PgConnection,
    runner: &RunnerIdentity,
    deployment_id: &str,
) -> RegistryResult<PluginDeploymentRecord> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {DEPLOYMENT_COLUMNS} FROM plugin_deployments WHERE deployment_id=$1 FOR UPDATE"
    )))
    .bind(deployment_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(unavailable)?
    .ok_or(PluginRegistryError::NotFound)?;
    let current = deployment_row(&row).map_err(unavailable)?;
    if current.runner.as_deref() != Some(runner.subject.as_str()) {
        return Err(PluginRegistryError::Denied(
            "this runner does not hold the deployment".into(),
        ));
    }
    Ok(current)
}

/// Stores the report as the deployment's facts. A stopped deployment drops its runtime key, so a
/// copy of it signs nothing more; a report without a key keeps the one on record.
pub(super) async fn record(
    tx: &mut PgConnection,
    current: &PluginDeploymentRecord,
    report: &DeploymentReport,
) -> RegistryResult<PluginDeploymentRecord> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE plugin_deployments SET phase=$2,failure=$3,grpc_authority=$4,\
         runtime_public_key=CASE WHEN $2='stopped' THEN NULL \
         ELSE COALESCE($5,runtime_public_key) END,reported_at={NOW_MS} \
         WHERE deployment_id=$1 RETURNING {DEPLOYMENT_COLUMNS}"
    )))
    .bind(&current.deployment_id)
    .bind(report.phase.as_str())
    .bind(&report.failure)
    .bind(&report.grpc_authority)
    .bind(&report.runtime_public_key)
    .fetch_one(&mut *tx)
    .await
    .map_err(unavailable)?;
    let updated = deployment_row(&row).map_err(unavailable)?;
    if updated.grpc_authority != current.grpc_authority
        || updated.runtime_public_key != current.runtime_public_key
    {
        raise_revision(&mut *tx, GLOBAL_SCOPE).await?;
    }
    Ok(updated)
}
