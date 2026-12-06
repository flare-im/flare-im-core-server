use super::*;

impl PostgresPluginRegistry {
    pub(super) async fn set_version_state_in(
        &self,
        tx: &mut PgConnection,
        plugin_id: &str,
        plugin_version: &str,
        change: &VersionStateChange,
    ) -> RegistryResult<PluginVersion> {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {VERSION_COLUMNS} FROM plugin_versions \
             WHERE plugin_id=$1 AND plugin_version=$2 AND NOT development FOR UPDATE"
        )))
        .bind(plugin_id)
        .bind(plugin_version)
        .fetch_optional(&mut *tx)
        .await
        .map_err(unavailable)?
        .ok_or(PluginRegistryError::NotFound)?;
        let current = version_row(&row).map_err(unavailable)?;
        let (published, revoked, suspended) = change.applied_to(&current)?;
        if (published, revoked, suspended)
            == (current.published, current.revoked, current.suspended)
        {
            return Ok(current);
        }
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE plugin_versions SET published=$3,revoked=$4,suspended=$5,\
             updated_at=GREATEST(updated_at+1,{NOW_MS}) \
             WHERE plugin_id=$1 AND plugin_version=$2 RETURNING {VERSION_COLUMNS}"
        )))
        .bind(plugin_id)
        .bind(plugin_version)
        .bind(published)
        .bind(revoked)
        .bind(suspended)
        .fetch_one(&mut *tx)
        .await
        .map_err(unavailable)?;
        // Revocation and suspension reach the next read of every application.
        raise_revision(&mut *tx, GLOBAL_SCOPE).await?;
        version_row(&row).map_err(unavailable)
    }

    pub(super) async fn register_deployment_in(
        &self,
        tx: &mut PgConnection,
        registration: &DeploymentRegistration,
    ) -> RegistryResult<PluginDeploymentRecord> {
        if !registration.valid_id() {
            return Err(PluginRegistryError::Invalid("invalid deployment id".into()));
        }
        let (raw, digest): (String, String) = sqlx::query_as(
            "SELECT manifest_json,manifest_digest FROM plugin_versions \
             WHERE plugin_id=$1 AND plugin_version=$2 AND NOT revoked AND NOT development",
        )
        .bind(&registration.plugin_id)
        .bind(&registration.plugin_version)
        .fetch_optional(&mut *tx)
        .await
        .map_err(unavailable)?
        .ok_or(PluginRegistryError::NotFound)?;
        let manifest = PluginManifest::from_json(raw.as_bytes())
            .map_err(|_| PluginRegistryError::Unavailable)?;
        let deployment = PluginDeployment {
            deployment_id: registration.deployment_id.clone(),
            plugin_id: registration.plugin_id.clone(),
            plugin_version: registration.plugin_version.clone(),
            manifest_digest: digest,
            artifact_digest: manifest
                .artifact
                .as_ref()
                .map(|artifact| artifact.digest.clone())
                .unwrap_or_default(),
            grpc_authority: registration.grpc_authority.clone(),
        };
        deployment
            .validate(&manifest, &deployment.manifest_digest)
            .map_err(|_| {
                PluginRegistryError::Invalid("deployment does not match signed artifact".into())
            })?;
        let inserted = sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO plugin_deployments(deployment_id,plugin_id,plugin_version,manifest_digest,\
             artifact_digest,grpc_authority) VALUES($1,$2,$3,$4,$5,$6) \
             ON CONFLICT(deployment_id) DO NOTHING RETURNING {DEPLOYMENT_COLUMNS}"
        )))
        .bind(&deployment.deployment_id)
        .bind(&deployment.plugin_id)
        .bind(&deployment.plugin_version)
        .bind(&deployment.manifest_digest)
        .bind(&deployment.artifact_digest)
        .bind(&deployment.grpc_authority)
        .fetch_optional(&mut *tx)
        .await
        .map_err(unavailable)?;
        if let Some(row) = inserted {
            return deployment_row(&row).map_err(unavailable);
        }
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {DEPLOYMENT_COLUMNS} FROM plugin_deployments WHERE deployment_id=$1"
        )))
        .bind(&deployment.deployment_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(unavailable)?;
        let existing = deployment_row(&row).map_err(unavailable)?;
        if existing.plugin_id != deployment.plugin_id
            || existing.plugin_version != deployment.plugin_version
            || existing.manifest_digest != deployment.manifest_digest
            || existing.artifact_digest != deployment.artifact_digest
            || existing.grpc_authority != deployment.grpc_authority
        {
            return Err(PluginRegistryError::Conflict(
                "plugin deployment is immutable".into(),
            ));
        }
        Ok(existing)
    }

    pub(super) async fn put_config_in(
        &self,
        tx: &mut PgConnection,
        desired: &DesiredAppState,
        runtime: Option<RuntimePatch>,
    ) -> RegistryResult<AppPluginState> {
        // Prepared envelopes can exceed the plaintext size bound. Authenticate and
        // open them before validating the configuration and restoring unchanged values.
        let mut opened = desired.applied_to(None)?;
        self.cipher.open_state(&mut opened)?;
        let mut desired = desired.clone();
        desired.configuration = opened.configuration;
        desired.validate()?;
        let development: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM plugin_versions WHERE manifest_digest=$1 AND development)",
        )
        .bind(&desired.manifest_digest)
        .fetch_one(&mut *tx)
        .await
        .map_err(unavailable)?;
        if development {
            return Err(PluginRegistryError::Denied(
                "a development version binds through plugin_dev.register".into(),
            ));
        }
        let current = self
            .locked_state(&mut *tx, &desired.app_id, &desired.binding_id)
            .await?;
        let desired = self
            .with_stored_secrets(&mut *tx, &desired, &current)
            .await?;
        let configuration = configuration_write(&current, &desired.configuration);
        let mut state = desired.applied_to(current)?;
        if let Some(patch) = runtime {
            patch.apply(&mut state);
        }
        let written = self.write_state(&mut *tx, &state, configuration).await?;
        Ok(written)
    }

    pub(super) async fn register_development_in(
        &self,
        tx: &mut PgConnection,
        release: &DevRelease,
    ) -> RegistryResult<DevRegistered> {
        let version = &release.version;
        let deployment = &release.deployment;
        registry_lock(&mut *tx).await?;
        let flagged: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM plugin_dev_apps WHERE app_id=$1)")
                .bind(&release.app_id)
                .fetch_one(&mut *tx)
                .await
                .map_err(unavailable)?;
        if !flagged {
            return Err(PluginRegistryError::Denied(
                "this application is not flagged for development".into(),
            ));
        }
        check_development_release(&mut *tx, release).await?;
        let current = self
            .locked_state(&mut *tx, &release.app_id, &release.binding_id)
            .await?;
        let authority: Option<String> = sqlx::query_scalar(
            "SELECT grpc_authority FROM plugin_deployments WHERE deployment_id=$1",
        )
        .bind(&deployment.deployment_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(unavailable)?;
        let registered = |revision, changed| DevRegistered {
            binding_id: release.binding_id.clone(),
            deployment_id: deployment.deployment_id.clone(),
            plugin_id: version.plugin_id.clone(),
            plugin_version: version.plugin_version.clone(),
            manifest_digest: version.manifest_digest.clone(),
            revision,
            changed,
        };
        if let Some(state) = &current
            && state.manifest_digest == version.manifest_digest
            && state.deployment_id.as_deref() == Some(deployment.deployment_id.as_str())
            && state.configuration == release.configuration
            && authority.as_deref() == Some(deployment.grpc_authority.as_str())
        {
            return Ok(registered(state.revision, false));
        }
        // The rows are immutable to everything else and reference each other: an edit replaces
        // them, children first.
        sqlx::query("DELETE FROM plugin_app_states WHERE app_id=$1 AND binding_id=$2")
            .bind(&release.app_id)
            .bind(&release.binding_id)
            .execute(&mut *tx)
            .await
            .map_err(unavailable)?;
        prune_development(&mut *tx, &version.plugin_id).await?;
        sqlx::query(
            "INSERT INTO plugin_versions(plugin_id,plugin_version,display_name,publisher_id,\
             manifest_json,manifest_digest,key_id,signature,kind,development) \
             VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,true) \
             ON CONFLICT(plugin_id,plugin_version) DO NOTHING",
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
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        sqlx::query(
            "INSERT INTO plugin_deployments(deployment_id,plugin_id,plugin_version,manifest_digest,\
             artifact_digest,grpc_authority) VALUES($1,$2,$3,$4,$5,$6)",
        )
        .bind(&deployment.deployment_id)
        .bind(&deployment.plugin_id)
        .bind(&deployment.plugin_version)
        .bind(&deployment.manifest_digest)
        .bind(&deployment.artifact_digest)
        .bind(&deployment.grpc_authority)
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        let revision = current.map_or(1, |state| state.revision + 1);
        let mut state = DesiredAppState {
            app_id: release.app_id.clone(),
            binding_id: release.binding_id.clone(),
            plugin_id: version.plugin_id.clone(),
            plugin_version: version.plugin_version.clone(),
            manifest_digest: version.manifest_digest.clone(),
            revision,
            enabled: true,
            configured: true,
            configuration: release.configuration.clone(),
            secrets_from: None,
        }
        .applied_to(None)?;
        state.deployment_id = Some(deployment.deployment_id.clone());
        let manifest = PluginManifest::from_json(version.manifest_json.as_bytes())
            .map_err(|_| PluginRegistryError::Invalid("invalid manifest".into()))?;
        crate::domain::aggregate::plugin::development::ready_to_converge(&mut state, &manifest);
        self.write_state(&mut *tx, &state, ConfigurationWrite::Replace)
            .await?;
        Ok(registered(revision, true))
    }

    pub(super) async fn set_development_app_in(
        &self,
        tx: &mut PgConnection,
        app_id: &str,
        development: bool,
    ) -> RegistryResult<()> {
        registry_lock(&mut *tx).await?;
        if development {
            sqlx::query("INSERT INTO plugin_dev_apps(app_id) VALUES($1) ON CONFLICT DO NOTHING")
                .bind(app_id)
                .execute(&mut *tx)
                .await
                .map_err(|error| match &error {
                    sqlx::Error::Database(db) if db.is_check_violation() => {
                        PluginRegistryError::Invalid("invalid application id".into())
                    }
                    _ => unavailable(error),
                })?;
        } else {
            let plugins: Vec<String> = sqlx::query_scalar(
                "DELETE FROM plugin_app_states a USING plugin_versions v \
                 WHERE a.app_id=$1 AND v.manifest_digest=a.manifest_digest AND v.development \
                 RETURNING a.plugin_id",
            )
            .bind(app_id)
            .fetch_all(&mut *tx)
            .await
            .map_err(unavailable)?;
            sqlx::query("DELETE FROM plugin_dev_apps WHERE app_id=$1")
                .bind(app_id)
                .execute(&mut *tx)
                .await
                .map_err(unavailable)?;
            for plugin_id in &plugins {
                prune_development(&mut *tx, plugin_id).await?;
            }
        }
        raise_revision(&mut *tx, app_id).await?;
        Ok(())
    }
}

impl PostgresPluginRegistry {
    pub(super) async fn execute_staff_write(
        &self,
        command: RegistryStaffWrite,
        staff: RegistryStaffEvidence,
    ) -> RegistryResult<RegistryStaffOutcome> {
        use flare_im_server_runtime::storage::command_idempotency::{
            self, CommandError, CommandKey,
        };
        use std::time::Duration;

        let (operation, target) = match &command {
            RegistryStaffWrite::VersionState { plugin_id, .. } => {
                ("plugins.version.set_state", plugin_id)
            }
            RegistryStaffWrite::RegisterDeployment(input) => {
                ("plugins.deployment.register", &input.deployment_id)
            }
            RegistryStaffWrite::PutConfig(input) => ("plugins.config.put", &input.binding_id),
            RegistryStaffWrite::RegisterDevelopment(input) => {
                ("plugins.dev.register", &input.deployment.deployment_id)
            }
            RegistryStaffWrite::FlagDevelopment { app_id, .. } => ("plugins.dev.flag_app", app_id),
        };
        let result = command_idempotency::run(
            &self.pool,
            CommandKey {
                app_id: &staff.scope,
                actor_kind: "staff",
                actor_id: &staff.actor,
                operation,
                request_key: &staff.key,
            },
            staff.fingerprint,
            Duration::from_secs(7 * 24 * 60 * 60),
            async |tx| {
                let outcome = match &command {
                    RegistryStaffWrite::VersionState {
                        plugin_id,
                        version,
                        change,
                    } => RegistryStaffOutcome::Version(
                        self.set_version_state_in(tx, plugin_id, version, change)
                            .await?,
                    ),
                    RegistryStaffWrite::RegisterDeployment(input) => {
                        RegistryStaffOutcome::Deployment(
                            self.register_deployment_in(tx, input).await?,
                        )
                    }
                    RegistryStaffWrite::PutConfig(input) => {
                        let state = self.put_config_in(tx, input, None).await?;
                        let manifest = manifest_in(tx, &state.manifest_digest).await?;
                        RegistryStaffOutcome::State(Box::new(state.present(&manifest)))
                    }
                    RegistryStaffWrite::RegisterDevelopment(input) => {
                        RegistryStaffOutcome::Development(
                            self.register_development_in(tx, input).await?,
                        )
                    }
                    RegistryStaffWrite::FlagDevelopment { app_id, enabled } => {
                        self.set_development_app_in(tx, app_id, *enabled).await?;
                        RegistryStaffOutcome::Completed
                    }
                };
                sqlx::query(
                    "INSERT INTO capability_audit_log(action,app_id,actor_id,capability_id,detail)
                     VALUES ('plugin_registry',$1,$2,$3,$4)",
                )
                .bind(&staff.scope)
                .bind(&staff.actor)
                .bind(operation)
                .bind(serde_json::json!({
                    "requestId": staff.request_id, "reason": staff.reason, "target": target,
                }))
                .execute(&mut *tx)
                .await
                .map_err(unavailable)?;
                flare_im_core_service_kit::audit_effects::durable::record(
                    tx,
                    &staff.scope,
                    "plugin_registry",
                    target,
                    operation,
                )
                .await
                .map_err(unavailable)?;
                serde_json::to_vec(&outcome).map_err(|_| PluginRegistryError::Unavailable)
            },
        )
        .await
        .map_err(|error| match error {
            CommandError::Conflict => PluginRegistryError::IdempotencyConflict,
            CommandError::InvalidKey => PluginRegistryError::Invalid("invalid command key".into()),
            CommandError::Command(error) => error,
            _ => PluginRegistryError::Unavailable,
        })?;
        serde_json::from_slice(&result.payload).map_err(|_| PluginRegistryError::Unavailable)
    }
}
