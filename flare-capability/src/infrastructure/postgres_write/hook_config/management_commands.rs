//! The Hook owner's PostgreSQL unit of work. Effects and the receipt share one transaction.
use std::time::Duration;

use flare_im_server_runtime::storage::command_idempotency::{self, CommandError, CommandKey};
use sqlx::PgConnection;

use super::{HookConfigItem, PostgresHookConfigRepository, StoredHookConfig};
use crate::domain::aggregate::{HookConfigError, HookConfigResult};
use crate::domain::write_repo::hook_config::{
    HookCommandBody, HookCommandKey, HookConfigTransaction, HookConfigWriteRepository,
};

const RECEIPT_RETENTION: Duration = Duration::from_secs(7 * 24 * 60 * 60);

struct PgHookConfigTransaction<'a>(&'a mut PgConnection);

fn store_error(_: flare_im_server_runtime::error::FlareError) -> HookConfigError {
    HookConfigError::Unavailable("hook configuration store unavailable".into())
}

#[async_trait::async_trait]
impl HookConfigWriteRepository for PostgresHookConfigRepository {
    async fn run_staff_command(
        &self,
        key: &HookCommandKey,
        fingerprint: [u8; 32],
        body: HookCommandBody,
    ) -> HookConfigResult<Vec<u8>> {
        command_idempotency::run(
            &self.pool,
            CommandKey {
                app_id: &key.app_id,
                actor_kind: "staff",
                actor_id: &key.actor_id,
                operation: key.operation,
                request_key: &key.request_key,
            },
            fingerprint,
            RECEIPT_RETENTION,
            async |connection| body(&mut PgHookConfigTransaction(connection)).await,
        )
        .await
        .map(|receipt| receipt.payload)
        .map_err(|error| match error {
            CommandError::Conflict => HookConfigError::IdempotencyConflict,
            CommandError::InvalidKey => HookConfigError::invalid("invalid idempotency key"),
            CommandError::Command(error) => error,
            _ => HookConfigError::Unavailable("hook command store unavailable".into()),
        })
    }
}

#[async_trait::async_trait]
impl HookConfigTransaction for PgHookConfigTransaction<'_> {
    async fn load(
        &mut self,
        scope: Option<&str>,
        hook_id: &str,
    ) -> HookConfigResult<Option<StoredHookConfig>> {
        PostgresHookConfigRepository::lookup_for_update(self.0, scope, hook_id)
            .await
            .map_err(store_error)
    }

    async fn deployment_name_exists(
        &mut self,
        hook_type: &str,
        name: &str,
    ) -> HookConfigResult<bool> {
        PostgresHookConfigRepository::global_name_exists_on(&mut *self.0, hook_type, name)
            .await
            .map_err(store_error)
    }

    async fn save(
        &mut self,
        hook_type: &str,
        item: &HookConfigItem,
        creator: &str,
    ) -> HookConfigResult<i64> {
        PostgresHookConfigRepository::save_in(self.0, None, hook_type, item, Some(creator))
            .await
            .map_err(store_error)
    }

    async fn update(&mut self, id: i64, item: &HookConfigItem) -> HookConfigResult<bool> {
        PostgresHookConfigRepository::update_in(self.0, id, item)
            .await
            .map_err(store_error)
    }

    async fn delete(&mut self, id: i64) -> HookConfigResult<bool> {
        PostgresHookConfigRepository::delete_by_id_in(self.0, id)
            .await
            .map_err(store_error)
    }

    async fn set_enabled(&mut self, id: i64, enabled: bool) -> HookConfigResult<bool> {
        PostgresHookConfigRepository::update_enabled_in(self.0, id, enabled)
            .await
            .map_err(store_error)
    }
}
