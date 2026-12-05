//! The Hook owner's PostgreSQL unit of work. Effects and the receipt share one transaction.
use std::time::Duration;

use flare_im_server_runtime::{
    error::Result,
    storage::command_idempotency::{self, CommandError, CommandKey},
};
use sqlx::PgConnection;

use super::{HookConfigItem, HookConfigRow, PostgresHookConfigRepository};

pub struct HookWriteTransaction<'a>(&'a mut PgConnection);

impl PostgresHookConfigRepository {
    pub(crate) async fn run_staff_command<E>(
        &self,
        key: CommandKey<'_>,
        fingerprint: [u8; 32],
        apply: impl for<'tx> AsyncFnOnce(HookWriteTransaction<'tx>) -> std::result::Result<Vec<u8>, E>,
    ) -> std::result::Result<Vec<u8>, CommandError<E>> {
        command_idempotency::run(
            &self.pool,
            key,
            fingerprint,
            Duration::from_secs(7 * 24 * 60 * 60),
            async |connection| apply(HookWriteTransaction(connection)).await,
        )
        .await
        .map(|receipt| receipt.payload)
    }
}

impl HookWriteTransaction<'_> {
    pub async fn load(
        &mut self,
        scope: Option<&str>,
        id: &str,
    ) -> Result<Option<(HookConfigRow, HookConfigItem)>> {
        PostgresHookConfigRepository::lookup_for_update(self.0, scope, id).await
    }

    pub async fn deployment_name_exists(&mut self, kind: &str, name: &str) -> Result<bool> {
        PostgresHookConfigRepository::global_name_exists_on(&mut *self.0, kind, name).await
    }

    pub async fn save(&mut self, kind: &str, item: &HookConfigItem, creator: &str) -> Result<i64> {
        PostgresHookConfigRepository::save_in(self.0, None, kind, item, Some(creator)).await
    }

    pub async fn update(&mut self, id: i64, item: &HookConfigItem) -> Result<bool> {
        PostgresHookConfigRepository::update_in(self.0, id, item).await
    }

    pub async fn delete(&mut self, id: i64) -> Result<bool> {
        PostgresHookConfigRepository::delete_by_id_in(self.0, id).await
    }

    pub async fn set_enabled(&mut self, id: i64, enabled: bool) -> Result<bool> {
        PostgresHookConfigRepository::update_enabled_in(self.0, id, enabled).await
    }
}
