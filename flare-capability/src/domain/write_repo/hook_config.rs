//! Hook 配置的写端口：员工命令在一个事务里完成，幂等回执、配置版本与审计同事务提交。
use futures_util::future::BoxFuture;

use crate::domain::aggregate::{HookConfigItem, HookConfigResult, StoredHookConfig};

/// 员工命令的幂等键：同一应用、员工、操作、请求键只生效一次。
#[derive(Debug, Clone)]
pub struct HookCommandKey {
    pub app_id: String,
    pub actor_id: String,
    pub operation: &'static str,
    pub request_key: String,
}

/// 一个员工命令的事务。写入都在同一事务里递增范围版本并记审计。
#[async_trait::async_trait]
pub trait HookConfigTransaction: Send {
    /// 按数字 id 或 `hook_type:name`（`scope` 为 `None` 时找平台行）锁定一行。
    async fn load(
        &mut self,
        scope: Option<&str>,
        hook_id: &str,
    ) -> HookConfigResult<Option<StoredHookConfig>>;
    async fn deployment_name_exists(
        &mut self,
        hook_type: &str,
        name: &str,
    ) -> HookConfigResult<bool>;
    /// 新建平台行，返回行号。
    async fn save(
        &mut self,
        hook_type: &str,
        item: &HookConfigItem,
        creator: &str,
    ) -> HookConfigResult<i64>;
    async fn update(&mut self, id: i64, item: &HookConfigItem) -> HookConfigResult<bool>;
    async fn delete(&mut self, id: i64) -> HookConfigResult<bool>;
    async fn set_enabled(&mut self, id: i64, enabled: bool) -> HookConfigResult<bool>;
}

/// 在事务里执行的命令体，返回要存进幂等回执的结果。
pub type HookCommandBody = Box<
    dyn for<'tx> FnOnce(
            &'tx mut dyn HookConfigTransaction,
        ) -> BoxFuture<'tx, HookConfigResult<Vec<u8>>>
        + Send,
>;

#[async_trait::async_trait]
pub trait HookConfigWriteRepository: Send + Sync {
    /// 同键同指纹重放首次的回执；同键不同指纹为 [`crate::domain::aggregate::HookConfigError::IdempotencyConflict`]。
    async fn run_staff_command(
        &self,
        key: &HookCommandKey,
        fingerprint: [u8; 32],
        body: HookCommandBody,
    ) -> HookConfigResult<Vec<u8>>;
}
