//! Hook 配置的员工命令：新建、补丁式更新、删除、启停在一个事务里完成（幂等回执、配置版本与审计
//! 同事务提交）；试调用一个目标。写入提交后 Ingest 约一秒内热加载，这里不执行 Hook。

use std::collections::HashMap;
use std::sync::Arc;

use flare_im_server_runtime::auth::management::DEPLOYMENT_SCOPE_APP;

use crate::application::commands::hook_config::{
    CreateHookConfig, HookCommandOutcome, HookConfigCommand, HookStaffCommand, ProbeHookTarget,
    UpdateHookConfig,
};
use crate::application::handlers::query::hook_config::find_hook;
use crate::domain::aggregate::hook_integration::validate_hook_item;
use crate::domain::aggregate::{
    APPLICATION_HOOKS_UNAVAILABLE, HookAccess, HookConfigError, HookConfigItem, HookConfigResult,
    HookScopeGrant, HookSelectorConfig, HookTransportConfig, StoredHookConfig,
    administrable_hook_type, validate_hook_name,
};
use crate::domain::ports::hook_probe::{HookProbe, HookProbeReport};
use crate::domain::read_repo::HookConfigReadRepository;
use crate::domain::write_repo::hook_config::{HookConfigTransaction, HookConfigWriteRepository};

/// 试调用样例消息里 Hook 的名字。
const TEST_HOOK_NAME: &str = "hook-test";

/// 把命令结果编码成幂等回执（入口给出，回执格式属于线协议）。
pub type HookReceiptEncoder = fn(&HookCommandOutcome) -> Vec<u8>;

pub struct HookConfigCommandHandler {
    writes: Arc<dyn HookConfigWriteRepository>,
    reads: Arc<dyn HookConfigReadRepository>,
    probe: Arc<dyn HookProbe>,
}

impl HookConfigCommandHandler {
    pub fn new(
        writes: Arc<dyn HookConfigWriteRepository>,
        reads: Arc<dyn HookConfigReadRepository>,
        probe: Arc<dyn HookProbe>,
    ) -> Self {
        Self {
            writes,
            reads,
            probe,
        }
    }

    /// 执行一个员工命令，返回回执：同键同请求重放首次的回执。
    pub async fn execute(
        &self,
        staff: HookStaffCommand,
        command: HookConfigCommand,
        encode: HookReceiptEncoder,
    ) -> HookConfigResult<Vec<u8>> {
        let key = staff.key(command.operation());
        let HookStaffCommand {
            grant, actor_id, ..
        } = staff;
        self.writes
            .run_staff_command(
                &key,
                staff.fingerprint,
                Box::new(move |tx| {
                    Box::pin(async move {
                        let outcome = apply(tx, &grant, &actor_id, command).await?;
                        Ok(encode(&outcome))
                    })
                }),
            )
            .await
    }

    /// 用样例载荷调用目标一次，不进发送路径。有 `hook_id` 时用已存的目标，请求里的 `transport`
    /// 按更新的规则改它：目标变了就不沿用只写不读的取值。
    pub async fn probe(&self, target: ProbeHookTarget) -> HookConfigResult<HookProbeReport> {
        let stored = if target.hook_id.is_empty() {
            None
        } else {
            // 平台的写码只能测平台 Hook。
            let stored = find_hook(&*self.reads, &target.grant, &target.hook_id).await?;
            target.grant.require(
                stored.app_id.as_deref().unwrap_or_default(),
                HookAccess::Write,
            )?;
            if target.hook_id.parse::<i64>().is_err() {
                return Err(HookConfigError::invalid("hook_id must be numeric"));
            }
            Some(stored)
        };
        let hook_type = stored
            .as_ref()
            .map(|stored| stored.hook_type.as_str())
            .unwrap_or(target.hook_type.as_str());
        administrable_hook_type(hook_type).map_err(HookConfigError::invalid)?;
        let (transport, timeout_ms) = match (&target.transport, &stored) {
            (Some(transport), Some(stored)) => (
                stored
                    .item
                    .transport
                    .apply_patch(transport)
                    .map_err(HookConfigError::invalid)?,
                transport.timeout_ms as u64,
            ),
            (None, Some(stored)) => (stored.item.transport.clone(), stored.item.timeout_ms),
            (Some(transport), None) => (
                HookTransportConfig::from_request(transport)
                    .map_err(|e| HookConfigError::invalid(format!("Invalid target: {e}")))?,
                transport.timeout_ms as u64,
            ),
            (None, None) => return Err(HookConfigError::invalid("transport is required")),
        };
        let item = HookConfigItem {
            name: TEST_HOOK_NAME.to_string(),
            description: None,
            enabled: true,
            order: 0,
            timeout_ms,
            require_success: true,
            selector: HookSelectorConfig::default(),
            transport,
            metadata: HashMap::new(),
        };
        validate_hook_item(&item)
            .map_err(|e| HookConfigError::invalid(format!("Invalid target: {e}")))?;
        self.probe.probe(&item, &target.request_id).await
    }
}

async fn apply(
    tx: &mut dyn HookConfigTransaction,
    grant: &HookScopeGrant,
    actor_id: &str,
    command: HookConfigCommand,
) -> HookConfigResult<HookCommandOutcome> {
    match command {
        HookConfigCommand::Create(create) => create_hook(tx, grant, actor_id, create).await,
        HookConfigCommand::Update(update) => update_hook(tx, grant, update).await,
        HookConfigCommand::Delete(delete) => {
            let stored = load(tx, grant, &delete.hook_id).await?;
            let deleted = tx.delete(stored.id).await?;
            Ok(HookCommandOutcome::Deleted {
                hook_id: delete.hook_id,
                deleted,
            })
        }
        HookConfigCommand::SetStatus(status) => {
            let stored = load(tx, grant, &status.hook_id).await?;
            let updated = tx.set_enabled(stored.id, status.enabled).await?;
            Ok(HookCommandOutcome::StatusSet {
                hook_id: status.hook_id,
                enabled: status.enabled,
                updated,
            })
        }
    }
}

async fn create_hook(
    tx: &mut dyn HookConfigTransaction,
    grant: &HookScopeGrant,
    actor_id: &str,
    create: CreateHookConfig,
) -> HookConfigResult<HookCommandOutcome> {
    // 应用 Hook 只能指向公网 HTTPS，要出站校验、出网开关和数量上限。这些没有之前建不出来。
    if grant.app_id != DEPLOYMENT_SCOPE_APP {
        return Err(HookConfigError::FailedPrecondition(
            APPLICATION_HOOKS_UNAVAILABLE.into(),
        ));
    }
    // 名称每次执行都进日志：控制字符与超长名称在登记时就拒绝，错误里不带取值。
    validate_hook_name(&create.name).map_err(HookConfigError::invalid)?;
    administrable_hook_type(&create.hook_type).map_err(HookConfigError::invalid)?;
    let transport = create
        .transport
        .ok_or_else(|| HookConfigError::invalid("transport is required"))?;
    let item = HookConfigItem {
        name: create.name,
        description: None,
        enabled: true,
        order: create.order,
        timeout_ms: transport.timeout_ms as u64,
        require_success: create.required,
        selector: create.selector.unwrap_or_default(),
        transport: HookTransportConfig::from_request(&transport)
            .map_err(|_| HookConfigError::invalid("invalid hook config"))?,
        metadata: HashMap::new(),
    };
    check_config(&item)?;
    reject_reserved_name(tx, &create.hook_type, &item.name).await?;
    let id = tx.save(&create.hook_type, &item, actor_id).await?;
    Ok(HookCommandOutcome::Saved {
        id,
        app_id: String::new(),
        hook_type: create.hook_type,
        item: Box::new(item),
    })
}

async fn update_hook(
    tx: &mut dyn HookConfigTransaction,
    grant: &HookScopeGrant,
    update: UpdateHookConfig,
) -> HookConfigResult<HookCommandOutcome> {
    let stored = load(tx, grant, &update.hook_id).await?;
    let mut item = stored.item.clone();
    if let Some(name) = update.name {
        validate_hook_name(&name).map_err(HookConfigError::invalid)?;
        item.name = name;
    }
    if let Some(order) = update.order {
        item.order = order;
    }
    if let Some(required) = update.required {
        item.require_success = required;
    }
    if let Some(transport) = update.transport {
        item.transport = item
            .transport
            .apply_patch(&transport)
            .map_err(HookConfigError::invalid)?;
        item.timeout_ms = u64::try_from(transport.timeout_ms)
            .map_err(|_| HookConfigError::invalid("invalid hook timeout"))?;
    }
    if let Some(selector) = update.selector {
        item.selector = selector;
    }
    check_config(&item)?;
    // 平台行自己占着原名：只有改名才查。
    if stored.app_id.is_some() || item.name != stored.item.name {
        reject_reserved_name(tx, &stored.hook_type, &item.name).await?;
    }
    tx.update(stored.id, &item).await?;
    Ok(HookCommandOutcome::Saved {
        id: stored.id,
        app_id: stored.app_id.unwrap_or_default(),
        hook_type: stored.hook_type,
        item: Box::new(item),
    })
}

/// 锁定调用方范围里的这条 Hook，并核对写权限。
async fn load(
    tx: &mut dyn HookConfigTransaction,
    grant: &HookScopeGrant,
    hook_id: &str,
) -> HookConfigResult<StoredHookConfig> {
    if hook_id.parse::<i64>().is_err()
        && !hook_id
            .split_once(':')
            .is_some_and(|(kind, name)| !kind.is_empty() && !name.is_empty())
    {
        return Err(HookConfigError::invalid("invalid hook id"));
    }
    let stored = tx
        .load(grant.scope(), hook_id)
        .await?
        .ok_or_else(|| HookConfigError::NotFound("hook config not found".into()))?;
    grant.require(
        stored.app_id.as_deref().unwrap_or_default(),
        HookAccess::Write,
    )?;
    Ok(stored)
}

/// 存进去却加载不了的行会让 Ingest 里这个范围的配置停在上一份。
fn check_config(item: &HookConfigItem) -> HookConfigResult<()> {
    validate_hook_item(item).map_err(|_| HookConfigError::invalid("invalid hook config"))
}

/// 不能和平台或部署 Hook 同类型同名：执行记录与统计按名字归属，同名会串。
async fn reject_reserved_name(
    tx: &mut dyn HookConfigTransaction,
    hook_type: &str,
    name: &str,
) -> HookConfigResult<()> {
    if tx.deployment_name_exists(hook_type, name).await? {
        return Err(HookConfigError::AlreadyExists(
            "hook name is reserved by a deployment hook".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
#[path = "hook_config_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "hook_config_pg_tests.rs"]
mod pg_tests;
