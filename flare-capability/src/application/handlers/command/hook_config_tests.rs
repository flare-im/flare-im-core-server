//! 创建与改名时的名称规则（`validate_hook_name`）：在写库之前就拒绝。假事务的写入一律报存储
//! 不可用，所以无效参数只能来自名称校验。

use std::sync::Arc;

use flare_im_server_runtime::auth::management::DEPLOYMENT_SCOPE_APP;
use flare_im_server_runtime::auth::management::permission::{HOOKS_DEPLOYMENT_WRITE, HOOKS_WRITE};

use super::*;
use crate::application::commands::hook_config::HookStaffCommand;
use crate::domain::aggregate::{HookTransportRequest, MAX_HOOK_NAME_CHARS};
use crate::domain::write_repo::hook_config::{HookCommandBody, HookCommandKey};

/// 试调用的端口：这些用例走不到它。
pub(super) struct UnreachableProbe;

#[async_trait::async_trait]
impl HookProbe for UnreachableProbe {
    async fn probe(&self, _: &HookConfigItem, _: &str) -> HookConfigResult<HookProbeReport> {
        unreachable!("no test probes a target")
    }
}

fn storage_reached<T>() -> HookConfigResult<T> {
    Err(HookConfigError::Unavailable("storage reached".into()))
}

/// 库里只有应用 `app-a` 的 7 号 Hook；写入一律失败。
struct OneHookTransaction;

#[async_trait::async_trait]
impl HookConfigTransaction for OneHookTransaction {
    async fn load(
        &mut self,
        _: Option<&str>,
        _: &str,
    ) -> HookConfigResult<Option<StoredHookConfig>> {
        Ok(Some(StoredHookConfig {
            id: 7,
            app_id: Some("app-a".into()),
            hook_type: "pre_send".into(),
            item: item("dlp"),
        }))
    }
    async fn deployment_name_exists(&mut self, _: &str, _: &str) -> HookConfigResult<bool> {
        Ok(false)
    }
    async fn save(&mut self, _: &str, _: &HookConfigItem, _: &str) -> HookConfigResult<i64> {
        storage_reached()
    }
    async fn update(&mut self, _: i64, _: &HookConfigItem) -> HookConfigResult<bool> {
        storage_reached()
    }
    async fn delete(&mut self, _: i64) -> HookConfigResult<bool> {
        storage_reached()
    }
    async fn set_enabled(&mut self, _: i64, _: bool) -> HookConfigResult<bool> {
        storage_reached()
    }
}

struct OneHookStore;

#[async_trait::async_trait]
impl HookConfigWriteRepository for OneHookStore {
    async fn run_staff_command(
        &self,
        _: &HookCommandKey,
        _: [u8; 32],
        body: HookCommandBody,
    ) -> HookConfigResult<Vec<u8>> {
        body(&mut OneHookTransaction).await
    }
}

#[async_trait::async_trait]
impl HookConfigReadRepository for OneHookStore {
    async fn get_by_id(
        &self,
        _: i64,
    ) -> flare_im_server_runtime::error::Result<Option<StoredHookConfig>> {
        Ok(None)
    }
    async fn get_by_name(
        &self,
        _: Option<&str>,
        _: &str,
        _: &str,
    ) -> flare_im_server_runtime::error::Result<Option<StoredHookConfig>> {
        Ok(None)
    }
    async fn global_name_exists(
        &self,
        _: &str,
        _: &str,
    ) -> flare_im_server_runtime::error::Result<bool> {
        Ok(false)
    }
    async fn list(
        &self,
        _: Option<&str>,
        _: Option<&str>,
        _: bool,
    ) -> flare_im_server_runtime::error::Result<Vec<StoredHookConfig>> {
        Ok(Vec::new())
    }
    async fn deployment_profiles(
        &self,
    ) -> flare_im_server_runtime::error::Result<Vec<crate::domain::aggregate::HookDeploymentProfile>>
    {
        Ok(Vec::new())
    }
}

fn item(name: &str) -> HookConfigItem {
    HookConfigItem {
        name: name.into(),
        description: None,
        enabled: true,
        order: 900,
        timeout_ms: 1000,
        require_success: true,
        selector: HookSelectorConfig::default(),
        transport: HookTransportConfig::Webhook {
            endpoint: "http://127.0.0.1:9/hook".into(),
            secret: None,
            headers: Default::default(),
        },
        metadata: Default::default(),
    }
}

fn handler() -> HookConfigCommandHandler {
    let store = Arc::new(OneHookStore);
    HookConfigCommandHandler::new(store.clone(), store, Arc::new(UnreachableProbe))
}

async fn run(grant: HookScopeGrant, command: HookConfigCommand) -> HookConfigError {
    handler()
        .execute(
            HookStaffCommand {
                grant,
                actor_id: "employee-1".into(),
                request_key: "key-1".into(),
                fingerprint: [0; 32],
            },
            command,
            |_| Vec::new(),
        )
        .await
        .unwrap_err()
}

fn create(name: &str) -> HookConfigCommand {
    HookConfigCommand::Create(CreateHookConfig {
        name: name.into(),
        hook_type: "pre_send".into(),
        order: 900,
        required: true,
        transport: Some(HookTransportRequest {
            kind: "webhook".into(),
            endpoint: "http://127.0.0.1:9/hook".into(),
            timeout_ms: 1000,
            ..Default::default()
        }),
        selector: None,
    })
}

const BAD_NAMES: [&str; 5] = [
    "dlp\nINFO forged line",
    "dlp\r\nWARN x",
    "dlp\t",
    "dlp\u{1b}[31m",
    "dlp\u{85}",
];

#[tokio::test]
async fn create_rejects_control_characters_and_over_long_names_before_storage() {
    let platform = HookScopeGrant {
        app_id: DEPLOYMENT_SCOPE_APP.into(),
        platform: true,
        permission: Some(HOOKS_DEPLOYMENT_WRITE.into()),
    };
    let too_long = "n".repeat(MAX_HOOK_NAME_CHARS + 1);
    for name in BAD_NAMES.into_iter().chain([too_long.as_str()]) {
        let error = run(platform.clone(), create(name)).await;
        assert!(
            matches!(&error, HookConfigError::InvalidArgument(reason) if reason.starts_with("name must") && !reason.contains("dlp")),
            "{name:?}: {error:?}"
        );
    }
    // 合规名称（含中文与空格、恰好 128 个字符）过了校验，止于存储。
    for name in ["内容审核 v2", "n".repeat(MAX_HOOK_NAME_CHARS).as_str()] {
        let error = run(platform.clone(), create(name)).await;
        assert!(
            matches!(error, HookConfigError::Unavailable(_)),
            "{name:?}: {error:?}"
        );
    }
    // 应用 Hook 在名称校验之前就拒绝。
    let application = HookScopeGrant {
        app_id: "app-a".into(),
        platform: false,
        permission: Some(HOOKS_WRITE.into()),
    };
    let error = run(application, create("dlp\n")).await;
    assert!(
        matches!(error, HookConfigError::FailedPrecondition(_)),
        "{error:?}"
    );
}

#[tokio::test]
async fn renaming_follows_the_same_rule_and_keeping_the_name_does_not() {
    let grant = HookScopeGrant {
        app_id: "app-a".into(),
        platform: false,
        permission: Some(HOOKS_WRITE.into()),
    };
    let update = |name: Option<&str>| {
        HookConfigCommand::Update(UpdateHookConfig {
            hook_id: "7".into(),
            name: name.map(str::to_string),
            ..Default::default()
        })
    };
    for name in BAD_NAMES {
        let error = run(grant.clone(), update(Some(name))).await;
        assert!(
            matches!(error, HookConfigError::InvalidArgument(_)),
            "{name:?}: {error:?}"
        );
    }
    for name in [None, Some("dlp-v2")] {
        let error = run(grant.clone(), update(name)).await;
        assert!(
            matches!(error, HookConfigError::Unavailable(_)),
            "{name:?}: {error:?}"
        );
    }
    // 另一个应用的员工动不了这一行。
    let other = HookScopeGrant {
        app_id: "app-b".into(),
        ..grant
    };
    let error = run(other, update(None)).await;
    assert!(
        matches!(error, HookConfigError::PermissionDenied(_)),
        "{error:?}"
    );
}
