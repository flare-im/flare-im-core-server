//! 内存能力策略：应用开关（无 DB 时的默认实现）。

use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use dashmap::DashMap;
use flare_im_core_contracts::app::normalize_app_id;

use crate::domain::aggregate::capability::{CapabilityError, Result, AppCapabilitySwitch};
use crate::domain::ports::capability::CapabilityPolicyBackend;

/// 与旧 `InMemoryCapabilityPolicyChecker` 等价的最小子集
pub struct InMemoryCapabilityGrants {
    global_enabled: AtomicBool,
    app_capability_switches: DashMap<(String, String), bool>,
}

impl Default for InMemoryCapabilityGrants {
    fn default() -> Self {
        Self::new()
    }
}

impl InMemoryCapabilityGrants {
    pub fn new() -> Self {
        Self {
            global_enabled: AtomicBool::new(true),
            app_capability_switches: DashMap::new(),
        }
    }

    pub fn set_global_enabled(&self, enabled: bool) {
        self.global_enabled.store(enabled, Ordering::Relaxed);
    }

    pub fn set_app_capability(&self, app_id: &str, capability_id: &str, enabled: bool) {
        let app_id = normalize_app_id(app_id);
        self.app_capability_switches
            .insert((app_id, capability_id.to_string()), enabled);
    }

    /// 应用级校验：只看「装没装」。
    ///
    /// **开关缺失即拒**：「没装 = 不能用」，否则「安装」这个动作就没有意义。
    pub fn check_app_enabled(&self, app_id: &str, capability_id: &str) -> Result<()> {
        let app_id = normalize_app_id(app_id);
        if !self.global_enabled.load(Ordering::Relaxed) {
            return Err(CapabilityError::PolicyDenied(
                "global capability switch is disabled".into(),
            ));
        }
        match self
            .app_capability_switches
            .get(&(app_id.clone(), capability_id.to_string()))
            .map(|v| *v)
        {
            Some(true) => Ok(()),
            Some(false) => Err(CapabilityError::PolicyDenied(format!(
                "capability {capability_id} is disabled for app {app_id}"
            ))),
            None => Err(CapabilityError::PolicyDenied(format!(
                "capability {capability_id} is not installed for app {app_id}"
            ))),
        }
    }

    /// 紧急停用：全局开关关闭，或该能力的应用开关存在且为关闭，或覆盖它的 `<前缀>.*` 应用开关
    /// （如 `example.poll.*` 停用整个插件）存在且为关闭。缺开关不算停用（插件操作按
    /// 安装投影授权，见 `CapabilityPolicyBackend::ensure_not_suspended`）。
    pub fn check_not_suspended(&self, app_id: &str, capability_id: &str) -> Result<()> {
        let app_id = normalize_app_id(app_id);
        if !self.global_enabled.load(Ordering::Relaxed) {
            return Err(CapabilityError::PolicyDenied(
                "global capability switch is disabled".into(),
            ));
        }
        let stopped = self.app_capability_switches.iter().any(|entry| {
            let ((app, key), enabled) = entry.pair();
            !*enabled
                && *app == app_id
                && (key == capability_id
                    || key
                        .strip_suffix('*')
                        .filter(|prefix| prefix.len() > 1 && prefix.ends_with('.'))
                        .is_some_and(|prefix| capability_id.starts_with(prefix)))
        });
        if stopped {
            return Err(CapabilityError::PolicyDenied(format!(
                "capability {capability_id} disabled for app {app_id}"
            )));
        }
        Ok(())
    }
}

#[async_trait]
impl CapabilityPolicyBackend for InMemoryCapabilityGrants {
    async fn ensure_not_suspended(&self, app_id: &str, capability_id: &str) -> Result<()> {
        self.check_not_suspended(app_id, capability_id)
    }

    async fn ensure_app_capability_enabled(
        &self,
        app_id: &str,
        capability_id: &str,
    ) -> Result<()> {
        self.check_app_enabled(app_id, capability_id)
    }

    async fn set_app_capability(
        &self,
        app_id: &str,
        capability_id: &str,
        enabled: bool,
    ) -> Result<()> {
        InMemoryCapabilityGrants::set_app_capability(self, app_id, capability_id, enabled);
        Ok(())
    }

    async fn list_app_switches(&self, app_id: &str) -> Result<Vec<AppCapabilitySwitch>> {
        let app_id = normalize_app_id(app_id);
        let mut switches: Vec<AppCapabilitySwitch> = self
            .app_capability_switches
            .iter()
            .filter(|entry| entry.key().0 == app_id)
            .map(|entry| AppCapabilitySwitch {
                app_id: app_id.clone(),
                capability_id: entry.key().1.clone(),
                enabled: *entry.value(),
                updated_at: None,
            })
            .collect();
        switches.sort_by(|a, b| a.capability_id.cmp(&b.capability_id));
        Ok(switches)
    }
}

#[cfg(test)]
mod app_switch_tests {
    use super::InMemoryCapabilityGrants;

    const CAP: &str = "plugin.example.feed";

    /// 应用模型：**开关缺失即拒**。
    ///
    /// 这是与旧语义最关键的差别。旧语义里「不设开关」意味着放行——那是为了
    /// 不打断既有部署；而应用模型的整个意义就是「安装」这个动作要有效力，
    /// 不设即未安装。
    #[test]
    fn app_scope_denies_when_never_installed() {
        let g = InMemoryCapabilityGrants::new();
        assert!(g.check_app_enabled("0", CAP).is_err(), "没装就该拒");
    }

    #[test]
    fn app_scope_allows_after_install() {
        let g = InMemoryCapabilityGrants::new();
        g.set_app_capability("0", CAP, true);
        assert!(g.check_app_enabled("0", CAP).is_ok(), "装了就该放行");
    }

    /// 停用与从未安装都拒，但**理由不同** —— 运维排查时这两者的动作完全不一样：
    /// 前者去问谁停用了，后者去装。
    #[test]
    fn disabled_and_never_installed_report_different_reasons() {
        let g = InMemoryCapabilityGrants::new();
        let never = g.check_app_enabled("0", CAP).unwrap_err().to_string();
        g.set_app_capability("0", CAP, false);
        let disabled = g.check_app_enabled("0", CAP).unwrap_err().to_string();

        assert!(never.contains("not installed"), "实际: {never}");
        assert!(disabled.contains("disabled"), "实际: {disabled}");
        assert_ne!(never, disabled, "两种拒绝必须能区分");
    }

    /// 全局开关高于一切：关掉后连装过的应用也拒。
    #[test]
    fn global_switch_overrides_app_install() {
        let g = InMemoryCapabilityGrants::new();
        g.set_app_capability("0", CAP, true);
        g.set_global_enabled(false);
        assert!(g.check_app_enabled("0", CAP).is_err());
    }

    /// One `<pluginId>.*` switch that is off stops every operation of that plugin and
    /// nothing else; an operation switch that is on does not lift it; the global switch stops all.
    #[test]
    fn a_plugin_prefix_switch_stops_all_its_operations() {
        let g = InMemoryCapabilityGrants::new();
        assert!(g.check_not_suspended("app-a", "example.poll.vote").is_ok());
        g.set_app_capability("app-a", "example.poll.*", false);
        g.set_app_capability("app-a", "example.poll.vote", true);
        for stopped in [
            "example.poll.vote",
            "example.poll.create",
            "example.poll.a.b",
        ] {
            assert!(
                g.check_not_suspended("app-a", stopped).is_err(),
                "{stopped}"
            );
        }
        for open in [
            "example.pollster.vote",
            "example.poll",
            "example.other.vote",
            "vendorx.do",
        ] {
            assert!(g.check_not_suspended("app-a", open).is_ok(), "{open}");
        }
        assert!(g.check_not_suspended("app-b", "example.poll.vote").is_ok());
        // A bare `*` or `.*` is no prefix switch.
        g.set_app_capability("app-b", ".*", false);
        g.set_app_capability("app-b", "*", false);
        assert!(g.check_not_suspended("app-b", "example.poll.vote").is_ok());
        g.set_app_capability("app-a", "example.poll.*", true);
        assert!(
            g.check_not_suspended("app-a", "example.poll.create")
                .is_ok()
        );
        g.set_global_enabled(false);
        assert!(
            g.check_not_suspended("app-a", "example.poll.create")
                .is_err()
        );
    }
}
