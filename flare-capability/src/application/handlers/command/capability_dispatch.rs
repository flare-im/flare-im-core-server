//! 能力 **Dispatch** 应用编排：授权校验 → 查分发路由表 → 委托对应后端。
//!
//! # 核心不认识任何具体插件
//!
//! A prefix check on the capability id here would make the core know a concrete plugin kind
//! and change with every new one, tying plugin releases to core releases.
//!
//! 现在的规则只有两条：
//!
//! 1. 按注册顺序问每条 [`CapabilityDispatchRoute`]「这个 capability_id 归你吗」；
//! 2. 没人认领 → 走远端插件路由表（`PluginRouteBook`）。
//!
//! **本文件里 grep 任何具体插件名，应当零命中。**

use std::sync::Arc;
use std::time::Duration;

use flare_im_server_runtime_base::context::Ctx;

use crate::domain::aggregate::capability::{
    CapabilityDispatchCommand, CapabilityDispatchResult, Result, require_dispatch_tenant,
};
use crate::domain::ports::capability::{CapabilityDispatchRoute, CapabilityPolicyBackend};

use crate::application::handlers::command::plugin_route_book::PluginRouteBook;

/// `CapabilityService.Dispatch` 的应用入口：装配端口后调用领域服务。
pub async fn dispatch_capability_command(
    ctx: &Ctx,
    dispatch_routes: &[Arc<dyn CapabilityDispatchRoute>],
    plugin_routes: &Arc<PluginRouteBook>,
    policy: &Arc<dyn CapabilityPolicyBackend>,
    plugin_timeout: Duration,
    req: &CapabilityDispatchCommand,
) -> Result<CapabilityDispatchResult> {
    let tenant = require_dispatch_tenant(req)?;
    if req.user_id.is_none() {
        return Err(
            crate::domain::aggregate::capability::CapabilityError::PolicyDenied(
                "user_id required".into(),
            ),
        );
    }

    // 插件声明不能选择或降低宿主授权策略。内建路由要有打开的租户开关，缺开关即拒；
    // 远端插件调用按授权快照判定。
    for route in dispatch_routes {
        if route.matches(&req.capability_id) {
            policy
                .ensure_tenant_capability_enabled(&tenant, &req.capability_id)
                .await?;
            tracing::trace!(
                capability_id = %req.capability_id,
                route = %route.route_id(),
                "capability.dispatch route matched"
            );
            return route.dispatch(ctx, req).await;
        }
    }

    super::remote_dispatch::dispatch_remote(ctx, req, plugin_routes, policy, plugin_timeout).await
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use async_trait::async_trait;
    use flare_im_server_runtime::Context;
    use flare_im_server_runtime_base::context::Ctx;

    use super::dispatch_capability_command;
    use crate::domain::aggregate::capability::{
        CapabilityDispatchCommand, CapabilityDispatchResult, CapabilityError, Result,
    };
    use crate::domain::ports::capability::{CapabilityDispatchRoute, CapabilityPolicyBackend};

    use crate::application::handlers::command::plugin_route_book::PluginRouteBook;
    use crate::infrastructure::adapters::capability::CapabilityExtensionRegistry;

    /// 放行一切的策略后端：这些用例验的是**路由选择**，不是授权。
    struct AllowAll;

    #[async_trait]
    impl CapabilityPolicyBackend for AllowAll {
        async fn ensure_not_suspended(&self, _t: &str, _c: &str) -> Result<()> {
            Ok(())
        }
        async fn ensure_tenant_capability_enabled(&self, _t: &str, _c: &str) -> Result<()> {
            Ok(())
        }
        async fn set_tenant_capability(&self, _t: &str, _c: &str, _e: bool) -> Result<()> {
            unimplemented!("本用例不涉及租户开关")
        }
    }

    /// 只认领指定前缀的假路由，记录自己有没有被调用。
    struct SpyRoute {
        id: &'static str,
        prefix: &'static str,
        called: Arc<AtomicBool>,
    }

    #[async_trait]
    impl CapabilityDispatchRoute for SpyRoute {
        fn route_id(&self) -> &str {
            self.id
        }
        fn matches(&self, capability_id: &str) -> bool {
            capability_id.starts_with(self.prefix)
        }
        async fn dispatch(
            &self,
            _ctx: &Ctx,
            req: &CapabilityDispatchCommand,
        ) -> Result<CapabilityDispatchResult> {
            self.called.store(true, Ordering::SeqCst);
            Ok(CapabilityDispatchResult::ok(
                req.request_id.clone().unwrap_or_default(),
                self.id,
                req.capability_id.clone(),
                serde_json::Value::Null,
            ))
        }
    }

    fn cmd(capability_id: &str) -> CapabilityDispatchCommand {
        CapabilityDispatchCommand {
            capability_id: capability_id.to_string(),
            tenant_id: Some("0".into()),
            user_id: Some("u1".into()),
            conversation_id: None,
            payload: None,
            request_id: Some("req-1".into()),
            message_id: None,
        }
    }

    async fn dispatch(
        registry: &CapabilityExtensionRegistry,
        capability_id: &str,
    ) -> Result<CapabilityDispatchResult> {
        let ctx: Ctx = Arc::new(Context::default());
        let policy: Arc<dyn CapabilityPolicyBackend> = Arc::new(AllowAll);
        let routes = Arc::new(PluginRouteBook::new());
        dispatch_capability_command(
            &ctx,
            &registry.dispatch_routes().await,
            &routes,
            &policy,
            Duration::from_millis(50),
            &cmd(capability_id),
        )
        .await
    }

    async fn with_spy(
        prefix: &'static str,
        id: &'static str,
    ) -> (CapabilityExtensionRegistry, Arc<AtomicBool>) {
        let registry = CapabilityExtensionRegistry::new();
        let called = Arc::new(AtomicBool::new(false));
        registry
            .register_dispatch_route(Arc::new(SpyRoute {
                id,
                prefix,
                called: called.clone(),
            }))
            .await;
        (registry, called)
    }

    /// 路由是**注册数据**，不是分发器里的 if —— 注册什么前缀就接管什么。
    #[tokio::test]
    async fn registered_route_takes_over_its_prefix() {
        let (registry, called) = with_spy("vendorx.", "spy").await;
        let out = dispatch(&registry, "vendorx.thing.do")
            .await
            .expect("应当被 spy 接管");
        assert!(called.load(Ordering::SeqCst), "路由未被调用");
        assert_eq!(out.plugin_id, "spy");
    }

    /// 顺序即优先级：先注册的先被询问。
    #[tokio::test]
    async fn first_registered_route_wins() {
        let (registry, first) = with_spy("shared.", "first").await;
        let second = Arc::new(AtomicBool::new(false));
        registry
            .register_dispatch_route(Arc::new(SpyRoute {
                id: "second",
                prefix: "shared.",
                called: second.clone(),
            }))
            .await;

        let out = dispatch(&registry, "shared.x")
            .await
            .expect("应当被第一条接管");
        assert!(first.load(Ordering::SeqCst));
        assert!(!second.load(Ordering::SeqCst), "第二条不该被调用");
        assert_eq!(out.plugin_id, "first");
    }

    /// 没有路由认领时落到远端插件路由表。
    ///
    /// 断言的是「没有被 spy 接管」而不是最终成功：路由表是空的，远端分发必然失败。
    /// 要点在于失败来自远端路径，而不是被错误地路由走了。
    #[tokio::test]
    async fn unclaimed_capability_falls_through_to_remote_routes() {
        let (registry, called) = with_spy("vendorx.", "spy").await;
        let out = dispatch(&registry, "other.thing").await;
        assert!(!called.load(Ordering::SeqCst), "不该被 spy 接管");
        assert!(out.is_err(), "空路由表下远端分发应当失败");
    }

    /// 空路由表 = 核心对插件零知识。
    ///
    /// No capability id prefix is special: without a registered route every id is unclaimed.
    #[tokio::test]
    async fn empty_route_table_gives_core_zero_plugin_knowledge() {
        let registry = CapabilityExtensionRegistry::new();
        assert!(registry.dispatch_routes().await.is_empty());
        assert!(dispatch(&registry, "vendorx.call.video").await.is_err());
    }

    /// 记下被问到的租户、一律放行的策略后端。
    #[derive(Default)]
    struct RecordingPolicy {
        tenants: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl CapabilityPolicyBackend for RecordingPolicy {
        async fn ensure_not_suspended(&self, _t: &str, _c: &str) -> Result<()> {
            Ok(())
        }
        async fn ensure_tenant_capability_enabled(&self, tenant: &str, _c: &str) -> Result<()> {
            self.tenants.lock().unwrap().push(tenant.to_string());
            Ok(())
        }
        async fn set_tenant_capability(&self, _t: &str, _c: &str, _e: bool) -> Result<()> {
            unimplemented!("本用例不涉及租户开关")
        }
    }

    /// 缺租户（含空白）的调度在查路由簿、查授权、交给任何路由之前就以 `PolicyDenied` 拒绝，
    /// 不再按租户 "0" 授权并分发（W13-D）。显式的租户 "0" 照常，上面的用例都用它。
    #[tokio::test]
    async fn a_dispatch_without_a_tenant_is_denied_not_routed_as_tenant_zero() {
        let (registry, called) = with_spy("vendorx.", "spy").await;
        let recording = Arc::new(RecordingPolicy::default());
        let policy: Arc<dyn CapabilityPolicyBackend> = recording.clone();
        let routes = Arc::new(PluginRouteBook::new());
        let ctx: Ctx = Arc::new(Context::default());

        for tenant_id in [None, Some(""), Some("  ")] {
            let mut req = cmd("vendorx.thing.do");
            req.tenant_id = tenant_id.map(str::to_string);
            let error = dispatch_capability_command(
                &ctx,
                &registry.dispatch_routes().await,
                &routes,
                &policy,
                Duration::from_millis(50),
                &req,
            )
            .await
            .expect_err("a dispatch without a tenant must be denied");
            assert!(
                matches!(&error, CapabilityError::PolicyDenied(reason) if reason == crate::domain::aggregate::capability::DISPATCH_TENANT_REQUIRED),
                "{tenant_id:?}: {error:?}"
            );
        }
        assert!(!called.load(Ordering::SeqCst), "缺租户的调度不该交给路由");
        assert!(
            recording.tenants.lock().unwrap().is_empty(),
            "缺租户的调度不该去查授权"
        );
    }
}
