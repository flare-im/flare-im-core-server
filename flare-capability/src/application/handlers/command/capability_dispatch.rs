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
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use flare_im_core_service_kit::plugin_platform::{
    CAPABILITY_DISPATCH_RATE_LIMITED, PLUGIN_REJECTED, is_error_code,
};
use flare_im_server_runtime::base::context::Ctx;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode};

use crate::application::commands::capability_dispatch::DispatchCapability;
use crate::domain::aggregate::capability::{
    CapabilityDispatchCommand, CapabilityDispatchResult, CapabilityError, Result,
    require_dispatch_app,
};
use crate::domain::ports::capability::{
    CapabilityDispatchRoute, CapabilityPolicyBackend, DispatchAdmission, DispatchRouteSource,
};
use crate::domain::ports::capability_audit::{CapabilityAuditLog, PolicyAuditEvent};

use crate::application::handlers::command::plugin_route_book::PluginRouteBook;

/// `CapabilityService.Dispatch` 的应用入口：装配端口后调用领域服务。
async fn dispatch_capability_command(
    ctx: &Ctx,
    dispatch_routes: &[Arc<dyn CapabilityDispatchRoute>],
    plugin_routes: &Arc<PluginRouteBook>,
    policy: &Arc<dyn CapabilityPolicyBackend>,
    plugin_timeout: Duration,
    req: &CapabilityDispatchCommand,
    guards: &mut DispatchGuards<'_>,
) -> Result<CapabilityDispatchResult> {
    let app = require_dispatch_app(req)?;
    if req.user_id.is_none() {
        return Err(
            crate::domain::aggregate::capability::CapabilityError::PolicyDenied(
                "user_id required".into(),
            ),
        );
    }

    // 插件声明不能选择或降低宿主授权策略。内建路由要有打开的应用开关，缺开关即拒；
    // 远端插件调用按授权快照判定。
    for route in dispatch_routes {
        if route.matches(&req.capability_id) {
            policy
                .ensure_app_capability_enabled(&app, &req.capability_id)
                .await?;
            tracing::trace!(
                capability_id = %req.capability_id,
                route = %route.route_id(),
                "capability.dispatch route matched"
            );
            return route.dispatch(ctx, req).await;
        }
    }

    super::remote_dispatch::dispatch_remote_with_guards(
        ctx,
        req,
        plugin_routes,
        policy,
        plugin_timeout,
        guards,
    )
    .await
}

/// 可观测计数（后续可对接 Prometheus / OTel）。
#[derive(Debug, Default)]
pub struct CapabilityInvocationMetrics {
    dispatch_ok: AtomicU64,
    dispatch_err: AtomicU64,
    dispatch_deadline: AtomicU64,
    dispatch_rate_limited: AtomicU64,
    policy_app_switch: AtomicU64,
}

impl CapabilityInvocationMetrics {
    pub(crate) fn record_app_switch(&self) {
        self.policy_app_switch.fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> CapabilityMetricsSnapshot {
        CapabilityMetricsSnapshot {
            dispatch_ok: self.dispatch_ok.load(Ordering::Relaxed),
            dispatch_err: self.dispatch_err.load(Ordering::Relaxed),
            dispatch_deadline: self.dispatch_deadline.load(Ordering::Relaxed),
            dispatch_rate_limited: self.dispatch_rate_limited.load(Ordering::Relaxed),
            policy_app_switch: self.policy_app_switch.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct CapabilityMetricsSnapshot {
    pub dispatch_ok: u64,
    pub dispatch_err: u64,
    pub dispatch_deadline: u64,
    pub dispatch_rate_limited: u64,
    pub policy_app_switch: u64,
}

/// `Dispatch` 的护栏（`services.capability.runtime`）。
#[derive(Debug, Clone, Copy)]
pub struct DispatchLimits {
    pub max_payload_json_bytes: usize,
    pub dispatch_timeout: Duration,
    pub plugin_call_timeout: Duration,
}

/// 分发没有走到能力本身的原因，以及能力给出的错误。
#[derive(Debug)]
pub enum DispatchFailure {
    /// 载荷超过上限（字节）。
    PayloadTooLarge,
    InvalidPayload(String),
    /// 端到端超时。
    Deadline(Duration),
    Capability(CapabilityError),
}

/// `CapabilityService.Dispatch`：准入（大小、按应用与用户的每分钟频率）、解析载荷、在时限内分发。
pub struct CapabilityDispatchHandler {
    routes: Arc<dyn DispatchRouteSource>,
    plugin_routes: Arc<PluginRouteBook>,
    policy: Arc<dyn CapabilityPolicyBackend>,
    admission: Option<Arc<dyn DispatchAdmission>>,
    limits: DispatchLimits,
    metrics: Arc<CapabilityInvocationMetrics>,
    audit: Option<Arc<dyn CapabilityAuditLog>>,
}

impl CapabilityDispatchHandler {
    pub fn new(
        routes: Arc<dyn DispatchRouteSource>,
        plugin_routes: Arc<PluginRouteBook>,
        policy: Arc<dyn CapabilityPolicyBackend>,
        admission: Option<Arc<dyn DispatchAdmission>>,
        limits: DispatchLimits,
        metrics: Arc<CapabilityInvocationMetrics>,
    ) -> Self {
        Self {
            routes,
            plugin_routes,
            policy,
            admission,
            limits,
            metrics,
            audit: None,
        }
    }

    pub(crate) fn with_audit(mut self, audit: Option<Arc<dyn CapabilityAuditLog>>) -> Self {
        self.audit = audit;
        self
    }

    pub async fn dispatch(
        &self,
        ctx: &Ctx,
        command: DispatchCapability,
    ) -> std::result::Result<CapabilityDispatchResult, DispatchFailure> {
        let started = Instant::now();
        if command.payload_json.len() > self.limits.max_payload_json_bytes {
            self.metrics.dispatch_err.fetch_add(1, Ordering::Relaxed);
            return Err(DispatchFailure::PayloadTooLarge);
        }
        let payload = if command.payload_json.trim().is_empty() {
            serde_json::Value::Null
        } else {
            serde_json::from_str(&command.payload_json)
                .map_err(|e| DispatchFailure::InvalidPayload(e.to_string()))?
        };
        let command = CapabilityDispatchCommand {
            capability_id: command.capability_id,
            app_id: Some(command.app_id),
            user_id: command.user_id,
            conversation_id: command.conversation_id,
            payload: Some(payload),
            request_id: command.request_id,
            message_id: command.message_id,
        };
        let mut guards = DispatchGuards {
            admission: self.admission.as_deref(),
            ..DispatchGuards::default()
        };
        let routes = self.routes.dispatch_routes().await;
        let dispatch = dispatch_capability_command(
            ctx,
            &routes,
            &self.plugin_routes,
            &self.policy,
            self.limits.plugin_call_timeout,
            &command,
            &mut guards,
        );
        let result = tokio::time::timeout(self.limits.dispatch_timeout, dispatch).await;
        if let (Some(audit), Some(plugin_id)) = (&self.audit, guards.command_plugin) {
            record_command(
                audit.as_ref(),
                &command,
                &plugin_id,
                started.elapsed(),
                ctx.trace_id(),
                &result,
            )
            .await;
        }
        match result {
            Ok(Ok(result)) => {
                self.metrics.dispatch_ok.fetch_add(1, Ordering::Relaxed);
                Ok(result)
            }
            Ok(Err(error)) => {
                if matches!(&error, CapabilityError::Flare(error) if error.reason() == CAPABILITY_DISPATCH_RATE_LIMITED)
                {
                    self.metrics
                        .dispatch_rate_limited
                        .fetch_add(1, Ordering::Relaxed);
                    return Err(DispatchFailure::Capability(error));
                }
                self.metrics.dispatch_err.fetch_add(1, Ordering::Relaxed);
                warn_dispatch_failure(
                    &command.capability_id,
                    guards.resolved_plugin.as_deref(),
                    &error,
                );
                Err(DispatchFailure::Capability(error))
            }
            Err(_) => {
                self.metrics
                    .dispatch_deadline
                    .fetch_add(1, Ordering::Relaxed);
                Err(DispatchFailure::Deadline(self.limits.dispatch_timeout))
            }
        }
    }
}

fn warn_dispatch_failure(capability_id: &str, plugin_id: Option<&str>, error: &CapabilityError) {
    let (kind, reason_code) = match error {
        CapabilityError::Timeout(_) => ("timeout", "DEADLINE_EXCEEDED"),
        CapabilityError::System(_) => ("system", "INTERNAL"),
        CapabilityError::Flare(error) => ("infrastructure", error.reason()),
        _ => return,
    };
    tracing::warn!(
        kind,
        capability_id,
        plugin_id,
        reason_code,
        "capability dispatch failed"
    );
}

#[derive(Default)]
pub(super) struct DispatchGuards<'a> {
    admission: Option<&'a dyn DispatchAdmission>,
    pub(super) command_plugin: Option<String>,
    pub(super) resolved_plugin: Option<String>,
}

impl DispatchGuards<'_> {
    pub(super) fn admit(&self, app: &str, user: &str, plugin: &str) -> Result<()> {
        if self
            .admission
            .is_some_and(|limiter| !limiter.admit(app, user, plugin))
        {
            return Err(ErrorBuilder::new(
                ErrorCode::ResourceExhausted,
                CAPABILITY_DISPATCH_RATE_LIMITED,
            )
            .details("per-user plugin quota exceeded; retry with backoff")
            .build_error()
            .into());
        }
        Ok(())
    }
}

async fn record_command(
    audit: &dyn CapabilityAuditLog,
    command: &CapabilityDispatchCommand,
    plugin_id: &str,
    elapsed: Duration,
    trace_id: &str,
    result: &std::result::Result<Result<CapabilityDispatchResult>, tokio::time::error::Elapsed>,
) {
    let result_code = match result {
        Ok(Ok(result)) if result.success => "OK",
        Ok(Ok(result)) => result
            .plugin_rejection
            .as_ref()
            .map_or(PLUGIN_REJECTED, |rejection| rejection.code.as_str()),
        Ok(Err(CapabilityError::Plugin { code, .. })) => code,
        Ok(Err(CapabilityError::Flare(error))) => error.reason(),
        Ok(Err(CapabilityError::PolicyDenied(_))) => "PERMISSION_DENIED",
        Ok(Err(CapabilityError::NotRegistered(_))) => "NOT_FOUND",
        Ok(Err(CapabilityError::NotSupported(_))) => "UNIMPLEMENTED",
        Ok(Err(CapabilityError::Timeout(_))) | Err(_) => "DEADLINE_EXCEEDED",
        Ok(Err(CapabilityError::System(_))) => "INTERNAL",
    };
    let declared = matches!(result, Ok(Ok(result)) if result.plugin_rejection.is_some());
    let result_code = if declared || is_error_code(result_code) {
        result_code
    } else {
        PLUGIN_REJECTED
    };
    let event = PolicyAuditEvent {
        action: "plugin_command_dispatch",
        app_id: command.app_id.as_deref().unwrap_or_default(),
        actor_id: command.user_id.as_deref(),
        target_user_id: None,
        capability_id: Some(&command.capability_id),
        detail: serde_json::json!({
            "actorKind": "user",
            "pluginId": plugin_id,
            "resultCode": result_code,
            "durationMs": elapsed.as_millis() as u64,
            "requestId": command.request_id,
        })
        .into(),
        trace_id: (!trace_id.is_empty()).then_some(trace_id),
    };
    if tokio::time::timeout(Duration::from_secs(2), audit.record_policy_event(event))
        .await
        .is_err()
    {
        tracing::error!("plugin command audit deadline exceeded");
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use async_trait::async_trait;
    use flare_im_server_runtime::Context;
    use flare_im_server_runtime::base::context::Ctx;

    use super::{DispatchGuards, dispatch_capability_command};
    use crate::domain::aggregate::capability::{
        CapabilityDispatchCommand, CapabilityDispatchResult, CapabilityError, Result,
    };
    use crate::domain::ports::capability::{CapabilityDispatchRoute, CapabilityPolicyBackend};

    use crate::application::handlers::command::plugin_route_book::PluginRouteBook;
    use crate::infrastructure::adapters::capability::CapabilityExtensionRegistry;

    #[test]
    fn dispatch_warning_logs_identifiers_and_reason_without_error_details() {
        use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode};

        #[derive(Clone, Default)]
        struct Captured(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Captured {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let captured = Captured::default();
        let writer = captured.clone();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        let error = ErrorBuilder::new(ErrorCode::ServiceUnavailable, "TEST_UNAVAILABLE")
            .details("must not be logged")
            .build_error()
            .into();
        tracing::subscriber::with_default(subscriber, || {
            super::warn_dispatch_failure("example.echo.run", Some("example.echo"), &error);
            super::warn_dispatch_failure("example.other.read", None, &error);
        });
        let output = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
        let (resolved, unresolved) = output.trim().split_once('\n').unwrap();
        assert!(resolved.contains("kind=\"infrastructure\""));
        assert!(resolved.contains("capability_id=\"example.echo.run\""));
        assert!(resolved.contains("plugin_id=\"example.echo\""));
        assert!(resolved.contains("reason_code=\"TEST_UNAVAILABLE\""));
        assert!(unresolved.contains("capability_id=\"example.other.read\""));
        assert!(!unresolved.contains("plugin_id="));
        assert!(!output.contains("must not be logged"));
    }

    /// 放行一切的策略后端：这些用例验的是**路由选择**，不是授权。
    struct AllowAll;

    #[async_trait]
    impl CapabilityPolicyBackend for AllowAll {
        async fn ensure_not_suspended(&self, _t: &str, _c: &str) -> Result<()> {
            Ok(())
        }
        async fn ensure_app_capability_enabled(&self, _t: &str, _c: &str) -> Result<()> {
            Ok(())
        }
        async fn set_app_capability(&self, _t: &str, _c: &str, _e: bool) -> Result<()> {
            unimplemented!("本用例不涉及应用开关")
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
            app_id: Some("0".into()),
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
            &mut DispatchGuards::default(),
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

    /// 记下被问到的应用、一律放行的策略后端。
    #[derive(Default)]
    struct RecordingPolicy {
        apps: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl CapabilityPolicyBackend for RecordingPolicy {
        async fn ensure_not_suspended(&self, _t: &str, _c: &str) -> Result<()> {
            Ok(())
        }
        async fn ensure_app_capability_enabled(&self, app: &str, _c: &str) -> Result<()> {
            self.apps.lock().unwrap().push(app.to_string());
            Ok(())
        }
        async fn set_app_capability(&self, _t: &str, _c: &str, _e: bool) -> Result<()> {
            unimplemented!("本用例不涉及应用开关")
        }
    }

    /// 缺应用（含空白）的调度在查路由簿、查授权、交给任何路由之前就以 `PolicyDenied` 拒绝，
    /// 不再按应用 "0" 授权并分发（W13-D）。显式的应用 "0" 照常，上面的用例都用它。
    #[tokio::test]
    async fn a_dispatch_without_a_app_is_denied_not_routed_as_app_zero() {
        let (registry, called) = with_spy("vendorx.", "spy").await;
        let recording = Arc::new(RecordingPolicy::default());
        let policy: Arc<dyn CapabilityPolicyBackend> = recording.clone();
        let routes = Arc::new(PluginRouteBook::new());
        let ctx: Ctx = Arc::new(Context::default());

        for app_id in [None, Some(""), Some("  ")] {
            let mut req = cmd("vendorx.thing.do");
            req.app_id = app_id.map(str::to_string);
            let error = dispatch_capability_command(
                &ctx,
                &registry.dispatch_routes().await,
                &routes,
                &policy,
                Duration::from_millis(50),
                &req,
                &mut DispatchGuards::default(),
            )
            .await
            .expect_err("a dispatch without an app must be denied");
            assert!(
                matches!(&error, CapabilityError::PolicyDenied(reason) if reason == crate::domain::aggregate::capability::DISPATCH_APP_REQUIRED),
                "{app_id:?}: {error:?}"
            );
        }
        assert!(!called.load(Ordering::SeqCst), "缺应用的调度不该交给路由");
        assert!(
            recording.apps.lock().unwrap().is_empty(),
            "缺应用的调度不该去查授权"
        );
    }
}
