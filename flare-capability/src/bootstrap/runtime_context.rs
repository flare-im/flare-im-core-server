//! **运行时上下文**（CQRS 写侧装配结果）：供接口层 gRPC 与扩展栈共享的句柄集合。
//!
//! 不包含启动循环；进程生命周期见 [`super::ApplicationBootstrap`]。

use std::sync::Arc;

use crate::application::handlers::PluginRouteBook;
use crate::bootstrap::wire::HookRetentionBackground;
use crate::domain::capability::CapabilityPolicyBackend;
use crate::infrastructure::capability::CapabilityExtensionRegistry;
use crate::infrastructure::config::CapabilityRuntimeConfig;
use crate::infrastructure::persistence::PostgresTenantProjectionRepository;
use crate::interface::grpc::{
    CapabilityAdminGrpcServer, CapabilityGrpcServer, ExtensionPluginRouter, HookServiceServer,
    TenantProjectionGrpcServer,
};

/// 应用上下文：接口层 gRPC 依赖 + 能力注册表 + 策略后端。
pub struct ApplicationContext {
    pub(crate) plugin_message_events: Vec<flare_im_server_runtime::mq::consumer::MqConsumerTask>,
    pub plugin_resource_bridge:
        Option<crate::interface::grpc::resource_bridge::PluginHostBridgeGrpc>,
    /// Source-owned queue delivery, independent of IM ordering. Disabled broker retains rows.
    pub audit_delivery: Option<(
        Arc<sqlx::PgPool>,
        flare_im_core_service_kit::audit_effects::AuditEffects,
    )>,
    /// Hook 配置治理（写路径）；供 `CapabilityService.Administer` 与内部复用。
    pub hook_governance: Option<Arc<HookServiceServer>>,
    /// 插件 endpoint 登记簿（与 `CapabilityGrpcServer` 共享 `Arc`）。
    pub plugin_routes: Arc<PluginRouteBook>,
    /// 通用 `ExtensionPlugin` 路由器：具体 operation 由插件注册（核心不感知实现）。
    pub extension_router: ExtensionPluginRouter,
    /// `ExtensionPluginService.Call` 的验签器（Cell 公钥集）；没有时路由器只回答健康检查。
    pub extension_verifier: Option<flare_im_server_runtime::SignedContextVerifier>,
    /// 能力扩展：Resolver 注册表。
    pub capability_registry: CapabilityExtensionRegistry,
    /// 用户授权与租户开关（内存或 PostgreSQL，与 `CapabilityService` 共用）。
    pub capability_policy: Arc<dyn CapabilityPolicyBackend>,
    /// 能力 gRPC 实现（与主监听地址同端口注册）。
    pub capability_grpc: CapabilityGrpcServer,
    /// runtime 配置快照（供插件装配阶段读取配置文件/环境融合后的结果）。
    pub capability_runtime: Arc<CapabilityRuntimeConfig>,
    /// 控制面租户投影接收端（`flare.control.v1.TenantProjectionService`）；仅当配置了 PostgreSQL。
    pub tenant_projection: Option<TenantProjectionGrpcServer<PostgresTenantProjectionRepository>>,
    /// 平台读在线构建分布（`flare.control.v1.ClientBuildStatsService`）；没有 token_store Redis 时缺席。
    pub client_build_stats: Option<crate::interface::grpc::ClientBuildStatsGrpcServer>,
    /// 业务服务发布租户配置通知（`TenantNoticeService`）；没有通知通道或验签器时 fail closed。
    pub tenant_notice: crate::interface::grpc::TenantNoticeGrpcServer,
    /// Trusted integration wake-ups (`RealtimeService`); a missing part answers UNAVAILABLE.
    pub realtime: crate::interface::grpc::realtime::RealtimeGrpcServer,
    /// 管理员只读（`CapabilityAdminService`）：租户开关与本地租户投影，只认转发的 Staff 上下文。
    pub capability_admin: CapabilityAdminGrpcServer<PostgresTenantProjectionRepository>,
    /// Hook 执行证据的保留期清理（有库且开启时）；随进程停机结束。
    pub(crate) hook_retention_background: Option<HookRetentionBackground>,
    /// 插件实体生命周期 outbox 的投递任务（有库且配置了插件调用签名器时）；随进程停机结束。
    pub(crate) entity_lifecycle_worker:
        Option<crate::application::handlers::entity_lifecycle::EntityLifecycleWorker>,
    /// 插件运行时收敛任务（有库且配置了插件调用签名器时）；随进程停机结束。
    pub(crate) plugin_reconciler:
        Option<Arc<crate::application::handlers::plugin_reconcile::PluginReconciler>>,
    /// 租户通知 outbox 的发布任务（有库且有通知通道时）；随进程停机结束。
    pub(crate) tenant_notice_relay:
        Option<crate::application::handlers::tenant_notice_relay::TenantNoticeRelay>,
}
