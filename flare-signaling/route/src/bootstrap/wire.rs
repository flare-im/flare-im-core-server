//! Wire 风格的依赖注入模块
//!
//! 类似 Go 的 Wire 框架，提供简单的依赖构建方法

use std::sync::Arc;

use flare_im_core_contracts::app::normalize_app_id;
use flare_im_server_runtime::SignedContextVerifier;
use flare_im_server_runtime::error::{FlareError, Result};

use crate::application::handlers::command::{
    AckRoutingHandler, DataRoutingHandler, EventRoutingHandler, MessageRoutingHandler,
};
use crate::application::policy::DefaultFlowController;
use crate::bootstrap::config::RouteConfig;
use crate::infrastructure::adapters::SessionQpsRedisAdapter;
use crate::infrastructure::adapters::{
    business_forward_grpc::MessageForwarder, client_ack_push_proxy_grpc::AckToPushProxyForwarder,
};
use crate::interface::grpc::RouterUpstreamHandler;

/// 应用上下文 - 包含所有已初始化的服务
pub struct ApplicationContext {
    pub upstream_handler: RouterUpstreamHandler,
}

/// 构建应用上下文
pub async fn initialize(
    config: RouteConfig,
    consul: &flare_im_core_service_kit::discovery::ConsulAgent,
) -> Result<ApplicationContext> {
    let service = &config.service;
    let default_app_id = service
        .default_app_id
        .clone()
        .map(normalize_app_id)
        .unwrap_or_else(|| "0".to_string());
    // 进程级 gRPC 通道解析器：Route 只经转发器按 authority 取通道。
    let message_forwarder = Arc::new(MessageForwarder::new(
        default_app_id,
        Arc::new(
            flare_im_core_service_kit::discovery::GrpcChannelResolver::new(
                consul.clone(),
                &config.registry,
            ),
        ),
        Arc::new(config.registry.clone()),
    ));

    let flow_controller = Arc::new(flow_controller(
        service.flow_control_enabled,
        service.session_qps_limit,
        config.flow_control_redis_url.as_deref(),
    )?);
    let ack_to_push_proxy = AckToPushProxyForwarder::new(message_forwarder.clone());
    let message_routing_handler = Arc::new(MessageRoutingHandler::new(
        message_forwarder.clone(),
        Some(flow_controller.clone()),
    ));
    let event_routing_handler = Arc::new(EventRoutingHandler::new(
        message_forwarder.clone(),
        Some(flow_controller),
    ));
    let ack_routing_handler = Arc::new(AckRoutingHandler::new(ack_to_push_proxy));
    let data_routing_handler = Arc::new(DataRoutingHandler::new(message_forwarder));

    let message_verifier = SignedContextVerifier::from_public_key(
        service.internal_ctx_public_key.expose(),
    )
    .map_err(|_| {
        FlareError::system(format!(
            "invalid {} for signaling route",
            service.internal_ctx_public_key.reference()
        ))
    })?;
    let upstream_handler = RouterUpstreamHandler::new(
        message_routing_handler,
        event_routing_handler,
        ack_routing_handler,
        data_routing_handler,
        message_verifier,
    );

    Ok(ApplicationContext { upstream_handler })
}

/// 流控：开关关着时不计数（会话 QPS 恒为 0，与未接计数时一样）；打开时按 `session_qps_limit`
/// 经 Redis 计数，计数不可用时放行并告警（见 [`DefaultFlowController`]）。
fn flow_controller(
    enabled: bool,
    session_qps_limit: u64,
    redis_url: Option<&str>,
) -> Result<DefaultFlowController> {
    if !enabled {
        return Ok(DefaultFlowController::new());
    }
    let url = redis_url.ok_or_else(|| {
        FlareError::system(
            "services.signaling_route.flow_control_enabled needs services.signaling_route.redis",
        )
    })?;
    let client = redis::Client::open(url)
        .map_err(|_| FlareError::system("invalid signaling route flow control redis url"))?;
    Ok(DefaultFlowController::new()
        .with_session_qps_limit(u32::try_from(session_qps_limit).unwrap_or(u32::MAX))
        .with_session_qps_counter(Arc::new(SessionQpsRedisAdapter::new(Arc::new(client)))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::RouteContext;

    fn config(enabled: bool, redis_url: Option<&str>) -> Result<DefaultFlowController> {
        flow_controller(enabled, 1, redis_url)
    }

    fn ctx() -> RouteContext {
        RouteContext {
            svid: "svid.im".into(),
            conversation_id: Some("c1".into()),
            user_id: None,
            app_id: None,
            client_geo: None,
            login_gateway: None,
        }
    }

    #[tokio::test]
    async fn flow_control_off_counts_nothing() {
        let fc = config(false, Some("redis://127.0.0.1:9/")).unwrap();
        assert!(!fc.counts_session_qps());
        for _ in 0..5 {
            fc.check(&ctx()).await.unwrap();
        }
    }

    #[test]
    fn flow_control_on_counts_through_redis_and_needs_its_url() {
        assert!(
            config(true, Some("redis://127.0.0.1:9/"))
                .unwrap()
                .counts_session_qps()
        );
        assert!(config(true, None).is_err());
    }

    /// Nothing listens on port 9: the counter fails and every message still passes.
    #[tokio::test]
    async fn flow_control_on_with_redis_down_lets_messages_through() {
        let fc = config(true, Some("redis://127.0.0.1:9/")).unwrap();
        for _ in 0..3 {
            fc.check(&ctx()).await.unwrap();
        }
    }
}
