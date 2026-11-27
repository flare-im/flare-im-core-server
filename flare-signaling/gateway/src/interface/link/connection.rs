//! 连接处理器（interface 层）
//!
//! 仅保留：disconnect_connection、refresh_session、on_connect，全部委托 application ConnectionHandler。

use std::sync::Arc;

use flare_im_transport::error::Result as CoreResult;
use flare_im_transport::server::connection::ConnectionRegistryPort;
use flare_im_transport::server::handle::ServerHandle;
use tracing::{debug, instrument, warn};

use crate::application::handlers::{ConnectionHandler, SendHandler, SessionRefreshThrottle};
use crate::error::server_error_to_core;

/// 长连接处理器：断开/刷新/连接建立均委托 ConnectionHandler，依赖显式注入。
#[derive(Clone)]
pub struct LongConnectionHandler {
    pub connection_handler: Arc<ConnectionHandler>,
    pub send_handler: Arc<SendHandler>,
    /// Throttles heartbeat refreshes to at most one per connection per interval.
    refresh_throttle: SessionRefreshThrottle,
}

impl LongConnectionHandler {
    pub fn new(connection_handler: Arc<ConnectionHandler>, send_handler: Arc<SendHandler>) -> Self {
        Self {
            refresh_throttle: SessionRefreshThrottle::new(Arc::clone(&connection_handler)),
            connection_handler,
            send_handler,
        }
    }

    /// 断开连接：组装 DisconnectCommand，委托 ConnectionHandler 做会话清理。
    pub async fn disconnect_connection(&self, connection_id: &str) {
        self.refresh_throttle.forget(connection_id).await;
        if let Err(err) = self
            .connection_handler
            .handle_disconnect(connection_id)
            .await
        {
            warn!(?err, %connection_id, "failed to handle disconnect");
        }
    }

    pub async fn refresh_session(&self, connection_id: &str) -> CoreResult<()> {
        if let Err(err) = self.connection_handler.refresh_session(connection_id).await {
            warn!(?err, connection_id = %connection_id, "Failed to refresh session");
            return Err(server_error_to_core(err));
        }
        Ok(())
    }

    /// 在后台任务中刷新会话心跳，不阻塞当前调用方；失败仅打日志。
    #[inline]
    pub fn spawn_refresh_session(&self, connection_id: &str) {
        self.refresh_throttle.spawn_refresh(connection_id);
    }

    /// 连接建立：从上下文组装 ConnectCommand，委托 application ConnectionHandler。
    #[instrument(skip(self))]
    pub async fn on_connect(&self, connection_id: &str) -> CoreResult<()> {
        if let Err(err) = self.connection_handler.handle_connect(connection_id).await {
            // 连接在登记途中已断开，登记已自行注销：没有可拒绝的连接，不算连接失败。
            if err.code() == Some(flare_im_server_runtime::error::ErrorCode::ConnectionClosed) {
                debug!(?err, connection_id = %connection_id, "connection closed before registration completed");
                return Ok(());
            }
            warn!(?err, connection_id = %connection_id, "Failed to handle connection");
            return Err(server_error_to_core(err));
        }
        Ok(())
    }

    /// 注入 `ServerHandle`（供 PushRepository 等组件使用）；当前无状态，占位以匹配启动装配。
    pub async fn set_server_handle(&self, _handle: Arc<dyn ServerHandle>) {}

    /// 注入连接管理器；当前无状态，占位以匹配启动装配。
    pub async fn set_connection_manager(&self, _manager: Arc<dyn ConnectionRegistryPort>) {}
}
