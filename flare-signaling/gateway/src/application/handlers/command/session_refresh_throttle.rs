//! 心跳刷新节流：每条连接至多每 [`REFRESH_THROTTLE`] 向 signaling-online 刷新一次在线状态，
//! 刷新在后台任务中进行，不阻塞上行帧处理。

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::Mutex;
use tracing::warn;

use super::ConnectionHandler;

/// Minimum interval between presence-refresh RPCs for a single connection.
/// Presence TTL (signaling-online `online_ttl_seconds`, default 600s) is far larger, so a
/// short throttle keeps presence alive with wide margin while collapsing the per-frame flood.
const REFRESH_THROTTLE: Duration = Duration::from_secs(10);

/// Every inbound frame (ping/pong/message/event) would otherwise spawn a refresh RPC to
/// signaling-online; collapsing to at most one per `REFRESH_THROTTLE` removes redundant load.
#[derive(Clone)]
pub struct SessionRefreshThrottle {
    connection_handler: Arc<ConnectionHandler>,
    /// Per-connection last presence-refresh time.
    last_refresh: Arc<Mutex<HashMap<String, Instant>>>,
}

impl SessionRefreshThrottle {
    pub fn new(connection_handler: Arc<ConnectionHandler>) -> Self {
        Self {
            connection_handler,
            last_refresh: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Bound the throttle map: drop the connection's entry on disconnect.
    pub async fn forget(&self, connection_id: &str) {
        self.last_refresh.lock().await.remove(connection_id);
    }

    /// PONG：送达确认超时后的探活得到应答，连接不再被关闭（只动内存），并照常刷新会话心跳。
    pub async fn on_pong(&self, connection_id: &str) {
        self.connection_handler
            .delivery_watch()
            .on_pong(connection_id)
            .await;
        self.spawn_refresh(connection_id);
    }

    /// 在后台任务中刷新会话心跳，不阻塞当前调用方；失败仅打日志。
    pub fn spawn_refresh(&self, connection_id: &str) {
        let this = self.clone();
        let cid = connection_id.to_string();
        tokio::spawn(async move {
            {
                let mut last = this.last_refresh.lock().await;
                let now = Instant::now();
                match last.get(&cid) {
                    Some(&at) if now.duration_since(at) < REFRESH_THROTTLE => {
                        tracing::trace!(%cid, "skip throttled refresh_session heartbeat");
                        return;
                    }
                    // Record the start time before the RPC so concurrent frames within the
                    // window also skip (this subsumes the previous in-flight dedup).
                    _ => {
                        last.insert(cid.clone(), now);
                    }
                }
            }
            if let Err(err) = this.connection_handler.refresh_session(&cid).await {
                warn!(?err, connection_id = %cid, "Failed to refresh session");
                warn!(?err, %cid, "spawn_refresh_session: failed to refresh session heartbeat");
            }
        });
    }
}
