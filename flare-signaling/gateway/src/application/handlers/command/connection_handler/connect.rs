//! 连接建立：单飞注册、Online 登记与登记途中断开的收尾。

use flare_im_core_contracts::Ctx;
use flare_im_core_contracts::abstractions::state::ConnectionState;
use flare_im_server_runtime::error::Result;
use tracing::{debug, instrument, warn};

use super::{ConnectionHandler, OnlineSession, connection_build};
use crate::application::handlers::WatchedDevice;
use crate::domain::aggregate::{ConnectionInfo, DeviceLinkState};

impl ConnectionHandler {
    /// 处理连接建立
    ///
    /// 流程：
    /// 1. 获取连接信息(认证已在基础层完成)
    /// 2. 注册会话到 Signaling Online(业务端会话管理)
    /// 3. 通知连接状态(业务端通知)
    /// 4. 记录指标和日志
    #[instrument(skip(self))]
    pub async fn handle_connect(&self, connection_id: &str) -> Result<String> {
        // 单飞：同一 connection 的并发注册（on_connect × 心跳补偿）只放行一个。
        // 已注册 → 幂等返回；他人注册中 → 短轮询等其完成后复用结果。
        loop {
            if let Some(session) = self.online_sessions.read().await.get(connection_id) {
                return Ok(session.conversation_id.clone());
            }
            {
                let mut connecting = self.connecting.lock().await;
                if !connecting.contains_key(connection_id) {
                    connecting.insert(connection_id.to_string(), false);
                    break;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let result = self.handle_connect_inner(connection_id).await;
        self.connecting.lock().await.remove(connection_id);
        result
    }

    /// 注册主体（仅经 `handle_connect` 单飞入口进入）。
    async fn handle_connect_inner(&self, connection_id: &str) -> Result<String> {
        let (connection_info, authenticated_ctx) = self.verified_connection(connection_id).await?;
        let user_id = connection_info.user_id.clone();

        // 注册会话到 Signaling Online(业务端会话管理)
        let conversation_id = self
            .session_domain_service
            .register_connection(
                &authenticated_ctx,
                &user_id,
                &connection_info.device_id,
                connection_info.platform.as_deref(),
                Some(connection_id),
                connection_info.metadata.as_ref(),
            )
            .await?;

        // 登记的 await 窗口里连接可能已经断开：断开处理那时找不到会话，什么都没清。登记完成后
        // 复查两件事再写会话——断开处理留下的标记（断开发生在登记途中），以及底层连接表里是否
        // 还有这条连接（断开处理跑在本次注册占位之前，底层随后移除了连接）。任一成立都不写
        // `online_sessions`、立即注销刚登记的 Online 会话；否则会话与 Online 登录一直留到 TTL。
        // 写会话与读标记在同一把 `connecting` 锁里：之后到达的断开一定能找到会话。
        let still_connected = self
            .connection_port
            .get_connection_info(connection_id)
            .await
            .is_ok();
        let registered = self
            .commit_online_session(
                connection_id,
                still_connected,
                &connection_info,
                &authenticated_ctx,
                &conversation_id,
            )
            .await;
        if !registered {
            return Err(self
                .abandon_late_login(
                    connection_id,
                    &authenticated_ctx,
                    &user_id,
                    &conversation_id,
                )
                .await);
        }

        // 登录途中到达的设备状态上报此前只记在本地：会话有了，把最新一份转给 Online
        // （登录请求里带的还是 CONNECT 时的状态）。
        if let Some(update) = self.take_early_device_state(connection_id) {
            self.forward_device_state(connection_id, update);
        }

        // 统一读扩散：登录即订阅用户全部会话（race-free 收会话 publish）；best-effort。
        // **不阻塞 CONNECT_ACK**：后台执行，避免连接风暴下 list_conversations 慢拖垮连接建立
        // （首投递成员 bootstrap + send 惰性 join 兜底订阅时序）。
        tokio::spawn(Self::eager_subscribe_impl(
            self.connection_port.clone(),
            self.conversation_read.clone(),
            self.conversation_subscriptions.clone(),
            connection_id.to_string(),
            user_id.clone(),
        ));

        // 通知连接状态(业务端通知)
        self.state_notifier
            .notify_connection_state(
                connection_id,
                Some(user_id.as_str()),
                ConnectionState::Authenticated,
            )
            .await;

        // 更新活跃连接数(从基础层获取)
        let list = self
            .connection_port
            .list_user_connections(&connection_info.tenant_id, &user_id)
            .await?;
        let active_count = list.len() as i64;
        self.metrics.connections_active.set(active_count);

        debug!(
            user_id = %user_id,
            connection_id = %connection_id,
            conversation_id = %conversation_id,
            active_connections = active_count,
            "Connection established (authentication done in base layer, storage done by flare-im-transport)"
        );

        Ok(conversation_id)
    }

    /// 取连接信息与认证上下文，并确认两者的用户与租户一致。
    async fn verified_connection(&self, connection_id: &str) -> Result<(ConnectionInfo, Ctx)> {
        let connection_info = self
            .connection_port
            .get_connection_info(connection_id)
            .await?;
        let authenticated_ctx = self.connection_port.build_ctx(connection_id).await?;
        if authenticated_ctx.user_id() != Some(connection_info.user_id.as_str())
            || authenticated_ctx.tenant_id() != Some(connection_info.tenant_id.as_str())
        {
            return Err(flare_im_server_runtime::error::ErrorBuilder::new(
                flare_im_server_runtime::error::ErrorCode::PermissionDenied,
                "online connection identity mismatch",
            )
            .build_error());
        }
        Ok((connection_info, authenticated_ctx))
    }

    /// 连接仍在、登记途中也没收到断开时写入会话并开始计数与送达跟踪；返回是否写入。
    async fn commit_online_session(
        &self,
        connection_id: &str,
        still_connected: bool,
        connection_info: &ConnectionInfo,
        authenticated_ctx: &Ctx,
        conversation_id: &str,
    ) -> bool {
        let user_id = &connection_info.user_id;
        let connecting = self.connecting.lock().await;
        let closed_while_registering = connecting.get(connection_id).copied().unwrap_or(false);
        if still_connected && !closed_while_registering {
            let build = connection_build(connection_info);
            let replaced = self.online_sessions.write().await.insert(
                connection_id.to_string(),
                OnlineSession {
                    user_id: user_id.clone(),
                    tenant_id: connection_info.tenant_id.clone(),
                    conversation_id: conversation_id.to_string(),
                    authenticated_ctx: authenticated_ctx.clone(),
                    build,
                },
            );
            // 并发的第二次登记会覆盖同一连接的会话：被覆盖的那条不会再被断开处理取出，
            // 在这里与它登记时的 `connection_opened` 配对，连接数不会只增不减。
            if let Some(replaced) = replaced {
                self.usage.connection_closed(&replaced.tenant_id);
                self.metrics.connection_build_closed(
                    &replaced.tenant_id,
                    replaced.build.0,
                    replaced.build.1,
                );
            }
            self.usage.connection_opened(&connection_info.tenant_id);
            self.metrics
                .connection_build_opened(&connection_info.tenant_id, build.0, build.1);
            self.usage.user_active(&connection_info.tenant_id, user_id);
            // 送达确认跟踪与会话同时开始：之后写给这条连接的可提示帧都要等客户端确认。
            // 初始状态是 CONNECT 里带的那份，没带就是前台；登录途中已有设备状态上报到达时
            // 跟踪已经建好，这里只补设备标识，保留它报来的状态。
            self.delivery_watch.register(
                connection_id,
                WatchedDevice {
                    tenant_id: connection_info.tenant_id.clone(),
                    user_id: user_id.clone(),
                    device_id: connection_info.device_id.clone(),
                },
                DeviceLinkState::from_connection_metadata(connection_info.metadata.as_ref()),
            );
            true
        } else {
            false
        }
    }

    /// 登记途中连接已断：清掉设备状态跟踪、注销刚登记的 Online 会话，返回要上抛的错误。
    async fn abandon_late_login(
        &self,
        connection_id: &str,
        authenticated_ctx: &Ctx,
        user_id: &str,
        conversation_id: &str,
    ) -> flare_im_server_runtime::error::FlareError {
        debug!(
            user_id = %user_id,
            connection_id = %connection_id,
            conversation_id = %conversation_id,
            "connection closed during online registration; unregistering the late login"
        );
        // 登录途中到达的设备状态上报可能已经给这条连接建了跟踪：连接没了，一并清掉。
        self.forget_device_state(connection_id).await;
        if let Err(err) = self
            .session_domain_service
            .unregister_connection(authenticated_ctx, user_id, conversation_id)
            .await
        {
            // 注销失败时这条 Online 会话只能等 TTL 回收，与断开处理注销失败相同。
            warn!(
                ?err,
                user_id = %user_id,
                connection_id = %connection_id,
                "Failed to unregister online status of a connection closed during registration"
            );
        }
        flare_im_server_runtime::error::ErrorBuilder::new(
            flare_im_server_runtime::error::ErrorCode::ConnectionClosed,
            "connection closed during online registration",
        )
        .build_error()
    }
}
