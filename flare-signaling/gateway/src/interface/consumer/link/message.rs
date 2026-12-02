//! 消息/ACK/事件/DATA/设备状态处理：实现 ServerEventHandler，按命令类型解码 flare-proto 并委托应用层。

use async_trait::async_trait;
use flare_im_transport::error::{Result as CoreResult, TransportError};
use flare_im_transport::protocol::{Frame, NotificationCommand, PayloadCommand};
use flare_im_transport::server::events::handler::ServerEventHandler;
use tracing::{debug, error, instrument};

use crate::application::EventUplinkOutcome;
use crate::application::SendAckCommand;
use crate::application::commands::{SendDataCommand, SendEventCommand, SendMessageCommand};
use crate::domain::aggregate::{ClientAck, ClientPacket};

use super::connection::LongConnectionHandler;
use crate::interface::consumer::link::frames::{
    SendAckFailure, build_data_error_frame, build_data_frame_with_payload,
    build_device_state_ack_frame, build_event_ack_operation_frame, build_message_ack_frame,
    decode_ack_payload, decode_data_packet, decode_device_state_report, decode_event_payload,
    decode_message_payload,
};

fn proto_ack_error_code(code: flare_im_transport::error::ErrorCode) -> i32 {
    use flare_im_transport::error::ErrorCode as CoreCode;
    use flare_proto::common::ErrorCode as ProtoCode;

    match code {
        CoreCode::PermissionDenied => ProtoCode::PermissionDenied as i32,
        CoreCode::InvalidParameter | CoreCode::MessageFormatError | CoreCode::InvalidCommand => {
            ProtoCode::InvalidArgument as i32
        }
        CoreCode::MessageRateLimitExceeded => ProtoCode::RateLimited as i32,
        CoreCode::OperationTimeout | CoreCode::ConnectionTimeout | CoreCode::NetworkTimeout => {
            ProtoCode::Timeout as i32
        }
        CoreCode::ServiceUnavailable
        | CoreCode::NetworkError
        | CoreCode::NetworkUnreachable
        | CoreCode::NetworkConnectionLost => ProtoCode::Unavailable as i32,
        _ => ProtoCode::Internal as i32,
    }
}

fn send_ack_failure_from_error(err: TransportError) -> SendAckFailure {
    match err {
        TransportError::Localized {
            code,
            reason,
            details,
            ..
        } => {
            let proto_code = proto_ack_error_code(code);
            let message = details.clone().unwrap_or_else(|| reason.clone());
            SendAckFailure::new(proto_code, message.clone()).with_error_detail(
                flare_proto::common::ErrorDetail {
                    code: proto_code,
                    reason: reason.clone(),
                    message,
                    track: String::new(),
                },
            )
        }
        TransportError::System(msg) | TransportError::Io(msg) => {
            SendAckFailure::new(flare_proto::common::ErrorCode::Internal as i32, msg)
        }
    }
}

#[async_trait]
impl ServerEventHandler for LongConnectionHandler {
    /// MESSAGE：payload 为 Message，发送结果回 SendAck
    #[instrument(skip(self), fields(connection_id, message_id = %command.message_id))]
    async fn handle_message(
        &self,
        command: &PayloadCommand,
        connection_id: &str,
    ) -> CoreResult<Option<Frame>> {
        self.handle_message_send(command, connection_id).await
    }

    /// EVENT：payload 为 Event，回 EventAck
    #[instrument(skip(self), fields(connection_id, message_id = %command.message_id))]
    async fn handle_event(
        &self,
        command: &PayloadCommand,
        connection_id: &str,
    ) -> CoreResult<Option<Frame>> {
        self.handle_event_send(command, connection_id).await
    }

    /// ACK：payload 为 Ack（PushAck/ConversationAck/ReadAck/AckBatch）。送达确认在网关就地消化，
    /// 其余上报路由
    #[instrument(skip(self), fields(connection_id, message_id = %command.message_id))]
    async fn handle_ack(
        &self,
        command: &PayloadCommand,
        connection_id: &str,
    ) -> CoreResult<Option<Frame>> {
        self.handle_ack_send(command, connection_id).await
    }

    /// DATA：payload 为 `DataPacket`（`sync_request` / `user_custom`）；响应同为 `DataPacket`（`sync_response` / `user_custom`）。
    #[instrument(skip(self), fields(connection_id, message_id = %command.message_id))]
    async fn handle_data(
        &self,
        command: &PayloadCommand,
        connection_id: &str,
    ) -> CoreResult<Option<Frame>> {
        self.handle_data_send(command, connection_id).await
    }
    /// 通知咱暂时不处理
    async fn handle_notification_command(
        &self,
        _command: &NotificationCommand,
        _connection_id: &str,
    ) -> CoreResult<Option<Frame>> {
        Ok(None)
    }

    async fn on_disconnect(&self, connection_id: &str, reason: Option<&str>) -> CoreResult<()> {
        debug!(connection_id = %connection_id, reason = ?reason, "Connection disconnected");
        self.disconnect_connection(connection_id).await;
        Ok(())
    }

    async fn on_error(&self, connection_id: &str, error: &str) -> CoreResult<()> {
        error!(connection_id = %connection_id, error = %error, "Connection error");
        self.disconnect_connection(connection_id).await;
        Ok(())
    }

    async fn handle_ping(&self, _frame: &Frame, connection_id: &str) -> CoreResult<Option<Frame>> {
        self.spawn_refresh_session(connection_id);
        Ok(None)
    }

    async fn handle_pong(&self, _frame: &Frame, connection_id: &str) -> CoreResult<Option<Frame>> {
        // 送达确认超时后网关会发 PING 探活：回了 PONG 的连接不再被关闭。只动内存。
        self.connection_handler
            .delivery_watch()
            .on_pong(connection_id)
            .await;
        self.spawn_refresh_session(connection_id);
        Ok(None)
    }

    /// DEVICE_STATE：载荷为 `DeviceStateReport`。记下这条连接的应用状态并立即回
    /// DEVICE_STATE_ACK；转给 Online 在后台进行，读循环不等它。上报先于 Online 登录完成到达时
    /// 同样生效、同样应答，登录完成后再转给 Online。
    ///
    /// 解不出的上报只算这一帧的协议错误：不应答，连接照常。
    async fn handle_device_state(
        &self,
        frame: &Frame,
        connection_id: &str,
    ) -> CoreResult<Option<Frame>> {
        let Some(report) = decode_device_state_report(frame) else {
            debug!(connection_id = %connection_id, "undecodable DEVICE_STATE report ignored");
            return Ok(None);
        };
        let applied = match super::device_state::device_state_update(&report) {
            Some(update) => {
                self.connection_handler
                    .apply_device_state(connection_id, update)
                    .await
            }
            None => None,
        };
        let Some(applied) = applied else {
            debug!(
                connection_id = %connection_id,
                state = report.state,
                "DEVICE_STATE report not applied: unknown state or connection gone"
            );
            return Ok(None);
        };
        debug!(connection_id = %connection_id, state = ?applied, "device state applied");
        Ok(Some(build_device_state_ack_frame(applied)))
    }

    async fn handle_custom_command(
        &self,
        _command: &flare_im_transport::protocol::CustomCommand,
        _connection_id: &str,
    ) -> CoreResult<Option<Frame>> {
        Ok(None)
    }

    /// 连接建立
    async fn on_connect(&self, connection_id: &str) -> CoreResult<()> {
        self.on_connect(connection_id).await
    }

    async fn handle_system_event(
        &self,
        _frame: &Frame,
        _connection_id: &str,
    ) -> CoreResult<Option<Frame>> {
        Ok(None)
    }
}

impl LongConnectionHandler {
    /// 消息发送处理
    async fn handle_message_send(
        &self,
        command: &PayloadCommand,
        connection_id: &str,
    ) -> CoreResult<Option<Frame>> {
        self.spawn_refresh_session(connection_id);
        let message = match decode_message_payload(&command.payload) {
            Ok(m) => m,
            Err(e) => {
                let error = TransportError::from(e);
                let frame =
                    build_data_error_frame(command.message_id.clone(), "decode_error", &error);
                return Ok(Some(frame));
            }
        };
        let conversation_id =
            (!message.conversation_id.is_empty()).then(|| message.conversation_id.clone());
        let client_msg_id = message.client_msg_id.clone();
        tracing::trace!(target: "flare_signaling_gateway::inbound_message", connection_id,
            frame_id = %command.message_id, client_id = %client_msg_id, "inbound message dispatched");
        let send_command = SendMessageCommand::new(connection_id.to_string(), message, command.seq);
        let result = self
            .send_handler
            .handle_send_message(&send_command)
            .await
            .map_err(send_ack_failure_from_error);
        // 仅发送成功后惰性订阅；未授权客户端不得靠裸帧 metadata 的 conversation_id
        // 将自己的连接塞进任意会话的读扩散订阅表。
        if result.is_ok()
            && let Some(conversation_id) = conversation_id.as_deref()
            && let Ok(ctx) = self
                .connection_handler
                .build_request_ctx(connection_id)
                .await
            && let Some(tenant_id) = ctx.tenant_id().filter(|tenant| {
                flare_im_core_contracts::domain::tenant::is_valid_tenant_id(tenant)
                    && flare_im_core_contracts::tenant::normalize_tenant_id(tenant) == *tenant
            })
        {
            self.connection_handler.conversation_subscriptions().join(
                tenant_id,
                conversation_id,
                connection_id,
            );
        }
        build_message_ack_frame(
            &command.message_id,
            &client_msg_id,
            conversation_id.as_deref(),
            result,
        )
        .map_err(|e| {
            error!(
                connection_id = %connection_id,
                message_id = %command.message_id,
                error = %e,
                "build_message_ack_frame failed"
            );
            e
        })
        .map(Some)
    }

    /// 事件发送处理：解码 Event → SendEventCommand → SendHandler → **必须**返回下行 Frame。
    ///
    /// 若返回 `None`，flare-im-transport 会发送通用自动 ACK，破坏 `EventAck` 协议。
    async fn handle_event_send(
        &self,
        command: &PayloadCommand,
        connection_id: &str,
    ) -> CoreResult<Option<Frame>> {
        self.spawn_refresh_session(connection_id);
        let event = decode_event_payload(&command.payload)
            .map_err(|e| TransportError::system(format!("Decode event failed: {}", e)))?;
        let send_command = SendEventCommand::new(connection_id.to_string(), event, command.seq);
        let outcome = self
            .send_handler
            .handle_send_event(&send_command)
            .await
            .map_err(|e| TransportError::system(format!("Send event failed: {}", e)))?;
        match outcome {
            EventUplinkOutcome::Operation { event_id } => {
                build_event_ack_operation_frame(&command.message_id, &event_id).map(Some)
            }
        }
    }

    /// 数据发送处理：解码 `DataPacket` → [`ClientPacket`] → SendDataCommand → SendHandler；下行仍为 DATA（`PayloadCommand.type=DATA`）。
    async fn handle_data_send(
        &self,
        command: &PayloadCommand,
        connection_id: &str,
    ) -> CoreResult<Option<Frame>> {
        self.spawn_refresh_session(connection_id);
        let packet = match decode_data_packet(&command.payload) {
            Ok(p) => p,
            Err(e) => {
                let error = TransportError::from(e);
                let frame =
                    build_data_error_frame(command.message_id.clone(), "decode_error", &error);
                return Ok(Some(frame));
            }
        };
        let packet = match ClientPacket::try_from(packet) {
            Ok(p) => p,
            Err(e) => {
                let frame =
                    build_data_error_frame(command.message_id.clone(), "send_data_error", &e);
                return Ok(Some(frame));
            }
        };
        let send_command = SendDataCommand::new(connection_id.to_string(), packet, command.seq);
        match self.send_handler.handle_send_data(&send_command).await {
            Ok(Some(payload)) => Ok(Some(build_data_frame_with_payload(
                command.message_id.clone(),
                payload,
            ))),
            Ok(None) => Ok(None),
            Err(e) => Ok(Some(build_data_error_frame(
                command.message_id.clone(),
                "send_data_error",
                &e,
            ))),
        }
    }

    /// ACK 发送处理：解码 [`flare_proto::common::Ack`] → [`ClientAck`]（送达确认就地消化，其余上报路由）。
    async fn handle_ack_send(
        &self,
        command: &PayloadCommand,
        connection_id: &str,
    ) -> CoreResult<Option<Frame>> {
        self.spawn_refresh_session(connection_id);
        let ack = decode_ack_payload(&command.payload)
            .map_err(|e| TransportError::system(format!("decode Ack: {}", e)))?;
        let ack = ClientAck::try_from(ack)
            .map_err(|e| TransportError::system(format!("Send ack failed: {}", e)))?;
        let send_command = SendAckCommand::new(
            connection_id.to_string(),
            ack,
            Some(command.message_id.to_string()),
        );
        self.send_handler
            .handle_send_ack(&send_command)
            .await
            .map_err(|e| TransportError::system(format!("Send ack failed: {}", e)))?;
        Ok(None)
    }
}
