//! `MessageActionService` 入站请求到消息操作命令的转换。

use flare_im_core_protocol_grpc_types::message_content_ext::MessageContentExt;
use flare_im_server_runtime::error::Result;

use crate::application::commands::{
    AddReactionCommand, DeleteMessageCommand, DeleteScope, DeleteType, EditMessageCommand,
    MarkMessageCommand, MessageOperationCommand, PinMessageCommand, RecallMessageCommand,
    RemoveReactionCommand, UnmarkMessageCommand, UnpinMessageCommand, app_from_ctx,
    normalize_message_pin_scope, operator_id_from_ctx,
};

impl RecallMessageCommand {
    /// 从protobuf请求创建命令
    pub fn from_request(
        request: &flare_im_core_protocol_grpc::message::RecallMessageRequest,
        ctx: &flare_im_server_runtime::context::Ctx,
    ) -> Result<Self> {
        let operator_id = operator_id_from_ctx(ctx);

        Ok(Self {
            base: MessageOperationCommand {
                message_id: request.message_id.clone(),
                operator_id,
                timestamp: chrono::Utc::now(),
                app_id: app_from_ctx(ctx)?,
                conversation_id: request.conversation_id.clone(),
            },
            reason: if request.reason.is_empty() {
                None
            } else {
                Some(request.reason.clone())
            },
            time_limit_seconds: if request.recall_time_limit_seconds > 0 {
                Some(request.recall_time_limit_seconds)
            } else {
                None
            },
            allow_admin_override: false,
        })
    }
}

impl EditMessageCommand {
    /// 从protobuf请求创建命令
    pub fn from_request(
        request: &flare_im_core_protocol_grpc::message::EditMessageRequest,
        ctx: &flare_im_server_runtime::context::Ctx,
    ) -> Result<Self> {
        let operator_id = operator_id_from_ctx(ctx);

        let new_content = request
            .new_content
            .as_ref()
            .and_then(|content| content.encode_to_bytes().ok())
            .unwrap_or_default();

        Ok(Self {
            base: MessageOperationCommand {
                message_id: request.message_id.clone(),
                operator_id,
                timestamp: chrono::Utc::now(),
                app_id: app_from_ctx(ctx)?,
                // 可选；不写时 MessageActionHandler 按目标消息找会话。
                conversation_id: request.conversation_id.clone(),
            },
            new_content,
            reason: if request.reason.is_empty() {
                None
            } else {
                Some(request.reason.clone())
            },
            allow_admin_override: false,
        })
    }
}

impl DeleteMessageCommand {
    /// 从protobuf请求创建命令
    pub fn from_request(
        request: &flare_im_core_protocol_grpc::message::DeleteMessageRequest,
        ctx: &flare_im_server_runtime::context::Ctx,
    ) -> Result<Self> {
        let operator_id = operator_id_from_ctx(ctx);
        let target_user_id = operator_id.clone();

        let delete_type = if request.delete_type == 2 {
            DeleteType::Hard
        } else {
            DeleteType::Soft
        };
        let delete_scope = request
            .scope
            .and_then(DeleteScope::from_proto_value)
            .unwrap_or_else(|| DeleteScope::default_for_type(delete_type));

        Ok(Self {
            base: MessageOperationCommand {
                message_id: String::new(), // 批量删除不需要特定消息ID
                operator_id,
                timestamp: chrono::Utc::now(),
                app_id: app_from_ctx(ctx)?,
                conversation_id: request.conversation_id.clone(),
            },
            delete_type,
            delete_scope,
            reason: if request.reason.is_empty() {
                None
            } else {
                Some(request.reason.clone())
            },
            message_ids: request.message_ids.clone(),
            notify_others: request.notify_others,
            target_user_id: Some(target_user_id),
            allow_admin_override: false,
        })
    }
}

impl AddReactionCommand {
    /// 从protobuf请求创建命令
    pub fn from_request(
        request: &flare_im_core_protocol_grpc::message::AddReactionRequest,
        ctx: &flare_im_server_runtime::context::Ctx,
    ) -> Result<Self> {
        let operator_id = ctx
            .actor()
            .map(|a| a.actor_id().to_string())
            .unwrap_or_default();

        Ok(Self {
            base: MessageOperationCommand {
                message_id: request.message_id.clone(),
                operator_id,
                timestamp: chrono::Utc::now(),
                app_id: app_from_ctx(ctx)?,
                conversation_id: String::new(), // 请求不带会话：MessageActionHandler 按目标消息找
            },
            emoji: request.emoji.clone(),
        })
    }
}

impl RemoveReactionCommand {
    /// 从protobuf请求创建命令
    pub fn from_request(
        request: &flare_im_core_protocol_grpc::message::RemoveReactionRequest,
        ctx: &flare_im_server_runtime::context::Ctx,
    ) -> Result<Self> {
        let operator_id = ctx
            .actor()
            .map(|a| a.actor_id().to_string())
            .unwrap_or_default();

        Ok(Self {
            base: MessageOperationCommand {
                message_id: request.message_id.clone(),
                operator_id,
                timestamp: chrono::Utc::now(),
                app_id: app_from_ctx(ctx)?,
                conversation_id: String::new(), // 请求不带会话：MessageActionHandler 按目标消息找
            },
            emoji: request.emoji.clone(),
        })
    }
}

impl PinMessageCommand {
    /// 从protobuf请求创建命令
    pub fn from_request(
        request: &flare_im_core_protocol_grpc::message::PinMessageRequest,
        ctx: &flare_im_server_runtime::context::Ctx,
    ) -> Result<Self> {
        let operator_id = operator_id_from_ctx(ctx);

        Ok(Self {
            base: MessageOperationCommand {
                message_id: request.message_id.clone(),
                operator_id,
                timestamp: chrono::Utc::now(),
                app_id: app_from_ctx(ctx)?,
                conversation_id: String::new(), // 请求不带会话：MessageActionHandler 按目标消息找
            },
            scope: normalize_message_pin_scope(request.scope),
            reason: if request.reason.is_empty() {
                None
            } else {
                Some(request.reason.clone())
            },
            expire_at: request.expire_at.map(|ts| {
                u32::try_from(ts.nanos)
                    .ok()
                    .and_then(|nanos| chrono::DateTime::from_timestamp(ts.seconds, nanos))
                    .unwrap_or_else(chrono::Utc::now)
            }),
        })
    }
}

impl UnpinMessageCommand {
    /// 从protobuf请求创建命令
    pub fn from_request(
        request: &flare_im_core_protocol_grpc::message::UnpinMessageRequest,
        ctx: &flare_im_server_runtime::context::Ctx,
    ) -> Result<Self> {
        let operator_id = operator_id_from_ctx(ctx);

        Ok(Self {
            base: MessageOperationCommand {
                message_id: request.message_id.clone(),
                operator_id,
                timestamp: chrono::Utc::now(),
                app_id: app_from_ctx(ctx)?,
                conversation_id: String::new(), // 请求不带会话：MessageActionHandler 按目标消息找
            },
            scope: normalize_message_pin_scope(request.scope),
        })
    }
}

impl MarkMessageCommand {
    /// 从protobuf请求创建命令
    pub fn from_request(
        request: &flare_im_core_protocol_grpc::message::MarkMessageRequest,
        ctx: &flare_im_server_runtime::context::Ctx,
    ) -> Result<Self> {
        let operator_id = ctx
            .actor()
            .map(|a| a.actor_id().to_string())
            .unwrap_or_default();

        Ok(Self {
            base: MessageOperationCommand {
                message_id: request.message_id.clone(),
                operator_id,
                timestamp: chrono::Utc::now(),
                app_id: app_from_ctx(ctx)?,
                conversation_id: String::new(), // 请求不带会话：MessageActionHandler 按目标消息找
            },
            mark_type: request.mark_type,
        })
    }
}

impl UnmarkMessageCommand {
    /// 从protobuf请求创建命令
    pub fn from_request(
        request: &flare_im_core_protocol_grpc::message::UnmarkMessageRequest,
        ctx: &flare_im_server_runtime::context::Ctx,
    ) -> Result<Self> {
        let operator_id = ctx
            .actor()
            .map(|a| a.actor_id().to_string())
            .unwrap_or_default();

        Ok(Self {
            base: MessageOperationCommand {
                message_id: request.message_id.clone(),
                operator_id,
                timestamp: chrono::Utc::now(),
                app_id: app_from_ctx(ctx)?,
                conversation_id: String::new(), // 请求不带会话：MessageActionHandler 按目标消息找
            },
            mark_type: if request.mark_type < 0 {
                None
            } else {
                Some(request.mark_type)
            },
            user_id: String::new(), // 由 handler 从 context 填充
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use flare_im_core_protocol_grpc::message::{
        AddReactionRequest, DeleteMessageRequest, EditMessageRequest, MarkMessageRequest,
        PinMessageRequest, RecallMessageRequest, RemoveReactionRequest, UnmarkMessageRequest,
        UnpinMessageRequest,
    };
    use flare_im_server_runtime::context::{Context, Ctx};
    use flare_im_server_runtime::error::ErrorCode;

    use super::*;

    /// 九种消息操作命令各自从请求与上下文构造后的应用。
    fn apps(ctx: &Ctx) -> Vec<(&'static str, Result<String>)> {
        vec![
            (
                "recall",
                RecallMessageCommand::from_request(&RecallMessageRequest::default(), ctx)
                    .map(|cmd| cmd.base.app_id),
            ),
            (
                "edit",
                EditMessageCommand::from_request(&EditMessageRequest::default(), ctx)
                    .map(|cmd| cmd.base.app_id),
            ),
            (
                "delete",
                DeleteMessageCommand::from_request(&DeleteMessageRequest::default(), ctx)
                    .map(|cmd| cmd.base.app_id),
            ),
            (
                "add_reaction",
                AddReactionCommand::from_request(&AddReactionRequest::default(), ctx)
                    .map(|cmd| cmd.base.app_id),
            ),
            (
                "remove_reaction",
                RemoveReactionCommand::from_request(&RemoveReactionRequest::default(), ctx)
                    .map(|cmd| cmd.base.app_id),
            ),
            (
                "pin",
                PinMessageCommand::from_request(&PinMessageRequest::default(), ctx)
                    .map(|cmd| cmd.base.app_id),
            ),
            (
                "unpin",
                UnpinMessageCommand::from_request(&UnpinMessageRequest::default(), ctx)
                    .map(|cmd| cmd.base.app_id),
            ),
            (
                "mark",
                MarkMessageCommand::from_request(&MarkMessageRequest::default(), ctx)
                    .map(|cmd| cmd.base.app_id),
            ),
            (
                "unmark",
                UnmarkMessageCommand::from_request(&UnmarkMessageRequest::default(), ctx)
                    .map(|cmd| cmd.base.app_id),
            ),
        ]
    }

    /// 缺应用（含空白）时九种命令都以 `InvalidParameter` 拒绝，不再构造出应用为 "0" 的命令；
    /// 显式的应用（含 "0"）原样带上（W12-T）。
    #[test]
    fn message_action_commands_require_a_context_app() {
        for ctx in [
            Arc::new(Context::with_request_id("req").with_user_id("alice")),
            Arc::new(
                Context::with_request_id("req")
                    .with_user_id("alice")
                    .with_app_id("  "),
            ),
        ] {
            for (command, app) in apps(&ctx) {
                let error = app.expect_err(command);
                assert_eq!(
                    error.code(),
                    Some(ErrorCode::InvalidParameter),
                    "{command}: {error}"
                );
                assert!(
                    error.reason().contains("app required"),
                    "{command}: {}",
                    error.reason()
                );
            }
        }

        for expected in ["0", "app-a"] {
            let ctx: Ctx = Arc::new(
                Context::with_request_id("req")
                    .with_user_id("alice")
                    .with_app_id(expected),
            );
            for (command, app) in apps(&ctx) {
                assert_eq!(app.expect(command), expected, "{command}");
            }
        }
    }
}
