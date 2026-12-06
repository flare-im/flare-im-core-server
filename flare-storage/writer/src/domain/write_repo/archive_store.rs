//! 归档存储仓储（Port）- 使用领域类型，不依赖 proto

use std::future::Future;

use crate::domain::aggregate::{Event, Message, PluginStatePayload};
use flare_im_core_contracts::Ctx;
use flare_im_server_runtime::error::{FlareError, Result};

/// What [`ArchiveStoreRepository::upsert_message_plugin_state`] did with a shared state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PluginStateWrite {
    /// Newer than the stored state (or the first one): stored.
    Applied,
    /// The stored version is the same or newer: nothing changed.
    Unchanged,
    /// The message is not bound to this plugin entity in this conversation, or was recalled: not
    /// stored.
    Unbound,
}

/// 未实现守卫：把“忘记 override 的写方法静默成功”变成显式失败。
///
/// 这些方法的默认实现历史上是 `Ok(())` / `Ok(false)` / `Ok(None)` 空实现，
/// 一旦某个具体存储实现漏掉 override，消息编辑/撤回/软删/已读/阅后即焚等操作
/// 会“静默成功却不落库”，且无任何告警——线上不可见的数据丢失。
///
/// 生产实现 `PostgresMessageStore` 已 override 全部方法；默认体只应被测试
/// mock/半成品命中。让默认体返回明确错误后，任何漏实现都会在运行期立即暴露，
/// 测试 double 也必须显式声明“我把该写当作 no-op”而不是静默继承。
#[inline]
fn unimplemented_archive_method(method: &str) -> FlareError {
    FlareError::system(format!(
        "ArchiveStoreRepository::{method} has no durable implementation; the concrete store must override it to avoid silent data loss"
    ))
}

/// 发送幂等账本判为重复、因而没有写入的一条消息：同一发送者、同一 `client_msg_id`、同一会话里已经有
/// 另一条消息（`original_server_id`）入账。所有发送重试都由这份持久化账本判定。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LedgerDuplicate {
    pub server_id: String,
    pub original_server_id: String,
}

/// 一次归档里发送幂等账本的结论。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ArchiveOutcome {
    /// 判为重复、没有写入的消息。
    pub duplicates: Vec<LedgerDuplicate>,
    /// 同一 server_id 已归档；仍需补齐事件流，不能再次计入归档用量。
    pub already_archived: Vec<String>,
}

impl ArchiveOutcome {
    pub fn is_duplicate(&self, server_id: &str) -> bool {
        self.duplicates
            .iter()
            .any(|duplicate| duplicate.server_id == server_id)
    }

    pub fn was_archived(&self, server_id: &str) -> bool {
        self.already_archived.iter().any(|id| id == server_id)
    }

    pub fn merge(&mut self, other: ArchiveOutcome) {
        self.already_archived.extend(other.already_archived);
        self.duplicates.extend(other.duplicates);
    }
}

#[allow(clippy::too_many_arguments)]
pub trait ArchiveStoreRepository: Send + Sync {
    fn store_archive(
        &self,
        ctx: &Ctx,
        message: &Message,
    ) -> impl Future<Output = Result<()>> + Send;

    /// 归档一批消息并报告发送幂等账本的结论。持久化服务的单条与批量路径都走这里。
    ///
    /// 默认实现没有账本：逐条写入、不报告重复。`PostgresMessageStore` 在写消息的同一事务里认领
    /// `(app_id, sender_id, conversation_id, client_msg_id)`，判为重复的消息不写入，其余照常写入。
    fn archive_messages(
        &self,
        ctx: &Ctx,
        messages: &[Message],
    ) -> impl Future<Output = Result<ArchiveOutcome>> + Send {
        async move {
            self.store_archive_batch(ctx, messages).await?;
            Ok(ArchiveOutcome::default())
        }
    }

    /// 批量存储消息；默认逐条 store_archive。
    fn store_archive_batch(
        &self,
        ctx: &Ctx,
        messages: &[Message],
    ) -> impl Future<Output = Result<()>> + Send {
        async move {
            for message in messages {
                self.store_archive(ctx, message).await?;
            }
            Ok(())
        }
    }

    /// 更新消息 FSM 状态（用于撤回、编辑、删除等操作）
    fn update_message_fsm_state(
        &self,
        ctx: &Ctx,
        app_id: &str,
        message_id: &str,
        fsm_state: &str,
        recall_reason: Option<&str>,
    ) -> impl Future<Output = Result<()>> + Send {
        async move {
            let _ = (ctx, app_id, message_id, fsm_state, recall_reason);
            Err(unimplemented_archive_method("update_message_fsm_state"))
        }
    }

    /// 更新消息内容（用于编辑操作）；`content_text_for_extra` 写入 `extra.contentText`
    fn update_message_content(
        &self,
        ctx: &Ctx,
        app_id: &str,
        message_id: &str,
        new_content: &[u8],
        event_seq: u64,
        editor_id: &str,
        reason: Option<&str>,
        content_text_for_extra: Option<&str>,
    ) -> impl Future<Output = Result<()>> + Send {
        async move {
            let _ = (
                ctx,
                app_id,
                message_id,
                new_content,
                event_seq,
                editor_id,
                reason,
                content_text_for_extra,
            );
            Err(unimplemented_archive_method("update_message_content"))
        }
    }

    /// 更新消息可见性（用于软删除操作）
    fn update_message_visibility(
        &self,
        ctx: &Ctx,
        app_id: &str,
        message_id: &str,
        user_id: &str,
        scope: i32,
        visibility_status: &str,
    ) -> impl Future<Output = Result<()>> + Send {
        async move {
            let _ = (ctx, app_id, message_id, user_id, scope, visibility_status);
            Err(unimplemented_archive_method("update_message_visibility"))
        }
    }

    /// 记录消息已读
    fn record_message_read(
        &self,
        ctx: &Ctx,
        app_id: &str,
        message_id: &str,
        user_id: &str,
    ) -> impl Future<Output = Result<()>> + Send {
        async move {
            let _ = (ctx, app_id, message_id, user_id);
            Err(unimplemented_archive_method("record_message_read"))
        }
    }

    /// 阅后即焚：首次阅读后安排服务端权威倒计时。
    fn schedule_message_burn(
        &self,
        ctx: &Ctx,
        app_id: &str,
        message_id: &str,
        reader_id: Option<&str>,
        first_read_at: i64,
        burn_at: i64,
    ) -> impl Future<Output = Result<bool>> + Send {
        async move {
            let _ = (ctx, app_id, message_id, reader_id, first_read_at, burn_at);
            Err(unimplemented_archive_method("schedule_message_burn"))
        }
    }

    /// 阅后即焚：根据消息自身 `burn_after_read_seconds` 在写模型内原子安排倒计时。
    fn schedule_message_burn_after_read(
        &self,
        ctx: &Ctx,
        app_id: &str,
        message_id: &str,
        reader_id: Option<&str>,
        first_read_at: i64,
    ) -> impl Future<Output = Result<Option<i64>>> + Send {
        async move {
            let _ = (ctx, app_id, message_id, reader_id, first_read_at);
            Err(unimplemented_archive_method(
                "schedule_message_burn_after_read",
            ))
        }
    }

    /// 阅后即焚：标记消息已焚毁并清除可见内容。
    fn mark_message_burned(
        &self,
        ctx: &Ctx,
        app_id: &str,
        message_id: &str,
        burned_at: i64,
    ) -> impl Future<Output = Result<bool>> + Send {
        async move {
            let _ = (ctx, app_id, message_id, burned_at);
            Err(unimplemented_archive_method("mark_message_burned"))
        }
    }

    /// 阅后即焚：硬删除/清理完成。
    fn mark_message_hard_deleted(
        &self,
        ctx: &Ctx,
        app_id: &str,
        message_id: &str,
        hard_deleted_at: i64,
    ) -> impl Future<Output = Result<bool>> + Send {
        async move {
            let _ = (ctx, app_id, message_id, hard_deleted_at);
            Err(unimplemented_archive_method("mark_message_hard_deleted"))
        }
    }

    /// 添加或更新消息反应
    fn upsert_message_reaction(
        &self,
        ctx: &Ctx,
        app_id: &str,
        message_id: &str,
        emoji: &str,
        user_id: &str,
        add: bool,
        event_seq: u64,
    ) -> impl Future<Output = Result<()>> + Send {
        async move {
            let _ = (ctx, app_id, message_id, emoji, user_id, add, event_seq);
            Err(unimplemented_archive_method("upsert_message_reaction"))
        }
    }

    /// 插件卡片的共享状态（`message_plugin_states`，每条消息一行）：只写已绑定到该插件实体的消息，
    /// 版本单调——新版本覆盖，同版本幂等，旧版本丢弃。
    fn upsert_message_plugin_state(
        &self,
        ctx: &Ctx,
        app_id: &str,
        conversation_id: &str,
        state: &PluginStatePayload,
    ) -> impl Future<Output = Result<PluginStateWrite>> + Send {
        async move {
            let _ = (ctx, app_id, conversation_id, state);
            Err(unimplemented_archive_method("upsert_message_plugin_state"))
        }
    }

    /// 置顶或取消置顶消息
    fn pin_message(
        &self,
        ctx: &Ctx,
        app_id: &str,
        message_id: &str,
        conversation_id: &str,
        user_id: &str,
        scope: i32,
        pin: bool,
        expire_at: Option<chrono::DateTime<chrono::Utc>>,
        reason: Option<&str>,
    ) -> impl Future<Output = Result<()>> + Send {
        async move {
            let _ = (
                ctx,
                app_id,
                message_id,
                conversation_id,
                user_id,
                scope,
                pin,
                expire_at,
                reason,
            );
            Err(unimplemented_archive_method("pin_message"))
        }
    }

    /// 标记或取消标记消息
    fn mark_message(
        &self,
        ctx: &Ctx,
        app_id: &str,
        message_id: &str,
        conversation_id: &str,
        user_id: &str,
        mark_type: &str,
        color: Option<&str>,
        add: bool,
    ) -> impl Future<Output = Result<()>> + Send {
        async move {
            let _ = (
                ctx,
                app_id,
                message_id,
                conversation_id,
                user_id,
                mark_type,
                color,
                add,
            );
            Err(unimplemented_archive_method("mark_message"))
        }
    }

    /// 追加领域事件到操作历史（读侧 QueryMessageEvents 等）
    fn append_event(
        &self,
        ctx: &Ctx,
        app_id: &str,
        message_id: &str,
        event: &Event,
    ) -> impl Future<Output = Result<()>> + Send {
        async move {
            let _ = (ctx, app_id, message_id, event);
            Err(unimplemented_archive_method("append_event"))
        }
    }

    /// 获取消息（用于权限验证与 app_id 解析，写模型内部查询）
    fn get_message(
        &self,
        ctx: &Ctx,
        message_id: &str,
    ) -> impl Future<Output = Result<Option<Message>>> + Send {
        async move {
            let _ = (ctx, message_id);
            Err(unimplemented_archive_method("get_message"))
        }
    }
}
