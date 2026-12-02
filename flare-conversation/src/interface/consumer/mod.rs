//! 会话事件消费入口：解码 MQ 载荷、定应用、交给命令处理器。
//!
//! - ReadReceipt：已读事件、消息本体、撤回与对全会话删除；
//! - ConversationEnsure：会话确保事件。
//!
//! 注意：事件 topic 仅接受 **protobuf MqEnvelope**（`payload_kind=Event`）。拉取、重投与死信在
//! `infrastructure::adapters::event_feed_mq`。
//!
//! 事件属于哪个应用只看生产方写进事件的应用声明（见 [`resolve_event_app`]），取不到就拒绝，
//! 不落到默认应用。

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;

use flare_im_core_contracts::app::normalize_app_id;
use flare_im_server_runtime::context::Context;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result, map_infra_error};
use flare_proto::common::event::Payload;
use flare_proto::common::{Event, EventType, MqEnvelope, MqPayloadKind, mq_envelope};
use prost::Message as _;
use tracing::debug;

use crate::application::handlers::ConversationCommandHandler;
use crate::domain::ports::PresenceRepository;
use crate::domain::read_repo::ConversationReadRepository;
use crate::domain::write_repo::{ConversationWriteRepository, NotificationSettingsWriteRepository};
use crate::domain::{ConversationParticipant, ConversationType, ConversationVisibility};
use crate::infrastructure::adapters::event_feed_mq::MqEventFeed;

const CONVERSATION_ENSURE_NAMESPACE: &str = "flare.core";
const CONVERSATION_ENSURE_EVENT_NAME: &str = "conversation.ensure";
const CONVERSATION_ENSURE_EVENT_VERSION: &str = "1";

/// 应用头。消息与事件的生产方（`MqPushRepository` 的 `build_headers_from_ctx`）从发送方已验证的
/// 上下文写入，信封头与传输层消息头各一份。
const APP_HEADER: &str = "x-app-id";
/// 会话确保事件的发布方（message-ingest）在信封头里用的应用键。
const ENSURE_APP_HEADER: &str = "app_id";

/// 从一条事件的各处应用声明定出它属于哪个应用。
///
/// 生产方把发送方已验证上下文里的应用同时写进信封头与传输层消息头（会话确保事件另有载荷字段）。
/// 这里取其中非空的几处，按 `normalize_app_id` 归一后必须一致；一处都没有或彼此不一致时返回
/// `MessageFormatError`，消费者据此直接投死信流并记 ERROR（见 `event_feed_mq` 的失败结算），不落到
/// 默认应用。错误里只写来源，不写应用取值。
///
/// 以前这里写死 `"0"`（会话确保在载荷缺应用时也落到 `"0"`）：非 0 应用的会话 seq 与持久化未读
/// 从不推进；单聊会话 ID 只由两名用户 id 推出、不含应用，同一 user_id 对出现在两个应用时，非 0
/// 应用的事件还会改写应用 0 中同 ID 会话的 seq、未读与已读游标（W9-S3 F1）。
fn resolve_event_app(declared: &[(&'static str, Option<&str>)]) -> Result<String> {
    let mut resolved: Option<(&'static str, String)> = None;
    for &(source, value) in declared {
        let Some(value) = value.map(str::trim).filter(|value| !value.is_empty()) else {
            continue;
        };
        let app = normalize_app_id(value);
        match &resolved {
            None => resolved = Some((source, app)),
            Some((first, existing)) if *existing != app => {
                return Err(ErrorBuilder::new(
                    ErrorCode::MessageFormatError,
                    "conversation event carries conflicting apps",
                )
                .details(format!("{first} and {source} disagree"))
                .build_error());
            }
            Some(_) => {}
        }
    }
    resolved.map(|(_, app)| app).ok_or_else(|| {
        ErrorBuilder::new(
            ErrorCode::MessageFormatError,
            "conversation event carries no app",
        )
        .details("no app in envelope headers, transport headers or payload")
        .build_error()
    })
}

/// 消息与已读事件的应用：信封头与传输层消息头。
fn message_event_app(
    envelope_headers: &HashMap<String, String>,
    transport_app: Option<&str>,
) -> Result<String> {
    resolve_event_app(&[
        (
            "envelope x-app-id",
            envelope_headers.get(APP_HEADER).map(String::as_str),
        ),
        (
            "envelope app_id",
            envelope_headers
                .get(ENSURE_APP_HEADER)
                .map(String::as_str),
        ),
        ("transport x-app-id", transport_app),
    ])
}

/// 会话事件的处理：解码、定应用、交给命令处理器。与 broker 无关，两个消费者共用，真库用例也直接
/// 驱动它。
pub struct ConversationEventHandler<CR, PR> {
    command_handler: Arc<ConversationCommandHandler<CR, PR>>,
}

impl<CR, PR> ConversationEventHandler<CR, PR>
where
    CR: ConversationWriteRepository
        + ConversationReadRepository
        + NotificationSettingsWriteRepository,
    PR: PresenceRepository,
{
    pub fn new(command_handler: Arc<ConversationCommandHandler<CR, PR>>) -> Self {
        Self { command_handler }
    }

    /// `TOPIC_MESSAGE_EVENTS` 上的已读事件与 `TOPIC_MESSAGE_CREATED` 上的消息本体：推进成员已读
    /// 游标、会话 `last_message_seq` 与成员未读。`transport_app` 是传输层消息头里的应用。
    ///
    /// 要写库的事件取不到应用或几处应用不一致时返回 `MessageFormatError`，不写任何应用；不处理的
    /// 事件（其他类型、缺会话 ID 或 seq）照旧跳过。
    pub async fn handle_message_event(
        &self,
        raw: &[u8],
        transport_app: Option<&str>,
    ) -> Result<()> {
        let Some(DecodedMessageEvent {
            event,
            envelope_headers,
        }) = decode_message_event(raw)?
        else {
            return Ok(());
        };

        match event.payload.as_ref() {
            Some(Payload::Read(read)) => {
                let conversation_id = event.conversation_id.as_str();
                if conversation_id.is_empty() {
                    debug!("ReadReceipt with empty conversation_id, skip");
                    return Ok(());
                }

                let user_id = read.user_id.as_str();
                if user_id.is_empty() {
                    debug!("ReadReceipt with empty user_id, skip");
                    return Ok(());
                }

                let Some(read_seq) = read_seq_for_conversation_cursor(read.read_seq) else {
                    debug!(
                        conversation_id = %conversation_id,
                        user_id = %user_id,
                        message_id_count = read.message_ids.len(),
                        "ReadReceipt without positive read_seq does not advance conversation read cursor"
                    );
                    return Ok(());
                };

                let app_id = message_event_app(&envelope_headers, transport_app)?;
                let ctx = Context::root()
                    .with_app_id(app_id)
                    .with_user_id(user_id);

                self.command_handler
                    .mark_as_read(&ctx, conversation_id, read_seq)
                    .await?;

                debug!(
                    conversation_id = %conversation_id,
                    user_id = %user_id,
                    read_seq = read_seq,
                    "Unread updated from ReadReceipt"
                );
            }
            Some(Payload::Message(msg)) => {
                let conversation_id = if event.conversation_id.is_empty() {
                    msg.conversation_id.as_str()
                } else {
                    event.conversation_id.as_str()
                };
                if conversation_id.is_empty() {
                    debug!("Message event with empty conversation_id, skip");
                    return Ok(());
                }
                let sender_id = msg.sender_id.as_str();
                if sender_id.is_empty() {
                    debug!("Message event with empty sender_id, skip");
                    return Ok(());
                }
                let seq = msg.conversation_seq as i64;
                if seq <= 0 {
                    debug!(conversation_id = %conversation_id, seq, "Message event with invalid seq, skip");
                    return Ok(());
                }

                let app_id = message_event_app(&envelope_headers, transport_app)?;
                let ctx = Context::root().with_app_id(app_id);
                self.command_handler
                    .apply_message_event(&ctx, conversation_id, sender_id, seq, msg.status)
                    .await?;
                debug!(
                    conversation_id = %conversation_id,
                    sender_id = %sender_id,
                    seq,
                    status = msg.status,
                    "Unread increment applied from message event"
                );
            }
            // A message recalled or deleted for everyone stops counting as unread: the members
            // who had not read it get their unread recomputed without it.
            Some(Payload::Recall(_)) | Some(Payload::Delete(_)) => {
                let Some(server_msg_id) = retracted_message(&event) else {
                    return Ok(());
                };
                let conversation_id = event.conversation_id.as_str();
                if conversation_id.is_empty() || server_msg_id.trim().is_empty() {
                    debug!("Retraction without conversation or message id, skip");
                    return Ok(());
                }
                let app_id = message_event_app(&envelope_headers, transport_app)?;
                let ctx = Context::root().with_app_id(app_id);
                self.command_handler
                    .retract_message_unread(&ctx, conversation_id, server_msg_id)
                    .await?;
                debug!(
                    conversation_id = %conversation_id,
                    server_msg_id = %server_msg_id,
                    "Unread recomputed after a retracted message"
                );
            }
            _ => {}
        }
        Ok(())
    }

    /// `TOPIC_CONVERSATION_ENSURE` 上的会话确保事件：幂等建会话。应用取载荷字段、信封头与传输层
    /// 消息头中一致的那个，取不到或不一致时返回 `MessageFormatError`，不建会话。
    pub async fn handle_conversation_ensure(
        &self,
        raw: &[u8],
        transport_app: Option<&str>,
    ) -> Result<()> {
        let Some(DecodedConversationEnsure {
            conversation_id,
            payload: ensure_payload,
            envelope_headers,
        }) = decode_conversation_ensure(raw)?
        else {
            return Ok(());
        };

        if conversation_id.is_empty() {
            debug!("ConversationEnsure with empty conversation_id, skip");
            return Ok(());
        }

        let app_id = resolve_event_app(&[
            ("payload app_id", Some(ensure_payload.app_id.as_str())),
            (
                "envelope app_id",
                envelope_headers
                    .get(ENSURE_APP_HEADER)
                    .map(String::as_str),
            ),
            (
                "envelope x-app-id",
                envelope_headers.get(APP_HEADER).map(String::as_str),
            ),
            ("transport x-app-id", transport_app),
        ])?;

        let participants: Vec<ConversationParticipant> = ensure_payload
            .participants
            .into_iter()
            .map(|user_id| ConversationParticipant {
                user_id,
                roles: vec![],
                muted: false,
                pinned: false,
                attributes: HashMap::new(),
                // 建会话时的初始成员无历史下限：他们本来就在场，没有「入群前」可言。
                visible_from_seq: 0,
                mention_only: false,
            })
            .collect();

        let mut attributes = HashMap::new();
        attributes.insert("conversation_id".to_string(), conversation_id.clone());

        let ctx = Context::root().with_app_id(app_id);

        self.command_handler
            .create_conversation(
                &ctx,
                ConversationType::from_int(ensure_payload.conversation_type),
                ensure_payload.business_type,
                participants,
                attributes,
                ConversationVisibility::Private,
                ensure_payload.channel_id,
            )
            .await?;

        debug!(
            conversation_id = %conversation_id,
            "Conversation ensured from event (async)"
        );
        Ok(())
    }
}

/// ReadReceipt 事件消费者：已读事件、消息本体与撤回 / 删除，维护已读游标、会话 seq 与成员未读。
pub struct ReadReceiptEventConsumer<CR, PR> {
    feed: MqEventFeed,
    handler: ConversationEventHandler<CR, PR>,
}

impl<CR, PR> ReadReceiptEventConsumer<CR, PR>
where
    CR: ConversationWriteRepository
        + ConversationReadRepository
        + NotificationSettingsWriteRepository,
    PR: PresenceRepository,
{
    pub fn new(
        feed: MqEventFeed,
        command_handler: Arc<ConversationCommandHandler<CR, PR>>,
    ) -> Self {
        Self {
            feed,
            handler: ConversationEventHandler::new(command_handler),
        }
    }

    /// 消费循环，`shutdown` 完成即退出。
    pub async fn run_until(&self, shutdown: impl Future<Output = ()>) -> Result<()> {
        self.feed
            .run_until(shutdown, |payload, transport_app| async move {
                self.handler
                    .handle_message_event(&payload, transport_app.as_deref())
                    .await
            })
            .await;
        Ok(())
    }
}

fn read_seq_for_conversation_cursor(read_seq: u64) -> Option<i64> {
    if read_seq == 0 {
        None
    } else {
        Some(i64::try_from(read_seq).unwrap_or(i64::MAX))
    }
}

/// 解出的消息或已读事件，连同信封头（应用声明之一，见 [`message_event_app`]）。
struct DecodedMessageEvent {
    event: Event,
    envelope_headers: HashMap<String, String>,
}

fn decode_message_event(raw: &[u8]) -> Result<Option<DecodedMessageEvent>> {
    let mq = MqEnvelope::decode(raw)
        .map_err(|e| map_infra_error(e, ErrorCode::DeserializationError, "decode MqEnvelope"))?;
    let envelope_headers = mq.headers;

    let event = match mq.payload {
        // TOPIC_MESSAGE_EVENTS 上的"事件记录"（已读 / 撤回 / 编辑）。
        Some(mq_envelope::Payload::Event(event))
            if mq.payload_kind == MqPayloadKind::Event as i32 =>
        {
            matches_supported_event(&event).then_some(event)
        }
        // TOPIC_MESSAGE_CREATED 上的消息本体：信封直接装 Message，不套 Event。
        // 包成 Event 交给同一个处理分支，避免把处理逻辑写两遍。
        Some(mq_envelope::Payload::Message(message)) => Some(Event {
            conversation_id: message.conversation_id.clone(),
            conversation_seq: message.conversation_seq,
            payload: Some(Payload::Message(message)),
            ..Default::default()
        }),
        _ => None,
    };
    Ok(event.map(|event| DecodedMessageEvent {
        event,
        envelope_headers,
    }))
}

/// 解出的会话确保事件，连同信封头（应用声明之一）。
struct DecodedConversationEnsure {
    conversation_id: String,
    payload: ConversationEnsurePayload,
    envelope_headers: HashMap<String, String>,
}

fn decode_conversation_ensure(raw: &[u8]) -> Result<Option<DecodedConversationEnsure>> {
    let mq = MqEnvelope::decode(raw).map_err(|e| {
        map_infra_error(
            e,
            ErrorCode::DeserializationError,
            "decode ConversationEnsure MqEnvelope",
        )
    })?;

    if mq.payload_kind != MqPayloadKind::Event as i32 {
        return Ok(None);
    }

    let Some(mq_envelope::Payload::Event(event)) = mq.payload else {
        return Ok(None);
    };
    if event.r#type != EventType::EventCustom as i32 {
        return Ok(None);
    }

    let conversation_id = if event.conversation_id.trim().is_empty() {
        mq.conversation_id
    } else {
        event.conversation_id.clone()
    };

    let Some(Payload::Custom(custom)) = event.payload else {
        return Ok(None);
    };
    if custom.namespace != CONVERSATION_ENSURE_NAMESPACE
        || custom.name != CONVERSATION_ENSURE_EVENT_NAME
        || custom.version != CONVERSATION_ENSURE_EVENT_VERSION
    {
        return Ok(None);
    }

    let ensure_payload: ConversationEnsurePayload = serde_json::from_slice(&custom.payload)
        .map_err(|e| map_infra_error(e, ErrorCode::DeserializationError, "parse ensure"))?;

    Ok(Some(DecodedConversationEnsure {
        conversation_id,
        payload: ensure_payload,
        envelope_headers: mq.headers,
    }))
}

fn matches_supported_event(event: &Event) -> bool {
    event.r#type == EventType::EventReadReceipt as i32
        || event.r#type == EventType::EventMessage as i32
        || matches!(
            event.payload,
            Some(Payload::Read(_)) | Some(Payload::Message(_))
        )
        || retracted_message(event).is_some()
}

/// The message an event takes away from everyone: a recall, or a delete for the whole
/// conversation (a hard delete without a scope is one). A delete for one user's own view changes
/// nobody's unread and is not a retraction.
fn retracted_message(event: &Event) -> Option<&str> {
    use flare_proto::common::{DeleteScope, DeleteType};
    match event.payload.as_ref()? {
        Payload::Recall(recall) => Some(recall.server_msg_id.as_str()),
        Payload::Delete(delete) => {
            let hard = delete.delete_type == Some(DeleteType::Hard as i32);
            let global = match delete.scope {
                Some(scope) => scope == DeleteScope::ConversationGlobal as i32,
                None => hard,
            };
            global.then_some(delete.server_msg_id.as_str())
        }
        _ => None,
    }
}

// -----------------------------------------------------------------------------
// ConversationEnsure 消费者（Orchestrator 异步会话创建）
// -----------------------------------------------------------------------------

#[derive(serde::Deserialize, serde::Serialize)]
struct ConversationEnsurePayload {
    #[serde(default)]
    app_id: String,
    conversation_type: i32,
    business_type: String,
    participants: Vec<String>,
    /// 非单聊时与消息 channel_id 一致；单聊应为空（由读路径组装对端）
    #[serde(default)]
    channel_id: String,
}

/// 会话确保事件消费者：消费 conversation.ensure 事件，幂等创建会话
pub struct ConversationEnsureEventConsumer<CR, PR> {
    feed: MqEventFeed,
    handler: ConversationEventHandler<CR, PR>,
}

impl<CR, PR> ConversationEnsureEventConsumer<CR, PR>
where
    CR: ConversationWriteRepository
        + ConversationReadRepository
        + NotificationSettingsWriteRepository,
    PR: PresenceRepository,
{
    pub fn new(
        feed: MqEventFeed,
        command_handler: Arc<ConversationCommandHandler<CR, PR>>,
    ) -> Self {
        Self {
            feed,
            handler: ConversationEventHandler::new(command_handler),
        }
    }

    /// 消费循环，`shutdown` 完成即退出。
    pub async fn run_until(&self, shutdown: impl Future<Output = ()>) -> Result<()> {
        self.feed
            .run_until(shutdown, |payload, transport_app| async move {
                self.handler
                    .handle_conversation_ensure(&payload, transport_app.as_deref())
                    .await
            })
            .await;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
