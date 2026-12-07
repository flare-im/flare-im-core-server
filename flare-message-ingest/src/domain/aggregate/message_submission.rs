use flare_im_core_contracts::app::normalize_app_id;
use flare_im_core_contracts::timeline::TimelineMetadata;
use flare_im_core_contracts::timestamp::current_millis;
use flare_im_core_message_pipeline::ConversationType;
use flare_im_core_protocol_grpc_types::common::Message;
use flare_im_server_runtime::error::{ErrorCode, Result};
use flare_im_server_runtime::flare_err;
use uuid::Uuid;

use crate::domain::aggregate::MessageProfile;

/// Message attributes only Core writes: the plugin card shared layer (`pluginSharedStateJson`,
/// `pluginSharedStateVersion`, `pluginSharedEntity`) and the unbound-copy mark Storage Reader sets
/// (`pluginCardUnbound`). Removed from the attributes and extensions of every submitted message: a
/// preset version would hold back every later state of the card, and only Core says which card is
/// bound to its entity. The server edit clock is reserved here as well.
pub const SERVER_OWNED_ATTRIBUTES: &[&str] = &[
    "pluginSharedStateJson",
    "pluginSharedStateVersion",
    "pluginSharedEntity",
    "pluginCardUnbound",
    "lastEditEventSeq",
    "serverEdit",
    "serverReactions",
];

#[derive(Clone, Debug)]
pub struct MessageDefaults {
    pub default_business_type: String,
    pub default_conversation_type: ConversationType,
    pub default_sender_type: String,
    pub default_app_id: Option<String>,
}

#[derive(Clone, Debug)]
pub struct MessageSubmission {
    pub message: Message,
    pub message_id: String,
    pub timeline: TimelineMetadata,
}

impl MessageSubmission {
    /// 从 common.Message 准备提交
    ///
    /// # 处理逻辑
    /// 1. 填充默认值（server_id, client_msg_id, conversation_type, status, source）
    /// 2. 推断消息类型（MessageProfile）
    /// 3. 设置时间戳和 timeline 元数据
    pub fn prepare(mut request: Message, defaults: &MessageDefaults) -> Result<Self> {
        if request.conversation_id.is_empty() {
            return Err(flare_err!(
                ErrorCode::BadRequest,
                "conversation_id is required"
            ));
        }
        if request.sender_id.is_empty() {
            return Err(flare_err!(ErrorCode::BadRequest, "sender_id is required"));
        }

        let client_provided_server_id = if !request.server_id.is_empty() {
            Some(request.server_id.clone())
        } else {
            None
        };
        request.server_id = Uuid::new_v4().to_string();

        if let Some(old_server_id) = client_provided_server_id {
            request
                .extensions
                .insert("original_server_id".to_string(), old_server_id.into_bytes());
        }

        if request.client_msg_id.is_empty() {
            request.client_msg_id = request.server_id.clone();
        }

        if request.source == 0 {
            request.source = match defaults.default_sender_type.as_str() {
                "user" => 1,
                "system" => 2,
                "bot" => 3,
                "admin" => 4,
                _ => 1,
            };
        }
        if request.conversation_type == 0 {
            request.conversation_type = defaults.default_conversation_type.as_int();
        }
        if request.status == 0 {
            request.status = 1;
        }

        // The shared layer of a plugin card is written by Core only (Storage Reader projects
        // `message_plugin_states` under these keys); a sender cannot preset it on its message.
        for key in SERVER_OWNED_ATTRIBUTES {
            request.attributes.remove(*key);
            request.extensions.remove(*key);
        }

        // Ordering is server-authoritative. Client-provided sequence hints must not leak into
        // pre-allocation stages; `MessageIngestService::allocate_seq_for_submission` assigns the
        // durable conversation sequence after ensure/decorate succeeds.
        request.conversation_seq = 0;
        request.last_edit_seq = 0;
        request.reaction_states.clear();
        request.message_seq = None;

        let _profile = MessageProfile::ensure(&mut request);

        // 客户端声称的发出时刻先留存到 timeline.emit_ts，随后由服务端时间接管 created_at。
        //
        // created_at 曾经**原样存客户端时钟**（只在客户端没给时才填服务端时间）。
        // 后果有二：
        //   1. 客户端时钟错了，错误时间戳就直接进服务端库（实测有客户端慢 34 秒），
        //      跨客户端按时间戳排序不可靠；
        //   2. 服务端排查不能信这一列——拿它算服务端耗时会得出荒谬值。
        // 客户端的原始声称并没有丢，仍在 timeline.emit_ts 里，需要时可对照。
        let emit_ts = (request.created_at > 0).then_some(request.created_at);
        let ingestion_ts = current_millis();
        request.created_at = ingestion_ts;
        let timeline = TimelineMetadata {
            emit_ts,
            ingestion_ts,
            ..TimelineMetadata::default()
        };

        let _ = defaults.default_app_id.as_ref().map(normalize_app_id);

        let message_id = request.server_id.clone();
        Ok(Self {
            message: request,
            message_id,
            timeline,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn defaults() -> MessageDefaults {
        MessageDefaults {
            default_business_type: "im".to_string(),
            default_conversation_type: ConversationType::Group,
            default_sender_type: "user".to_string(),
            default_app_id: Some("app-1".to_string()),
        }
    }

    /// 插件卡片的共享层只由 Core 写：发送方在 attributes 里预置的同名键在提交时去掉。
    #[test]
    fn a_sender_cannot_preset_the_plugin_shared_layer() {
        let submission = MessageSubmission::prepare(
            Message {
                conversation_id: "conv-1".to_string(),
                sender_id: "user-1".to_string(),
                attributes: [
                    ("pluginSharedStateJson", r#"{"counts":[999]}"#),
                    ("pluginSharedStateVersion", "9223372036854775807"),
                    ("pluginSharedEntity", "poll-1"),
                    ("pluginCardUnbound", "false"),
                    ("kept", "yes"),
                ]
                .into_iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
                extensions: [
                    ("pluginSharedStateVersion", b"9223372036854775807".to_vec()),
                    ("pluginSharedEntity", b"poll-1".to_vec()),
                    ("pluginCardUnbound", b"false".to_vec()),
                    ("kept", b"yes".to_vec()),
                ]
                .into_iter()
                .map(|(k, v)| (k.to_string(), v))
                .collect(),
                ..Default::default()
            },
            &defaults(),
        )
        .expect("prepare");
        assert_eq!(submission.message.attributes.len(), 1);
        assert_eq!(submission.message.attributes["kept"], "yes");
        assert_eq!(submission.message.extensions.len(), 1);
        assert_eq!(submission.message.extensions["kept"], b"yes".to_vec());
    }

    /// created_at 必须由服务端接管，客户端声称的时刻退到 timeline.emit_ts。
    ///
    /// 这一列曾经原样存客户端时钟：客户端时钟错了，错误时间戳就直接进服务端库
    /// （实测有客户端慢 34 秒），跨客户端按时间戳排序不可靠，服务端排查也不能信它。
    #[test]
    fn server_time_wins_over_client_clock_but_client_claim_is_kept() {
        // 一个明显偏掉的客户端时钟：比真实时间慢一整天
        let bogus_client_ts = current_millis() - 86_400_000;
        let before = current_millis();
        let submission = MessageSubmission::prepare(
            Message {
                conversation_id: "conv-1".to_string(),
                sender_id: "user-1".to_string(),
                created_at: bogus_client_ts,
                ..Default::default()
            },
            &defaults(),
        )
        .expect("prepare");
        let after = current_millis();

        assert!(
            submission.message.created_at >= before && submission.message.created_at <= after,
            "created_at 必须是服务端此刻的时间，实际 {}",
            submission.message.created_at
        );
        assert_eq!(
            submission.timeline.emit_ts,
            Some(bogus_client_ts),
            "客户端声称的发出时刻不能丢，要留在 emit_ts 里"
        );
    }

    #[test]
    fn prepare_submission_clears_client_sequence_until_server_allocation() {
        let submission = MessageSubmission::prepare(
            Message {
                conversation_id: "conv-1".to_string(),
                sender_id: "user-1".to_string(),
                conversation_seq: 99,
                last_edit_seq: 999,
                reaction_states: vec![
                    flare_im_core_protocol_grpc_types::common::MessageReactionState {
                        user_id: "fake".into(),
                        emoji: "👍".into(),
                        event_seq: 999,
                        active: true,
                    },
                ],
                attributes: [
                    ("lastEditEventSeq".into(), "999".into()),
                    ("serverEdit".into(), "{\"eventSeq\":999}".into()),
                    ("serverReactions".into(), "[]".into()),
                ]
                .into(),
                extensions: [
                    ("lastEditEventSeq".into(), b"999".to_vec()),
                    ("serverEdit".into(), b"{\"eventSeq\":999}".to_vec()),
                    ("serverReactions".into(), b"[]".to_vec()),
                ]
                .into(),
                message_seq: Some(88),
                ..Default::default()
            },
            &defaults(),
        )
        .expect("prepare");

        assert_eq!(
            submission.message.conversation_seq, 0,
            "prepare must leave conversation_seq unassigned until server allocation"
        );
        assert_eq!(submission.message.message_seq, None);
        assert_eq!(submission.message.last_edit_seq, 0);
        assert!(submission.message.reaction_states.is_empty());
        for key in ["lastEditEventSeq", "serverEdit", "serverReactions"] {
            assert!(!submission.message.attributes.contains_key(key));
            assert!(!submission.message.extensions.contains_key(key));
        }
    }
}
