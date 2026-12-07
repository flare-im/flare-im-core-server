//! 员工查推送决策链：请求 → 查询，决策链读模型 → wire。

use flare_im_core_contracts::push_trace::trace_key;
use flare_im_core_protocol_grpc::push::{
    AdminQueryPushTraceRequest, PushTraceEntryView, PushTraceView,
};
use tonic::Status;

use crate::application::queries::{PushTraceLookup, PushTraceQuery};
use crate::domain::aggregate::push_trace::PushTraceRead;

/// 不给 `limit` 时列最近多少条消息。
const DEFAULT_TRACE_LIMIT: u32 = 20;
/// 一次至多列多少条消息。
const MAX_TRACE_LIMIT: u32 = 50;
/// 按消息查时消息 ID 的长度上限（也接受「会话#seq」形式的键）。
const MAX_TRACE_KEY_LEN: usize = 256;

/// 查询。`app_id` 取自已验证的员工上下文。
pub(in crate::interface::grpc) fn push_trace_query(
    app_id: String,
    req: &AdminQueryPushTraceRequest,
) -> Result<PushTraceQuery, Status> {
    require_admin_user_id(&req.user_id)?;
    let limit = trace_limit(req.limit)?;
    let lookup = match requested_trace_key(req.message_id.as_deref())? {
        Some(trace_key) => PushTraceLookup::Message(trace_key),
        None => PushTraceLookup::Recent(limit),
    };
    Ok(PushTraceQuery {
        app_id,
        user_id: req.user_id.clone(),
        lookup,
    })
}

fn require_admin_user_id(user_id: &str) -> Result<(), Status> {
    if user_id.trim().is_empty() || user_id.trim() != user_id {
        return Err(Status::invalid_argument("user_id required"));
    }
    Ok(())
}

/// 列最近的消息时的条数：0 取缺省，超过上限的收到上限。
fn trace_limit(limit: Option<u32>) -> Result<u32, Status> {
    match limit {
        Some(0) => Err(Status::invalid_argument("limit must be at least 1")),
        Some(limit) => Ok(limit.min(MAX_TRACE_LIMIT)),
        None => Ok(DEFAULT_TRACE_LIMIT),
    }
}

/// 按消息查时的键。空白算没给；过长或带控制字符的拒绝。
fn requested_trace_key(message_id: Option<&str>) -> Result<Option<String>, Status> {
    let Some(message_id) = message_id.map(str::trim).filter(|id| !id.is_empty()) else {
        return Ok(None);
    };
    if message_id.len() > MAX_TRACE_KEY_LEN || message_id.chars().any(char::is_control) {
        return Err(Status::invalid_argument("message_id is invalid"));
    }
    Ok(Some(trace_key(message_id, "", 0)))
}

pub(in crate::interface::grpc) fn trace_view(read: PushTraceRead) -> PushTraceView {
    PushTraceView {
        conversation_id: read.conversation_id().to_string(),
        trace_key: read.trace_key,
        first_at_ms: read.first_at_ms,
        entries: read
            .entries
            .into_iter()
            .map(|entry| PushTraceEntryView {
                at_ms: entry.at_ms,
                stage: entry.stage.as_str().to_string(),
                device_id: entry.device_id,
                fields: entry.fields.into_iter().collect(),
            })
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flare_im_core_contracts::push_trace::{PushTraceEntry, TraceStage};

    #[test]
    fn the_limit_defaults_to_twenty_and_stops_at_fifty() {
        assert_eq!(trace_limit(None).unwrap(), 20);
        assert!(trace_limit(Some(0)).is_err());
        assert_eq!(trace_limit(Some(7)).unwrap(), 7);
        assert_eq!(trace_limit(Some(50)).unwrap(), 50);
        assert_eq!(trace_limit(Some(500)).unwrap(), 50);
    }

    #[test]
    fn a_message_id_names_one_trace_and_blank_means_recent() {
        assert_eq!(requested_trace_key(None).unwrap(), None);
        assert_eq!(requested_trace_key(Some("  ")).unwrap(), None);
        assert_eq!(
            requested_trace_key(Some(" m-9 ")).unwrap().as_deref(),
            Some("m-9")
        );
        assert_eq!(
            requested_trace_key(Some("c-1#123")).unwrap().as_deref(),
            Some("c-1#123"),
            "没有消息 ID 的链按「会话#seq」查"
        );
        assert!(requested_trace_key(Some("m\n9")).is_err());
        assert!(requested_trace_key(Some("m".repeat(257).as_str())).is_err());
    }

    #[test]
    fn user_ids_must_be_given_without_surrounding_blanks() {
        assert!(require_admin_user_id("u-1").is_ok());
        for bad in ["", "  ", " u-1"] {
            assert_eq!(
                require_admin_user_id(bad).unwrap_err().code(),
                tonic::Code::InvalidArgument
            );
        }
    }

    #[test]
    fn a_read_becomes_a_view_with_the_first_conversation() {
        let read = PushTraceRead {
            trace_key: "m-9".into(),
            first_at_ms: 10,
            entries: vec![
                PushTraceEntry::new(10, TraceStage::Route, "d-1")
                    .with_conversation("c-1")
                    .with("state", "parked"),
                PushTraceEntry::new(20, TraceStage::Receipt, "d-1").with_conversation("c-1"),
            ],
        };
        let view = trace_view(read);
        assert_eq!(view.trace_key, "m-9");
        assert_eq!(view.conversation_id, "c-1");
        assert_eq!(view.first_at_ms, 10);
        assert_eq!(view.entries.len(), 2);
        assert_eq!(view.entries[0].stage, "route");
        assert_eq!(
            view.entries[0].fields.get("state").map(String::as_str),
            Some("parked")
        );
        assert_eq!(view.entries[1].stage, "receipt");
    }
}
