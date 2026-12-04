//! Staff queries of push delivery decisions in the verified application.

use std::sync::Arc;

use flare_grpc_proto::push::push_admin_service_server::PushAdminService;
use flare_grpc_proto::push::{
    AdminQueryPushTraceRequest, AdminQueryPushTraceResponse, PushTraceEntryView, PushTraceView,
};
use flare_im_core_contracts::push_trace::trace_key;
use flare_im_core_service_kit::staff_context::{audit_management_read, management_app_staff};
use flare_im_server_runtime::auth::management::permission::USERS_READ;
use tonic::{Request, Response, Status};

use crate::infrastructure::adapters::{PushTraceRead, PushTraceStore};

/// 不给 `limit` 时列最近多少条消息。
const DEFAULT_TRACE_LIMIT: u32 = 20;
/// 一次至多列多少条消息。
const MAX_TRACE_LIMIT: u32 = 50;
/// 按消息查时消息 ID 的长度上限（也接受「会话#seq」形式的键）。
const MAX_TRACE_KEY_LEN: usize = 256;

#[derive(Clone)]
pub struct PushAdminHandler {
    store: Option<Arc<PushTraceStore>>,
}

impl PushAdminHandler {
    pub fn new(store: Option<Arc<PushTraceStore>>) -> Self {
        Self { store }
    }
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

fn trace_view(read: PushTraceRead) -> PushTraceView {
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

#[tonic::async_trait]
impl PushAdminService for PushAdminHandler {
    async fn admin_query_push_trace(
        &self,
        request: Request<AdminQueryPushTraceRequest>,
    ) -> Result<Response<AdminQueryPushTraceResponse>, Status> {
        let staff = management_app_staff(&request, USERS_READ)?;
        let req = request.into_inner();
        require_admin_user_id(&req.user_id)?;
        let limit = trace_limit(req.limit)?;
        let trace_key = requested_trace_key(req.message_id.as_deref())?;
        audit_management_read(&staff, "users.push_traces", &req.user_id);
        let store = self
            .store
            .as_ref()
            .ok_or_else(|| Status::unavailable("push trace store unavailable"))?;
        let reads = match trace_key {
            Some(trace_key) => store
                .trace(&staff.app_id, &req.user_id, &trace_key)
                .await
                .map_err(|_| Status::unavailable("push trace store unavailable"))?
                .into_iter()
                .collect(),
            None => store
                .recent(&staff.app_id, &req.user_id, limit as usize)
                .await
                .map_err(|_| Status::unavailable("push trace store unavailable"))?,
        };
        Ok(Response::new(AdminQueryPushTraceResponse {
            user_id: req.user_id,
            traces: reads.into_iter().map(trace_view).collect(),
        }))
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

    #[tokio::test]
    async fn without_verified_staff_a_query_is_unauthenticated() {
        let handler = PushAdminHandler::new(None);
        let status = handler
            .admin_query_push_trace(Request::new(AdminQueryPushTraceRequest {
                user_id: "u-1".into(),
                message_id: None,
                limit: None,
            }))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::Unauthenticated);
    }
}
