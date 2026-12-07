//! Staff queries of push delivery decisions in the verified application.

use std::sync::Arc;

use flare_im_core_protocol_grpc::push::push_admin_service_server::PushAdminService;
use flare_im_core_protocol_grpc::push::{AdminQueryPushTraceRequest, AdminQueryPushTraceResponse};
use flare_im_core_service_kit::staff_context::{audit_management_read, management_app_staff};
use flare_im_server_runtime::auth::management::permission::USERS_READ;
use tonic::{Request, Response, Status};

use super::convert::push_trace::{push_trace_query, trace_view};
use crate::application::PushProxyQueryHandler;

#[derive(Clone)]
pub struct PushAdminHandler {
    query_handler: Arc<PushProxyQueryHandler>,
}

impl PushAdminHandler {
    pub fn new(query_handler: Arc<PushProxyQueryHandler>) -> Self {
        Self { query_handler }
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
        let query = push_trace_query(staff.app_id.clone(), &req)?;
        audit_management_read(&staff, "users.push_traces", &req.user_id);
        let reads = self
            .query_handler
            .push_traces(query)
            .await
            .map_err(|_| Status::unavailable("push trace store unavailable"))?;
        Ok(Response::new(AdminQueryPushTraceResponse {
            user_id: req.user_id,
            traces: reads.into_iter().map(trace_view).collect(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::aggregate::push_trace::{PushTraceRead, TraceReadUnavailable};
    use crate::domain::ports::{PushTaskStatusPort, PushTraceReader};

    struct Empty;

    #[async_trait::async_trait]
    impl PushTaskStatusPort for Empty {
        async fn get_task_status(
            &self,
            _: &str,
            _: &str,
        ) -> flare_im_server_runtime::error::Result<Option<String>> {
            Ok(None)
        }
    }

    #[async_trait::async_trait]
    impl PushTraceReader for Empty {
        async fn trace(
            &self,
            _: &str,
            _: &str,
            _: &str,
        ) -> Result<Option<PushTraceRead>, TraceReadUnavailable> {
            Ok(None)
        }
        async fn recent(
            &self,
            _: &str,
            _: &str,
            _: usize,
        ) -> Result<Vec<PushTraceRead>, TraceReadUnavailable> {
            Ok(Vec::new())
        }
    }

    #[tokio::test]
    async fn without_verified_staff_a_query_is_unauthenticated() {
        let handler = PushAdminHandler::new(Arc::new(PushProxyQueryHandler::new(
            Arc::new(Empty),
            Arc::new(Empty),
        )));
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
