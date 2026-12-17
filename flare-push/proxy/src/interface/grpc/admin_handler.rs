//! Staff queries of push delivery decisions and health, and staff test pushes, in the verified
//! application.

use std::sync::Arc;

use flare_im_core_protocol_grpc::push::push_admin_service_server::PushAdminService;
use flare_im_core_protocol_grpc::push::{
    AdminQueryPushHealthRequest, AdminQueryPushHealthResponse, AdminQueryPushTraceRequest,
    AdminQueryPushTraceResponse, AdminSendTestPushRequest, AdminSendTestPushResponse,
};
use flare_im_core_service_kit::staff_context::{
    audit_management_read, audit_management_write, management_app_staff,
};
use flare_im_server_runtime::auth::management::permission::{PUSH_READ, PUSH_WRITE, USERS_READ};
use tonic::{Request, Response, Status};

use super::convert::push_admin::{
    health_response, send_test_push_command, test_push_audit_outcome, test_push_response,
    test_push_status,
};
use super::convert::push_trace::{push_trace_query, trace_view};
use crate::application::queries::PushHealthQuery;
use crate::application::{PushProxyQueryHandler, TestPushHandler};

#[derive(Clone)]
pub struct PushAdminHandler {
    query_handler: Arc<PushProxyQueryHandler>,
    test_push: Arc<TestPushHandler>,
    /// Same refusal as the push service: no test push while broker provenance is not enforced.
    delivery_refusal: Option<Arc<str>>,
}

impl PushAdminHandler {
    pub fn new(
        query_handler: Arc<PushProxyQueryHandler>,
        test_push: Arc<TestPushHandler>,
        delivery_refusal: Option<String>,
    ) -> Self {
        Self {
            query_handler,
            test_push,
            delivery_refusal: delivery_refusal.map(Arc::from),
        }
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

    async fn admin_query_push_health(
        &self,
        request: Request<AdminQueryPushHealthRequest>,
    ) -> Result<Response<AdminQueryPushHealthResponse>, Status> {
        let staff = management_app_staff(&request, PUSH_READ)?;
        audit_management_read(&staff, "push.health", &staff.app_id);
        let providers = self
            .query_handler
            .push_health(PushHealthQuery {
                app_id: staff.app_id.clone(),
            })
            .await
            .map_err(|_| Status::unavailable("push health store unavailable"))?;
        Ok(Response::new(health_response(providers)))
    }

    async fn admin_send_test_push(
        &self,
        request: Request<AdminSendTestPushRequest>,
    ) -> Result<Response<AdminSendTestPushResponse>, Status> {
        let staff = management_app_staff(&request, PUSH_WRITE)?;
        if staff.reason.as_deref().is_none_or(str::is_empty) {
            return Err(Status::permission_denied("audit reason required"));
        }
        let key = request
            .metadata()
            .get("idempotency-key")
            .and_then(|value| value.to_str().ok());
        let command = send_test_push_command(&staff.app_id, key, request.get_ref())?;
        let key = command.idempotency_key.clone();
        let target = match &command.device_id {
            Some(device) => format!("{}/{device}", command.user_id),
            None => command.user_id.clone(),
        };
        if let Some(reason) = &self.delivery_refusal {
            audit_management_write(&staff, "push.tests", &target, &key, "refused");
            return Err(Status::unavailable(reason.to_string()));
        }
        let result = self.test_push.send(&staff.ctx, command).await;
        audit_management_write(
            &staff,
            "push.tests",
            &target,
            &key,
            &test_push_audit_outcome(&result),
        );
        result
            .map(|outcome| Response::new(test_push_response(outcome)))
            .map_err(test_push_status)
    }
}

#[cfg(test)]
mod tests;
