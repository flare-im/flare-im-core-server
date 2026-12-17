//! 员工查投递健康、发测试推送：请求 → 命令，读模型与结果 → wire，失败 → 带类型化原因的状态。

use flare_im_core_contracts::push_health::{HealthCounts, ProviderHealth};
use flare_im_core_protocol_grpc::push::{
    AdminQueryPushHealthResponse, AdminSendTestPushRequest, AdminSendTestPushResponse,
    PushHealthCounts, PushProviderHealth, TestPushResult as TestPushResultView,
};
use flare_im_server_runtime::gateway::errors::GatewayError;
use prost::Message as _;
use tonic::{Code, Status};

use crate::application::commands::SendTestPush;
use crate::domain::aggregate::test_push::{TestPushError, TestPushOutcome};

/// 用户 ID 与设备 ID 的长度上限。
const MAX_ID_LEN: usize = 128;
/// 幂等键的长度上限（网关已经限过，这里只防御）。
const MAX_IDEMPOTENCY_KEY_LEN: usize = 128;

/// 限频与没有绑定的类型化原因（网关只放行大写的原因码）。
pub(in crate::interface::grpc) const REASON_RATE_LIMITED: &str = "PUSH_TEST_RATE_LIMITED";
pub(in crate::interface::grpc) const REASON_NO_BINDING: &str = "PUSH_TEST_NO_BINDING";

fn valid_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_ID_LEN
        && value.trim() == value
        && !value.chars().any(char::is_control)
}

/// 命令。`app_id` 取自已验证的员工上下文；设备 ID 去掉空白后为空算没给。
pub(in crate::interface::grpc) fn send_test_push_command(
    app_id: &str,
    idempotency_key: Option<&str>,
    req: &AdminSendTestPushRequest,
) -> Result<SendTestPush, Status> {
    let idempotency_key = idempotency_key
        .filter(|key| !key.is_empty() && key.len() <= MAX_IDEMPOTENCY_KEY_LEN)
        .ok_or_else(|| Status::invalid_argument("idempotency key required"))?;
    if !valid_id(&req.user_id) {
        return Err(Status::invalid_argument("user_id is invalid"));
    }
    let device_id = req
        .device_id
        .as_deref()
        .map(str::trim)
        .filter(|device| !device.is_empty())
        .map(str::to_string);
    if device_id.as_deref().is_some_and(|device| !valid_id(device)) {
        return Err(Status::invalid_argument("device_id is invalid"));
    }
    let normalized = AdminSendTestPushRequest {
        user_id: req.user_id.clone(),
        device_id: device_id.clone(),
    };
    Ok(SendTestPush {
        app_id: app_id.to_string(),
        user_id: req.user_id.clone(),
        device_id,
        idempotency_key: idempotency_key.to_string(),
        encoded: normalized.encode_to_vec(),
    })
}

fn counts(counts: HealthCounts) -> PushHealthCounts {
    PushHealthCounts {
        success: counts.success,
        failure: counts.failure,
        dead_tokens: counts.dead_tokens,
    }
}

pub(in crate::interface::grpc) fn health_response(
    providers: Vec<ProviderHealth>,
) -> AdminQueryPushHealthResponse {
    AdminQueryPushHealthResponse {
        providers: providers
            .into_iter()
            .map(|health| PushProviderHealth {
                provider: health.provider,
                last_hour: Some(counts(health.last_hour)),
                last_day: Some(counts(health.last_day)),
                last_error_code: health.last_error_code.unwrap_or_default(),
                last_error_at_ms: health.last_error_at_ms.unwrap_or_default(),
            })
            .collect(),
    }
}

pub(in crate::interface::grpc) fn test_push_response(
    outcome: TestPushOutcome,
) -> AdminSendTestPushResponse {
    AdminSendTestPushResponse {
        results: outcome
            .results
            .into_iter()
            .map(|result| TestPushResultView {
                device_id: result.device_id,
                provider: result.provider,
                outcome: result.outcome,
                code: result.code,
            })
            .collect(),
        pending: outcome.pending,
    }
}

/// 审计里记的结果：只有计数与状态。
pub(in crate::interface::grpc) fn test_push_audit_outcome(
    result: &Result<TestPushOutcome, TestPushError>,
) -> String {
    match result {
        Ok(outcome) => format!(
            "results={} pending={}",
            outcome.results.len(),
            outcome.pending
        ),
        Err(TestPushError::RateLimited) => "rate_limited".to_string(),
        Err(TestPushError::NoBinding) => "no_binding".to_string(),
        Err(TestPushError::Unavailable) => "unavailable".to_string(),
    }
}

pub(in crate::interface::grpc) fn test_push_status(error: TestPushError) -> Status {
    match error {
        TestPushError::RateLimited => GatewayError::rpc_status(
            Code::ResourceExhausted,
            REASON_RATE_LIMITED,
            "test push rate limited",
        ),
        TestPushError::NoBinding => GatewayError::rpc_status(
            Code::NotFound,
            REASON_NO_BINDING,
            "no push binding for this user",
        ),
        TestPushError::Unavailable => Status::unavailable("push delivery unavailable"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(user_id: &str, device_id: Option<&str>) -> AdminSendTestPushRequest {
        AdminSendTestPushRequest {
            user_id: user_id.into(),
            device_id: device_id.map(str::to_string),
        }
    }

    #[test]
    fn a_command_is_normalized_and_validated() {
        let command =
            send_test_push_command("app-1", Some("idem-1"), &request("u-1", Some(" d-1 ")))
                .unwrap();
        assert_eq!(command.app_id, "app-1");
        assert_eq!(command.device_id.as_deref(), Some("d-1"));
        let encoded = AdminSendTestPushRequest::decode(command.encoded.as_slice()).unwrap();
        assert_eq!(encoded.device_id.as_deref(), Some("d-1"));

        let blank = send_test_push_command("app-1", Some("idem-1"), &request("u-1", Some("  ")));
        assert_eq!(blank.unwrap().device_id, None);

        let long = "x".repeat(129);
        for (key, req) in [
            (None, request("u-1", None)),
            (Some(""), request("u-1", None)),
            (Some("idem"), request("", None)),
            (Some("idem"), request(" u-1", None)),
            (Some("idem"), request(&long, None)),
            (Some("idem"), request("u-1", Some(&long))),
            (Some("idem"), request("u-1", Some("d\u{7}"))),
        ] {
            let status = send_test_push_command("app-1", key, &req).unwrap_err();
            assert_eq!(status.code(), Code::InvalidArgument, "{key:?} {req:?}");
        }
    }

    #[test]
    fn refusals_carry_typed_reasons_that_the_gateway_keeps() {
        for (error, http, reason) in [
            (TestPushError::RateLimited, 429, REASON_RATE_LIMITED),
            (TestPushError::NoBinding, 404, REASON_NO_BINDING),
        ] {
            let translated = GatewayError::from_rpc(test_push_status(error));
            assert_eq!(translated.status.as_u16(), http);
            assert_eq!(translated.reason, reason);
        }
        assert_eq!(
            test_push_status(TestPushError::Unavailable).code(),
            Code::Unavailable
        );
    }

    #[test]
    fn health_rows_keep_zero_counts_and_an_empty_last_error() {
        let response = health_response(vec![ProviderHealth {
            provider: "fcm".into(),
            ..Default::default()
        }]);
        let row = &response.providers[0];
        assert_eq!(row.provider, "fcm");
        assert_eq!(row.last_hour, Some(PushHealthCounts::default()));
        assert!(row.last_error_code.is_empty());
        assert_eq!(row.last_error_at_ms, 0);
    }
}
