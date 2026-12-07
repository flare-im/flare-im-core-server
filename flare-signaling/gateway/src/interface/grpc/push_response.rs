//! [`PushReport`] → AccessGateway 推送应答。

use flare_im_core_protocol_grpc::access_gateway::{
    PushAckResponse, PushNotificationResponse, PushResponse, PushResult, UserPushResult,
};
use prost_types::Timestamp;

use crate::application::handlers::{PushReport, UserPushReport};

/// 推送应答里的时间只精确到秒。
fn push_result(report: &PushReport, pushed: i32, offline: i32) -> PushResult {
    PushResult {
        pushed_device_count: pushed,
        offline_pending_count: offline,
        window_id: report.window_id.clone(),
        at: Some(Timestamp {
            seconds: report.at_ms.div_euclid(1000),
            nanos: 0,
        }),
    }
}

fn user_results(report: &PushReport) -> Vec<UserPushResult> {
    report
        .user_results
        .iter()
        .map(|user: &UserPushReport| UserPushResult {
            user_id: user.user_id.clone(),
            result: Some(push_result(
                report,
                user.pushed_device_count,
                user.offline_pending_count,
            )),
        })
        .collect()
}

fn total(report: &PushReport) -> PushResult {
    push_result(
        report,
        report.pushed_device_count,
        report.offline_pending_count,
    )
}

impl From<PushReport> for PushResponse {
    fn from(report: PushReport) -> Self {
        Self {
            result: Some(total(&report)),
            user_results: user_results(&report),
        }
    }
}

impl From<PushReport> for PushAckResponse {
    fn from(report: PushReport) -> Self {
        Self {
            result: Some(total(&report)),
            user_results: user_results(&report),
        }
    }
}

impl From<PushReport> for PushNotificationResponse {
    fn from(report: PushReport) -> Self {
        Self {
            result: Some(total(&report)),
            user_results: user_results(&report),
            notification_id: None,
        }
    }
}
