//! 员工测试推送的规划：给信封里唯一一个用户的每条推送绑定（或只给点名的设备）各发一条离线任务。
//!
//! 不看在线与否、不读通知偏好、不过防打扰闸门：测试的是厂商通道本身。任务带
//! [`TEST_TASK_HEADER`]，push-worker 据此用固定文案、不记用量；过期时间短，测试结果过时了就不发。

use super::*;
use crate::domain::aggregate::TestPushTarget;
use flare_im_core_contracts::domain::push_task::{AlertClass, TEST_TASK_HEADER};

/// 测试任务的有效期：Push Proxy 最多等 8 秒，任务在队列里留得再久也没人看结果了。
const TEST_TASK_TTL_MS: i64 = 60_000;

impl PushRouterHandler {
    pub(super) async fn plan_test_push(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        app_id: &str,
        envelope: PushEnvelope,
        target: TestPushTarget,
    ) -> Result<()> {
        let invalid = |message: &str| {
            Err(ErrorBuilder::new(ErrorCode::InvalidParameter, message).build_error())
        };
        let [user_id] = envelope.target_user_ids.as_slice() else {
            return invalid("a test push targets exactly one user");
        };
        let Some(content) = envelope.content.as_ref() else {
            return invalid("push envelope payload missing");
        };
        let bound = self
            .device_bindings
            .bound_devices_fresh(ctx, app_id, user_id)
            .await?;
        let mut headers = envelope.headers.clone();
        headers.insert(TEST_TASK_HEADER.to_string(), "1".to_string());
        let now = now_millis();
        let spec = OfflineTaskSpec {
            app_id,
            user_id,
            conversation_id: "",
            message_id: &content.message_id,
            alert_message_id: &content.message_id,
            priority: envelope.priority,
            expire_at: Some(now + TEST_TASK_TTL_MS),
            push_payload: &content.gateway_request,
            headers: &headers,
            payload_kind: content.kind,
            alert_class: AlertClass::Normal,
            conversation_seq: 0,
        };
        let tasks = bound
            .iter()
            .filter(|device| target.device_ids.is_empty() || target.device_ids.contains(device))
            .map(|device_id| {
                let task = offline_task(&spec, device_id, now);
                PendingPushTask {
                    user_id: user_id.clone(),
                    trace: Some(trace::TaskTrace::of(&task, "", &content.message_id)),
                    disposition: task.disposition,
                    task,
                    online: false,
                    lane: OfflineLane::Direct,
                }
            })
            .collect();
        self.publish_pending_tasks(ctx, tasks).await
    }
}
