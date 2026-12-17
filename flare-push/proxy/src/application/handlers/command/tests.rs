use std::sync::Mutex;

use flare_im_core_contracts::DevicePushToken;
use flare_im_server_runtime::Context;

use super::*;

#[derive(Default)]
struct Recording {
    published: Mutex<Vec<PushSubmission>>,
    saved: Mutex<Vec<(String, String, String)>>,
}

#[async_trait::async_trait]
impl PushEnqueuePort for Recording {
    async fn publish_push(&self, _ctx: &Ctx, push: &PushSubmission) -> Result<()> {
        self.published.lock().unwrap().push(push.clone());
        Ok(())
    }
    async fn publish_device_handoff(&self, _ctx: &Ctx, _handoff: &DeviceHandoff) -> Result<()> {
        Ok(())
    }
}

#[async_trait::async_trait]
impl PushTaskStatusRecorder for Recording {
    async fn save_task_status(&self, app_id: &str, task_id: &str, status: &str) -> Result<()> {
        self.saved
            .lock()
            .unwrap()
            .push((app_id.into(), task_id.into(), status.into()));
        Ok(())
    }
}

struct NoBindings;

#[async_trait::async_trait]
impl DeviceBindingRegistry for NoBindings {
    async fn register(
        &self,
        _: &DevicePushToken,
        _: &str,
        _: i64,
    ) -> std::result::Result<(), BindingError> {
        Err(BindingError::Unavailable)
    }
    async fn revoke(&self, _: &str) -> std::result::Result<(), BindingError> {
        Err(BindingError::Unavailable)
    }
    async fn revoke_bindings(
        &self,
        _: &str,
        _: &crate::domain::aggregate::device_binding::RevocationScope,
        _: i64,
    ) -> std::result::Result<u32, BindingError> {
        Err(BindingError::Unavailable)
    }
    async fn inspect(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: &str,
        _: &str,
    ) -> std::result::Result<BindingView, BindingError> {
        Err(BindingError::Unavailable)
    }
}

struct NoChannels;

#[async_trait::async_trait]
impl PushChannelStatusPort for NoChannels {
    async fn deliverable(&self, _: &str, _: &str) -> bool {
        false
    }
}

fn handler(recording: &Arc<Recording>) -> PushProxyCommandHandler {
    PushProxyCommandHandler::new(
        recording.clone(),
        recording.clone(),
        Arc::new(NoBindings),
        Arc::new(NoChannels),
    )
}

fn submit(kind: PushSubmissionKind) -> SubmitPush {
    SubmitPush {
        kind,
        user_count: 1,
        encoded: vec![1, 2, 3],
    }
}

#[tokio::test]
async fn the_task_id_travels_with_the_submission_and_is_recorded_as_queued() {
    let recording = Arc::new(Recording::default());
    let ctx = Arc::new(Context::with_request_id("req-1").with_app_id("app-1"));
    let task_id = handler(&recording)
        .submit_push(&ctx, submit(PushSubmissionKind::Notification))
        .await
        .unwrap();
    assert!(!task_id.is_empty());
    let published = recording.published.lock().unwrap();
    assert_eq!(published.len(), 1);
    assert_eq!(
        published[0].task_id, task_id,
        "the queued record names the task"
    );
    assert_eq!(
        *recording.saved.lock().unwrap(),
        vec![("app-1".to_string(), task_id, TASK_STATUS_QUEUED.to_string())]
    );
}

#[tokio::test]
async fn capability_packets_keep_no_task_status() {
    let recording = Arc::new(Recording::default());
    let ctx = Arc::new(Context::with_request_id("req-1").with_app_id("app-1"));
    handler(&recording)
        .submit_push(&ctx, submit(PushSubmissionKind::Capability))
        .await
        .unwrap();
    assert_eq!(recording.published.lock().unwrap().len(), 1);
    assert!(recording.saved.lock().unwrap().is_empty());
}
