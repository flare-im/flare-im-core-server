use std::sync::atomic::{AtomicUsize, Ordering};

use flare_im_core_contracts::domain::push_task::{PushDisposition, PushTaskPayloadKind};
use flare_im_server_runtime::FlareError;
use flare_im_server_runtime::context::Context;

use super::*;
use crate::infrastructure::adapters::offline_parking_memory::OfflineParkingLot;

/// 路由发出的任务形状：一台目标设备、一个处置。
fn task_envelope() -> PushTask {
    PushTask {
        user_id: "user-1".to_string(),
        message_id: "msg-1".to_string(),
        conversation_id: "conv-1".to_string(),
        app_id: "app-a".to_string(),
        priority: 5,
        payload_kind: PushTaskPayloadKind::Message,
        device_id: "device-1".to_string(),
        disposition: PushDisposition::Loud,
        ..Default::default()
    }
}

fn ctx() -> Ctx {
    Arc::new(
        Context::root()
            .with_app_id("app-a")
            .with_user_id("user-1")
            .with_trace_id("trace-offline-test"),
    )
}

#[derive(Default)]
struct RecordingExecutor {
    delivered: AtomicUsize,
}

#[async_trait::async_trait]
impl OfflinePushExecutor for RecordingExecutor {
    async fn deliver(&self, _ctx: &Ctx, _envelope: &PushTask) -> Result<(), FlareError> {
        self.delivered.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// 没接死信发布器的用例：走到死信那一步会以 [`DeadLetterFailed`] 返回。
fn handler(
    delivery: Option<Arc<RecordingExecutor>>,
) -> (OfflinePushCommandHandler, Arc<OfflineParkingLot>) {
    let parking = Arc::new(OfflineParkingLot::new(4096));
    let handler = OfflinePushCommandHandler::new(
        None,
        delivery.map(|delivery| delivery as Arc<dyn OfflinePushExecutor>),
        parking.clone(),
        Arc::new(PushWorkerMetrics::new()),
        VendorTrace::disabled(),
    );
    (handler, parking)
}

async fn handle(handler: &OfflinePushCommandHandler, envelope: &PushTask) -> Outcome {
    handler.handle(&ctx(), envelope, b"task").await
}

#[tokio::test]
async fn valid_offline_task_is_parked_without_delivery_backend() {
    let (handler, parking) = handler(None);
    assert_eq!(
        handle(&handler, &task_envelope()).await,
        Ok(Settlement::Ack)
    );
    assert_eq!(parking.parked(), 1);
}

#[tokio::test]
async fn valid_offline_task_goes_through_delivery_backend() {
    let delivery = Arc::new(RecordingExecutor::default());
    let (handler, parking) = handler(Some(delivery.clone()));
    assert_eq!(
        handle(&handler, &task_envelope()).await,
        Ok(Settlement::Ack)
    );
    assert_eq!(delivery.delivered.load(Ordering::SeqCst), 1);
    assert_eq!(parking.parked(), 0);
}

/// 没有目标设备或没有处置的任务不可执行：进死信，不交给投递后端——
/// 交出去就只能退回「发给该用户的全部设备」，那正是按设备规划要消除的行为。
#[tokio::test]
async fn task_without_device_or_disposition_goes_to_dlq_not_to_delivery() {
    for malformed in [
        PushTask {
            device_id: String::new(),
            ..task_envelope()
        },
        PushTask {
            device_id: "  ".to_string(),
            ..task_envelope()
        },
        PushTask {
            disposition: PushDisposition::Unspecified,
            ..task_envelope()
        },
    ] {
        let delivery = Arc::new(RecordingExecutor::default());
        let (handler, parking) = handler(Some(delivery.clone()));
        assert!(handle(&handler, &malformed).await.is_err());
        assert_eq!(delivery.delivered.load(Ordering::SeqCst), 0);
        assert_eq!(parking.parked(), 0);
    }

    // 没配投递后端时同样先看形状：不可执行的任务不会被当成正常任务停泊。
    let (handler, parking) = handler(None);
    let malformed = PushTask {
        device_id: String::new(),
        ..task_envelope()
    };
    assert!(handle(&handler, &malformed).await.is_err());
    assert_eq!(parking.parked(), 0);
}

/// 过期任务不论处置一律确认丢弃：过了时效的提示再发出去只是打扰，重投也不会变得有用。
#[tokio::test]
async fn expired_task_of_any_disposition_is_acked_without_delivery() {
    for disposition in [
        PushDisposition::Loud,
        PushDisposition::Quiet,
        PushDisposition::Clear,
        PushDisposition::BadgeOnly,
        PushDisposition::RecallReplace,
        PushDisposition::Digest,
    ] {
        let delivery = Arc::new(RecordingExecutor::default());
        let (handler, _) = handler(Some(delivery.clone()));
        let expired = PushTask {
            disposition,
            badge: Some(3),
            expire_at: Some(1),
            ..task_envelope()
        };
        assert_eq!(handle(&handler, &expired).await, Ok(Settlement::Ack));
        assert_eq!(
            delivery.delivered.load(Ordering::SeqCst),
            0,
            "{disposition:?}"
        );

        // 同一条任务没过期时照常交给投递后端。
        let live = PushTask {
            expire_at: Some(i64::MAX),
            ..expired
        };
        assert_eq!(handle(&handler, &live).await, Ok(Settlement::Ack));
        assert_eq!(
            delivery.delivered.load(Ordering::SeqCst),
            1,
            "{disposition:?}"
        );
    }

    // 已过期又不可执行的任务只确认，不占死信。
    let delivery = Arc::new(RecordingExecutor::default());
    let (handler, _) = handler(Some(delivery.clone()));
    let expired_malformed = PushTask {
        device_id: String::new(),
        expire_at: Some(1),
        ..task_envelope()
    };
    assert_eq!(
        handle(&handler, &expired_malformed).await,
        Ok(Settlement::Ack)
    );
    assert_eq!(delivery.delivered.load(Ordering::SeqCst), 0);
}
