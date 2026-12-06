//! 离线推送用例：一条任务只对应一台设备，并带着路由定好的处置。
//!
//! 已过期的任务直接确认；没有目标设备或没有处置的任务进死信，绝不退回「发给该用户的全部设备」。
//! 显式配置的 [`OfflinePushExecutor`] 负责投递（默认关闭，不冒充设备送达）；没配投递后端时
//! 有死信就写死信，否则在有界停车场停一下。可重试的失败交给 broker 重投，终态失败写死信。

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use flare_im_core_contracts::Ctx;
use flare_im_core_contracts::domain::push_task::PushTask;
use flare_im_core_service_kit::metrics::PushWorkerMetrics;

use super::push_settlement::{DeadLetterFailed, Settlement};
use super::vendor_trace::{VendorEvent, VendorOutcome, VendorTrace};
use crate::domain::aggregate::offline_delivery::{is_expired, validate_offline_task};
use crate::domain::aggregate::vendor_delivery::vendor_unavailable;
use crate::domain::ports::{OfflineParkingPort, OfflinePushExecutor, PushDeadLetterPort};

/// 一次投递的时限：超时按可重试处理，厂商是否已受理未知。
const DELIVERY_DEADLINE: Duration = Duration::from_secs(30);

type Outcome = Result<Settlement, DeadLetterFailed>;

pub struct OfflinePushCommandHandler {
    dlq: Option<Arc<dyn PushDeadLetterPort>>,
    delivery: Option<Arc<dyn OfflinePushExecutor>>,
    parking: Arc<dyn OfflineParkingPort>,
    metrics: Arc<PushWorkerMetrics>,
    /// 决策链里厂商这一环的写入端：这里只记过期丢弃的任务，其余由投递后端记。
    trace: VendorTrace,
}

impl OfflinePushCommandHandler {
    pub fn new(
        dlq: Option<Arc<dyn PushDeadLetterPort>>,
        delivery: Option<Arc<dyn OfflinePushExecutor>>,
        parking: Arc<dyn OfflineParkingPort>,
        metrics: Arc<PushWorkerMetrics>,
        trace: VendorTrace,
    ) -> Self {
        Self {
            dlq,
            delivery,
            parking,
            metrics,
            trace,
        }
    }

    /// 处理一条离线任务；`payload` 是任务原字节，写死信时原样带上。
    pub async fn handle(&self, ctx: &Ctx, envelope: &PushTask, payload: &[u8]) -> Outcome {
        tracing::trace!(
            trace_id = %ctx.trace_id(),
            user_id = %envelope.user_id,
            device_id = %envelope.device_id,
            app_id = %envelope.app_id,
            message_id = %envelope.message_id,
            conversation_id = %envelope.conversation_id,
            disposition = envelope.disposition.wire(),
            "offline push task received"
        );
        // 过期判定在最前面：一条过了时效的提示无论是什么处置、形状对不对，都不该再打扰用户，
        // 也不值得占一条死信。
        if is_expired(envelope, now_ms()) {
            tracing::debug!(
                user_id = %envelope.user_id,
                device_id = %envelope.device_id,
                message_id = %envelope.message_id,
                expire_at = ?envelope.expire_at,
                "offline push task expired; acking terminal task"
            );
            self.trace
                .record(envelope, VendorEvent::new(None, VendorOutcome::Expired));
            return Ok(Settlement::Ack);
        }
        if let Err(error) = validate_offline_task(envelope) {
            tracing::error!(
                error = %error,
                user_id = %envelope.user_id,
                app_id = %envelope.app_id,
                message_id = %envelope.message_id,
                conversation_id = %envelope.conversation_id,
                "offline push task is malformed; sending to DLQ"
            );
            self.dead_letter(ctx, envelope, payload).await?;
            self.metrics
                .record_offline_redelivery("malformed_task", "dlq_ack");
            return Ok(Settlement::Ack);
        }
        match &self.delivery {
            Some(delivery) => {
                self.deliver(delivery.as_ref(), ctx, envelope, payload)
                    .await
            }
            None => {
                self.handle_unconfigured_backend(ctx, envelope, payload)
                    .await
            }
        }
    }

    async fn deliver(
        &self,
        delivery: &dyn OfflinePushExecutor,
        ctx: &Ctx,
        envelope: &PushTask,
        payload: &[u8],
    ) -> Outcome {
        let outcome = tokio::time::timeout(DELIVERY_DEADLINE, delivery.deliver(ctx, envelope))
            .await
            .unwrap_or_else(|_| {
                Err(vendor_unavailable(
                    "offline delivery deadline; acceptance unknown",
                ))
            });
        match outcome {
            Ok(()) => Ok(Settlement::Ack),
            Err(error) if error.is_retryable() => {
                tracing::warn!(
                    error = %error,
                    user_id = %envelope.user_id,
                    device_id = %envelope.device_id,
                    message_id = %envelope.message_id,
                    "offline push delivery failed with retryable error; nacking"
                );
                Ok(Settlement::Nack)
            }
            Err(error) => {
                tracing::error!(
                    error = %error,
                    user_id = %envelope.user_id,
                    device_id = %envelope.device_id,
                    message_id = %envelope.message_id,
                    "offline push delivery failed with terminal error; sending to DLQ"
                );
                self.dead_letter(ctx, envelope, payload).await?;
                Ok(Settlement::Ack)
            }
        }
    }

    /// 终态任务写进死信。死信写不进去时返回错误，由消费框架按自己的重试预算处理，
    /// 而不是把一条没人看得到的任务悄悄确认掉。
    async fn dead_letter(
        &self,
        ctx: &Ctx,
        envelope: &PushTask,
        payload: &[u8],
    ) -> Result<(), DeadLetterFailed> {
        let Some(dlq) = &self.dlq else {
            return Err(DeadLetterFailed(
                "offline push DLQ publisher is not configured".to_string(),
            ));
        };
        dlq.publish(ctx, Some(&envelope.conversation_id), payload.to_vec())
            .await
            .map_err(|e| DeadLetterFailed(e.to_string()))
    }

    /// 没配投递后端：有死信就写死信，否则在本地有界停车场停一下；两种都确认。
    async fn handle_unconfigured_backend(
        &self,
        ctx: &Ctx,
        envelope: &PushTask,
        payload: &[u8],
    ) -> Outcome {
        tracing::warn!(
            user_id = %envelope.user_id,
            app_id = %envelope.app_id,
            message_id = %envelope.message_id,
            conversation_id = %envelope.conversation_id,
            "offline push delivery backend is not configured; parking or DLQ then acking"
        );
        if self.dlq.is_some() {
            self.dead_letter(ctx, envelope, payload).await?;
            self.metrics
                .record_offline_redelivery("backend_unconfigured", "dlq_ack");
            return Ok(Settlement::Ack);
        }
        if self.parking.park(envelope, payload.len()) {
            self.metrics
                .record_offline_redelivery("backend_unconfigured", "park_ack");
            tracing::debug!(
                parked_len = self.parking.parked(),
                message_id = %envelope.message_id,
                "offline push task parked because delivery backend is not configured"
            );
        } else {
            self.metrics
                .record_offline_redelivery("backend_unconfigured", "parking_full_ack");
            tracing::error!(
                capacity = self.parking.capacity(),
                message_id = %envelope.message_id,
                "offline push parking lot is full; acking to prevent redelivery storm"
            );
        }
        Ok(Settlement::Ack)
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests;
