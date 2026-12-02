//! 领域事件命令处理器：将 Event 应用到存储（撤回/编辑/删除/已读/反应/置顶/标记）

use flare_im_core_contracts::Ctx;
use flare_im_core_service_kit::metrics::StorageWriterMetrics;
use flare_im_server_runtime::error::{ErrorCode, FlareError, Result, map_infra_error};
use std::sync::Arc;
use std::time::Instant;
use tracing::instrument;

use crate::application::commands::ProcessEventCommand;
use crate::application::handlers::command::EventApplicationService;
use crate::application::handlers::command::event_handlers;
use crate::domain::aggregate::PersistenceResult;
use crate::domain::{ArchiveStoreRepository, EventStreamRepository};

/// 操作事件与事件流中同一位置上的另一个事件冲突（[`EventApplicationService::process_event`] 的
/// `HttpConflict`）。重试不会改变已有行，不可重试。
pub fn is_operation_conflict(error: &FlareError) -> bool {
    error.code() == Some(ErrorCode::HttpConflict)
}

pub struct MessageOperationCommandHandler<A, E>
where
    A: ArchiveStoreRepository + Send + Sync,
    E: EventStreamRepository + Send + Sync,
{
    event_service: Arc<EventApplicationService<A, E>>,
    metrics: Arc<StorageWriterMetrics>,
}

impl<A, E> MessageOperationCommandHandler<A, E>
where
    A: ArchiveStoreRepository + Send + Sync,
    E: EventStreamRepository + Send + Sync,
{
    pub fn new(
        event_service: Arc<EventApplicationService<A, E>>,
        metrics: Arc<StorageWriterMetrics>,
    ) -> Self {
        Self {
            event_service,
            metrics,
        }
    }

    #[instrument(skip(self))]
    pub async fn handle(
        &self,
        ctx: &Ctx,
        command: ProcessEventCommand,
    ) -> Result<PersistenceResult> {
        let start = Instant::now();
        let event = command.event;

        if let Err(e) = self.event_service.process_event(ctx, &event).await {
            // 同一 seq 上已有另一个事件：保留冲突分类（不可重试），消费者据此直接进死信。
            if is_operation_conflict(&e) {
                self.metrics.record_storage_persist("event", "conflict");
                return Err(e);
            }
            self.metrics.record_storage_persist("event", "error");
            return Err(map_infra_error(
                e,
                ErrorCode::DatabaseError,
                "Database operation failed",
            ));
        }

        let message_id = event_handlers::primary_message_id_for_metrics(&event);

        let duration = start.elapsed();
        self.metrics
            .messages_persisted_duration_seconds
            .observe(duration.as_secs_f64());
        self.metrics
            .messages_persisted_total
            .with_label_values(&["event"])
            .inc();
        self.metrics.record_storage_persist("event", "success");

        Ok(PersistenceResult {
            conversation_id: event.conversation_id,
            message_id,
            timeline: Default::default(),
            deduplicated: false,
        })
    }
}
