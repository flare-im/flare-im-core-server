//! 同一批用户的通知设置与按通道发布。
use super::*;
use flare_im_core_contracts::Ctx;
use flare_im_notify_rules::UserPrefs;

impl PushRouterHandler {
    pub fn with_settings(mut self, settings: Arc<dyn UserNotifySettingsRepository>) -> Self {
        self.settings = Some(settings);
        self
    }

    /// 这批用户的用户级通知设置。读不到的用户（以及读取失败时的全部用户）用默认值。
    pub(super) async fn user_prefs(
        &self,
        ctx: &Ctx,
        app_id: &str,
        user_ids: &[String],
    ) -> HashMap<String, UserPrefs> {
        let Some(settings) = self.settings.as_ref() else {
            return HashMap::new();
        };
        match settings.settings_for(ctx, app_id, user_ids).await {
            Ok(prefs) => prefs,
            Err(error) => {
                tracing::warn!(
                    error = %error,
                    users = user_ids.len(),
                    "user notification settings unavailable; using defaults"
                );
                HashMap::new()
            }
        }
    }

    /// 关闭合并与预算时仍需读取用户开关。闸门路径已复用决策时的快照。
    pub(super) async fn apply_ungated_switches(
        &self,
        ctx: &Ctx,
        tasks: &mut [PendingPushTask],
    ) -> Result<()> {
        if self.notify_gate.is_some() || self.settings.is_none() {
            return Ok(());
        }
        let users: Vec<_> = tasks
            .iter()
            .filter(|task| !task.online)
            .map(|task| task.user_id.clone())
            .collect();
        if users.is_empty() {
            return Ok(());
        }
        let prefs = self
            .user_prefs(ctx, self.request_app_id(ctx)?, &users)
            .await;
        for task in tasks.iter_mut().filter(|task| !task.online) {
            task.set_switches(prefs.get(&task.user_id).copied().unwrap_or_default());
        }
        Ok(())
    }

    /// 并发发出一批任务：在线任务进在线主题，离线任务进各自优先级通道的主题。任何一条失败整批报错
    /// （已经发出的那些靠幂等键在重投时去重）。
    pub(super) async fn publish_pending_tasks(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        mut tasks: Vec<PendingPushTask>,
    ) -> Result<()> {
        self.apply_ungated_switches(ctx, &mut tasks).await?;
        let publisher = self.publisher.clone();
        let metrics = self.metrics.clone();
        let results = stream::iter(tasks)
            .map(|task| {
                let publisher = publisher.clone();
                let metrics = metrics.clone();
                let traced = task
                    .trace
                    .clone()
                    .map(|trace| (trace, task.user_id.clone(), task.disposition, task.lane));
                async move {
                    if task.online {
                        publisher
                            .publish_online_task(ctx, Some(task.user_id.as_str()), task.task)
                            .await
                            .map(|()| None)
                            .map_err(|e| {
                                map_infra_error(
                                    e,
                                    ErrorCode::ServiceUnavailable,
                                    "Failed to publish online push task",
                                )
                            })
                    } else {
                        publisher
                            .publish_offline_task(
                                ctx,
                                task.lane,
                                Some(task.user_id.as_str()),
                                task.task,
                            )
                            .await
                            .map_err(|e| {
                                map_infra_error(
                                    e,
                                    ErrorCode::ServiceUnavailable,
                                    "Failed to publish offline push task",
                                )
                            })?;
                        if let Some(metrics) = &metrics {
                            metrics.record_offline_task(disposition_label(task.disposition));
                            metrics.record_offline_lane(task.lane.label());
                        }
                        // 决策链在收齐之后再记：并发的发布块里不借用 `self`，Future 才能跨线程。
                        Ok(traced)
                    }
                }
            })
            .buffer_unordered(PUSH_TASK_PUBLISH_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;

        let mut failure = None;
        for result in results {
            match result {
                Ok(Some((trace, user_id, disposition, lane))) => {
                    self.trace_task(&user_id, &trace, disposition, lane);
                }
                Ok(None) => {}
                Err(error) => {
                    failure.get_or_insert(error);
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }
}
