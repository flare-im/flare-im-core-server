//! 到期刷新与推迟提示。
use super::*;

impl PushRouterHandler {
    /// 到期循环领出的一项：尾部刷新、推迟到期的提示，或群会话的波次。
    ///
    /// `ctx` 是这一项所属应用的服务身份上下文。下游暂时不可用时报错，这一项就此丢掉：
    /// 闸门与波次是软状态，通知暂时显示旧的内容或计数、或这一批没有提示，打开应用时同步纠正。
    pub async fn handle_notify_due(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        claim: DueClaim,
    ) -> Result<()> {
        let app_id = self.request_app_id(ctx)?;
        if app_id != claim.app_id() {
            return Err(ErrorBuilder::new(
                ErrorCode::PermissionDenied,
                "due entry app does not match routing context",
            )
            .build_error());
        }
        // 领取时已经判定到期。实例之间时钟有偏差时按到期时刻算，不让它再被推迟一轮。
        let now_ms = now_millis().max(claim.due_ms());
        let entry = match claim {
            DueClaim::Wave(wave) => {
                self.emit_due_wave(ctx, &wave, now_ms).await;
                return Ok(());
            }
            DueClaim::Slot(entry) => entry,
        };
        let Some(gate) = self.notify_gate.as_ref() else {
            return Ok(());
        };
        match entry.kind {
            DueKind::Tail => self.emit_tail(ctx, gate, &entry, now_ms).await,
            DueKind::Delay => self.emit_delayed(ctx, gate, &entry, now_ms).await,
        }
    }

    /// 尾部刷新：静默替换会话通知，显示最新一条与正确的条数。
    async fn emit_tail(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        gate: &NotifyGate,
        entry: &DueEntry,
        now_ms: i64,
    ) -> Result<()> {
        let device = &entry.key.device;
        let profile = self.gate_device_profile(ctx, device).await;
        let signals = self.gate_device_signals(ctx, gate, device).await;
        let Some(verdict) = gate
            .tail_due(now_ms, entry, signals, profile.tracks_badge())
            .await
        else {
            gate.record_due(DueKind::Tail, "nothing");
            return Ok(());
        };
        let count = match verdict.action {
            DueAction::Tail { count } => count,
            DueAction::Defer { .. } => {
                gate.record_due(DueKind::Tail, "rescheduled");
                return Ok(());
            }
            DueAction::Nothing => {
                gate.record_due(DueKind::Tail, "nothing");
                return Ok(());
            }
        };
        let conversation = slot_conversation(&entry.key);
        let conversation_id = conversation.as_ref();
        let latest = &verdict.side.latest;
        // 读不回来（还没落库、已被撤回）也照样发：通知的条数要对，文案用通用的。
        let message = self
            .gate_message(ctx, conversation_id, latest.seq, &device.user_id)
            .await
            .unwrap_or_else(|| placeholder(conversation_id, latest));
        let message_id = if latest.message_id.is_empty() {
            format!("tail:{conversation_id}:{}", latest.seq)
        } else {
            latest.message_id.clone()
        };
        let push_payload = self.codec.encode_message(&MessagePushRequest {
            user_ids: vec![device.user_id.clone()],
            messages: vec![message],
            options: None,
        });
        let headers = HashMap::new();
        let spec = OfflineTaskSpec {
            app_id: &device.app_id,
            user_id: &device.user_id,
            conversation_id,
            message_id: &message_id,
            alert_message_id: &message_id,
            priority: GATED_TASK_PRIORITY,
            expire_at: None,
            push_payload: &push_payload,
            headers: &headers,
            payload_kind: PushTaskPayloadKind::Message,
            alert_class: alert_class_of(latest.alert_class),
            conversation_seq: latest.seq,
        };
        let (preview, user) = self
            .gate_preferences(ctx, gate, &device.app_id, &device.user_id)
            .await;
        // 尾部刷新记在它展示的最新一条消息的决策链上：吞并的那几条到这里才更新到设备上。
        let tail_key = trace_key(&message_id, conversation_id, latest.seq);
        let tail_count = count.to_string();
        self.trace_entry(
            &device.app_id,
            &device.user_id,
            &tail_key,
            conversation_id,
            &device.device_id,
            TraceStage::Gate,
            &[("result", "quiet"), ("count", tail_count.as_str())],
        );
        // 尾部刷新只把通知改成最新的内容与条数，不响铃：走群通道，不挤占单聊。
        let mut task = pending(
            &spec,
            &device.device_id,
            now_ms,
            TaskShape {
                disposition: PushDisposition::Quiet,
                count,
                preview,
                badge: verdict.badge.filter(|_| profile.tracks_badge()),
            },
            OfflineLane::Group,
            &tail_key,
        );
        task.set_switches(user);
        self.publish_gated(ctx, task).await?;
        gate.record_due(DueKind::Tail, "emitted");
        Ok(())
    }

    /// 推迟到期：期间在别处读过就已经取消了；设备回过前台、或此刻由链路负责提示，也不再推。
    /// 其余这一批按条数进闸门。
    async fn emit_delayed(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        gate: &NotifyGate,
        entry: &DueEntry,
        now_ms: i64,
    ) -> Result<()> {
        let Some(alert) = gate.take_delayed(entry).await else {
            gate.record_due(DueKind::Delay, "nothing");
            return Ok(());
        };
        let device = &entry.key.device;
        let signals = self.gate_device_signals(ctx, gate, device).await;
        if signals.active_at_ms > alert.created_ms {
            gate.record_due(DueKind::Delay, "cancelled");
            return Ok(());
        }
        if let Ok(reachability) = self
            .load_reachability(ctx, std::slice::from_ref(&device.user_id))
            .await
            && reachability
                .get(&device.user_id)
                .is_some_and(|reach| reach.is_live(&device.device_id))
        {
            gate.record_due(DueKind::Delay, "cancelled");
            return Ok(());
        }
        let profile = self.gate_device_profile(ctx, device).await;
        let admission = gate
            .admit(
                now_ms,
                &AdmitRequest {
                    key: entry.key.clone(),
                    kind: alert.kind,
                    tier: alert.tier,
                    times: alert.count,
                    message: alert.latest.clone(),
                    signals,
                    badge: profile.tracks_badge().then_some(BadgeChange::Get),
                },
            )
            .await;
        let conversation = slot_conversation(&entry.key);
        let conversation_id = conversation.as_ref();
        let message = self
            .gate_message(ctx, conversation_id, alert.latest.seq, &device.user_id)
            .await
            .unwrap_or_else(|| placeholder(conversation_id, &alert.latest));
        let message_id = if alert.latest.message_id.is_empty() {
            format!("delay:{conversation_id}:{}", alert.latest.seq)
        } else {
            alert.latest.message_id.clone()
        };
        let push_payload = self.codec.encode_message(&MessagePushRequest {
            user_ids: vec![device.user_id.clone()],
            messages: vec![message],
            options: None,
        });
        let headers = HashMap::new();
        let spec = OfflineTaskSpec {
            app_id: &device.app_id,
            user_id: &device.user_id,
            conversation_id,
            message_id: &message_id,
            alert_message_id: &message_id,
            priority: GATED_TASK_PRIORITY,
            expire_at: None,
            push_payload: &push_payload,
            headers: &headers,
            payload_kind: PushTaskPayloadKind::Message,
            alert_class: alert_class_of(alert.latest.alert_class),
            conversation_seq: alert.latest.seq,
        };
        let (preview, user) = self
            .gate_preferences(ctx, gate, &device.app_id, &device.user_id)
            .await;
        // 推迟到期的这一批记在其中最新一条的决策链上（推迟时的决策也记在那里）。
        let delayed_key = trace_key(&message_id, conversation_id, alert.latest.seq);
        self.trace_admission(
            &device.app_id,
            &device.user_id,
            &delayed_key,
            conversation_id,
            &device.device_id,
            &admission,
        );
        for mut task in admitted_tasks(
            &spec,
            &device.device_id,
            now_ms,
            admission,
            preview,
            profile.tracks_badge(),
            OfflineLane::of_delayed(alert.kind, alert.tier),
            &delayed_key,
        ) {
            task.set_switches(user);
            self.publish_gated(ctx, task).await?;
        }
        gate.record_due(DueKind::Delay, "emitted");
        Ok(())
    }
}

/// 槽位所属的会话。收件箱按消息分槽位（见 `push_policy::alert_scope`），会话就是该用户的收件箱。
// shortcut: 收件箱不落库，推迟到期时读不回通知，只能发通用文案、不带 route；要保留就得把展示内容存进槽位。
fn slot_conversation(key: &GateSlotKey) -> std::borrow::Cow<'_, str> {
    use flare_im_core_contracts::constants::user_inbox::{
        is_user_inbox_conversation_id, user_inbox_conversation_id,
    };
    if is_user_inbox_conversation_id(&key.conversation_id) {
        std::borrow::Cow::Owned(user_inbox_conversation_id(&key.device.user_id))
    } else {
        std::borrow::Cow::Borrowed(&key.conversation_id)
    }
}
