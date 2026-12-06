//! 在线推送用例：一条任务按载荷类型交给 [`GatewayPushExecutor`]。一批任务里同应用、同收件人、
//! 同选项的消息任务合并成一次推送，ACK 并发推，其余依次推。暂时性失败交给 broker 重投，
//! 终态失败把任务原字节写进死信后确认。

use std::collections::{HashMap, HashSet, hash_map::Entry};
use std::sync::Arc;

use flare_im_core_contracts::Ctx;
use flare_im_core_contracts::domain::push_task::{PushTask, PushTaskPayloadKind};
use flare_im_server_runtime::FlareError;
use futures::{StreamExt, stream};

use super::GatewayPushExecutor;
use super::push_settlement::{DeadLetterFailed, Settlement};
use crate::domain::aggregate::{MessagePush, OnlinePush, PushOptionsBlob};
use crate::domain::ports::PushDeadLetterPort;

const MESSAGE_GROUP_FANOUT_CONCURRENCY: usize = 64;
const ACK_FANOUT_CONCURRENCY: usize = 64;

/// 一条在线推送任务：上下文、broker 已重投的次数、任务原字节（写死信用）、任务与解出来的投递。
pub struct OnlineTask {
    pub ctx: Ctx,
    pub retry_count: u32,
    pub payload: Vec<u8>,
    pub task: PushTask,
    /// 载荷解不开时是终态错误：照常走死信。
    pub push: Result<OnlinePush, FlareError>,
}

pub struct OnlinePushCommandHandler {
    gateway_push: Arc<GatewayPushExecutor>,
    dlq: Arc<dyn PushDeadLetterPort>,
}

#[derive(Hash, Eq, PartialEq)]
struct MessageBatchKey {
    app_id: String,
    user_ids: Vec<String>,
    options: PushOptionsBlob,
}

struct MessageBatchGroup {
    push: MessagePush,
    positions: Vec<usize>,
}

type Outcome = Result<Settlement, DeadLetterFailed>;

impl OnlinePushCommandHandler {
    pub fn new(gateway_push: Arc<GatewayPushExecutor>, dlq: Arc<dyn PushDeadLetterPort>) -> Self {
        Self { gateway_push, dlq }
    }

    /// 一条任务。
    pub async fn handle(&self, entry: OnlineTask) -> Outcome {
        tracing::trace!(
            user_id = %entry.task.user_id,
            app_id = %entry.task.app_id,
            message_id = %entry.task.message_id,
            conversation_id = %entry.task.conversation_id,
            payload_kind = ?entry.task.payload_kind,
            "Processing PushTask"
        );
        let result = self.route(&entry).await;
        self.settle(&entry, result).await
    }

    /// 一批任务，结论与输入一一对应。任何一条写死信失败时整批返回错误。
    pub async fn handle_batch(
        &self,
        entries: Vec<OnlineTask>,
    ) -> Result<Vec<Settlement>, DeadLetterFailed> {
        let mut results = vec![Settlement::Nack; entries.len()];
        let (groups, grouped) = build_message_groups(&entries);
        for (positions, settlement) in self.fanout_groups(&entries, groups).await {
            let settlement = settlement?;
            for position in positions {
                results[position] = settlement;
            }
        }
        let acks = ack_entry_positions(&entries, &grouped);
        let mut done: HashSet<usize> = grouped;
        for (position, settlement) in self.fanout_singles(&entries, acks).await {
            results[position] = settlement?;
            done.insert(position);
        }
        for (position, entry) in entries.iter().enumerate() {
            if done.contains(&position) {
                continue;
            }
            let result = self.route(entry).await;
            results[position] = self.settle(entry, result).await?;
        }
        Ok(results)
    }

    async fn fanout_groups(
        &self,
        entries: &[OnlineTask],
        groups: HashMap<MessageBatchKey, MessageBatchGroup>,
    ) -> Vec<(Vec<usize>, Outcome)> {
        stream::iter(groups.into_values())
            .map(|group| async move {
                let members = group
                    .positions
                    .iter()
                    .map(|position| &entries[*position])
                    .collect::<Vec<_>>();
                // The first entry's context is used for the whole group.
                let result = self
                    .gateway_push
                    .push_message(&members[0].ctx, group.push)
                    .await;
                let settlement = self.settle_group(&members, result).await;
                (group.positions, settlement)
            })
            .buffer_unordered(MESSAGE_GROUP_FANOUT_CONCURRENCY)
            .collect()
            .await
    }

    async fn fanout_singles(
        &self,
        entries: &[OnlineTask],
        positions: Vec<usize>,
    ) -> Vec<(usize, Outcome)> {
        stream::iter(positions)
            .map(|position| async move {
                let entry = &entries[position];
                let result = self.route(entry).await;
                (position, self.settle(entry, result).await)
            })
            .buffer_unordered(ACK_FANOUT_CONCURRENCY)
            .collect()
            .await
    }

    async fn route(&self, entry: &OnlineTask) -> Result<(), FlareError> {
        let ctx = &entry.ctx;
        match entry.push.clone()? {
            OnlinePush::Message { push, .. } => self.gateway_push.push_message(ctx, push).await,
            OnlinePush::Event(push) => self.gateway_push.push_event(ctx, push).await,
            OnlinePush::Direct(push) => {
                self.gateway_push
                    .push_direct(ctx, &entry.task.user_id, push)
                    .await
            }
            OnlinePush::Capability(push) => self.gateway_push.push_capability(ctx, push).await,
        }
    }

    async fn settle(&self, entry: &OnlineTask, result: Result<(), FlareError>) -> Outcome {
        let task = &entry.task;
        match result {
            Ok(()) => {
                note_redelivered_success(entry);
                Ok(Settlement::Ack)
            }
            Err(e) if e.is_retryable() => {
                tracing::warn!(
                    error = %e,
                    user_id = %task.user_id,
                    message_id = %task.message_id,
                    "Push failed with retryable error, nacking for broker redelivery"
                );
                Ok(Settlement::Nack)
            }
            Err(e) => {
                tracing::error!(
                    error = %e,
                    user_id = %task.user_id,
                    message_id = %task.message_id,
                    "Push failed with non-retryable error, sending to DLQ"
                );
                self.dead_letter(entry).await?;
                Ok(Settlement::Ack)
            }
        }
    }

    async fn settle_group(
        &self,
        entries: &[&OnlineTask],
        result: Result<(), FlareError>,
    ) -> Outcome {
        let first = &entries[0].task;
        match result {
            Ok(()) => {
                entries
                    .iter()
                    .for_each(|entry| note_redelivered_success(entry));
                Ok(Settlement::Ack)
            }
            Err(e) if e.is_retryable() => {
                tracing::warn!(
                    error = %e,
                    user_id = %first.user_id,
                    batch_size = entries.len(),
                    "Batched push failed with retryable error, nacking for broker redelivery"
                );
                Ok(Settlement::Nack)
            }
            Err(e) => {
                tracing::error!(
                    error = %e,
                    user_id = %first.user_id,
                    batch_size = entries.len(),
                    "Batched push failed with non-retryable error, sending entries to DLQ"
                );
                for entry in entries {
                    self.dead_letter(entry).await?;
                }
                Ok(Settlement::Ack)
            }
        }
    }

    async fn dead_letter(&self, entry: &OnlineTask) -> Result<(), DeadLetterFailed> {
        self.dlq
            .publish(
                &entry.ctx,
                Some(&entry.task.conversation_id),
                entry.payload.clone(),
            )
            .await
            .map_err(|e| DeadLetterFailed(e.to_string()))
    }
}

/// 被 NAK 过的推送（`retry_count > 0`）这次送达时记一行 INFO：broker 重投到重启后的网关
/// 实例上成功了。以前只看得出它没进 DLQ。
fn note_redelivered_success(entry: &OnlineTask) {
    if entry.retry_count > 0 {
        tracing::info!(
            retry_count = entry.retry_count,
            user_id = %entry.task.user_id,
            message_id = %entry.task.message_id,
            "Push delivered after broker redelivery"
        );
    }
}

/// 同应用、同收件人、同选项的消息任务合并成一组，消息按到达顺序；返回分组与进了组的位置。
fn build_message_groups(
    entries: &[OnlineTask],
) -> (HashMap<MessageBatchKey, MessageBatchGroup>, HashSet<usize>) {
    let mut groups = HashMap::<MessageBatchKey, MessageBatchGroup>::new();
    let mut grouped = HashSet::<usize>::new();
    for (position, entry) in entries.iter().enumerate() {
        let Some(key) = message_batch_key(entry) else {
            continue;
        };
        let Ok(OnlinePush::Message { push, .. }) = &entry.push else {
            continue;
        };
        match groups.entry(key) {
            Entry::Occupied(mut occupied) => {
                let group = occupied.get_mut();
                group.push.messages.extend(push.messages.iter().cloned());
                group.positions.push(position);
            }
            Entry::Vacant(vacant) => {
                vacant.insert(MessageBatchGroup {
                    push: push.clone(),
                    positions: vec![position],
                });
            }
        }
        grouped.insert(position);
    }
    (groups, grouped)
}

/// 能合并的消息任务的分组键。不同应用的同一用户即使选项与收件人都一样也绝不合并：
/// 整组用第一条的上下文推送。
fn message_batch_key(entry: &OnlineTask) -> Option<MessageBatchKey> {
    if entry.task.payload_kind != PushTaskPayloadKind::Message {
        return None;
    }
    let app_id = entry.task.app_id.as_str();
    if app_id.is_empty() || app_id.trim() != app_id {
        return None;
    }
    let Ok(OnlinePush::Message { recipients, push }) = &entry.push else {
        return None;
    };
    let user_ids = if entry.task.user_id.trim().is_empty() {
        recipients
            .iter()
            .filter(|user_id| !user_id.trim().is_empty())
            .cloned()
            .collect::<Vec<_>>()
    } else {
        vec![entry.task.user_id.clone()]
    };
    (!user_ids.is_empty()).then(|| MessageBatchKey {
        app_id: app_id.to_string(),
        user_ids,
        options: push.options.clone(),
    })
}

fn ack_entry_positions(entries: &[OnlineTask], grouped: &HashSet<usize>) -> Vec<usize> {
    entries
        .iter()
        .enumerate()
        .filter_map(|(position, entry)| {
            (!grouped.contains(&position) && entry.task.payload_kind == PushTaskPayloadKind::Ack)
                .then_some(position)
        })
        .collect()
}

#[cfg(test)]
mod tests;
