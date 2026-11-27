//! 消息到同步条目：按 seq 连续性组页（冷启动尾页、回填、连续页）。

use super::*;

pub(super) fn message_to_sync_item(message: &Message) -> Result<SyncItem, FlareError> {
    let skip_reason = message
        .attributes
        .get("__sync_skip")
        .cloned()
        .unwrap_or_default();
    if !skip_reason.trim().is_empty() {
        return Ok(SyncItem {
            conversation_seq: message.conversation_seq,
            created_at: message.created_at,
            payload: SyncItemPayload::Skip {
                reason: skip_reason,
            },
        });
    }

    Ok(SyncItem {
        conversation_seq: message.conversation_seq,
        created_at: message.created_at,
        payload: SyncItemPayload::Message(message.clone()),
    })
}

pub(super) struct ContiguousSyncPage {
    pub(super) items: Vec<SyncItem>,
    pub(super) max_seq: u64,
    pub(super) next_cursor: String,
    pub(super) has_more: bool,
}

impl ContiguousSyncPage {
    pub(super) fn into_page(self, conversation_id: String) -> ConversationMessagesPage {
        ConversationMessagesPage {
            conversation_id,
            items: self.items,
            max_conversation_seq: self.max_seq,
            next_cursor: self.next_cursor,
            has_more: self.has_more,
        }
    }
}

pub(super) fn cold_start_tail_after_seq(
    requested_after_seq: u64,
    cursor: &str,
    remote_max_seq: i64,
    limit: i32,
) -> Option<u64> {
    if requested_after_seq != 0 || !cursor.trim().is_empty() {
        return None;
    }
    let limit = limit.max(1) as u64;
    let remote_max_seq = remote_max_seq.max(0) as u64;
    if remote_max_seq <= limit {
        return None;
    }
    Some(remote_max_seq.saturating_sub(limit))
}

pub(super) fn build_backfill_sync_items(
    messages: Vec<Message>,
    has_more: bool,
) -> Result<ContiguousSyncPage, FlareError> {
    let mut items = Vec::with_capacity(messages.len());
    for message in messages {
        items.push(message_to_sync_item(&message)?);
    }
    // 回溯分页由客户端驱动（下一页 before = 本地已加载的最小 seq），无需服务端续拉游标。
    Ok(ContiguousSyncPage {
        items,
        max_seq: 0,
        next_cursor: String::new(),
        has_more,
    })
}

pub(super) fn build_tail_sync_items(
    messages: Vec<Message>,
    remote_max_seq: u64,
) -> Result<ContiguousSyncPage, FlareError> {
    let mut items = Vec::with_capacity(messages.len());
    let mut max_message_seq = 0_u64;
    let mut last_real_message_id = String::new();
    for message in messages {
        max_message_seq = max_message_seq.max(message.conversation_seq);
        last_real_message_id = message.server_id.clone();
        items.push(message_to_sync_item(&message)?);
    }

    let max_seq = remote_max_seq.max(max_message_seq);
    let next_cursor = if max_seq > 0 {
        if last_real_message_id.is_empty() {
            format!("seq:{max_seq}")
        } else {
            format!("seq:{max_seq}:{last_real_message_id}")
        }
    } else {
        String::new()
    };

    Ok(ContiguousSyncPage {
        items,
        max_seq,
        next_cursor,
        has_more: false,
    })
}

pub(super) fn build_contiguous_sync_items(
    conversation_id: &str,
    after_seq: u64,
    limit: usize,
    messages: Vec<Message>,
    remote_max_seq: u64,
) -> Result<ContiguousSyncPage, FlareError> {
    let limit = limit.max(1);
    let max_message_seq = messages
        .iter()
        .map(|message| message.conversation_seq)
        .max()
        .unwrap_or(after_seq);
    let authoritative_max_seq = remote_max_seq.max(max_message_seq).max(after_seq);
    if authoritative_max_seq <= after_seq {
        return Ok(ContiguousSyncPage {
            items: Vec::new(),
            max_seq: after_seq,
            next_cursor: String::new(),
            has_more: false,
        });
    }

    let page_end_seq = authoritative_max_seq.min(after_seq.saturating_add(limit as u64));
    let mut message_by_seq = BTreeMap::new();
    for message in messages {
        if message.conversation_seq <= after_seq || message.conversation_seq > page_end_seq {
            continue;
        }
        let seq = message.conversation_seq;
        if message_by_seq.insert(seq, message).is_some() {
            warn!(
                conversation_id = %conversation_id,
                seq,
                "duplicate message seq found while building sync page; latest row kept"
            );
        }
    }

    let mut items = Vec::with_capacity((page_end_seq - after_seq) as usize);
    let mut last_real_message_id = String::new();
    let mut missing_count = 0_u64;
    let mut first_missing_seq = 0_u64;
    let mut last_missing_seq = 0_u64;
    for seq in (after_seq + 1)..=page_end_seq {
        if let Some(message) = message_by_seq.remove(&seq) {
            last_real_message_id = message.server_id.clone();
            items.push(message_to_sync_item(&message)?);
        } else {
            missing_count += 1;
            if first_missing_seq == 0 {
                first_missing_seq = seq;
            }
            last_missing_seq = seq;
            items.push(SyncItem {
                conversation_seq: seq,
                created_at: 0,
                payload: SyncItemPayload::Tombstone {
                    tombstone_id: format!("{conversation_id}:{seq}"),
                    reason: Some("storage_missing_committed_seq".to_string()),
                },
            });
        }
    }
    if missing_count > 0 {
        warn!(
            conversation_id = %conversation_id,
            after_seq,
            page_end_seq,
            remote_max_seq = authoritative_max_seq,
            missing_count,
            first_missing_seq,
            last_missing_seq,
            "message rows missing inside committed seq range; emitted tombstones to keep sync cursor continuous"
        );
    }

    let next_cursor = if page_end_seq > after_seq {
        if last_real_message_id.is_empty() {
            format!("seq:{page_end_seq}")
        } else {
            format!("seq:{page_end_seq}:{last_real_message_id}")
        }
    } else {
        String::new()
    };

    Ok(ContiguousSyncPage {
        items,
        max_seq: page_end_seq,
        next_cursor,
        has_more: page_end_seq < authoritative_max_seq,
    })
}
