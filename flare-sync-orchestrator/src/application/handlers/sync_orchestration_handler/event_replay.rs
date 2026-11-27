//! 事件回放：按类型过滤，检测并修复 seq 缺口。

use super::*;

pub(super) fn filter_events_by_types(
    events: &mut Vec<flare_proto::common::Event>,
    allowed: &[i32],
) {
    if allowed.is_empty() {
        return;
    }
    let set: HashSet<i32> = allowed.iter().copied().collect();
    events.retain(|e| set.contains(&e.r#type));
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct EventReplayGap {
    pub(super) expected_seq: u64,
    pub(super) observed_seq: u64,
}

pub(super) fn detect_event_replay_gap(
    after_seq: u64,
    events: &[flare_proto::common::Event],
) -> Option<EventReplayGap> {
    let mut expected_seq = after_seq.saturating_add(1);
    for event in events {
        let observed_seq = event.conversation_seq;
        if observed_seq <= after_seq || observed_seq < expected_seq {
            continue;
        }
        if observed_seq > expected_seq {
            return Some(EventReplayGap {
                expected_seq,
                observed_seq,
            });
        }
        expected_seq = expected_seq.saturating_add(1);
    }
    None
}

pub(super) fn event_replay_gap_repair_context(
    conversation_id: &str,
    after_seq: u64,
    server_replay_max_seq: u64,
    gap: EventReplayGap,
) -> (SyncSessionHints, SyncStaleContext) {
    let mut localization_params = HashMap::new();
    localization_params.insert("expected_seq".to_string(), gap.expected_seq.to_string());
    localization_params.insert("observed_seq".to_string(), gap.observed_seq.to_string());

    (
        SyncSessionHints {
            recovery_hint: SyncRecoveryHint::ResyncConversation as i32,
            localization_key: "sync.events.gap_detected".to_string(),
            localization_params,
            server_replay_max_conversation_seq: server_replay_max_seq,
            ..Default::default()
        },
        SyncStaleContext {
            conversation_id: conversation_id.to_string(),
            client_reported_conversation_seq: after_seq,
            server_earliest_available_conversation_seq: gap.observed_seq,
            recommended_action: SyncRecoveryHint::ResyncConversation as i32,
        },
    )
}
