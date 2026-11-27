use flare_proto::Message;
use flare_proto::common::Event;

/// 从快照条目的会话水位中取全局水位（多会话取 max last_conversation_seq）。
pub fn snapshot_global_seq(last_conversation_seqs: impl IntoIterator<Item = u64>) -> i64 {
    last_conversation_seqs
        .into_iter()
        .map(|seq| seq as i64)
        .max()
        .unwrap_or(0)
}

pub fn max_seq_from_proto_messages(messages: &[Message]) -> i64 {
    messages
        .iter()
        .map(|m| m.conversation_seq as i64)
        .max()
        .unwrap_or(0)
}

/// 事件列表最大会话 seq（`Event.conversation_seq`）。
pub fn max_seq_from_events(events: &[Event]) -> i64 {
    events
        .iter()
        .map(|e| e.conversation_seq as i64)
        .max()
        .unwrap_or(0)
}
