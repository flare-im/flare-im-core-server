//! 聚合与值对象：设备可达、防打扰闸门、群会话波次、推送信封，以及提示规则的输入换算。

mod device_reachability;
mod gate_override;
mod notify_gate;
pub mod notify_inputs;
mod notify_wave;
mod offline_lane;
mod push_envelope;
mod push_request;

pub use device_reachability::{LinkState, UserReachability};
pub use gate_override::GateOverride;
pub use notify_gate::{
    AppNotifyPolicy, BadgeBase, BadgeChange, BadgeValue, DelayedAlert, DeviceProfile, DeviceRecord,
    DeviceSignals, DueClaim, DueEntry, DueKind, GateDevice, GateSlotKey, GateSnapshot,
    GateStoreOrigin, NotifyPolicy, SlotMessage, SlotRecord, SlotSide, kind_code, kind_of_code,
    raw_version, tier_code, tier_of_code,
};
pub use notify_wave::{
    Arrived, DEFAULT_ALL_MENTION_INTERVAL_MS, MentionAll, WAVE_LADDER_MS, WaveArrival, WaveBatch,
    WaveDue, WaveDueOutcome, WaveKey, WaveMessage, WaveState, WaveTrigger, wave_interval_ms,
    wave_state_ttl_ms,
};
pub use offline_lane::OfflineLane;
pub use push_envelope::{
    EventDeliveryMode, PushEnvelope, PushEnvelopeContent, PushTargetType, TestPushTarget,
};
pub use push_request::{EventPushRequest, MessagePushRequest, PushOptions};
