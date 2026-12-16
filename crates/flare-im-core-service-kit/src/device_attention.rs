//! A user's attentive devices on Redis `{namespace}:attention` (the namespace of the gateway kick
//! channel `{namespace}:kick`). Online publishes one after a device of the user reports its state or
//! logs out: the devices that are `ACTIVE` and `ATTENTIVE` right now. Every signaling gateway tells
//! each of that user's connections on its node whether another device of the user is attentive,
//! as `DEVICE_STATE_ACK` with an unspecified state. Best effort: a missed one is corrected by the
//! next report or logout of any device of the user.
use serde::{Deserialize, Serialize};

/// A signal larger than this is ignored by subscribers.
pub const MAX_DEVICE_ATTENTION_BYTES: usize = 4096;

/// The attention channel of a token store namespace.
pub fn attention_channel(namespace: &str) -> String {
    format!("{namespace}:attention")
}

/// The attention channel next to a kick channel (`{namespace}:kick`).
pub fn attention_channel_of_kick(kick_channel: &str) -> String {
    attention_channel(kick_channel.strip_suffix(":kick").unwrap_or(kick_channel))
}

/// The devices of one user that are `ACTIVE` and `ATTENTIVE`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeviceAttention {
    pub app_id: String,
    pub user_id: String,
    pub attentive_devices: Vec<String>,
}

impl DeviceAttention {
    /// Whether a device other than `device_id` is attentive.
    pub fn others_attentive(&self, device_id: &str) -> bool {
        self.attentive_devices
            .iter()
            .any(|device| device != device_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_channel_shares_the_kick_namespace() {
        assert_eq!(attention_channel("flare:token"), "flare:token:attention");
        assert_eq!(
            attention_channel_of_kick("flare:token:kick"),
            "flare:token:attention"
        );
    }

    #[test]
    fn a_device_does_not_count_itself() {
        let signal = DeviceAttention {
            app_id: "acme".into(),
            user_id: "u1".into(),
            attentive_devices: vec!["desk".into()],
        };
        assert!(!signal.others_attentive("desk"));
        assert!(signal.others_attentive("phone"));
        let nobody = DeviceAttention {
            attentive_devices: Vec::new(),
            ..signal
        };
        assert!(!nobody.others_attentive("phone"));
    }
}
