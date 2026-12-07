//! 设备交接的线上编解码：领域 [`DeviceHandoff`] 与 protobuf `DeviceHandoff` 互转。

use flare_im_core_protocol_grpc_types::common as wire;
use flare_im_server_runtime_base::error::FlareError;
use prost::Message as _;

use crate::domain::device_handoff::{DeviceHandoff, DeviceHandoffCause, DeviceHandoffItem};

impl TryFrom<wire::DeviceHandoff> for DeviceHandoff {
    type Error = FlareError;

    fn try_from(h: wire::DeviceHandoff) -> Result<Self, Self::Error> {
        Ok(Self {
            cause: DeviceHandoffCause::from_wire(h.cause).ok_or_else(|| {
                FlareError::deserialization_error(format!(
                    "DeviceHandoff.cause: unknown value {}",
                    h.cause
                ))
            })?,
            app_id: h.app_id,
            user_id: h.user_id,
            device_id: h.device_id,
            connection_id: h.connection_id,
            gateway_id: h.gateway_id,
            since: h.since,
            occurred_at: h.occurred_at,
            pending: h
                .pending
                .into_iter()
                .map(|i| DeviceHandoffItem {
                    conversation_id: i.conversation_id,
                    seq: i.seq,
                    message_id: i.message_id,
                })
                .collect(),
        })
    }
}

impl From<DeviceHandoff> for wire::DeviceHandoff {
    fn from(h: DeviceHandoff) -> Self {
        Self {
            app_id: h.app_id,
            user_id: h.user_id,
            device_id: h.device_id,
            connection_id: h.connection_id,
            gateway_id: h.gateway_id,
            cause: h.cause.wire(),
            since: h.since,
            occurred_at: h.occurred_at,
            pending: h
                .pending
                .into_iter()
                .map(|i| wire::DeviceHandoffItem {
                    conversation_id: i.conversation_id,
                    seq: i.seq,
                    message_id: i.message_id,
                })
                .collect(),
        }
    }
}

/// 交接 Topic 的记录字节就是 protobuf `DeviceHandoff`，不套信封。
pub fn encode_device_handoff(handoff: &DeviceHandoff) -> Vec<u8> {
    wire::DeviceHandoff::from(handoff.clone()).encode_to_vec()
}

pub fn decode_device_handoff(payload: &[u8]) -> Result<DeviceHandoff, FlareError> {
    let handoff = wire::DeviceHandoff::decode(payload)
        .map_err(|e| FlareError::deserialization_error(format!("decode DeviceHandoff: {e}")))?;
    DeviceHandoff::try_from(handoff)
}
