//! 推送入队与设备交接：请求体校验，转成入队命令。

use std::collections::HashMap;

use flare_im_core_protocol_grpc::push::PushCapabilityRequest;
use flare_im_core_protocol_grpc_types::common::{DeviceHandoff, DeviceHandoffCause};
use tonic::Status;

use crate::application::commands::SubmitPush;
use crate::domain::PushSubmissionKind;

/// 代理不解释推送请求，整包编码后入队。
pub(in crate::interface::grpc) fn submission(
    kind: PushSubmissionKind,
    user_ids: &[String],
    request: &impl prost::Message,
) -> SubmitPush {
    SubmitPush {
        kind,
        user_count: user_ids.len(),
        encoded: request.encode_to_vec(),
    }
}

/// 一次交接最多带多少条待补提示的条目。网关每条连接的未确认环是 64 项，这里留一倍余量；
/// 再多就不是一条连接攒得出来的量了。
pub(in crate::interface::grpc) const MAX_HANDOFF_PENDING: usize = 128;

/// 交接体校验。`signed_app` 是调用方已验证上下文里的应用：上下文带应用时交接必须属于它，
/// 一个应用的工作负载身份不能替另一个应用的设备上报。
pub(in crate::interface::grpc) fn validate_device_handoff(
    handoff: &DeviceHandoff,
    signed_app: Option<&str>,
) -> Result<(), Status> {
    if handoff.app_id.trim().is_empty()
        || handoff.user_id.trim().is_empty()
        || handoff.device_id.trim().is_empty()
    {
        return Err(Status::invalid_argument(
            "device handoff requires app, user and device",
        ));
    }
    if signed_app.is_some_and(|app| app != handoff.app_id) {
        return Err(Status::permission_denied("device handoff app mismatch"));
    }
    if handoff.pending.len() > MAX_HANDOFF_PENDING {
        return Err(Status::invalid_argument(
            "device handoff carries too many pending items",
        ));
    }
    match DeviceHandoffCause::try_from(handoff.cause) {
        Ok(DeviceHandoffCause::Unspecified) | Err(_) => {
            Err(Status::invalid_argument("device handoff cause is required"))
        }
        Ok(_) => Ok(()),
    }
}

/// Recipients of one realtime packet; Capability sends at most 32.
const MAX_CAPABILITY_RECIPIENTS: usize = 32;
/// Encoded packet bound: a 6 KiB JSON payload plus its attributes.
const MAX_CAPABILITY_PACKET_BYTES: usize = 8 * 1024;

pub(in crate::interface::grpc) fn validate_capability_request(
    req: &PushCapabilityRequest,
) -> Result<(), Status> {
    use prost::Message as _;
    let packet = req
        .packet
        .as_ref()
        .ok_or_else(|| Status::invalid_argument("capability packet required"))?;
    let unique = req
        .user_ids
        .iter()
        .collect::<std::collections::BTreeSet<_>>()
        .len()
        == req.user_ids.len();
    if req.user_ids.is_empty()
        || req.user_ids.len() > MAX_CAPABILITY_RECIPIENTS
        || !unique
        || req.user_ids.iter().any(|id| id.trim().is_empty())
        || packet.capability_id.trim().is_empty()
        || packet.packet_type.trim().is_empty()
        || packet.encoded_len() > MAX_CAPABILITY_PACKET_BYTES
    {
        return Err(Status::invalid_argument("invalid capability push"));
    }
    Ok(())
}

pub(in crate::interface::grpc) fn require_metadata_app(
    metadata: &HashMap<String, String>,
    app_id: &str,
) -> Result<(), Status> {
    for key in ["app_id", "x-app-id"] {
        if metadata.get(key).is_some_and(|value| value != app_id) {
            return Err(Status::permission_denied("push body app mismatch"));
        }
    }
    Ok(())
}
