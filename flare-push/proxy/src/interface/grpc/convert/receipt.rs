//! 到达回执：一条一条校验，认不出的跳过，转成上报命令。

use flare_im_core_protocol_grpc::push::{PushReceipt, ReportPushReceiptsRequest};
use flare_im_core_service_kit::metrics::sanitized_app_version;
use tonic::Status;

use crate::application::commands::{AcceptedReceipt, ReportPushReceipts};

/// 上报命令。调用方已校验请求里的用户就是已验证的用户；`app_id` 取自已验证上下文，
/// 请求体里的应用不空时必须等于它。
pub(in crate::interface::grpc) fn receipts_command(
    app_id: String,
    req: &ReportPushReceiptsRequest,
) -> Result<ReportPushReceipts, Status> {
    if !req.app_id.trim().is_empty() && req.app_id.trim() != app_id {
        return Err(Status::permission_denied(
            "receipt app must match the signed app",
        ));
    }
    let device_id = receipt_device_id(&req.device_id)?;
    if req.receipts.len() > MAX_RECEIPTS_PER_REPORT {
        return Err(Status::invalid_argument(format!(
            "at most {MAX_RECEIPTS_PER_REPORT} receipts per report"
        )));
    }
    Ok(ReportPushReceipts {
        app_id,
        user_id: req.user_id.trim().to_string(),
        device_id: device_id.to_string(),
        app_version: receipt_app_version(&req.app_version).to_string(),
        receipts: req
            .receipts
            .iter()
            .filter_map(ValidReceipt::of)
            .map(ValidReceipt::accepted)
            .collect(),
    })
}

/// 一次上报至多多少条到达回执。
const MAX_RECEIPTS_PER_REPORT: usize = 100;
/// 回执里会话、消息与合并键的长度上限：真实取值都远短于它。
const MAX_RECEIPT_ID_LEN: usize = 128;
/// 认不出的处置的统一取值。
const RECEIPT_OTHER: &str = "other";
/// 回执里认得的处置（推送载荷的 `disposition`）。
const RECEIPT_DISPOSITIONS: [&str; 6] = [
    "loud",
    "quiet",
    "clear",
    "badge_only",
    "recall_replace",
    "digest",
];

fn receipt_device_id(raw: &str) -> Result<&str, Status> {
    let device_id = raw.trim();
    if device_id.is_empty() || device_id.len() > 128 || device_id.chars().any(char::is_control) {
        return Err(Status::invalid_argument("device_id is invalid"));
    }
    Ok(device_id)
}

/// 应用版本：至多 32 个 `[0-9A-Za-z._+-]` 字符，其余（含空）记为 `other`。决策链记这个值；
/// 指标在此之上再限个数（`flare_im_core_service_kit::metrics::app_version_label`，每进程 64 个），
/// 与 Push Worker 的发送计数同一份规则。
fn receipt_app_version(raw: &str) -> &str {
    sanitized_app_version(raw)
}

/// 回执里的标识：去掉首尾空白，过长或带控制字符的不收。
fn receipt_id(raw: &str) -> Option<&str> {
    let value = raw.trim();
    (value.len() <= MAX_RECEIPT_ID_LEN && !value.chars().any(char::is_control)).then_some(value)
}

/// 校验过的一条回执。通道与来路是固定的小集合，处置认不出时记为 `other`。
#[derive(Debug, PartialEq, Eq)]
struct ValidReceipt<'a> {
    conversation_id: &'a str,
    message_id: &'a str,
    seq: u64,
    provider: &'static str,
    path: &'static str,
    disposition: &'a str,
    received_at_ms: i64,
}

impl<'a> ValidReceipt<'a> {
    /// 认不出通道或来路、标识不合格、或会话与消息都没有的回执为 `None`。
    fn of(receipt: &'a PushReceipt) -> Option<Self> {
        let provider = match receipt.provider.trim() {
            "apns" => "apns",
            "fcm" => "fcm",
            "getui" => "getui",
            "jpush" => "jpush",
            _ => return None,
        };
        let path = match receipt.path.trim() {
            "extension" => "extension",
            "app" => "app",
            _ => return None,
        };
        let conversation_id = receipt_id(&receipt.conversation_id)?;
        let message_id = receipt_id(&receipt.message_id)?;
        receipt_id(&receipt.collapse_id)?;
        if conversation_id.is_empty() && message_id.is_empty() {
            return None;
        }
        let disposition = match receipt.disposition.trim() {
            "" => "",
            known if RECEIPT_DISPOSITIONS.contains(&known) => known,
            _ => RECEIPT_OTHER,
        };
        Some(Self {
            conversation_id,
            message_id,
            seq: receipt.seq,
            provider,
            path,
            disposition,
            received_at_ms: receipt.received_at_ms,
        })
    }

    fn accepted(self) -> AcceptedReceipt {
        AcceptedReceipt {
            conversation_id: self.conversation_id.to_string(),
            message_id: self.message_id.to_string(),
            seq: self.seq,
            provider: self.provider,
            path: self.path,
            disposition: self.disposition.to_string(),
            received_at_ms: self.received_at_ms,
        }
    }
}

#[cfg(test)]
mod tests;
