//! 消息存储辅助：extra 解析等（init_v2 使用 INT 类型，不再使用字符串 message_type/status/content_type）。

use flare_im_core_protocol_grpc_types::common::MessageSource;
use serde_json::{Value, from_value};
use std::collections::HashMap;

fn timestamp_json_to_millis(value: Option<&Value>) -> Option<i64> {
    value
        .and_then(|v| v.as_object())
        .and_then(|obj| {
            let seconds = obj.get("seconds")?.as_i64()?;
            let nanos = obj.get("nanos").and_then(|v| v.as_i64()).unwrap_or(0);
            Some(seconds.saturating_mul(1000) + nanos / 1_000_000)
        })
        .or_else(|| value.and_then(|v| v.as_i64()))
}

/// 从 extra JSONB 中提取 seq
pub fn extract_seq_from_extra(extra: &serde_json::Map<String, Value>) -> Option<i64> {
    extra.get("seq").and_then(|v| v.as_i64())
}

/// 从 extra JSONB 中解析消息源
pub fn parse_message_source_from_extra(extra_map: &HashMap<String, String>) -> i32 {
    let source_str = extra_map.get("sender_type").cloned().unwrap_or_default();
    match source_str.as_str() {
        "user" => MessageSource::User as i32,
        "system" => MessageSource::System as i32,
        "bot" => MessageSource::Bot as i32,
        "admin" => MessageSource::Admin as i32,
        _ => MessageSource::Unspecified as i32,
    }
}

/// 从 extra JSONB 中解析标签
pub fn parse_tags_from_extra(extra_map: &HashMap<String, String>) -> Vec<String> {
    extra_map
        .get("tags")
        .and_then(|tags_str| serde_json::from_str::<Vec<String>>(tags_str).ok())
        .unwrap_or_default()
}

/// 从 extra JSONB 中解析属性（排除系统字段）
pub fn parse_attributes_from_extra(extra_map: &HashMap<String, String>) -> HashMap<String, String> {
    let mut attributes = HashMap::new();
    for (k, v) in extra_map {
        if !matches!(
            k.as_str(),
            "app_id"
                | "business_id"
                | "receiver_id"
                | "conversation_type"
                | "sender_type"
                | "tags"
                | "seq"
        ) {
            attributes.insert(k.clone(), v.clone());
        }
    }
    attributes
}

/// 从 JSONB 解析 MessageReadRecord 列表
pub fn parse_read_by_from_jsonb(
    read_by: Option<Value>,
) -> Vec<flare_im_core_protocol_grpc_types::common::MessageReadRecord> {
    read_by
        .and_then(|v| {
            from_value::<Vec<serde_json::Value>>(v).ok().map(|records| {
                let mut result = Vec::new();
                for record in records {
                    if let (Some(user_id), read_at_opt, burned_at_opt) = (
                        record.get("user_id").and_then(|v| v.as_str()),
                        record.get("read_at"),
                        record.get("burned_at"),
                    ) {
                        let read_at = timestamp_json_to_millis(read_at_opt).unwrap_or_default();
                        let burned_at = timestamp_json_to_millis(burned_at_opt);
                        result.push(
                            flare_im_core_protocol_grpc_types::common::MessageReadRecord {
                                user_id: user_id.to_string(),
                                read_at,
                                retention_expired_at: burned_at,
                            },
                        );
                    }
                }
                result
            })
        })
        .unwrap_or_default()
}
