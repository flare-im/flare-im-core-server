//! Message timeline metadata carried in the `extra` map.

use std::collections::HashMap;

/// 时间线元数据
#[derive(Debug, Clone, Default)]
pub struct TimelineMetadata {
    pub emit_ts: Option<i64>,
    pub ingestion_ts: i64,
    pub persisted_ts: Option<i64>,
    pub dispatched_ts: Option<i64>,
    pub acked_ts: Option<i64>,
    pub read_ts: Option<i64>,
    pub deleted_ts: Option<i64>,
}

/// 从消息的 extra 字段中提取时间线元数据
///
/// # 参数
/// * `extra` - 消息的 extra 字段
/// * `default_ingestion_ts` - 默认的 ingestion 时间戳
///
/// # 返回
/// * `TimelineMetadata` - 时间线元数据
pub fn extract_timeline_from_extra(
    extra: &HashMap<String, String>,
    default_ingestion_ts: i64,
) -> TimelineMetadata {
    // 提前返回：如果 extra 中没有 timeline 字段，直接返回默认值
    let raw = match extra.get("timeline") {
        Some(raw) => raw,
        None => {
            return TimelineMetadata {
                ingestion_ts: default_ingestion_ts,
                ..TimelineMetadata::default()
            };
        }
    };

    // 解析 timeline JSON 字符串
    let map = match serde_json::from_str::<HashMap<String, String>>(raw) {
        Ok(map) => map,
        Err(_) => {
            return TimelineMetadata {
                ingestion_ts: default_ingestion_ts,
                ..TimelineMetadata::default()
            };
        }
    };

    TimelineMetadata {
        emit_ts: map.get("emit_ts").and_then(|v| parse_i64(v.as_str())),
        ingestion_ts: map
            .get("ingestion_ts")
            .and_then(|v| parse_i64(v.as_str()))
            .unwrap_or(default_ingestion_ts),
        persisted_ts: map.get("persisted_ts").and_then(|v| parse_i64(v.as_str())),
        dispatched_ts: map.get("dispatched_ts").and_then(|v| parse_i64(v.as_str())),
        acked_ts: map.get("acked_ts").and_then(|v| parse_i64(v.as_str())),
        read_ts: map.get("read_ts").and_then(|v| parse_i64(v.as_str())),
        deleted_ts: map.get("deleted_ts").and_then(|v| parse_i64(v.as_str())),
    }
}

/// 将时间线元数据嵌入到 `extra` Map 中（与具体消息类型解耦，domain 层可用）
pub fn embed_timeline_in_extra_map(
    extra: &mut HashMap<String, String>,
    timeline: &TimelineMetadata,
) {
    let mut timeline_map = HashMap::new();

    if let Some(value) = timeline.emit_ts {
        timeline_map.insert("emit_ts".to_string(), value.to_string());
    }

    timeline_map.insert(
        "ingestion_ts".to_string(),
        timeline.ingestion_ts.to_string(),
    );

    if let Some(value) = timeline.persisted_ts {
        timeline_map.insert("persisted_ts".to_string(), value.to_string());
    }

    if let Some(value) = timeline.dispatched_ts {
        timeline_map.insert("dispatched_ts".to_string(), value.to_string());
    }

    if let Some(value) = timeline.acked_ts {
        timeline_map.insert("acked_ts".to_string(), value.to_string());
    }

    if let Some(value) = timeline.read_ts {
        timeline_map.insert("read_ts".to_string(), value.to_string());
    }

    if let Some(value) = timeline.deleted_ts {
        timeline_map.insert("deleted_ts".to_string(), value.to_string());
    }

    let json = serde_json::to_string(&timeline_map).unwrap_or_default();
    extra.insert("timeline".to_string(), json);
}

/// 将时间线元数据嵌入到消息的 extra 字段中（proto Message）
///
/// Timeline 元数据改由 MqEnvelope headers / 写侧 `PreparedMessage.timeline` 承载，不再写入 Message。
pub fn embed_timeline_in_extra(
    _message: &mut flare_im_core_protocol_grpc_types::common::Message,
    _timeline: &TimelineMetadata,
) {
}

/// 解析 i64 字符串
///
/// # 参数
/// * `value` - 字符串值
///
/// # 返回
/// * `Option<i64>` - 如果解析成功，返回 i64；否则返回 None
fn parse_i64(value: &str) -> Option<i64> {
    value.parse::<i64>().ok()
}
