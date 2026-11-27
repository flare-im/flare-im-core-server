//! Conversions between proto timestamps, `DateTime<Utc>` and epoch milliseconds.

use chrono::{DateTime, TimeZone, Utc};
use prost_types::Timestamp;

/// 时间戳转换为毫秒数
///
/// # 参数
/// * `ts` - 时间戳
///
/// # 返回
/// * `Option<i64>` - 如果时间戳有效，返回毫秒数；否则返回 None
pub fn timestamp_to_millis(ts: &Timestamp) -> Option<i64> {
    // 提前返回：如果时间戳为零值，直接返回 None
    if ts.seconds == 0 && ts.nanos == 0 {
        return None;
    }
    Some(ts.seconds * 1000 + (ts.nanos as i64 / 1_000_000))
}

/// 毫秒数转换为时间戳
///
/// # 参数
/// * `ms` - 毫秒数
///
/// # 返回
/// * `Option<Timestamp>` - 返回对应的时间戳
pub fn millis_to_timestamp(ms: i64) -> Option<Timestamp> {
    let seconds = ms / 1000;
    let nanos = ((ms % 1000) * 1_000_000) as i32;
    Some(Timestamp { seconds, nanos })
}

/// 时间戳转换为 DateTime
///
/// # 参数
/// * `ts` - 时间戳
///
/// # 返回
/// * `Option<DateTime<Utc>>` - 如果时间戳有效，返回 DateTime；否则返回 None
pub fn timestamp_to_datetime(ts: &Timestamp) -> Option<DateTime<Utc>> {
    timestamp_to_millis(ts).and_then(|ms| Utc.timestamp_millis_opt(ms).single())
}

/// DateTime 转换为时间戳
///
/// # 参数
/// * `dt` - DateTime
///
/// # 返回
/// * `Timestamp` - 返回对应的时间戳
pub fn datetime_to_timestamp(dt: DateTime<Utc>) -> Timestamp {
    Timestamp {
        seconds: dt.timestamp(),
        nanos: dt.timestamp_subsec_nanos() as i32,
    }
}

/// 获取当前时间戳（毫秒）
///
/// # 返回
/// * `i64` - 当前时间戳（毫秒）
pub fn current_millis() -> i64 {
    Utc::now().timestamp_millis()
}
