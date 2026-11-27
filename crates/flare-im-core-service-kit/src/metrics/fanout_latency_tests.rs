use super::{fanout_elapsed_secs, fanout_size_bucket};

/// 荒谬的摄入时刻必须被丢弃，不能污染分位数。
///
/// 这条防线是有来由的：`messages.created_at` 曾原样存**客户端**时钟，
/// 实测有客户端慢 34 秒。这种值进了直方图，p50/p90 就全废了。
#[test]
fn bogus_ingestion_timestamps_yield_no_sample() {
    assert_eq!(fanout_elapsed_secs(1_000_000, 0), None, "取不到时丢弃");
    assert_eq!(fanout_elapsed_secs(1_000_000, -1), None, "非法值丢弃");
    assert_eq!(
        fanout_elapsed_secs(1_000_000, 1_060_000),
        None,
        "未来时刻丢弃"
    );
    assert_eq!(fanout_elapsed_secs(0, 1_000), None, "拿不到当前时间时丢弃");
}

#[test]
fn normal_elapsed_is_converted_to_seconds() {
    assert_eq!(fanout_elapsed_secs(1_000_250, 1_000_000), Some(0.25));
    assert_eq!(fanout_elapsed_secs(1_000_000, 1_000_000), Some(0.0));
}

/// 标签必须低基数：按规模分档，不按具体人数打标签。
#[test]
fn recipient_count_is_bucketed_not_labeled_verbatim() {
    assert_eq!(fanout_size_bucket(0), "1");
    assert_eq!(fanout_size_bucket(1), "1");
    assert_eq!(fanout_size_bucket(7), "10");
    assert_eq!(fanout_size_bucket(99), "100");
    assert_eq!(fanout_size_bucket(300), "500");
    assert_eq!(fanout_size_bucket(9999), "500+");
}
