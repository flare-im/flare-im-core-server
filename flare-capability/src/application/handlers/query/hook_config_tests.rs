use flare_im_server_runtime::error::ErrorBuilder;

use super::*;
use crate::domain::aggregate::MAX_QUERY_TIME_MILLIS;

/// 管理员给的时间超出 9999 年末（例如 `end_time=9000000000000000`）是无效参数，不会进到存储层的
/// 时间换算里 panic。
#[test]
fn times_beyond_year_9999_are_invalid_arguments() {
    for (start, end) in [
        (None, Some(9_000_000_000_000_000)),
        (None, Some(i64::MAX)),
        (Some(9_000_000_000_000_000), None),
        (Some(0), Some(MAX_QUERY_TIME_MILLIS + 1)),
        (Some(-1), None),
    ] {
        assert!(
            matches!(
                time_range(start, end, STATISTICS_DEFAULT_SPAN),
                Err(HookConfigError::InvalidArgument(_))
            ),
            "{start:?} {end:?}"
        );
    }
    assert!(
        time_range(
            Some(0),
            Some(MAX_QUERY_TIME_MILLIS),
            STATISTICS_DEFAULT_SPAN
        )
        .is_ok()
    );
    assert!(time_range(None, None, STATISTICS_DEFAULT_SPAN).is_ok());
}

/// 存储层的无效参数是无效参数，其余存储错误是不可用；错误原文都不进应答。
#[test]
fn storage_errors_map_to_fixed_kinds() {
    let invalid = execution_read_error(
        ErrorBuilder::new(ErrorCode::InvalidParameter, "time is out of range").build_error(),
    );
    assert!(matches!(invalid, HookConfigError::InvalidArgument(_)));
    let down = execution_read_error(
        ErrorBuilder::new(ErrorCode::DatabaseError, "connect 10.0.0.9:5432 refused").build_error(),
    );
    assert!(matches!(down, HookConfigError::Unavailable(_)));
    assert!(!down.to_string().contains("10.0.0.9"));
}
