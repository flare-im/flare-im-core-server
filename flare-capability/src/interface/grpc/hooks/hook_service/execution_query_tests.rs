use super::*;

fn range(start_time: Option<i64>, end_time: Option<i64>) -> Result<HookExecutionTimeRange, Status> {
    time_range(
        Some(&TimeRange {
            start_time,
            end_time,
        }),
        STATISTICS_DEFAULT_SPAN,
    )
}

/// 管理员给的时间超出 9999 年末（例如 `end_time=9000000000000000`）回 INVALID_ARGUMENT，不会
/// 进到存储层的时间换算里 panic。
#[test]
fn times_beyond_year_9999_are_invalid_arguments() {
    for (start, end) in [
        (None, Some(9_000_000_000_000_000)),
        (None, Some(i64::MAX)),
        (Some(9_000_000_000_000_000), None),
        (
            Some(0),
            Some(crate::domain::aggregate::MAX_QUERY_TIME_MILLIS + 1),
        ),
        (Some(-1), None),
    ] {
        let status = range(start, end).unwrap_err();
        assert_eq!(
            status.code(),
            tonic::Code::InvalidArgument,
            "{start:?} {end:?}"
        );
    }
    assert!(
        range(
            Some(0),
            Some(crate::domain::aggregate::MAX_QUERY_TIME_MILLIS)
        )
        .is_ok()
    );
    assert!(time_range(None, STATISTICS_DEFAULT_SPAN).is_ok());
}

/// 存储层的无效参数回 INVALID_ARGUMENT，其余存储错误回 UNAVAILABLE；错误原文都不进应答。
#[test]
fn storage_errors_map_to_fixed_statuses() {
    let invalid = execution_read_error(
        ErrorBuilder::new(ErrorCode::InvalidParameter, "time is out of range").build_error(),
    );
    assert_eq!(invalid.code(), tonic::Code::InvalidArgument);
    let down = execution_read_error(
        ErrorBuilder::new(ErrorCode::DatabaseError, "connect 10.0.0.9:5432 refused").build_error(),
    );
    assert_eq!(down.code(), tonic::Code::Unavailable);
    assert!(!down.message().contains("10.0.0.9"));
}
