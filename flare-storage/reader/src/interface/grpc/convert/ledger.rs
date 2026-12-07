//! 写入台账（管理检索）：应用只取已验证的上下文，扫描必须有界。

use chrono::{TimeZone, Utc};
use flare_im_core_contracts::timestamp::datetime_to_timestamp;
use flare_im_core_protocol_grpc::storage::QueryMessageWriteLedgerRequest;
use tonic::Status;

use crate::domain::aggregate::{
    MessageWriteLedgerEntry as DomainMessageWriteLedgerEntry, MessageWriteLedgerQuery,
};

fn message_write_ledger_limit(
    pagination: Option<&flare_im_core_protocol_grpc_types::common::Pagination>,
) -> i64 {
    pagination
        .map(|pagination| pagination.limit)
        .unwrap_or(100)
        .clamp(1, 500)
        .into()
}

pub(crate) fn message_write_ledger_offset(
    pagination: Option<&flare_im_core_protocol_grpc_types::common::Pagination>,
) -> i64 {
    pagination
        .and_then(|pagination| pagination.cursor.trim().parse::<i64>().ok())
        .unwrap_or_default()
        .max(0)
}

fn optional_trimmed(value: &str) -> Option<String> {
    let value = value.trim();
    if value.is_empty() {
        None
    } else {
        Some(value.to_string())
    }
}

fn optional_ledger_timestamp(
    value: i64,
    field: &str,
) -> Result<Option<chrono::DateTime<Utc>>, Status> {
    if value == 0 {
        return Ok(None);
    }
    Utc.timestamp_opt(value, 0)
        .single()
        .map(Some)
        .ok_or_else(|| Status::invalid_argument(format!("{field} is not a valid unix second")))
}

pub(crate) fn message_write_ledger_query(
    ctx: &flare_im_core_contracts::Ctx,
    req: QueryMessageWriteLedgerRequest,
) -> Result<MessageWriteLedgerQuery, Status> {
    let context_app_id = ctx
        .app_id()
        .map(str::trim)
        .filter(|app_id| !app_id.is_empty())
        .map(ToOwned::to_owned);
    let request_app_id = optional_trimmed(&req.app_id);
    let app_id = match (context_app_id, request_app_id) {
        (Some(context_app_id), Some(request_app_id)) if context_app_id != request_app_id => {
            return Err(Status::permission_denied(
                "app_id does not match authenticated context",
            ));
        }
        (Some(context_app_id), _) => context_app_id,
        (None, Some(request_app_id)) => request_app_id,
        (None, None) => return Err(Status::invalid_argument("app_id is required")),
    };

    let server_id = optional_trimmed(&req.server_id);
    let conversation_id = optional_trimmed(&req.conversation_id);
    let write_state = optional_trimmed(&req.write_state);
    let updated_after = optional_ledger_timestamp(req.updated_after, "updated_after")?;
    let updated_before = optional_ledger_timestamp(req.updated_before, "updated_before")?;
    if let (Some(after), Some(before)) = (updated_after.as_ref(), updated_before.as_ref())
        && before < after
    {
        return Err(Status::invalid_argument(
            "updated_before must be greater than or equal to updated_after",
        ));
    }

    if server_id.is_none()
        && conversation_id.is_none()
        && write_state.is_none()
        && !req.failed_only
        && updated_after.is_none()
        && updated_before.is_none()
    {
        return Err(Status::invalid_argument(
            "message write ledger query requires server_id, conversation_id, write_state, failed_only, or updated time range",
        ));
    }

    Ok(MessageWriteLedgerQuery {
        app_id,
        server_id,
        conversation_id,
        write_state,
        failed_only: req.failed_only,
        updated_after,
        updated_before,
        limit: message_write_ledger_limit(req.pagination.as_ref()),
        offset: message_write_ledger_offset(req.pagination.as_ref()),
    })
}

pub(crate) fn message_write_ledger_entry_to_proto(
    entry: DomainMessageWriteLedgerEntry,
) -> flare_im_core_protocol_grpc::storage::MessageWriteLedgerEntry {
    flare_im_core_protocol_grpc::storage::MessageWriteLedgerEntry {
        app_id: entry.app_id,
        server_id: entry.server_id,
        conversation_id: entry.conversation_id,
        seq: entry.seq,
        write_state: entry.write_state,
        archive_persisted_at: entry.archive_persisted_at.map(datetime_to_timestamp),
        storage_persisted_at: entry.storage_persisted_at.map(datetime_to_timestamp),
        wal_cleaned_at: entry.wal_cleaned_at.map(datetime_to_timestamp),
        ack_published_at: entry.ack_published_at.map(datetime_to_timestamp),
        failed_at: entry.failed_at.map(datetime_to_timestamp),
        last_error: entry.last_error.unwrap_or_default(),
        created_at: Some(datetime_to_timestamp(entry.created_at)),
        updated_at: Some(datetime_to_timestamp(entry.updated_at)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flare_im_server_runtime::Context;
    use std::sync::Arc;

    #[test]
    fn message_write_ledger_query_rejects_unbounded_scan() {
        let ctx = Arc::new(Context::with_request_id("req-ledger").with_app_id("app-a"));

        let status = message_write_ledger_query(&ctx, QueryMessageWriteLedgerRequest::default())
            .expect_err("bounded query is required");

        assert_eq!(status.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn message_write_ledger_query_uses_context_app_and_caps_page() {
        let ctx = Arc::new(Context::with_request_id("req-ledger").with_app_id("app-a"));
        let request = QueryMessageWriteLedgerRequest {
            conversation_id: " conv-a ".to_string(),
            updated_after: 1_700_000_000,
            pagination: Some(flare_im_core_protocol_grpc_types::common::Pagination {
                cursor: "40".to_string(),
                limit: 5_000,
                has_more: false,
                previous_cursor: String::new(),
                total_size: 0,
            }),
            ..Default::default()
        };

        let query = message_write_ledger_query(&ctx, request).expect("ledger query");

        assert_eq!(query.app_id, "app-a");
        assert_eq!(query.conversation_id.as_deref(), Some("conv-a"));
        assert_eq!(query.limit, 500);
        assert_eq!(query.offset, 40);
        assert!(query.updated_after.is_some());
    }

    #[test]
    fn message_write_ledger_query_rejects_app_override() {
        let ctx = Arc::new(Context::with_request_id("req-ledger").with_app_id("app-a"));
        let request = QueryMessageWriteLedgerRequest {
            app_id: "app-b".to_string(),
            server_id: "msg-a".to_string(),
            ..Default::default()
        };

        let status = message_write_ledger_query(&ctx, request).expect_err("app mismatch");

        assert_eq!(status.code(), tonic::Code::PermissionDenied);
    }
}
