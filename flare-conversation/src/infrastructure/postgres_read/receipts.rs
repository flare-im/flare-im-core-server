//! Explicit detail queries count in PostgreSQL. Only the requested page plus
//! one lookahead ID crosses the repository boundary, including for large rooms.
use super::{ErrorCode, PgPool, Result, map_infra_error, require_user_id, required_app};
use crate::domain::{MessageReaderPage, ReadCounts, ReaderState, ReceiptMessage};
use flare_im_server_runtime::{context::Context, error::ErrorBuilder, infra::ops::fingerprint};

// A cursor positions an already-authorized page. It never conveys permission.
fn cursor_scope(
    app: &str,
    viewer: &str,
    conversation: &str,
    message: &str,
    state: ReaderState,
) -> String {
    let side = match state {
        ReaderState::Read => "read",
        ReaderState::Unread => "unread",
    };
    fingerprint(
        [app, viewer, conversation, message, side]
            .join("\0")
            .as_bytes(),
    )
}

fn resume_after<'a>(cursor: &'a str, scope: &str) -> Result<&'a str> {
    if cursor.is_empty() {
        return Ok("");
    }
    cursor
        .split_once(':')
        .filter(|(bound, id)| *bound == scope && !id.is_empty())
        .map(|(_, id)| id)
        .ok_or_else(|| {
            ErrorBuilder::new(ErrorCode::InvalidParameter, "invalid receipt cursor").build_error()
        })
}

pub(super) async fn read_page(
    pool: &PgPool,
    ctx: &Context,
    conversation: &str,
    message: &ReceiptMessage,
    state: ReaderState,
    cursor: &str,
    limit: usize,
) -> Result<MessageReaderPage> {
    let app = required_app(ctx)?;
    let viewer = require_user_id(ctx)?;
    let scope = cursor_scope(app, &viewer, conversation, &message.server_id, state);
    let after = resume_after(cursor, &scope)?;
    let cap = i64::try_from(limit)
        .ok()
        .and_then(|n| n.checked_add(1))
        .ok_or_else(|| {
            ErrorBuilder::new(ErrorCode::InvalidParameter, "invalid page size").build_error()
        })?;
    let (read, total, ids): (i64, i64, Vec<String>) = sqlx::query_as(
        r#"
        WITH eligible AS (
            SELECT user_id, COALESCE(last_read_seq, 0) >= $4 AS has_read
            FROM conversation_participants
            WHERE app_id = $1 AND conversation_id = $2 AND user_id <> $3
              AND quit_at IS NULL AND visible_from_seq < $4
        )
        SELECT COUNT(*) FILTER (WHERE has_read), COUNT(*),
               ARRAY(SELECT user_id FROM eligible
                     WHERE has_read = $5 AND user_id COLLATE "C" > $6
                     ORDER BY user_id COLLATE "C" LIMIT $7)
        FROM eligible
        "#,
    )
    .bind(app)
    .bind(conversation)
    .bind(&message.sender_id)
    .bind(message.seq)
    .bind(state == ReaderState::Read)
    .bind(after)
    .bind(if limit == 0 { 0 } else { cap })
    .fetch_one(pool)
    .await
    .map_err(|error| map_infra_error(error, ErrorCode::DatabaseError, "read receipt page"))?;
    let count = |n| {
        u32::try_from(n).map_err(|_| {
            ErrorBuilder::new(ErrorCode::DatabaseError, "receipt count out of range").build_error()
        })
    };
    let counts = ReadCounts {
        read_count: count(read)?,
        unread_count: count(total - read)?,
        total: count(total)?,
    };
    let mut page = MessageReaderPage::from_ordered_ids(ids, limit, counts);
    if page.has_more {
        page.next_cursor = format!("{scope}:{}", page.next_cursor);
    }
    Ok(page)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reader_cursor_never_crosses_app_viewer_conversation_message_or_column() {
        use ReaderState::*;
        let scope = cursor_scope("a", "v", "c", "m", Read);
        let cursor = format!("{scope}:id:with:colons");
        assert_eq!(resume_after("", &scope).unwrap(), "");
        assert_eq!(resume_after(&cursor, &scope).unwrap(), "id:with:colons");
        assert!(resume_after("malformed", &scope).is_err());
        for other in [
            cursor_scope("x", "v", "c", "m", Read),
            cursor_scope("a", "x", "c", "m", Read),
            cursor_scope("a", "v", "x", "m", Read),
            cursor_scope("a", "v", "c", "x", Read),
            cursor_scope("a", "v", "c", "m", Unread),
        ] {
            assert!(resume_after(&cursor, &other).is_err());
        }
    }
}
