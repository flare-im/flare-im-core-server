//! 按消息 ID 的附属读：编辑历史、已读、标记、反应、事件链与批量定位。
//! 存储错误原样上报，由入口按「按 ID 取」或「列表」归类。

use flare_im_server_runtime::error::Result;

use super::MessageStorageQueryHandler;
use crate::application::queries::{MessageRecordsQuery, OffsetPage, QueryMessageEventsQuery};
use crate::domain::aggregate::{EditHistoryEntry, Event, MarkEntry, ReactionItem, ReadListEntry};
use crate::domain::read_repo::MessageStorage;

/// 后端一次返回全部记录时，在这里按偏移切一页。
fn offset_page<T>(items: Vec<T>, query: &MessageRecordsQuery) -> OffsetPage<T> {
    let total_size = i64::try_from(items.len()).unwrap_or(i64::MAX);
    let page: Vec<T> = items
        .into_iter()
        .skip(usize::try_from(query.offset).unwrap_or(usize::MAX))
        .take(usize::try_from(query.limit).unwrap_or_default())
        .collect();
    let end = query
        .offset
        .saturating_add(i64::try_from(page.len()).unwrap_or(i64::MAX));
    let has_more = end < total_size;
    OffsetPage {
        items: page,
        has_more,
        next_cursor: if has_more {
            end.to_string()
        } else {
            String::new()
        },
        total_size,
    }
}

impl<M> MessageStorageQueryHandler<M>
where
    M: MessageStorage + Send + Sync,
{
    pub async fn handle_query_message_edit_history(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        query: MessageRecordsQuery,
    ) -> Result<OffsetPage<EditHistoryEntry>> {
        let items = self
            .storage
            .query_message_edit_history(ctx, &query.message_id)
            .await?;
        Ok(offset_page(items, &query))
    }

    pub async fn handle_query_message_read_list(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        query: MessageRecordsQuery,
    ) -> Result<OffsetPage<ReadListEntry>> {
        let items = self
            .storage
            .query_message_read_records(ctx, &query.message_id)
            .await?;
        Ok(offset_page(items, &query))
    }

    pub async fn handle_query_message_marks(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        query: MessageRecordsQuery,
    ) -> Result<OffsetPage<MarkEntry>> {
        let items = self
            .storage
            .query_message_marks(ctx, &query.message_id)
            .await?;
        Ok(offset_page(items, &query))
    }

    pub async fn handle_query_message_reactions(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        message_id: &str,
    ) -> Result<Vec<ReactionItem>> {
        self.storage.query_message_reactions(ctx, message_id).await
    }

    /// 一条消息的事件链；后端按偏移分页并报是否还有下一页，不报总数。
    pub async fn handle_query_message_events(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        query: QueryMessageEventsQuery,
    ) -> Result<OffsetPage<Event>> {
        let records = &query.records;
        let (events, has_more) = self
            .storage
            .query_message_events(
                ctx,
                &records.message_id,
                query.event_types.as_deref(),
                records.limit,
                records.offset,
            )
            .await?;
        let end = records
            .offset
            .saturating_add(i64::try_from(events.len()).unwrap_or(i64::MAX));
        Ok(OffsetPage {
            items: events,
            has_more,
            next_cursor: if has_more {
                end.to_string()
            } else {
                String::new()
            },
            total_size: 0,
        })
    }

    /// 一批消息所在的会话：`(server_msg_id, conversation_id)`，没存的 ID 不出现。
    pub async fn handle_locate_messages(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        server_msg_ids: &[String],
    ) -> Result<Vec<(String, String)>> {
        self.storage.locate_messages(ctx, server_msg_ids).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offset_page_reports_the_next_offset_until_the_end() {
        let query = MessageRecordsQuery::new("m1".into(), Some(2), Some("1"));
        let page = offset_page(vec![1, 2, 3, 4], &query);
        assert_eq!(page.items, [2, 3]);
        assert!(page.has_more);
        assert_eq!((page.next_cursor.as_str(), page.total_size), ("3", 4));

        let last = offset_page(
            vec![1, 2, 3, 4],
            &MessageRecordsQuery::new("m1".into(), Some(2), Some("3")),
        );
        assert_eq!(last.items, [4]);
        assert!(!last.has_more);
        assert!(last.next_cursor.is_empty());
    }
}
