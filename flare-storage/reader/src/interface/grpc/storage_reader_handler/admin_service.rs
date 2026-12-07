//! `StorageAdminService`：管理检索与导出（员工上下文，按 RPC 族复核权限码）。

use chrono::{TimeZone, Utc};
use flare_im_core_contracts::message::message_to_proto;
use flare_im_core_protocol_grpc::storage::storage_admin_service_server::StorageAdminService;
use flare_im_core_protocol_grpc::storage::storage_reader_service_server::StorageReaderService;
use flare_im_core_protocol_grpc::storage::*;
use flare_im_core_service_kit::staff_context::management_app_staff;
use flare_im_server_runtime::auth::management::permission::{MESSAGES_EXPORT, MESSAGES_READ};
use flare_im_server_runtime_gateway::errors::GatewayError;
use tonic::{Code, Request, Response, Status};
use tracing::error;

use super::{StorageRead, StorageReaderGrpcHandler, storage_failure};
use crate::application::commands::CreateMessageExportCommand;
use crate::application::queries::{QueryMessageEventsQuery, SearchMessagesQuery};
use crate::domain::read_repo::MessageStorage;
use crate::interface::grpc::convert::admin_messages::*;
use crate::interface::grpc::convert::ledger::{
    message_write_ledger_entry_to_proto, message_write_ledger_offset, message_write_ledger_query,
};

impl<M> StorageReaderGrpcHandler<M>
where
    M: MessageStorage + Send + Sync + Clone + 'static,
{
    pub(super) async fn search_messages(
        &self,
        request: Request<SearchMessagesRequest>,
    ) -> Result<Response<SearchMessagesResponse>, Status> {
        let ctx = self.admin_ctx(&request, MESSAGES_READ)?;

        let req = request.into_inner();

        // 解析时间范围
        let (start_time, end_time) = if let Some(time_range) = &req.time_range {
            let start = time_range
                .start_time
                .as_ref()
                .and_then(|ts| Utc.timestamp_millis_opt(*ts).single());
            let end = time_range
                .end_time
                .as_ref()
                .and_then(|ts| Utc.timestamp_millis_opt(*ts).single());
            (start, end)
        } else {
            (None, None)
        };

        let query = SearchMessagesQuery {
            filters: req.filters.iter().map(Into::into).collect(),
            start_time: start_time.map(|dt| dt.timestamp()).unwrap_or(0),
            end_time: end_time.map(|dt| dt.timestamp()).unwrap_or(0),
            limit: req.pagination.as_ref().map(|p| p.limit).unwrap_or(200),
        };

        match self.query_handler.handle_search_messages(&ctx, query).await {
            Ok(messages) => {
                // 转换消息为 proto 类型
                let proto_messages: Vec<flare_im_core_protocol_grpc_types::Message> = messages
                    .into_iter()
                    .map(|msg| message_to_proto(&msg))
                    .collect();

                let pagination = req.pagination.clone().map(|mut p| {
                    p.has_more = proto_messages.len() as i32 >= p.limit;
                    p
                });
                Ok(Response::new(SearchMessagesResponse {
                    messages: proto_messages,
                    pagination,
                }))
            }
            Err(err) => {
                error!(error = ?err, "Failed to search messages");
                Err(storage_failure(&err, StorageRead::Listing))
            }
        }
    }

    pub(super) async fn export_messages(
        &self,
        request: Request<ExportMessagesRequest>,
        idempotency_key: &str,
    ) -> Result<Response<ExportMessagesResponse>, Status> {
        let ctx = self.admin_ctx(&request, MESSAGES_EXPORT)?;
        let command = CreateMessageExportCommand::try_from((
            request.into_inner(),
            idempotency_key.to_owned(),
        ))?;

        match self.command_handler.create_export_task(&ctx, command).await {
            Ok(export_task_id) => Ok(Response::new(ExportMessagesResponse { export_task_id })),
            Err(err)
                if err.code() == Some(flare_im_server_runtime::error::ErrorCode::HttpConflict) =>
            {
                Err(GatewayError::rpc_status(
                    Code::AlreadyExists,
                    "IDEMPOTENCY_CONFLICT",
                    "idempotency key reused with different export filters",
                ))
            }
            Err(err) => {
                error!(error = ?err, "create message export task failed");
                Err(storage_failure(&err, StorageRead::Listing))
            }
        }
    }

    pub(super) async fn query_message_events(
        &self,
        request: Request<QueryMessageEventsRequest>,
    ) -> Result<Response<QueryMessageEventsResponse>, Status> {
        let ctx = self.admin_ctx(&request, MESSAGES_READ)?;
        let req = request.into_inner();
        let previous_cursor = req
            .pagination
            .as_ref()
            .map(|pagination| pagination.cursor.clone())
            .unwrap_or_default();
        let query = QueryMessageEventsQuery::try_from(req)?;
        let limit = query.records.limit;
        let message_id = query.records.message_id.clone();
        let page = self
            .query_handler
            .handle_query_message_events(&ctx, query)
            .await
            .map_err(|err| {
                error!(error = ?err, message_id = %message_id, "query_message_events failed");
                storage_failure(&err, StorageRead::Lookup)
            })?;
        Ok(Response::new(QueryMessageEventsResponse {
            events: page
                .items
                .iter()
                .map(|event| event.wire_event_or_placeholder())
                .collect(),
            pagination: Some(flare_im_core_protocol_grpc_types::common::Pagination {
                cursor: page.next_cursor,
                limit,
                has_more: page.has_more,
                previous_cursor,
                total_size: page.total_size,
            }),
        }))
    }

    pub(super) async fn query_message_write_ledger(
        &self,
        request: Request<QueryMessageWriteLedgerRequest>,
    ) -> Result<Response<QueryMessageWriteLedgerResponse>, Status> {
        let ctx = self.admin_ctx(&request, MESSAGES_READ)?;
        let req = request.into_inner();
        let offset = message_write_ledger_offset(req.pagination.as_ref());
        let query = message_write_ledger_query(&ctx, req)?;

        match self
            .query_handler
            .handle_query_message_write_ledger(&ctx, query.clone())
            .await
        {
            Ok((entries, has_more)) => {
                let entry_count = entries.len() as i64;
                let next_cursor = if has_more {
                    (offset + entry_count).to_string()
                } else {
                    String::new()
                };
                Ok(Response::new(QueryMessageWriteLedgerResponse {
                    entries: entries
                        .into_iter()
                        .map(message_write_ledger_entry_to_proto)
                        .collect(),
                    pagination: Some(flare_im_core_protocol_grpc_types::common::Pagination {
                        cursor: next_cursor,
                        limit: query.limit as i32,
                        has_more,
                        previous_cursor: offset.to_string(),
                        total_size: entry_count,
                    }),
                }))
            }
            Err(err) => {
                error!(error = ?err, app_id = %query.app_id, "query_message_write_ledger failed");
                Err(storage_failure(&err, StorageRead::Listing))
            }
        }
    }
}

impl From<AdminMessageQueryError> for Status {
    fn from(error: AdminMessageQueryError) -> Self {
        GatewayError::rpc_status(Code::InvalidArgument, error.code, &error.message)
    }
}

fn page_limit(pagination: Option<&flare_im_core_protocol_grpc_types::common::Pagination>) -> i32 {
    pagination.map_or(0, |page| page.limit)
}

#[tonic::async_trait]
impl<M> StorageAdminService for StorageReaderGrpcHandler<M>
where
    M: MessageStorage + Send + Sync + Clone + 'static,
{
    async fn search(
        &self,
        request: Request<AdminMessageQueryRequest>,
    ) -> Result<Response<AdminMessagePage>, Status> {
        let storage_request = build_storage_search_request(request.get_ref())?;
        let limit = page_limit(storage_request.pagination.as_ref());
        let result = self
            .search_messages(request.map(|_| storage_request))
            .await?;
        Ok(Response::new(admin_message_query_response(
            result.into_inner(),
            limit,
        )))
    }

    async fn get(
        &self,
        request: Request<AdminMessageDetailRequest>,
    ) -> Result<Response<AdminMessageDetail>, Status> {
        let storage_request = build_storage_get_message_request(&request.get_ref().message_id)?;
        let result = self.get_message(request.map(|_| storage_request)).await?;
        admin_message_detail_response(result.into_inner())
            .map(Response::new)
            .ok_or_else(|| Status::not_found("message not found"))
    }

    async fn list_events(
        &self,
        request: Request<AdminMessageEventsRequest>,
    ) -> Result<Response<AdminMessageEventsPage>, Status> {
        let payload = request.get_ref();
        let storage_request = build_storage_message_events_request(&payload.message_id, payload)?;
        let limit = page_limit(storage_request.pagination.as_ref());
        let result = self
            .query_message_events(request.map(|_| storage_request))
            .await?;
        Ok(Response::new(admin_message_events_response(
            result.into_inner(),
            limit,
        )))
    }

    async fn list_write_ledger(
        &self,
        request: Request<AdminMessageWriteLedgerRequest>,
    ) -> Result<Response<AdminMessageWriteLedgerPage>, Status> {
        let storage_request = build_storage_write_ledger_request(request.get_ref())?;
        let limit = page_limit(storage_request.pagination.as_ref());
        let result = self
            .query_message_write_ledger(request.map(|_| storage_request))
            .await?;
        Ok(Response::new(admin_message_write_ledger_response(
            result.into_inner(),
            limit,
        )))
    }

    async fn export(
        &self,
        request: Request<AdminMessageExportRequest>,
    ) -> Result<Response<ExportMessagesResponse>, Status> {
        let staff = management_app_staff(&request, MESSAGES_EXPORT)?;
        if staff.reason.as_deref().is_none_or(str::is_empty) {
            return Err(Status::permission_denied("signed audit reason required"));
        }
        let keys = request.metadata().get_all("idempotency-key");
        let mut keys = keys.iter();
        let key = keys
            .next()
            .and_then(|key| key.to_str().ok())
            .filter(|key| {
                !key.is_empty()
                    && key.len() <= 128
                    && key.bytes().all(|byte| byte.is_ascii_graphic())
            })
            .filter(|_| keys.next().is_none())
            .ok_or_else(|| Status::invalid_argument("one idempotency key is required"))?
            .to_owned();
        let storage_request = build_storage_message_export_request(request.get_ref())?;
        self.export_messages(request.map(|_| storage_request), &key)
            .await
    }
}
