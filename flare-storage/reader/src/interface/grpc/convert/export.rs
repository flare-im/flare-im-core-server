//! 消息导出：wire 请求 + 幂等键 → [`CreateMessageExportCommand`]。

use flare_im_core_protocol_grpc::storage::ExportMessagesRequest;
use tonic::Status;

use crate::application::commands::CreateMessageExportCommand;
use crate::domain::aggregate::ExportFilter;

impl TryFrom<(ExportMessagesRequest, String)> for CreateMessageExportCommand {
    type Error = Status;

    fn try_from((req, idempotency_key): (ExportMessagesRequest, String)) -> Result<Self, Status> {
        let conversation_id = req.conversation_id.trim();
        if conversation_id.is_empty() {
            return Err(Status::invalid_argument("conversation_id is required"));
        }
        let time_range = req
            .time_range
            .ok_or_else(|| Status::invalid_argument("time_range is required"))?;
        let start_time = time_range
            .start_time
            .ok_or_else(|| Status::invalid_argument("time_range.start_time is required"))?;
        let end_time = time_range
            .end_time
            .ok_or_else(|| Status::invalid_argument("time_range.end_time is required"))?;
        if end_time <= start_time {
            return Err(Status::invalid_argument(
                "time_range.end_time must be greater than start_time",
            ));
        }
        Ok(Self {
            conversation_id: conversation_id.to_string(),
            start_time,
            end_time,
            filters: req
                .filters
                .into_iter()
                .map(|filter| ExportFilter {
                    field: filter.field,
                    op: filter.op,
                    values: filter.values,
                })
                .collect(),
            idempotency_key,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn export_rejects_an_unbounded_request() {
        let status = CreateMessageExportCommand::try_from((
            ExportMessagesRequest {
                conversation_id: "conv-a".into(),
                ..Default::default()
            },
            "export-key".to_string(),
        ))
        .expect_err("bounded export request is required");
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(status.message(), "time_range is required");
    }
}
