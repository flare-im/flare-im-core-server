//! 管理检索的过滤条件。

use crate::domain::aggregate::FilterExpression;

impl From<&flare_im_core_protocol_grpc_types::common::FilterExpression> for FilterExpression {
    fn from(p: &flare_im_core_protocol_grpc_types::common::FilterExpression) -> Self {
        Self {
            field: p.field.clone(),
            operator: format!(
                "{:?}",
                flare_im_core_protocol_grpc_types::common::FilterOperator::try_from(p.op)
                    .unwrap_or(flare_im_core_protocol_grpc_types::common::FilterOperator::Eq)
            ),
            value: p.values.join(","),
        }
    }
}
