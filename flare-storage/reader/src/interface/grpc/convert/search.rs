//! 管理检索的过滤条件。

use crate::domain::aggregate::FilterExpression;

impl From<&flare_proto::common::FilterExpression> for FilterExpression {
    fn from(p: &flare_proto::common::FilterExpression) -> Self {
        Self {
            field: p.field.clone(),
            operator: format!(
                "{:?}",
                flare_proto::common::FilterOperator::try_from(p.op)
                    .unwrap_or(flare_proto::common::FilterOperator::Eq)
            ),
            value: p.values.join(","),
        }
    }
}
