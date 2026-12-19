use std::sync::Arc;

use arrow::datatypes::{DataType, Field};

pub(crate) fn construct(field: &Field) -> Field {
    #[expect(clippy::wildcard_enum_match_arm, reason = "Arrow declarations retain every leaf type")]
    let data = match field.data_type() {
        DataType::Struct(fields) => {
            DataType::Struct(fields.iter().map(|child| Arc::new(construct(child))).collect())
        }
        DataType::List(child) => DataType::List(Arc::new(construct(child))),
        DataType::FixedSizeList(child, width) => {
            DataType::FixedSizeList(Arc::new(construct(child)), *width)
        }
        leaf => leaf.clone(),
    };
    field.clone().with_data_type(data)
}
