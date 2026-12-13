//! Field declarations with independent widths, depths and leaf types.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field};

pub(crate) fn cases<F: FnMut(usize, usize, &str, &Field, &Field)>(mut check: F) {
    for count in [1, 16, 256] {
        for depth in [0, 1, 4] {
            for (shape, leaves, targets) in [
                ("binary", vec![DataType::Binary], vec![DataType::BinaryView]),
                ("text", vec![DataType::Utf8], vec![DataType::Utf8View]),
                (
                    "mixed",
                    vec![DataType::Binary, DataType::Utf8, DataType::UInt32],
                    vec![DataType::BinaryView, DataType::Utf8View, DataType::UInt32],
                ),
            ] {
                if count == 1 && shape == "mixed" {
                    continue;
                }
                let source = declaration(count, depth, &leaves);
                let expected = declaration(count, depth, &targets);
                check(count, depth, shape, &source, &expected);
            }
        }
    }
}

fn declaration(count: usize, depth: usize, leaves: &[DataType]) -> Field {
    let fields = (0..count)
        .map(|index| {
            let mut field = Field::new(
                format!("field_{index}"),
                leaves[index % leaves.len()].clone(),
                index % 2 == 0,
            )
            .with_metadata(HashMap::from([("type".to_owned(), index.to_string())]));
            for at in 0..depth {
                let data = match at % 3 {
                    0 => DataType::List(Arc::new(field)),
                    1 => DataType::FixedSizeList(Arc::new(field), 4),
                    2 => DataType::Struct(vec![Arc::new(field)].into()),
                    _ => unreachable!("three container kinds"),
                };
                field = Field::new(format!("level_{at}"), data, at % 2 == 0)
                    .with_metadata(HashMap::from([("level".to_owned(), at.to_string())]));
            }
            Arc::new(field)
        })
        .collect();
    Field::new("value", DataType::Struct(fields), true)
        .with_metadata(HashMap::from([("kind".to_owned(), "record".to_owned())]))
}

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
