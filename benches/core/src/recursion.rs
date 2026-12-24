//! Recursive values, kept as their canonical SCALE bytes, with depth and row count varied
//! independently, beside validating the bytes by type and copying them.

use std::sync::Arc;

use arrow::array::{AsArray as _, BinaryArray};
use parity_scale_codec::Encode;
use scale_info::TypeInfo;

use crate::support::schema;
use crate::{columns, payload_cases};

#[derive(Encode, TypeInfo)]
struct Node {
    value: u32,
    next: Option<Box<Self>>,
}

pub(crate) fn run() {
    let declared = schema::schema::<Node>();
    let validate = |mut input: &[u8]| {
        columns::skip(&mut input, declared.id, declared.registry());
        assert_eq!(input, b"");
    };
    for depth in [0, 4, 16, 64] {
        let encoded: Vec<_> = (0..payload_cases::MAX_ROWS)
            .map(|row| {
                let mut node = Node { value: row as u32, next: None };
                for level in 0..depth {
                    node = Node { value: (row + level) as u32, next: Some(Box::new(node)) };
                }
                node.encode()
            })
            .collect();
        for count in payload_cases::BATCHES {
            let inputs: Vec<_> = encoded[..count].iter().map(Vec::as_slice).collect();
            columns::round_trip(
                &declared,
                &format!("{count} recursive values of depth {depth}"),
                &inputs,
                ("scale-decode", |inputs| {
                    Arc::new(BinaryArray::from_iter_values(
                        inputs.iter().inspect(|input| validate(input)),
                    ))
                }),
                ("scale-decode", |column| {
                    let values = column.as_binary::<i32>();
                    (0..count)
                        .map(|row| {
                            let input = values.value(row);
                            validate(input);
                            input.to_vec()
                        })
                        .collect()
                }),
            );
        }
    }
}
