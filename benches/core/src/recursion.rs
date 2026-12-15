//! Recursive values represented by their canonical SCALE bytes, with depth and row count
//! varied independently, beside metadata validation and direct Arrow construction or copying.

use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray as _, BinaryViewBuilder};
use parity_scale_codec::Encode;
use scale_decode::visitor::IgnoreVisitor;
use scale_info::{PortableRegistry, TypeInfo};

use crate::columns;

const COUNT: usize = 256;
const ROWS: usize = 1024;

#[derive(Encode, TypeInfo)]
struct Node {
    value: u32,
    next: Option<Box<Self>>,
}

pub(crate) fn run() {
    let declared = columns::schema::<Node>();
    let program = declared.program();
    let id = declared.id;
    let validate = |mut input: &[u8]| {
        scale_decode::visitor::decode_with_visitor(
            &mut input,
            id,
            declared.registry(),
            IgnoreVisitor::<PortableRegistry>::new(),
        )
        .unwrap();
        assert_eq!(input, [0_u8; 0]);
    };
    for depth in [0, 4, 16, 64] {
        let encoded: Vec<_> = (0..COUNT)
            .map(|row| {
                let mut node = Node { value: row as u32, next: None };
                for level in 0..depth {
                    node = Node { value: (row + level) as u32, next: Some(Box::new(node)) };
                }
                node.encode()
            })
            .collect();
        for count in [1, 16, COUNT] {
            let inputs: Vec<_> = encoded[..count].iter().map(Vec::as_slice).collect();
            let mut rest = inputs.clone();
            let mut decode = || columns::finish(columns::fill(&program, &inputs, &mut rest));
            let column = Arc::clone(decode().value());
            let library = || -> ArrayRef {
                let mut encoded = BinaryViewBuilder::with_capacity(count);
                for &input in &inputs {
                    validate(input);
                    encoded.append_value(input);
                }
                Arc::new(encoded.finish())
            };
            assert_eq!(column.as_ref(), library().as_ref());
            let encode = || {
                (0..count).map(|index| declared.encode(column.as_ref(), index)).collect::<Vec<_>>()
            };
            assert_eq!(encode(), encoded[..count]);
            let copy = || {
                let values = column.as_binary_view();
                (0..count)
                    .map(|row| {
                        let input = values.value(row);
                        validate(input);
                        input.to_vec()
                    })
                    .collect::<Vec<_>>()
            };
            assert_eq!(copy(), encoded[..count]);
            let name = format!("{count} recursive values of depth {depth}");
            let iterations = (ROWS / count) as u32;
            shukuzo_test_utils::bench::bench(&format!("decode {name}"), iterations, decode);
            shukuzo_test_utils::bench::bench(
                &format!("read {name} with scale-decode into Arrow"),
                iterations,
                library,
            );
            shukuzo_test_utils::bench::bench(&format!("encode {name}"), iterations, encode);
            shukuzo_test_utils::bench::bench(
                &format!("validate and copy {name} with scale-decode"),
                iterations,
                copy,
            );
            columns::measure_pass(&declared, &program, &inputs, &name, iterations);
        }
    }
}
