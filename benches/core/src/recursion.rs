//! Recursive values represented by their canonical SCALE bytes, with depth and row count
//! varied independently, beside metadata validation and direct Arrow construction or copying.

use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray as _, BinaryBuilder, FixedSizeBinaryArray, StructArray};
use arrow::datatypes::DataType;
use parity_scale_codec::Encode;
use scale_decode::visitor::IgnoreVisitor;
use scale_info::{PortableRegistry, TypeInfo};
use shukuzo_core::decode::program::Program;
use shukuzo_core::encode;

use crate::columns::schema;

const COUNT: usize = 256;
const ROWS: usize = 1024;

#[derive(Encode, TypeInfo)]
struct Node {
    value: u32,
    next: Option<Box<Self>>,
}

pub(crate) fn run() {
    let schema = schema::<Node>();
    let program = Program::try_new(&schema, 0).unwrap();
    let id = schema.columns()[0].0;
    let DataType::Struct(fields) = program.field().data_type() else {
        panic!("recursive values hold encoded bytes and metadata identity")
    };
    let validate = |mut input: &[u8]| {
        scale_decode::visitor::decode_with_visitor(
            &mut input,
            id,
            schema.registry(),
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
            let bytes = inputs.iter().map(|input| input.len()).sum();
            let mut rest = inputs.clone();
            let mut decode = || {
                crate::columns::finish(crate::columns::fill(&program, &inputs, &mut rest, bytes))
            };
            let column = Arc::clone(decode().value());
            let library = || -> ArrayRef {
                let mut encoded = BinaryBuilder::with_capacity(count, bytes);
                for &input in &inputs {
                    validate(input);
                    encoded.append_value(input);
                }
                let identities =
                    FixedSizeBinaryArray::try_from_iter(core::iter::repeat_n([0_u8; 32], count))
                        .unwrap();
                Arc::new(StructArray::new(
                    fields.clone(),
                    vec![Arc::new(encoded.finish()), Arc::new(identities)],
                    None,
                ))
            };
            assert_eq!(column.as_ref(), library().as_ref());
            let encode = || {
                let bound = encode::rows(&schema, 0, column.as_ref()).unwrap();
                (0..count).map(|index| bound.row(index).unwrap()).collect::<Vec<_>>()
            };
            assert_eq!(encode(), encoded[..count]);
            let copy = || {
                let value = column.as_struct();
                let values = value.column(0).as_binary::<i32>();
                let identities = value.column(1).as_fixed_size_binary();
                (0..count)
                    .map(|row| {
                        assert_eq!(identities.value(row), [0_u8; 32]);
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
            crate::columns::measure_pass(&schema, &program, &inputs, &name, iterations);
        }
    }
}
