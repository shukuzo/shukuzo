use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::datatypes::Field;
use frame_metadata::v14::{ExtrinsicMetadata, RuntimeMetadataV14};
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::{Decode, DecodeAll as _, Encode};
use scale_decode::visitor::IgnoreVisitor;
use scale_info::{PortableRegistry, Registry, TypeInfo};
use shukuzo_core::decode::program::{Decoder, Program};
use shukuzo_core::encode;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::Schema;

const ROWS: usize = 4096;

pub(crate) fn schema<T: TypeInfo + 'static>() -> Schema {
    let mut registry = Registry::new();
    let id = registry.register_type(&scale_info::meta_type::<T>()).id;
    portable(registry.into(), id)
}

pub(crate) fn portable(types: PortableRegistry, id: u32) -> Schema {
    let metadata = metadata(types);
    Schema::try_new(Arc::new(metadata), &[0; 32], &[("value", id)]).unwrap()
}

pub(crate) fn metadata(types: PortableRegistry) -> RuntimeMetadataPrefixed {
    RuntimeMetadataPrefixed(
        frame_metadata::META_RESERVED,
        RuntimeMetadata::V14(RuntimeMetadataV14 {
            types,
            pallets: Vec::new(),
            extrinsic: ExtrinsicMetadata {
                ty: 0.into(),
                version: 4,
                signed_extensions: Vec::new(),
            },
            ty: 0.into(),
        }),
    )
}

pub(crate) fn fill<'p, 'i>(
    program: &'p Program,
    inputs: &[&'i [u8]],
    rest: &mut [&'i [u8]],
    bytes: usize,
) -> (Decoder<'p, 'i>, Charge) {
    rest.copy_from_slice(inputs);
    let mut charge = Charge::default();
    let decoder = program
        .decoder(inputs.len(), bytes, &mut charge)
        .unwrap()
        .extend(&mut *rest, &mut charge)
        .unwrap();
    assert!(rest.iter().all(|rest| rest.is_empty()));
    (decoder, charge)
}

pub(crate) fn finish<'p>(
    (decoder, mut charge): (Decoder<'p, '_>, Charge),
) -> shukuzo_core::decode::Column<'p> {
    decoder.finish(&mut charge).unwrap()
}

pub(crate) fn measure<T: Encode + Decode>(
    schema: &Schema,
    shape: &str,
    values: &[T],
    array: impl Fn(&[T], &Field) -> ArrayRef,
) {
    let encoded: Vec<_> = values.iter().map(Encode::encode).collect();
    let program = Program::try_new(schema, 0).unwrap();
    let field = &schema.columns()[0].1;
    for count in [1, 16, values.len()] {
        let values = &values[..count];
        let inputs: Vec<_> = encoded[..count].iter().map(Vec::as_slice).collect();
        let bytes = inputs.iter().map(|input| input.len()).sum();
        let mut rest = inputs.clone();
        let mut decode = || finish(fill(&program, &inputs, &mut rest, bytes));
        let column = Arc::clone(decode().value());
        assert_eq!(column.as_ref(), array(values, field).as_ref());
        let encode = || {
            let bound = encode::rows(schema, 0, column.as_ref()).unwrap();
            (0..count).map(|index| bound.row(index).unwrap()).collect::<Vec<_>>()
        };
        assert_eq!(encode(), encoded[..count]);
        let name = format!("{count} {shape}");
        let iterations = (ROWS / count) as u32;
        shukuzo_test_utils::bench::bench(&format!("decode {name}"), iterations, decode);
        shukuzo_test_utils::bench::bench(
            &format!("read {name} with parity-scale-codec into Arrow"),
            iterations,
            || {
                let values: Vec<_> =
                    inputs.iter().map(|input| T::decode_all(&mut &input[..]).unwrap()).collect();
                array(&values, field)
            },
        );
        shukuzo_test_utils::bench::bench(&format!("encode {name}"), iterations, encode);
        shukuzo_test_utils::bench::bench(
            &format!("write {name} with parity-scale-codec"),
            iterations,
            || values.iter().map(Encode::encode).collect::<Vec<_>>(),
        );
        measure_pass(schema, &program, &inputs, &name, iterations);
    }
}

pub(crate) fn measure_pass(
    schema: &Schema,
    program: &Program,
    inputs: &[&[u8]],
    name: &str,
    iterations: u32,
) {
    let id = schema.columns()[0].0;
    let pass = || {
        let mut remaining = 0;
        for &input in inputs {
            let mut input = input;
            program.pass(&mut input, &mut Charge::default()).unwrap();
            remaining += core::hint::black_box(input).len();
        }
        remaining
    };
    let skip = || {
        let mut remaining = 0;
        for &input in inputs {
            let mut input = input;
            scale_decode::visitor::decode_with_visitor(
                &mut input,
                id,
                schema.registry(),
                IgnoreVisitor::<PortableRegistry>::new(),
            )
            .unwrap();
            remaining += core::hint::black_box(input).len();
        }
        remaining
    };
    assert_eq!(pass(), 0, "program consumed {name}");
    assert_eq!(skip(), 0, "scale-decode consumed {name}");
    shukuzo_test_utils::bench::bench(&format!("pass over {name}"), iterations, pass);
    shukuzo_test_utils::bench::bench(&format!("skip {name} with scale-decode"), iterations, skip);
}
