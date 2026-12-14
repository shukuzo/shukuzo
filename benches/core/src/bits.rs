//! Bit lengths, store widths and bit orders decoded into Arrow and reconstructed, beside
//! scale-bits conversion and metadata-driven skipping on the same bytes.

use std::sync::Arc;

use arrow::array::{ArrayRef, BooleanBuilder, ListBuilder};
use arrow::datatypes::{DataType, Field};
use scale_bits::scale::format::{Format, OrderFormat, StoreFormat};
use scale_info::{PortableRegistry, Registry, TypeDef, TypeDefBitSequence};
use shukuzo_core::decode::program::Program;
use shukuzo_core::encode;

const COUNT: usize = 256;
const ROWS: usize = 1024;

pub(crate) fn run() {
    let mut registry = Registry::new();
    let id = registry.register_type(&scale_info::meta_type::<(u8, u16, u32, u64, ())>()).id;
    let registry: PortableRegistry = registry.into();
    let TypeDef::Tuple(tuple) = &registry.types[id as usize].ty.type_def else {
        panic!("store declarations form a tuple")
    };
    let ids: Vec<_> = tuple.fields.iter().map(|field| field.id).collect();
    for ((store, width), store_id) in [
        (StoreFormat::U8, 8),
        (StoreFormat::U16, 16),
        (StoreFormat::U32, 32),
        (StoreFormat::U64, 64),
    ]
    .into_iter()
    .zip(&ids)
    {
        for (order, name) in [(OrderFormat::Lsb0, "Lsb0"), (OrderFormat::Msb0, "Msb0")] {
            let mut registry = registry.clone();
            registry.types[ids[4] as usize].ty.path.segments = vec![name.into()];
            registry.types[id as usize].ty.type_def = TypeDef::BitSequence(TypeDefBitSequence {
                bit_store_type: (*store_id).into(),
                bit_order_type: ids[4].into(),
            });
            let schema = crate::columns::portable(registry, id);
            let program = Program::try_new(&schema, 0).unwrap();
            let format = Format::new(store, order);
            for bits in [0, 1, width + 1, 4096] {
                let values: Vec<Vec<bool>> = (0..COUNT)
                    .map(|row| (0..bits).map(|bit| (row + bit) % 3 == 0).collect())
                    .collect();
                let encoded: Vec<_> = values
                    .iter()
                    .map(|value| scale_bits::encode_using_format(value.iter().copied(), format))
                    .collect();
                for count in [1, 16, COUNT] {
                    let inputs: Vec<_> = encoded[..count].iter().map(Vec::as_slice).collect();
                    let bytes = inputs.iter().map(|input| input.len()).sum();
                    let mut rest = inputs.clone();
                    let mut decode = || {
                        crate::columns::finish(crate::columns::fill(
                            &program, &inputs, &mut rest, bytes,
                        ))
                    };
                    let column = Arc::clone(decode().value());
                    let library = || library(&inputs, format, program.field(), count * bits);
                    assert_eq!(column.as_ref(), library().as_ref());
                    let encode = || {
                        let bound = encode::rows(&schema, 0, column.as_ref()).unwrap();
                        (0..count)
                            .map(|row_index| bound.row(row_index).unwrap())
                            .collect::<Vec<_>>()
                    };
                    assert_eq!(encode(), encoded[..count]);
                    let name =
                        format!("{count} bit sequences of {bits} bits with {store:?} {order:?}");
                    let iterations = (ROWS / count) as u32;
                    shukuzo_test_utils::bench::bench(&format!("decode {name}"), iterations, decode);
                    shukuzo_test_utils::bench::bench(
                        &format!("read {name} with scale-bits into Arrow"),
                        iterations,
                        library,
                    );
                    shukuzo_test_utils::bench::bench(&format!("encode {name}"), iterations, encode);
                    shukuzo_test_utils::bench::bench(
                        &format!("write {name} with scale-bits"),
                        iterations,
                        || {
                            values[..count]
                                .iter()
                                .map(|value| {
                                    scale_bits::encode_using_format(value.iter().copied(), format)
                                })
                                .collect::<Vec<_>>()
                        },
                    );
                    crate::columns::measure_pass(&schema, &program, &inputs, &name, iterations);
                }
            }
        }
    }
}

fn library(inputs: &[&[u8]], format: Format, field: &Field, bits: usize) -> ArrayRef {
    let DataType::List(item) = field.data_type() else { panic!("bits form a list of booleans") };
    let mut builder = ListBuilder::with_capacity(BooleanBuilder::with_capacity(bits), inputs.len())
        .with_field(Arc::clone(item));
    for &input in inputs {
        let decoder = scale_bits::decode_using_format_from(input, format).unwrap();
        assert_eq!(decoder.encoded_size(), input.len());
        for bit in decoder {
            builder.values().append_value(bit.unwrap());
        }
        builder.append(true);
    }
    Arc::new(builder.finish())
}
