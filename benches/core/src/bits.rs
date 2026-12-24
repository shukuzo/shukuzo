//! Bit lengths, store widths and bit orders, beside scale-bits.

use std::sync::Arc;

use arrow::array::{ArrayRef, BooleanBuilder, ListBuilder};
use arrow::datatypes::{DataType, Field};
use scale_bits::scale::format::{Format, OrderFormat, StoreFormat};
use scale_info::{TypeDef, TypeDefBitSequence};

use crate::payload_cases;
use crate::support::schema;

pub(crate) fn run() {
    let (registry, id) = schema::registry::<(u8, u16, u32, u64, ())>();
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
            let declared = schema::from_registry(registry, id);
            let format = Format::new(store, order);
            for bits in [0, 1, width + 1, 4096] {
                let values: Vec<Vec<bool>> = (0..payload_cases::MAX_ROWS)
                    .map(|row| (0..bits).map(|bit| (row + bit) % 3 == 0).collect())
                    .collect();
                let encode = |values: &[Vec<bool>]| -> Vec<_> {
                    values
                        .iter()
                        .map(|value| scale_bits::encode_using_format(value.iter().copied(), format))
                        .collect()
                };
                let encoded = encode(&values);
                for count in payload_cases::BATCHES {
                    let inputs: Vec<_> = encoded[..count].iter().map(Vec::as_slice).collect();
                    crate::columns::round_trip(
                        &declared,
                        &format!("{count} bit sequences of {bits} bits with {store:?} {order:?}"),
                        &inputs,
                        ("scale-bits", |inputs| {
                            array(inputs, format, &declared.field, count * bits)
                        }),
                        ("scale-bits", |_| encode(&values[..count])),
                    );
                }
            }
        }
    }
}

fn array(inputs: &[&[u8]], format: Format, field: &Field, bits: usize) -> ArrayRef {
    let DataType::List(item) = field.data_type() else { panic!("bits form a list of booleans") };
    let mut builder = ListBuilder::with_capacity(BooleanBuilder::with_capacity(bits), inputs.len())
        .with_field(Arc::clone(item));
    for &input in inputs {
        let decoder = scale_bits::decode_using_format_from(input, format).unwrap();
        for bit in decoder {
            builder.values().append_value(bit.unwrap());
        }
        builder.append(true);
    }
    Arc::new(builder.finish())
}
