use crate::decode::DecodeError;
use crate::decode::program::Program;
use crate::encode::{self, EncodeError};
use crate::error::ErrorKind;
use crate::memory::Charge;
use crate::schema::Schema;
use crate::schema::tests::{IDENTITY, metadata};
use arrow::array::{
    Array as _, ArrayRef, BinaryArray, BinaryViewArray, FixedSizeBinaryArray, StructArray,
};
use parity_scale_codec::{Decode as _, Encode as _};
use scale_info::{PortableRegistry, Registry, TypeInfo, meta_type};
use shukuzo_test_utils::allocations::counted;
use std::sync::Arc;

#[derive(parity_scale_codec::Encode, TypeInfo)]
struct Tree {
    value: u64,
    children: Vec<Self>,
}

fn encodes_rows(
    schema: &Schema,
    values: &[Vec<u8>],
    column: usize,
    array: &ArrayRef,
    count: usize,
    width: usize,
) {
    let array = array.slice(1, count);
    for prefix in [0, 8, 16] {
        let encode = encode::prefixed(schema, column, array.as_ref(), prefix).unwrap();
        for row in (0..count).rev() {
            let expected = if column == 0 {
                values[row + 1].encode()
            } else {
                [(row + 1).to_le_bytes()[0]; 32].encode()
            };
            let encoded = encode.row(row).unwrap();
            assert_eq!(encoded[..prefix], vec![0; prefix]);
            assert_eq!(encoded[prefix..], expected, "{width} bytes in {:?}", array.data_type());
        }
    }
}

#[test]
fn byte_rows_encode_from_each_byte_array() {
    let mut registry = Registry::new();
    let variable = registry.register_type(&meta_type::<Vec<u8>>()).id;
    let fixed = registry.register_type(&meta_type::<[u8; 32]>()).id;
    let schema = Schema::new(
        metadata(PortableRegistry::from(registry)),
        &IDENTITY,
        &[("bytes", variable), ("fixed", fixed)],
    )
    .unwrap();
    for width in [0, 32, 4096] {
        for count in [1, 16, 256] {
            let values: Vec<Vec<u8>> =
                (0..=count).map(|row: usize| vec![row.to_le_bytes()[0]; width]).collect();
            let mut arrays: Vec<(usize, ArrayRef)> = vec![
                (0, Arc::new(BinaryArray::from_iter_values(&values))),
                (0, Arc::new(BinaryViewArray::from_iter_values(&values))),
            ];
            if width == 32 {
                arrays.push((
                    1,
                    Arc::new(
                        FixedSizeBinaryArray::try_from_iter(values.iter().map(Vec::as_slice))
                            .unwrap(),
                    ),
                ));
            }
            for (column, array) in arrays {
                encodes_rows(&schema, &values, column, &array, count, width);
            }
        }
    }
}

#[test]
fn text_and_optional_integer_rows_allocate_each_output_once() {
    fn check<T: parity_scale_codec::Encode + TypeInfo + 'static>(value: T) {
        let mut registry = Registry::new();
        let root = registry.register_type(&meta_type::<T>()).id;
        let schema =
            Schema::new(metadata(PortableRegistry::from(registry)), &IDENTITY, &[("value", root)])
                .unwrap();
        let expected = value.encode();
        let program = Program::new(&schema, 0).unwrap();
        let mut charge = Charge::default();
        let decoder = program.decoder(1, expected.len(), &mut charge).unwrap();
        let (decoder, rest) = decoder.append(&expected, &mut charge).unwrap();
        assert_eq!(rest, [0_u8; 0]);
        let column = decoder.finish(&mut charge).unwrap();
        for prefix in [0, 8, 16] {
            let rows = encode::prefixed(&schema, 0, column.value().as_ref(), prefix).unwrap();
            let (encoded, calls) = counted(|| rows.row(0).unwrap());
            assert_eq!(encoded[..prefix], vec![0; prefix], "prefix {prefix}");
            assert_eq!(encoded[prefix..], expected, "prefix {prefix}");
            assert_eq!(calls.allocations, 1, "prefix {prefix}");
            assert_eq!(usize::try_from(calls.bytes).unwrap(), encoded.len(), "prefix {prefix}");
        }
    }

    check(String::new());
    check("test".repeat(1024));
    check(Some(u32::MAX));
    check(None::<u32>);
}

#[test]
fn empty_array_rows_need_no_item_ranges() {
    let mut registry = Registry::new();
    let root = registry.register_type(&meta_type::<[u32; 0]>()).id;
    let schema =
        Schema::new(metadata(PortableRegistry::from(registry)), &IDENTITY, &[("value", root)])
            .unwrap();
    let program = Program::new(&schema, 0).unwrap();
    for count in [1, 16, 256] {
        let mut inputs = vec![&[][..]; count + 1];
        let mut charge = Charge::default();
        let decoder = program.decoder(count + 1, 0, &mut charge).unwrap();
        let column = decoder.extend(&mut inputs, &mut charge).unwrap().finish(&mut charge).unwrap();
        let array = column.value().slice(1, count);
        for prefix in [0, 8, 16] {
            let encode = encode::prefixed(&schema, 0, array.as_ref(), prefix).unwrap();
            for row in (0..count).rev() {
                assert_eq!(encode.row(row).unwrap(), vec![0; prefix]);
            }
            let error = encode.row(count).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Source);
            assert!(matches!(error, EncodeError::MissingRow { ty } if ty == root));
        }
    }
}

const _: () = assert!(
    size_of::<Tree>() == size_of::<u64>() + size_of::<Vec<Tree>>(),
    "a tree is its value and its children, with no padding",
);

#[test]
fn decoding_then_encoding_many_values_shares_one_program() {
    let mut registry = Registry::new();
    let root = registry.register_type(&meta_type::<Tree>()).id;
    let schema =
        Schema::new(metadata(PortableRegistry::from(registry)), &IDENTITY, &[("value", root)])
            .unwrap();
    let bytes =
        Tree { value: 7, children: vec![Tree { value: 11, children: Vec::new() }] }.encode();
    for rows in [1, 32] {
        let program = Program::new(&schema, 0).unwrap();
        let mut inputs = vec![bytes.as_slice(); rows];
        let mut charge = Charge::default();
        let decoder = program.decoder(rows, rows * bytes.len(), &mut charge).unwrap();
        let column = decoder.extend(&mut inputs, &mut charge).unwrap().finish(&mut charge).unwrap();
        assert!(inputs.iter().all(|input| input.is_empty()));
        let encode = encode::rows(&schema, 0, column.value().as_ref()).unwrap();
        for _ in 0_u8..2 {
            for row in 0..rows {
                assert_eq!(encode.row(row).unwrap(), bytes);
            }
        }
    }
    let cloned = schema.clone();
    assert!(core::ptr::eq(schema.program(0).unwrap(), cloned.program(0).unwrap()));
    let whole = Program::selected(&schema, 0, &[Vec::new()]).unwrap();
    assert_eq!(whole.field(), schema.program(0).unwrap().field());
}

#[test]
fn encoding_a_struct_with_an_option_and_unit_round_trips() {
    let mut registry = Registry::new();
    let root = registry.register_type(&meta_type::<(u32, Option<u64>, ())>()).id;
    let schema =
        Schema::new(metadata(PortableRegistry::from(registry)), &IDENTITY, &[("value", root)])
            .unwrap();
    let bytes = (7_u32, Some(11_u64), ()).encode();
    let program = Program::new(&schema, 0).unwrap();
    let mut charge = Charge::default();
    let (decoder, rest) =
        program.decoder(1, bytes.len(), &mut charge).unwrap().append(&bytes, &mut charge).unwrap();
    assert_eq!(rest, <[u8; 0]>::default());
    let column = decoder.finish(&mut charge).unwrap();
    for _ in 0_u8..32 {
        let encode = encode::rows(&schema, 0, column.value().as_ref()).unwrap();
        assert_eq!(encode.row(0).unwrap(), bytes);
    }
}

#[test]
fn encoding_refused_recursive_row_does_not_change_the_next_row() {
    let mut registry = Registry::new();
    let root = registry.register_type(&meta_type::<Tree>()).id;
    let schema =
        Schema::new(metadata(PortableRegistry::from(registry)), &IDENTITY, &[("value", root)])
            .unwrap();
    let bytes = Tree { value: 7, children: Vec::new() }.encode();
    let program = Program::new(&schema, 0).unwrap();
    let mut inputs = [bytes.as_slice(); 2];
    let mut charge = Charge::default();
    let decoder = program.decoder(2, 2 * bytes.len(), &mut charge).unwrap();
    let column = decoder.extend(&mut inputs, &mut charge).unwrap().finish(&mut charge).unwrap();
    let decoded = column.value().as_any().downcast_ref::<StructArray>().unwrap();
    let mut deep = Vec::new();
    for _ in 0..crate::scale::MAX_RECURSION + 2 {
        7_u64.encode_to(&mut deep);
        parity_scale_codec::Compact(1_u32).encode_to(&mut deep);
    }
    deep.extend_from_slice(&bytes);
    let short = Vec::from(&bytes[..bytes.len() - 1]);
    for invalid in [short.as_slice(), deep.as_slice()] {
        let mut columns = Vec::from(decoded.columns());
        let replaced: ArrayRef = Arc::new(BinaryArray::from(vec![invalid, bytes.as_slice()]));
        columns[0] = replaced;
        let value = StructArray::new(decoded.fields().clone(), columns, decoded.nulls().cloned());
        let encode = encode::rows(&schema, 0, &value).unwrap();
        let error = encode.row(0).unwrap_err();
        let EncodeError::InvalidOpaque { ty: _, source } = error else { panic!("{error:?}") };
        if invalid == short {
            assert!(
                matches!(source, DecodeError::Decode(codec) if codec == u8::decode(&mut &[][..]).unwrap_err())
            );
        } else {
            assert!(matches!(source, DecodeError::RecursionTooDeep));
        }
        assert_eq!(encode.row(1).unwrap(), bytes);
        assert_eq!(encode.row(1).unwrap(), bytes);
    }
}
