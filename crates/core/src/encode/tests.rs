use std::sync::Arc;

use arrow::array::{
    Array as _, ArrayRef, BinaryArray, BinaryViewArray, FixedSizeBinaryArray, StructArray,
};
use parity_scale_codec::{Decode as _, Encode as _};
use scale_info::{PortableRegistry, Registry, TypeInfo};

use crate::decode::DecodeError;
use crate::decode::program::Program;
use crate::encode::{self, EncodeError};
use crate::error::ErrorKind;
use crate::memory::Charge;
use crate::schema::{Schema, tests};

#[derive(parity_scale_codec::Encode, TypeInfo)]
struct Tree {
    value: u64,
    children: Vec<Self>,
}

#[test]
fn byte_rows_encode_from_each_byte_array() {
    let mut registry = Registry::new();
    let variable = registry.register_type(&scale_info::meta_type::<Vec<u8>>()).id;
    let fixed_id = registry.register_type(&scale_info::meta_type::<[u8; 32]>()).id;
    let empty = registry.register_type(&scale_info::meta_type::<[u32; 0]>()).id;
    let schema = Schema::try_new(
        tests::metadata(PortableRegistry::from(registry)),
        &tests::IDENTITY,
        &[("bytes", variable), ("fixed", fixed_id), ("empty", empty)],
    )
    .unwrap();
    let program = Program::try_new(&schema, 2).unwrap();
    let mut charge = Charge::default();
    let decoder = program.decoder(2, 0, &mut charge).unwrap();
    let column =
        decoder.extend(&mut [&[][..]; 2], &mut charge).unwrap().finish(&mut charge).unwrap();
    let bytes = [Vec::new(), vec![1_u8; 32]];
    let fixed = FixedSizeBinaryArray::try_from_iter([[0; 32], [1; 32]].into_iter()).unwrap();
    let cases: [(usize, ArrayRef, Vec<u8>); 4] = [
        (0, Arc::new(BinaryArray::from_iter_values(&bytes)), bytes[1].encode()),
        (0, Arc::new(BinaryViewArray::from_iter_values(&bytes)), bytes[1].encode()),
        (1, Arc::new(fixed), [1_u8; 32].encode()),
        (2, Arc::clone(column.value()), Vec::new()),
    ];
    for (root, array, expected) in cases {
        let slice = array.slice(1, 1);
        let encode = encode::prefixed(&schema, root, slice.as_ref(), 8).unwrap();
        let encoded = encode.row(0).unwrap();
        assert_eq!(encoded[..8], [0; 8]);
        assert_eq!(encoded[8..], expected);
        let error = encode.row(1).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Source);
        assert!(matches!(error, EncodeError::MissingRow { ty } if ty == schema.columns()[root].0));
    }
}

fn check<T: parity_scale_codec::Encode + TypeInfo + 'static>(value: T) {
    let mut registry = Registry::new();
    let root = registry.register_type(&scale_info::meta_type::<T>()).id;
    let schema = Schema::try_new(
        tests::metadata(PortableRegistry::from(registry)),
        &tests::IDENTITY,
        &[("value", root)],
    )
    .unwrap();
    let expected = value.encode();
    let program = Program::try_new(&schema, 0).unwrap();
    let mut charge = Charge::default();
    let decoder = program.decoder(1, expected.len(), &mut charge).unwrap();
    let (decoder, rest) = decoder.append(&expected, &mut charge).unwrap();
    assert_eq!(rest, [0_u8; 0]);
    let column = decoder.finish(&mut charge).unwrap();
    for prefix in [0, 8, 16] {
        let rows = encode::prefixed(&schema, 0, column.value().as_ref(), prefix).unwrap();
        let (encoded, calls) = shukuzo_test_utils::allocations::counted(|| rows.row(0).unwrap());
        assert_eq!(encoded[..prefix], vec![0; prefix], "prefix {prefix}");
        assert_eq!(encoded[prefix..], expected, "prefix {prefix}");
        assert_eq!(calls.allocations, 1, "prefix {prefix}");
        assert_eq!(usize::try_from(calls.bytes).unwrap(), encoded.len(), "prefix {prefix}");
    }
}
#[test]
fn text_and_optional_integer_rows_allocate_each_output_once() {
    check(String::new());
    check("test".repeat(1024));
    check(Some(u32::MAX));
    check(None::<u32>);
}

const _: () = assert!(
    size_of::<Tree>() == size_of::<u64>() + size_of::<Vec<Tree>>(),
    "a tree is its value and its children, with no padding",
);

#[test]
fn encoding_refused_recursive_row_does_not_change_the_next_row() {
    let mut registry = Registry::new();
    let root = registry.register_type(&scale_info::meta_type::<Tree>()).id;
    let schema = Schema::try_new(
        tests::metadata(PortableRegistry::from(registry)),
        &tests::IDENTITY,
        &[("value", root)],
    )
    .unwrap();
    let bytes = Tree { value: 7, children: Vec::new() }.encode();
    let program = Program::try_new(&schema, 0).unwrap();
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
