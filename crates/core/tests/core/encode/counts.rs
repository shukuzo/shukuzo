use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{ArrayRef, BinaryArray, BinaryViewArray, FixedSizeBinaryArray};
use parity_scale_codec::Encode;
use scale_info::{PortableRegistry, PortableType, Registry, TypeInfo};
use shukuzo_core::decode::program::Program;
use shukuzo_core::encode;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::Schema;

use crate::support::{decode, schema};

#[test]
fn encoding_byte_arrays_bind_without_allocating_and_allocate_each_output_once() {
    let mut registry = Registry::new();
    let variable = registry.register_type(&scale_info::meta_type::<Vec<u8>>()).id;
    let fixed = registry.register_type(&scale_info::meta_type::<[u8; 32]>()).id;
    let schema = Schema::try_new(
        schema::metadata::metadata(Arc::new(registry.into())),
        &schema::IDENTITY,
        &[("bytes", variable), ("fixed", fixed)],
    )
    .unwrap();
    for column in 0..schema.columns().len() {
        let _ = Program::try_new(&schema, column).unwrap();
    }
    for width in [0, 32, 4096] {
        for count in [1, 16, 256] {
            let values = (0..=count).map(|row| vec![row as u8; width]).collect::<Vec<_>>();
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
                let array = array.slice(1, count);
                let (encode, calls) = shukuzo_test_utils::allocations::counted(|| {
                    encode::rows(&schema, column, array.as_ref()).unwrap()
                });
                assert_eq!(calls.allocations, 0, "{count} rows of {width} bytes");
                assert_eq!(calls.bytes, 0);
                for row in (0..count).rev() {
                    let expected = if column == 0 {
                        values[row + 1].encode()
                    } else {
                        [(row + 1) as u8; 32].encode()
                    };
                    let (encoded, calls) =
                        shukuzo_test_utils::allocations::counted(|| encode.row(row).unwrap());
                    assert_eq!(encoded, expected);
                    assert_eq!(calls.allocations, 1);
                    assert_eq!(calls.bytes, encoded.len() as u64);
                }
            }
        }
    }
}

#[test]
fn encoding_empty_arrays_allocates_neither_bindings_nor_rows() {
    let schema = schema::schema::<[u32; 0]>();
    let program = Program::try_new(&schema, 0).unwrap();
    for count in [1, 16, 256] {
        let mut inputs = vec![&[][..]; count + 1];
        let mut charge = Charge::default();
        let column = program
            .decoder(count + 1, 0, &mut charge)
            .unwrap()
            .extend(&mut inputs, &mut charge)
            .unwrap()
            .finish(&mut charge)
            .unwrap();
        let array = column.value().slice(1, count);
        let (encode, calls) = shukuzo_test_utils::allocations::counted(|| {
            encode::rows(&schema, 0, array.as_ref()).unwrap()
        });
        assert_eq!(calls.allocations, 0);
        assert_eq!(calls.bytes, 0);
        for row in (0..count).rev() {
            let (encoded, calls) =
                shukuzo_test_utils::allocations::counted(|| encode.row(row).unwrap());
            assert_eq!(encoded, [0_u32; 0].encode());
            assert_eq!(calls.allocations, 0);
            assert_eq!(calls.bytes, 0);
        }
    }
}

fn check<T: Encode + TypeInfo + 'static>(value: T) {
    let schema = schema::schema::<T>();
    let program = Program::try_new(&schema, 0).unwrap();
    let bytes = value.encode();
    for count in [1, 16, 256] {
        let mut inputs = vec![bytes.as_slice(); count + 1];
        let mut charge = Charge::default();
        let column = program
            .decoder(count + 1, (count + 1) * bytes.len(), &mut charge)
            .unwrap()
            .extend(&mut inputs, &mut charge)
            .unwrap()
            .finish(&mut charge)
            .unwrap();
        let array = column.value().slice(1, count);
        let (encode, calls) = shukuzo_test_utils::allocations::counted(|| {
            encode::rows(&schema, 0, array.as_ref()).unwrap()
        });
        assert_eq!(calls.allocations, 0);
        assert_eq!(calls.bytes, 0);
        for row in (0..count).rev() {
            let (encoded, calls) =
                shukuzo_test_utils::allocations::counted(|| encode.row(row).unwrap());
            assert_eq!(encoded, bytes);
            assert_eq!(calls.allocations, 1);
            assert_eq!(calls.bytes, bytes.len() as u64);
        }
    }
}
#[test]
fn encoding_fixed_integer_arrays_binds_without_allocating_and_allocates_each_output_once() {
    check([u16::MAX; 4]);
    check(core::array::from_fn::<_, 64, _>(|index| 0x8123_4567 + index as u32));
    check([u64::MAX; 4]);
    check([i8::MIN; 4]);
    check([i16::MIN; 4]);
    check([i32::MIN; 4]);
    check(core::array::from_fn::<_, 64, _>(|index| i64::MIN + index as i64));
}

#[derive(Encode, TypeInfo)]
struct Tree {
    value: u64,
    children: Vec<Self>,
}

fn schemas() -> [Schema; 2] {
    let mut registry = Registry::new();
    let root = registry.register_type(&scale_info::meta_type::<Tree>()).id;
    let primitive = registry.register_type(&scale_info::meta_type::<u64>()).id;
    let registry: PortableRegistry = registry.into();
    [0, 1024].map(|extra| {
        let mut registry = registry.clone();
        let primitive = registry.types[primitive as usize].ty.clone();
        for _ in 0..extra {
            registry
                .types
                .push(PortableType { id: registry.types.len() as u32, ty: primitive.clone() });
        }
        Schema::try_new(
            schema::metadata::metadata(Arc::new(registry)),
            &schema::IDENTITY,
            &[("value", root)],
        )
        .unwrap()
    })
}

fn tree() -> Vec<u8> {
    Tree { value: 7, children: vec![Tree { value: 11, children: Vec::new() }] }.encode()
}

#[test]
fn encoding_binding_allocations_ignore_unrelated_types() {
    let bytes = tree();
    let counts = schemas().map(|schema| {
        let column = decode::column(&schema, 0, &mut bytes.as_slice()).unwrap();
        let (encode, calls) = shukuzo_test_utils::allocations::counted(|| {
            encode::rows(&schema, 0, column.value().as_ref()).unwrap()
        });
        assert_eq!(encode.row(0).unwrap(), bytes);
        (calls.allocations, calls.bytes)
    });
    assert_eq!(counts[0], counts[1]);
}

#[test]
fn encoding_row_allocations_ignore_unrelated_types() {
    let bytes = tree();
    let counts = schemas().map(|schema| {
        let column = decode::column(&schema, 0, &mut bytes.as_slice()).unwrap();
        let encode = encode::rows(&schema, 0, column.value().as_ref()).unwrap();
        core::array::from_fn::<_, 16, _>(|_| {
            let (encoded, calls) =
                shukuzo_test_utils::allocations::counted(|| encode.row(0).unwrap());
            assert_eq!(encoded, bytes);
            (calls.allocations, calls.bytes)
        })
    });
    assert_eq!(counts[0], counts[1]);
}

#[test]
fn decoding_reuses_the_compiled_root_without_allocating() {
    let schema = schema::schema::<Tree>();
    let first = Program::try_new(&schema, 0).unwrap();
    let (second, calls) =
        shukuzo_test_utils::allocations::counted(|| Program::try_new(&schema, 0).unwrap());
    assert_eq!(calls.allocations, 0);
    assert_eq!(calls.bytes, 0);
    drop(schema);
    let bytes = tree();
    for program in [&first, &second] {
        let mut input = bytes.as_slice();
        program.pass(&mut input, &mut Charge::default()).unwrap();
        assert_eq!(input, [0_u8; 0]);
    }
}

#[test]
fn encoding_root_option_binds_without_allocating() {
    let schema = schema::schema::<Option<u32>>();
    let encoded = [Some(7_u32).encode(), None::<u32>.encode()];
    let inputs = encoded.iter().map(Vec::as_slice).collect::<Vec<_>>();
    let program = Program::try_new(&schema, 0).unwrap();
    let column = decode::rows(&program, &inputs).unwrap();
    let (encode, calls) = shukuzo_test_utils::allocations::counted(|| {
        encode::rows(&schema, 0, column.value().as_ref()).unwrap()
    });
    assert_eq!(calls.allocations, 0);
    assert_eq!(calls.bytes, 0);
    for (index, bytes) in encoded.iter().enumerate() {
        assert_eq!(encode.row(index).unwrap(), *bytes);
    }
}

#[derive(Encode, TypeInfo)]
enum Call {
    Number(u32),
    Amount(u64),
}

#[test]
fn encoding_single_member_variants_borrow_the_program() {
    let schema = schema::schema::<Call>();
    let encoded = [Call::Number(7).encode(), Call::Amount(11).encode()];
    let inputs = encoded.iter().map(Vec::as_slice).collect::<Vec<_>>();
    let program = Program::try_new(&schema, 0).unwrap();
    let column = decode::rows(&program, &inputs).unwrap();
    let (encode, calls) = shukuzo_test_utils::allocations::counted(|| {
        encode::rows(&schema, 0, column.value().as_ref()).unwrap()
    });
    assert_eq!(calls.allocations, 0);
    assert_eq!(calls.bytes, 0);
    for (index, bytes) in encoded.iter().enumerate() {
        assert_eq!(encode.row(index).unwrap(), *bytes);
    }
}

#[derive(Encode, TypeInfo)]
struct Record {
    block: u32,
    balance: u64,
    account: [u8; 32],
    pair: (u16, i8),
}

#[test]
fn encoding_struct_and_map_allocate_each_output_once() {
    let record = Record { block: 7, balance: 11, account: [13; 32], pair: (17, -19) }.encode();
    let map = (0..4_u32).map(|key| (key, u64::from(key) * 7)).collect::<BTreeMap<_, _>>().encode();
    for (schema, bytes) in
        [(schema::schema::<Record>(), record), (schema::schema::<BTreeMap<u32, u64>>(), map)]
    {
        let column = decode::column(&schema, 0, &mut bytes.as_slice()).unwrap();
        let encode = encode::rows(&schema, 0, column.value().as_ref()).unwrap();
        for _ in 0..16 {
            let (encoded, calls) =
                shukuzo_test_utils::allocations::counted(|| encode.row(0).unwrap());
            assert_eq!(encoded, bytes);
            assert_eq!(calls.allocations, 1);
            assert_eq!(calls.bytes, bytes.len() as u64);
        }
    }
}

#[test]
fn encoding_map_rows_bind_without_allocating_and_allocate_each_output_once() {
    let schema = schema::schema::<BTreeMap<u32, u64>>();
    let program = Program::try_new(&schema, 0).unwrap();
    for entries in [0_u32, 4, 64] {
        let bytes =
            (0..entries).map(|key| (key, u64::from(key) * 7)).collect::<BTreeMap<_, _>>().encode();
        for count in [1, 16, 256] {
            let mut inputs = vec![bytes.as_slice(); count];
            let mut charge = Charge::default();
            let column = program
                .decoder(count, count * bytes.len(), &mut charge)
                .unwrap()
                .extend(&mut inputs, &mut charge)
                .unwrap()
                .finish(&mut charge)
                .unwrap();
            for offset in [0, count / 2] {
                let values = column.value().slice(offset, count - offset);
                let (encode, calls) = shukuzo_test_utils::allocations::counted(|| {
                    encode::rows(&schema, 0, values.as_ref()).unwrap()
                });
                assert_eq!(calls.allocations, 0);
                assert_eq!(calls.bytes, 0);
                for row in 0..values.len() {
                    let (encoded, calls) =
                        shukuzo_test_utils::allocations::counted(|| encode.row(row).unwrap());
                    assert_eq!(encoded, bytes);
                    assert_eq!(calls.allocations, 1);
                    assert_eq!(calls.bytes, bytes.len() as u64);
                }
            }
        }
    }
}
