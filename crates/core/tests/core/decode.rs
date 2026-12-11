#![expect(
    trivial_numeric_casts,
    reason = "the `parity_scale_codec::Encode` derive casts each variant index"
)]

use core::ops::ControlFlow;
use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::array::{Array as _, AsArray as _, BooleanArray, Decimal256Array, StructArray};
use arrow::datatypes::{DataType, Field, UInt32Type};
use frame_decode::storage::StorageHasher;
use parity_scale_codec::{Compact, CompactAs, Decode, Encode, Input};
use scale_bits::scale::encode_using_format;
use scale_bits::scale::format::Format;
use scale_info::{PortableRegistry, Registry, TypeDef, TypeDefPrimitive, TypeInfo, meta_type};
use scale_type_resolver::{BitsOrderFormat, BitsStoreFormat};
use shukuzo_core::decode::program::Program;
use shukuzo_core::decode::{DecodeError, select};
use shukuzo_core::encode::EncodeError;
use shukuzo_core::error::ErrorKind;
use shukuzo_core::memory::{Charge, MemoryError};
use shukuzo_core::schema::{Schema, SchemaError};
use shukuzo_core::storage::{KeyBatch, StorageError};
use shukuzo_core::{encode, storage};

use crate::support::decode;
use crate::support::schema::schema;

mod scan;
mod vectors;

#[path = "../../../../docs/types/crates.rs"]
mod crates_example;

#[test]
fn documented_block_decode_consumes_the_complete_input() {
    crates_example::main().unwrap();
}

/// The key suffix the inverse rebuilds from `key`'s typed `row` through `storage::key`.
fn reencoded(
    key: &KeyBatch<'_>,
    schema: &Schema,
    hashers: &[StorageHasher],
    row: usize,
) -> Vec<u8> {
    key.columns()
        .enumerate()
        .flat_map(|(column, (_, value))| {
            storage::key(hashers[column], schema, column, value.as_ref()).unwrap().row(row).unwrap()
        })
        .collect()
}

fn decode(schema: &Schema, inputs: &[&[u8]]) -> Result<decode::Decoded, DecodeError> {
    decode::rows(&Program::new(schema, 0)?, inputs)
}

fn round_trip<T: Encode + TypeInfo + 'static>(value: &T) {
    let schema = schema::<T>();
    let bytes = value.encode();

    let row = decode(&schema, &[&bytes]).unwrap();
    let native = arrow::compute::cast(
        row.value(),
        shukuzo_core::schema::view(&schema.columns()[0].1).data_type(),
    )
    .unwrap();
    assert_eq!(encode::rows(&schema, 0, native.as_ref()).unwrap().row(0).unwrap(), bytes);
    assert_eq!(row.value().len(), 1);
}

#[derive(CompactAs, Encode, TypeInfo)]
pub struct Amount(pub u128);

#[derive(CompactAs, Encode, TypeInfo)]
pub struct Count {
    pub value: u64,
}

#[derive(Encode, TypeInfo)]
pub enum Choice {
    #[codec(index = 3)]
    Empty,
    #[codec(index = 129)]
    Optional(Option<Option<()>>),
    #[codec(index = 255)]
    Amount { value: Amount, change: i128 },
}

#[derive(Encode, TypeInfo)]
pub struct Record {
    pub amount: Amount,
    pub compact: Compact<u64>,
    pub options: Vec<Option<Option<bool>>>,
    pub choice: Choice,
    pub words: [u16; 3],
    pub bytes: Vec<u8>,
    pub name: String,
}

#[test]
fn typed_row_reencodes_to_bytes() {
    round_trip(&false);
    round_trip(&true);
    round_trip(&u8::MAX);
    round_trip(&u16::MAX);
    round_trip(&u32::MAX);
    round_trip(&u64::MAX);
    round_trip(&u128::MAX);
    round_trip(&i8::MIN);
    round_trip(&i16::MIN);
    round_trip(&i32::MIN);
    round_trip(&i64::MIN);
    round_trip(&i128::MIN);
    round_trip(&i128::MAX);
    round_trip(&Compact(0_u8));
    round_trip(&Compact(u16::MAX));
    round_trip(&Compact(u32::MAX));
    round_trip(&Compact(u64::MAX));
    round_trip(&Compact(u128::MAX));
    round_trip(&Compact(Amount(u128::MAX)));
    round_trip(&Compact(Count { value: u64::MAX }));
    round_trip(&Compact(()));
    round_trip(&());
    round_trip(&((),));
    round_trip(&[0_u8; 0]);
    round_trip(&[0_u8; 32]);
    round_trip(&[0_u16; 0]);
    round_trip(&[1_u16, 2, 3]);
    round_trip(&Vec::<()>::new());
    round_trip(&vec![(); 20]);
    round_trip(&None::<()>);
    round_trip(&Some(()));
    round_trip(&None::<Option<()>>);
    round_trip(&Some(None::<()>));
    round_trip(&Some(Some(())));
    round_trip(&Choice::Empty);
    round_trip(&Choice::Optional(None));
    round_trip(&Choice::Optional(Some(None)));
    round_trip(&Choice::Optional(Some(Some(()))));
    round_trip(&Record {
        amount: Amount(u128::MAX),
        compact: Compact(u64::MAX),
        options: vec![None, Some(None), Some(Some(false)), Some(Some(true))],
        choice: Choice::Amount { value: Amount(2), change: i128::MIN },
        words: [0, 127, u16::MAX],
        bytes: vec![0, 255, 17],
        name: "SCALE \u{d55c}\u{ae00} \u{1f980}".into(),
    });

    let schema = schema::<(u128, i128)>();
    let bytes = (u128::MAX, i128::MIN).encode();
    let row = decode(&schema, &[&bytes]).unwrap();
    let value = row.value();
    let value = value.as_any().downcast_ref::<StructArray>().unwrap();
    let unsigned = value.column(0).as_any().downcast_ref::<Decimal256Array>().unwrap().value(0);
    let signed = value.column(1).as_any().downcast_ref::<Decimal256Array>().unwrap().value(0);
    assert_eq!(unsigned.to_string(), u128::MAX.to_string());
    assert_eq!(signed.to_string(), i128::MIN.to_string());
}

#[test]
fn decode_consumes_input() {
    let boolean = schema::<bool>();
    let mut cursor = &[1, 0][..];
    assert!(matches!(
        decode::column(&boolean, 1, &mut cursor),
        Err(DecodeError::InvalidSchema(SchemaError::UnknownColumn))
    ));
    let _ = decode::column(&boolean, 0, &mut cursor).unwrap();
    assert_eq!(cursor, [0]);
    assert!(matches!(decode(&boolean, &[&[2]]), Err(DecodeError::Decode(_))));
    assert!(matches!(decode(&boolean, &[&[]]), Err(DecodeError::Decode(_))));
    let compact = schema::<Compact<u32>>();
    assert!(matches!(decode(&compact, &[&[1, 0]]), Err(DecodeError::Decode(_))));
    let string = schema::<String>();
    assert!(matches!(decode(&string, &[&[4, 255]]), Err(DecodeError::MalformedText(_))));
    assert!(matches!(
        decode(&schema::<char>(), &[&0xD800_u32.encode()]),
        Err(DecodeError::InvalidChar { code: 0xD800 })
    ));
    for (schema, bytes) in [
        (schema::<Vec<u8>>(), vec![1, 0]),
        (schema::<Vec<u32>>(), vec![1, 0]),
        (schema::<Compact<u8>>(), vec![1, 0]),
        (schema::<Compact<u64>>(), vec![1, 0]),
        (schema::<Compact<u128>>(), vec![1, 0]),
    ] {
        assert!(matches!(decode(&schema, &[&bytes]), Err(DecodeError::Decode(_))));
    }
    let character = schema::<char>();
    let bytes = ('\u{1f980}' as u32).encode();
    let _ = decode(&character, &[&bytes]).unwrap();
    let unit = schema::<()>();
    let row = decode(&unit, &[&[]]).unwrap();
    assert!(row.value().as_any().downcast_ref::<BooleanArray>().unwrap().value(0));
}

#[derive(Encode, TypeInfo)]
pub struct Node {
    pub number: u16,
    pub next: Option<Box<Self>>,
    pub children: Vec<Self>,
}

#[derive(Encode, TypeInfo)]
pub enum Branch {
    End,
    Next(Box<Self>),
}

#[derive(Encode, TypeInfo)]
pub enum Left {
    End,
    Right(Box<Right>),
}

#[derive(Encode, TypeInfo)]
pub struct Right {
    pub value: u128,
    pub next: Option<Box<Left>>,
}

#[test]
fn recursive_keys_and_values_are_their_bytes() {
    let value = Node {
        number: 1,
        next: Some(Box::new(Node { number: 2, next: None, children: vec![] })),
        children: vec![Node { number: 3, next: None, children: vec![] }],
    };
    let schema = schema::<Node>();
    let bytes = value.encode();

    let row = decode(&schema, &[&bytes]).unwrap();
    let root = row.value().as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(root.num_columns(), 2);
    assert_eq!(
        root.column(0).as_any().downcast_ref::<arrow::array::BinaryArray>().unwrap().value(0),
        bytes
    );
    let programs = decode::programs(&schema);
    let key = KeyBatch::new(
        &programs,
        &[StorageHasher::Identity],
        &[&value.encode()],
        &mut Charge::default(),
    )
    .unwrap();
    assert_eq!(reencoded(&key, &schema, &[StorageHasher::Identity], 0), value.encode());
    round_trip(&Left::Right(Box::new(Right {
        value: u128::MAX,
        next: Some(Box::new(Left::Right(Box::new(Right {
            value: 0,
            next: Some(Box::new(Left::End)),
        })))),
    })));
}

#[test]
fn values_decode_consecutive_records() {
    let node = |number, children| Node { number, next: None, children };
    let first =
        Node { number: 1, next: Some(Box::new(node(2, vec![]))), children: vec![] }.encode();
    let second = node(3, vec![node(4, vec![])]).encode();
    let schema = schema::<Node>();
    let id = schema.columns()[0].0;
    let types = BTreeSet::from([id]);
    let input = [first.as_slice(), &second, &second, &[0xAA]].concat();
    let at = |bytes: &[u8]| (bytes.as_ptr() as usize - input.as_ptr() as usize, bytes.len());

    let scanner = Program::scanner(&schema, 0, &types, &mut Charge::default()).unwrap();
    let mut records = Vec::new();
    let mut cursor = &input[..first.len() + second.len() + 1];
    let _ = scanner
        .scan::<(), _>(&mut cursor, 2, &mut Charge::default(), |position, record, found| {
            records.push((
                position,
                record,
                found.iter().map(|(id, range)| (*id, &record[range.clone()])).collect::<Vec<_>>(),
            ));
            ControlFlow::Continue(())
        })
        .unwrap();
    assert_eq!(cursor, &[second[0]]);
    let [(0, one, first_found), (1, two, second_found)] = records.as_slice() else {
        panic!("two records at positions 0 and 1")
    };
    assert_eq!((at(one), at(two)), ((0, first.len()), (first.len(), second.len())));
    assert_eq!((*one, *two), (first.as_slice(), second.as_slice()));
    let found = |found: &[(u32, &[u8])]| {
        found.iter().map(|(ty, bytes)| (*ty, at(bytes))).collect::<Vec<_>>()
    };
    assert_eq!(
        found(first_found.as_slice()),
        [(id, (0, first.len())), (id, (3, node(2, vec![]).encode().len()))]
    );
    assert_eq!(
        found(second_found.as_slice()),
        [
            (id, (first.len(), second.len())),
            (id, (first.len() + 4, node(4, vec![]).encode().len()))
        ]
    );

    let mut cursor = input.as_slice();
    let _ = scanner
        .scan::<(), _>(&mut cursor, 0, &mut Charge::default(), |_, _, _| panic!("no record"))
        .unwrap();
    assert_eq!(at(cursor), (0, input.len()));

    let truncated = &input[..first.len() + second.len() - 1];
    let mut cursor = truncated;
    let mut positions = Vec::new();
    let result = scanner.scan::<(), _>(&mut cursor, 2, &mut Charge::default(), |position, _, _| {
        positions.push(position);
        ControlFlow::Continue(())
    });
    assert!(matches!(result, Err(DecodeError::UnexpectedEnd | DecodeError::Decode(_))));
    assert_eq!(positions, [0]);

    let mut cursor = input.as_slice();
    let mut positions = Vec::new();
    let result = scanner.scan(&mut cursor, 3, &mut Charge::default(), |position, _, _| {
        positions.push(position);
        if position == 1 {
            return ControlFlow::Break(position);
        }
        ControlFlow::Continue(())
    });
    assert!(matches!(result, Ok(ControlFlow::Break(1))));
    assert_eq!(positions, [0, 1]);
    assert_eq!(at(cursor), (first.len() + second.len(), second.len() + 1));
    for _ in 0..2 {
        let page = first.clone();
        let mut cursor = page.as_slice();
        let mut seen = 0;
        let _ = scanner
            .scan::<(), _>(&mut cursor, 1, &mut Charge::default(), |position, record, found| {
                assert_eq!(position, 0);
                assert_eq!(record, first);
                assert_eq!(
                    found,
                    &[(id, 0..first.len()), (id, 3..3 + node(2, vec![]).encode().len())]
                );
                seen += 1;
                ControlFlow::Continue(())
            })
            .unwrap();
        assert_eq!(seen, 1);
        assert_eq!(cursor, [0_u8; 0]);
        drop(page);
    }
}

#[test]
fn a_scan_refused_its_reports_leaves_the_program_reusable() {
    let schema = schema::<Node>();
    let id = schema.columns()[0].0;
    let types = BTreeSet::from([id]);
    let small = Node { number: 1, next: None, children: vec![] }.encode();
    let large = Node {
        number: 1,
        next: None,
        children: (0..20).map(|number| Node { number, next: None, children: vec![] }).collect(),
    }
    .encode();
    // The first room for reports holds eight; a larger request is the reports growing.
    let first = 3 * 8 * size_of::<(u32, core::ops::Range<usize>)>();

    let scanner = Program::scanner(&schema, 0, &types, &mut Charge::default()).unwrap();
    let (mut measured, sizes) = decode::reservations(1_000_000);
    let _ = scanner
        .scan::<(), _>(&mut large.as_slice(), 1, &mut measured, |_, _, _| ControlFlow::Continue(()))
        .unwrap();
    let limit = sizes
        .lock()
        .unwrap()
        .windows(2)
        .find(|pair| pair[1] - pair[0] > first)
        .expect("the large scan grows its report buffer")[1]
        - 1;
    let error = scanner
        .scan::<(), _>(&mut large.as_slice(), 1, &mut decode::limited(limit), |_, _, _| {
            panic!("refused partial record")
        })
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Exhausted);
    assert!(
        matches!(error, DecodeError::InsufficientMemory { requested } if requested > first),
        "{error:?}"
    );
    let mut seen = 0;
    let _ = scanner
        .scan::<(), _>(
            &mut small.as_slice(),
            1,
            &mut decode::limited(limit),
            |position, record, found| {
                assert_eq!(position, 0);
                assert_eq!(record, small);
                assert_eq!(found, &[(id, 0..small.len())]);
                seen += 1;
                ControlFlow::Continue(())
            },
        )
        .unwrap();
    assert_eq!(seen, 1);
}

#[test]
fn decode_all_is_exact_and_bounded() {
    #[derive(Debug)]
    struct Charge;

    impl Decode for Charge {
        fn decode<I: Input>(input: &mut I) -> Result<Self, parity_scale_codec::Error> {
            for bytes in <[u32; 2]>::decode(input)? {
                input.on_before_alloc_mem(bytes as usize)?;
            }
            Ok(Self)
        }
    }

    #[derive(parity_scale_codec::Decode, Encode)]
    struct Nested(Option<Box<Self>>);
    let nested = |depth| (0..depth).fold(Nested(None), |inner, _| Nested(Some(Box::new(inner))));
    let body = vec![vec![7u8; 3]; 2];
    assert_eq!(shukuzo_core::scale::decode_all::<Vec<Vec<u8>>>(&body.encode()).unwrap(), body);
    assert_eq!(
        shukuzo_core::scale::decode_all::<Vec<Vec<u8>>>(&[body.encode(), vec![0]].concat()),
        Err(shukuzo_core::scale::ScaleError::UnexpectedBytes { count: 1 })
    );
    let memory = shukuzo_core::scale::MAX_DECODE_BYTES as u32;
    for (charges, accepted) in [
        ([0, 0], true),
        ([memory, 0], true),
        ([0, memory], true),
        ([memory - 1, 1], true),
        ([memory / 2, memory / 2], true),
        ([memory + 1, 0], false),
        ([0, memory + 1], false),
        ([memory, 1], false),
        ([memory / 2, memory / 2 + 1], false),
    ] {
        let result = shukuzo_core::scale::decode_all::<Charge>(&charges.encode());
        if accepted {
            let _ = result.unwrap();
        } else {
            assert_eq!(
                result.unwrap_err(),
                shukuzo_core::scale::ScaleError::Decode(parity_scale_codec::Error::from(
                    "Heap memory limit exceeded while decoding"
                )),
                "{charges:?}"
            );
        }
    }
    let limit = shukuzo_core::scale::MAX_DEPTH;
    let _ = shukuzo_core::scale::decode_all::<Nested>(&nested(limit).encode()).unwrap();
    assert!(matches!(
        shukuzo_core::scale::decode_all::<Nested>(&nested(limit + 1).encode()),
        Err(shukuzo_core::scale::ScaleError::Decode(_))
    ));
}

#[test]
fn decode_preserves_the_first_error() {
    let null = |schema: &Schema, root| -> Result<_, DecodeError> {
        let program = Program::new(schema, root)?;
        let mut charge = Charge::default();
        let mut decoder = program.decoder(0, 0, &mut charge)?;
        decoder.append_null(&mut charge)?;
        Ok(Arc::clone(decoder.finish(&mut charge)?.value()))
    };
    let absent = schema::<[u16; 3]>();

    assert!(matches!(
        null(&absent, 1),
        Err(DecodeError::InvalidSchema(SchemaError::UnknownColumn))
    ));
    assert!(null(&schema::<[u16; 3]>(), 0).unwrap().is_null(0));
    let units = schema::<Vec<()>>();

    assert!(matches!(
        decode(&units, &[&Compact(u64::MAX).encode()]),
        Err(DecodeError::ColumnTooLong { ty: _, items: u64::MAX })
    ));

    let schema = schema::<Vec<bool>>();
    for length in [2_u32, 10_000] {
        let mut bytes = Compact(length).encode();
        bytes.push(2);
        bytes.extend(core::iter::repeat_n(1, length as usize - 1));

        assert!(matches!(
            decode::column(&schema, 0, &mut bytes.as_slice()),
            Err(DecodeError::Decode(_))
        ));
    }
}

#[derive(Encode, TypeInfo)]
enum Tree {
    Value(bool),
    Branch(Vec<Self>),
}

#[test]
fn decode_nesting_is_bounded() {
    #[expect(
        clippy::disallowed_methods,
        reason = "the test owns a thread whose small stack makes unbounded recursion overflow."
    )]
    std::thread::Builder::new()
        .stack_size(512 << 10)
        .spawn(|| {
            let branch = schema::<Branch>();
            let mut bytes = vec![1; 256];
            bytes.push(0);

            let _ = decode(&branch, &[&bytes]).unwrap();
            let mut deeper = vec![1; 257];
            deeper.push(0);
            assert!(matches!(decode(&branch, &[&deeper]), Err(DecodeError::RecursionTooDeep)));
            round_trip(&Tree::Branch(vec![Tree::Value(true)]));
            let schema = schema::<Vec<Tree>>();
            let mut failing = Compact(2_u32).encode();
            failing.extend([0, 2]);
            for _ in 0..10_000 {
                failing.push(1);
                failing.extend(Compact(1_u32).encode());
            }
            failing.extend([0, 1]);
            assert!(matches!(decode(&schema, &[&failing]), Err(DecodeError::Decode(_))));
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn integer_256_consumes_only_its_field() {
    let mut registry = Registry::new();
    let id = registry.register_type(&meta_type::<([u8; 32], u32)>()).id;
    let mut registry: PortableRegistry = registry.into();
    let TypeDef::Tuple(tuple) = &registry.types[id as usize].ty.type_def else { panic!("tuple") };
    let integer = tuple.fields[0].id;
    for primitive in [TypeDefPrimitive::U256, TypeDefPrimitive::I256] {
        registry.types[integer as usize].ty.type_def = TypeDef::Primitive(primitive);
        let schema = Schema::new(
            crate::support::schema::metadata::metadata(Arc::new(registry.clone())),
            &crate::support::schema::IDENTITY,
            &[("value", id)],
        )
        .unwrap();
        let bytes = ([255_u8; 32], 0x1234_5678_u32).encode();
        let _ = decode(&schema, &[&bytes]).unwrap();
    }
}

/// A 256-bit integer left out of a selection is passed over by its 32 bytes, wherever it stands.
#[test]
fn unselected_integer_256_passes_its_bytes() {
    let mut registry = Registry::new();
    let id = registry.register_type(&meta_type::<([u8; 32], u32)>()).id;
    let mut registry: PortableRegistry = registry.into();
    let TypeDef::Tuple(tuple) = &registry.types[id as usize].ty.type_def else { panic!("tuple") };
    let integer = tuple.fields[0].id;
    for primitive in [TypeDefPrimitive::U256, TypeDefPrimitive::I256] {
        registry.types[integer as usize].ty.type_def = TypeDef::Primitive(primitive);
        let schema = Schema::new(
            crate::support::schema::metadata::metadata(Arc::new(registry.clone())),
            &crate::support::schema::IDENTITY,
            &[("value", id)],
        )
        .unwrap();
        let bytes = ([255_u8; 32], 0x1234_5678_u32).encode();
        let program = Program::selected(&schema, 0, &[vec![1]]).unwrap();
        let mut charge = Charge::default();
        let (decoder, rest) =
            program.decoder(1, 0, &mut charge).unwrap().append(&bytes, &mut charge).unwrap();
        assert_eq!(rest, [0_u8; 0]);
        let column = decoder.finish(&mut charge).unwrap();
        let value = column.value().as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(
            value.column(0).as_any().downcast_ref::<arrow::array::UInt32Array>().unwrap().value(0),
            0x1234_5678
        );
    }
}

#[test]
fn bit_rows_reject_noncanonical_padding() {
    let mut registry = Registry::new();
    let root = registry.register_type(&meta_type::<(u8, u16, u32, u64, ())>()).id;
    let mut registry: PortableRegistry = registry.into();
    let TypeDef::Tuple(tuple) = &registry.types[root as usize].ty.type_def else { panic!("tuple") };
    let ids: Vec<_> = tuple.fields.iter().map(|field| field.id).collect();
    for ((store, width), id) in [
        (BitsStoreFormat::U8, 8_usize),
        (BitsStoreFormat::U16, 16),
        (BitsStoreFormat::U32, 32),
        (BitsStoreFormat::U64, 64),
    ]
    .into_iter()
    .zip(&ids)
    {
        for (order, name) in [(BitsOrderFormat::Lsb0, "Lsb0"), (BitsOrderFormat::Msb0, "Msb0")] {
            registry.types[ids[4] as usize].ty.path.segments = vec![name.into()];
            registry.types[root as usize].ty.type_def =
                TypeDef::BitSequence(scale_info::TypeDefBitSequence {
                    bit_store_type: (*id).into(),
                    bit_order_type: ids[4].into(),
                });
            let schema = Schema::new(
                crate::support::schema::metadata::metadata(Arc::new(registry.clone())),
                &crate::support::schema::IDENTITY,
                &[("value", root)],
            )
            .unwrap();
            for length in
                [0, 1, 3, width - 1, width, width + 1, 2 * width - 1, 2 * width, 2 * width + 1]
            {
                let bytes = encode_using_format(
                    (0..length).map(|bit| bit.is_multiple_of(3)),
                    Format::new(store, order),
                );
                let mut followed = bytes.clone();
                followed.push(0x5A);
                let mut input = followed.as_slice();
                let row = decode::column(&schema, 0, &mut input).unwrap();
                assert_eq!(input, [0x5A]);
                assert_eq!(
                    encode::rows(&schema, 0, row.value().as_ref()).unwrap().row(0).unwrap(),
                    bytes
                );
                if length.is_multiple_of(width) {
                    continue;
                }
                let used = length % width;
                let padding = match order {
                    BitsOrderFormat::Lsb0 => used..width,
                    BitsOrderFormat::Msb0 => 0..width - used,
                };
                for bit in padding {
                    let mut tampered = bytes.clone();
                    let offset = tampered.len() - width / 8 + bit / 8;
                    tampered[offset] |= 1 << (bit % 8);
                    assert!(
                        matches!(
                            decode::column(&schema, 0, &mut tampered.as_slice()),
                            Err(DecodeError::InvalidPadding { .. })
                        ),
                        "{store:?} {order:?} length {length} padding bit {bit}"
                    );
                }
            }
        }
    }
}

#[test]
fn a_storage_key_part_must_decode_its_text() {
    let schema = schema::<String>();
    let programs = decode::programs(&schema);
    let hashers = [StorageHasher::Identity];
    let invalid = [4, 0xFF];
    let typed = KeyBatch::new(&programs, &hashers, &[&invalid], &mut Charge::default());
    assert!(matches!(typed, Err(StorageError::InvalidKey(_))));
    let projected = KeyBatch::selected(
        &programs,
        &hashers,
        &[&invalid],
        Some(&[false]),
        &mut Charge::default(),
    );
    assert!(matches!(projected, Err(StorageError::InvalidKey(_))));
    let result =
        storage::key_parts(&programs, &hashers, &invalid, &mut Charge::default(), |_, _| {
            panic!("invalid key has no reversible part");
        });
    assert!(matches!(result, Err(StorageError::InvalidKey(_))));
}

#[test]
fn storage_key_reconstructs_hashers() {
    let mut registry = Registry::new();
    let id = registry.register_type(&meta_type::<u32>()).id;
    let schema = Schema::new(
        crate::support::schema::metadata::metadata(Arc::new(registry.into())),
        &crate::support::schema::IDENTITY,
        &[
            ("identity", id),
            ("twox_concat", id),
            ("blake_concat", id),
            ("twox128", id),
            ("twox256", id),
            ("blake128", id),
            ("blake256", id),
        ],
    )
    .unwrap();
    let hashers = [
        StorageHasher::Identity,
        StorageHasher::Twox64Concat,
        StorageHasher::Blake2_128Concat,
        StorageHasher::Twox128,
        StorageHasher::Twox256,
        StorageHasher::Blake2_128,
        StorageHasher::Blake2_256,
    ];
    let value = 0x1234_5678_u32.encode();
    let mut suffix = value.clone();
    suffix.extend_from_slice(&sp_crypto_hashing::twox_64(&value));
    suffix.extend_from_slice(&value);
    suffix.extend_from_slice(&sp_crypto_hashing::blake2_128(&value));
    suffix.extend_from_slice(&value);
    suffix.extend_from_slice(&sp_crypto_hashing::twox_128(&value));
    suffix.extend_from_slice(&sp_crypto_hashing::twox_256(&value));
    suffix.extend_from_slice(&sp_crypto_hashing::blake2_128(&value));
    suffix.extend_from_slice(&sp_crypto_hashing::blake2_256(&value));

    let programs = decode::programs(&schema);
    let mut parts = Vec::new();
    storage::key_parts(&programs, &hashers, &suffix, &mut Charge::default(), |part, bytes| {
        parts.push((part, bytes));
    })
    .unwrap();
    assert_eq!(parts, [(0, value.as_slice()), (1, &value), (2, &value)]);
    let key = KeyBatch::new(&programs, &hashers, &[&suffix], &mut Charge::default()).unwrap();
    assert_eq!(reencoded(&key, &schema, &hashers, 0), suffix);
    for (index, (field, value)) in key.columns().enumerate() {
        let expected = if index < 3 {
            DataType::UInt32
        } else {
            DataType::FixedSizeBinary(hashers[index].len_excluding_key() as i32)
        };
        assert_eq!(field.data_type(), &expected);
        assert_eq!(value.data_type(), &expected);
    }
    for (part, offset) in [(1, 4), (2, 16)] {
        let mut bad = suffix.clone();
        bad[offset] ^= 1;
        assert!(matches!(
            KeyBatch::new(&decode::programs(&schema), &hashers, &[&bad], &mut Charge::default()),
            Err(StorageError::HashMismatch { part: found }) if found == part
        ));
        assert!(matches!(
            storage::key_parts(&programs, &hashers, &bad, &mut Charge::default(), |_, _| {}),
            Err(StorageError::HashMismatch { part: found }) if found == part
        ));
    }
    let selected = KeyBatch::selected(
        &programs,
        &hashers,
        &[&suffix],
        Some(&[false, false, true]),
        &mut Charge::default(),
    )
    .unwrap();
    assert_eq!(selected.columns().count(), 1);
    assert!(selected.column(0).is_none());
    assert_eq!(selected.column(2).unwrap().as_ref(), key.column(2).unwrap().as_ref());
    let mut tampered = suffix.clone();
    tampered[4] ^= 1;
    assert!(matches!(
        KeyBatch::selected(
            &programs,
            &hashers,
            &[&tampered],
            Some(&[false, false, true]),
            &mut Charge::default()
        ),
        Err(StorageError::HashMismatch { part: 1 })
    ));
    let mut extra = suffix.clone();
    extra.push(0);
    assert!(matches!(
        KeyBatch::new(&decode::programs(&schema), &hashers, &[&extra], &mut Charge::default()),
        Err(StorageError::UnexpectedBytes { count: 1 })
    ));
    assert!(matches!(
        KeyBatch::new(
            &decode::programs(&schema),
            &hashers,
            &[&suffix[..5]],
            &mut Charge::default()
        ),
        Err(StorageError::UnexpectedEnd { part: 1, available: 1 })
    ));
    assert!(matches!(
        KeyBatch::new(&decode::programs(&schema), &hashers, &[&suffix[..2]], &mut Charge::default()),
        Err(error) if error.kind() == ErrorKind::Source
    ));

    let programs = decode::programs(&schema);
    let refused = KeyBatch::new(&programs, &hashers, &[&suffix], &mut decode::limited(1));
    assert!(
        matches!(refused, Err(StorageError::InvalidKey(DecodeError::InsufficientMemory { .. }))),
        "{refused:?}"
    );

    let empty = Schema::new(
        crate::support::schema::metadata::metadata(Arc::new(PortableRegistry {
            types: Vec::new(),
        })),
        &crate::support::schema::IDENTITY,
        &[],
    )
    .unwrap();
    assert!(matches!(
        KeyBatch::new(&decode::programs(&empty), &hashers, &[&suffix], &mut Charge::default()),
        Err(StorageError::MissingProgram { part: 0 })
    ));

    let suffixes: Vec<_> = (0..3)
        .map(|number| {
            Node {
                number,
                next: None,
                children: vec![Node { number: number + 10, next: None, children: vec![] }],
            }
            .encode()
        })
        .collect();
    let schema = crate::support::schema::schema::<Node>();
    for hasher in [
        StorageHasher::Identity,
        StorageHasher::Twox64Concat,
        StorageHasher::Blake2_128Concat,
        StorageHasher::Blake2_256,
    ] {
        let encoded: Vec<_> = suffixes
            .iter()
            .map(|value| match hasher {
                StorageHasher::Identity => value.clone(),
                StorageHasher::Twox64Concat => {
                    [sp_crypto_hashing::twox_64(value).as_slice(), value].concat()
                }
                StorageHasher::Blake2_128Concat => {
                    [sp_crypto_hashing::blake2_128(value).as_slice(), value].concat()
                }
                StorageHasher::Blake2_256 => sp_crypto_hashing::blake2_256(value).to_vec(),
                StorageHasher::Blake2_128 | StorageHasher::Twox128 | StorageHasher::Twox256 => {
                    unreachable!()
                }
            })
            .collect();
        let borrowed: Vec<_> = encoded.iter().map(Vec::as_slice).collect();
        let programs = decode::programs(&schema);
        let key = KeyBatch::new(&programs, &[hasher], &borrowed, &mut Charge::default()).unwrap();
        for (row, value) in encoded.iter().enumerate() {
            assert_eq!(reencoded(&key, &schema, &[hasher], row), *value);
        }
    }
}

#[test]
fn every_scale_tag_reconstructs() {
    let mut registry = Registry::new();
    let root = registry.register_type(&meta_type::<Choice>()).id;
    let mut registry: PortableRegistry = registry.into();
    for length in [128, 129, 256] {
        let variants = (0..length)
            .rev()
            .map(|index| scale_info::Variant {
                name: format!("V{index}"),
                fields: Vec::new(),
                index: index as u8,
                docs: Vec::new(),
            })
            .collect();
        registry.types[root as usize].ty.type_def =
            TypeDef::Variant(scale_info::TypeDefVariant { variants });
        let schema = Schema::new(
            crate::support::schema::metadata::metadata(Arc::new(registry.clone())),
            &crate::support::schema::IDENTITY,
            &[("value", root)],
        )
        .unwrap();
        let tags: Vec<_> = (0..length).map(|tag| [tag as u8]).collect();
        let inputs: Vec<_> = tags.iter().map(|tag| tag.as_slice()).collect();
        let column = decode(&schema, &inputs).unwrap();
        let encode = encode::rows(&schema, 0, column.value().as_ref()).unwrap();
        for (row, tag) in tags.iter().enumerate() {
            assert_eq!(encode.row(row).unwrap(), *tag);
        }
    }
}

#[test]
fn typed_batches_preserve_rows() {
    let values = [
        Some(Node {
            number: 7,
            next: Some(Box::new(Node { number: 11, next: None, children: vec![] })),
            children: vec![Node { number: 13, next: None, children: vec![] }],
        })
        .encode(),
        None::<Node>.encode(),
        Some(Node {
            number: 17,
            next: None,
            children: vec![Node {
                number: 19,
                next: None,
                children: vec![Node { number: 23, next: None, children: vec![] }],
            }],
        })
        .encode(),
    ];
    let schema = schema::<Option<Node>>();

    let program = Program::new(&schema, 0).unwrap();
    let mut charge = Charge::default();
    let mut builder = program.decoder(0, 0, &mut charge).unwrap();
    for value in &values {
        let (next, rest) = builder.append(value, &mut charge).unwrap();
        assert_eq!(rest, [0_u8; 0]);
        builder = next;
    }
    builder.append_null(&mut charge).unwrap();
    let column = builder.finish(&mut charge).unwrap();
    assert_eq!(column.value().len(), 4);
    assert!(column.value().is_null(1) && column.value().is_null(3));
    let encode = encode::rows(&schema, 0, column.value().as_ref()).unwrap();
    for (row, value) in values.iter().enumerate() {
        assert_eq!(encode.row(row).unwrap(), *value);
    }
}

#[test]
fn typed_batches_index_nested_arrays() {
    let values = [
        vec![vec![[1_u16, 2], [3, 4]], vec![]].encode(),
        Vec::<Vec<[u16; 2]>>::new().encode(),
        vec![vec![[5_u16, 6]], vec![[7, 8], [9, 10]]].encode(),
    ];
    let schema = schema::<Vec<Vec<[u16; 2]>>>();

    let inputs: Vec<_> = values.iter().map(Vec::as_slice).collect();
    let column = decode(&schema, &inputs).unwrap();
    let encode = encode::rows(&schema, 0, column.value().as_ref()).unwrap();
    for (row, value) in values.iter().enumerate() {
        assert_eq!(encode.row(row).unwrap(), *value);
    }
    let sliced = column.value().slice(1, 2);
    let encode = encode::rows(&schema, 0, sliced.as_ref()).unwrap();
    for row in 0..2 {
        assert_eq!(encode.row(row).unwrap(), values[row + 1]);
    }
    assert!(matches!(encode.row(2), Err(EncodeError::MissingRow { .. })));
}

#[test]
fn admission_refusal_names_the_refused_request() {
    let schema = schema::<u64>();
    let (mut charge, sizes) = decode::reservations(1);
    let program = Program::new(&schema, 0).unwrap();
    let Err(error) = program.decoder(0, 0, &mut charge) else {
        panic!("the initial decoder allocation must be admitted");
    };
    assert_eq!(error.kind(), ErrorKind::Exhausted);
    let DecodeError::InsufficientMemory { requested } = error else { panic!("{error:?}") };
    assert!(requested > 1);
    assert_eq!(*sizes.lock().unwrap(), [0, requested, 0]);
    assert_eq!(charge.bytes(), 0);
}

#[test]
fn a_batch_whose_size_overflows_is_refused() {
    let schema = schema::<u64>();
    let program = Program::new(&schema, 0).unwrap();
    let encoded = 7_u64.encode();
    let mut charge = Charge::default();
    let appended =
        program.decoder(usize::MAX, 0, &mut charge).unwrap().append(&encoded, &mut charge);
    assert!(matches!(appended.map(drop).unwrap_err(), DecodeError::Memory(MemoryError::Overflow)));
}

#[test]
fn a_selection_below_a_leaf_is_refused() {
    let schema = schema::<(u32, u64)>();
    let field = &schema.columns()[0].1;
    let selected = select(field, &[&[0, 0]]);
    assert!(matches!(selected.map(drop), Err(DecodeError::InvalidPath { depth: 1 })));
}

#[test]
fn zero_sized_scale_sequence_is_admitted_before_iteration() {
    let schema = schema::<Vec<()>>();
    let mut charge = decode::limited(1_000_000);
    let program = Program::new(&schema, 0).unwrap();
    let builder = program.decoder(1, 0, &mut charge).unwrap();
    let encoded = Compact(1_000_000_000_u32).encode();
    assert!(encoded.len() <= 5);
    let Err(error) = builder.append(&encoded, &mut charge) else {
        panic!("the sequence length must be admitted before visiting its unit values");
    };
    assert_eq!(error.kind(), ErrorKind::Exhausted);
    assert!(matches!(error, DecodeError::InsufficientMemory { requested: 1_000_000_000 }));
}

#[test]
fn nested_zero_sized_sequences_stop_after_any_failure() {
    let maximum = Compact(u64::MAX).encode();
    let refused = Compact(1_000_000_000_u32).encode();
    let cases = [
        (schema::<Vec<Vec<()>>>(), [vec![8], maximum.clone()].concat(), ErrorKind::Exhausted),
        (schema::<Vec<(Vec<()>,)>>(), [vec![8], maximum.clone()].concat(), ErrorKind::Exhausted),
        (schema::<[Vec<()>; 2]>(), maximum, ErrorKind::Exhausted),
        (schema::<Vec<Vec<()>>>(), [vec![8], refused.clone()].concat(), ErrorKind::Exhausted),
        (schema::<Vec<(bool, Vec<()>)>>(), [vec![8, 2], refused].concat(), ErrorKind::Source),
    ];
    for (schema, encoded, kind) in cases {
        let (send, receive) = std::sync::mpsc::sync_channel(1);
        #[expect(
            clippy::disallowed_methods,
            reason = "the test binary owns a worker so the receive timeout detects a decoder that does not terminate"
        )]
        let worker = std::thread::spawn(move || {
            let mut charge = decode::limited(1_000_000);
            let program = Program::new(&schema, 0).unwrap();
            let builder = program.decoder(0, 0, &mut charge).unwrap();
            let error = builder.append(&encoded, &mut charge).err().unwrap();
            send.send(error.kind()).unwrap();
        });
        assert_eq!(receive.recv_timeout(core::time::Duration::from_secs(5)).unwrap(), kind);
        worker.join().unwrap();
    }
}

#[test]
fn values_admit_zero_sized_sequences_and_stop_nested_skips() {
    for length in [usize::MAX - 1024, usize::MAX] {
        for (schema, encoded) in [
            (schema::<Vec<()>>(), Compact(length as u64).encode()),
            (schema::<Vec<Vec<()>>>(), [vec![8], Compact(length as u64).encode()].concat()),
            (schema::<[Vec<()>; 2]>(), Compact(length as u64).encode()),
        ] {
            let (send, receive) = std::sync::mpsc::sync_channel(1);
            #[expect(
                clippy::disallowed_methods,
                reason = "the test binary owns a worker so the receive timeout detects a decoder that does not terminate"
            )]
            let worker = std::thread::spawn(move || {
                let mut charge = decode::limited(1_000_000);
                let error = Program::scanner(&schema, 0, &BTreeSet::new(), &mut Charge::default())
                    .unwrap()
                    .scan::<(), _>(&mut encoded.as_slice(), 1, &mut charge, |_, _, _| {
                        panic!("refused value cannot escape")
                    })
                    .unwrap_err();
                assert_eq!(error.kind(), ErrorKind::Exhausted);
                if length == usize::MAX {
                    // Each scan has already charged at least its record count.
                    assert!(
                        matches!(error, DecodeError::Memory(MemoryError::Overflow)),
                        "{error:?}"
                    );
                } else {
                    assert!(
                        matches!(error, DecodeError::InsufficientMemory { requested } if requested == length),
                        "{error:?}"
                    );
                }
                send.send(()).unwrap();
            });
            receive.recv_timeout(core::time::Duration::from_secs(5)).unwrap();
            worker.join().unwrap();
        }
    }
}

#[test]
fn recursive_lists_reserve_each_declared_length_once() {
    #[derive(Encode, scale_info::TypeInfo)]
    struct Nested(Vec<Self>);
    let schema = schema::<Nested>();
    let (mut charge, sizes) = decode::reservations(1_000_000);
    let encoded = Nested(vec![Nested((0..5).map(|_| Nested(Vec::new())).collect())]).encode();
    let program = Program::new(&schema, 0).unwrap();
    let (builder, rest) =
        program.decoder(0, 0, &mut charge).unwrap().append(&encoded, &mut charge).unwrap();
    assert_eq!(rest, [0_u8; 0]);
    assert_eq!(sizes.lock().unwrap().windows(2).filter(|pair| pair[1] == pair[0] + 5).count(), 1);
    let _ = builder.finish(&mut charge).unwrap();
}

#[test]
fn upstream_composite_spills_are_reserved_before_construction() {
    #[derive(scale_info::TypeInfo)]
    #[expect(dead_code, reason = "the declared fields force upstream SmallVec to spill")]
    struct Fields {
        first: (),
        second: (),
        third: (),
        fourth: (),
        fifth: (),
        sixth: (),
        seventh: (),
        eighth: (),
        ninth: (),
        tenth: (),
        eleventh: (),
        twelfth: (),
        thirteenth: (),
        fourteenth: (),
        fifteenth: (),
        sixteenth: (),
        seventeenth: (),
    }
    let schema = schema::<Fields>();
    let spill = 3 * 17 * size_of::<scale_type_resolver::Field<'_, u32>>();
    let mut charge = decode::limited(spill - 1);
    let program = Program::new(&schema, 0).unwrap();
    let error = program.decoder(0, 0, &mut charge).err().unwrap();
    assert_eq!(error.kind(), ErrorKind::Exhausted);
    assert!(matches!(error, DecodeError::InsufficientMemory { .. }), "{error:?}");
}

#[test]
fn scans_report_compacts_and_their_integers_at_one_range() {
    let schema = schema::<(Compact<u64>, u64, Compact<u64>)>();
    let root = schema.columns()[0].0;
    let integer = schema
        .registry()
        .types
        .iter()
        .find(|ty| matches!(ty.ty.type_def, TypeDef::Primitive(TypeDefPrimitive::U64)))
        .unwrap()
        .id;
    let compact = schema
        .registry()
        .types
        .iter()
        .find(|ty| matches!(ty.ty.type_def, TypeDef::Compact(_)))
        .unwrap()
        .id;
    let types = BTreeSet::from([root, compact, integer]);
    let scanner = Program::scanner(&schema, 0, &types, &mut Charge::default()).unwrap();
    for number in [0, 63, 64, 16383, 16384, 1 << 30, u64::MAX] {
        let first = Compact(number).encode();
        let last = Compact(u64::MAX - number).encode();
        let encoded = (Compact(number), 99_u64, Compact(u64::MAX - number)).encode();
        let middle = first.len()..first.len() + 8;
        let last_range = middle.end..encoded.len();
        for input in [encoded.as_slice(), &encoded[..encoded.len() - 1], encoded.as_slice()] {
            let mut cursor = input;
            let mut emitted = 0;
            let result = scanner.scan::<(), _>(
                &mut cursor,
                1,
                &mut Charge::default(),
                |position, record, found| {
                    assert_eq!(position, 0);
                    assert_eq!(record, encoded);
                    assert_eq!(
                        found,
                        &[
                            (root, 0..encoded.len()),
                            (compact, 0..first.len()),
                            (integer, 0..first.len()),
                            (integer, middle.clone()),
                            (compact, last_range.clone()),
                            (integer, last_range.clone())
                        ]
                    );
                    assert_eq!(&record[..first.len()], first);
                    assert_eq!(&record[last_range.clone()], last);
                    emitted += 1;
                    ControlFlow::Continue(())
                },
            );
            if input.len() == encoded.len() {
                assert!(matches!(result, Ok(ControlFlow::Continue(()))));
                assert_eq!(emitted, 1);
                assert_eq!(cursor, [0_u8; 0]);
            } else {
                assert_eq!(emitted, 0);
                assert!(matches!(result, Err(DecodeError::UnexpectedEnd | DecodeError::Decode(_))));
            }
        }
    }
}

#[derive(CompactAs, Encode, TypeInfo)]
struct Number(u64);

#[test]
fn scans_report_compacts_and_their_inner_values_independently() {
    fn check<T: Encode + TypeInfo + 'static>(first: T, last: T) {
        let schema = schema::<(T, u64, T)>();
        let root = schema.columns()[0].0;
        let integer = schema
            .registry()
            .types
            .iter()
            .find(|ty| matches!(ty.ty.type_def, TypeDef::Primitive(TypeDefPrimitive::U64)))
            .unwrap()
            .id;
        let compact = schema
            .registry()
            .types
            .iter()
            .find(|ty| matches!(ty.ty.type_def, TypeDef::Compact(_)))
            .unwrap()
            .id;
        let first_len = first.encode().len();
        let encoded = (first, 99_u64, last).encode();
        let middle = first_len..first_len + 8;
        let expected = [
            (root, 0..encoded.len()),
            (compact, 0..first_len),
            (integer, 0..first_len),
            (integer, middle.clone()),
            (compact, middle.end..encoded.len()),
            (integer, middle.end..encoded.len()),
        ];
        for types in [
            BTreeSet::from([compact]),
            BTreeSet::from([integer]),
            BTreeSet::from([root, compact, integer]),
        ] {
            let scanner = Program::scanner(&schema, 0, &types, &mut Charge::default()).unwrap();
            let input = [encoded.as_slice(), encoded.as_slice(), &[0xAA]].concat();
            let mut cursor = input.as_slice();
            let mut seen = 0;
            let _ = scanner
                .scan::<(), _>(&mut cursor, 2, &mut Charge::default(), |position, record, found| {
                    assert_eq!(position as usize, seen);
                    assert_eq!(record, encoded);
                    assert_eq!(
                        found,
                        expected
                            .iter()
                            .filter(|(id, _)| types.contains(id))
                            .cloned()
                            .collect::<Vec<_>>()
                    );
                    seen += 1;
                    ControlFlow::Continue(())
                })
                .unwrap();
            assert_eq!(seen, 2);
            assert_eq!(cursor, [0xAA]);
        }
    }
    check(Compact(63_u64), Compact(16384_u64));
    check(Compact(Count { value: 63 }), Compact(Count { value: 16384 }));
    check(Compact(Number(63)), Compact(Number(16384)));
}

/// A compact over unit encodes as nothing; the values its target's fields hold are reported at
/// its position, the target itself not, as the upstream visitor resolves the compact as its target.
#[test]
fn scans_report_the_fields_inside_a_compact_unit() {
    let schema = schema::<Compact<((),)>>();
    let root = schema.columns()[0].0;
    let id = |fields: usize| {
        schema
            .registry()
            .types
            .iter()
            .find(|ty| matches!(&ty.ty.type_def, TypeDef::Tuple(tuple) if tuple.fields.len() == fields))
            .unwrap()
            .id
    };
    let (wrapper, unit) = (id(1), id(0));
    let scanner = Program::scanner(
        &schema,
        0,
        &BTreeSet::from([root, wrapper, unit]),
        &mut Charge::default(),
    )
    .unwrap();
    let mut found = Vec::new();
    let _ = scanner
        .scan::<(), _>(&mut &[][..], 1, &mut Charge::default(), |_, record, reported| {
            assert_eq!(record, [0_u8; 0]);
            found.extend_from_slice(reported);
            ControlFlow::Continue(())
        })
        .unwrap();
    assert_eq!(found, [(root, 0..0), (unit, 0..0)]);
}

#[derive(Encode, TypeInfo)]
enum SelectedCall {
    Transfer { to: u64, amount: u64 },
    Remark { bytes: Vec<u8> },
}

#[derive(Encode, TypeInfo)]
struct SelectedExtrinsic {
    account: u64,
    call: SelectedCall,
    nonce: u32,
}

#[test]
fn selection_groups_unsorted_duplicates_and_dominating_paths() {
    let member = Arc::new(Field::new("number", DataType::UInt32, false));
    let pair = Arc::new(Field::new(
        "pair",
        DataType::Struct(vec![Arc::clone(&member), Arc::clone(&member)].into()),
        false,
    ));
    let root = Arc::new(Field::new(
        "value",
        DataType::Struct(vec![Arc::clone(&pair), Arc::clone(&pair)].into()),
        false,
    ));
    let expected = select(&root, &[&[0, 1], &[1, 0]]).unwrap();
    for paths in [
        vec![vec![1, 0], vec![0, 1]],
        vec![vec![1, 0], vec![0, 1], vec![1, 0], vec![0, 1]],
        vec![vec![0, 1], vec![0, 1], vec![1, 0]],
    ] {
        let paths: Vec<_> = paths.iter().map(Vec::as_slice).collect();
        assert_eq!(select(&root, &paths).unwrap(), expected);
    }
    let expected = select(&root, &[&[0], &[1, 0]]).unwrap();
    let dominated = select(&root, &[&[1, 0], &[0, 99], &[0]]).unwrap();
    assert_eq!(dominated, expected);
    let DataType::Struct(fields) = dominated.data_type() else {
        panic!("selected root is a struct")
    };
    assert!(Arc::ptr_eq(&fields[0], &pair));
    let whole = select(&root, &[&[99], &[]]).unwrap();
    assert!(Arc::ptr_eq(&whole, &root));
    for paths in [&[&[2][..]][..], &[&[1, 2][..]][..]] {
        let error = select(&root, paths).unwrap_err();
        assert!(matches!(error, DecodeError::UnknownField { .. }), "{error:?}");
    }
}

#[test]
fn selected_fields_equal_complete_decoder_and_skip_other_variants() {
    let schema = schema::<SelectedExtrinsic>();
    let inputs = [
        SelectedExtrinsic {
            account: 7,
            call: SelectedCall::Transfer { to: 9, amount: 11 },
            nonce: 2,
        }
        .encode(),
        SelectedExtrinsic {
            account: 8,
            call: SelectedCall::Remark { bytes: vec![1, 2, 3] },
            nonce: 3,
        }
        .encode(),
    ];
    let full = decode(&schema, &inputs.iter().map(Vec::as_slice).collect::<Vec<_>>()).unwrap();
    let full = full.value().as_any().downcast_ref::<StructArray>().unwrap();
    let suffixed: Vec<_> =
        inputs.iter().map(|input| [input.as_slice(), &[0xAF]].concat()).collect();
    // Field paths address the published finite Arrow tree, including enum tag and payloads.
    for paths in
        [vec![vec![0], vec![2]], vec![vec![1, 1, 0, 1]], vec![vec![1, 0]], vec![vec![]], vec![]]
    {
        let program = Program::selected(&schema, 0, &paths).unwrap();
        let mut charge = Charge::default();
        let mut builder = program.decoder(0, 0, &mut charge).unwrap();
        for with_suffix in &suffixed {
            let (next, rest) = builder.append(with_suffix, &mut charge).unwrap();
            assert_eq!(rest, [0xAF]);
            builder = next;
        }
        let selected = builder.finish(&mut charge).unwrap();
        assert_eq!(selected.value().len(), 2);
        if paths == [vec![0], vec![2]] {
            assert_eq!(
                selected.field().data_type(),
                &DataType::Struct(vec![full.fields()[0].clone(), full.fields()[2].clone()].into())
            );
            let selected = selected.value().as_struct();
            decode::assert_bytes(selected.column(0), full.column(0));
            decode::assert_bytes(selected.column(1), full.column(2));
        } else if paths == [vec![1, 1, 0, 1]] {
            let selected = selected.value().as_struct();
            let call = selected.column(0).as_struct();
            let variants = call.column(0).as_struct();
            let transfer = variants.column(0).as_struct();
            let old_call = full.column(1).as_struct();
            let old_variants = old_call.column(1).as_struct();
            let old_transfer = old_variants.column(0).as_struct();
            decode::assert_bytes(transfer.column(0), old_transfer.column(1));
        } else if paths.is_empty() {
            assert_eq!(selected.value().logical_null_count(), 2);
        }
    }
    let truncated = &inputs[0][..inputs[0].len() - 1];
    for program in
        [Program::new(&schema, 0).unwrap(), Program::selected(&schema, 0, &[vec![0]]).unwrap()]
    {
        let mut charge = Charge::default();
        let _ =
            program.decoder(0, 0, &mut charge).unwrap().append(truncated, &mut charge).unwrap_err();
    }
    let _ = Program::selected(&schema, 0, &[vec![3]]).unwrap_err();
    let _ = Program::selected(&schema, 0, &[vec![0, 0]]).unwrap_err();
}

#[test]
fn projected_fixed_lists_preserve_the_complete_item_stride() {
    fn check<T: Encode + TypeInfo + 'static>(
        value: T,
        selections: &[&[usize]],
        expected: &[&[u32]],
    ) {
        let schema = schema::<T>();
        let encoded = value.encode();
        let suffixed = [encoded.as_slice(), &[0xA7, 0x19]].concat();
        for &selection in selections {
            let paths: Vec<_> = selection.iter().map(|&field| vec![0, field]).collect();
            let program = Program::selected(&schema, 0, &paths).unwrap();
            for count in [1, 2] {
                let mut inputs = vec![suffixed.as_slice(); count];
                let mut charge = Charge::default();
                let column = program
                    .decoder(count, 0, &mut charge)
                    .unwrap()
                    .extend(&mut inputs, &mut charge)
                    .unwrap()
                    .finish(&mut charge)
                    .unwrap();
                let values = column.value().as_list::<i32>().values().as_struct();
                assert_eq!(values.num_columns(), selection.len());
                for (column, &field) in values.columns().iter().zip(selection) {
                    assert_eq!(
                        column.as_primitive::<UInt32Type>().values().as_ref(),
                        expected[field].repeat(count),
                        "selected fields {selection:?}",
                    );
                }
                assert!(inputs.iter().all(|input| *input == [0xA7, 0x19]));
            }
            for end in 0..encoded.len() {
                let mut charge = Charge::default();
                assert!(
                    program
                        .decoder(1, 0, &mut charge)
                        .unwrap()
                        .append(&encoded[..end], &mut charge)
                        .is_err(),
                    "selected fields {selection:?}, short at {end}",
                );
            }
        }
    }

    check(vec![(1_u32, 2_u32), (3, 4)], &[&[0], &[1], &[0, 1]], &[&[1, 3], &[2, 4]]);
    check(
        vec![(1_u32, 2_u32, 3_u32), (4, 5, 6)],
        &[&[0], &[1], &[2], &[0, 1], &[0, 2], &[1, 2], &[0, 1, 2]],
        &[&[1, 4], &[2, 5], &[3, 6]],
    );
}

#[test]
fn selected_fields_preserve_lists_and_root_options() {
    let schema = schema::<Option<Vec<(u64, u32)>>>();
    let bytes = [Some(vec![(7_u64, 2_u32), (8, 3)]).encode(), None::<Vec<(u64, u32)>>.encode()];
    let full = decode(&schema, &bytes.iter().map(Vec::as_slice).collect::<Vec<_>>()).unwrap();
    let program = Program::selected(&schema, 0, &[vec![0, 1]]).unwrap();
    let mut charge = Charge::default();
    let mut builder = program.decoder(0, 0, &mut charge).unwrap();
    for input in &bytes {
        builder = builder.append(input, &mut charge).unwrap().0;
    }
    let selected = builder.finish(&mut charge).unwrap();
    let full = full.value().as_list::<i32>();
    let selected = selected.value().as_list::<i32>();
    assert_eq!(full.offsets(), selected.offsets());
    assert_eq!(full.nulls(), selected.nulls());
    let old = full.values().as_struct();
    let new = selected.values().as_struct();
    assert_eq!(new.column(0).to_data(), old.column(1).to_data());
}

#[test]
fn omitted_zero_sized_sequences_keep_the_work_bound() {
    let schema = schema::<(u64, Vec<()>)>();
    let mut charge = decode::limited(1_000_000);
    let program = Program::selected(&schema, 0, &[vec![0]]).unwrap();
    let builder = program.decoder(0, 0, &mut charge).unwrap();
    let _held = charge.budget().unwrap().charge(1_000_000 - charge.bytes() - 999).unwrap();
    let bytes = (7_u64, vec![(); 1000]).encode();
    let error = match builder.append(&bytes, &mut charge) {
        Ok(_) => panic!("skipped work escaped its budget"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), ErrorKind::Exhausted);
    assert!(
        matches!(error, DecodeError::InsufficientMemory { requested } if requested >= 1000),
        "{error:?}"
    );
}

#[derive(Encode, TypeInfo)]
enum SelectedNode {
    Leaf,
    Next(Box<Self>),
}

#[test]
fn selection_keeps_a_recursive_value_after_an_omitted_one() {
    let schema = schema::<(SelectedNode, SelectedNode)>();
    let bytes = (
        SelectedNode::Next(Box::new(SelectedNode::Next(Box::new(SelectedNode::Leaf)))),
        SelectedNode::Next(Box::new(SelectedNode::Leaf)),
    )
        .encode();
    let whole = decode(&schema, &[&bytes]).unwrap();
    let program = Program::selected(&schema, 0, &[vec![1]]).unwrap();
    let mut charge = Charge::default();
    let selected = program
        .decoder(0, 0, &mut charge)
        .unwrap()
        .append(&bytes, &mut charge)
        .unwrap()
        .0
        .finish(&mut charge)
        .unwrap();
    let whole = whole.value().as_struct();
    let value = selected.value().as_struct();
    assert_eq!(value.column(0).to_data(), whole.column(1).to_data());
}

#[test]
fn a_recursive_group_of_many_types_compiles_without_exhausting_the_stack() {
    // 100,000 types in one cycle: each struct holds a sequence of the next struct. The schema
    // finds the group and the walk of a value visits every type of it before the cycle closes;
    // the row is the value's bytes.
    let pairs = 50_000_u32;
    let types = (0..2 * pairs)
        .map(|id| scale_info::PortableType {
            id,
            ty: scale_info::Type {
                path: scale_info::Path::default(),
                type_params: Vec::new(),
                type_def: if id % 2 == 0 {
                    TypeDef::Composite(scale_info::TypeDefComposite {
                        fields: vec![scale_info::Field {
                            name: None,
                            ty: (id + 1).into(),
                            type_name: None,
                            docs: Vec::new(),
                        }],
                    })
                } else {
                    TypeDef::Sequence(scale_info::TypeDefSequence {
                        type_param: ((id + 1) % (2 * pairs)).into(),
                    })
                },
                docs: Vec::new(),
            },
        })
        .collect();
    let schema = Schema::new(
        crate::support::schema::metadata::metadata(Arc::new(PortableRegistry { types })),
        &crate::support::schema::IDENTITY,
        &[("value", 0)],
    )
    .unwrap();
    let program = Program::new(&schema, 0).unwrap();
    // A sequence of one struct whose own sequence is empty.
    let bytes = [4_u8, 0];
    let mut charge = Charge::default();
    let (decoder, rest) =
        program.decoder(1, 0, &mut charge).unwrap().append(&bytes, &mut charge).unwrap();
    assert_eq!(rest, [0_u8; 0]);
    let column = decoder.finish(&mut charge).unwrap();
    let value = column.value().as_struct();
    assert_eq!(
        value.column(0).as_any().downcast_ref::<arrow::array::BinaryArray>().unwrap().value(0),
        bytes
    );
}
