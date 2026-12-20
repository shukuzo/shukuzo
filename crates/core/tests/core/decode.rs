#![expect(
    trivial_numeric_casts,
    reason = "the `parity_scale_codec::Encode` derive casts each variant index"
)]

use core::ops::ControlFlow;
use std::sync::Arc;

use arrow::array::{Array as _, AsArray as _, BooleanArray, Decimal256Array, StructArray};
use arrow::datatypes::{DataType, Field, UInt32Type};
use frame_decode::storage::StorageHasher;
use parity_scale_codec::{Compact, CompactAs, Decode, Encode, Input};
use scale_bits::scale::format::Format;
use scale_info::{PortableRegistry, Registry, TypeDef, TypeDefPrimitive, TypeInfo};
use scale_type_resolver::{BitsOrderFormat, BitsStoreFormat};
use shukuzo_core::decode::DecodeError;
use shukuzo_core::decode::program::Program;
use shukuzo_core::error::ErrorKind;
use shukuzo_core::memory::{Charge, MemoryError};
use shukuzo_core::schema::declaration;
use shukuzo_core::storage::{self, KeyBatch, StorageError};

use crate::support::decode;
use crate::support::schema::{self, Declared};

mod declared;
mod scan;
mod vectors;

#[path = "../../../../docs/types/crates.rs"]
mod crates_example;

#[test]
fn documented_block_decode_consumes_the_complete_input() {
    crates_example::main().unwrap();
}

/// The key suffix the inverse rebuilds from `key`'s typed `row`.
fn reencoded(
    key: &KeyBatch<'_>,
    parts: &[Declared],
    hashers: &[StorageHasher],
    row: usize,
) -> Vec<u8> {
    let mut output = Vec::new();
    for (column, &hasher) in hashers.iter().enumerate() {
        let value = key.column(column).expect("all parts selected");
        match hasher {
            StorageHasher::Identity
            | StorageHasher::Twox64Concat
            | StorageHasher::Blake2_128Concat => {
                let encoded = parts[column].encode(value.as_ref(), row).unwrap().unwrap();
                storage::append_reversible_key(hasher, &encoded, &mut output).unwrap();
            }
            StorageHasher::Twox128
            | StorageHasher::Twox256
            | StorageHasher::Blake2_128
            | StorageHasher::Blake2_256 => {
                output.extend_from_slice(value.as_fixed_size_binary().value(row));
            }
        }
    }
    output
}

fn decode(declared: &Declared, inputs: &[&[u8]]) -> Result<decode::Decoded, DecodeError> {
    decode::rows(&declared.program(), inputs)
}

fn round_trip<T: Encode + TypeInfo + 'static>(value: &T) {
    let declared = schema::schema::<T>();
    let bytes = value.encode();

    let row = decode(&declared, &[&bytes]).unwrap();
    assert_eq!(declared.encode(row.value().as_ref(), 0).unwrap(), Some(bytes));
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
    round_trip(&(7_u32, Some(11_u64), ()));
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

    let schema = schema::schema::<(u128, i128)>();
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
    let boolean = schema::schema::<bool>();
    let mut cursor = &[1, 0][..];
    let _ = decode::column(&boolean, &mut cursor).unwrap();
    assert_eq!(cursor, [0]);
    assert!(matches!(
        decode::cause(&decode(&boolean, &[&[2]]).unwrap_err()),
        DecodeError::Decode(_)
    ));
    assert!(matches!(
        decode::cause(&decode(&boolean, &[&[]]).unwrap_err()),
        DecodeError::Decode(_)
    ));
    let compact = schema::schema::<Compact<u32>>();
    assert!(matches!(
        decode::cause(&decode(&compact, &[&[1, 0]]).unwrap_err()),
        DecodeError::Decode(_)
    ));
    let string = schema::schema::<String>();
    assert!(matches!(
        decode::cause(&decode(&string, &[&[4, 255]]).unwrap_err()),
        DecodeError::MalformedText(_)
    ));
    assert!(matches!(
        decode::cause(&decode(&schema::schema::<char>(), &[&0xD800_u32.encode()]).unwrap_err()),
        DecodeError::InvalidChar { code: 0xD800 }
    ));
    for (schema, bytes) in [
        (schema::schema::<Vec<u8>>(), vec![1, 0]),
        (schema::schema::<Vec<u32>>(), vec![1, 0]),
        (schema::schema::<Compact<u8>>(), vec![1, 0]),
        (schema::schema::<Compact<u64>>(), vec![1, 0]),
        (schema::schema::<Compact<u128>>(), vec![1, 0]),
    ] {
        assert!(matches!(
            decode::cause(&decode(&schema, &[&bytes]).unwrap_err()),
            DecodeError::Decode(_)
        ));
    }
    let character = schema::schema::<char>();
    let bytes = ('\u{1f980}' as u32).encode();
    let _ = decode(&character, &[&bytes]).unwrap();
    let unit = schema::schema::<()>();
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
    let declared = schema::schema::<Node>();
    let bytes = value.encode();

    let row = decode(&declared, &[&bytes]).unwrap();
    assert_eq!(row.value().as_binary::<i32>().value(0), bytes);
    let programs = [declared.program()];
    let key = KeyBatch::selected_with(
        &programs,
        &[StorageHasher::Identity],
        &[&value.encode()],
        None,
        None,
        &mut Charge::default(),
    )
    .unwrap();
    assert_eq!(reencoded(&key, &[declared], &[StorageHasher::Identity], 0), value.encode());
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
    let declared = schema::schema::<Node>();
    let id = declared.id;
    let input = [first.as_slice(), &second, &second, &[0xAA]].concat();
    let at = |bytes: &[u8]| (bytes.as_ptr() as usize - input.as_ptr() as usize, bytes.len());

    let scanner = Program::reporting(
        &declared.binding(),
        &schema::scan_selection(),
        shukuzo_core::decode::program::declared::Report::Members(&mut |site| {
            let shukuzo_core::decode::program::declared::Site::Local(site) = site else {
                return Ok(None);
            };
            Ok(matches!(site.tree, declaration::Tree::Recursive(0)).then_some(id))
        }),
        &mut Charge::default(),
    )
    .unwrap();
    let mut records = Vec::new();
    let mut cursor = &input[..first.len() + second.len() + 1];
    let _ = scanner
        .scan_members::<(), _>(&mut cursor, 2, &mut Charge::default(), |position, record, found| {
            records.push((
                position,
                record,
                found
                    .iter()
                    .map(|member| (member.ty(), &record[member.range().clone()]))
                    .collect::<Vec<_>>(),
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
        .scan_members::<(), _>(&mut cursor, 0, &mut Charge::default(), |_, _, _| {
            panic!("no record")
        })
        .unwrap();
    assert_eq!(at(cursor), (0, input.len()));

    let truncated = &input[..first.len() + second.len() - 1];
    let mut cursor = truncated;
    let mut positions = Vec::new();
    let result =
        scanner.scan_members::<(), _>(&mut cursor, 2, &mut Charge::default(), |position, _, _| {
            positions.push(position);
            ControlFlow::Continue(())
        });
    assert!(matches!(
        decode::cause(&result.unwrap_err()),
        DecodeError::UnexpectedEnd | DecodeError::Decode(_)
    ));
    assert_eq!(positions, [0]);

    let mut cursor = input.as_slice();
    let mut positions = Vec::new();
    let stopped = scanner.scan_members(&mut cursor, 3, &mut Charge::default(), |position, _, _| {
        positions.push(position);
        if position == 1 {
            return ControlFlow::Break(position);
        }
        ControlFlow::Continue(())
    });
    assert!(matches!(stopped, Ok(ControlFlow::Break(1))));
    assert_eq!(positions, [0, 1]);
    assert_eq!(at(cursor), (first.len() + second.len(), second.len() + 1));
    for _ in 0..2 {
        let page = first.clone();
        let mut cursor = page.as_slice();
        let mut seen = 0_usize;
        let _ = scanner
            .scan_members::<(), _>(
                &mut cursor,
                1,
                &mut Charge::default(),
                |position, record, members| {
                    assert_eq!(position, 0);
                    assert_eq!(record, first);
                    assert_eq!(
                        members
                            .iter()
                            .map(|member| (member.ty(), member.range().clone()))
                            .collect::<Vec<_>>(),
                        &[(id, 0..first.len()), (id, 3..3 + node(2, vec![]).encode().len())]
                    );
                    seen += 1;
                    ControlFlow::Continue(())
                },
            )
            .unwrap();
        assert_eq!(seen, 1);
        assert_eq!(cursor, [0_u8; 0]);
        drop(page);
    }
}

#[test]
fn a_scan_refused_its_reports_leaves_the_program_reusable() {
    let declared = schema::schema::<Node>();
    let id = declared.id;
    let small = Node { number: 1, next: None, children: vec![] }.encode();
    let large = Node {
        number: 1,
        next: None,
        children: (0..20).map(|number| Node { number, next: None, children: vec![] }).collect(),
    }
    .encode();
    // The first room for reports holds eight; a larger request is the reports growing.
    let first = 3 * 8 * size_of::<shukuzo_core::decode::program::ScannedMember>();

    let scanner = Program::reporting(
        &declared.binding(),
        &schema::scan_selection(),
        shukuzo_core::decode::program::declared::Report::Members(&mut |site| {
            let shukuzo_core::decode::program::declared::Site::Local(site) = site else {
                return Ok(None);
            };
            Ok(matches!(site.tree, declaration::Tree::Recursive(0)).then_some(id))
        }),
        &mut Charge::default(),
    )
    .unwrap();
    let (mut measured, sizes) = decode::reservations(1_000_000);
    let _ = scanner
        .scan_members::<(), _>(&mut large.as_slice(), 1, &mut measured, |_, _, _| {
            ControlFlow::Continue(())
        })
        .unwrap();
    let limit = sizes
        .lock()
        .unwrap()
        .windows(2)
        .find(|pair| pair[1] - pair[0] > first)
        .expect("the large scan grows its report buffer")[1]
        - 1;
    let error = scanner
        .scan_members::<(), _>(&mut large.as_slice(), 1, &mut decode::limited(limit), |_, _, _| {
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
        .scan_members::<(), _>(
            &mut small.as_slice(),
            1,
            &mut decode::limited(limit),
            |position, record, found| {
                assert_eq!(position, 0);
                assert_eq!(record, small);
                assert_eq!(found.len(), 1);
                assert_eq!((found[0].ty(), found[0].range()), (id, &(0..small.len())));
                seen += 1;
                ControlFlow::Continue(())
            },
        )
        .unwrap();
    assert_eq!(seen, 1);
}

#[derive(Debug)]
struct AllocationRequest;

impl Decode for AllocationRequest {
    fn decode<I: Input>(input: &mut I) -> Result<Self, parity_scale_codec::Error> {
        for bytes in <[u32; 2]>::decode(input)? {
            input.on_before_alloc_mem(bytes as usize)?;
        }
        Ok(Self)
    }
}

#[derive(parity_scale_codec::Decode, Encode)]
struct NestedOption(Option<Box<Self>>);

#[test]
fn decode_all_is_exact_and_bounded() {
    let nested =
        |depth| (0..depth).fold(NestedOption(None), |inner, _| NestedOption(Some(Box::new(inner))));
    let body = vec![vec![7_u8; 3]; 2];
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
        let result = shukuzo_core::scale::decode_all::<AllocationRequest>(&charges.encode());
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
    let _ = shukuzo_core::scale::decode_all::<NestedOption>(&nested(limit).encode()).unwrap();
    assert!(matches!(
        shukuzo_core::scale::decode_all::<NestedOption>(&nested(limit + 1).encode()),
        Err(shukuzo_core::scale::ScaleError::Decode(_))
    ));
}

#[test]
fn decode_preserves_the_first_error() {
    let null = |declared: &Declared| -> Result<_, DecodeError> {
        let program = declared.program();
        let mut charge = Charge::default();
        let mut decoder = program.decoder(0, &mut charge)?;
        decoder.append_null(&mut charge)?;
        Ok(Arc::clone(decoder.finish(&mut charge)?.value()))
    };
    assert!(null(&schema::schema::<[u16; 3]>()).unwrap().is_null(0));
    let units = schema::schema::<Vec<()>>();

    assert!(matches!(
        decode::cause(&decode(&units, &[&Compact(u64::MAX).encode()]).unwrap_err()),
        DecodeError::Extent { items: u64::MAX }
    ));

    let declared = schema::schema::<Vec<bool>>();
    for length in [2_u32, 10_000] {
        let mut bytes = Compact(length).encode();
        bytes.push(2);
        bytes.extend(core::iter::repeat_n(1, length as usize - 1));

        assert!(matches!(
            decode::cause(&decode::column(&declared, &mut bytes.as_slice()).unwrap_err()),
            DecodeError::Decode(_)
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
            let branch = schema::schema::<Branch>();
            let mut bytes = vec![1; 256];
            bytes.push(0);

            let _ = decode(&branch, &[&bytes]).unwrap();
            let mut deeper = vec![1; 257];
            deeper.push(0);
            assert!(matches!(
                decode::cause(&decode(&branch, &[&deeper]).unwrap_err()),
                DecodeError::RecursionTooDeep
            ));
            round_trip(&Tree::Branch(vec![Tree::Value(true)]));
            let schema = schema::schema::<Vec<Tree>>();
            let mut failing = Compact(2_u32).encode();
            failing.extend([0, 2]);
            for _ in 0..10_000 {
                failing.push(1);
                failing.extend(Compact(1_u32).encode());
            }
            failing.extend([0, 1]);
            assert!(matches!(
                decode::cause(&decode(&schema, &[&failing]).unwrap_err()),
                DecodeError::Decode(_)
            ));
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn bit_rows_reject_noncanonical_padding() {
    let mut registry = Registry::new();
    let root = registry.register_type(&scale_info::meta_type::<(u8, u16, u32, u64, ())>()).id;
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
            let declared_type = schema::from_registry(registry.clone(), root);
            let field = &declared_type.field;
            let mut charge = Charge::default();
            let declared = declared_type.program();
            for length in
                [0, 1, 3, width - 1, width, width + 1, 2 * width - 1, 2 * width, 2 * width + 1]
            {
                let bytes = scale_bits::scale::encode_using_format(
                    (0..length).map(|bit| bit.is_multiple_of(3)),
                    Format::new(store, order),
                );
                let mut followed = bytes.clone();
                followed.push(0x5A);
                let (decoded, rest) = declared
                    .decoder(1, &mut charge)
                    .unwrap()
                    .append(&followed, &mut charge)
                    .unwrap();
                assert_eq!(rest, [0x5A]);
                let column = decoded.finish(&mut charge).unwrap();
                assert_eq!(
                    declared_type.encode(column.value().as_ref(), 0).unwrap(),
                    Some(bytes.clone())
                );
                let mut rest = followed.as_slice();
                declared.pass(&mut rest, &mut charge).unwrap();
                assert_eq!(rest, [0x5A]);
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
                    let selected = declared
                        .decoder(1, &mut charge)
                        .unwrap()
                        .append(&tampered, &mut charge)
                        .unwrap_err();
                    let checked = declared.pass(&mut tampered.as_slice(), &mut charge).unwrap_err();
                    for error in [selected, checked] {
                        let report = shukuzo_core::error::report(&error);
                        assert_eq!(
                            report,
                            "column value at input 0: bit sequence has nonzero padding"
                        );
                        assert!(
                            matches!(error, DecodeError::Column { field: column, position: 0, source }
                            if Arc::ptr_eq(&column, field) && matches!(*source, DecodeError::NonzeroPadding))
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn a_storage_key_part_must_decode_its_text() {
    let declared = schema::schema::<String>();
    let programs = [declared.program()];
    let hashers = [StorageHasher::Identity];
    let invalid = [4, 0xFF];
    let typed = KeyBatch::selected_with(
        &programs,
        &hashers,
        &[&invalid],
        None,
        None,
        &mut Charge::default(),
    );
    assert!(matches!(typed, Err(StorageError::InvalidKey(_))));
    let projected = KeyBatch::selected_with(
        &programs,
        &hashers,
        &[&invalid],
        Some(&[false]),
        None,
        &mut Charge::default(),
    );
    assert!(matches!(projected, Err(StorageError::InvalidKey(_))));
    let result =
        storage::key_parts(&programs, hashers, &invalid, &mut Charge::default(), |_, _| {
            panic!("invalid key has no reversible part");
        });
    assert!(matches!(result, Err(StorageError::InvalidKey(_))));
}

#[test]
fn storage_key_reconstructs_hashers() {
    let parts: Vec<Declared> = (0..7).map(|_| schema::schema::<u32>()).collect();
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

    let programs: Vec<Program> = parts.iter().map(Declared::program).collect();
    let mut seen_parts = Vec::new();
    storage::key_parts(&programs, hashers, &suffix, &mut Charge::default(), |part, bytes| {
        seen_parts.push((part, bytes));
    })
    .unwrap();
    assert_eq!(seen_parts, [(0, value.as_slice()), (1, &value), (2, &value)]);
    let key = KeyBatch::selected_with(
        &programs,
        &hashers,
        &[&suffix],
        None,
        None,
        &mut Charge::default(),
    )
    .unwrap();
    assert_eq!(reencoded(&key, &parts, &hashers, 0), suffix);
    for (index, hasher) in hashers.iter().enumerate() {
        let decoded = key.column(index).expect("all parts selected");
        let expected = if index < 3 {
            DataType::UInt32
        } else {
            DataType::FixedSizeBinary(i32::try_from(hasher.len_excluding_key()).unwrap())
        };
        assert_eq!(decoded.data_type(), &expected);
    }
    for (part, offset) in [(1, 4), (2, 16)] {
        let mut bad = suffix.clone();
        bad[offset] ^= 1;
        assert!(matches!(
            KeyBatch::selected_with(&programs, &hashers, &[&bad], None, None, &mut Charge::default()),
            Err(StorageError::HashMismatch { part: found }) if found == part
        ));
        assert!(matches!(
            storage::key_parts(&programs, hashers, &bad, &mut Charge::default(), |_, _| {}),
            Err(StorageError::HashMismatch { part: found }) if found == part
        ));
    }
    let selected = KeyBatch::selected_with(
        &programs,
        &hashers,
        &[&suffix],
        Some(&[false, false, true]),
        None,
        &mut Charge::default(),
    )
    .unwrap();
    assert_eq!((0..hashers.len()).filter(|&part| selected.column(part).is_some()).count(), 1);
    assert!(selected.column(0).is_none());
    assert_eq!(selected.column(2).unwrap().as_ref(), key.column(2).unwrap().as_ref());
    let mut tampered = suffix.clone();
    tampered[4] ^= 1;
    assert!(matches!(
        KeyBatch::selected_with(
            &programs,
            &hashers,
            &[&tampered],
            Some(&[false, false, true]),
            None,
            &mut Charge::default()
        ),
        Err(StorageError::HashMismatch { part: 1 })
    ));
    let mut extra = suffix.clone();
    extra.push(0);
    assert!(matches!(
        KeyBatch::selected_with(&programs, &hashers, &[&extra], None, None, &mut Charge::default()),
        Err(StorageError::UnexpectedBytes { count: 1 })
    ));
    assert!(matches!(
        KeyBatch::selected_with(
            &programs,
            &hashers,
            &[&suffix[..5]],
            None,
            None,
            &mut Charge::default()
        ),
        Err(StorageError::UnexpectedEnd { part: 1, available: 1 })
    ));
    assert!(matches!(
        KeyBatch::selected_with(&programs, &hashers, &[&suffix[..2]], None, None, &mut Charge::default()),
        Err(error) if error.kind() == ErrorKind::Source
    ));

    let refused = KeyBatch::selected_with(
        &programs,
        &hashers,
        &[&suffix],
        None,
        None,
        &mut decode::limited(1),
    );
    assert!(
        matches!(
            refused,
            Err(StorageError::InvalidKey(DecodeError::InsufficientMemory { requested: _ }))
        ),
        "{refused:?}"
    );

    assert!(matches!(
        KeyBatch::selected_with(&[], &hashers, &[&suffix], None, None, &mut Charge::default()),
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
    let declared = schema::schema::<Node>();
    let node_programs = [declared.program()];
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
        let batch = KeyBatch::selected_with(
            &node_programs,
            &[hasher],
            &borrowed,
            None,
            None,
            &mut Charge::default(),
        )
        .unwrap();
        for (row, value) in encoded.iter().enumerate() {
            assert_eq!(reencoded(&batch, core::slice::from_ref(&declared), &[hasher], row), *value);
        }
    }
}

#[test]
fn every_scale_tag_reconstructs() {
    let mut registry = Registry::new();
    let root = registry.register_type(&scale_info::meta_type::<Choice>()).id;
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
        let declared = schema::from_registry(registry.clone(), root);
        let tags: Vec<_> = (0..length).map(|tag| [tag as u8]).collect();
        let inputs: Vec<_> = tags.iter().map(<[u8; 1]>::as_slice).collect();
        let column = decode(&declared, &inputs).unwrap();
        for (row, tag) in tags.iter().enumerate() {
            assert_eq!(declared.encode(column.value().as_ref(), row).unwrap(), Some(tag.to_vec()));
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
    let declared = schema::schema::<Option<Node>>();

    let program = declared.program();
    let mut charge = Charge::default();
    let mut builder = program.decoder(0, &mut charge).unwrap();
    for value in &values {
        let (next, rest) = builder.append(value, &mut charge).unwrap();
        assert_eq!(rest, [0_u8; 0]);
        builder = next;
    }
    builder.append_null(&mut charge).unwrap();
    let column = builder.finish(&mut charge).unwrap();
    assert_eq!(column.value().len(), 4);
    assert!(column.value().is_null(1) && column.value().is_null(3));
    for (row, value) in values.iter().enumerate() {
        assert_eq!(declared.encode(column.value().as_ref(), row).unwrap(), Some(value.clone()));
    }
}

#[test]
fn admission_refusal_names_the_refused_request() {
    let declared = schema::schema::<u64>();
    let (mut charge, sizes) = decode::reservations(1);
    let program = declared.program();
    let Err(error) = program.decoder(0, &mut charge) else {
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
    let declared = schema::schema::<u64>();
    let program = declared.program();
    let encoded = 7_u64.encode();
    let mut charge = Charge::default();
    let appended = program.decoder(usize::MAX, &mut charge).unwrap().append(&encoded, &mut charge);
    assert!(matches!(appended.map(drop).unwrap_err(), DecodeError::Memory(MemoryError::Overflow)));
}

#[test]
fn nested_zero_sized_sequences_stop_after_any_failure() {
    let maximum = Compact(u64::MAX).encode();
    let refused = Compact(10_001_u32).encode();
    assert!(refused.len() <= 5);
    let cases = [
        (schema::schema::<Vec<()>>(), refused.clone(), ErrorKind::Exhausted),
        (
            schema::schema::<Vec<Vec<()>>>(),
            [vec![8], maximum.clone()].concat(),
            ErrorKind::Exhausted,
        ),
        (
            schema::schema::<Vec<(Vec<()>,)>>(),
            [vec![8], maximum.clone()].concat(),
            ErrorKind::Exhausted,
        ),
        (schema::schema::<[Vec<()>; 2]>(), maximum, ErrorKind::Exhausted),
        (
            schema::schema::<Vec<Vec<()>>>(),
            [vec![8], refused.clone()].concat(),
            ErrorKind::Exhausted,
        ),
        (
            schema::schema::<Vec<(bool, Vec<()>)>>(),
            [vec![8, 2], refused.clone()].concat(),
            ErrorKind::Source,
        ),
    ];
    for (declared, encoded, kind) in cases {
        let mut charge = decode::limited(10_000);
        let program = declared.program();
        let builder = program.decoder(1, &mut charge).unwrap();
        let error = builder.append(&encoded, &mut charge).unwrap_err();
        assert_eq!(error.kind(), kind);
        if encoded == refused {
            assert!(matches!(error, DecodeError::InsufficientMemory { requested: 10_001 }));
        }
    }
}

#[test]
fn values_admit_zero_sized_sequences_and_stop_nested_skips() {
    let count = Compact(1000_u32).encode();
    for (declared, encoded) in [
        (schema::schema::<Vec<()>>(), count.clone()),
        (schema::schema::<Vec<Vec<()>>>(), [vec![8], count.clone()].concat()),
        (schema::schema::<[Vec<()>; 2]>(), count),
    ] {
        let scanner = Program::reporting(
            &declared.binding(),
            &schema::scan_selection(),
            shukuzo_core::decode::program::declared::Report::Members(&mut |_| Ok(None)),
            &mut Charge::default(),
        )
        .unwrap();
        for limit in [999, usize::MAX] {
            let mut charge = decode::limited(limit);
            charge.grow(limit - 999).unwrap();
            let error = scanner
                .scan_members::<(), _>(&mut encoded.as_slice(), 1, &mut charge, |_, _, _| {
                    panic!("refused value cannot escape")
                })
                .unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Exhausted);
            if limit == usize::MAX {
                assert!(matches!(error, DecodeError::Memory(MemoryError::Overflow)), "{error:?}");
            } else {
                assert!(
                    matches!(error, DecodeError::InsufficientMemory { requested: 1000 }),
                    "{error:?}"
                );
            }
        }
    }

    let declared = schema::schema::<(u64, Vec<()>)>();
    let mut charge = decode::limited(1_000_000);
    let program = declared.selected(&[&[0]]);
    let builder = program.decoder(0, &mut charge).unwrap();
    let _held = charge.budget().unwrap().charge(1_000_000 - charge.bytes() - 999).unwrap();
    let bytes = (7_u64, vec![(); 1000]).encode();
    let error = builder.append(&bytes, &mut charge).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Exhausted);
    assert!(
        matches!(error, DecodeError::InsufficientMemory { requested } if requested >= 1000),
        "{error:?}"
    );
}

#[derive(Encode, scale_info::TypeInfo)]
struct Nested(Vec<Self>);

#[test]
fn recursive_lists_reserve_each_declared_length_once() {
    let declared = schema::schema::<Nested>();
    let (mut charge, sizes) = decode::reservations(1_000_000);
    let encoded = Nested(vec![Nested((0..5).map(|_| Nested(Vec::new())).collect())]).encode();
    let program = declared.program();
    let (builder, rest) =
        program.decoder(0, &mut charge).unwrap().append(&encoded, &mut charge).unwrap();
    assert_eq!(rest, [0_u8; 0]);
    assert_eq!(sizes.lock().unwrap().windows(2).filter(|pair| pair[1] == pair[0] + 5).count(), 1);
    let _ = builder.finish(&mut charge).unwrap();
}

#[derive(CompactAs, Encode, TypeInfo)]
struct Number(u64);

fn check_compacts<T: Encode + TypeInfo + 'static>(first: T, last: T) {
    let declared = schema::schema::<(T, u64, T)>();
    let first_len = first.encode().len();
    let encoded = (first, 99_u64, last).encode();
    let middle = first_len..first_len + 8;
    let expected = [
        (0_u32, 0..encoded.len()),
        (1, 0..first_len),
        (2, 0..first_len),
        (2, middle.clone()),
        (1, middle.end..encoded.len()),
        (2, middle.end..encoded.len()),
    ];
    for wanted in [&[1_u32][..], &[2], &[0, 1, 2]] {
        let scanner = Program::reporting(
            &declared.binding(),
            &schema::scan_selection(),
            shukuzo_core::decode::program::declared::Report::Members(&mut |site| {
                let shukuzo_core::decode::program::declared::Site::Local(site) = site else {
                    return Ok(None);
                };
                let slot = match site.tree {
                    declaration::Tree::Record(fields) if fields.len() == 3 => Some(0),
                    declaration::Tree::Compact(_) => Some(1),
                    declaration::Tree::Primitive(TypeDefPrimitive::U64) => Some(2),
                    _ => None,
                };
                Ok(slot.filter(|slot| wanted.contains(slot)))
            }),
            &mut Charge::default(),
        )
        .unwrap();
        let mut cut = &encoded[..encoded.len() - 1];
        let result =
            scanner.scan_members::<(), _>(&mut cut, 1, &mut Charge::default(), |_, _, _| {
                ControlFlow::Break(())
            });
        assert!(matches!(
            decode::cause(&result.unwrap_err()),
            DecodeError::UnexpectedEnd | DecodeError::Decode(_)
        ));
        let input = [encoded.as_slice(), encoded.as_slice(), &[0xAA]].concat();
        let mut cursor = input.as_slice();
        let mut seen = 0;
        let _ = scanner
            .scan_members::<(), _>(
                &mut cursor,
                2,
                &mut Charge::default(),
                |position, record, found| {
                    assert_eq!(position, seen);
                    assert_eq!(record, encoded);
                    assert_eq!(
                        found
                            .iter()
                            .map(|member| (member.ty(), member.range().clone()))
                            .collect::<Vec<_>>(),
                        expected
                            .iter()
                            .filter(|(slot, _)| wanted.contains(slot))
                            .cloned()
                            .collect::<Vec<_>>()
                    );
                    seen += 1;
                    ControlFlow::Continue(())
                },
            )
            .unwrap();
        assert_eq!(seen, 2);
        assert_eq!(cursor, [0xAA]);
    }
}

#[test]
fn scans_report_compacts_and_their_inner_values_independently() {
    for number in [0, 63, 64, 16383, 16384, 1 << 30, u64::MAX] {
        check_compacts(Compact(number), Compact(u64::MAX - number));
    }
    check_compacts(Compact(Count { value: 63 }), Compact(Count { value: 16384 }));
    check_compacts(Compact(Number(63)), Compact(Number(16384)));

    let declared = schema::schema::<Compact<((),)>>();
    let scanner = Program::reporting(
        &declared.binding(),
        &schema::scan_selection(),
        shukuzo_core::decode::program::declared::Report::Members(&mut |site| {
            let shukuzo_core::decode::program::declared::Site::Local(site) = site else {
                return Ok(None);
            };
            Ok(matches!(site.tree, declaration::Tree::Record(fields) if fields.is_empty())
                .then_some(0))
        }),
        &mut Charge::default(),
    )
    .unwrap();
    let mut found = Vec::new();
    let _ = scanner
        .scan_members::<(), _>(&mut &[][..], 1, &mut Charge::default(), |_, record, reported| {
            assert_eq!(record, [0_u8; 0]);
            found.extend(reported.iter().map(|member| (member.ty(), member.range().clone())));
            ControlFlow::Continue(())
        })
        .unwrap();
    assert_eq!(found, [(0, 0..0)]);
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
    let expected = shukuzo_core::decode::select(&root, &[&[0, 1], &[1, 0]]).unwrap();
    for paths in [
        vec![vec![1, 0], vec![0, 1]],
        vec![vec![1, 0], vec![0, 1], vec![1, 0], vec![0, 1]],
        vec![vec![0, 1], vec![0, 1], vec![1, 0]],
    ] {
        let paths: Vec<_> = paths.iter().map(Vec::as_slice).collect();
        assert_eq!(shukuzo_core::decode::select(&root, &paths).unwrap(), expected);
    }
    let expected = shukuzo_core::decode::select(&root, &[&[0], &[1, 0]]).unwrap();
    let dominated = shukuzo_core::decode::select(&root, &[&[1, 0], &[0, 99], &[0]]).unwrap();
    assert_eq!(dominated, expected);
    let whole = shukuzo_core::decode::select(&root, &[&[99], &[]]).unwrap();
    assert_eq!(whole, root);
    for (path, expected) in [(&[2][..], 0), (&[1, 2][..], 1)] {
        let error = shukuzo_core::decode::select(&root, &[path]).unwrap_err();
        let DecodeError::UnknownField { depth } = error else { panic!("{error:?}") };
        assert_eq!(depth, expected, "{path:?}");
    }
    assert!(matches!(
        shukuzo_core::decode::select(&pair, &[&[0, 0]]),
        Err(DecodeError::InvalidPath { depth: 1 })
    ));
}

fn check_list_stride<T: Encode + TypeInfo + 'static>(
    value: T,
    selections: &[&[usize]],
    expected: &[&[u32]],
) {
    let declared = schema::schema::<T>();
    let encoded = value.encode();
    let suffixed = [encoded.as_slice(), &[0xA7, 0x19]].concat();
    for &selection in selections {
        let paths: Vec<_> = selection.iter().map(|&field| vec![0, field]).collect();
        let borrowed: Vec<&[usize]> = paths.iter().map(Vec::as_slice).collect();
        let program = declared.selected(&borrowed);
        for count in [1, 2] {
            let mut inputs = vec![suffixed.as_slice(); count];
            let mut charge = Charge::default();
            let column = program
                .decoder(count, &mut charge)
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
                    .decoder(1, &mut charge)
                    .unwrap()
                    .append(&encoded[..end], &mut charge)
                    .is_err(),
                "selected fields {selection:?}, short at {end}",
            );
        }
    }
}

#[test]
fn projected_fixed_lists_preserve_the_complete_item_stride() {
    check_list_stride(vec![(1_u32, 2_u32), (3, 4)], &[&[0], &[1], &[0, 1]], &[&[1, 3], &[2, 4]]);
    check_list_stride(
        vec![(1_u32, 2_u32, 3_u32), (4, 5, 6)],
        &[&[0], &[1], &[2], &[0, 1], &[0, 2], &[1, 2], &[0, 1, 2]],
        &[&[1, 4], &[2, 5], &[3, 6]],
    );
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
    let declared = schema::from_registry(PortableRegistry { types }, 0);
    let program = declared.program();
    // A sequence of one struct whose own sequence is empty.
    let bytes = [4_u8, 0];
    let mut charge = Charge::default();
    let (decoder, rest) =
        program.decoder(1, &mut charge).unwrap().append(&bytes, &mut charge).unwrap();
    assert_eq!(rest, [0_u8; 0]);
    let column = decoder.finish(&mut charge).unwrap();
    assert_eq!(column.value().as_binary::<i32>().value(0), bytes);
}
