use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array as _, AsArray as _, BooleanArray, ListArray, RecordBatch, UInt32Array};
use frame_metadata::{RuntimeMetadataPrefixed, v14, v15};
use parity_scale_codec::Encode;
use scale_info::TypeInfo;
use serde_json::json;
use shukuzo_core::merkle::Entry;
use shukuzo_store::Store;
use shukuzo_store::file::Kind;
use sp_runtime::generic::UncheckedExtrinsic;
use sp_storage::{StateVersion, well_known_keys};

use crate::code::{Phase, written};

#[expect(trivial_numeric_casts, reason = "the derived encoder casts each variant index")]
mod shapes;

use shapes::{Item, Node};

fn batches(store: &Arc<Store>, bytes: &[u8]) -> Vec<RecordBatch> {
    let shukuzo_store::file::ReadFile { kind, range: _, rows, charge: _charge } =
        crate::code::read_file(store, bytes);
    let Kind::Storage(
        shukuzo_store::file::Storage::Changes(entry)
        | shukuzo_store::file::Storage::Snapshot(entry),
    ) = kind
    else {
        panic!("expected storage file");
    };
    crate::code::typed_rows(store, &entry, rows).unwrap()
}

/// A runtime's call enum: one pallet's calls at that pallet's index.
#[derive(TypeInfo)]
#[expect(dead_code, reason = "declared only for its type information")]
enum Call {
    Example(ExampleCall),
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "declared only for its type information")]
enum ExampleCall {
    Remark,
}

#[derive(Encode, TypeInfo)]
struct Record {
    phase: Phase,
    event: Node,
}

#[test]
fn metadata_version_keeps_schema_range() {
    let v15 = v15::RuntimeMetadataV15::new(
        vec![v15::PalletMetadata {
            name: "Example",
            storage: Some(v14::PalletStorageMetadata {
                prefix: "Physical",
                entries: vec![v14::StorageEntryMetadata {
                    name: "Encoded",
                    modifier: v14::StorageEntryModifier::Optional,
                    ty: v14::StorageEntryType::Plain(scale_info::meta_type::<Vec<Record>>()),
                    default: Vec::new(),
                    docs: Vec::new(),
                }],
            }),
            calls: None,
            event: None,
            constants: Vec::new(),
            error: None,
            index: 0,
            docs: Vec::new(),
        }],
        v15::ExtrinsicMetadata {
            version: 4,
            address_ty: scale_info::meta_type::<()>(),
            signature_ty: scale_info::meta_type::<()>(),
            call_ty: scale_info::meta_type::<Call>(),
            extra_ty: scale_info::meta_type::<()>(),
            signed_extensions: Vec::new(),
        },
        scale_info::meta_type::<()>(),
        Vec::new(),
        v15::OuterEnums {
            call_enum_ty: scale_info::meta_type::<Call>(),
            event_enum_ty: scale_info::meta_type::<()>(),
            error_enum_ty: scale_info::meta_type::<()>(),
        },
        // V15 declares no aggregate extrinsic type, so a custom value registers the V14
        // declaration's SDK extrinsic in the registry both versions share.
        v15::CustomMetadata {
            map: BTreeMap::from([(
                "extrinsic",
                v15::CustomValueMetadata {
                    ty: scale_info::meta_type::<UncheckedExtrinsic<(), Call, (), ()>>(),
                    value: Vec::new(),
                },
            )]),
        },
    );
    let v14 = v14::RuntimeMetadataV14 {
        types: v15.types.clone(),
        pallets: v15
            .pallets
            .iter()
            .map(|pallet| v14::PalletMetadata {
                name: pallet.name.clone(),
                storage: pallet.storage.clone(),
                calls: pallet.calls.clone(),
                event: pallet.event.clone(),
                constants: pallet.constants.clone(),
                error: pallet.error.clone(),
                index: pallet.index,
            })
            .collect(),
        extrinsic: v14::ExtrinsicMetadata {
            ty: v15.custom.map["extrinsic"].ty,
            version: 4,
            signed_extensions: Vec::new(),
        },
        ty: v15.ty,
    };
    assert_eq!(v14.types, v15.types);
    let codes = [
        shukuzo_test_support::runtime::metadata_code(1, 1, v14.clone().into()),
        shukuzo_test_support::runtime::metadata_code(1, 1, v15.clone().into()),
    ];
    let declarations = [RuntimeMetadataPrefixed::from(v14), v15.into()];
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Encoded");
    let states: Vec<_> = (0..4)
        .map(|block| {
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), codes[usize::from(block >= 2)].clone()),
                (
                    key.to_vec(),
                    vec![
                        Record { phase: Phase::Initialization, event: Node::Leaf(block) },
                        Record { phase: Phase::ApplyExtrinsic(block), event: Node::Branch(vec![]) },
                    ]
                    .encode(),
                ),
            ])
        })
        .collect();
    let states = crate::code::after_bootstrap(&states);
    let first = crate::code::first_before_file_end(states.len());
    let states = crate::code::through_file_range(&states, first);
    let (_directory, source, headers, mut authority, document) =
        crate::code::history(&states, first, json!({}));
    crate::code::advance_through(&source, &mut authority, &headers, &states);
    let snapshots = crate::code::bootstrap_snapshots(&source, &key, first);
    let snapshot = &snapshots[1];
    let changes = crate::code::file(
        &source,
        &Kind::Storage(shukuzo_store::file::Storage::Changes(Entry::Main(
            Entry::of(&key).into_owned(),
        ))),
        first + 1,
    )
    .unwrap();
    // reason: a store bootstrapped three blocks after the first types its first history point's
    // snapshot, at the fourth.
    let latest = crate::code::closed_file(
        &document,
        &headers,
        &states[..5],
        &vec![(StateVersion::V1, Vec::new()); 5],
        3,
        &Kind::Storage(shukuzo_store::file::Storage::Snapshot(Entry::Main(
            Entry::of(&key).into_owned(),
        ))),
        first + 4,
    );
    for (bytes, expected) in [(snapshot, vec![2]), (&changes, vec![2, 2, 2]), (&latest, vec![2])] {
        let shukuzo_store::file::ReadFile { kind: _, range: _, rows: native, charge: _charge } =
            crate::code::read_file(&source, bytes);
        for row in &native {
            let declaration = crate::code::declaration(&source, row.block).unwrap().unwrap();
            assert_eq!(
                declaration.identity(),
                sp_crypto_hashing::blake2_256(
                    &declarations[usize::from(row.block >= first + 4)].encode()
                )
            );
        }
        let rows = batches(&source, bytes);
        assert_eq!(rows.len(), 1);
        let values =
            rows[0].column_by_name("value").unwrap().as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(
            (0..values.len()).map(|row| values.value_length(row)).collect::<Vec<_>>(),
            expected
        );
    }
}

#[test]
fn list_and_binary_values_decode_by_block() {
    let cases = [
        (
            scale_info::meta_type::<Vec<Item>>(),
            vec![
                vec![Item::Branch(vec![11]), Item::Leaf(3)].encode(),
                vec![Item::Leaf(5), Item::Branch(vec![]), Item::Leaf(7)].encode(),
                Vec::<Item>::new().encode(),
                vec![Item::Leaf(9), Item::Branch(vec![13])].encode(),
            ],
        ),
        (
            scale_info::meta_type::<Vec<Vec<u32>>>(),
            vec![
                vec![vec![3_u32], vec![]].encode(),
                vec![vec![], vec![7_u32, 9]].encode(),
                Vec::<Vec<u32>>::new().encode(),
                vec![vec![13_u32], vec![]].encode(),
            ],
        ),
        (
            scale_info::meta_type::<Vec<u8>>(),
            vec![
                vec![3_u8, 5].encode(),
                vec![7_u8, 9, 11].encode(),
                Vec::<u8>::new().encode(),
                vec![13_u8, 17].encode(),
            ],
        ),
    ];
    for (shape, values) in cases {
        let code = crate::code::metadata_runtime(1, shape, v14::StorageHasher::Identity);
        let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Encoded");
        let states: Vec<_> = values
            .iter()
            .map(|value| {
                BTreeMap::from([
                    (well_known_keys::CODE.to_vec(), code.clone()),
                    (key.to_vec(), value.clone()),
                ])
            })
            .collect();
        let states = crate::code::after_bootstrap(&states);
        let bootstrap = crate::code::first_before_file_end(states.len());
        let states = crate::code::through_file_range(&states, bootstrap);
        let (_directory, source, headers, mut authority, _) =
            crate::code::history(&states, bootstrap, json!({}));
        crate::code::advance_through(&source, &mut authority, &headers, &states);
        let bytes = crate::code::file(
            &source,
            &Kind::Storage(shukuzo_store::file::Storage::Changes(Entry::Main(
                Entry::of(&key).into_owned(),
            ))),
            bootstrap + 1,
        )
        .unwrap();
        let shukuzo_store::file::ReadFile { kind: _, range: _, rows: native, charge: _charge } =
            crate::code::read_file(&source, &bytes);
        assert_eq!(native.len(), 3);
        for (row, value) in native.iter().zip(&values[1..]) {
            assert_eq!(shukuzo_store::file::storage(row.payload()).unwrap().unwrap().bytes, value);
        }
        let received = written::held(&source, &bytes);
        let decoded = crate::code::typed_batches(&source, &received).unwrap();
        let batch = arrow::compute::concat_batches(&decoded[0].schema(), &decoded).unwrap();
        assert_eq!(batch.num_rows(), 3);
        let blocks =
            batch.column_by_name("block").unwrap().as_any().downcast_ref::<UInt32Array>().unwrap();
        assert_eq!(blocks.values().as_ref(), &[2, 3, 4].map(|block| bootstrap + block));
        let value = batch.column_by_name("value").unwrap();
        assert_eq!(value.null_count(), 0);
        if shape == scale_info::meta_type::<Vec<u8>>() {
            assert_eq!(value.data_type(), &arrow::datatypes::DataType::Binary);
            let actual: Vec<&[u8]> =
                (0..value.len()).map(|row| value.as_binary::<i32>().value(row)).collect();
            assert_eq!(actual, [&[7_u8, 9, 11][..], &[][..], &[13_u8, 17][..]]);
        } else if shape == scale_info::meta_type::<Vec<Vec<u32>>>() {
            let lists = value.as_any().downcast_ref::<ListArray>().unwrap();
            assert_eq!(
                nested_u32_lists(lists),
                vec![
                    vec![vec![], vec![7_u32, 9]],
                    Vec::<Vec<u32>>::new(),
                    vec![vec![13_u32], vec![]],
                ]
            );
        } else {
            let lists = value.as_any().downcast_ref::<ListArray>().unwrap();
            assert_eq!(
                decoded_item_lists(lists),
                vec![
                    vec![
                        (String::from("Leaf"), Some(5), None),
                        (String::from("Branch"), None, Some(vec![])),
                        (String::from("Leaf"), Some(7), None),
                    ],
                    Vec::new(),
                    vec![
                        (String::from("Leaf"), Some(9), None),
                        (String::from("Branch"), None, Some(vec![13])),
                    ],
                ]
            );
        }
    }
}

fn nested_u32_lists(lists: &ListArray) -> Vec<Vec<Vec<u32>>> {
    let mut rows = Vec::with_capacity(lists.len());
    for row in 0..lists.len() {
        let inner = lists.value(row);
        let inner = inner.as_list::<i32>();
        let mut items = Vec::with_capacity(inner.len());
        for index in 0..inner.len() {
            let values = inner.value(index);
            let values = values.as_primitive::<arrow::datatypes::UInt32Type>();
            items.push(Vec::from(values.values().as_ref()));
        }
        rows.push(items);
    }
    rows
}

type DecodedItem = (String, Option<u32>, Option<Vec<u32>>);

fn decoded_item_lists(lists: &ListArray) -> Vec<Vec<DecodedItem>> {
    let mut rows = Vec::with_capacity(lists.len());
    for row in 0..lists.len() {
        let items = lists.value(row);
        let items = items.as_struct();
        let tags = items.column_by_name("tag").unwrap().as_string::<i32>();
        let leaves =
            items.column_by_name("Leaf").unwrap().as_primitive::<arrow::datatypes::UInt32Type>();
        let branches = items.column_by_name("Branch").unwrap().as_list::<i32>();
        let mut decoded = Vec::with_capacity(items.len());
        for index in 0..items.len() {
            let leaf = if leaves.is_valid(index) { Some(leaves.value(index)) } else { None };
            let branch = if branches.is_valid(index) {
                let values = branches.value(index);
                let values = values.as_primitive::<arrow::datatypes::UInt32Type>();
                Some(Vec::from(values.values().as_ref()))
            } else {
                None
            };
            decoded.push((String::from(tags.value(index)), leaf, branch));
        }
        rows.push(decoded);
    }
    rows
}

#[test]
fn indexed_empty_values_are_distinct() {
    let code = crate::code::metadata_runtime(
        1,
        scale_info::meta_type::<Vec<Option<u32>>>(),
        v14::StorageHasher::Identity,
    );
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Encoded");
    let values = [
        Some(vec![]),
        Some(vec![]),
        Some(vec![]),
        Some(vec![None, Some(7_u32)]),
        Some(vec![]),
        None,
        None,
        Some(vec![]),
        Some(vec![]),
    ];
    let states: Vec<_> = values
        .iter()
        .map(|value| {
            let mut state = BTreeMap::from([(well_known_keys::CODE.to_vec(), code.clone())]);
            if let Some(value) = value {
                let _ = state.insert(key.to_vec(), value.encode());
            }
            state
        })
        .collect();
    let states = crate::code::after_bootstrap(&states);
    let first = crate::code::first_before_file_end(states.len());
    let states = crate::code::through_file_range(&states, first);
    let (_directory, source, headers, mut authority, document) =
        crate::code::history(&states, first, json!({}));
    for index in 1..states.len() {
        crate::code::advance(
            &source,
            &mut authority,
            &headers[index],
            &states[index - 1],
            &states[index],
        );
    }
    let snapshots = crate::code::bootstrap_snapshots(&source, &key, first);
    let snapshot = &snapshots[1];
    let changes = crate::code::file(
        &source,
        &Kind::Storage(shukuzo_store::file::Storage::Changes(Entry::Main(
            Entry::of(&key).into_owned(),
        ))),
        first + 1,
    )
    .unwrap();
    // reason: a store bootstrapped at the eighth block after the first types its first history
    // point's snapshot, at the ninth.
    let latest = crate::code::closed_file(
        &document,
        &headers,
        &states[..10],
        &vec![(StateVersion::V1, Vec::new()); 10],
        8,
        &Kind::Storage(shukuzo_store::file::Storage::Snapshot(Entry::Main(
            Entry::of(&key).into_owned(),
        ))),
        first + 9,
    );
    for (bytes, blocks, expected) in [
        (snapshot.clone(), first + 1..=first + 1, vec![(first + 1, Some(false), Some(0))]),
        (changes.clone(), first + 2..=first + 2, vec![]),
        (changes.clone(), first + 3..=first + 3, vec![]),
        (changes.clone(), first + 6..=first + 6, vec![(first + 6, None, None)]),
        (changes.clone(), first + 8..=first + 9, vec![(first + 8, Some(false), Some(0))]),
        (latest, first + 9..=first + 9, vec![(first + 9, Some(false), Some(0))]),
    ] {
        let mut actual = Vec::new();
        for batch in batches(&source, &bytes) {
            let numbers = batch.column(0).as_any().downcast_ref::<UInt32Array>().unwrap();
            let hashed = batch.column(1).as_any().downcast_ref::<BooleanArray>().unwrap();
            let values = batch.column(2).as_any().downcast_ref::<ListArray>().unwrap();
            for (row, hashed) in hashed.iter().enumerate() {
                let number = numbers.value(row);
                if blocks.contains(&number) {
                    actual.push((
                        number,
                        hashed,
                        if values.is_valid(row) { Some(values.value_length(row)) } else { None },
                    ));
                }
            }
        }
        assert_eq!(actual, expected);
    }
    let rows = batches(&source, &changes);
    assert_eq!(rows.len(), 1);
    let batch = &rows[0];
    assert_eq!(batch.num_rows(), 4);
    let blocks = batch.column(0).as_any().downcast_ref::<UInt32Array>().unwrap();
    assert_eq!(blocks.values().as_ref(), [4, 5, 6, 8].map(|block| first + block));
    let values = batch.column(2).as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(values.value_offsets(), &[0, 2, 2, 2, 2]);
    assert!(values.is_null(2));
    let first_items = values.value(0);
    assert_eq!(
        first_items.as_primitive::<arrow::datatypes::UInt32Type>().iter().collect::<Vec<_>>(),
        [None, Some(7_u32)]
    );
    let received = written::held(&source, &changes);
    let imported = crate::code::typed_batches(&source, &received).unwrap();
    assert_eq!(imported[0], *batch);
}
