use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{
    Array as _, BinaryArray, BooleanArray, ListArray, RecordBatch, StructArray, UInt8Array,
    UInt32Array,
};
use frame_metadata::{RuntimeMetadataPrefixed, v14, v15};
use parity_scale_codec::Encode;
use scale_info::{TypeInfo, meta_type};
use serde_json::json;
use shukuzo_core::merkle::Entry;
use shukuzo_store::file::Kind;
use shukuzo_store::{Store, Unfinalized};
use sp_runtime::generic::UncheckedExtrinsic;
use sp_storage::StateVersion;
use sp_storage::well_known_keys::CODE;

use crate::code::{Phase, advance, file, history, metadata_code, metadata_runtime, written};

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
                    ty: v14::StorageEntryType::Plain(meta_type::<Vec<Record>>()),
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
            address_ty: meta_type::<()>(),
            signature_ty: meta_type::<()>(),
            call_ty: meta_type::<Call>(),
            extra_ty: meta_type::<()>(),
            signed_extensions: Vec::new(),
        },
        meta_type::<()>(),
        Vec::new(),
        v15::OuterEnums {
            call_enum_ty: meta_type::<Call>(),
            event_enum_ty: meta_type::<()>(),
            error_enum_ty: meta_type::<()>(),
        },
        // V15 declares no aggregate extrinsic type, so a custom value registers the V14
        // declaration's SDK extrinsic in the registry both versions share.
        v15::CustomMetadata {
            map: BTreeMap::from([(
                "extrinsic",
                v15::CustomValueMetadata {
                    ty: meta_type::<UncheckedExtrinsic<(), Call, (), ()>>(),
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
    let codes = [metadata_code(1, 1, v14.clone().into()), metadata_code(1, 1, v15.clone().into())];
    let declarations = [RuntimeMetadataPrefixed::from(v14), v15.into()];
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Encoded");
    let states: Vec<_> = (0..4)
        .map(|block| {
            BTreeMap::from([
                (CODE.to_vec(), codes[usize::from(block >= 2)].clone()),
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
    let (_directory, source, headers, mut authority, document) = history(&states, first, json!({}));
    crate::code::advance_through(&source, &mut authority, &headers, &states);
    let snapshots = crate::code::bootstrap_snapshots(&source, &key, first);
    let snapshot = &snapshots[1];
    let changes = file(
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
    for (bytes, expected) in
        [(snapshot, vec![0, 1]), (&changes, vec![0, 1, 0, 1, 0, 1]), (&latest, vec![0, 1])]
    {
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
        let indices = rows[0]
            .column_by_name("index")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap();
        assert_eq!(indices.values().as_ref(), expected);
    }
}

#[test]
fn indexed_values_decode_by_block_and_index() {
    let cases = [
        (
            meta_type::<Vec<Item>>(),
            vec![
                vec![Item::Branch(vec![11]), Item::Leaf(3)].encode(),
                vec![Item::Leaf(5), Item::Branch(vec![]), Item::Leaf(7)].encode(),
                Vec::<Item>::new().encode(),
                vec![Item::Leaf(9), Item::Branch(vec![13])].encode(),
            ],
        ),
        (
            meta_type::<Vec<Vec<u32>>>(),
            vec![
                vec![vec![3_u32], vec![]].encode(),
                vec![vec![], vec![7_u32, 9]].encode(),
                Vec::<Vec<u32>>::new().encode(),
                vec![vec![13_u32], vec![]].encode(),
            ],
        ),
        (
            meta_type::<Vec<u8>>(),
            vec![
                vec![3_u8, 5].encode(),
                vec![7_u8, 9, 11].encode(),
                Vec::<u8>::new().encode(),
                vec![13_u8, 17].encode(),
            ],
        ),
    ];
    for (shape, values) in cases {
        let code = metadata_runtime(1, shape, v14::StorageHasher::Identity);
        let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Encoded");
        let states: Vec<_> = values
            .iter()
            .map(|value| {
                BTreeMap::from([(CODE.to_vec(), code.clone()), (key.to_vec(), value.clone())])
            })
            .collect();
        let states = crate::code::after_bootstrap(&states);
        let bootstrap = crate::code::first_before_file_end(states.len());
        let states = crate::code::through_file_range(&states, bootstrap);
        let (_directory, source, headers, mut authority, _) =
            history(&states, bootstrap, json!({}));
        crate::code::advance_through(&source, &mut authority, &headers, &states);
        let bytes = file(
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
        let batch = &decoded[0];
        if shape == meta_type::<Vec<u8>>() {
            assert_eq!(batch.num_rows(), 3);
            assert_eq!(
                batch.column_by_name("value").unwrap().data_type(),
                &arrow::datatypes::DataType::Binary
            );
        } else {
            let positions = batch
                .column_by_name("index")
                .unwrap()
                .as_any()
                .downcast_ref::<UInt32Array>()
                .unwrap();
            let blocks = batch
                .column_by_name("block")
                .unwrap()
                .as_any()
                .downcast_ref::<UInt32Array>()
                .unwrap();
            for (number, value) in values[1..].iter().enumerate() {
                let count = if shape == meta_type::<Vec<Item>>() {
                    [3, 0, 2][number]
                } else {
                    [2, 0, 2][number]
                };
                let actual: Vec<_> =
                    (0..batch.num_rows())
                        .filter(|&row| blocks.value(row) == bootstrap + 2 + number as u32)
                        .map(|row| {
                            if positions.is_valid(row) { Some(positions.value(row)) } else { None }
                        })
                        .collect();
                assert_eq!(
                    actual,
                    if count == 0 { vec![None] } else { (0..count).map(Some).collect() }
                );
                assert_ne!(value, b"");
            }
        }
        let all = arrow::compute::concat_batches(&decoded[0].schema(), &decoded).unwrap();
        let blocks =
            all.column_by_name("block").unwrap().as_any().downcast_ref::<UInt32Array>().unwrap();
        let value = all.column_by_name("value").unwrap();
        let expected_blocks = if shape == meta_type::<Vec<Item>>() {
            let items = value.as_any().downcast_ref::<StructArray>().unwrap();
            let tags =
                items.column_by_name("tag").unwrap().as_any().downcast_ref::<UInt8Array>().unwrap();
            let variants = items
                .column_by_name("variants")
                .unwrap()
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            let leaves = variants
                .column_by_name("Leaf")
                .unwrap()
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            let leaf_values = leaves.column(0).as_any().downcast_ref::<UInt32Array>().unwrap();
            let branches = variants
                .column_by_name("Branch")
                .unwrap()
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            let branch_values = branches.column(0).as_any().downcast_ref::<ListArray>().unwrap();
            let actual = (0..items.len())
                .map(|row| {
                    if items.is_null(row) {
                        return None;
                    }
                    assert!(tags.is_valid(row));
                    assert!(variants.is_valid(row));
                    let value = match tags.value(row) {
                        0 => {
                            assert!(leaves.is_valid(row));
                            assert!(leaf_values.is_valid(row));
                            vec![leaf_values.value(row)]
                        }
                        7 => {
                            assert!(branches.is_valid(row));
                            assert!(branch_values.is_valid(row));
                            let values = branch_values.value(row);
                            let values = values.as_any().downcast_ref::<UInt32Array>().unwrap();
                            assert_eq!(values.null_count(), 0);
                            values.values().to_vec()
                        }
                        tag => panic!("unexpected Item tag {tag}"),
                    };
                    Some((tags.value(row), value))
                })
                .collect::<Vec<_>>();
            assert_eq!(
                actual,
                [
                    Some((0, vec![5])),
                    Some((7, vec![])),
                    Some((0, vec![7])),
                    None,
                    Some((0, vec![9])),
                    Some((7, vec![13])),
                ]
            );
            vec![2, 2, 2, 3, 4, 4]
        } else if shape == meta_type::<Vec<Vec<u32>>>() {
            let lists = value.as_any().downcast_ref::<ListArray>().unwrap();
            let actual = lists
                .iter()
                .map(|values| {
                    values.map(|values| {
                        let values = values.as_any().downcast_ref::<UInt32Array>().unwrap();
                        assert_eq!(values.null_count(), 0);
                        values.values().to_vec()
                    })
                })
                .collect::<Vec<_>>();
            assert_eq!(
                actual,
                [Some(vec![]), Some(vec![7, 9]), None, Some(vec![13]), Some(vec![])]
            );
            vec![2, 2, 3, 4, 4]
        } else {
            assert_eq!(shape, meta_type::<Vec<u8>>());
            let bytes = value.as_any().downcast_ref::<BinaryArray>().unwrap();
            assert_eq!(
                bytes.iter().collect::<Vec<_>>(),
                [Some(&[7, 9, 11][..]), Some(&[][..]), Some(&[13, 17][..])]
            );
            vec![2, 3, 4]
        };
        assert_eq!(
            blocks.values().as_ref(),
            expected_blocks.into_iter().map(|number| bootstrap + number).collect::<Vec<_>>()
        );
    }
}

#[test]
fn indexed_empty_values_are_distinct() {
    let code = metadata_runtime(1, meta_type::<Vec<Option<u32>>>(), v14::StorageHasher::Identity);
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
            let mut state = BTreeMap::from([(CODE.to_vec(), code.clone())]);
            if let Some(value) = value {
                let _ = state.insert(key.to_vec(), value.encode());
            }
            state
        })
        .collect();
    let states = crate::code::after_bootstrap(&states);
    let first = crate::code::first_before_file_end(states.len());
    let states = crate::code::through_file_range(&states, first);
    let (_directory, source, headers, mut authority, document) = history(&states, first, json!({}));
    for index in 1..states.len() {
        if [2, 9].contains(&index) {
            let finalized = authority.advance(&headers[index..index + 1], None).unwrap().unwrap();
            let _ = {
                let _import = source.import_lock().write();
                source.commit(
                    shukuzo_store::Candidate {
                        changes: Unfinalized::new(
                            headers[index].clone(),
                            vec![(key.to_vec(), Some(states[index][key.as_slice()].clone()))],
                            Vec::new(),
                            StateVersion::V1,
                        ),
                        body: shukuzo_test_support::history::empty_body(),
                        version: StateVersion::V1,
                    },
                    &finalized,
                )
            }
            .unwrap();
        } else {
            advance(&source, &mut authority, &headers[index], &states[index - 1], &states[index]);
        }
    }
    let snapshots = crate::code::bootstrap_snapshots(&source, &key, first);
    let snapshot = &snapshots[1];
    let changes = file(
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
        (snapshot.clone(), first + 1..=first + 1, vec![(None, first + 1, Some(false), None)]),
        (changes.clone(), first + 2..=first + 2, vec![(None, first + 2, Some(false), None)]),
        (changes.clone(), first + 3..=first + 3, vec![]),
        (changes.clone(), first + 6..=first + 6, vec![(None, first + 6, None, None)]),
        (changes.clone(), first + 7..=first + 7, vec![]),
        (
            changes.clone(),
            first + 8..=first + 9,
            vec![(None, first + 8, Some(false), None), (None, first + 9, Some(false), None)],
        ),
        (latest, first + 9..=first + 9, vec![(None, first + 9, Some(false), None)]),
    ] {
        let mut actual = Vec::new();
        for batch in batches(&source, &bytes) {
            let indices = batch.column(0).as_any().downcast_ref::<UInt32Array>().unwrap();
            let blocks = batch.column(1).as_any().downcast_ref::<UInt32Array>().unwrap();
            let hashed = batch.column(2).as_any().downcast_ref::<BooleanArray>().unwrap();
            let values = batch.column(3).as_any().downcast_ref::<UInt32Array>().unwrap();
            actual.extend((0..batch.num_rows()).map(|row| {
                (
                    indices.iter().nth(row).unwrap(),
                    blocks.value(row),
                    hashed.iter().nth(row).unwrap(),
                    values.iter().nth(row).unwrap(),
                )
            }));
        }
        actual.retain(|(_, block, _, _)| blocks.contains(block));
        assert_eq!(actual, expected);
    }
    let rows = batches(&source, &changes);
    assert_eq!(rows.len(), 1);
    let batch = &rows[0];
    assert_eq!(batch.num_rows(), 7);
    let blocks = batch.column(1).as_any().downcast_ref::<UInt32Array>().unwrap();
    assert_eq!(blocks.values().as_ref(), [2, 4, 4, 5, 6, 8, 9].map(|block| first + block));
    let values = batch.column(3).as_any().downcast_ref::<UInt32Array>().unwrap();
    assert!(values.is_null(1));
    assert_eq!(values, &UInt32Array::from(vec![None, None, Some(7), None, None, None, None]));
    assert_eq!(batch.column(0).as_any().downcast_ref::<UInt32Array>().unwrap().value(1), 0);
    let received = written::held(&source, &changes);
    let imported = crate::code::typed_batches(&source, &received).unwrap();
    assert_eq!(imported[0], *batch);
}
