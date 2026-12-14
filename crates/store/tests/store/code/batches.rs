use crate::code::{advance_through, file, history, metadata_runtime, written};
use shukuzo_test_support::runtime::executor;

use arrow::array::{Array as _, AsArray as _, BinaryArray, BooleanArray, RecordBatch, UInt32Array};
use arrow::datatypes::{DataType, SchemaRef};
use frame_decode::storage::encode_storage_key_prefix;
use frame_metadata::v14;
use parity_scale_codec::{Encode, Output};
use scale_info::{TypeInfo, meta_type};
use serde_json::json;

use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_store::file::Kind;
use shukuzo_store::import::Changes;
use shukuzo_store::runtime::Code;
use shukuzo_store::schema::Storage;
use shukuzo_store::{ErrorKind, Store, StoreError, schema};
use sp_storage::well_known_keys::CODE;
use std::collections::BTreeMap;
use std::sync::Arc;

fn read(store: &Arc<Store>, changes: &Changes) -> (SchemaRef, Vec<RecordBatch>) {
    let batches = crate::code::typed_batches(store, changes).unwrap();
    (batches[0].schema(), batches)
}

#[test]
fn storage_rows_use_the_file_mapping() {
    #[derive(TypeInfo)]
    enum Tree {
        Leaf(u32),
        Next(Box<Self>),
    }
    impl Encode for Tree {
        fn encode_to<O: Output + ?Sized>(&self, dest: &mut O) {
            match self {
                Self::Leaf(value) => {
                    dest.push_byte(0);
                    value.encode_to(dest);
                }
                Self::Next(next) => {
                    dest.push_byte(1);
                    next.encode_to(dest);
                }
            }
        }
    }
    let cases = [
        (meta_type::<Option<u32>>(), Some(7_u32).encode(), None::<u32>.encode()),
        (
            meta_type::<Vec<Option<u32>>>(),
            vec![Some(7_u32), None].encode(),
            Vec::<Option<u32>>::new().encode(),
        ),
        (
            meta_type::<Vec<Tree>>(),
            vec![Tree::Next(Box::new(Tree::Leaf(9))), Tree::Leaf(11)].encode(),
            Vec::<Tree>::new().encode(),
        ),
    ];
    for (ty, first, second) in cases {
        let code = metadata_runtime(1, ty, v14::StorageHasher::Identity);
        let prefix = encode_storage_key_prefix("Physical", "Encoded");
        let states = [
            BTreeMap::from([(CODE.to_vec(), code.clone()), (prefix.to_vec(), second.clone())]),
            BTreeMap::from([(CODE.to_vec(), code.clone()), (prefix.to_vec(), first.clone())]),
            BTreeMap::from([(CODE.to_vec(), code.clone()), (prefix.to_vec(), second.clone())]),
            BTreeMap::from([(CODE.to_vec(), code.clone())]),
        ];
        let states = crate::code::after_bootstrap(&states);
        let bootstrap = crate::code::first_before_file_end(states.len());
        let states = crate::code::through_file_range(&states, bootstrap);
        let (_directory, store, headers, mut authority, _) = history(&states, bootstrap, json!({}));
        advance_through(&store, &mut authority, &headers, &states);
        let metadata = Code::new(&code, &executor()).unwrap().metadata().unwrap();
        let storage = store
            .storage(&metadata, &Entry::Main(Entry::of(&prefix).into_owned()))
            .unwrap()
            .unwrap();
        let rows = vec![
            shukuzo_store::import::Row { key: Vec::new(), block: bootstrap + 4, value: None },
            shukuzo_store::import::Row {
                key: Vec::new(),
                block: bootstrap + 3,
                value: Some(StorageBytes { hashed: second.len() >= 33, bytes: second.clone() }),
            },
            shukuzo_store::import::Row {
                key: Vec::new(),
                block: bootstrap + 2,
                value: Some(StorageBytes { hashed: first.len() >= 33, bytes: first.clone() }),
            },
        ];
        for invalid in [
            RecordBatch::new_empty(Arc::new(arrow::datatypes::Schema::empty())),
            RecordBatch::try_new(
                Arc::new(arrow::datatypes::Schema::new(
                    schema::raw("suffix", "value")
                        .fields()
                        .iter()
                        .map(|field| field.as_ref().clone().with_nullable(true))
                        .collect::<Vec<_>>(),
                )),
                vec![
                    Arc::new(BinaryArray::from(vec![Some(&[][..])])),
                    Arc::new(UInt32Array::from(vec![None])),
                    Arc::new(BooleanArray::from(vec![None])),
                    Arc::new(BinaryArray::from(vec![None::<&[u8]>])),
                ],
            )
            .unwrap(),
            RecordBatch::try_new(
                schema::raw("suffix", "value"),
                vec![
                    Arc::new(BinaryArray::from(vec![Some(&[][..])])),
                    Arc::new(UInt32Array::from(vec![1])),
                    Arc::new(BooleanArray::from(vec![Some(false)])),
                    Arc::new(BinaryArray::from(vec![None::<&[u8]>])),
                ],
            )
            .unwrap(),
        ] {
            let error = storage
                .decode_batches(invalid, crate::admission())
                .and_then(Iterator::collect::<Result<Vec<_>, _>>)
                .unwrap_err();
            assert!(error.kind() == ErrorKind::Source, "{error:?}");
            assert!(matches!(error, StoreError::InvalidColumns), "{error:?}");
        }
        let fields = storage.fields();
        let actual = storage
            .decode_batches(raw(rows), crate::admission())
            .and_then(Iterator::collect::<Result<Vec<_>, _>>)
            .unwrap();
        let bytes = file(
            &store,
            &Kind::Storage(shukuzo_store::file::Storage::Changes(Entry::Main(
                Entry::of(&prefix).into_owned(),
            ))),
            bootstrap + 1,
        )
        .unwrap();
        let changes = written::held(&store, &bytes);
        let (expected_fields, expected) = read(&store, &changes);
        assert_eq!(fields, expected_fields);
        let [actual, expected] = [actual, expected].map(|batches| {
            let batch = arrow::compute::concat_batches(&fields, &batches).unwrap();
            let columns = ["block"]
                .into_iter()
                .filter_map(|name| batch.column_by_name(name))
                .map(|column| arrow::compute::SortColumn {
                    values: Arc::clone(column),
                    options: None,
                })
                .collect::<Vec<_>>();
            let order = arrow::compute::lexsort_to_indices(&columns, None).unwrap();
            arrow::compute::take_record_batch(&batch, &order).unwrap()
        });
        assert_eq!(actual, expected);
        let empty = storage
            .decode_batches(raw(Vec::new()), crate::admission())
            .and_then(Iterator::collect::<Result<Vec<_>, _>>)
            .unwrap();
        assert_eq!(empty, []);
        assert!(matches!(
            storage
                .decode_batches(
                    raw(vec![shukuzo_store::import::Row { key: vec![1], block: 1, value: None }]),
                    crate::admission()
                )
                .and_then(Iterator::collect::<Result<Vec<_>, _>>),
            Err(StoreError::InvalidStorageKey(
                shukuzo_core::storage::StorageError::UnexpectedBytes { count: 1 }
            ))
        ));
        let empty = storage
            .decode_batches(
                raw(vec![shukuzo_store::import::Row {
                    key: Vec::new(),
                    block: 1,
                    value: Some(StorageBytes::inline(Vec::new())),
                }]),
                crate::admission(),
            )
            .and_then(Iterator::collect::<Result<Vec<_>, _>>);
        assert!(
            matches!(
                &empty,
                Err(StoreError::Decode(_)
                    | StoreError::InvalidValue(
                        shukuzo_core::decode::DecodeError::UnexpectedEnd
                            | shukuzo_core::decode::DecodeError::Decode(_)
                    ))
            ),
            "{empty:?}"
        );
        let mut trailing = first;
        trailing.push(255);
        assert!(matches!(
            storage
                .decode_batches(
                    raw(vec![shukuzo_store::import::Row {
                        key: Vec::new(),
                        block: 1,
                        value: Some(StorageBytes::inline(trailing))
                    }]),
                    crate::admission()
                )
                .and_then(Iterator::collect::<Result<Vec<_>, _>>),
            Err(StoreError::UnexpectedBytes)
        ));
    }
}

#[test]
fn storage_batches_keep_repeated_keys() {
    let mut registry = scale_info::Registry::new();
    let key_id = registry.register_type(&meta_type::<Vec<u16>>()).id;
    let value_id = registry.register_type(&meta_type::<Vec<Option<u64>>>()).id;

    let storage = Arc::new(
        Storage::new(
            ([0; 32], Arc::new(shukuzo_test_support::runtime::registry_metadata(registry.into()))),
            &frame_decode::storage::StorageInfo {
                keys: vec![frame_decode::storage::StorageKeyInfo {
                    hasher: frame_decode::storage::StorageHasher::Identity,
                    key_id,
                }]
                .into(),
                value_id,
                default_value: None,
                use_old_v9_storage_hashers: false,
            },
        )
        .unwrap(),
    );
    let first = vec![1_u16].encode();
    let second = (0..32_u16).collect::<Vec<_>>().encode();
    let values = [vec![Some(7_u64); 1023], vec![None, Some(11), None]];
    let rows = vec![
        shukuzo_store::import::Row { key: second.clone(), block: 4, value: None },
        shukuzo_store::import::Row {
            key: first.clone(),
            block: 1,
            value: Some(StorageBytes::hashed(values[0].encode())),
        },
        shukuzo_store::import::Row {
            key: second.clone(),
            block: 2,
            value: Some(StorageBytes::inline(values[1].encode())),
        },
        shukuzo_store::import::Row {
            key: first.clone(),
            block: 3,
            value: Some(StorageBytes::inline(Vec::<Option<u64>>::new().encode())),
        },
    ];
    let batches = storage
        .decode_batches(raw(rows), crate::admission())
        .and_then(Iterator::collect::<Result<Vec<_>, _>>)
        .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).collect::<Vec<_>>(), [4]);
    let mut actual = BTreeMap::new();
    let batch = &batches[0];
    let blocks = batch.column(1).as_primitive::<arrow::datatypes::UInt32Type>();
    assert_eq!(blocks.value(0), 4);
    let hashed = batch.column(2).as_boolean();
    let encode_key = shukuzo_core::storage::key(
        frame_decode::storage::StorageHasher::Identity,
        storage.types(),
        0,
        batch.column(0).as_ref(),
    )
    .unwrap();
    let encode_value =
        shukuzo_core::encode::rows(storage.types(), 1, batch.column(3).as_ref()).unwrap();
    for row in 0..batch.num_rows() {
        let suffix = encode_key.row(row).unwrap();
        let value = if hashed.is_valid(row) {
            Some(encode_value.row(row).unwrap())
        } else {
            assert!(batch.column(3).is_null(row));
            None
        };
        assert!(
            actual
                .insert(
                    (suffix, blocks.value(row)),
                    (hashed.is_valid(row).then(|| hashed.value(row)), value),
                )
                .is_none()
        );
    }
    let [first_value, second_value] = values.map(|items| items.encode());
    let expected = BTreeMap::from([
        ((first.clone(), 1), (Some(true), Some(first_value))),
        ((second.clone(), 2), (Some(false), Some(second_value))),
        ((first, 3), (Some(false), Some(Vec::<Option<u64>>::new().encode()))),
        ((second, 4), (None, None)),
    ]);
    assert_eq!(actual, expected);
}

#[test]
fn imported_batches_use_checked_fields() {
    let code = metadata_runtime(1, meta_type::<Option<u32>>(), v14::StorageHasher::Identity);
    let key = encode_storage_key_prefix("Physical", "Encoded");
    let values = [Some(7_u32), None, Some(11_u32)];
    let states = values.map(|value| {
        BTreeMap::from([
            (CODE.to_vec(), code.clone()),
            (key.to_vec(), value.encode()),
            (b"raw".to_vec(), value.encode()),
        ])
    });
    let states = crate::code::after_bootstrap(&states);
    let first = crate::code::first_before_file_end(states.len());
    let states = crate::code::through_file_range(&states, first);
    let (_directory, source, headers, mut authority, _) = history(&states, first, json!({}));
    let keys = [CODE, key.as_slice(), b"raw"];
    advance_through(&source, &mut authority, &headers, &states);
    let snapshots = keys.map(|key| crate::code::bootstrap_snapshots(&source, key, first));
    for bytes in snapshots.into_iter().flatten() {
        let changes = written::held(&source, &bytes);
        assert_eq!(read(&source, &changes).1.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    }
    for key in [key.as_slice(), b"raw"] {
        let bytes = file(
            &source,
            &Kind::Storage(shukuzo_store::file::Storage::Changes(Entry::Main(
                Entry::of(key).into_owned(),
            ))),
            first + 1,
        )
        .unwrap();
        let changes = written::held(&source, &bytes);
        let (schema, batches) = read(&source, &changes);
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        let block = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name("block")
                    .unwrap()
                    .as_primitive::<arrow::datatypes::UInt32Type>()
                    .values()
                    .iter()
                    .copied()
            })
            .collect::<Vec<_>>();
        assert_eq!(block, [first + 2, first + 3]);
        if key == b"raw" {
            assert_eq!(schema.field_with_name("value").unwrap().data_type(), &DataType::Binary);
            let actual = batches
                .iter()
                .flat_map(|batch| batch.column_by_name("value").unwrap().as_binary::<i32>().iter())
                .collect::<Vec<_>>();
            assert_eq!(
                actual,
                [Some(values[1].encode().as_slice()), Some(values[2].encode().as_slice())]
            );
        } else {
            let field = schema.field_with_name("value").unwrap();
            assert_eq!(field.data_type(), &DataType::UInt32);
            assert!(!field.metadata().contains_key("scale_path"));
            assert!(!field.metadata().contains_key("scale_type"));
            assert!(field.is_nullable());
            let actual = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column_by_name("value")
                        .unwrap()
                        .as_primitive::<arrow::datatypes::UInt32Type>()
                        .iter()
                })
                .collect::<Vec<_>>();
            assert_eq!(actual, [None, Some(11)]);
            assert!(batches.iter().all(|batch| {
                batch.column_by_name("hashed").unwrap().as_boolean().null_count() == 0
            }));
        }
        let raw = crate::code::raw_batches(&changes).unwrap();
        let raw = arrow::compute::concat_batches(&raw[0].schema(), &raw).unwrap();
        assert_eq!(raw.num_rows(), 2);
        assert_eq!(
            raw.column_by_name("key").unwrap().as_binary::<i32>().iter().collect::<Vec<_>>(),
            [Some(key), Some(key)]
        );
        assert_eq!(
            raw.column_by_name("value").unwrap().as_binary::<i32>().iter().collect::<Vec<_>>(),
            [Some(values[1].encode().as_slice()), Some(values[2].encode().as_slice())]
        );
    }
}

#[test]
fn raw_snapshot_batches_are_bounded() {
    let prefix = [19; 32];
    let mut state = BTreeMap::from([(
        CODE.to_vec(),
        metadata_runtime(1, meta_type::<u32>(), v14::StorageHasher::Identity),
    )]);
    let mut expected = BTreeMap::new();
    for index in 0..8193_u32 {
        let key = [prefix.as_slice(), index.encode().as_slice()].concat();
        let value = index.encode();
        let _ = state.insert(key.clone(), value.clone());
        let _ = expected.insert(key, value);
    }
    let (_directory, store, _, _, _document) = history(&[state], 0, json!({}));
    assert_eq!(crate::code::close(&store).unwrap(), Some(0..=0));
    let changes = store
        .changes(
            &Kind::Storage(shukuzo_store::file::Storage::Snapshot(Entry::Main(
                Entry::of(&prefix).into_owned(),
            ))),
            0,
        )
        .unwrap();

    let batches = crate::code::raw_batches(&changes).unwrap();
    assert!(batches.len() > 1);
    assert!(batches.iter().all(|batch| batch.num_rows() <= 512));
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 8193);
    let mut actual = BTreeMap::new();
    for batch in batches {
        let keys = batch.column(0).as_binary::<i32>();
        let values = batch.column(3).as_binary::<i32>();
        for row in 0..batch.num_rows() {
            assert!(actual.insert(keys.value(row).to_vec(), values.value(row).to_vec()).is_none());
        }
    }
    assert_eq!(actual, expected);
}

fn raw(rows: Vec<shukuzo_store::import::Row>) -> RecordBatch {
    RecordBatch::try_new(
        schema::raw("suffix", "value"),
        vec![
            Arc::new(BinaryArray::from_iter_values(rows.iter().map(|row| row.key.as_slice()))),
            Arc::new(UInt32Array::from_iter_values(rows.iter().map(|row| row.block))),
            Arc::new(BooleanArray::from_iter(
                rows.iter().map(|row| row.value.as_ref().map(|value| value.hashed)),
            )),
            Arc::new(BinaryArray::from_iter(
                rows.iter().map(|row| row.value.as_ref().map(|value| value.bytes.as_slice())),
            )),
        ],
    )
    .unwrap()
}
