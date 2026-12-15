use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array as _, AsArray as _, RecordBatch};
use arrow::datatypes::{DataType, SchemaRef};
use frame_decode::storage::encode_storage_key_prefix;
use frame_metadata::v14;
use parity_scale_codec::Encode as _;
use serde_json::json;
use shukuzo_core::merkle::Entry;
use shukuzo_store::Store;
use shukuzo_store::file::Kind;
use shukuzo_store::import::Changes;
use sp_storage::well_known_keys;

use crate::code;

fn read(store: &Arc<Store>, changes: &Changes) -> (SchemaRef, Vec<RecordBatch>) {
    let batches = code::typed_batches(store, changes).unwrap();
    (batches[0].schema(), batches)
}

#[test]
fn imported_batches_use_checked_fields() {
    let code = code::metadata_runtime(
        1,
        scale_info::meta_type::<Option<u32>>(),
        v14::StorageHasher::Identity,
    );
    let key = encode_storage_key_prefix("Physical", "Encoded");
    let values = [Some(7_u32), None, Some(11_u32)];
    let states = values.map(|value| {
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), code.clone()),
            (key.to_vec(), value.encode()),
            (b"raw".to_vec(), value.encode()),
        ])
    });
    let states = code::after_bootstrap(&states);
    let first = code::first_before_file_end(states.len());
    let states = code::through_file_range(&states, first);
    let (_directory, source, headers, mut authority, _) = code::history(&states, first, json!({}));
    let keys = [well_known_keys::CODE, key.as_slice(), b"raw"];
    code::advance_through(&source, &mut authority, &headers, &states);
    let snapshots = keys.map(|key| code::bootstrap_snapshots(&source, key, first));
    for bytes in snapshots.into_iter().flatten() {
        let changes = code::written::held(&source, &bytes);
        assert_eq!(read(&source, &changes).1.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    }
    for key in [key.as_slice(), b"raw"] {
        let bytes = code::file(
            &source,
            &Kind::Storage(shukuzo_store::file::Storage::Changes(Entry::Main(
                Entry::of(key).into_owned(),
            ))),
            first + 1,
        )
        .unwrap();
        let changes = code::written::held(&source, &bytes);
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
        let raw = code::raw_batches(&changes).unwrap();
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
        well_known_keys::CODE.to_vec(),
        code::metadata_runtime(1, scale_info::meta_type::<u32>(), v14::StorageHasher::Identity),
    )]);
    let mut expected = BTreeMap::new();
    for index in 0..8193_u32 {
        let key = [prefix.as_slice(), index.encode().as_slice()].concat();
        let value = index.encode();
        let _ = state.insert(key.clone(), value.clone());
        let _ = expected.insert(key, value);
    }
    let (_directory, store, _, _, _document) = code::history(&[state], 0, json!({}));
    assert_eq!(code::close(&store).unwrap(), Some(0..=0));
    let changes = store
        .changes(
            &Kind::Storage(shukuzo_store::file::Storage::Snapshot(Entry::Main(
                Entry::of(&prefix).into_owned(),
            ))),
            0,
        )
        .unwrap();

    let batches = code::raw_batches(&changes).unwrap();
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
