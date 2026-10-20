//! Closing recorded Finney values into typed files.

use std::collections::BTreeMap;
use std::sync::Arc;

use frame_decode::storage::encode_storage_key_prefix;
use rayon::ThreadPoolBuilder;
use serde_json::Value;
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_test_utils::vectors::protected;
use sp_storage::TRIE_VALUE_NODE_THRESHOLD;

use crate::Store;
use crate::chain::tests::finney;
use crate::close::tests::{segment_rows, written};
use crate::file::{Kind, Storage};
use crate::generation::KeyRef;
use crate::pruning::Pruning;
use crate::runtime::Metadata;
use crate::schema::FileSchema;

#[test]
fn typed_rows_follow_arrow_shape() {
    let number = 8_867_449_u32;
    let bytes = protected("shapes/finney/metadata.scale");
    assert_eq!(
        hex::encode(sp_crypto_hashing::blake2_256(&bytes)),
        "f606ffa18a8255a267acc5b1c5c5d7dcced8c74d35844fb8814400257a9ba6ae"
    );
    let metadata = Metadata::new(&bytes).unwrap();
    let names: BTreeMap<_, _> = [("MevShield", "AuthorKeys"), ("System", "Events")]
        .into_iter()
        .map(|(pallet, name)| {
            (
                Entry::Main(Entry::of(&encode_storage_key_prefix(pallet, name)).into_owned()),
                format!("{pallet}.{name}"),
            )
        })
        .collect();
    let recorded: Value = serde_json::from_slice(&protected("shapes/finney/closing.json")).unwrap();
    assert_eq!(recorded["number"], number);
    let mut values = BTreeMap::new();
    for row in recorded["values"].as_array().unwrap() {
        let key = hex::decode(row["key"].as_str().unwrap()).unwrap();
        let entry = Entry::Main(Entry::of(&key).into_owned());
        assert_eq!(names[&entry], row["name"].as_str().unwrap());
        assert!(
            values
                .insert(entry, (key, hex::decode(row["value"].as_str().unwrap()).unwrap()))
                .is_none()
        );
    }
    assert_eq!(values.len(), names.len());
    let directory = tempfile::tempdir().unwrap();
    let store = open(directory.path());
    segment_rows(
        &store,
        values
            .values()
            .map(|(key, value)| {
                crate::close::tests::change(
                    KeyRef::Storage { child: None, key },
                    number,
                    Some(StorageBytes {
                        hashed: value.len()
                            >= usize::try_from(TRIE_VALUE_NODE_THRESHOLD)
                                .expect("the threshold fits usize"),
                        bytes: value,
                    }),
                )
                .unwrap()
            })
            .collect(),
    )
    .unwrap();
    for (entry, (_, value)) in &values {
        let (typed, logical, physical) = file(
            &store,
            &Kind::Storage(Storage::Changes(entry.clone())),
            number..=number,
            &metadata,
        );
        assert!(typed, "{}", names[entry]);
        assert_eq!(logical, 1);
        assert_eq!(physical, expected_rows(&names[entry], value), "{}", names[entry]);
    }
}

fn open(directory: &std::path::Path) -> Arc<Store> {
    Store::open(
        directory,
        finney(&[shukuzo_test_support::spec::finney_genesis()]),
        Vec::new(),
        Some(Pruning::default()),
        crate::Resources {
            pools: crate::Pools {
                state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                sync: crate::sync::testing::observed,
            },
            budgets: crate::Budgets {
                cache_bytes: 64 << 20_i32,
                open_files: crate::store::tests::OPEN_FILES,
            },
        },
        None,
        &crate::testing::RANDOMNESS,
    )
    .unwrap()
}

/// The physical rows a recorded value of the entry `name` closes into: one per event for the
/// event list, one otherwise.
fn expected_rows(name: &str, value: &[u8]) -> i64 {
    if name == "System.Events" {
        let mut input = value;
        let count =
            <parity_scale_codec::Compact<u32> as parity_scale_codec::Decode>::decode(&mut input)
                .unwrap()
                .0;
        assert!(count > 1);
        i64::from(count)
    } else {
        1
    }
}

/// Writes `kind` over `blocks` raw and in its selected form, checks that both decode to the same
/// logical rows, and returns whether the selected form is typed, with its logical and physical
/// row counts.
fn file(
    store: &Store,
    kind: &Kind,
    blocks: core::ops::RangeInclusive<u32>,
    metadata: &Metadata,
) -> (bool, u64, i64) {
    let entry = match kind {
        Kind::Storage(Storage::Changes(entry) | Storage::Snapshot(entry)) => entry,
        Kind::Chain(_) => unreachable!("only storage files are closed into typed rows here"),
    };
    let schema = store.storage(metadata, entry).unwrap().map(FileSchema::Storage);
    let raw = written(store, kind, blocks.clone()).unwrap().unwrap();
    let repeated = written(store, kind, blocks.clone()).unwrap().unwrap();
    assert_eq!(raw, repeated, "native writes of the same rows have one identity");
    let rows = stored_rows(&raw);
    let logical = u64::try_from(rows.len()).expect("a row count fits u64");
    let physical = if let Some(schema) = schema {
        let refs: Vec<_> = rows.iter().collect();
        let page_rows = usize::try_from(crate::file::PAGE_ROWS).expect("a page's rows fit usize");
        let mut admit = shukuzo_core::memory::Charge::default();
        let mut total = 0_i64;
        #[expect(clippy::disallowed_methods, reason = "PAGE_ROWS is the constant 512, never zero")]
        let pages = refs.chunks(page_rows);
        for page in pages {
            let encoded: Vec<_> = page
                .iter()
                .map(|((key, block), value)| {
                    crate::file::raw::storage(
                        key,
                        *block,
                        value.as_ref().map(StorageBytes::as_slice),
                        crate::import::BATCH_BYTES,
                    )
                    .unwrap()
                })
                .collect();
            admit.grow(crate::import::batch_bytes(entry, &encoded).unwrap()).unwrap();
            let batch = crate::import::batch(
                entry,
                &encoded,
                crate::import::Keys::Suffix,
                crate::import::Empty::Include,
            )
            .unwrap();
            total += match &schema {
                FileSchema::Storage(storage) => count(
                    crate::close::changes::storage_batch(
                        batch,
                        storage,
                        None,
                        None,
                        admit.split(0),
                    )
                    .unwrap(),
                ),
                FileSchema::Extrinsics { table, .. } => count(
                    crate::close::changes::extrinsics_batch(
                        batch,
                        table,
                        None,
                        None,
                        admit.split(0),
                    )
                    .unwrap(),
                ),
            };
        }
        total
    } else {
        logical.cast_signed()
    };
    (store.storage(metadata, entry).unwrap().is_some(), logical, physical)
}

/// The rows in `batches`, which all decoded.
fn count<E: core::fmt::Debug>(
    batches: impl Iterator<Item = Result<arrow::record_batch::RecordBatch, E>>,
) -> i64 {
    let rows: usize = batches.map(|batch| batch.unwrap().num_rows()).sum();
    i64::try_from(rows).expect("a row count fits i64")
}

type Change = Option<StorageBytes<Vec<u8>>>;
type Rows = BTreeMap<(Vec<u8>, u32), Change>;

fn stored_rows(bytes: &[u8]) -> Rows {
    let mut rows = Rows::new();
    for row in crate::close::tests::selected_native(bytes, None).2 {
        let value = match row.payload()[0] {
            0 => {
                assert_eq!(row.payload().len(), 1);
                None
            }
            tag @ (1 | 2) => {
                let declared = u32::from_le_bytes(
                    <[u8; size_of::<u32>()]>::try_from(&row.payload()[1..5]).unwrap(),
                );
                let length = usize::try_from(declared).expect("a payload length fits usize");
                assert_eq!(row.payload().len(), length + 5);
                Some(StorageBytes { hashed: tag == 2, bytes: Vec::from(&row.payload()[5..]) })
            }
            _ => panic!("native storage payload"),
        };
        let _ = rows.insert((Vec::from(row.key()), row.block), value);
    }
    rows
}
