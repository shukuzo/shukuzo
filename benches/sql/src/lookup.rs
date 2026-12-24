//! Complete typed points beside native key encoding, point proofs, reads and value decoding.
//! One Number and 1/8/32 present or absent Account keys are queried at one historical block,
//! before and after closing its same range. SQL literal binding and planning remain additional
//! work; native key arrays and SDK reference states are prepared outside measurement. Each
//! operation has a fresh 64 MiB pool. Importing, declarations and one Tokio worker are shared.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::array::Int64Array;
use arrow::compute;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use datafusion::execution::memory_pool::MemoryConsumer;
use shukuzo_core::merkle::Entry;
use shukuzo_core::storage;
use shukuzo_store::Store;
use shukuzo_store::availability::Provenance;
use shukuzo_store::finality::Finalized;

use crate::small::{self, DeclaredStorage};
use crate::{memory, query, recorded};

const ITERATIONS: u32 = 8;
const POINTS: usize = 32;

fn fields(storage: &DeclaredStorage) -> SchemaRef {
    let fields = storage.fields();
    let value = fields.field(fields.index_of("value").unwrap());
    Arc::new(Schema::new(vec![Field::new("point", DataType::Int64, false), value.clone()]))
}

fn state(block: u32, prefixes: &[[u8; 32]]) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let slice = shukuzo_test_support::slice::slice();
    let wanted = |key: &[u8]| prefixes.iter().any(|prefix| key.starts_with(prefix));
    let mut state = slice.state[&None]
        .iter()
        .filter(|(key, _)| wanted(key))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<BTreeMap<_, _>>();
    for (header, changes) in slice.blocks.iter().zip(&slice.changes) {
        if header.header.number > block {
            break;
        }
        for (key, value) in changes.get(&None).into_iter().flatten() {
            if wanted(key) {
                match value {
                    Some(value) => {
                        let _ = state.insert(key.clone(), value.clone());
                    }
                    None => {
                        let _ = state.remove(key);
                    }
                }
            }
        }
    }
    state
}

fn encoded(prefix: &[u8], storage: &DeclaredStorage, ids: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let Some(&hasher) = storage.hashers().first() else { return vec![prefix.to_vec()] };
    ids.iter()
        .map(|id| {
            let mut key = prefix.to_vec();
            storage::append_reversible_key(hasher, id, &mut key).unwrap();
            key
        })
        .collect()
}

fn expected(
    storage: &DeclaredStorage,
    keys: &[Vec<u8>],
    state: &BTreeMap<Vec<u8>, Vec<u8>>,
) -> RecordBatch {
    let schema = fields(storage);
    let mut rows = Vec::new();
    for (index, key) in keys.iter().enumerate() {
        let Some(value) = state.get(key) else {
            continue;
        };
        let mut charge = shukuzo_core::memory::Charge::default();
        let (decoder, rest) =
            storage.value().decoder(1, &mut charge).unwrap().append(value, &mut charge).unwrap();
        assert_eq!(rest, b"");
        let value = decoder.finish(&mut charge).unwrap();
        rows.push(
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(vec![i64::try_from(index).unwrap()])), value],
            )
            .unwrap(),
        );
    }
    compute::concat_batches(&schema, &rows).unwrap()
}

fn direct(
    store: &Arc<Store>,
    head: &Finalized,
    block: u32,
    prefix: &[u8],
    storage: &DeclaredStorage,
    ids: &[Vec<u8>],
) -> (SchemaRef, Vec<RecordBatch>) {
    let pool = memory::pool();
    let input = MemoryConsumer::new("point keys and reading").register(&pool);
    input.try_grow(ids.len().max(1) * (prefix.len() + 128)).unwrap();
    let keys = encoded(prefix, storage, ids);
    let mut admit = memory::admission("point columns", &pool);
    let schema = fields(storage);
    let column = storage.fields().index_of("value").unwrap();
    let columns = [column];
    let mut batches = Vec::new();
    for (index, key) in keys.iter().enumerate() {
        let entry = Entry::Main(Entry::of(key).into_owned());
        let mut reading = admit.split(0);
        let (mut rows, _) = store
            .read_view()
            .point_pairs(
                head,
                &entry,
                &[(Some(key), block)],
                Provenance::Applied,
                usize::MAX,
                &mut reading,
            )
            .unwrap();
        let Some(row) =
            rows.remove(0).unwrap().filter(|row| row.version().unwrap().value.is_some())
        else {
            continue;
        };
        let version = [row.version().unwrap()];
        let mut batch_admit = admit.split(0);
        let batch = storage.decode_versions(&version, &columns, &mut batch_admit);
        admit.grow(128).unwrap();
        let value = Arc::clone(batch.column(0));
        batches.push(
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(vec![i64::try_from(index).unwrap()])), value],
            )
            .unwrap(),
        );
    }
    (schema, batches)
}

pub(crate) fn run() {
    let (built, head, owner, range) = recorded::unclosed();
    let store = built.store;
    let block = *range.start() + recorded::BLOCKS_PER_FILE / 2 - 1;
    let number = frame_decode::storage::encode_storage_key_prefix("System", "Number");
    let account = frame_decode::storage::encode_storage_key_prefix("System", "Account");
    let state = state(block, &[number, account]);
    let scalar = DeclaredStorage::load(&store, "System", "Number", block);
    let map = DeclaredStorage::load(&store, "System", "Account", block);
    let future = shukuzo_test_support::slice::slice()
        .blocks
        .iter()
        .zip(&shukuzo_test_support::slice::slice().changes)
        .filter(|(header, _)| header.header.number > block && range.contains(&header.header.number))
        .flat_map(|(_, changes)| changes.get(&None).into_iter().flatten())
        .filter(|(key, _)| key.starts_with(&account) && state.contains_key(key))
        .map(|(key, _)| key.clone())
        .collect::<BTreeSet<_>>();
    let mut seen = BTreeSet::new();
    let present = future
        .into_iter()
        .chain(state.keys().filter(|key| key.starts_with(&account)).cloned())
        .filter(|key| seen.insert(key.clone()))
        .take(POINTS)
        .collect::<Vec<_>>();
    assert_eq!(present.len(), POINTS);
    let offset = account.len() + 16;
    let present_ids = present.iter().map(|key| key[offset..].to_vec()).collect::<Vec<_>>();
    let absent_ids = (0..POINTS)
        .map(|index| {
            let mut bytes = vec![0xFF; 32];
            bytes[28..].copy_from_slice(&u32::try_from(index).unwrap().to_le_bytes());
            bytes
        })
        .collect::<Vec<_>>();
    let answer = |sql: &str| query::batch(&owner, &head, sql);
    let mut inputs = vec![("Number", "scalar", &scalar, &number, &[][..])];
    for (presence, ids) in [("present", &present_ids), ("absent", &absent_ids)] {
        for count in [1, 8, POINTS] {
            inputs.push(("Account", presence, &map, &account, &ids[..count]));
        }
    }
    let inputs = inputs
        .into_iter()
        .map(|(name, presence, storage, prefix, ids)| {
            let expected = expected(storage, &encoded(prefix, storage, ids), &state);
            let mut keys = ids
                .iter()
                .map(|id| format!(" WHERE key_0 = '{}'", recorded::address(id)))
                .collect::<Vec<_>>();
            if keys.is_empty() {
                keys.push(String::new());
            }
            let statements = keys
                .iter()
                .enumerate()
                .map(|(index, key)| {
                    format!(
                        "SELECT {index} AS point, value FROM System.{name} VERSION AS OF {block}{key}"
                    )
                })
                .collect::<Vec<_>>()
                .join(" UNION ALL ");
            let sql = format!("SELECT * FROM ({statements}) AS points ORDER BY point");
            (name, presence, storage, prefix, ids, keys.len(), expected, sql)
        })
        .collect::<Vec<_>>();
    let run = |place: &str| {
        for (name, presence, storage, prefix, ids, count, expected, sql) in &inputs {
            let native = || direct(&store, &head, block, *prefix, storage, ids);
            assert_eq!(answer(sql).columns(), expected.columns());
            shukuzo_test_utils::bench::bench(
                &format!("answer {count} {presence} {name} points {place}"),
                ITERATIONS,
                || answer(sql),
            );
            shukuzo_test_utils::bench::bench(
                &format!("encode, read and decode {count} {presence} {name} points {place}"),
                ITERATIONS,
                native,
            );
        }
    };
    small::places(&store, range, run);
}
