//! Complete typed points beside native key encoding, point proofs, reads and value decoding.
//! One Number and 1/8/32 present or absent Account keys are queried at one historical block,
//! before and after closing its same range. SQL literal binding and planning remain additional
//! work; native key arrays and SDK reference states are prepared outside measurement. Each
//! operation has a fresh 64 MiB pool. Importing, declarations and one Tokio worker are shared.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::array::{ArrayRef, BinaryArray, Int64Array};
use arrow::compute;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use datafusion::execution::memory_pool::MemoryConsumer;
use shukuzo_core::merkle::Entry;
use shukuzo_sql::session::Head;
use shukuzo_store::Store;
use shukuzo_store::availability::Provenance;
use shukuzo_store::finality::Finalized;
use shukuzo_store::schema::Storage;
use sp_core::traits::CallContext;
use sp_runtime::generic::BlockId;

use crate::{memory, query, slice, small};

const BLOCKS_PER_FILE: u32 = 32;
const ITERATIONS: u32 = 8;
const POINTS: usize = 32;

fn fields(storage: &Storage) -> SchemaRef {
    let fields = storage.fields();
    let value = fields.field(fields.index_of("value").unwrap());
    Arc::new(Schema::new(vec![
        Field::new("point", DataType::Int64, false),
        shukuzo_core::schema::view(value),
    ]))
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

fn encoded(
    prefix: &[u8],
    storage: &Storage,
    keys: Option<&ArrayRef>,
    count: usize,
) -> Vec<Vec<u8>> {
    match keys {
        Some(keys) => {
            assert_eq!(storage.hashers().len(), 1);
            let encode =
                shukuzo_core::storage::key(storage.hashers()[0], storage.types(), 0, keys.as_ref())
                    .unwrap();
            (0..count).map(|index| [prefix, &encode.row(index).unwrap()].concat()).collect()
        }
        None => {
            assert_eq!(storage.hashers(), []);
            assert_eq!(count, 1);
            vec![prefix.to_vec()]
        }
    }
}

fn verify(
    store: &Store,
    head: &Finalized,
    block: u32,
    keys: &[Vec<u8>],
    expected: &BTreeMap<Vec<u8>, Vec<u8>>,
) -> Vec<Option<shukuzo_store::file::Row>> {
    keys.iter()
        .map(|key| {
            let entry = Entry::Main(Entry::of(key).into_owned());
            let row = store
                .require_point(head, &entry, block)
                .unwrap()
                .row(key, Provenance::Reported, &mut shukuzo_core::memory::Charge::default())
                .0
                .unwrap();
            let value =
                row.as_ref().and_then(|row| shukuzo_store::file::storage(row.payload()).unwrap());
            assert_eq!(value.map(|value| value.bytes), expected.get(key).map(Vec::as_slice));
            row
        })
        .collect()
}

fn expected(
    storage: &Storage,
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
        let (decoder, rest) = storage
            .value()
            .decoder(1, value.len(), &mut charge)
            .unwrap()
            .append(value, &mut charge)
            .unwrap();
        assert_eq!(rest, b"");
        let column = decoder.finish(&mut charge).unwrap();
        let encoded = shukuzo_core::encode::rows(
            storage.types(),
            storage.hashers().len(),
            column.value().as_ref(),
        )
        .unwrap()
        .row(0)
        .unwrap();
        assert_eq!(&encoded, value);
        let value = compute::cast(column.value(), schema.field(1).data_type()).unwrap();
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
    store: &Store,
    head: &Finalized,
    block: u32,
    prefix: &[u8],
    storage: &Arc<Storage>,
    keys: Option<&ArrayRef>,
    count: usize,
) -> (SchemaRef, Vec<RecordBatch>) {
    let pool = memory::pool();
    let input = MemoryConsumer::new("point keys and reading").register(&pool);
    input.try_grow(count * (prefix.len() + 128)).unwrap();
    let keys = encoded(prefix, storage, keys, count);
    let mut admit = memory::admission("point columns", &pool);
    let schema = fields(storage);
    let column = storage.fields().index_of("value").unwrap();
    let columns = [column];
    let mut batches = Vec::new();
    for (index, key) in keys.iter().enumerate() {
        let entry = Entry::Main(Entry::of(key).into_owned());
        let sources = store.require_point(head, &entry, block).unwrap();
        let mut reading = admit.split(0);
        let row = sources.row(key, Provenance::Applied, &mut reading).0.unwrap();
        let Some(row) = row.filter(|row| row.payload() != [0]) else {
            continue;
        };
        let version = [row.version().unwrap()];
        for batch in storage
            .decode_versions(&version, &entry, Some(&columns[..]), None, None, admit.split(0))
            .unwrap()
        {
            let batch = batch.unwrap();
            assert_eq!(batch.num_rows(), 1);
            admit
                .grow(shukuzo_store::schema::view_bytes(batch.column(0).as_ref()).unwrap() + 128)
                .unwrap();
            let value = compute::cast(batch.column(0), schema.field(1).data_type()).unwrap();
            batches.push(
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int64Array::from(vec![i64::try_from(index).unwrap()])), value],
                )
                .unwrap(),
            );
        }
    }
    (schema, batches)
}

pub(crate) fn run() {
    let last = shukuzo_test_support::slice::slice().blocks.last().unwrap().header.number;
    let end = last - (last + 1) % BLOCKS_PER_FILE;
    let built = slice::imported(BLOCKS_PER_FILE, Some(end));
    let store = built.store;
    let head = store.finalized(None).unwrap().unwrap();
    assert_eq!(head.header().number, end);
    let range = store.unclosed().unwrap().unwrap();
    assert_eq!(*range.start() + BLOCKS_PER_FILE - 1, end);
    let block = *range.start() + BLOCKS_PER_FILE / 2 - 1;
    let parent = store.finalized(Some(&BlockId::Number(block - 1))).unwrap().unwrap();
    let metadata = small::metadata(&store, &parent, CallContext::Onchain);
    let number = frame_decode::storage::encode_storage_key_prefix("System", "Number");
    let account = frame_decode::storage::encode_storage_key_prefix("System", "Account");
    let state = state(block, &[number, account]);
    let scalar =
        store.storage(&metadata, &Entry::Main(Entry::of(&number).into_owned())).unwrap().unwrap();
    let map =
        store.storage(&metadata, &Entry::Main(Entry::of(&account).into_owned())).unwrap().unwrap();
    assert_eq!(map.hashers().len(), 1);
    let future = shukuzo_test_support::slice::slice()
        .blocks
        .iter()
        .zip(&shukuzo_test_support::slice::slice().changes)
        .filter(|(header, _)| header.header.number > block && header.header.number <= end)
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
    let offset = account.len() + map.hashers()[0].len_excluding_key();
    let present_ids = present.iter().map(|key| key[offset..].to_vec()).collect::<Vec<_>>();
    let absent_ids = (0..POINTS)
        .map(|index| {
            let mut bytes = vec![0xFF; 32];
            bytes[28..].copy_from_slice(&u32::try_from(index).unwrap().to_le_bytes());
            bytes
        })
        .collect::<Vec<_>>();
    let arrays = [&present_ids, &absent_ids].map(|ids| {
        let binary = BinaryArray::from_iter_values(ids.iter().map(Vec::as_slice));
        compute::cast(&binary, map.fields().field(0).data_type()).unwrap()
    });
    assert_eq!(encoded(&account, &map, Some(&arrays[0]), POINTS), present);
    let absent = encoded(&account, &map, Some(&arrays[1]), POINTS);
    assert!(absent.iter().all(|key| !state.contains_key(key)));
    let owner = Head::new(Arc::clone(&store));
    let runtime = query::runtime();
    let answer = |sql: &str| query::batches(&runtime, &owner, &head, sql);
    let cases = [
        ("Number", "scalar", &scalar, &number, None, None, vec![1]),
        (
            "Account",
            "present",
            &map,
            &account,
            Some(&arrays[0]),
            Some(&present_ids),
            vec![1, 8, POINTS],
        ),
        (
            "Account",
            "absent",
            &map,
            &account,
            Some(&arrays[1]),
            Some(&absent_ids),
            vec![1, 8, POINTS],
        ),
    ];
    let mut inputs = Vec::new();
    for (name, presence, storage, prefix, keys, ids, counts) in cases {
        for count in counts {
            let encoded = encoded(prefix, storage, keys, count);
            let rows = verify(&store, &head, block, &encoded, &state);
            let expected = expected(storage, &encoded, &state);
            assert_eq!(expected.num_rows(), if presence == "absent" { 0 } else { count });
            let statements = (0..count).map(|index| {
                let key = match ids {
                    Some(ids) => format!(" WHERE key_0 = X'{}'", hex::encode(&ids[index])),
                    None => String::new(),
                };
                format!("SELECT {index} AS point, value FROM System.{name} VERSION AS OF {block}{key}")
            }).collect::<Vec<_>>().join(" UNION ALL ");
            let sql = format!("SELECT * FROM ({statements}) AS points ORDER BY point");
            inputs
                .push((name, presence, storage, prefix, keys, count, encoded, rows, expected, sql));
        }
    }
    let run = |place: &str| {
        assert_eq!(store.head(), Some((end, head.hash())));
        for (name, presence, storage, prefix, keys, count, encoded, rows, expected, sql) in &inputs
        {
            assert_eq!(verify(&store, &head, block, encoded, &state), *rows);
            let native = || direct(&store, &head, block, *prefix, storage, *keys, *count);
            for (schema, batches) in [answer(sql), native()] {
                assert_eq!(schema.fields(), expected.schema().fields());
                let actual = compute::concat_batches(&schema, &batches).unwrap();
                assert_eq!(actual.num_rows(), expected.num_rows());
                assert_eq!(actual.columns(), expected.columns());
            }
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
