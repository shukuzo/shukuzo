//! Typed map scans at 1/16/256 stored rows, beside native `point_rows` and the same selected
//! decoder, casts and ordering. Keys and values are u32 under portable runtime metadata.
//! Key-only and key/value projections read one historical block before and after closing its
//! same complete range. SDK trie roots authenticate every generated state; complete native rows
//! and decoded results must stay equal. Importing, declarations and one Tokio worker are shared;
//! each operation captures, enumerates, decodes and orders under a fresh 64 MiB query pool.
use crate::{memory, query, small};

use arrow::array::{ArrayRef, UInt32Array};
use arrow::compute::{cast, concat_batches, sort_to_indices, take};
use arrow::datatypes::{Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use core::num::NonZeroU32;
use datafusion::prelude::SessionConfig;
use frame_decode::storage::encode_storage_key_prefix;
use frame_metadata::v14;
use parity_scale_codec::{DecodeAll as _, Encode as _};
use scale_info::meta_type;
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_sql::session::Head;
use shukuzo_store::availability::Provenance;
use shukuzo_store::chain::Request;
use shukuzo_store::finality::Finalized;
use shukuzo_store::import::BATCH_BYTES;
use shukuzo_store::runtime::HostFunctions;
use shukuzo_store::schema::Storage;
use shukuzo_store::{Store, Unfinalized};
use shukuzo_test_support::spec;
use shukuzo_test_utils::bench::bench;
use shukuzo_test_utils::directory::Scratch;
use sp_core::traits::CallContext;
use sp_runtime::traits::BlakeTwo256;
use sp_storage::StateVersion;
use sp_storage::well_known_keys::{CODE, HEAP_PAGES};
use sp_trie::{LayoutV1, TrieConfiguration as _};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

const BLOCKS_PER_FILE: u32 = 32;
const AT: u32 = 47;
const ITERATIONS: u32 = 16;

fn store(count: u32) -> (Scratch, Arc<Store>, BTreeMap<Vec<u8>, Vec<u8>>) {
    build(
        count,
        v14::StorageEntryType::Map {
            hashers: vec![v14::StorageHasher::Identity],
            key: meta_type::<u32>(),
            value: meta_type::<u32>(),
        },
        |id| id.encode(),
    )
}

pub(crate) fn grid(side: u32, concat: bool) -> (Scratch, Arc<Store>, BTreeMap<Vec<u8>, Vec<u8>>) {
    let hashers = if concat {
        vec![v14::StorageHasher::Twox64Concat, v14::StorageHasher::Blake2_128Concat]
    } else {
        vec![v14::StorageHasher::Identity; 2]
    };
    build(
        side * side,
        v14::StorageEntryType::Map {
            hashers,
            key: meta_type::<(u32, u32)>(),
            value: meta_type::<u32>(),
        },
        |id| {
            let left = (id / side).encode();
            let right = (id % side).encode();
            if concat {
                [
                    sp_crypto_hashing::twox_64(&left).as_slice(),
                    left.as_slice(),
                    sp_crypto_hashing::blake2_128(&right).as_slice(),
                    right.as_slice(),
                ]
                .concat()
            } else {
                [left, right].concat()
            }
        },
    )
}

fn build(
    count: u32,
    ty: v14::StorageEntryType,
    suffix: impl Fn(u32) -> Vec<u8>,
) -> (Scratch, Arc<Store>, BTreeMap<Vec<u8>, Vec<u8>>) {
    let prefix = encode_storage_key_prefix("Measure", "Map");
    let key = |id| [prefix.as_slice(), &suffix(id)].concat();
    let metadata =
        shukuzo_test_support::runtime::storage_metadata(("Measure", 7), "Measure", "Map", ty);
    let code = shukuzo_test_support::runtime::metadata_code(1, 1, metadata);
    let mut initial =
        BTreeMap::from([(CODE.to_vec(), code), (HEAP_PAGES.to_vec(), 64_u64.encode())]);
    initial.extend((0..count).map(|id| (key(id), (100 + id).encode())));
    let mut state = initial.clone();
    let mut expected = BTreeMap::new();
    let mut roots = vec![LayoutV1::<BlakeTwo256>::trie_root(&state)];
    let mut changes = Vec::new();
    for number in 1..2 * BLOCKS_PER_FILE {
        let key = key((number - 1) % count);
        let value = (1000 + number).encode();
        let _ = state.insert(key.clone(), value.clone());
        roots.push(LayoutV1::<BlakeTwo256>::trie_root(&state));
        changes.push(vec![(key, Some(value))]);
        if number == AT {
            let prefix = encode_storage_key_prefix("Measure", "Map");
            expected = state
                .iter()
                .filter(|(key, _)| key.starts_with(&prefix))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect();
        }
    }
    let headers = shukuzo_test_support::history::chain(0, Default::default(), roots);
    let forks = headers
        .iter()
        .enumerate()
        .map(|(set, header)| spec::fork(set as u64, (header.hash(), header.number)))
        .collect::<Vec<_>>();
    let document =
        serde_json::to_vec(&spec::document("generated", initial.clone(), &forks)).unwrap();
    let executor = shukuzo_test_support::runtime::executor::<HostFunctions>(
        sc_executor::DEFAULT_HEAP_ALLOC_PAGES,
    );
    let (chain, _) =
        Request::new(&document, &executor, Some(NonZeroU32::new(BLOCKS_PER_FILE).unwrap()))
            .unwrap();
    let (directory, store) = small::open(chain);
    let mut authorities = store.authority_set();
    let mut finalized = headers
        .iter()
        .map(|header| authorities.advance(core::slice::from_ref(header), None).unwrap().unwrap());
    let body = shukuzo_test_support::history::empty_body();
    {
        let _import = store.import_lock().write();
        let _ = store
            .bootstrap(
                initial.into_iter().map(|(key, value)| {
                    Ok(shukuzo_store::Row {
                        child: None,
                        key,
                        value: StorageBytes { hashed: value.len() >= 33, bytes: value },
                    })
                }),
                &finalized.next().unwrap(),
                Some(&body),
            )
            .unwrap();
    }
    for ((header, changes), finalized) in headers[1..].iter().zip(changes).zip(finalized) {
        store.close_each(|| (), |(), _| {}).unwrap();
        let _import = store.import_lock().write();
        let _ = store
            .commit(
                shukuzo_store::Candidate {
                    changes: Unfinalized::new(
                        header.clone(),
                        changes,
                        Vec::new(),
                        StateVersion::V1,
                        shukuzo_store::Parents::seeded(shukuzo_store::SeedableRandomState::fixed()),
                    ),
                    body: body.clone(),
                    version: StateVersion::V1,
                },
                &finalized,
            )
            .unwrap();
    }
    assert_eq!(expected.len(), count as usize);
    (directory, store, expected)
}

fn fields(storage: &Storage, columns: &[usize]) -> SchemaRef {
    let selected = storage.fields().project(columns).unwrap();
    Arc::new(Schema::new(
        selected.fields().iter().map(|field| shukuzo_core::schema::view(field)).collect::<Vec<_>>(),
    ))
}

fn verify(
    store: &Arc<Store>,
    head: &Finalized,
    expected: &BTreeMap<Vec<u8>, Vec<u8>>,
    batch_rows: usize,
) -> Vec<shukuzo_store::file::Row> {
    let prefix = encode_storage_key_prefix("Measure", "Map");
    let entry = Entry::Main(Entry::of(&prefix).into_owned());
    let captured = store
        .history(
            head,
            &[shukuzo_store::import::Requested {
                entries: Some(BTreeSet::from([entry.clone()])),
                blocks: AT..=AT,
            }],
            None,
        )
        .unwrap();
    let mut rows = Vec::new();
    for (read, _) in captured
        .point_rows(
            entry,
            AT,
            prefix.to_vec(),
            batch_rows,
            BATCH_BYTES,
            Provenance::Reported,
            shukuzo_core::memory::Charge::default(),
        )
        .unwrap()
    {
        rows.extend(read.unwrap().into_iter().filter(|row| row.payload() != [0]));
    }
    rows.sort_by(|left, right| left.key().cmp(right.key()));
    let actual = rows
        .iter()
        .map(|row| {
            let StorageBytes { hashed: _, bytes: value } =
                shukuzo_store::file::storage(row.payload()).unwrap().unwrap();
            (row.key().to_vec(), value.to_vec())
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(rows.len(), actual.len());
    assert_eq!(&actual, expected);
    rows
}

fn expected(
    storage: &Storage,
    input: &BTreeMap<Vec<u8>, Vec<u8>>,
    columns: &[usize],
) -> RecordBatch {
    let mut rows = input
        .iter()
        .map(|(key, value)| {
            (
                u32::decode_all(&mut &key[32..]).unwrap(),
                u32::decode_all(&mut value.as_slice()).unwrap(),
            )
        })
        .collect::<Vec<_>>();
    rows.sort_by_key(|row| row.0);
    let all: Vec<ArrayRef> = vec![
        Arc::new(UInt32Array::from_iter_values(rows.iter().map(|row| row.0))),
        Arc::new(UInt32Array::from_iter_values(rows.iter().map(|row| row.1))),
    ];
    let key = storage.fields().index_of("key_0").unwrap();
    let value = storage.fields().index_of("value").unwrap();
    RecordBatch::try_new(
        fields(storage, columns),
        columns
            .iter()
            .map(|column| {
                Arc::clone(
                    &all[if *column == key {
                        0
                    } else {
                        assert_eq!(*column, value);
                        1
                    }],
                )
            })
            .collect(),
    )
    .unwrap()
}

fn direct(
    store: &Arc<Store>,
    head: &Finalized,
    storage: &Arc<Storage>,
    columns: &Arc<[usize]>,
    batch_rows: usize,
) -> RecordBatch {
    let pool = memory::pool();
    let prefix = encode_storage_key_prefix("Measure", "Map");
    let entry = Entry::Main(Entry::of(&prefix).into_owned());
    let captured = store
        .history(
            head,
            &[shukuzo_store::import::Requested {
                entries: Some(BTreeSet::from([entry.clone()])),
                blocks: AT..=AT,
            }],
            Some(&memory::budget(&pool)),
        )
        .unwrap();
    let admit = memory::admission("map reading", &pool);
    let mut decoding = memory::admission("map decoding", &pool);
    let schema = fields(storage, columns);
    let mut batches = Vec::new();
    for (read, _) in captured
        .point_rows(
            entry.clone(),
            AT,
            prefix.to_vec(),
            batch_rows,
            BATCH_BYTES,
            Provenance::Applied,
            admit,
        )
        .unwrap()
    {
        let mut rows = read.unwrap();
        rows.retain(|row| row.payload() != [0]);
        let versions: Vec<_> = rows.iter().map(|row| row.version().unwrap()).collect();
        for batch in storage
            .decode_versions(&versions, &entry, Some(&columns[..]), None, None, decoding.split(0))
            .unwrap()
        {
            let batch = batch.unwrap();
            let columns = batch
                .columns()
                .iter()
                .zip(schema.fields())
                .map(|(column, field)| {
                    decoding
                        .grow(shukuzo_store::schema::view_bytes(column.as_ref()).unwrap())
                        .unwrap();
                    cast(column, field.data_type()).unwrap()
                })
                .collect();
            batches.push(RecordBatch::try_new(Arc::clone(&schema), columns).unwrap());
        }
    }
    let combined = concat_batches(&schema, &batches).unwrap();
    decoding.grow(combined.get_array_memory_size() * 2 + combined.num_rows() * 8).unwrap();
    let indices = sort_to_indices(combined.column(0).as_ref(), None, None).unwrap();
    let columns = combined
        .columns()
        .iter()
        .map(|column| take(column.as_ref(), &indices, None).unwrap())
        .collect();
    RecordBatch::try_new(schema, columns).unwrap()
}

pub(crate) fn run() {
    let runtime = query::runtime();
    let batch_rows = SessionConfig::new().batch_size();
    for rows in [1, 16, 256] {
        let (_directory, store, input) = store(rows);
        let head = store.finalized(None).unwrap().unwrap();
        let last = head.header().number;
        assert_eq!(last, 2 * BLOCKS_PER_FILE - 1);
        let range = store.unclosed().unwrap().unwrap();
        assert_eq!(range, BLOCKS_PER_FILE..=last);
        assert!(range.contains(&AT));
        let metadata = small::metadata(&store, &head, CallContext::Offchain);
        let prefix = encode_storage_key_prefix("Measure", "Map");
        let entry = Entry::Main(Entry::of(&prefix).into_owned());
        let typed = store.storage(&metadata, &entry).unwrap().unwrap();
        let complete = verify(&store, &head, &input, batch_rows);
        let owner = Head::new(Arc::clone(&store));
        let answer = |sql: &str| query::batch(&runtime, &owner, &head, sql);
        let run = |place: &str| {
            assert_eq!(store.head(), Some((last, head.hash())));
            assert_eq!(verify(&store, &head, &input, batch_rows), complete);
            for (projection, names) in
                [("keys", vec!["key_0"]), ("keys and values", vec!["key_0", "value"])]
            {
                let columns: Arc<[usize]> =
                    names.iter().map(|name| typed.fields().index_of(name).unwrap()).collect();
                let sql = format!(
                    "SELECT {} FROM \"Measure\".\"Map\" VERSION AS OF {AT} ORDER BY key_0",
                    names.join(", ")
                );
                let expected = expected(&typed, &input, &columns);
                for actual in [answer(&sql), direct(&store, &head, &typed, &columns, batch_rows)] {
                    assert_eq!(actual.schema().fields(), expected.schema().fields());
                    assert_eq!(actual.num_rows(), rows as usize);
                    assert_eq!(actual.columns(), expected.columns());
                }
                bench(&format!("scan {rows} typed map {projection} {place}"), ITERATIONS, || {
                    answer(&sql)
                });
                bench(
                    &format!("enumerate and decode {rows} native map {projection} {place}"),
                    ITERATIONS,
                    || direct(&store, &head, &typed, &columns, batch_rows),
                );
            }
        };
        small::places(&store, range, run);
    }
}
