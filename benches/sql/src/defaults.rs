//! Versioned point reads of present, absent and nullable values, with their declaration
//! metadata held in the result schema.
use crate::{memory, query, small};

use arrow::array::{ArrayRef, Int64Array, UInt32Array};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use core::num::NonZeroU32;
use datafusion::execution::memory_pool::MemoryConsumer;
use frame_decode::storage::encode_storage_key_prefix;
use frame_metadata::v14;
use parity_scale_codec::{DecodeAll as _, Encode as _};
use scale_info::meta_type;
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_sql::session::Head;
use shukuzo_store::finality::Finalized;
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
use std::collections::BTreeMap;
use std::sync::Arc;

const WIDTH: u32 = 32;
const AT: u32 = 47;
const LAST: u32 = 2 * WIDTH - 1;
const ITERATIONS: u32 = 8;
const KEYS: u32 = 8;

fn declaration(name: &str) -> (v14::StorageEntryModifier, Vec<u8>) {
    match name {
        "Optional" => (v14::StorageEntryModifier::Optional, vec![0]),
        "Default" => (v14::StorageEntryModifier::Default, Some(77_u32).encode()),
        _ => panic!("unknown generated storage entry"),
    }
}

fn key(name: &str, id: u32) -> Vec<u8> {
    let suffix = id.encode();
    [
        encode_storage_key_prefix("Measure", name).as_slice(),
        sp_crypto_hashing::twox_64(&suffix).as_slice(),
        &suffix,
    ]
    .concat()
}

fn value(number: u32, id: u32) -> Option<Vec<u8>> {
    if id >= 2 * KEYS && number == AT {
        None
    } else if (KEYS..2 * KEYS).contains(&id) {
        Some(None::<u32>.encode())
    } else {
        Some(Some(1000 + number * 3 * KEYS + id).encode())
    }
}

fn build() -> (Scratch, Arc<Store>, BTreeMap<Vec<u8>, Vec<u8>>) {
    let metadata = shukuzo_test_support::runtime::pallets_metadata(vec![v14::PalletMetadata {
        name: "Measure",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Measure",
            entries: ["Optional", "Default"]
                .into_iter()
                .map(|name| {
                    let (modifier, default) = declaration(name);
                    v14::StorageEntryMetadata {
                        name,
                        modifier,
                        ty: v14::StorageEntryType::Map {
                            hashers: vec![v14::StorageHasher::Twox64Concat],
                            key: meta_type::<u32>(),
                            value: meta_type::<Option<u32>>(),
                        },
                        default,
                        docs: Vec::new(),
                    }
                })
                .collect(),
        }),
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index: 7,
    }]);
    let mut initial = BTreeMap::from([
        (CODE.to_vec(), shukuzo_test_support::runtime::metadata_code(1, 1, metadata)),
        (HEAP_PAGES.to_vec(), 64_u64.encode()),
    ]);
    for name in ["Optional", "Default"] {
        initial.extend((0..3 * KEYS).map(|id| (key(name, id), value(0, id).unwrap())));
    }
    let mut state = initial.clone();
    let mut roots = vec![LayoutV1::<BlakeTwo256>::trie_root(&state)];
    let mut changes = Vec::new();
    let mut expected = BTreeMap::new();
    for number in 1..=LAST {
        let mut writes = Vec::new();
        for name in ["Optional", "Default"] {
            for id in (0..KEYS).chain(2 * KEYS..3 * KEYS) {
                let key = key(name, id);
                let value = value(number, id);
                match &value {
                    Some(value) => {
                        let _ = state.insert(key.clone(), value.clone());
                    }
                    None => {
                        let _ = state.remove(&key);
                    }
                }
                writes.push((key, value));
            }
        }
        roots.push(LayoutV1::<BlakeTwo256>::trie_root(&state));
        changes.push(writes);
        if number == AT {
            expected = state.clone();
        }
    }
    let headers = shukuzo_test_support::history::chain(0, Default::default(), roots);
    let forks = headers
        .iter()
        .enumerate()
        .map(|(set, header)| spec::fork(set as u64, (header.hash(), header.number)))
        .collect::<Vec<_>>();
    let executor = shukuzo_test_support::runtime::executor::<HostFunctions>(
        sc_executor::DEFAULT_HEAP_ALLOC_PAGES,
    );
    let (chain, _) = shukuzo_store::chain::Request::new(
        &serde_json::to_vec(&spec::document("generated", initial.clone(), &forks)).unwrap(),
        &executor,
        Some(NonZeroU32::new(WIDTH).unwrap()),
    )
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
    (directory, store, expected)
}

fn fields(name: &str) -> SchemaRef {
    let (modifier, default) = declaration(name);
    let modifier = match modifier {
        v14::StorageEntryModifier::Optional => "Optional",
        v14::StorageEntryModifier::Default => "Default",
    };
    let value = Field::new("value", DataType::UInt32, true).with_metadata(
        [
            (String::from("modifier"), String::from(modifier)),
            (String::from("default"), format!("0x{}", hex::encode(default))),
        ]
        .into_iter()
        .collect(),
    );
    Arc::new(Schema::new(vec![
        Field::new("point", DataType::Int64, false),
        Field::new("key_0", DataType::UInt32, false),
        value,
    ]))
}

fn expected(name: &str, ids: &[u32], state: &BTreeMap<Vec<u8>, Vec<u8>>) -> RecordBatch {
    let mut points = Vec::new();
    let mut keys = Vec::new();
    let mut values = Vec::new();
    for (point, id) in ids.iter().enumerate() {
        if let Some(value) = state.get(&key(name, *id)) {
            points.push(i64::try_from(point).unwrap());
            keys.push(*id);
            values.push(Option::<u32>::decode_all(&mut value.as_slice()).unwrap());
        }
    }
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(points)),
        Arc::new(UInt32Array::from(keys)),
        Arc::new(UInt32Array::from(values)),
    ];
    RecordBatch::try_new(fields(name), columns).unwrap()
}

fn verify(
    store: &Store,
    head: &Finalized,
    name: &str,
    ids: &[u32],
    state: &BTreeMap<Vec<u8>, Vec<u8>>,
) -> Vec<Option<shukuzo_store::file::Row>> {
    ids.iter()
        .map(|id| {
            let key = key(name, *id);
            let row = store
                .require_point(head, &Entry::Main(Entry::of(&key).into_owned()), AT)
                .unwrap()
                .row(
                    &key,
                    shukuzo_store::availability::Provenance::Reported,
                    &mut shukuzo_core::memory::Charge::default(),
                )
                .0
                .unwrap();
            assert_eq!(
                row.as_ref()
                    .and_then(|row| shukuzo_store::file::storage(row.payload()).unwrap())
                    .map(|value| value.bytes),
                state.get(&key).map(Vec::as_slice),
            );
            row
        })
        .collect()
}

fn direct(
    store: &Store,
    head: &Finalized,
    storage: &Arc<Storage>,
    name: &str,
    ids: &[u32],
) -> RecordBatch {
    let pool = memory::pool();
    let input = MemoryConsumer::new("versioned point inputs").register(&pool);
    input.try_grow(ids.len() * 256).unwrap();
    let mut admit = memory::admission("versioned point columns", &pool);
    let prefix = encode_storage_key_prefix("Measure", name);
    let entry = Entry::Main(Entry::of(&prefix).into_owned());
    let native_fields = storage.fields();
    let columns =
        [native_fields.index_of("key_0").unwrap(), native_fields.index_of("value").unwrap()];
    let schema = fields(name);
    let mut batches = Vec::new();
    for (point, id) in ids.iter().enumerate() {
        let key_array = UInt32Array::from(vec![*id]);
        let suffix =
            shukuzo_core::storage::key(storage.hashers()[0], storage.types(), 0, &key_array)
                .unwrap()
                .row(0)
                .unwrap();
        let key = [prefix.as_slice(), &suffix].concat();
        let mut reading = admit.split(0);
        let row = store
            .require_point(head, &entry, AT)
            .unwrap()
            .row(&key, shukuzo_store::availability::Provenance::Applied, &mut reading)
            .0
            .unwrap()
            .filter(|row| row.payload() != [0]);
        let Some(row) = row else { continue };
        let version = [row.version().unwrap()];
        let mut decoded = storage
            .decode_versions(&version, &entry, Some(&columns[..]), None, None, admit.split(0))
            .unwrap();
        let batch = decoded.next().unwrap().unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert!(decoded.next().is_none());
        admit.grow(1024).unwrap();
        let output: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![i64::try_from(point).unwrap()])),
            Arc::clone(batch.column(0)),
            Arc::clone(batch.column(1)),
        ];
        batches.push(RecordBatch::try_new(Arc::clone(&schema), output).unwrap());
    }
    admit.grow(batches.iter().map(RecordBatch::get_array_memory_size).sum()).unwrap();
    concat_batches(&schema, &batches).unwrap()
}

pub(crate) fn run() {
    let (_directory, store, state) = build();
    let head = store.finalized(None).unwrap().unwrap();
    assert_eq!(head.header().number, LAST);
    let range = store.unclosed().unwrap().unwrap();
    assert_eq!(range, WIDTH..=LAST);
    let metadata = small::metadata(&store, &head, CallContext::Offchain);
    let runtime = query::runtime();
    let owner = Head::new(Arc::clone(&store));
    let answer = |sql: &str| query::batch(&runtime, &owner, &head, sql);
    let mut cases = Vec::new();
    for name in ["Optional", "Default"] {
        let prefix = encode_storage_key_prefix("Measure", name);
        let entry = Entry::Main(Entry::of(&prefix).into_owned());
        let storage = store.storage(&metadata, &entry).unwrap().unwrap();
        for (presence, start) in
            [("stored", 0), ("null", KEYS), ("deleted", 2 * KEYS), ("unwritten", 3 * KEYS)]
        {
            for count in [1, 4, KEYS] {
                let ids = (start..start + count).collect::<Vec<_>>();
                let rows = verify(&store, &head, name, &ids, &state);
                let points = ids.iter().enumerate().map(|(point, id)| {
                    format!("SELECT {point} AS point, key_0, value FROM Measure.{name} VERSION AS OF {AT} WHERE key_0 = {id}")
                }).collect::<Vec<_>>().join(" UNION ALL ");
                let sql = format!("SELECT * FROM ({points}) AS points ORDER BY point");
                let expected = expected(name, &ids, &state);
                cases.push((name, presence, Arc::clone(&storage), ids, rows, sql, expected));
            }
        }
    }
    let run = |place: &str| {
        assert_eq!(store.head(), Some((LAST, head.hash())));
        for (name, presence, storage, ids, rows, sql, expected) in &cases {
            assert_eq!(verify(&store, &head, name, ids, &state), *rows);
            let native = || direct(&store, &head, storage, name, ids);
            for actual in [answer(sql), native()] {
                assert_eq!(actual.num_rows(), expected.num_rows());
                assert_eq!(actual.columns(), expected.columns());
                assert_eq!(actual.schema().fields().len(), expected.schema().fields().len());
                for (actual, expected) in
                    actual.schema().fields().iter().zip(expected.schema().fields())
                {
                    assert_eq!(actual.name(), expected.name());
                    assert_eq!(actual.data_type(), expected.data_type());
                    for (name, value) in expected.metadata() {
                        assert_eq!(actual.metadata().get(name), Some(value));
                    }
                }
            }
            let count = ids.len();
            println!(
                "{count} {presence} {name} points {place} yielded {} rows",
                expected.num_rows()
            );
            bench(&format!("answer {count} {presence} {name} points {place}"), ITERATIONS, || {
                answer(sql)
            });
            bench(
                &format!("read and decode {count} {presence} {name} points {place}"),
                ITERATIONS,
                native,
            );
        }
    };
    small::places(&store, range, run);
}
