//! Complete map points with and without requested defaults, beside native key encoding,
//! point reads, key/value decoding and Arrow construction. Generated Optional and Default
//! entries contain ordinary values, stored nulls and keys deleted at the queried block;
//! another key set was never written. Raw metadata defaults stay opaque and never replace
//! a stored null. SDK roots authenticate every generated state, and complete native rows
//! and all answers must stay equal across closing the same range at the same head.
//! Importing, metadata, SQL strings and one Tokio worker are shared. Each operation starts
//! with a fresh 64 MiB query pool. Native output omits SQL planning, joins and stream handoff.
use crate::{memory, query, small};

use arrow::array::{ArrayRef, BinaryArray, Int64Array, StringArray, UInt32Array, new_null_array};
use arrow::compute::{cast, concat_batches};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use core::num::NonZeroU32;
use datafusion::execution::memory_pool::MemoryConsumer;
use frame_decode::storage::encode_storage_key_prefix;
use frame_metadata::v14;
use parity_scale_codec::{DecodeAll as _, Encode as _};
use scale_info::meta_type;
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_core::storage::KeyBatch;
use shukuzo_sql::session::Head;
use shukuzo_store::finality::Finalized;
use shukuzo_store::runtime::HostFunctions;
use shukuzo_store::schema::{Pallet, Storage};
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

fn fields(defaults: bool) -> SchemaRef {
    let mut fields = vec![
        Field::new("point", DataType::Int64, false),
        Field::new("key_0", DataType::UInt32, false),
        Field::new("value", DataType::UInt32, true),
    ];
    if defaults {
        fields.extend([
            Field::new("modifier", DataType::Utf8, false),
            Field::new("default", DataType::Binary, true),
        ]);
    }
    Arc::new(Schema::new(fields))
}

fn expected(
    name: &str,
    ids: &[u32],
    state: &BTreeMap<Vec<u8>, Vec<u8>>,
    defaults: bool,
) -> RecordBatch {
    let (modifier, bytes) = declaration(name);
    let modifier = match modifier {
        v14::StorageEntryModifier::Optional => "Optional",
        v14::StorageEntryModifier::Default => "Default",
    };
    let mut points = Vec::new();
    let mut keys = Vec::new();
    let mut values = Vec::new();
    let mut omitted = Vec::new();
    for (point, id) in ids.iter().enumerate() {
        let value = state.get(&key(name, *id));
        if defaults || value.is_some() {
            points.push(i64::try_from(point).unwrap());
            keys.push(*id);
            values.push(
                value.and_then(|value| Option::<u32>::decode_all(&mut value.as_slice()).unwrap()),
            );
            omitted.push(if value.is_none() { Some(bytes.as_slice()) } else { None });
        }
    }
    let count = keys.len();
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(points)),
        Arc::new(UInt32Array::from(keys)),
        Arc::new(UInt32Array::from(values)),
    ];
    if defaults {
        let modifiers: ArrayRef = Arc::new(StringArray::from(vec![modifier; count]));
        columns.extend([modifiers, Arc::new(BinaryArray::from(omitted))]);
    }
    RecordBatch::try_new(fields(defaults), columns).unwrap()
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
    pallet: &Pallet,
    name: &str,
    ids: &[u32],
    defaults: bool,
) -> RecordBatch {
    let pool = memory::pool();
    let input = MemoryConsumer::new("default point inputs").register(&pool);
    input.try_grow(ids.len() * 256).unwrap();
    let mut admit = memory::admission("default point columns", &pool);
    let prefix = encode_storage_key_prefix("Measure", name);
    let entry = Entry::Main(Entry::of(&prefix).into_owned());
    let native_fields = storage.fields();
    let columns = Arc::from([
        native_fields.index_of("key_0").unwrap(),
        native_fields.index_of("value").unwrap(),
    ]);
    let schema = fields(defaults);
    let mut batches = Vec::new();
    for (point, id) in ids.iter().enumerate() {
        let key_array = UInt32Array::from(vec![*id]);
        let suffix =
            shukuzo_core::storage::key(storage.hashers()[0], storage.types(), 0, &key_array)
                .unwrap()
                .row(0)
                .unwrap();
        let key = [prefix.as_slice(), &suffix].concat();
        let requested = if defaults {
            let keys =
                KeyBatch::new(storage.keys(), storage.hashers(), &[&suffix], &mut admit).unwrap();
            let (_, column) = keys.columns().next().unwrap();
            let key = cast(column.as_ref(), &DataType::UInt32).unwrap();
            Some((key, pallet.default(&entry).unwrap()))
        } else {
            None
        };
        let mut reading = admit.split(0);
        let row = store
            .require_point(head, &entry, AT)
            .unwrap()
            .row(&key, shukuzo_store::availability::Provenance::Applied, &mut reading)
            .0
            .unwrap()
            .filter(|row| row.payload() != [0]);
        let present = row.is_some();
        let values = row.map(|row| {
            let mut batches = storage
                .decode_rows(
                    vec![row],
                    &entry,
                    Some(Arc::clone(&columns)),
                    None,
                    None,
                    admit.split(0),
                )
                .unwrap();
            let batch = batches.next().unwrap().unwrap();
            assert_eq!(batch.num_rows(), 1);
            assert!(batches.next().is_none());
            batch
        });
        let (key, value) = match &values {
            Some(batch) => (Arc::clone(batch.column(0)), Arc::clone(batch.column(1))),
            None => match &requested {
                Some((key, _)) => (Arc::clone(key), new_null_array(&DataType::UInt32, 1)),
                None => continue,
            },
        };
        admit.grow(1024).unwrap();
        let mut output: Vec<ArrayRef> =
            vec![Arc::new(Int64Array::from(vec![i64::try_from(point).unwrap()])), key, value];
        if let Some((_, (modifier, bytes))) = requested {
            let modifier = match modifier {
                v14::StorageEntryModifier::Optional => "Optional",
                v14::StorageEntryModifier::Default => "Default",
            };
            let modifier: ArrayRef = Arc::new(StringArray::from(vec![modifier]));
            output.extend([
                modifier,
                Arc::new(BinaryArray::from(vec![(!present).then_some(bytes.as_slice())])),
            ]);
        }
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
    let facts = store.facts(&metadata).unwrap().unwrap();
    let pallet = facts.pallets().unwrap().iter().find(|pallet| pallet.name() == "Measure").unwrap();
    let runtime = query::runtime();
    let owner = Head::new(Arc::clone(&store));
    let answer = |sql: &str| query::batch(&runtime, &owner, &head, sql);
    let mut cases = Vec::new();
    for name in ["Optional", "Default"] {
        let prefix = encode_storage_key_prefix("Measure", name);
        let entry = Entry::Main(Entry::of(&prefix).into_owned());
        assert_eq!(pallet.default(&entry).unwrap(), declaration(name));
        let storage = store.storage(&metadata, &entry).unwrap().unwrap();
        for (presence, start) in
            [("stored", 0), ("null", KEYS), ("deleted", 2 * KEYS), ("unwritten", 3 * KEYS)]
        {
            for count in [1, 4, KEYS] {
                let ids = (start..start + count).collect::<Vec<_>>();
                let rows = verify(&store, &head, name, &ids, &state);
                for defaults in [false, true] {
                    let projection = if defaults {
                        "key_0, value, modifier, \"default\""
                    } else {
                        "key_0, value"
                    };
                    let points = ids.iter().enumerate().map(|(point, id)| {
                        format!(
                            "SELECT {point} AS point, {projection} FROM entry_at('\"Measure\".\"{name}\"', {AT}, named_struct('key_0', {id}), {defaults})"
                        )
                    }).collect::<Vec<_>>().join(" UNION ALL ");
                    let sql = format!("SELECT * FROM ({points}) AS points ORDER BY point");
                    let expected = expected(name, &ids, &state, defaults);
                    cases.push((
                        name,
                        presence,
                        Arc::clone(&storage),
                        ids.clone(),
                        rows.clone(),
                        defaults,
                        sql,
                        expected,
                    ));
                }
            }
        }
    }
    let run = |place: &str| {
        assert_eq!(store.head(), Some((LAST, head.hash())));
        for (name, presence, storage, ids, rows, defaults, sql, expected) in &cases {
            assert_eq!(verify(&store, &head, name, ids, &state), *rows);
            let native = || direct(&store, &head, storage, pallet, name, ids, *defaults);
            for actual in [answer(sql), native()] {
                assert_eq!(actual.num_rows(), expected.num_rows());
                assert_eq!(actual.columns(), expected.columns());
                assert_eq!(actual.schema().fields().len(), expected.schema().fields().len());
                for (actual, expected) in
                    actual.schema().fields().iter().zip(expected.schema().fields())
                {
                    assert_eq!(actual.name(), expected.name());
                    assert_eq!(actual.data_type(), expected.data_type());
                }
            }
            let count = ids.len();
            let mode = if *defaults { "with" } else { "without" };
            bench(
                &format!("answer {count} {presence} {name} points {mode} defaults {place}"),
                ITERATIONS,
                || answer(sql),
            );
            bench(
                &format!(
                    "read and decode {count} {presence} {name} points {mode} defaults {place}"
                ),
                ITERATIONS,
                native,
            );
        }
    };
    small::places(&store, range, run);
}
