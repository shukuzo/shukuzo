use crate::history::tests;
use crate::history::tests::{code, count};
use crate::session::{Head, Session};
use crate::{block, runtime};
use arrow::array::{
    ArrayRef, AsArray as _, BooleanArray, FixedSizeBinaryArray, FixedSizeBinaryBuilder,
    RecordBatch, StringArray, UInt64Array,
};
use arrow::compute::concat_batches;
use datafusion::catalog::TableProvider;
use datafusion::datasource::MemTable;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::GreedyMemoryPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::physical_plan::streaming::StreamingTableExec;
use datafusion::prelude::SessionContext;
use frame_metadata::v14;
use futures::TryStreamExt as _;
use serde_json::{Value, json};
use shukuzo_core::block::Header;
use shukuzo_core::merkle::StorageBytes;
use shukuzo_test_support::runtime::metadata_code;
use shukuzo_test_support::{history, spec};
use shukuzo_test_utils::directory::Scratch;

use shukuzo_store::chain::Request;
use shukuzo_store::finality::AuthoritySet;
use shukuzo_store::pruning::Pruning;
use shukuzo_store::{Store, Unfinalized};
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::StateVersion;
use sp_storage::well_known_keys::CODE;
use sp_trie::{LayoutV1, TrieConfiguration as _};
use std::collections::BTreeMap;
use std::sync::Arc;

#[tokio::test]
async fn runtime_names_use_native_lookup() {
    let (_directory, store, _, _document) = tests::store(0, None);
    let session = tests::session(&store, 64 << 20).await;
    for sql in [
        "SELECT * FROM LATERAL \"Pallet\".\"view_fn\"(1, 2)",
        "SELECT * FROM range(1, 2) JOIN api.method(1, 2) ON true",
    ] {
        let error = session
            .prepare(sql, datafusion::common::ParamValues::List(Vec::new()), false)
            .await
            .map(|(plan, _)| plan)
            .unwrap_err();
        assert!(
            shukuzo_core::error::report(&error).contains("must use a bare name"),
            "{sql}: {error}"
        );
    }
    let _ = session
        .prepare(
            "SELECT * FROM range(1, 2)",
            datafusion::common::ParamValues::List(Vec::new()),
            false,
        )
        .await
        .map(|(plan, _)| plan)
        .unwrap();
}

pub(crate) async fn collect(context: &SessionContext, sql: &str) -> RecordBatch {
    let frame = context.sql(sql).await.unwrap();
    let schema = Arc::new(frame.schema().as_arrow().clone());
    concat_batches(&schema, &frame.collect().await.unwrap()).unwrap()
}

pub(crate) fn setup(
    states: &[BTreeMap<Vec<u8>, Vec<u8>>],
    substitutes: Value,
    extension: Value,
    first: u32,
) -> (Scratch, Arc<Store>, Vec<Header>, AuthoritySet, Vec<u8>) {
    setup_keeping(states, substitutes, extension, first, Pruning::default())
}

/// Creates the store with the pruning the test declares; a store's pruning is fixed at creation.
pub(crate) fn setup_keeping(
    states: &[BTreeMap<Vec<u8>, Vec<u8>>],
    substitutes: Value,
    extension: Value,
    first: u32,
    pruning: Pruning,
) -> (Scratch, Arc<Store>, Vec<Header>, AuthoritySet, Vec<u8>) {
    setup_keeping_blocks_per_file(states, substitutes, extension, first, pruning, 32)
}

pub(crate) fn setup_with_blocks_per_file(
    states: &[BTreeMap<Vec<u8>, Vec<u8>>],
    substitutes: Value,
    extension: Value,
    first: u32,
    blocks_per_file: u32,
) -> (Scratch, Arc<Store>, Vec<Header>, AuthoritySet, Vec<u8>) {
    setup_keeping_blocks_per_file(
        states,
        substitutes,
        extension,
        first,
        Pruning::default(),
        blocks_per_file,
    )
}

fn setup_keeping_blocks_per_file(
    states: &[BTreeMap<Vec<u8>, Vec<u8>>],
    substitutes: Value,
    extension: Value,
    first: u32,
    pruning: Pruning,
    blocks_per_file: u32,
) -> (Scratch, Arc<Store>, Vec<Header>, AuthoritySet, Vec<u8>) {
    // reason: above genesis history begins after the bootstrap block, so the block before
    // `first` bootstraps the state `first` keeps, and `first` is committed unclosed.
    let bootstrap = u32::from(first > 0);
    let states: Vec<_> =
        core::iter::repeat_n(&states[0], bootstrap as usize).chain(states).cloned().collect();
    let mut headers = history::chain(
        first - bootstrap,
        H256::zero(),
        states.iter().map(LayoutV1::<BlakeTwo256>::trie_root),
    );
    let forks: Vec<_> = headers
        .iter()
        .map(|header| spec::fork(u64::from(header.number), (header.hash(), header.number)))
        .collect();
    let mut document = spec::document("generated", states[0].clone(), &forks);
    document["codeSubstitutes"] = substitutes;
    document["shukuzo"].as_object_mut().unwrap().extend(extension.as_object().unwrap().clone());
    let document = serde_json::to_vec(&document).unwrap();
    let chain = Request::new(
        &document,
        &tests::executor(),
        Some(core::num::NonZeroU32::new(blocks_per_file).unwrap()),
    )
    .unwrap()
    .0;
    if first == 0 {
        assert_eq!(chain.genesis(), &headers[0]);
    }
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        directory.path(),
        chain,
        Vec::new(),
        Some(pruning),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: tests::pools(),
            budgets: shukuzo_store::Budgets {
                cache_bytes: 64 << 20,
                open_files: tests::OPEN_FILES,
            },
        },
        None,
        &tests::RANDOMNESS,
    )
    .unwrap();
    let mut authority = store.authority_set();
    let finalized = authority.advance(&headers[..1], None).unwrap().unwrap();
    let _ = {
        let _import = store.import_lock().write();
        store.bootstrap(
            states[0].iter().map(|(key, bytes)| {
                Ok(shukuzo_store::Row {
                    child: None,
                    key: key.clone(),
                    value: StorageBytes { hashed: bytes.len() >= 33, bytes: bytes.clone() },
                })
            }),
            &finalized,
            None,
        )
    }
    .unwrap();
    if bootstrap == 1 {
        assert_eq!(tests::close(&store), Some(first - 1..=first - 1));
        let finalized = authority.advance(&headers[1..2], None).unwrap().unwrap();
        let version = store.chain().code().version();
        let _import = store.import_lock().write();
        let _ = store
            .commit(
                shukuzo_store::Candidate {
                    changes: Unfinalized::new(
                        headers[1].clone(),
                        Vec::new(),
                        Vec::new(),
                        StateVersion::V1,
                        shukuzo_store::Parents::seeded(shukuzo_store::SeedableRandomState::fixed()),
                    ),
                    body: history::empty_body(),
                    version: version.extrinsics_root_state_version(),
                },
                &finalized,
            )
            .unwrap();
    }
    let _ = headers.drain(..bootstrap as usize);
    (directory, store, headers, authority, document)
}

/// Code whose embedded version prepares it at commit and whose every runtime call fails.
pub(crate) fn failing() -> Vec<u8> {
    use shukuzo_test_support::runtime::{embedded, trapping, version};
    embedded(trapping(), &version("failing", 2, 1, &[("Core", 4), ("Metadata", 1)]))
}

pub(crate) fn append(
    store: &Store,
    authority: &mut AuthoritySet,
    header: &Header,
    before: &BTreeMap<Vec<u8>, Vec<u8>>,
    after: &BTreeMap<Vec<u8>, Vec<u8>>,
) {
    let writes = history::changes(before, after);
    let finalized = authority.advance(core::slice::from_ref(header), None).unwrap().unwrap();
    let _ = tests::close(store);
    let _ = {
        let _import = store.import_lock().write();
        store.commit(
            shukuzo_store::Candidate {
                changes: Unfinalized::new(
                    header.clone(),
                    writes,
                    Vec::new(),
                    StateVersion::V1,
                    shukuzo_store::Parents::seeded(shukuzo_store::SeedableRandomState::fixed()),
                ),
                body: history::empty_body(),
                version: StateVersion::V1,
            },
            &finalized,
        )
    }
    .unwrap();
}

pub(crate) fn append_remaining(
    store: &Store,
    authority: &mut AuthoritySet,
    headers: &[Header],
    states: &[BTreeMap<Vec<u8>, Vec<u8>>],
) {
    for index in 1..states.len() {
        append(store, authority, &headers[index], &states[index - 1], &states[index]);
    }
}

/// The runtime inventory from the same captured code history a statement gives its providers.
fn inventory(
    tables: &crate::tables::Tables,
) -> datafusion::common::Result<datafusion::catalog::view::ViewTable> {
    runtime::table(&tables.store, tests::prepared(&tables.store, &tables.head).source())
}

#[tokio::test]
async fn runtime_columns_are_lazy_and_captured() {
    let old = code(Vec::new());
    let invalid = failing();
    let states = [
        BTreeMap::from([(CODE.to_vec(), old.clone())]),
        BTreeMap::from([(CODE.to_vec(), invalid.clone())]),
        BTreeMap::from([(CODE.to_vec(), old.clone())]),
        BTreeMap::from([(CODE.to_vec(), old.clone())]),
    ];
    let (_directory, store, headers, mut authority, _document) =
        setup(&states, json!({}), json!({}), 0);
    let earlier = tests::session(&store, 64 << 20).await;
    let captured = inventory(earlier.tables()).unwrap();
    let history =
        runtime::history(&tests::prepared(&store, &earlier.tables().head), 0..=0).unwrap();
    append(&store, &mut authority, &headers[1], &states[0], &states[1]);
    // reason: block 2 is the first executed by the invalid code written at block 1.
    append(&store, &mut authority, &headers[2], &states[1], &states[2]);
    let newest = tests::session(&store, 64 << 20).await;
    let error = newest.tables().code().err().unwrap();
    assert!(shukuzo_core::error::report(&error).contains("runtime call failed"), "{error}");
    assert!(shukuzo_core::error::report(&error).contains("block 2"), "{error}");
    let control = tests::session(&store, 64 << 20).await;
    let typed_error = control
        .stream(
            "SELECT value FROM Unknown.Entry",
            datafusion::common::ParamValues::List(Vec::new()),
        )
        .await
        .err()
        .unwrap();
    assert!(
        shukuzo_core::error::report(&typed_error).contains("runtime call failed"),
        "{typed_error}"
    );
    for statement in [
        "SELECT number FROM blocks",
        "SELECT count(*) FROM state",
        "SELECT count(*) FROM chains",
        "SELECT count(*) FROM runtime_history",
    ] {
        let session = tests::session(&store, 64 << 20).await;
        let stream = session
            .stream(statement, datafusion::common::ParamValues::List(Vec::new()))
            .await
            .unwrap();
        let batches = stream.try_collect::<Vec<_>>().await.unwrap();
        assert!(!batches.is_empty(), "{statement}");
    }
    append(&store, &mut authority, &headers[3], &states[2], &states[3]);
    let session = tests::session(&store, 64 << 20).await;
    let table = inventory(session.tables()).unwrap();
    let context = tests::context(&session);
    let _ = context.register_table("runtimes", Arc::new(table)).unwrap();
    let _ = context.register_table("captured", Arc::new(captured)).unwrap();
    let _ = context.register_table("history", Arc::new(history)).unwrap();
    assert_eq!(count(&context, "SELECT count(*) FROM captured WHERE spec_version=1").await, 1);
    assert_eq!(count(&context, "SELECT count(*) FROM history").await, 1);
    assert_eq!(count(&context, "SELECT count(*) FROM history WHERE context='state' AND new_runtime=true AND from_block=0 AND to_block=1").await, 1);
    for sql in [
        "SELECT code_hash FROM runtimes",
        "SELECT code_hash AS a, code_hash AS b FROM runtimes",
        "SELECT code, code_hash FROM runtimes",
        "SELECT a.code_hash FROM runtimes a JOIN runtimes b ON a.code_hash=b.code_hash",
    ] {
        assert_eq!(collect(&context, sql).await.num_rows(), 2, "{sql}");
    }
    let rows = collect(&context, "SELECT code_hash, code FROM runtimes ORDER BY code_hash").await;
    let blobs = rows.column(1).as_binary::<i32>();
    let hashes = rows.column(0).as_fixed_size_binary();
    let expected = BTreeMap::from([
        (BlakeTwo256::hash(&old), old.clone()),
        (BlakeTwo256::hash(&invalid), invalid),
    ]);
    for row in 0..2 {
        assert_eq!(blobs.value(row), expected[&H256::from_slice(hashes.value(row))]);
    }
    assert_eq!(count(&context, "SELECT count(*) FROM runtimes").await, 2);
    let rows = collect(
        &context,
        &format!(
            "SELECT metadata_identity FROM runtimes WHERE code_hash = X'{}'",
            hex::encode(BlakeTwo256::hash(&old))
        ),
    )
    .await;
    assert_eq!(
        rows.column(0).as_fixed_size_binary().value(0),
        store.runtime(&old).unwrap().metadata().unwrap().identity()
    );
    // reason: each version comes from its code's embedded section, so only the metadata call
    // reaches the failing code.
    let rows = collect(&context, "SELECT spec_version FROM runtimes ORDER BY spec_version").await;
    assert_eq!(rows.column(0).as_primitive::<arrow::datatypes::UInt32Type>().values(), &[1, 2]);
    let rows = collect(&context, "SELECT code_hash FROM runtimes WHERE spec_version=1").await;
    assert_eq!(rows.num_rows(), 1);
    assert_eq!(rows.column(0).as_fixed_size_binary().value(0), BlakeTwo256::hash(&old).as_bytes());
    for sql in [
        "SELECT metadata_identity FROM runtimes",
        "SELECT code_hash FROM runtimes WHERE metadata_identity IS NULL",
    ] {
        let error = context.sql(sql).await.unwrap().collect().await.unwrap_err();
        assert!(error.to_string().contains("runtime call failed"), "{sql}: {error}");
    }
    for sql in [
        "SELECT * FROM runtimes LIMIT 0",
        "SELECT * FROM runtimes WHERE false",
        "EXPLAIN SELECT * FROM runtimes",
    ] {
        let _ = collect(&context, sql).await;
    }
}

#[tokio::test]
async fn runtime_history_preserves_sources_and_intervals() {
    let old = code(Vec::new());
    let new = code(vec![v14::PalletMetadata {
        name: "Next",
        storage: None,
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index: 1,
    }]);
    let old_hash = BlakeTwo256::hash(&old);
    let new_hash = BlakeTwo256::hash(&new);
    let states = [
        BTreeMap::from([(Vec::from(CODE), old.clone())]),
        BTreeMap::from([(Vec::from(CODE), old.clone())]),
        BTreeMap::from([(Vec::from(CODE), new.clone())]),
        BTreeMap::from([(Vec::from(CODE), new.clone())]),
    ];
    let (_directory, store, headers, mut authority, _) =
        setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    append_remaining(&store, &mut authority, &headers, &states);
    let session = tests::session(&store, 64 << 20).await;
    let table = runtime::history(&tests::prepared(&store, &session.tables().head), 0..=3).unwrap();
    let mut hashes = FixedSizeBinaryBuilder::new(32);
    for hash in [old_hash, new_hash, old_hash, old_hash, new_hash] {
        hashes.append_value(hash.as_bytes()).unwrap();
    }
    let expected = RecordBatch::try_new(
        table.schema(),
        vec![
            Arc::new(StringArray::from(vec!["execution", "execution", "state", "state", "state"])),
            Arc::new(UInt64Array::from(vec![1, 3, 0, 1, 2])),
            Arc::new(UInt64Array::from(vec![3, 4, 1, 2, 4])),
            Arc::new(hashes.finish()),
            Arc::new(StringArray::from(vec!["stored", "stored", "genesis", "stored", "stored"])),
            Arc::new(BooleanArray::from(vec![true, true, true, false, true])),
            Arc::new(FixedSizeBinaryArray::new_null(32, 5)),
            Arc::new(UInt64Array::from(vec![None; 5])),
        ],
    )
    .unwrap();
    let context = tests::context(&session);
    let _ = context.register_table("runs", Arc::new(table)).unwrap();
    let _ = context
        .register_table(
            "expected",
            Arc::new(MemTable::try_new(expected.schema(), vec![vec![expected.clone()]]).unwrap()),
        )
        .unwrap();
    assert_eq!(
        collect(&context, "SELECT * FROM runs ORDER BY context, from_block").await,
        expected
    );
    let clipped =
        runtime::history(&tests::prepared(&store, &session.tables().head), 2..=3).unwrap();
    let _ = context.register_table("clipped", Arc::new(clipped)).unwrap();
    assert_eq!(
        collect(&context, "SELECT * FROM clipped WHERE context='execution' ORDER BY from_block").await,
        collect(&context, "SELECT context, CASE WHEN from_block < 2 THEN 2::BIGINT UNSIGNED ELSE from_block END AS from_block, to_block, code_hash, source, CASE WHEN from_block < 2 THEN false ELSE new_runtime END AS new_runtime, substitute_specification, substitute_from_block FROM expected WHERE context='execution' ORDER BY from_block").await
    );
    let table = inventory(session.tables()).unwrap();
    let _ = context.register_table("runtimes", Arc::new(table)).unwrap();
    let output = collect(&context, "SELECT * FROM runtimes ORDER BY code_hash").await;
    assert_eq!(output.num_rows(), 2);
    let names: ArrayRef = Arc::new(StringArray::from(vec!["generated", "generated"]));
    assert_eq!(output.column_by_name("spec_name").unwrap(), &names);
    let hashes = output.column_by_name("code_hash").unwrap().as_fixed_size_binary();
    let blobs = output.column_by_name("code").unwrap().as_binary::<i32>();
    let expected_blobs = BTreeMap::from([(old_hash, old), (new_hash, new)]);
    for row in 0..2 {
        assert_eq!(blobs.value(row), expected_blobs[&H256::from_slice(hashes.value(row))]);
    }
    assert_eq!(count(&context, "SELECT count(*) FROM runtimes a JOIN runtimes b ON a.code_hash=b.code_hash WHERE a.spec_version=1").await, 2);
}

#[tokio::test]
async fn runtime_history_preserves_substitutes() {
    for distinct in [false, true] {
        let old = code(Vec::new());
        let mut substitute = old.clone();
        if distinct {
            substitute.extend([0, 2, 1, b'x']);
        }
        let old_hash = BlakeTwo256::hash(&old);
        let substitute_hash = BlakeTwo256::hash(&substitute);
        assert_eq!(old_hash != substitute_hash, distinct);
        let future =
            metadata_code(2, 1, shukuzo_test_support::runtime::pallets_metadata(Vec::new()));
        let states = [
            BTreeMap::from([(CODE.to_vec(), old.clone())]),
            BTreeMap::from([(CODE.to_vec(), old.clone())]),
            BTreeMap::from([(CODE.to_vec(), old.clone())]),
            BTreeMap::from([(CODE.to_vec(), old.clone())]),
            BTreeMap::from([(CODE.to_vec(), old.clone())]),
        ];
        let (_directory, store, headers, mut authority, _document) = setup(
            &states,
            json!({
                "2": format!("0x{}", hex::encode(&substitute)),
                "10": format!("0x{}", hex::encode(&future)),
            }),
            json!({}),
            0,
        );
        let head = authority.head().unwrap().clone();
        let initial = Session::new(&Head::new(Arc::clone(&store)), head, 64 << 20).await.unwrap();
        let initial = inventory(initial.tables()).unwrap();
        append_remaining(&store, &mut authority, &headers, &states);
        let session = tests::session(&store, 64 << 20).await;
        let history =
            runtime::history(&tests::prepared(&store, &session.tables().head), 0..=4).unwrap();
        let context = tests::context(&session);
        let _ = context.register_table("runs", Arc::new(history)).unwrap();
        let _ = context.register_table("initial", Arc::new(initial)).unwrap();
        let rows = collect(&context, "SELECT context, from_block, to_block, code_hash, source, new_runtime FROM runs ORDER BY context, from_block").await;
        let mut hashes = FixedSizeBinaryBuilder::new(32);
        for hash in [old_hash, substitute_hash, old_hash, old_hash, substitute_hash] {
            hashes.append_value(hash.as_bytes()).unwrap();
        }
        let expected = RecordBatch::try_new(
            rows.schema(),
            vec![
                Arc::new(StringArray::from(vec![
                    "execution",
                    "execution",
                    "state",
                    "state",
                    "state",
                ])),
                Arc::new(UInt64Array::from(vec![1, 3, 0, 1, 2])),
                Arc::new(UInt64Array::from(vec![3, 5, 1, 2, 5])),
                Arc::new(hashes.finish()),
                Arc::new(StringArray::from(vec![
                    "stored",
                    "substitute",
                    "genesis",
                    "stored",
                    "substitute",
                ])),
                Arc::new(BooleanArray::from(vec![true, distinct, true, false, distinct])),
            ],
        )
        .unwrap();
        assert_eq!(rows, expected);
        assert_eq!(count(&context, &format!("SELECT count(*) FROM runs WHERE source='substitute' AND substitute_from_block=2 AND new_runtime={distinct}")).await, 2);
        assert_eq!(count(&context, "SELECT count(*) FROM runs WHERE (source IS DISTINCT FROM 'substitute') AND substitute_specification IS NULL AND substitute_from_block IS NULL").await, 3);
        let row = collect(
            &context,
            "SELECT DISTINCT code_hash, substitute_specification FROM runs WHERE source='substitute'",
        )
        .await;
        assert_eq!(row.num_rows(), 1);
        for (column, expected) in
            [(0, substitute_hash), (1, store.chain().identity(store.head().unwrap().0).1)]
        {
            assert_eq!(row.column(column).as_fixed_size_binary().value(0), expected.as_bytes());
        }
        assert_eq!(count(&context, "SELECT count(*) FROM initial WHERE spec_version=2").await, 1);
        assert_eq!(count(&context, "SELECT count(*) FROM initial").await, 2 + i64::from(distinct));
        let expected = collect(&context, "SELECT * FROM runs ORDER BY context, from_block").await;
        let expected_blobs = collect(&context, "SELECT * FROM initial ORDER BY code_hash").await;
        let known = BTreeMap::from([
            (old_hash, old.clone()),
            (substitute_hash, substitute.clone()),
            (BlakeTwo256::hash(&future), future.clone()),
        ]);
        assert_eq!(expected_blobs.num_rows(), known.len());
        let hashes = expected_blobs.column_by_name("code_hash").unwrap().as_fixed_size_binary();
        let blobs = expected_blobs.column_by_name("code").unwrap().as_binary::<i32>();
        for row in 0..expected_blobs.num_rows() {
            assert_eq!(blobs.value(row), known[&H256::from_slice(hashes.value(row))]);
        }
        let table = inventory(session.tables()).unwrap();
        let _ = context.register_table("runtimes", Arc::new(table)).unwrap();
        drop(store);
        drop(session);
        assert_eq!(
            collect(&context, "SELECT * FROM runs ORDER BY context, from_block").await,
            expected
        );
        assert_eq!(
            collect(&context, "SELECT * FROM runtimes ORDER BY code_hash").await,
            expected_blobs
        );
    }
}

#[tokio::test]
async fn runtime_code_inventory_streams_more_wasm_than_the_query_can_hold() {
    const PAYLOAD: usize = 128 << 10;
    const MAX_QUERY_BYTES: usize = 1 << 20;
    let mut padded = code(Vec::new());
    // A Wasm custom section named p holds 128 KiB. The encoded section length includes its name.
    padded.extend([0, 0x82, 0x80, 8, 1, b'p']);
    padded.resize(padded.len() + PAYLOAD, 0);
    // More versions than the store caches, so the query also streams cold bytes.
    let states: Vec<_> = (0..24_u8)
        .map(|version| {
            let mut wasm = padded.clone();
            wasm.extend([0, 2, 1, b'a' + version]);
            BTreeMap::from([(CODE.to_vec(), wasm)])
        })
        .collect();
    let (_directory, store, headers, mut authority, _document) =
        setup(&states, json!({}), json!({}), 0);
    append_remaining(&store, &mut authority, &headers, &states);
    let head = authority.head().unwrap().clone();
    let budget = Arc::new(shukuzo_core::memory::Budget::new(MAX_QUERY_BYTES).unwrap());
    for pass in 0..2 {
        let before = shukuzo_test_utils::allocations::thread().unwrap();
        let captured = Arc::new(
            store
                .code_history(
                    &head,
                    0..=head.header().number,
                    sp_core::traits::CallContext::Offchain,
                    Some(&budget),
                )
                .unwrap(),
        );
        let reader = captured.blobs(&budget).unwrap();
        let calls = shukuzo_test_utils::allocations::thread().unwrap().since(before);
        let allocated = calls.bytes;
        assert!(allocated < PAYLOAD as u64, "pass {pass} opening allocated {allocated} bytes");
        if pass == 1 {
            assert_eq!(calls.allocations, 102, "capture and iterator pass {pass}");
        }
        drop(reader);
        drop(captured);
        assert_eq!(budget.remaining_shared(), MAX_QUERY_BYTES, "capture and iterator pass {pass}");
    }
    let mut session = tests::session(&store, MAX_QUERY_BYTES).await;
    let config = session.state().config().clone().with_batch_size(1);
    *session.state_mut().config_mut() = config;
    let pool = Arc::clone(&session.state().runtime_env().memory_pool);
    let mut stream = session
        .stream(
            "SELECT code_hash, code FROM runtimes",
            datafusion::common::ParamValues::List(Vec::new()),
        )
        .await
        .unwrap();
    let mut hashes = Vec::new();
    let mut total = 0;
    while let Some(batch) = stream.try_next().await.unwrap() {
        let row = hashes.len();
        assert_eq!(batch.num_rows(), 1, "row {row}");
        let bytes = batch.column(1).as_binary::<i32>().value(0);
        assert!(bytes.len() >= PAYLOAD, "row {row}");
        let hash = BlakeTwo256::hash(bytes);
        assert_eq!(batch.column(0).as_fixed_size_binary().value(0), hash.as_bytes(), "row {row}");
        assert!(pool.reserved() >= bytes.len(), "row {row}");
        hashes.push(hash);
        total += bytes.len();
    }
    let mut expected: Vec<_> = states.iter().map(|state| BlakeTwo256::hash(&state[CODE])).collect();
    expected.sort_unstable();
    assert_eq!(hashes, expected);
    assert!(total > MAX_QUERY_BYTES);
    drop(stream);
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn sql_relations_use_configured_batch_size() {
    let original = code(Vec::new());
    let states: Vec<_> = (0..8_u8)
        .map(|version| {
            let mut code = original.clone();
            code.extend([0, 2, 1, b'a' + version]);
            BTreeMap::from([(CODE.to_vec(), code)])
        })
        .collect();
    let (_directory, store, headers, mut authority, _document) =
        setup(&states, json!({}), json!({}), 0);
    append_remaining(&store, &mut authority, &headers, &states);
    let mut previous = Vec::new();
    let mut bounded = std::collections::BTreeSet::new();
    for batch_size in [1, 2] {
        let mut session = tests::session(&store, 64 << 20).await;
        let config = session.state().config().clone().with_batch_size(batch_size);
        *session.state_mut().config_mut() = config;
        let tables: Vec<(Arc<dyn TableProvider>, usize)> = vec![
            (
                Arc::new(
                    block::table(&tests::prepared(&store, &session.tables().head), 0..=7).unwrap(),
                ),
                1,
            ),
            (
                Arc::new(
                    runtime::history(&tests::prepared(&store, &session.tables().head), 0..=7)
                        .unwrap(),
                ),
                2,
            ),
            (Arc::new(inventory(session.tables()).unwrap()), 1),
        ];
        let mut actual = Vec::new();
        for (table_index, (table, expected)) in tables.into_iter().enumerate() {
            let plan = table.scan(session.state(), None, &[], None).await.unwrap();
            let mut pending = vec![plan];
            let mut sources = 0;
            while let Some(plan) = pending.pop() {
                pending.extend(plan.children().into_iter().map(Arc::clone));
                let streams = plan.downcast_ref::<StreamingTableExec>();
                let partitions = match streams {
                    Some(streams) => streams.partitions().len(),
                    None if plan.name() == "Blocks" => 1,
                    None => continue,
                };
                for partition in 0..partitions {
                    let execute = |context| match streams {
                        Some(streams) => streams.partitions()[partition].execute(context),
                        None => plan.execute(partition, context).unwrap(),
                    };
                    let schema = match streams {
                        Some(streams) => Arc::clone(streams.partitions()[partition].schema()),
                        None => plan.schema(),
                    };
                    let batches: Vec<RecordBatch> =
                        execute(session.state().task_ctx()).try_collect().await.unwrap();
                    assert!(
                        batches.iter().all(|batch| (1..=batch_size).contains(&batch.num_rows()))
                    );
                    let batch = concat_batches(&schema, &batches).unwrap();
                    assert!(batch.num_rows() > 1);
                    // Body availability can end a blocks batch before the row target.
                    if streams.is_some() {
                        assert_eq!(batches[0].num_rows(), batch_size);
                    }
                    if batch_size == 1 && table_index != 0 && batches.len() >= 3 {
                        let sizes = batches.iter().map(RecordBatch::get_array_memory_size);
                        let allowance = 3 * sizes.clone().max().unwrap();
                        assert!(sizes.sum::<usize>() > allowance);
                        let runtime = RuntimeEnvBuilder::new()
                            .with_memory_pool(Arc::new(GreedyMemoryPool::new(allowance)))
                            .build_arc()
                            .unwrap();
                        let context = Arc::new(
                            TaskContext::default()
                                .with_session_config(session.state().config().clone())
                                .with_runtime(runtime),
                        );
                        let refusal = execute(Arc::clone(&context))
                            .try_collect::<Vec<_>>()
                            .await
                            .unwrap_err();
                        assert!(matches!(
                            refusal.find_root(),
                            datafusion::common::DataFusionError::ResourcesExhausted(_)
                        ));
                        let mut stream = execute(Arc::clone(&context));
                        for expected in &batches {
                            let batch = stream.try_next().await.unwrap().unwrap();
                            assert_eq!(&batch, expected);
                        }
                        assert!(stream.try_next().await.unwrap().is_none());
                        drop(stream);
                        assert_eq!(context.memory_pool().reserved(), 0);
                        let _ = bounded.insert((table_index, partition));
                    }
                    actual.push(batch);
                    sources += 1;
                }
            }
            assert_eq!(sources, expected);
        }
        if batch_size == 1 {
            previous = actual;
        } else {
            assert_eq!(actual, previous);
        }
    }
    assert_eq!(bounded, std::collections::BTreeSet::from([(1, 0), (1, 1), (2, 0)]));
}

/// The `runtimes` functions name prepared code by its row's hash: the version and metadata
/// identity `runtimes/2` keeps for it are read without reading, hashing or deriving its bytes.
#[tokio::test]
async fn functions_read_prepared_code_by_hash() {
    let original = code(Vec::new());
    let states = [BTreeMap::from([(CODE.to_vec(), original.clone())])];
    let (_directory, store, _headers, _authority, _document) =
        setup(&states, json!({}), json!({}), 0);
    let prepared = store.runtime(&original).unwrap();
    let identity = prepared.metadata().unwrap().identity();
    let session = tests::session(&store, 64 << 20).await;
    let schema = Arc::new(runtime::fields().project(&[0, 1]).unwrap());
    let rows = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(
                FixedSizeBinaryArray::try_from_iter(core::iter::once(prepared.hash())).unwrap(),
            ),
            Arc::new(arrow::array::BinaryArray::from_vec(vec![b"no runtime"])),
        ],
    )
    .unwrap();
    let source = MemTable::try_new(schema, vec![vec![rows]]).unwrap();
    let plan = datafusion::logical_expr::LogicalPlanBuilder::scan(
        "runtimes",
        datafusion::datasource::provider_as_source(Arc::new(source)),
        None,
    )
    .unwrap()
    .build()
    .unwrap();
    let context = tests::context(&session);
    let _ = context
        .register_table("runtimes", Arc::new(runtime::columns(&store, plan).unwrap()))
        .unwrap();
    let rows =
        collect(&context, "SELECT spec_version, spec_name, metadata_identity FROM runtimes").await;
    let version = prepared.version();
    assert_eq!(
        rows.column(0).as_primitive::<arrow::datatypes::UInt32Type>().value(0),
        version.spec_version
    );
    assert_eq!(rows.column(1).as_string::<i32>().value(0), &*version.spec_name);
    assert_eq!(rows.column(2).as_fixed_size_binary().value(0), identity);
}

/// The `runtimes` functions take a row's version and its metadata identity from one store call:
/// one lookup of `runtimes/2`, for code it holds and for code derived from the row's bytes.
#[tokio::test]
async fn take_one_store_call() {
    let prepared = code(Vec::new());
    let derived = metadata_code(2, 1, shukuzo_test_support::runtime::pallets_metadata(Vec::new()));
    let states = [
        BTreeMap::from([(CODE.to_vec(), prepared.clone())]),
        BTreeMap::from([(CODE.to_vec(), derived.clone())]),
    ];
    let (_directory, store, headers, mut authority, _document) =
        setup(&states, json!({}), json!({}), 0);
    let _ = store.runtime(&prepared).unwrap().metadata().unwrap();
    let session = tests::session(&store, 64 << 20).await;
    append(&store, &mut authority, &headers[1], &states[0], &states[1]);
    for (blob, kept) in [(&prepared, true), (&derived, false)] {
        let hash: [u8; 32] = BlakeTwo256::hash(blob).0;
        for column in ["spec_version", "metadata_identity"] {
            let schema = Arc::new(runtime::fields().project(&[0, 1]).unwrap());
            let rows = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(FixedSizeBinaryArray::try_from_iter(core::iter::once(hash)).unwrap()),
                    Arc::new(arrow::array::BinaryArray::from_vec(vec![blob.as_slice()])),
                ],
            )
            .unwrap();
            let source = MemTable::try_new(schema, vec![vec![rows]]).unwrap();
            let plan = datafusion::logical_expr::LogicalPlanBuilder::scan(
                "runtimes",
                datafusion::datasource::provider_as_source(Arc::new(source)),
                None,
            )
            .unwrap()
            .build()
            .unwrap();
            let context = tests::context(&session);
            let _ = context
                .register_table("runtimes", Arc::new(runtime::columns(&store, plan).unwrap()))
                .unwrap();
            let before = store.runtime_lookups();
            let _ = collect(&context, &format!("SELECT {column} FROM runtimes")).await;
            assert_eq!(
                store.runtime_lookups() - before,
                1,
                "{column} of {} code",
                if kept { "prepared" } else { "unprepared" }
            );
        }
    }
}
