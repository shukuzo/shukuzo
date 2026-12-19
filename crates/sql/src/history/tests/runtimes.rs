use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray as _, RecordBatch, StringArray};
use datafusion::catalog::TableProvider;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::GreedyMemoryPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::physical_plan::ExecutionPlanProperties as _;
use datafusion::prelude::SessionContext;
use frame_metadata::v14;
use futures::TryStreamExt as _;
use parity_scale_codec::Encode as _;
use serde_json::{Value, json};
use shukuzo_core::block::Header;
use shukuzo_core::merkle::StorageBytes;
use shukuzo_store::Store;
use shukuzo_store::chain::Request;
use shukuzo_store::finality::AuthoritySet;
use shukuzo_store::pruning::Pruning;
use shukuzo_test_support::{history, spec};
use shukuzo_test_utils::directory::Scratch;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::well_known_keys;
use sp_trie::{LayoutV1, TrieConfiguration as _};

use crate::history::tests;
use crate::session::{Head, Session};
use crate::{block, runtime};

const PAYLOAD: usize = 128 << 10;
const MAX_QUERY_BYTES: usize = 1 << 20;

pub(crate) async fn collect(context: &SessionContext, sql: &str) -> RecordBatch {
    let frame = context.sql(sql).await.unwrap();
    let schema = Arc::new(frame.schema().as_arrow().clone());
    arrow::compute::concat_batches(&schema, &frame.collect().await.unwrap()).unwrap()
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
        sp_core::H256::zero(),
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
    let chain = Request::try_new(
        &document,
        &shukuzo_test_support::runtime::executor(),
        Some(core::num::NonZeroU32::new(blocks_per_file).unwrap()),
        None,
    )
    .unwrap()
    .0;
    if first == 0 {
        assert_eq!(chain.genesis(), &headers[0]);
    }
    let directory = shukuzo_test_utils::directory::scratch();
    let store = shukuzo_store::testing::open(
        directory.path(),
        chain,
        Some(pruning),
        shukuzo_store::sync::testing::observed,
    );
    let mut authority = store.authority_set();
    let finalized = authority.advance(&headers[..1], None).unwrap().unwrap();
    shukuzo_store::testing::bootstrap(
        &store,
        states[0].iter().map(|(key, bytes)| shukuzo_store::Row {
            child: None,
            key: key.clone(),
            value: StorageBytes { hashed: bytes.len() >= 33, bytes: bytes.clone() },
        }),
        &finalized,
    );
    if bootstrap == 1 {
        assert_eq!(tests::close(&store), Some(first - 1..=first - 1));
        let finalized = authority.advance(&headers[1..2], None).unwrap().unwrap();
        let _import = store.import_lock().write();
        store
            .commit(
                shukuzo_store::Materialized::received(
                    &store.state().unwrap(),
                    headers[1].clone(),
                    Vec::new(),
                    Vec::new(),
                )
                .unwrap(),
                history::empty_body(),
                finalized.justification(),
            )
            .unwrap();
    }
    let _ = headers.drain(..bootstrap as usize);
    (directory, store, headers, authority, document)
}

/// Code whose embedded version prepares it at commit and whose every runtime call fails.
pub(crate) fn failing() -> Vec<u8> {
    shukuzo_test_support::runtime::embedded(
        shukuzo_test_support::runtime::trapping(),
        &shukuzo_test_support::runtime::version("failing", 2, 1, &[("Core", 4), ("Metadata", 1)]),
    )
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
    let body = history::empty_body();
    shukuzo_store::testing::commit(store, header.clone(), writes, Vec::new(), body, &finalized)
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

/// The runtime inventory at the session head.
fn inventory(tables: &crate::tables::Tables) -> datafusion::common::Result<runtime::Runtimes> {
    runtime::table(crate::boundary::tests::connect(tables.store.read_view(), &tables.head)?)
}

#[tokio::test]
async fn runtime_columns_are_lazy_and_captured() {
    let old = tests::code(Vec::new());
    let invalid = failing();
    let states = [
        BTreeMap::from([(well_known_keys::CODE.to_vec(), old.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), invalid.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), old.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), old.clone())]),
    ];
    let (_directory, store, headers, mut authority, _document) =
        setup(&states, json!({}), json!({}), 0);
    let earlier = tests::session(&store, 64 << 20).await;
    let captured = inventory(earlier.tables()).unwrap();
    append(&store, &mut authority, &headers[1], &states[0], &states[1]);
    // reason: block 2 is the first executed by the invalid code written at block 1.
    append(&store, &mut authority, &headers[2], &states[1], &states[2]);
    let newest = tests::session(&store, 64 << 20).await;
    let error = newest.tables().code_error.as_deref().unwrap();
    assert!(shukuzo_core::error::report(error).contains("runtime call failed"), "{error}");
    assert!(shukuzo_core::error::report(error).contains("block 2"), "{error}");
    let control = tests::session(&store, 64 << 20).await;
    let typed_error =
        control.stream("SELECT value FROM Unknown.Entry", Vec::new()).await.err().unwrap();
    assert!(
        shukuzo_core::error::report(&typed_error).contains("runtime call failed"),
        "{typed_error}"
    );
    for statement in
        ["SELECT block FROM blocks", "SELECT count(*) FROM chains", "SELECT count(*) FROM runtimes"]
    {
        let session = tests::session(&store, 64 << 20).await;
        let stream = session.stream(statement, Vec::new()).await.unwrap();
        let batches = stream.try_collect::<Vec<_>>().await.unwrap();
        assert!(!batches.is_empty(), "{statement}");
    }
    append(&store, &mut authority, &headers[3], &states[2], &states[3]);
    let session = tests::session(&store, 64 << 20).await;
    let table = inventory(session.tables()).unwrap();
    let context = tests::context(&session);
    let _ = context.register_table("runtimes", Arc::new(table)).unwrap();
    let _ = context.register_table("captured", Arc::new(captured)).unwrap();
    assert_eq!(
        tests::count(
            &context,
            "SELECT count(*) FROM captured WHERE first_block=0 AND last_block=0 AND spec_version=1"
        )
        .await,
        1
    );
    for (sql, count) in [
        ("SELECT code_hash FROM runtimes", 3),
        ("SELECT code_hash AS a, code_hash AS b FROM runtimes", 3),
        ("SELECT a.code_hash FROM runtimes a JOIN runtimes b ON a.code_hash=b.code_hash", 5),
    ] {
        assert_eq!(collect(&context, sql).await.num_rows(), count, "{sql}");
    }
    let rows = collect(
        &context,
        "SELECT first_block, last_block, code_hash FROM runtimes ORDER BY first_block",
    )
    .await;
    assert_eq!(rows.column(0).as_primitive::<arrow::datatypes::UInt32Type>().values(), &[0, 2, 3]);
    assert_eq!(rows.column(1).as_primitive::<arrow::datatypes::UInt32Type>().values(), &[1, 2, 3]);
    let old_hash = BlakeTwo256::hash(&old);
    assert_eq!(
        rows.column(2)
            .as_fixed_size_binary()
            .iter()
            .map(|hash| sp_core::H256::from_slice(hash.unwrap()))
            .collect::<Vec<_>>(),
        [old_hash, BlakeTwo256::hash(&invalid), old_hash],
    );
    assert_eq!(tests::count(&context, "SELECT count(*) FROM runtimes").await, 3);
    // reason: each version comes from its code's embedded section, without invoking the runtime.
    let rows = collect(&context, "SELECT spec_version FROM runtimes ORDER BY first_block").await;
    assert_eq!(rows.column(0).as_primitive::<arrow::datatypes::UInt32Type>().values(), &[1, 2, 1]);
    let rows = collect(&context, "SELECT code_hash FROM runtimes WHERE spec_version=1").await;
    assert_eq!(rows.num_rows(), 2);
    assert!(
        rows.column(0).as_fixed_size_binary().iter().all(|hash| hash == Some(old_hash.as_bytes()))
    );
    let rows = collect(
        &context,
        &format!(
            "SELECT spec_version, spec_name FROM runtimes WHERE code_hash = X'{}'",
            hex::encode(old_hash)
        ),
    )
    .await;
    assert_eq!(rows.column(0).as_primitive::<arrow::datatypes::UInt32Type>().values(), &[1, 1]);
    assert_eq!(rows.column(1).as_string::<i32>().value(0), "generated");
    assert!(
        context.sql("SELECT metadata_identity FROM runtimes").await.is_err(),
        "metadata_identity is no longer a column of runtimes"
    );
    let matching = collect(
        &context,
        "SELECT first_block FROM runtimes WHERE spec_version=2 ORDER BY first_block LIMIT 1",
    )
    .await;
    assert_eq!(matching.column(0).as_primitive::<arrow::datatypes::UInt32Type>().values(), &[2]);
    let lookups = || shukuzo_store::sync::testing::counts(&store).runtime_lookups;
    let before = lookups();
    let first = collect(&context, "SELECT * FROM runtimes ORDER BY first_block LIMIT 1").await;
    assert_eq!((first.num_rows(), lookups() - before), (1, 1));
    for sql in [
        "SELECT * FROM runtimes LIMIT 0",
        "SELECT * FROM runtimes WHERE false",
        "EXPLAIN SELECT * FROM runtimes",
    ] {
        let _ = collect(&context, sql).await;
    }
}

#[tokio::test]
async fn open_after_the_code_change() {
    let old = tests::code(Vec::new());
    let new = tests::code(vec![v14::PalletMetadata {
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
        BTreeMap::from([(Vec::from(well_known_keys::CODE), old.clone())]),
        BTreeMap::from([(Vec::from(well_known_keys::CODE), old.clone())]),
        BTreeMap::from([(Vec::from(well_known_keys::CODE), new.clone())]),
        BTreeMap::from([(Vec::from(well_known_keys::CODE), new.clone())]),
    ];
    let (_directory, store, headers, mut authority, _) =
        setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    append_remaining(&store, &mut authority, &headers, &states);
    let session = tests::session(&store, 64 << 20).await;
    let context = tests::context(&session);
    let table = inventory(session.tables()).unwrap();
    let _ = context.register_table("runtimes", Arc::new(table)).unwrap();
    let output = collect(&context, "SELECT * FROM runtimes ORDER BY first_block").await;
    assert_eq!(output.num_rows(), 2);
    let names: ArrayRef = Arc::new(StringArray::from(vec!["generated", "generated"]));
    assert_eq!(output.column_by_name("spec_name").unwrap(), &names);
    let hashes = output.column_by_name("code_hash").unwrap().as_fixed_size_binary();
    assert_eq!(output.column(0).as_primitive::<arrow::datatypes::UInt32Type>().values(), &[0, 3]);
    assert_eq!(output.column(1).as_primitive::<arrow::datatypes::UInt32Type>().values(), &[2, 3]);
    assert_eq!(
        hashes.iter().map(|hash| sp_core::H256::from_slice(hash.unwrap())).collect::<Vec<_>>(),
        [old_hash, new_hash]
    );
    assert_eq!(tests::count(&context, "SELECT count(*) FROM runtimes a JOIN runtimes b ON a.code_hash=b.code_hash WHERE a.spec_version=1").await, 2);

    let (_directory, imported, _, _, _) = setup(&states, json!({}), json!({}), 11);
    let at = sp_runtime::generic::BlockId::Number(10);
    let pinned = Head::new(imported).session(Some(&at), 64 << 20).unwrap().unwrap();
    let stream = pinned.stream("EXPLAIN SELECT * FROM runtimes", Vec::new()).await.unwrap();
    let plan = stream.try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(plan[0].column(1).as_string::<i32>().iter().collect::<Vec<_>>(), [Some("nothing")]);
}

#[tokio::test]
async fn coalesce_equal_substitutes() {
    for distinct in [false, true] {
        let old = tests::code(Vec::new());
        let mut substitute = old.clone();
        if distinct {
            substitute.extend([0, 2, 1, b'x']);
        }
        let old_hash = BlakeTwo256::hash(&old);
        let substitute_hash = BlakeTwo256::hash(&substitute);
        assert_eq!(old_hash != substitute_hash, distinct);
        let future = shukuzo_test_support::runtime::metadata_code(
            2,
            1,
            shukuzo_test_support::runtime::pallets_metadata(Vec::new()),
        );
        let states = [
            BTreeMap::from([(well_known_keys::CODE.to_vec(), old.clone())]),
            BTreeMap::from([(well_known_keys::CODE.to_vec(), old.clone())]),
            BTreeMap::from([(well_known_keys::CODE.to_vec(), old.clone())]),
            BTreeMap::from([(well_known_keys::CODE.to_vec(), old.clone())]),
            BTreeMap::from([(well_known_keys::CODE.to_vec(), old.clone())]),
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
        let initial = Session::try_new(&Head::new(Arc::clone(&store)), head, 64 << 20).unwrap();
        let initial = inventory(initial.tables()).unwrap();
        append_remaining(&store, &mut authority, &headers, &states);
        let session = tests::session(&store, 64 << 20).await;
        let context = tests::context(&session);
        let _ = context.register_table("initial", Arc::new(initial)).unwrap();
        let initial = collect(&context, "SELECT * FROM initial").await;
        assert_eq!(initial.num_rows(), 1);
        assert_eq!(initial.column(4).as_fixed_size_binary().value(0), old_hash.as_bytes());
        let table = inventory(session.tables()).unwrap();
        let _ = context.register_table("runtimes", Arc::new(table)).unwrap();
        let sql = "SELECT * FROM runtimes ORDER BY first_block";
        let expected = collect(&context, sql).await;
        drop(store);
        drop(session);
        let runs = collect(&context, sql).await;
        assert_eq!(runs, expected);
        let first = runs.column(0).as_primitive::<arrow::datatypes::UInt32Type>();
        let last = runs.column(1).as_primitive::<arrow::datatypes::UInt32Type>();
        let hashes = runs.column(4).as_fixed_size_binary();
        assert_eq!(hashes.value(0), old_hash.as_bytes());
        if distinct {
            assert_eq!(first.values(), &[0, 3]);
            assert_eq!(last.values(), &[2, 4]);
            assert_eq!(hashes.value(1), substitute_hash.as_bytes());
        } else {
            assert_eq!(first.values(), &[0]);
            assert_eq!(last.values(), &[4]);
        }
    }
}

/// `runtimes` names more code than the query can hold, reading none of it.
#[tokio::test]
async fn runtime_inventory_names_more_wasm_than_the_query_can_hold() {
    let mut padded = tests::code(Vec::new());
    // A Wasm custom section named p holds 128 KiB. The encoded section length includes its name.
    padded.extend([0, 0x82, 0x80, 8, 1, b'p']);
    padded.resize(padded.len() + PAYLOAD, 0);
    // More versions than the store caches, so the query also streams cold bytes.
    let states: Vec<_> = (0..24_u8)
        .map(|version| {
            let mut wasm = padded.clone();
            wasm.extend([0, 2, 1, b'a' + version]);
            BTreeMap::from([(well_known_keys::CODE.to_vec(), wasm)])
        })
        .collect();
    let (_directory, store, headers, mut authority, _document) =
        setup(&states, json!({}), json!({}), 0);
    append_remaining(&store, &mut authority, &headers, &states);
    let head = authority.head().unwrap().clone();
    let budget = Arc::new(shukuzo_core::memory::Budget::try_new(MAX_QUERY_BYTES).unwrap());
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
        let mut charge = captured.charge().unwrap();
        let runs = shukuzo_store::code::declared::executed_codes(
            &store.read_view(),
            &captured,
            &(0..=head.header().number),
            &mut charge,
        )
        .unwrap();
        let calls = shukuzo_test_utils::allocations::thread().unwrap().since(before);
        let allocated = calls.bytes;
        assert!(allocated < PAYLOAD as u64, "pass {pass} listing allocated {allocated} bytes");
        if pass == 1 {
            // The header digest log and its payload each allocate once.
            assert_eq!(calls.allocations, 103, "capture and runs pass {pass}");
        }
        assert_eq!(runs.len(), states.len() - 1, "pass {pass}");
        drop(runs);
        drop(charge);
        drop(captured);
        assert_eq!(budget.remaining(), MAX_QUERY_BYTES, "capture and runs pass {pass}");
    }
    let mut session = tests::session(&store, MAX_QUERY_BYTES).await;
    let config = session.state().config().clone().with_batch_size(1);
    *session.state_mut().config_mut() = config;
    let pool = Arc::clone(&session.state().runtime_env().memory_pool);
    let mut stream = session.stream("SELECT code_hash FROM runtimes", Vec::new()).await.unwrap();
    let mut hashes = Vec::new();
    while let Some(batch) = stream.try_next().await.unwrap() {
        assert_eq!(batch.num_rows(), 1, "row {}", hashes.len());
        hashes.push(sp_core::H256::from_slice(batch.column(0).as_fixed_size_binary().value(0)));
    }
    let expected: Vec<_> = states
        .iter()
        .take(states.len() - 1)
        .map(|state| BlakeTwo256::hash(&state[well_known_keys::CODE]))
        .collect();
    assert_eq!(hashes, expected);
    assert!(
        states.iter().map(|state| state[well_known_keys::CODE].len()).sum::<usize>()
            > MAX_QUERY_BYTES
    );
    drop(stream);
    assert_eq!(pool.reserved(), 0);
    let mut session = tests::session(&store, MAX_QUERY_BYTES).await;
    let config = session.state().config().clone().with_batch_size(1);
    *session.state_mut().config_mut() = config;
    let sorted = "SELECT * FROM runtimes ORDER BY 1";
    let (plan, _statement) = session.prepare(sorted, Vec::new(), false).await.unwrap();
    let plan = session.state().create_physical_plan(&plan).await.unwrap();
    let text = datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
    assert!(!text.contains("SortExec"), "{text}");
    let mut stream = session.stream(sorted, Vec::new()).await.unwrap();
    let mut ordered = Vec::new();
    while let Some(batch) = stream.try_next().await.unwrap() {
        let hashes = batch.column(4).as_fixed_size_binary();
        ordered
            .extend((0..batch.num_rows()).map(|row| sp_core::H256::from_slice(hashes.value(row))));
    }
    assert_eq!(ordered, expected);
}

#[tokio::test]
async fn sql_relations_use_configured_batch_size() {
    let original = tests::code(Vec::new());
    // reason: the retained buffers must exceed three batches including their array headers.
    let states: Vec<_> = (0..16_u8)
        .map(|version| {
            let mut code = original.clone();
            code.extend([0, 2, 1, b'a' + version]);
            BTreeMap::from([(well_known_keys::CODE.to_vec(), code)])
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
        let last = session.tables().head.header().number;
        let tables: Vec<(Arc<dyn TableProvider>, usize)> = vec![
            (Arc::new(tests::blocks::table(&session, 0..=last).unwrap()), 1),
            (Arc::new(inventory(session.tables()).unwrap()), 1),
        ];
        let mut actual = Vec::new();
        for (table_index, (table, expected)) in tables.into_iter().enumerate() {
            let plan = table.scan(session.state(), None, &[], None).await.unwrap();
            let mut pending = vec![plan];
            let mut sources = 0;
            while let Some(plan) = pending.pop() {
                pending.extend(plan.children().into_iter().map(Arc::clone));
                let streams = plan.downcast_ref::<crate::session::execution::reader::Reader>();
                if streams.is_none() && !plan.is::<block::Scan>() {
                    continue;
                }
                for partition in 0..plan.output_partitioning().partition_count() {
                    let execute = |context| plan.execute(partition, context).unwrap();
                    let schema = plan.schema();
                    let batches: Vec<RecordBatch> =
                        execute(session.state().task_ctx()).try_collect().await.unwrap();
                    assert!(
                        batches.iter().all(|batch| (1..=batch_size).contains(&batch.num_rows()))
                    );
                    let batch = arrow::compute::concat_batches(&schema, &batches).unwrap();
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
    assert_eq!(bounded, std::collections::BTreeSet::from([(1, 0)]));
}

#[tokio::test]
async fn functions_read_prepared_code_by_hash() {
    let mut version =
        shukuzo_test_support::runtime::version("chain", 101, 1, &[("Core", 4), ("Metadata", 2)]);
    version.impl_name = "client".into();
    version.impl_version = 3;
    version.authoring_version = 4;
    version.transaction_version = 5;
    let legacy = shukuzo_test_support::runtime::empty_metadata().encode();
    let selected = tests::bodies::metadata(scale_info::meta_type::<[u8; 32]>(), Vec::new());
    let original = shukuzo_test_support::runtime::module(&[
        ("Core_version", version.encode()),
        ("Metadata_metadata_versions", vec![15_u32].encode()),
        (
            "Metadata_metadata_at_version",
            Some(frame_metadata::RuntimeMetadataPrefixed::from(selected).encode()).encode(),
        ),
        ("Metadata_metadata", legacy.encode()),
    ]);
    let states = [BTreeMap::from([(well_known_keys::CODE.to_vec(), original.clone())])];
    let (_directory, store, _headers, _authority, _document) =
        setup(&states, json!({}), json!({}), 0);
    let prepared = store.runtime(&original).unwrap();
    let session = tests::session(&store, 64 << 20).await;
    let context = tests::context(&session);
    let _ =
        context.register_table("runtimes", Arc::new(inventory(session.tables()).unwrap())).unwrap();
    let rows = collect(&context, "SELECT * FROM runtimes").await;
    let version = prepared.version();
    let column = |name| rows.column_by_name(name).unwrap();
    assert_eq!(column("code_hash").as_fixed_size_binary().value(0), prepared.hash());
    assert_eq!(column("spec_name").as_string::<i32>().value(0), &*version.spec_name);
    assert_eq!(column("impl_name").as_string::<i32>().value(0), &*version.impl_name);
    for (name, value) in [
        ("spec_version", version.spec_version),
        ("authoring_version", version.authoring_version),
        ("impl_version", version.impl_version),
        ("transaction_version", version.transaction_version),
    ] {
        assert_eq!(column(name).as_primitive::<arrow::datatypes::UInt32Type>().value(0), value);
    }
    assert_eq!(
        column("system_version").as_primitive::<arrow::datatypes::UInt8Type>().value(0),
        version.system_version
    );
    let apis = column("apis").as_list::<i32>().value(0);
    let ids = apis.as_struct().column_by_name("id").unwrap().as_fixed_size_binary();
    let versions = apis
        .as_struct()
        .column_by_name("version")
        .unwrap()
        .as_primitive::<arrow::datatypes::UInt32Type>();
    assert_eq!(apis.len(), version.apis.len());
    for (index, (id, number)) in version.apis.iter().enumerate() {
        assert_eq!(ids.value(index), id);
        assert_eq!(versions.value(index), *number);
    }
    assert_eq!(column("metadata").as_binary::<i32>().value(0), legacy);
    assert_eq!(
        prepared.serialized_metadata().unwrap().get(),
        format!(r#""0x{}""#, hex::encode(legacy))
    );
}

fn metadata_context(store: &Arc<Store>, head: u32) -> SessionContext {
    let context = SessionContext::new();
    let view = store.read_view();
    let at = view.finalized(Some(&sp_runtime::generic::BlockId::Number(head))).unwrap().unwrap();
    let provider = crate::metadata::Metadata {
        name: datafusion::common::TableReference::bare("metadata"),
        client: crate::boundary::tests::connect(view, &at).unwrap(),
    };
    let _ = context.register_table("metadata", Arc::new(provider)).unwrap();
    context
}

#[derive(parity_scale_codec::Encode, scale_info::TypeInfo)]
struct Record<T> {
    member: T,
}

type Eight<T> = Record<Record<Record<Record<Record<Record<Record<Record<T>>>>>>>>;

#[tokio::test]
async fn metadata_counts_each_named_record_once() {
    let ty = scale_info::meta_type::<Record<Record<Eight<Eight<Eight<Eight<u32>>>>>>>();
    let code = tests::code(vec![tests::tables::pallet("Nested", ty)]);
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]);
    let (_directory, store, _, _, _) = setup(&[state], json!({}), json!({}), 0);
    let rows = collect(&metadata_context(&store, 0), "SELECT type FROM metadata").await;
    let expected = format!("{}integer{}", "struct(member ".repeat(34), ")".repeat(34));
    assert_eq!(rows.column(0).as_string::<i32>().value(0), expected);
}

#[tokio::test]
async fn metadata_filters_before_rendering() {
    let mut first = tests::bodies::metadata(scale_info::meta_type::<[u8; 32]>(), Vec::new());
    first.pallets[0].constants.push(v14::PalletConstantMetadata {
        name: String::from("Initial"),
        ty: first.outer_enums.event_enum_ty,
        value: vec![7, 1],
        docs: Vec::new(),
    });
    let mut second = first.clone();
    let event = second.pallets[0].event.as_ref().unwrap().ty.id;
    let scale_info::TypeDef::Variant(arms) = &mut second.types.types[event as usize].ty.type_def
    else {
        unreachable!()
    };
    arms.variants[1].name = String::from("Renamed");
    second.pallets[0].storage.as_mut().unwrap().entries[0].default.clear();
    let state = |spec, runtime| {
        BTreeMap::from([(
            well_known_keys::CODE.to_vec(),
            shukuzo_test_support::runtime::metadata_code(spec, 1, runtime),
        )])
    };
    let mut third = first.clone();
    third.pallets[0].storage.as_mut().unwrap().entries[0].default.clear();
    let valid = state(1, first.into());
    let states =
        [valid.clone(), state(2, second.into()), state(3, third.into()), valid.clone(), valid];
    let (_directory, store, headers, mut authority, _) = setup(&states, json!({}), json!({}), 0);
    append_remaining(&store, &mut authority, &headers, &states);
    let context = metadata_context(&store, 2);
    let calls = collect(&context, "SELECT value FROM metadata WHERE kind = 'call'").await;
    assert_eq!(calls.num_rows(), 2);
    for predicate in ["first_block <= 1", "last_block = 1"] {
        let sql = format!("SELECT value FROM metadata WHERE kind = 'entry' AND {predicate}");
        let rows = collect(&context, &sql).await;
        assert_eq!(rows.column(0).as_string::<i32>().iter().collect::<Vec<_>>(), [Some("[]")]);
    }
    let entries = collect(&context, "SELECT name FROM metadata WHERE kind = 'entry'").await;
    assert_eq!(entries.num_rows(), 2);
    assert_eq!(
        tests::count(&context, "SELECT count(*) FROM metadata WHERE kind = 'constant'").await,
        2
    );
    let changed =
        collect(&context, "SELECT value FROM metadata WHERE kind = 'constant' AND first_block = 2")
            .await;
    assert_eq!(changed.num_rows(), 1);
    assert!(changed.column(0).as_string::<i32>().value(0).contains("Renamed"));
    let invalid = context.sql("SELECT value FROM metadata WHERE first_block = 2").await.unwrap();
    let failure = invalid.collect().await.unwrap_err();
    assert!(failure.to_string().contains("Ledger.Events"), "{failure}");

    let context = metadata_context(&store, 4);
    for (predicate, expected) in [("last_block > 10", 0), ("first_block = 4", 1)] {
        let sql = format!("SELECT value FROM metadata WHERE kind = 'entry' AND {predicate}");
        assert_eq!(collect(&context, &sql).await.num_rows(), expected);
    }
}

#[tokio::test]
async fn metadata_keeps_one_run_across_unrelated_outer_changes() {
    let mut first = tests::bodies::metadata(scale_info::meta_type::<[u8; 32]>(), Vec::new());
    let call = first.pallets[0].calls.as_ref().unwrap().ty.id;
    let scale_info::TypeDef::Variant(arms) = &mut first.types.types[call as usize].ty.type_def
    else {
        unreachable!()
    };
    arms.variants[1].name = arms.variants[0].name.clone();
    first.pallets[0].constants.push(v14::PalletConstantMetadata {
        name: String::from("Initial"),
        ty: first.outer_enums.call_enum_ty,
        value: vec![7, 3],
        docs: Vec::new(),
    });
    let mut second = first.clone();
    let event = second.pallets[1].event.as_ref().unwrap().ty.id;
    let scale_info::TypeDef::Variant(arms) = &mut second.types.types[event as usize].ty.type_def
    else {
        unreachable!()
    };
    arms.variants[0].name = String::from("Added");
    let before = BTreeMap::from([(
        well_known_keys::CODE.to_vec(),
        shukuzo_test_support::runtime::metadata_code(1, 1, first.into()),
    )]);
    let after = BTreeMap::from([(
        well_known_keys::CODE.to_vec(),
        shukuzo_test_support::runtime::metadata_code(2, 1, second.into()),
    )]);
    let states = [before, after.clone(), after];
    let (_directory, store, headers, mut authority, _) = setup(&states, json!({}), json!({}), 0);
    append_remaining(&store, &mut authority, &headers, &states);
    let declarations = store
        .read_view()
        .declarations(
            shukuzo_store::code::declared::Kind::Storage,
            "Ledger",
            "Events",
            1,
            &mut shukuzo_core::memory::Charge::default(),
        )
        .unwrap();
    assert_eq!(declarations.len(), 1);
    let rows = collect(
        &metadata_context(&store, 2),
        r#"SELECT first_block, last_block, "type", value FROM metadata
           WHERE kind = 'entry' AND pallet = 'Ledger' AND name = 'Events'"#,
    )
    .await;
    assert_eq!(rows.column(0).as_primitive::<arrow::datatypes::UInt32Type>().values(), &[0]);
    assert_eq!(rows.column(1).as_primitive::<arrow::datatypes::UInt32Type>().values(), &[2]);
    let word = rows.column(2).as_string::<i32>().value(0);
    assert!(word.contains("ApplyExtrinsic(integer)"), "{word}");
    assert_eq!(rows.column(3).as_string::<i32>().value(0), "[]");
    let names =
        collect(&metadata_context(&store, 2), "SELECT name FROM metadata WHERE kind = 'constant'")
            .await;
    assert_eq!(names.column(0).as_string::<i32>().iter().collect::<Vec<_>>(), [Some("Initial")]);
}

#[tokio::test]
async fn metadata_dates_api_changes_from_the_upgrade_block() {
    let state = |spec, method: &str| {
        let mut runtime = tests::bodies::metadata(scale_info::meta_type::<[u8; 32]>(), Vec::new());
        runtime.apis.push(frame_metadata::v15::RuntimeApiMetadata {
            name: String::from("Api"),
            methods: vec![frame_metadata::v15::RuntimeApiMethodMetadata {
                name: String::from(method),
                inputs: Vec::new(),
                output: runtime.ty,
                docs: Vec::new(),
            }],
            docs: Vec::new(),
        });
        BTreeMap::from([(
            well_known_keys::CODE.to_vec(),
            shukuzo_test_support::runtime::metadata_code(spec, 1, runtime.into()),
        )])
    };
    let mut states = vec![state(1, "old"); 4];
    states.extend(core::iter::repeat_n(state(2, "foo"), 2));
    let (_directory, store, headers, mut authority, _) = setup(&states, json!({}), json!({}), 0);
    append_remaining(&store, &mut authority, &headers, &states[..5]);
    let at_upgrade = collect(
        &metadata_context(&store, 4),
        "SELECT first_block, last_block FROM metadata
         WHERE kind = 'api' AND pallet = 'Api' AND name = 'foo'",
    )
    .await;
    append(&store, &mut authority, &headers[5], &states[4], &states[5]);
    let after = collect(
        &metadata_context(&store, 5),
        "SELECT name, first_block, last_block FROM metadata
         WHERE kind = 'api' AND pallet = 'Api' ORDER BY first_block",
    )
    .await;
    assert_eq!(at_upgrade.column(0).as_primitive::<arrow::datatypes::UInt32Type>().values(), &[4]);
    assert_eq!(at_upgrade.column(1).as_primitive::<arrow::datatypes::UInt32Type>().values(), &[4]);
    assert_eq!(
        after.column(0).as_string::<i32>().iter().collect::<Vec<_>>(),
        [Some("old"), Some("foo")]
    );
    assert_eq!(after.column(1).as_primitive::<arrow::datatypes::UInt32Type>().values(), &[0, 4]);
    assert_eq!(after.column(2).as_primitive::<arrow::datatypes::UInt32Type>().values(), &[3, 5]);
}

pub(crate) fn legacy_code(spec: u32) -> Vec<u8> {
    let old = frame_metadata::RuntimeMetadataPrefixed(
        frame_metadata::META_RESERVED,
        frame_metadata::RuntimeMetadata::V13(frame_metadata::v13::RuntimeMetadataV13 {
            modules: frame_metadata::decode_different::DecodeDifferent::Decoded(Vec::new()),
            extrinsic: frame_metadata::v13::ExtrinsicMetadata {
                version: 4,
                signed_extensions: Vec::new(),
            },
        }),
    );
    shukuzo_test_support::runtime::metadata_code(spec, 1, old)
}

#[tokio::test]
async fn metadata_refuses_an_unread_runtime_or_family() {
    let old = legacy_code(2);

    let mut states =
        vec![BTreeMap::from([(well_known_keys::CODE.to_vec(), tests::code(Vec::new()))]); 4];
    states.push(BTreeMap::from([(well_known_keys::CODE.to_vec(), old.clone())]));
    let (_directory, store, headers, mut authority, _) = setup(&states, json!({}), json!({}), 0);
    append_remaining(&store, &mut authority, &headers, &states);
    let frame = metadata_context(&store, 4).sql("SELECT * FROM metadata").await.unwrap();
    let failure = frame.collect().await.unwrap_err();
    let words = crate::error::wording(&failure).to_string();
    assert!(words.contains("metadata version 13"), "{words}");

    let broken = shukuzo_test_support::runtime::pallets_metadata(vec![v14::PalletMetadata {
        name: "Broken",
        storage: None,
        calls: Some(v14::PalletCallMetadata { ty: scale_info::meta_type::<u32>() }),
        event: None,
        constants: Vec::new(),
        error: None,
        index: 7,
    }]);
    for (code, reason) in [
        (old, "metadata version 13"),
        (shukuzo_test_support::runtime::metadata_code(1, 1, broken), "is not an enum"),
    ] {
        let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]);
        let (_directory, store, _, _, _) = setup(&[state], json!({}), json!({}), 0);
        let frame = metadata_context(&store, 0).sql("SELECT * FROM metadata").await.unwrap();
        let failure = frame.collect().await.unwrap_err();
        let words = crate::error::wording(&failure).to_string();
        assert!(words.contains(reason), "{words}");
    }
}

fn large_metadata_code(spec: u32, payload_len: usize, tag: u8) -> Vec<u8> {
    let mut data = shukuzo_test_support::runtime::Segment::default();
    let version = shukuzo_test_support::runtime::version(
        "generated",
        spec,
        1,
        &[("Core", 4), ("Metadata", 2)],
    );
    let selected = tests::bodies::metadata(scale_info::meta_type::<[u8; 32]>(), Vec::new());
    let mut functions = data.exports(&[
        ("Core_version", version.encode()),
        ("Metadata_metadata_versions", vec![15_u32].encode()),
        (
            "Metadata_metadata_at_version",
            Some(frame_metadata::RuntimeMetadataPrefixed::from(selected).encode()).encode(),
        ),
    ]);
    let compact = parity_scale_codec::Compact(u32::try_from(payload_len).unwrap()).encode();
    assert_eq!(compact.len(), 4);
    let prefix_le = u32::from_le_bytes(<[u8; 4]>::try_from(compact).unwrap());
    let base: usize = 65_536;
    let total = 4 + payload_len;
    let extra_pages = (base + total).div_ceil(65_536).saturating_sub(2);
    let packed = (u64::try_from(total).unwrap() << 32) | u64::try_from(base).unwrap();
    functions.push_str(&format!(
        r#"(func (export "Metadata_metadata") (param i32 i32) (result i64)
            (drop (memory.grow (i32.const {extra_pages})))
            (i32.store (i32.const {base}) (i32.const {prefix_le}))
            (i32.store8 (i32.const {tag_at}) (i32.const {tag}))
            (i64.const {packed}))"#,
        tag_at = base + 4,
    ));
    data.module("", &functions)
}

#[tokio::test]
async fn metadata_batches_split_at_batch_bytes() {
    let half = crate::table::BATCH_BYTES / 2 + 64;
    let oversized = crate::table::BATCH_BYTES + 64;
    let specs = [(1_u32, half, 11_u8), (2, half, 22), (3, oversized, 33), (4, half, 44)];
    let codes: Vec<_> =
        specs.iter().map(|&(spec, len, tag)| large_metadata_code(spec, len, tag)).collect();
    let states = [
        BTreeMap::from([(well_known_keys::CODE.to_vec(), codes[0].clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), codes[1].clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), codes[2].clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), codes[3].clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), codes[3].clone())]),
    ];
    let (_directory, store, headers, mut authority, _) = setup(&states, json!({}), json!({}), 0);
    append_remaining(&store, &mut authority, &headers, &states);

    let budget = 3 * crate::table::BATCH_BYTES;
    let session = tests::session(&store, budget).await;
    let pool = Arc::clone(&session.state().runtime_env().memory_pool);
    let mut stream = session.stream("SELECT * FROM runtimes", Vec::new()).await.unwrap();
    let mut batch_rows = Vec::new();
    let mut observed = Vec::new();
    while let Some(batch) = stream.try_next().await.unwrap() {
        batch_rows.push(batch.num_rows());
        let versions = batch
            .column_by_name("spec_version")
            .unwrap()
            .as_primitive::<arrow::datatypes::UInt32Type>();
        let metadata = batch.column_by_name("metadata").unwrap().as_binary::<i32>();
        for row in 0..batch.num_rows() {
            let bytes = metadata.value(row);
            observed.push((versions.value(row), bytes.len(), bytes[0]));
        }
    }
    drop(stream);
    assert_eq!(pool.reserved(), 0);
    assert_eq!(batch_rows, [2, 1, 1]);
    assert_eq!(observed, specs);

    let session = tests::session(&store, budget).await;
    let unprojected = session
        .stream("SELECT first_block, spec_version FROM runtimes", Vec::new())
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(unprojected.len(), 1);
    assert_eq!(unprojected[0].num_rows(), specs.len());
}
