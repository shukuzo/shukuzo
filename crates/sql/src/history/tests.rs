mod kept_order;
/// Values provided when the SQL library fixtures create a store.
pub(crate) const RANDOMNESS: shukuzo_store::Randomness =
    shukuzo_store::Randomness { identity: [0x72; 32] };

mod ordering;
mod session;
use crate::history;
use crate::history::tests::tree::Tree;
use crate::history::tests::wide::Wide;
use crate::history::{Relation, tests};
use crate::session::{Head, Session};
use arrow::array::{Array, AsArray as _, BinaryArray, RecordBatch};
use arrow::datatypes::{Decimal256Type, Int64Type, UInt8Type, UInt32Type, i256};
use datafusion::catalog::view::ViewTable;
use datafusion::catalog::{
    CatalogProvider as _, CatalogProviderList as _, MemoryCatalogProvider,
    MemoryCatalogProviderList, MemorySchemaProvider,
};
use datafusion::common::tree_node::{TreeNode as _, TreeNodeRecursion};
use datafusion::common::{DataFusionError, ParamValues, ScalarValue};
use datafusion::dataframe::DataFrame;
use datafusion::execution::FunctionRegistry as _;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use frame_metadata::{RuntimeMetadataPrefixed, v14};
use futures::{StreamExt as _, TryStreamExt as _};
use parity_scale_codec::Encode;
use scale_info::{TypeDef, meta_type};
use serde_json::json;
use shukuzo_core::block::Header;
use shukuzo_executor::Executor;
use shukuzo_store::runtime::HostFunctions;
use shukuzo_test_support::runtime::metadata_code;
use shukuzo_test_support::spec;
use shukuzo_test_utils::directory::Scratch;

use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_store::chain::Request;
use shukuzo_store::file::{self, Kind};
use shukuzo_store::pruning::Pruning;
use shukuzo_store::verify::Proven;
use shukuzo_store::{ErrorKind, Store, Unfinalized};
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::generic::UncheckedExtrinsic;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::StateVersion;
use sp_storage::well_known_keys::CODE;
use sp_trie::{LayoutV1, TrieConfiguration as _};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

/// The process's executor: its clones share its runtime cache, and its compiled runtimes persist
/// in the SDK's on-disk cache.
pub(crate) fn executor() -> Executor<HostFunctions> {
    static EXECUTOR: std::sync::LazyLock<Executor<HostFunctions>> =
        std::sync::LazyLock::new(|| {
            shukuzo_test_support::runtime::executor(sc_executor::DEFAULT_HEAP_ALLOC_PAGES)
        });
    EXECUTOR.clone()
}

pub(crate) const FILES: redb::TableDefinition<'_, (Kind, u32), file::Record> =
    redb::TableDefinition::new("files");

mod blocks;
mod bodies;
mod captures;
mod chains;
mod defaults;
mod demand;
mod documented;
mod head;
mod point_read;
mod preparation;
mod raw;
pub(crate) mod runtimes;
mod status;
mod tables;
#[expect(trivial_numeric_casts, reason = "the derived Encode casts each variant index to usize")]
mod tree;
#[expect(trivial_numeric_casts, reason = "the derived Encode casts each variant index to usize")]
mod wide;

#[test]
fn typed_views_share_payload_buffers() {
    use datafusion::common::utils::memory::{
        RecordBatchMemoryCounter, get_record_batch_memory_size,
    };
    for length in [12, 13, 65536] {
        let bytes = [vec![7; length], vec![9; length]];
        let values =
            bytes.each_ref().map(|bytes| BinaryArray::from_iter_values([bytes.as_slice()]));
        let payloads = values.each_ref().map(|values| values.values().data_ptr());
        assert_ne!(payloads[0], payloads[1]);
        let [left, right] = values.map(|values| -> arrow::array::ArrayRef { Arc::new(values) });
        let raw = RecordBatch::try_from_iter([("left", left), ("right", right)]).unwrap();
        let view = crate::table::view(&raw, &crate::table::views(&raw.schema())).unwrap();
        for (column, (bytes, payload)) in bytes.iter().zip(payloads).enumerate() {
            let values = view.column(column).as_binary_view();
            assert_eq!(values.value(0), bytes);
            if length > 12 {
                assert!(values.data_buffers().iter().any(|buffer| buffer.data_ptr() == payload));
            }
        }
        let mut shared = RecordBatchMemoryCounter::new();
        let source_bytes = shared.count_batch(&raw);
        let additional = shared.count_batch(&view);
        assert_eq!(shared.count_batch(&view.slice(0, 1)), 0);
        assert!(get_record_batch_memory_size(&raw) < raw.get_array_memory_size());
        println!(
            "ownership payload={length} raw={source_bytes} view={} additional={additional}",
            get_record_batch_memory_size(&view)
        );
    }
}

#[derive(Debug)]
struct Planning {
    passes: Arc<core::sync::atomic::AtomicUsize>,
}

impl datafusion::logical_expr::planner::ExprPlanner for Planning {
    fn plan_binary_op(
        &self,
        expr: datafusion::logical_expr::planner::RawBinaryExpr,
        _schema: &datafusion::common::DFSchema,
    ) -> datafusion::common::Result<
        datafusion::logical_expr::planner::PlannerResult<
            datafusion::logical_expr::planner::RawBinaryExpr,
        >,
    > {
        if matches!(&expr.left, datafusion::logical_expr::Expr::Literal(ScalarValue::Utf8(Some(value)), _) if value == "A27-left")
        {
            let _ = self.passes.fetch_add(1, core::sync::atomic::Ordering::Relaxed);
        }
        Ok(datafusion::logical_expr::planner::PlannerResult::Original(expr))
    }
}

pub(crate) const OPEN_FILES: core::num::NonZeroU32 = core::num::NonZeroU32::new(1024).unwrap();

fn decoded(metadata: RuntimeMetadataPrefixed) -> shukuzo_store::runtime::Metadata {
    shukuzo_store::runtime::Metadata::new(&metadata.encode()).unwrap()
}

fn constant(value: &ScalarValue) -> String {
    use datafusion::logical_expr::ExprSchemable as _;

    #[expect(clippy::wildcard_enum_match_arm, reason = "ScalarValue is an upstream enum")]
    match value {
        ScalarValue::Struct(array) => {
            let arguments = array
                .fields()
                .iter()
                .zip(array.columns())
                .flat_map(|(field, column)| {
                    [
                        constant(&ScalarValue::Utf8(Some(field.name().clone()))),
                        constant(&ScalarValue::try_from_array(column, 0).unwrap()),
                    ]
                })
                .collect::<Vec<_>>();
            let expression = format!("named_struct({})", arguments.join(", "));
            if array.is_null(0) {
                format!("CASE WHEN false THEN {expression} ELSE NULL END")
            } else {
                expression
            }
        }
        ScalarValue::List(array) => {
            let values = array.value(0);
            if values.is_empty() {
                let element = constant(&ScalarValue::try_from(values.data_type()).unwrap());
                format!("CASE WHEN false THEN make_array({element}) ELSE make_array() END")
            } else {
                let arguments = (0..values.len())
                    .map(|row| constant(&ScalarValue::try_from_array(&values, row).unwrap()))
                    .collect::<Vec<_>>();
                format!("make_array({})", arguments.join(", "))
            }
        }
        _ => {
            let expression = datafusion::logical_expr::lit(value.clone());
            let expression = if value.is_null()
                && !matches!(
                    value.data_type(),
                    arrow::datatypes::DataType::Null
                        | arrow::datatypes::DataType::Binary
                        | arrow::datatypes::DataType::FixedSizeBinary(_)
                ) {
                expression
                    .cast_to(&value.data_type(), &datafusion::common::DFSchema::empty())
                    .unwrap()
            } else {
                expression
            };
            if matches!(value, ScalarValue::Binary(None) | ScalarValue::FixedSizeBinary(_, None)) {
                "CASE WHEN false THEN X'' ELSE NULL END".into()
            } else {
                datafusion::sql::unparser::expr_to_sql(&expression).unwrap().to_string()
            }
        }
    }
}

#[tokio::test]
async fn three_relations_plan_once() {
    let (_directory, store) = genesis_store(1);
    let mut session = session(&store, 64 << 20).await;
    let passes = Arc::new(core::sync::atomic::AtomicUsize::new(0));
    let mut planners = session.state().expr_planners().to_vec();
    planners.insert(0, Arc::new(Planning { passes: Arc::clone(&passes) }));
    *session.state_mut() = SessionStateBuilder::new_from_existing(session.state().clone())
        .with_expr_planners(planners)
        .build();
    let plan = session.prepare("SELECT 'A27-left' || 'A27-right' AS marker FROM blocks b CROSS JOIN extrinsics e CROSS JOIN state c WHERE e.block >= 1 LIMIT 0", ParamValues::List(Vec::new()), false).await.map(|(plan, _)| plan).unwrap();
    assert_eq!(passes.load(core::sync::atomic::Ordering::Relaxed), 1);
    let batches = DataFrame::new(session.state().clone(), plan).collect().await.unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
}

/// Each session owns its catalog list and query pool; the declarations in it are its head's.
#[tokio::test]
async fn sessions_keep_their_catalogs() {
    let (_directory, store, _, _document) = store(1, None);
    let head = store.authority_set().head().unwrap().clone();
    let owner = Head::new(Arc::clone(&store));
    let start = || Session::new(&owner, head.clone(), 64 << 20);
    let (mut first, second) = (start().await.unwrap(), start().await.unwrap());
    assert!(!Arc::ptr_eq(first.state().catalog_list(), second.state().catalog_list()));
    assert!(!Arc::ptr_eq(
        &first.state().runtime_env().memory_pool,
        &second.state().runtime_env().memory_pool
    ));
    assert_eq!(rows(&mut first, "SELECT 1 AS one").await.num_rows(), 1);
}

/// Sessions a head starts from its one planning template register into their own states, so
/// neither the template nor another session sees what one registers.
#[tokio::test]
async fn sessions_from_one_template_keep_their_registrations() {
    let (_directory, store, _, _document) = store(1, None);
    let owner = Head::new(Arc::clone(&store));
    let head = store.authority_set().head().unwrap().clone();
    let start = || Session::new(&owner, head.clone(), 64 << 20);
    let (mut first, second) = (start().await.unwrap(), start().await.unwrap());
    assert!(Arc::ptr_eq(
        first.state().scalar_functions().get("ss58").unwrap(),
        second.state().scalar_functions().get("ss58").unwrap(),
    ));
    assert!(first.state_mut().deregister_udf("ss58").unwrap().is_some());
    assert!(second.state().scalar_functions().contains_key("ss58"));
    assert!(owner.template().clone().catalog_list().is_none());
    assert!(!Arc::ptr_eq(
        &first.state().runtime_env().memory_pool,
        &second.state().runtime_env().memory_pool
    ));
    assert_eq!(rows(&mut first, "SELECT 1 AS one").await.num_rows(), 1);
}

/// Statements and sessions at the published head plan over the one tables and declarations its
/// owner holds, kept between sessions; a head under another metadata identity declares that
/// identity once for every session holding it, and those declarations drop with their last
/// session.
#[tokio::test]
async fn sessions_share_the_declarations_of_their_metadata() {
    let old = metadata_code(1, 1, shukuzo_test_support::runtime::pallets_metadata(Vec::new()));
    let new = metadata_code(
        2,
        1,
        shukuzo_test_support::runtime::pallets_metadata(vec![v14::PalletMetadata {
            name: "AnotherPallet",
            storage: None,
            calls: None,
            event: None,
            constants: Vec::new(),
            error: None,
            index: 7,
        }]),
    );
    let states =
        [old, new.clone(), new].map(|code| BTreeMap::from([(CODE.to_vec(), code)])).to_vec();
    let (_scratch, store, _, _) = imported(states, Default::default(), None, false, &[], &[], true);
    let owner = Head::new(Arc::clone(&store));
    let published = store.finalized(None).unwrap().unwrap();
    let start =
        |head: &shukuzo_store::finality::Finalized| Session::new(&owner, head.clone(), 64 << 20);
    let declared = |session: &Session| {
        let name = &session.state().config_options().catalog.default_catalog;
        session.state().catalog_list().catalog(name).unwrap()
    };
    let identity =
        |session: &Session| session.tables().code.as_ref().map(|code| code.metadata.identity());

    let first = start(&published).await.unwrap();
    let (tables, declarations) = (Arc::downgrade(first.tables()), declared(&first));
    drop(first);
    for _ in 0..3 {
        let mut session = start(&published).await.unwrap();
        assert!(Arc::ptr_eq(session.tables(), &tables.upgrade().unwrap()));
        assert!(Arc::ptr_eq(&declared(&session), &declarations));
        assert_eq!(
            rows(&mut session, "SELECT max(number) AS head FROM blocks WHERE number >= 4092")
                .await
                .num_rows(),
            1
        );
    }

    let mut earlier = Vec::new();
    for number in store.first_history_point().unwrap()..published.header().number {
        let head =
            store.finalized(Some(&sp_runtime::generic::BlockId::Number(number))).unwrap().unwrap();
        let (session, again) = (start(&head).await.unwrap(), start(&head).await.unwrap());
        assert!(!Arc::ptr_eq(session.tables(), again.tables()));
        assert!(Arc::ptr_eq(&declared(&session), &declared(&again)));
        let current = start(&published).await.unwrap();
        assert_eq!(
            Arc::ptr_eq(&declared(&session), &declarations),
            identity(&session) == identity(&current),
            "block {number} shares declarations exactly when it shares the metadata identity"
        );
        earlier.push((identity(&session), Arc::downgrade(&declared(&session)), session, again));
    }
    let latest = identity(&start(&published).await.unwrap());
    assert!(
        earlier.iter().any(|(identity, ..)| *identity != latest),
        "the store's history crosses a runtime upgrade"
    );
    let held = earlier
        .into_iter()
        .map(|(identity, declared, ..)| (identity, declared))
        .collect::<Vec<_>>();
    for (identity, declared) in held {
        assert_eq!(
            declared.upgrade().is_some(),
            identity == latest,
            "only the published head keeps its declarations after their last session drops"
        );
    }
    assert!(tables.upgrade().is_some());
}

async fn session(store: &Arc<Store>, bytes: usize) -> Session {
    Session::new(
        &Head::new(Arc::clone(store)),
        store.authority_set().head().unwrap().clone(),
        bytes,
    )
    .await
    .unwrap()
}

/// The code capture a statement at `head` makes, which its code-reading providers share.
fn prepared(
    store: &Arc<Store>,
    head: &shukuzo_store::finality::Finalized,
) -> Arc<crate::preparation::Preparation> {
    Arc::new(
        crate::preparation::Preparation::new(store, head, 0..=head.header().number, None).unwrap(),
    )
}

/// A statement capturing every kept entry through the session head, so a provider called
/// directly reads what a planned statement would.
fn statement(session: &Session) -> crate::tables::Statement {
    crate::tables::Statement::capture(
        session.tables(),
        &session.state().runtime_env().memory_pool,
        &[shukuzo_store::import::Requested {
            entries: None,
            blocks: 0..=session.head().header().number,
        }],
    )
}

/// Plans `sql` without parameters and collects its rows in the plan's schema.
async fn rows(session: &mut Session, sql: &str) -> RecordBatch {
    let plan = session
        .prepare(sql, ParamValues::List(Vec::new()), false)
        .await
        .map(|(plan, _)| plan)
        .map_err(|error| format!("{sql}: {}", shukuzo_core::error::report(&error)))
        .unwrap();
    let schema = Arc::new(plan.schema().as_arrow().clone());
    let batches = DataFrame::new(session.state().clone(), plan)
        .collect()
        .await
        .map_err(|error| format!("{sql}: {}", shukuzo_core::error::report(&error)))
        .unwrap();
    arrow::compute::concat_batches(&schema, &batches).unwrap()
}

/// Opens the store in `directory` with its recorded pruning, as a restart does; a new directory
/// keeps everything.
/// Closes the next file range, as the closing task does, holding no import lock.
fn close(store: &Store) -> Option<core::ops::RangeInclusive<u32>> {
    store.close().unwrap()
}

fn reopen(directory: &Path, document: &[u8]) -> Arc<Store> {
    reopen_with_blocks_per_file(directory, document, 32)
}

fn reopen_with_blocks_per_file(
    directory: &Path,
    document: &[u8],
    blocks_per_file: u32,
) -> Arc<Store> {
    reopen_overriding(directory, document, blocks_per_file, Vec::new())
}

fn reopen_overriding(
    directory: &Path,
    document: &[u8],
    blocks_per_file: u32,
    overrides: Vec<Vec<u8>>,
) -> Arc<Store> {
    let chain = Request::new(
        document,
        &executor(),
        Some(core::num::NonZeroU32::new(blocks_per_file).unwrap()),
    )
    .unwrap()
    .0;
    let pools = pools();
    Store::open(
        directory,
        chain,
        overrides,
        None,
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools,
            budgets: shukuzo_store::Budgets { cache_bytes: 64 << 20, open_files: OPEN_FILES },
        },
        None,
        &RANDOMNESS,
    )
    .unwrap()
}

/// Removes every imported file record of `kinds` from a closed store directory and returns how
/// many it removed.
fn forget(directory: &Path, kinds: &[Kind]) -> usize {
    use redb::ReadableTable as _;
    let database = redb::Database::open(directory.join("store.redb")).unwrap();
    let write = database.begin_write().unwrap();
    let mut removed = 0;
    {
        let mut files = write.open_table(FILES).unwrap();
        for kind in kinds {
            let keys: Vec<_> = files
                .range((kind.clone(), 0)..=(kind.clone(), u32::MAX))
                .unwrap()
                .map(|row| row.unwrap().0.value().1)
                .collect();
            for from in keys {
                let _ = files.remove((kind.clone(), from)).unwrap();
                removed += 1;
            }
        }
    }
    write.commit().unwrap();
    removed
}

fn context(session: &Session) -> SessionContext {
    let tables = MemoryCatalogProviderList::new();
    let schemas = MemoryCatalogProvider::new();
    let config = session.state().config_options();
    let _ = schemas
        .register_schema(&config.catalog.default_schema, Arc::new(MemorySchemaProvider::new()))
        .unwrap();
    let _ = tables.register_catalog(config.catalog.default_catalog.clone(), Arc::new(schemas));
    SessionContext::new_with_state(
        SessionStateBuilder::new_from_existing(session.state().clone())
            .with_catalog_list(Arc::new(tables))
            .build(),
    )
}

fn fields(
    tables: &crate::tables::Tables,
    entry: Entry,
    blocks: core::ops::RangeInclusive<u32>,
) -> arrow::datatypes::SchemaRef {
    let preparation = crate::preparation::Preparation::new(
        &tables.store,
        &tables.head,
        0..=tables.head.header().number,
        None,
    )
    .unwrap();
    let (state, context) = shukuzo_store::code::state(*blocks.end());
    let metadata = preparation.metadata(state, context).unwrap().unwrap();
    match entry {
        Entry::Main(_) => match tables.store.storage(&metadata, &entry).unwrap() {
            Some(storage) => storage.fields(),
            None => shukuzo_store::schema::raw("suffix", "value"),
        },
        Entry::Extrinsics => {
            let table = tables.store.extrinsic_table(&metadata).unwrap();
            match table {
                Some(table) => shukuzo_store::schema::extrinsics(table.field().as_ref()),
                None => shukuzo_store::schema::extrinsics(&arrow::datatypes::Field::new(
                    "value",
                    arrow::datatypes::DataType::Binary,
                    true,
                )),
            }
        }
        Entry::Child(_) | Entry::Index(_) => shukuzo_store::schema::raw("key", "value"),
    }
}

fn code(pallets: Vec<v14::PalletMetadata>) -> Vec<u8> {
    let metadata: RuntimeMetadataPrefixed =
        shukuzo_test_support::runtime::pallets_metadata(pallets);
    metadata_code(1, 1, metadata)
}

pub(crate) fn store(count: u32, format: Option<u16>) -> (Scratch, Arc<Store>, Proven, Vec<u8>) {
    stored(count, format, &[])
}

/// [`store`], receiving the snapshots of `snapshots` from a peer.
fn stored(
    count: u32,
    format: Option<u16>,
    snapshots: &[(Entry, u32)],
) -> (Scratch, Arc<Store>, Proven, Vec<u8>) {
    closed(raw_states(count, 2), Default::default(), format, true, snapshots, &[])
}

fn raw_states(count: u32, last: u32) -> Vec<BTreeMap<Vec<u8>, Vec<u8>>> {
    let code = code(Vec::new());
    (0..=last)
        .map(|block| {
            let mut state = BTreeMap::from([(CODE.to_vec(), code.clone())]);
            for key in 0..count {
                if block != 2 || key % 4 != 0 {
                    let _ = state.insert(
                        [&[7; 32][..], &key.encode()].concat(),
                        (block * count + key).encode(),
                    );
                }
            }
            state
        })
        .collect()
}

pub(crate) fn genesis_store(count: u32) -> (Scratch, Arc<Store>) {
    genesis_store_at(count, 2)
}

pub(crate) fn genesis_store_at(count: u32, last: u32) -> (Scratch, Arc<Store>) {
    let states = raw_states(count, last);
    let (directory, store, headers, mut authority, _) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
    (directory, store)
}

pub(crate) fn closed(
    states: Vec<BTreeMap<Vec<u8>, Vec<u8>>>,
    bodies: [Vec<OpaqueExtrinsic>; 3],
    format: Option<u16>,
    equal: bool,
    snapshots: &[(Entry, u32)],
    aliases: &[Vec<Vec<String>>],
) -> (Scratch, Arc<Store>, Proven, Vec<u8>) {
    imported(states, bodies, format, equal, snapshots, aliases, true)
}

pub(crate) fn imported(
    states: Vec<BTreeMap<Vec<u8>, Vec<u8>>>,
    bodies: [Vec<OpaqueExtrinsic>; 3],
    format: Option<u16>,
    equal: bool,
    snapshots: &[(Entry, u32)],
    aliases: &[Vec<Vec<String>>],
    close: bool,
) -> (Scratch, Arc<Store>, Proven, Vec<u8>) {
    let parent = states[0][CODE].clone();
    bootstrapped(parent, states, bodies, &Setup { format, equal, snapshots, aliases, close })
}

/// How [`bootstrapped`] declares its chain and imports its blocks.
struct Setup<'input> {
    /// The SS58 format the chain spec declares, where it declares one.
    format: Option<u16>,
    /// Whether a block writes again the values its parent already holds.
    equal: bool,
    /// The entries written as snapshot files, each at its block.
    snapshots: &'input [(Entry, u32)],
    /// The index aliases the chain spec declares.
    aliases: &'input [Vec<Vec<String>>],
    /// Whether the ranges after block 4093 are closed.
    close: bool,
}

/// [`imported`] above a bootstrap block 4092 whose `:code`, `parent`, executes block 4093.
fn bootstrapped<const N: usize>(
    parent: Vec<u8>,
    states: Vec<BTreeMap<Vec<u8>, Vec<u8>>>,
    bodies: [Vec<OpaqueExtrinsic>; N],
    setup: &Setup<'_>,
) -> (Scratch, Arc<Store>, Proven, Vec<u8>) {
    let &Setup { format, equal, snapshots, aliases, close } = setup;
    assert_eq!(states.len(), bodies.len());
    assert_eq!(bodies[0], []);
    // reason: history begins after the bootstrap block, so 4092 bootstraps the state 4093 keeps.
    let mut bootstrap = states[0].clone();
    let _ = bootstrap.insert(CODE.to_vec(), parent);
    let states: Vec<_> = core::iter::once(bootstrap).chain(states).collect();
    let bodies: Vec<_> = core::iter::once(Vec::new()).chain(bodies).collect();
    let headers = shukuzo_test_support::history::headers(
        4092,
        sp_core::H256::zero(),
        states.iter().enumerate().map(|(index, state)| {
            (
                LayoutV1::<BlakeTwo256>::trie_root(state),
                BlakeTwo256::ordered_trie_root(
                    bodies[index].iter().map(Encode::encode).collect(),
                    StateVersion::V1,
                ),
            )
        }),
    );
    let hard_forks: Vec<_> = headers
        .iter()
        .enumerate()
        .map(|(index, header)| spec::fork(index as u64, (header.hash(), header.number)))
        .collect();
    let mut document = spec::document("generated", states[0].clone(), &hard_forks);
    document["properties"] = json!(format.map(|format| json!({"ss58Format": format})));
    document["shukuzo"]["indexAliases"] = json!(aliases);
    let document = serde_json::to_vec(&document).unwrap();
    let chain = Request::new(&document, &executor(), core::num::NonZeroU32::new(32)).unwrap().0;
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        directory.path(),
        chain,
        Vec::new(),
        Some(Pruning::default()),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: pools(),
            budgets: shukuzo_store::Budgets { cache_bytes: 64 << 20, open_files: OPEN_FILES },
        },
        None,
        &RANDOMNESS,
    )
    .unwrap();
    let mut authority = store.authority_set();
    let mut rows = Vec::new();
    for (index, header) in headers.iter().enumerate() {
        let finalized = authority.advance(core::slice::from_ref(header), None).unwrap().unwrap();
        if index == 0 {
            let _ = {
                let _import = store.import_lock().write();
                store.bootstrap(
                    states[0].iter().map(|(key, value)| {
                        Ok(shukuzo_store::Row {
                            child: None,
                            key: key.clone(),
                            value: StorageBytes { hashed: value.len() >= 33, bytes: value.clone() },
                        })
                    }),
                    &finalized,
                    None,
                )
            }
            .unwrap();
            assert_eq!(tests::close(&store), Some(4092..=4092));
        } else {
            let mut writes: BTreeMap<_, _> =
                states[index - 1].keys().map(|key| (key.clone(), None)).collect();
            writes.extend(
                states[index].iter().map(|(key, value)| (key.clone(), Some(value.clone()))),
            );
            if !equal {
                writes.retain(|key, value| value.as_ref() != states[index - 1].get(key));
            }
            // reason: a file range's last block commits once every complete range before it closed.
            if store.chain().is_file_range_end(header.number) {
                while tests::close(&store).is_some() {}
            }
            let _ = {
                let _import = store.import_lock().write();
                store.commit(
                    shukuzo_store::Candidate {
                        changes: Unfinalized::new(
                            header.clone(),
                            writes.into_iter().collect(),
                            Vec::new(),
                            StateVersion::V1,
                            shukuzo_store::Parents::seeded(
                                shukuzo_store::SeedableRandomState::fixed(),
                            ),
                        ),
                        body: bodies[index].encode(),
                        version: StateVersion::V1,
                    },
                    &finalized,
                )
            }
            .unwrap();
            if index == 1 {
                assert_eq!(tests::close(&store), Some(4093..=4093));
            }
        }
        rows.push((header.clone(), store.state().unwrap().merkle().unwrap().clone()));
    }
    if close {
        assert_eq!(tests::close(&store), Some(4094..=4095));
    }
    let proven = shukuzo_store::verify::merkle_values(
        rows,
        authority.head().unwrap(),
        Arc::new(shukuzo_core::memory::Budget::new(512 << 20).unwrap()).charge(0).unwrap(),
    )
    .unwrap();
    for (entry, point) in snapshots {
        let _ = shukuzo_store::close::testing::write_test(
            &store,
            &store,
            &Kind::Storage(file::Storage::Snapshot(entry.clone())),
            &file::Range::Snapshot(*point),
            proven.budget().unwrap(),
        )
        .unwrap();
    }
    (directory, store, proven, document)
}

/// A peer's store over chain `document` bootstrapped at `headers[at]` with `states[at]`,
/// committing the later `states` and `bodies` at their headers and closing what they complete,
/// under the pruning `pruning` states over its chain's extension.
pub(crate) fn peer(
    document: &[u8],
    headers: &[Header],
    states: &[BTreeMap<Vec<u8>, Vec<u8>>],
    bodies: &[Vec<OpaqueExtrinsic>],
    at: usize,
    pruning: impl FnOnce(&shukuzo_store::chain::extension::Extension) -> Pruning,
) -> (Scratch, Arc<Store>) {
    // reason: a store bootstraps at its chain's first configured hard fork; the genesis state,
    // and so the chain, stay those of `document`.
    let mut forked: serde_json::Value = serde_json::from_slice(document).unwrap();
    forked["shukuzo"]["hardForks"]
        .as_array_mut()
        .unwrap()
        .retain(|fork| fork["block"][1].as_u64().unwrap() >= u64::from(headers[at].number));
    let directory = shukuzo_test_utils::directory::scratch();
    let chain = Request::new(
        &serde_json::to_vec(&forked).unwrap(),
        &executor(),
        core::num::NonZeroU32::new(32),
    )
    .unwrap()
    .0;
    let pruning = pruning(chain.extension());
    let store = Store::open(
        directory.path(),
        chain,
        Vec::new(),
        Some(pruning),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: pools(),
            budgets: shukuzo_store::Budgets { cache_bytes: 64 << 20, open_files: OPEN_FILES },
        },
        None,
        &RANDOMNESS,
    )
    .unwrap();
    let mut authority = store.authority_set();
    let finalized = authority.advance(core::slice::from_ref(&headers[at]), None).unwrap().unwrap();
    let _ = {
        let _import = store.import_lock().write();
        store.bootstrap(
            states[at].iter().map(|(key, value)| {
                Ok(shukuzo_store::Row {
                    child: None,
                    key: key.clone(),
                    value: StorageBytes { hashed: value.len() >= 33, bytes: value.clone() },
                })
            }),
            &finalized,
            None,
        )
    }
    .unwrap();
    for index in at + 1..headers.len() {
        let finalized =
            authority.advance(core::slice::from_ref(&headers[index]), None).unwrap().unwrap();
        while close(&store).is_some() {}
        let writes = shukuzo_test_support::history::changes(&states[index - 1], &states[index]);
        let _ = {
            let _import = store.import_lock().write();
            store.commit(
                shukuzo_store::Candidate {
                    changes: Unfinalized::new(
                        headers[index].clone(),
                        writes,
                        Vec::new(),
                        StateVersion::V1,
                        shukuzo_store::Parents::seeded(shukuzo_store::SeedableRandomState::fixed()),
                    ),
                    body: bodies[index].encode(),
                    version: StateVersion::V1,
                },
                &finalized,
            )
        }
        .unwrap();
    }
    while close(&store).is_some() {}
    (directory, store)
}

/// The values of the metric `name` in the nodes of `plan`, one for each partition a node executed.
fn metric(plan: &Arc<dyn ExecutionPlan>, name: &str) -> Vec<usize> {
    let mut values = Vec::new();
    let _ = plan
        .apply(|node| {
            if let Some(metrics) = node.metrics() {
                values.extend(
                    metrics
                        .iter()
                        .filter(|metric| metric.value().name() == name)
                        .map(|metric| metric.value().as_usize()),
                );
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
    values
}

/// The physical plan of `sql` in `session`, and the stream that executes it.
async fn executed(
    session: &Session,
    sql: &str,
) -> (Arc<dyn ExecutionPlan>, datafusion::physical_plan::SendableRecordBatchStream) {
    let (plan, _statement) =
        session.prepare(sql, ParamValues::List(Vec::new()), false).await.unwrap();
    let frame = DataFrame::new(session.state().clone(), plan);
    let context = Arc::new(frame.task_ctx());
    let physical = frame.create_physical_plan().await.unwrap();
    let stream = datafusion::physical_plan::execute_stream(Arc::clone(&physical), context).unwrap();
    (physical, stream)
}

async fn count(context: &SessionContext, sql: &str) -> i64 {
    let batches = context.sql(sql).await.unwrap().collect().await.unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    let column = batches[0].column(0).as_primitive::<Int64Type>();
    assert!(!column.is_null(0));
    column.value(0)
}

#[tokio::test]
async fn uncovered_range_is_refused() {
    let (_directory, store, _, _document) = store(2, None);
    let session = session(&store, 64 << 20).await;
    // reason: the bootstrap block 4092 keeps its state; the block before it is not kept.
    let error = table(
        &statement(&session),
        Entry::Main(Entry::of(&[7; 32]).into_owned()),
        4091..=4095,
        shukuzo_store::schema::raw("suffix", "value"),
    )
    .err()
    .unwrap();
    assert!(
        matches!(error.find_root(), DataFusionError::External(error) if matches!(error.downcast_ref::<shukuzo_store::StoreError>(), Some(error @ shukuzo_store::StoreError::MissingHistory { block: 4091 }) if error.kind() == ErrorKind::Unavailable)),
        "{error}"
    );
    let error = table(
        &statement(&session),
        Entry::Main(Entry::of(&[7; 32]).into_owned()),
        4093..=4096,
        shukuzo_store::schema::raw("suffix", "value"),
    )
    .err()
    .unwrap();
    assert!(
        matches!(error.find_root(), DataFusionError::External(error) if matches!(error.downcast_ref::<shukuzo_store::StoreError>(), Some(error @ shukuzo_store::StoreError::MissingHistory { block: 4096 }) if error.kind() == ErrorKind::Unavailable)),
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn history_stream_owns_core_and_memory() {
    let (_directory, store, _, _document) = store(8192, None);
    let store_owner = Arc::downgrade(&store);
    let session = session(&store, 64 << 20).await;
    let pool = Arc::clone(&session.state().runtime_env().memory_pool);
    let (_, table) = table(
        &statement(&session),
        Entry::Main(Entry::of(&[7; 32]).into_owned()),
        4093..=4095,
        fields(session.tables(), Entry::Main(Entry::of(&[7; 32]).into_owned()), 4093..=4095),
    )
    .unwrap();
    let context = context(&session);
    let _ = context.register_table("rows", Arc::new(table)).unwrap();
    let mut stream =
        context.sql("SELECT * FROM rows").await.unwrap().execute_stream().await.unwrap();
    drop(context);
    drop(session);
    drop(store);
    assert!(store_owner.upgrade().is_none());
    let mut rows = 0;
    while let Some(batch) = stream.next().await {
        rows += batch.unwrap().num_rows();
    }
    assert_eq!(rows, 3 * 8192);
    drop(stream);
    tokio::time::timeout(core::time::Duration::from_secs(5), async {
        while store_owner.upgrade().is_some() || pool.reserved() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(store_owner.upgrade().is_none());
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_stream_stops_producer() {
    use datafusion::physical_plan::streaming::PartitionStream;

    let count = 4;
    let (_directory, store, _, _document) = store(count, None);
    let mut session = session(&store, 2 << 20).await;
    *session.state_mut() = SessionStateBuilder::new_from_existing(session.state().clone())
        .with_config(session.state().config().clone().with_batch_size(1))
        .build();
    let context = context(&session);
    let pool = Arc::clone(&session.state().runtime_env().memory_pool);
    let history = statement(&session).captured();
    let owner = Arc::downgrade(&history);
    let schema = shukuzo_store::schema::raw("key", "value");
    let source = history::HistoryTable {
        outcomes: None,
        inputs: vec![history::Input {
            typed: None,
            read: history::Read::File {
                view: history,
                kind: file::Storage::Changes(Entry::Main(Entry::of(&[7; 32]).into_owned())),
                blocks: 4093..=4095,
                _allocation: None,
            },
        }],
        schema,
        selection: None,
        block_shares: 0,
        pool: Arc::clone(&pool),
    };
    let mut stream = PartitionStream::execute(&source, context.task_ctx());
    drop(source);
    let first = stream.next().await.unwrap().unwrap();
    assert!(first.num_rows() > 0 && first.num_rows() * 3 < 2 * count as usize);
    drop(first);
    tokio::time::timeout(core::time::Duration::from_secs(5), async {
        while pool.reserved() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(owner.upgrade().is_some());
    drop(stream);
    tokio::time::timeout(core::time::Duration::from_secs(5), async {
        while owner.upgrade().is_some() || pool.reserved() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(owner.upgrade().is_none());
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_survives_dropped_query() {
    let count = 16_384;
    let (_directory, store) = genesis_store(count);
    let mut session = session(&store, 256 << 20).await;
    let head = session.head().header().clone();
    let pool = Arc::clone(&session.state().runtime_env().memory_pool);
    let plan = session
        .prepare("SELECT * FROM state", ParamValues::List(Vec::new()), false)
        .await
        .map(|(plan, _)| plan)
        .unwrap();
    let mut stream = DataFrame::new(session.state().clone(), plan).execute_stream().await.unwrap();
    assert!(stream.next().await.unwrap().unwrap().num_rows() > 0);
    drop(stream);
    tokio::time::timeout(core::time::Duration::from_secs(5), async {
        while pool.reserved() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    for (sql, expected) in [
        (
            "SELECT count(*) FROM state WHERE from_block <= 2 AND to_block > 2 AND value IS NOT NULL",
            i64::from(count / 4 * 3 + 1),
        ),
        ("SELECT count(*) FROM storage_diff(0, 2)", i64::from(count)),
        (
            "SELECT count(*) FROM state WHERE genesis_hash NOT IN (SELECT genesis_hash FROM chains)",
            0,
        ),
    ] {
        let batch = rows(&mut session, sql).await;
        assert_eq!(batch.column(0).as_primitive::<Int64Type>().value(0), expected);
        assert_eq!(session.head().header(), &head);
    }
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn history_reads_hold_bounded_native_batches() {
    const POOL: usize = 8 << 20;
    // reason: each snapshot exceeds the pool by one native batch of incompressible 1 KiB
    // values, so reading it whole would exceed the pool.
    let keys = ((POOL + shukuzo_store::import::BATCH_BYTES) >> 10) as u32;
    let mut random = 0x9E37_79B9_7F4A_7C15_u64;
    let state: BTreeMap<_, _> = (0..keys)
        .map(|key| {
            let value: Vec<u8> = (0..128)
                .flat_map(|_| {
                    random ^= random << 13;
                    random ^= random >> 7;
                    random ^= random << 17;
                    random.to_le_bytes()
                })
                .collect();
            ([&[7; 32][..], &key.encode()].concat(), value.encode())
        })
        .chain([(CODE.to_vec(), code(Vec::new()))])
        .collect();
    let (_directory, store, _, _) =
        closed(vec![state; 3], Default::default(), None, true, &[], &[]);
    let entry = Entry::Main(Entry::of(&[7; 32]).into_owned());
    let session = session(&store, POOL).await;
    let (_, table) = table(
        &statement(&session),
        entry.clone(),
        4093..=4095,
        fields(session.tables(), entry, 4093..=4095),
    )
    .unwrap();
    let context = context(&session);
    let _ = context.register_table("rows", Arc::new(table)).unwrap();
    assert_eq!(count(&context, "SELECT count(value) FROM rows").await, 3 * i64::from(keys));
    drop(context);

    let snapshot = store
        .pin(
            &Kind::Storage(file::Storage::Snapshot(Entry::Main(Entry::of(&[7; 32]).into_owned()))),
            4092,
        )
        .unwrap();
    assert!(snapshot.file().bytes() > POOL as u64);
    drop(snapshot);
    let pool = Arc::clone(&session.state().runtime_env().memory_pool);
    let (_, limited_state) =
        crate::state::table(&statement(&session), 4092..=session.head().header().number).unwrap();
    let context = tests::context(&session);
    let _ = context.register_table("state", Arc::new(limited_state)).unwrap();
    let result = context.sql("SELECT count(value) FROM state").await.unwrap().collect().await;
    let error = result.expect_err("raw state reconstruction must fit the query pool");
    let root = error.find_root();
    assert!(matches!(root, DataFusionError::ResourcesExhausted(_)), "{root}");
    assert!(root.to_string().contains(" for state with "), "{root}");
    drop(context);
    drop(session);
    tokio::time::timeout(core::time::Duration::from_secs(5), async {
        while pool.reserved() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(pool.reserved(), 0);

    let session = tests::session(&store, 64 << 20).await;
    let (_, complete_state) =
        crate::state::table(&statement(&session), 4092..=session.head().header().number).unwrap();
    let context = tests::context(&session);
    let _ = context.register_table("state", Arc::new(complete_state)).unwrap();
    assert_eq!(
        count(&context, "SELECT count(*) FROM state WHERE from_block=4092").await,
        i64::from(keys) + 1
    );
}

#[tokio::test]
async fn open_typed_reads_hold_bounded_batches() {
    let code = code(vec![v14::PalletMetadata {
        name: "Wide",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Wide",
            entries: vec![v14::StorageEntryMetadata {
                name: "Items",
                modifier: v14::StorageEntryModifier::Optional,
                ty: v14::StorageEntryType::Plain(meta_type::<Vec<Wide>>()),
                default: Vec::new(),
                docs: Vec::new(),
            }],
        }),
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index: 8,
    }]);
    let key = frame_decode::storage::encode_storage_key_prefix("Wide", "Items").to_vec();
    // reason: one block's decoded rows exceed the pool, so only bounded batches fit it.
    let states: Vec<_> = (0..5_u64)
        .map(|block| {
            let items: Vec<_> = (0..1024).map(|item| Wide::Eight([block + item; 512])).collect();
            BTreeMap::from([(CODE.to_vec(), code.clone()), (key.clone(), items.encode())])
        })
        .collect();
    let (_directory, store, headers, mut authority, _document) =
        runtimes::setup(&states, json!({}), json!({}), 0);
    assert_eq!(close(&store), Some(0..=0));
    for block in 1..states.len() {
        runtimes::append(
            &store,
            &mut authority,
            &headers[block],
            &states[block - 1],
            &states[block],
        );
    }
    // reason: the smaller pool holds only bounded batches; the larger allows several partitions,
    // across which DataFusion would repartition the filtered open rows.
    for bytes in [128 << 20, 256 << 20] {
        let mut session = session(&store, bytes).await;
        let config = session.state().config().clone().with_batch_size(1);
        *session.state_mut().config_mut() = config;
        let counted = rows(
            &mut session,
            "SELECT count(item) FROM (SELECT unnest(value) AS item FROM table_changes('Wide.Items', 1, 4))",
        )
        .await;
        assert_eq!(counted.column(0).as_primitive::<Int64Type>().value(0), 4 * 1024);
    }
}

#[tokio::test]
async fn storage_points_apply_writes_and_tombstones() {
    let (_directory, store, _, _document) =
        closed(write_states(), [const { Vec::new() }; 3], None, true, &[], &[]);
    let session = session(&store, 64 << 20).await;
    let context = context(&session);
    for (block, expected) in [
        (4093, vec![(0_u32, 11_u32), (1, 21), (2, 31), (3, 41)]),
        (4094, vec![(0, 12), (1, 21), (2, 32), (3, 41)]),
        (4095, vec![(1, 21), (2, 33), (3, 41)]),
    ] {
        let plan = history::point(
            &statement(&session),
            Entry::Main(Entry::of(&[7; 32]).into_owned()),
            block,
            None,
            None,
            None,
        )
        .unwrap();
        let table = ViewTable::new(plan, None);
        let _ = context.deregister_table("point").unwrap();
        let _ = context.register_table("point", Arc::new(table)).unwrap();
        let batch = collected(
            &context,
            "SELECT encode(key, 'hex'), block, hashed, encode(value, 'hex') FROM point ORDER BY key",
        )
        .await;
        let expected: Vec<_> = expected
            .into_iter()
            .map(|(key, value)| {
                (
                    hex::encode([&[7; 32][..], &key.encode()].concat()),
                    block,
                    Some(false),
                    Some(hex::encode(value.encode())),
                )
            })
            .collect();
        assert_eq!(storage_rows(&batch), expected, "point at {block}");
    }
}

/// An entry the store keeps from its first kept block on reads absent before its first
/// file through SQL, as the store's point read answers it there.
#[tokio::test]
async fn an_entry_before_its_first_file_reads_absent() {
    use sc_client_api::StateBackend as _;
    use sc_client_api::backend::Backend as _;
    let code = code(Vec::new());
    let later = [9; 32];
    let states: Vec<BTreeMap<Vec<u8>, Vec<u8>>> = (0..3_u32)
        .map(|block| {
            let mut state = BTreeMap::from([(CODE.to_vec(), code.clone())]);
            if block == 2 {
                let _ = state.insert([&later[..], &1_u32.encode()].concat(), 7_u32.encode());
            }
            state
        })
        .collect();
    let (_directory, store, _, _document) =
        closed(states, Default::default(), None, true, &[], &[]);
    let session = session(&store, 64 << 20).await;
    let context = context(&session);
    let entry = Entry::Main(Entry::of(&later).into_owned());
    let key = [&later[..], &1_u32.encode()].concat();
    let captured = store
        .history(
            session.head(),
            &[shukuzo_store::import::Requested {
                entries: Some(BTreeSet::from([entry.clone()])),
                blocks: 4093..=4095,
            }],
            None,
        )
        .unwrap();
    let expected = 4093..=4095;
    assert_eq!(captured.kept(&entry, 4093..=4095).unwrap(), [expected]);
    for (block, expected) in [(4093, 0), (4094, 0), (4095, 1)] {
        let plan =
            history::point(&statement(&session), entry.clone(), block, None, None, None).unwrap();
        let _ = context.deregister_table("point").unwrap();
        let _ = context.register_table("point", Arc::new(ViewTable::new(plan, None))).unwrap();
        assert_eq!(count(&context, "SELECT count(*) FROM point").await, expected, "{block}");
        let (row, _) = store.require_point(session.head(), &entry, block).unwrap().row(
            &key,
            shukuzo_store::availability::Provenance::Reported,
            &mut shukuzo_core::memory::Charge::default(),
        );
        let row = row.unwrap();
        assert_eq!(row.is_some(), expected == 1, "{block}");
        let hash = store
            .finalized(Some(&sp_runtime::generic::BlockId::Number(block)))
            .unwrap()
            .unwrap()
            .hash();
        let state =
            store.state_at(hash, sc_client_api::backend::TrieCacheContext::Untrusted).unwrap();
        assert_eq!(
            row.map(|row| file::storage(row.payload()).unwrap().unwrap().bytes.to_vec()),
            state.storage(&key).unwrap()
        );
        assert_eq!(
            captured
                .point_row(
                    &entry,
                    block,
                    &key,
                    shukuzo_store::availability::Provenance::Applied,
                    &mut shukuzo_core::memory::Charge::default()
                )
                .0
                .unwrap()
                .is_some(),
            expected == 1
        );
    }
}

#[tokio::test]
async fn ss58_display_uses_selected_prefix_and_preserves_account_bytes() {
    use sp_core::crypto::{AccountId32, Ss58Codec as _};
    for format in [0, 42, 1000, 16383] {
        let (_directory, store, _, _document) = store(2, Some(format));
        let session = session(&store, 64 << 20).await;
        let context = context(&session);
        let accounts: arrow::array::ArrayRef =
            Arc::new(BinaryArray::from(vec![Some(&[255; 32][..]), None]));
        let _ = context
            .register_batch(
                "accounts",
                RecordBatch::try_from_iter([("account", accounts)]).unwrap(),
            )
            .unwrap();
        let batches = context.sql("SELECT account, ss58(account) AS address, from_ss58(ss58(account)) AS decoded, encode(account, 'hex') AS hex FROM accounts").await.unwrap().collect().await.unwrap();
        let batch = &batches[0];
        let address = batch.column(1).as_string::<i32>().value(0);
        let (account, actual) = AccountId32::from_ss58check_with_version(address).unwrap();
        assert_eq!(u16::from(actual), format);
        assert_eq!(AsRef::<[u8]>::as_ref(&account), &[255; 32]);
        assert_eq!(batch.column(0).as_binary::<i32>().value(0), &[255; 32]);
        assert_eq!(batch.column(2).as_fixed_size_binary().value(0), &[255; 32]);
        assert_eq!(batch.column(3).as_string::<i32>().value(0), "ff".repeat(32));
        for column in batch.columns() {
            assert!(column.is_null(1));
        }
        let address = AccountId32::new([255; 32]).to_ss58check_with_version(0_u16.into());
        assert_eq!(
            count(
                &context,
                &format!("SELECT count(*) FROM accounts WHERE account = from_ss58('{address}')")
            )
            .await,
            1
        );
    }
    let (_directory, store, _, _document) = store(2, None);
    let session = session(&store, 64 << 20).await;
    let context = context(&session);
    let address = AccountId32::new([255; 32]).to_ss58check_with_version(0_u16.into());
    assert_eq!(count(&context, &format!("SELECT count(from_ss58('{address}'))")).await, 1);
    let error =
        match context.sql(&format!("SELECT ss58(decode('{}', 'hex'))", "ff".repeat(32))).await {
            Ok(frame) => frame.collect().await.unwrap_err(),
            Err(error) => error,
        };
    assert!(shukuzo_core::error::report(&error).contains("properties.ss58Format"), "{error}");
    for invalid in [
        "not an address".into(),
        "a".repeat(51),
        AccountId32::new([255; 32]).to_ss58check_with_version(46_u16.into()),
    ] {
        let error = match context.sql(&format!("SELECT from_ss58('{invalid}')")).await {
            Ok(frame) => frame.collect().await.unwrap_err(),
            Err(error) => error,
        };
        assert!(shukuzo_core::error::report(&error).contains("from_ss58"), "{error}");
    }
}

#[tokio::test]
async fn history_keeps_writes_at_snapshot_point() {
    let entry = Entry::Main(Entry::of(&[7; 32]).into_owned());
    let (_directory, store, _proven, _document) = closed(
        write_states(),
        [const { Vec::new() }; 3],
        None,
        true,
        &[(entry.clone(), 4095)],
        &[],
    );
    let session = session(&store, 64 << 20).await;
    let (_, table) = table(
        &statement(&session),
        entry.clone(),
        4095..=4095,
        fields(session.tables(), entry, 4095..=4095),
    )
    .unwrap();
    let context = context(&session);
    let _ = context.register_table("rows", Arc::new(table)).unwrap();
    let batch = collected(
        &context,
        "SELECT encode(suffix, 'hex'), block, hashed, encode(value, 'hex') FROM rows ORDER BY suffix",
    )
    .await;
    let expected: Vec<_> = [(0_u32, None), (1, Some(21_u32)), (2, Some(33)), (3, Some(41))]
        .into_iter()
        .map(|(key, value)| {
            (
                hex::encode(key.encode()),
                4095,
                value.map(|_| false),
                value.map(|value| hex::encode(value.encode())),
            )
        })
        .collect();
    assert_eq!(storage_rows(&batch), expected);
}

#[tokio::test]
async fn typed_points_preserve_values() {
    let code = code(vec![v14::PalletMetadata {
        name: "Shapes",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Shapes",
            entries: vec![
                v14::StorageEntryMetadata {
                    name: "Optional",
                    modifier: v14::StorageEntryModifier::Optional,
                    ty: v14::StorageEntryType::Plain(meta_type::<Option<u32>>()),
                    default: None::<u32>.encode(),
                    docs: Vec::new(),
                },
                v14::StorageEntryMetadata {
                    name: "Recursive",
                    modifier: v14::StorageEntryModifier::Optional,
                    ty: v14::StorageEntryType::Plain(meta_type::<Tree>()),
                    default: Tree::Leaf(0).encode(),
                    docs: Vec::new(),
                },
                v14::StorageEntryMetadata {
                    name: "Map",
                    modifier: v14::StorageEntryModifier::Optional,
                    ty: v14::StorageEntryType::Map {
                        hashers: vec![v14::StorageHasher::Identity],
                        key: meta_type::<u32>(),
                        value: meta_type::<Option<u32>>(),
                    },
                    default: None::<u32>.encode(),
                    docs: Vec::new(),
                },
                v14::StorageEntryMetadata {
                    name: "Vectors",
                    modifier: v14::StorageEntryModifier::Optional,
                    ty: v14::StorageEntryType::Map {
                        hashers: vec![v14::StorageHasher::Identity],
                        key: meta_type::<u32>(),
                        value: meta_type::<Vec<Option<u32>>>(),
                    },
                    default: Vec::<Option<u32>>::new().encode(),
                    docs: Vec::new(),
                },
                v14::StorageEntryMetadata {
                    name: "NullableVectors",
                    modifier: v14::StorageEntryModifier::Optional,
                    ty: v14::StorageEntryType::Map {
                        hashers: vec![v14::StorageHasher::Identity],
                        key: meta_type::<Option<u32>>(),
                        value: meta_type::<Vec<Option<u32>>>(),
                    },
                    default: Vec::<Option<u32>>::new().encode(),
                    docs: Vec::new(),
                },
                v14::StorageEntryMetadata {
                    name: "Nested",
                    modifier: v14::StorageEntryModifier::Optional,
                    ty: v14::StorageEntryType::Plain(meta_type::<Vec<Vec<Option<u32>>>>()),
                    default: Vec::<Vec<Option<u32>>>::new().encode(),
                    docs: Vec::new(),
                },
                v14::StorageEntryMetadata {
                    name: "Trees",
                    modifier: v14::StorageEntryModifier::Optional,
                    ty: v14::StorageEntryType::Plain(meta_type::<Vec<Tree>>()),
                    default: Vec::<Tree>::new().encode(),
                    docs: Vec::new(),
                },
                v14::StorageEntryMetadata {
                    name: "RecursiveKeys",
                    modifier: v14::StorageEntryModifier::Optional,
                    ty: v14::StorageEntryType::Map {
                        hashers: vec![v14::StorageHasher::Identity],
                        key: meta_type::<Tree>(),
                        value: meta_type::<Tree>(),
                    },
                    default: Tree::Leaf(0).encode(),
                    docs: Vec::new(),
                },
            ],
        }),
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index: 0,
    }]);
    let prefix =
        |name: &str| frame_decode::storage::encode_storage_key_prefix("Shapes", name).to_vec();
    let optional = prefix("Optional");
    let recursive = prefix("Recursive");
    let map = prefix("Map");
    let vectors = prefix("Vectors");
    let nullable_vectors = prefix("NullableVectors");
    let nested = prefix("Nested");
    let trees = prefix("Trees");
    let recursive_keys = prefix("RecursiveKeys");
    let states = (0_u32..3)
        .map(|block| {
            let mut state = BTreeMap::from([(CODE.to_vec(), code.clone())]);
            if block < 2 {
                let _ = state
                    .insert(optional.clone(), if block == 0 { Some(7_u32) } else { None }.encode());
            }
            let _ = state.insert(
                recursive.clone(),
                match block {
                    0 => Tree::Next(Box::new(Tree::Leaf(11))),
                    1 => Tree::Leaf(15),
                    _ => Tree::Next(Box::new(Tree::Next(Box::new(Tree::Leaf(21))))),
                }
                .encode(),
            );
            let _ = state.insert(
                [map.as_slice(), &0_u32.encode()].concat(),
                if block == 1 { None } else { Some(block) }.encode(),
            );
            if block != 1 {
                let _ =
                    state.insert([map.as_slice(), &1_u32.encode()].concat(), None::<u32>.encode());
            }
            let values = match block {
                0 => vec![Some(7_u32), None, Some(3)],
                1 => Vec::new(),
                _ => vec![Some(9), None],
            };
            let _ = state.insert([vectors.as_slice(), &0_u32.encode()].concat(), values.encode());
            if block < 2 {
                let _ = state.insert(
                    [vectors.as_slice(), &1_u32.encode()].concat(),
                    if block == 0 { vec![None::<u32>] } else { Vec::new() }.encode(),
                );
            }
            let _ = state.insert(
                [nullable_vectors.as_slice(), &None::<u32>.encode()].concat(),
                if block == 0 { vec![Some(10_u32)] } else { Vec::new() }.encode(),
            );
            if block == 0 {
                let _ = state.insert(
                    [nullable_vectors.as_slice(), &Some(7_u32).encode()].concat(),
                    vec![Some(7_u32)].encode(),
                );
            }
            let _ = state.insert(
                [nullable_vectors.as_slice(), &Some(8_u32).encode()].concat(),
                if block == 0 { vec![Some(8_u32)] } else { vec![Some(18_u32), Some(19)] }.encode(),
            );
            let _ =
                state.insert(nested.clone(), vec![vec![None, Some(block)], Vec::new()].encode());
            let _ = state.insert(
                trees.clone(),
                vec![
                    Tree::Next(Box::new(Tree::Leaf(block))),
                    Tree::Next(Box::new(Tree::Leaf(block + 10))),
                ]
                .encode(),
            );
            let _ = state.insert(
                [recursive_keys.as_slice(), &Tree::Next(Box::new(Tree::Leaf(1))).encode()].concat(),
                Tree::Next(Box::new(Tree::Leaf(10 + block.min(1)))).encode(),
            );
            if block < 2 {
                let _ = state.insert(
                    [recursive_keys.as_slice(), &Tree::Next(Box::new(Tree::Leaf(2))).encode()]
                        .concat(),
                    Tree::Next(Box::new(Tree::Leaf(20 + block))).encode(),
                );
            }
            state
        })
        .collect();
    let (_directory, store, _, _document) = closed(
        states,
        Default::default(),
        None,
        false,
        &[(Entry::Main(Entry::of(&recursive_keys).into_owned()), 4094)],
        &[],
    );
    let session = session(&store, 64 << 20).await;
    let context = context(&session);
    for (block, rows, nulls) in [(4093, 1, 0), (4094, 1, 1), (4095, 0, 0)] {
        let (_, table) =
            typed_point(&session, Entry::Main(Entry::of(&optional).into_owned()), block)
                .await
                .unwrap();
        let _ = context.deregister_table("point").unwrap();
        let _ = context.register_table("point", Arc::new(table)).unwrap();
        assert_eq!(count(&context, "SELECT count(*) FROM point").await, rows);
        assert_eq!(count(&context, "SELECT count(*) FROM point WHERE value IS NULL").await, nulls);
    }
    let (_, table) =
        typed_point(&session, Entry::Main(Entry::of(&map).into_owned()), 4095).await.unwrap();
    let _ = context.register_table("map", Arc::new(table)).unwrap();
    let batches = context
        .sql("SELECT key_0, value FROM map ORDER BY key_0")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let batch = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
    assert_eq!(batch.column(0).as_primitive::<UInt32Type>().values(), &[0, 1]);
    assert_eq!(
        batch.column(1).as_primitive::<UInt32Type>().iter().collect::<Vec<_>>(),
        vec![Some(2), None]
    );
    let (_, latest) =
        typed_point(&session, Entry::Main(Entry::of(&nullable_vectors).into_owned()), 4095)
            .await
            .unwrap();
    let _ = context.register_table("nullable_latest", Arc::new(latest)).unwrap();
    let rows =
        collected(&context, "SELECT key_0, block, value FROM nullable_latest ORDER BY key_0").await;
    assert_eq!(rows.num_rows(), 2);
    assert_eq!(
        rows.column(0).as_primitive::<UInt32Type>(),
        &arrow::array::UInt32Array::from(vec![Some(8), None])
    );
    assert_eq!(rows.column(1).as_primitive::<UInt32Type>().values(), &[4094, 4094]);
    let values = rows.column(2).as_list::<i32>();
    assert_eq!(values.value_length(0), 2);
    assert_eq!(values.value_length(1), 0);
    assert_eq!(values.null_count(), 0);
    let identity = shukuzo_store::runtime::Code::new(&code, &executor())
        .unwrap()
        .metadata()
        .unwrap()
        .identity();
    let (_, plan) = history::read(
        &statement(&session),
        Entry::Main(Entry::of(&recursive).into_owned()),
        4093..=4095,
        0,
        &Relation::Typed(fields(
            session.tables(),
            Entry::Main(Entry::of(&recursive).into_owned()),
            4093..=4095,
        )),
        None,
    )
    .unwrap();
    let _ =
        context.register_table("recursive_history", Arc::new(ViewTable::new(plan, None))).unwrap();
    let rows = collected(&context, "SELECT value FROM recursive_history ORDER BY block").await;
    assert_eq!(
        opaque(rows.column(0)),
        [
            Tree::Next(Box::new(Tree::Leaf(11))),
            Tree::Leaf(15),
            Tree::Next(Box::new(Tree::Next(Box::new(Tree::Leaf(21))))),
        ]
        .map(|tree| (tree.encode(), identity))
    );
    let (_, last) =
        typed_point(&session, Entry::Main(Entry::of(&recursive).into_owned()), 4095).await.unwrap();
    let _ = context.register_table("recursive_last", Arc::new(last)).unwrap();
    let rows = collected(&context, "SELECT value FROM recursive_last").await;
    assert_eq!(
        opaque(rows.column(0)),
        [(Tree::Next(Box::new(Tree::Next(Box::new(Tree::Leaf(21))))).encode(), identity)]
    );
    for (block, rows, empty) in [(4093, 2, 0), (4094, 2, 2), (4095, 1, 0)] {
        let (_, table) =
            typed_point(&session, Entry::Main(Entry::of(&vectors).into_owned()), block)
                .await
                .unwrap();
        let _ = context.deregister_table("vectors").unwrap();
        let _ = context.register_table("vectors", Arc::new(table)).unwrap();
        assert_eq!(count(&context, "SELECT count(*) FROM vectors").await, rows);
        assert_eq!(
            count(&context, "SELECT count(*) FROM vectors WHERE array_length(value) = 0").await,
            empty
        );
        assert_eq!(count(&context, "SELECT count(*) FROM vectors WHERE value IS NULL").await, 0);
        assert_eq!(count(&context, "SELECT count(*) FROM vectors WHERE hashed IS NULL").await, 0);
    }
    let (_, history) = tests::table(
        &statement(&session),
        Entry::Main(Entry::of(&vectors).into_owned()),
        4093..=4095,
        fields(session.tables(), Entry::Main(Entry::of(&vectors).into_owned()), 4093..=4095),
    )
    .unwrap();
    let _ = context.register_table("vector_history", Arc::new(history)).unwrap();
    assert_eq!(count(&context, "SELECT count(*) FROM vector_history").await, 6);
    assert_eq!(count(&context, "SELECT count(*) FROM vector_history WHERE hashed IS NULL AND key_0 = 1 AND block = 4095 AND value IS NULL").await, 1);
    assert_eq!(
        count(
            &context,
            "SELECT count(*) FROM vectors WHERE key_0 = 0 AND get_field(get_field(get_field(value[1], 'variants'), 'Some'), '_0') = 9"
        )
        .await,
        1
    );
    let (_, table) =
        typed_point(&session, Entry::Main(Entry::of(&nested).into_owned()), 4095).await.unwrap();
    let _ = context.register_table("nested", Arc::new(table)).unwrap();
    assert_eq!(
        count(&context, "SELECT count(*) FROM nested WHERE array_length(value[2]) = 0").await,
        1
    );
    assert_eq!(count(&context, "SELECT count(*) FROM nested WHERE get_field(value[1][1], 'tag') = 0 AND get_field(value[1][2], 'tag') = 1 AND get_field(get_field(get_field(value[1][2], 'variants'), 'Some'), '_0') = 2").await, 1);
    let (_, table) =
        typed_point(&session, Entry::Main(Entry::of(&trees).into_owned()), 4095).await.unwrap();
    let _ = context.register_table("trees", Arc::new(table)).unwrap();
    let rows = collected(&context, "SELECT unnest(value) AS value FROM trees").await;
    assert_eq!(
        opaque(rows.column(0)),
        [Tree::Next(Box::new(Tree::Leaf(2))), Tree::Next(Box::new(Tree::Leaf(12))),]
            .map(|tree| (tree.encode(), identity))
    );
    for (block, expected) in [(4095, vec![(1, 11)]), (4094, vec![(1, 11), (2, 21)])] {
        let (_, point) =
            typed_point(&session, Entry::Main(Entry::of(&recursive_keys).into_owned()), block)
                .await
                .unwrap();
        let _ = context.deregister_table("recursive_keys").unwrap();
        let _ = context.register_table("recursive_keys", Arc::new(point)).unwrap();
        let rows = collected(&context, "SELECT key_0, value FROM recursive_keys").await;
        let mut pairs: Vec<_> =
            opaque(rows.column(0)).into_iter().zip(opaque(rows.column(1))).collect();
        pairs.sort();
        assert_eq!(
            pairs,
            expected
                .into_iter()
                .map(|(key, value)| (
                    (Tree::Next(Box::new(Tree::Leaf(key))).encode(), identity),
                    (Tree::Next(Box::new(Tree::Leaf(value))).encode(), identity),
                ))
                .collect::<Vec<_>>(),
            "{block}"
        );
    }
}

/// Plans `sql` in `context` and collects its rows in the plan's schema.
async fn collected(context: &SessionContext, sql: &str) -> RecordBatch {
    let frame = context.sql(sql).await.unwrap();
    let schema = Arc::new(frame.schema().as_arrow().clone());
    let batches = frame.collect().await.unwrap();
    arrow::compute::concat_batches(&schema, &batches).unwrap()
}

/// The SCALE bytes and metadata identity of each row of a recursive type's opaque values.
fn opaque(column: &dyn Array) -> Vec<(Vec<u8>, [u8; 32])> {
    let value = column.as_struct();
    assert_eq!(value.num_columns(), 2);
    let encoded = arrow::compute::cast(
        value.column_by_name("encoded").unwrap(),
        &arrow::datatypes::DataType::Binary,
    )
    .unwrap();
    let identities = value.column_by_name("metadata_identity").unwrap().as_fixed_size_binary();
    (0..value.len())
        .map(|row| {
            (
                encoded.as_binary::<i32>().value(row).to_vec(),
                identities.value(row).try_into().unwrap(),
            )
        })
        .collect()
}

#[tokio::test]
async fn typed_extremes_survive_native_sql() {
    #[derive(scale_info::TypeInfo)]
    enum Variant {
        Value(u16),
    }
    let Variant::Value(_value) = Variant::Value(7);
    let prefix =
        |name: &str| frame_decode::storage::encode_storage_key_prefix("Exact", name).to_vec();
    let amounts = prefix("Amounts");
    let choices = prefix("Choices");
    for variants in [128_u32, 129, 256] {
        let mut metadata = v14::RuntimeMetadataV14::new(
            vec![v14::PalletMetadata {
                name: "Exact",
                storage: Some(v14::PalletStorageMetadata {
                    prefix: "Exact",
                    entries: vec![
                        v14::StorageEntryMetadata {
                            name: "Amounts",
                            modifier: v14::StorageEntryModifier::Optional,
                            ty: v14::StorageEntryType::Map {
                                hashers: vec![v14::StorageHasher::Identity],
                                key: meta_type::<u32>(),
                                value: meta_type::<(i128, u128)>(),
                            },
                            default: (0_i128, 0_u128).encode(),
                            docs: Vec::new(),
                        },
                        v14::StorageEntryMetadata {
                            name: "Choices",
                            modifier: v14::StorageEntryModifier::Optional,
                            ty: v14::StorageEntryType::Map {
                                hashers: vec![v14::StorageHasher::Identity],
                                key: meta_type::<u32>(),
                                value: meta_type::<Option<Option<Variant>>>(),
                            },
                            default: vec![0],
                            docs: Vec::new(),
                        },
                    ],
                }),
                calls: None,
                event: None,
                constants: Vec::new(),
                error: None,
                index: 0,
            }],
            v14::ExtrinsicMetadata {
                ty: meta_type::<UncheckedExtrinsic<(), (), (), ()>>(),
                version: 4,
                signed_extensions: Vec::new(),
            },
            meta_type::<()>(),
        );
        let variant = metadata
            .types
            .types
            .iter_mut()
            .find(|ty| ty.ty.path.ident().as_deref() == Some("Variant"))
            .unwrap();
        let TypeDef::Variant(declaration) = &mut variant.ty.type_def else {
            panic!("variant declaration")
        };
        let fields = declaration.variants[0].fields.clone();
        declaration.variants = (0..variants)
            .rev()
            .map(|tag| scale_info::Variant {
                name: format!("V{tag}"),
                fields: if tag % 3 == 0 { Vec::new() } else { fields.clone() },
                index: tag as u8,
                docs: Vec::new(),
            })
            .collect();
        let code = metadata_code(1, 1, metadata.into());
        let mut state = BTreeMap::from([(CODE.to_vec(), code)]);
        for (key, value) in [(0_u32, (i128::MIN, u128::MAX)), (1, (i128::MAX, 0))] {
            let _ = state.insert([amounts.as_slice(), &key.encode()].concat(), value.encode());
        }
        for tag in 0..variants {
            let mut value = vec![1, 1, tag as u8];
            if tag % 3 != 0 {
                value.extend((tag as u16).encode());
            }
            let _ = state.insert([choices.as_slice(), &tag.encode()].concat(), value);
        }
        let _ = state.insert([choices.as_slice(), &variants.encode()].concat(), vec![0]);
        let _ = state.insert([choices.as_slice(), &(variants + 1).encode()].concat(), vec![1, 0]);
        let (_directory, store, _, _document) = closed(
            vec![state.clone(), state.clone(), state],
            Default::default(),
            None,
            true,
            &[],
            &[],
        );
        let session = session(&store, 64 << 20).await;
        let context = context(&session);
        let (_, table) = typed_point(&session, Entry::Main(Entry::of(&amounts).into_owned()), 4095)
            .await
            .unwrap();
        let schema = datafusion::catalog::TableProvider::schema(&table);
        let _ = context.register_table("amounts", Arc::new(table)).unwrap();
        for (predicate, expected) in [
            ("value._1 = 340282366920938463463374607431768211455", 1),
            ("value._1 = 340282366920938463463374607431768211456", 0),
            ("value._0 = -170141183460469231731687303715884105728", 1),
            ("value._0 = 170141183460469231731687303715884105727", 1),
        ] {
            assert_eq!(
                count(&context, &format!("SELECT count(*) FROM amounts WHERE {predicate}")).await,
                expected,
                "{predicate}"
            );
        }
        let prepared = context.sql("SELECT SUM(value._0) AS signed, MAX(value._1) AS unsigned FROM amounts WHERE key_0 >= $1").await.unwrap();
        for (key, signed, unsigned) in [
            (0_u32, i256::MINUS_ONE, i256::from_parts(u128::MAX, 0)),
            (1, i256::from_i128(i128::MAX), i256::ZERO),
        ] {
            let batches = prepared
                .clone()
                .with_param_values(vec![ScalarValue::UInt32(Some(key))])
                .unwrap()
                .collect()
                .await
                .unwrap();
            assert_eq!(batches[0].column(0).as_primitive::<Decimal256Type>().value(0), signed);
            assert_eq!(batches[0].column(1).as_primitive::<Decimal256Type>().value(0), unsigned);
        }
        let batches = context
            .sql("SELECT value FROM amounts ORDER BY key_0")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(batches[0].schema().field(0), schema.field_with_name("value").unwrap());
        let (_, table) = typed_point(&session, Entry::Main(Entry::of(&choices).into_owned()), 4095)
            .await
            .unwrap();
        let _ = context.register_table("choices", Arc::new(table)).unwrap();
        assert_eq!(count(&context, "SELECT count(*) FROM choices").await, i64::from(variants + 2));
        assert_eq!(count(&context, "SELECT count(*) FROM choices WHERE value IS NULL").await, 1);
        assert_eq!(count(&context, "SELECT count(*) FROM choices WHERE value.tag = 0").await, 1);
        let batches = context.sql("SELECT value.variants.\"Some\"._0.tag AS tag FROM choices WHERE value.tag = 1 ORDER BY key_0").await.unwrap().collect().await.unwrap();
        let tags: Vec<_> = batches
            .iter()
            .flat_map(|batch| batch.column(0).as_primitive::<UInt8Type>().values().iter().copied())
            .collect();
        assert_eq!(tags, (0..variants).map(|tag| tag as u8).collect::<Vec<_>>());
        assert_eq!(count(&context, "SELECT count(*) FROM choices WHERE value.variants.\"Some\"._0.variants.\"V0\" = true").await, 1);
        let (_, table) = tests::table(
            &statement(&session),
            Entry::Main(Entry::of(&choices).into_owned()),
            4093..=4095,
            tests::fields(
                session.tables(),
                Entry::Main(Entry::of(&choices).into_owned()),
                4093..=4095,
            ),
        )
        .unwrap();
        let _ = context.register_table("choice_history", Arc::new(table)).unwrap();
        assert_eq!(
            count(&context, "SELECT count(*) FROM choice_history").await,
            i64::from(3 * (variants + 2))
        );
    }
}

async fn typed_point(
    session: &Session,
    entry: Entry,
    block: u32,
) -> datafusion::common::Result<(core::ops::RangeInclusive<u32>, ViewTable)> {
    let storage = {
        let source = session
            .tables()
            .store
            .code_at(&session.tables().head, sp_core::traits::CallContext::Offchain)
            .unwrap();
        let metadata = source.code().metadata().unwrap();
        session.tables().store.storage(&metadata, &entry).unwrap().unwrap()
    };
    let plan = history::point(&statement(session), entry, block, Some(storage), None, None)?;
    let view = ViewTable::new(plan, None);
    Ok((block..=block, view))
}

mod native;

const DIFF_KEYS: u32 = 32;
const DIFF_VALUE_BYTES: usize = 8 << 10;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_diff_replacements_fit_the_retained_working_set() {
    let states = (0..3_u8)
        .map(|block| {
            let mut state = BTreeMap::from([(CODE.to_vec(), code(Vec::new()))]);
            if block > 0 {
                for key in 0..DIFF_KEYS {
                    let _ = state.insert(
                        [&[7; 32][..], &key.encode()].concat(),
                        vec![block; DIFF_VALUE_BYTES],
                    );
                }
            }
            state
        })
        .collect();
    let (directory, store, _, _) =
        imported(states, Default::default(), None, true, &[], &[], false);
    let payload_bytes = usize::try_from(DIFF_KEYS).unwrap() * DIFF_VALUE_BYTES;
    // reason: one version of each value plus workspace fits; two versions cannot fit.
    let batches = bounded_diff(&store, payload_bytes * 25 / 16).await.unwrap();
    assert_eq!(batches[0].column(0).as_primitive::<Int64Type>().value(0), i64::from(DIFF_KEYS));
    drop(Arc::into_inner(store).unwrap());
    drop(directory);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closed_diff_predecessors_are_charged_to_the_query_pool() {
    let states = (0..3_u8)
        .map(|block| {
            let mut state = BTreeMap::from([(CODE.to_vec(), code(Vec::new()))]);
            for key in 0..DIFF_KEYS {
                let _ = state.insert(
                    [&[7; 32][..], &key.encode()].concat(),
                    vec![block + 1; DIFF_VALUE_BYTES],
                );
            }
            state
        })
        .collect();
    let (directory, store, _, _) = closed(states, Default::default(), None, true, &[], &[]);
    let payload_bytes = usize::try_from(DIFF_KEYS).unwrap() * DIFF_VALUE_BYTES;
    let error = bounded_diff(&store, payload_bytes * 25 / 16).await.unwrap_err();
    assert!(matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)), "{error}");
    let batches = bounded_diff(&store, payload_bytes * 8).await.unwrap();
    assert_eq!(batches[0].column(0).as_primitive::<Int64Type>().value(0), i64::from(DIFF_KEYS));
    drop(Arc::into_inner(store).unwrap());
    drop(directory);
}

async fn bounded_diff(
    store: &Arc<Store>,
    limit: usize,
) -> datafusion::common::Result<Vec<RecordBatch>> {
    let mut session = session(store, limit).await;
    *session.state_mut() = SessionStateBuilder::new_from_existing(session.state().clone())
        .with_config(session.state().config().clone().with_batch_size(1))
        .build();
    let pool = Arc::clone(&session.state().runtime_env().memory_pool);
    let plan = session
        .prepare(
            "SELECT count(*) FROM storage_diff(4093, 4095)",
            ParamValues::List(Vec::new()),
            false,
        )
        .await
        .map(|(plan, _)| plan)
        .unwrap();
    let result = DataFrame::new(session.state().clone(), plan).collect().await;
    drop(session);
    tokio::time::timeout(core::time::Duration::from_secs(5), async {
        while Arc::strong_count(store) != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(pool.reserved(), 0);
    result
}

#[test]
fn slices_of_one_raw_history_batch_keep_one_reservation() {
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 << 10));
    let memory = Arc::new(MemoryConsumer::new("history slices").register(&pool));
    let fields = crate::table::views(&shukuzo_store::schema::raw("key", "value"));
    let payload = [&[1][..], &64_u32.to_le_bytes(), &[7; 64]].concat();
    let rows = [2, 3].map(|block| file::Row::new(&[], block, &payload, usize::MAX).unwrap());
    let stored = versions(&Entry::Child(Box::default()), &rows);
    let mut reader = history::decode::versions(
        &stored,
        &Entry::Child(Box::default()),
        None,
        history::decode::Decoding {
            fields: &fields,
            value_paths: None,
            decoded: crate::table::charge(memory).unwrap(),
            batch_size: core::num::NonZeroUsize::MIN,
            empty: history::decode::Emptiness::Kept,
        },
    )
    .unwrap();
    let first = reader.next().unwrap().unwrap();
    let bytes = pool.reserved();
    assert!(bytes >= 128);
    let second = reader.next().unwrap().unwrap();
    assert!(reader.next().is_none());
    drop(reader);
    assert_eq!(pool.reserved(), bytes);
    assert_eq!(first.column(1).as_primitive::<UInt32Type>().value(0), 2);
    assert_eq!(second.column(1).as_primitive::<UInt32Type>().value(0), 3);
    let value = second.column(3).as_binary_view().data_buffers()[0].clone();
    drop((first, second));
    // reason: each allocation keeps its own share; the kept buffer stays charged until it drops.
    assert_eq!(pool.reserved(), value.capacity());
    assert!(value.as_slice().contains(&7));
    drop(value);
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn typed_output_releases_finished_decoder_workspace() {
    const POOL: usize = 4 << 20;
    let mut registry = scale_info::Registry::new();
    let value_id = registry.register_type(&meta_type::<Vec<Wide>>()).id;
    let metadata = shukuzo_test_support::runtime::registry_metadata(registry.into());
    let metadata = shukuzo_store::runtime::Metadata::new(&metadata.encode()).unwrap();
    let storage = Arc::new(
        shukuzo_store::schema::Storage::new(
            (metadata.identity(), Arc::clone(metadata.original())),
            &frame_decode::storage::StorageInfo {
                keys: Vec::new().into(),
                value_id,
                default_value: None,
                use_old_v9_storage_hashers: false,
            },
        )
        .unwrap(),
    );
    let fields = crate::table::views(&storage.fields());
    let typed = Some(history::Typed {
        metadata,
        storage: Some(storage),
        extrinsics: None,
        prefix: Vec::new(),
        aligned: None,
        removed: None,
        columns: None,
        projection: None,
        runs: Arc::from([]),
    });
    let values: Vec<_> = (0..4).map(|_| Wide::Eight([3; 512])).collect();
    let values = values.encode();
    let payload = [&[1][..], &(values.len() as u32).to_le_bytes(), &values].concat();
    let rows = vec![file::Row::new(&[], 1, &payload, usize::MAX).unwrap()];
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(POOL));
    let input = MemoryConsumer::new("mapped input").register(&pool);
    input.try_grow(rows[0].capacity()).unwrap();
    let runtime = datafusion::execution::runtime_env::RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::clone(&pool))
        .build_arc()
        .unwrap();
    let context = datafusion::execution::TaskContext::default().with_runtime(runtime);
    let decoder_pool = Arc::clone(&pool);
    let batches = crate::table::published_stream(
        "typed output",
        Arc::clone(&fields),
        Arc::new(context),
        move |output, _active| {
            let stored = versions(&Entry::Child(Box::default()), &rows);
            let batches = history::decode::versions(
                &stored,
                &Entry::Child(Box::default()),
                typed.as_ref(),
                history::decode::Decoding {
                    fields: &fields,
                    value_paths: None,
                    decoded: crate::table::charge(Arc::clone(output))?,
                    batch_size: core::num::NonZeroUsize::new(1).unwrap(),
                    empty: history::decode::Emptiness::Kept,
                },
            )?;
            let mut exported = 0;
            Ok(batches.map(move |batch| {
                let batch = batch?;
                assert_eq!(batch.num_rows(), 1);
                assert_eq!(
                    batch
                        .column(2)
                        .as_list::<i32>()
                        .values()
                        .as_struct()
                        .column(0)
                        .as_primitive::<UInt8Type>()
                        .value(0),
                    7
                );
                let bytes = crate::table::tests::batch_bytes(&batch);
                let live = input.size() + exported + bytes + (64_usize << 10);
                exported += bytes;
                assert!(decoder_pool.reserved() <= live);
                let other = MemoryConsumer::new("next query operator").register(&decoder_pool);
                other.try_grow(POOL - decoder_pool.reserved())?;
                Ok(batch)
            }))
        },
    )
    .try_collect::<Vec<_>>()
    .await
    .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert!(pool.reserved() > 0);
    let nested = batches[0].column(2).as_list::<i32>().values().as_struct().column(0).slice(0, 1);
    drop(batches);
    assert!(pool.reserved() > 0);
    assert_eq!(nested.as_primitive::<UInt8Type>().value(0), 7);
    drop(nested);
    assert_eq!(pool.reserved(), 0);
}

/// A state and a closing pool of their own for one store, so no other test's work runs on
/// their threads.
/// The versions of `entry` that `rows` hold.
pub(crate) fn versions<'row>(entry: &Entry, rows: &'row [file::Row]) -> Vec<file::Version<'row>> {
    let body = matches!(entry, Entry::Extrinsics);
    rows.iter().map(|row| if body { row.body_version() } else { row.version() }.unwrap()).collect()
}

pub(crate) fn pools() -> shukuzo_store::Pools {
    let pool = || Arc::new(rayon::ThreadPoolBuilder::new().num_threads(2).build().unwrap());
    shukuzo_store::Pools {
        state: pool(),
        closing: pool(),
        sync: shukuzo_store::sync::testing::observed,
    }
}

fn write_states() -> Vec<BTreeMap<Vec<u8>, Vec<u8>>> {
    let runtime = code(Vec::new());
    [
        [Some(11_u32), Some(21), Some(31), Some(41)],
        [Some(12), Some(21), Some(32), Some(41)],
        [None, Some(21), Some(33), Some(41)],
    ]
    .into_iter()
    .map(|values| {
        let mut state = BTreeMap::from([(CODE.to_vec(), runtime.clone())]);
        state.extend(values.into_iter().enumerate().filter_map(|(key, value)| {
            value.map(|value| ([&[7; 32][..], &(key as u32).encode()].concat(), value.encode()))
        }));
        state
    })
    .collect()
}

fn storage_rows(batch: &RecordBatch) -> Vec<(String, u32, Option<bool>, Option<String>)> {
    let keys = batch.column(0).as_string::<i32>();
    let blocks = batch.column(1).as_primitive::<UInt32Type>();
    let hashed = batch.column(2).as_boolean();
    let values = batch.column(3).as_string::<i32>();
    (0..batch.num_rows())
        .map(|row| {
            (
                keys.value(row).to_owned(),
                blocks.value(row),
                if hashed.is_valid(row) { Some(hashed.value(row)) } else { None },
                if values.is_valid(row) { Some(values.value(row).to_owned()) } else { None },
            )
        })
        .collect()
}

pub(crate) fn table(
    statement: &crate::tables::Statement,
    entry: Entry,
    blocks: core::ops::RangeInclusive<u32>,
    schema: arrow::datatypes::SchemaRef,
) -> datafusion::common::Result<(core::ops::RangeInclusive<u32>, ViewTable)> {
    let from = *blocks.start();
    let (_, plan) = super::read(
        statement,
        entry.clone(),
        blocks.clone(),
        from,
        &Relation::Typed(schema),
        None,
    )?;
    let table =
        crate::status::table(statement, plan, Some(BTreeSet::from([entry])), blocks.clone())?;
    Ok((blocks, table))
}

#[tokio::test]
async fn integer_arithmetic_reports_overflow_before_returning_values() {
    let (_directory, store, _, _document) = store(1, None);
    for sql in [
        "SELECT CAST(18446744073709551615 AS BIGINT UNSIGNED) + CAST(1 AS BIGINT UNSIGNED)",
        "SELECT CAST(0 AS BIGINT UNSIGNED) - CAST(1 AS BIGINT UNSIGNED)",
        "SELECT CAST(18446744073709551615 AS BIGINT UNSIGNED) * CAST(2 AS BIGINT UNSIGNED)",
        "SELECT v.x + CAST(1 AS BIGINT UNSIGNED) FROM (VALUES (CAST(18446744073709551615 AS BIGINT UNSIGNED))) v(x)",
        "SELECT * FROM table_changes('Ledger.Pair', CAST(18446744073709551615 AS BIGINT UNSIGNED) + CAST(1 AS BIGINT UNSIGNED))",
    ] {
        let session = session(&store, 64 << 20).await;
        let error = match session.execute(sql, ParamValues::List(Vec::new())).await {
            Err(error) => format!("{error}"),
            Ok(mut reader) => format!("{}", reader.find_map(|batch| batch.err()).unwrap()),
        };
        assert!(error.to_ascii_lowercase().contains("overflow"), "{sql}: {error}");
    }
}

#[tokio::test]
async fn integer_sums_use_exact_decimals() {
    let (_directory, store, _, _document) = store(1, None);
    for (selection, suffix, expected) in [
        ("sum(x)", "", 36_893_488_147_419_103_230_i128),
        ("sum(distinct x)", " GROUP BY g", 18_446_744_073_709_551_615_i128),
        ("sum(x) OVER (PARTITION BY g)", " LIMIT 1", 36_893_488_147_419_103_230_i128),
        (
            "sum(x) OVER (ORDER BY x ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)",
            " LIMIT 1",
            36_893_488_147_419_103_230_i128,
        ),
    ] {
        let sql = format!(
            "SELECT {selection} FROM (VALUES (1, CAST(18446744073709551615 AS BIGINT UNSIGNED)), (1, CAST(18446744073709551615 AS BIGINT UNSIGNED))) AS v(g, x){suffix}"
        );
        let session = session(&store, 64 << 20).await;
        let mut reader = session.execute(&sql, ParamValues::List(Vec::new())).await.unwrap();
        let batch = reader.next().unwrap().unwrap();
        assert_eq!(batch.num_rows(), 1, "{sql}");
        assert_eq!(
            ScalarValue::try_from_array(batch.column(0), 0).unwrap(),
            ScalarValue::Decimal128(Some(expected), 38, 0),
            "{sql}"
        );
        assert!(reader.next().is_none(), "{sql}");
    }
}

#[tokio::test]
async fn sql_rejects_ambiguous_struct_member_names() {
    let (_directory, store, _, _document) = store(1, None);
    for sql in [
        "SELECT named_struct('name', 1, 'name', 2)",
        "SELECT {'name': 1, 'name': 2}",
        "SELECT get_field(named_struct('name', 1, 'name', 2), 'name')",
    ] {
        let session = session(&store, 64 << 20).await;
        let error = match session.execute(sql, ParamValues::List(Vec::new())).await {
            Err(error) => format!("{error}"),
            Ok(mut reader) => format!("{}", reader.find_map(|batch| batch.err()).unwrap()),
        };
        assert!(error.contains("duplicate struct member \"name\""), "{sql}: {error}");
    }
}

#[tokio::test]
async fn integer_sums_preserve_decimal_inputs_and_refuse_sliding_distinct() {
    let (_directory, store, _, _document) = store(1, None);
    let statement = session(&store, 64 << 20).await;
    let sql = "SELECT sum(x) FROM (VALUES (CAST(340282366920938463463374607431768211455 AS DECIMAL(39,0))), (CAST(340282366920938463463374607431768211455 AS DECIMAL(39,0)))) v(x)";
    let mut reader = statement.execute(sql, ParamValues::List(Vec::new())).await.unwrap();
    let batch = reader.next().unwrap().unwrap();
    assert_eq!(batch.num_rows(), 1);
    let expected = "680564733841876926926749214863536422910".parse::<i256>().unwrap();
    assert_eq!(
        ScalarValue::try_from_array(batch.column(0), 0).unwrap(),
        ScalarValue::Decimal256(Some(expected), 49, 0)
    );
    assert!(reader.next().is_none());
    drop(reader);

    let statement = session(&store, 64 << 20).await;
    let sql = "SELECT sum(DISTINCT x) OVER (ORDER BY x ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM (VALUES (1), (2), (3)) v(x)";
    let error = match statement.execute(sql, ParamValues::List(Vec::new())).await {
        Err(error) => format!("{error}"),
        Ok(mut reader) => format!("{}", reader.find_map(|batch| batch.err()).unwrap()),
    };
    assert!(error.contains("SUM(DISTINCT) over sliding window frames"), "{error}");
}
