mod kept_order;
mod ordering;
mod session;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

use arrow::array::{Array, AsArray as _, BinaryArray, RecordBatch};
use arrow::datatypes::{Decimal256Type, Int64Type, UInt32Type, i256};
use datafusion::catalog::view::ViewTable;
use datafusion::catalog::{
    CatalogProvider as _, CatalogProviderList as _, MemoryCatalogProvider,
    MemoryCatalogProviderList, MemorySchemaProvider,
};
use datafusion::common::tree_node::{TreeNode as _, TreeNodeRecursion};
use datafusion::common::{DataFusionError, ScalarValue};
use datafusion::dataframe::DataFrame;
use datafusion::execution::FunctionRegistry as _;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::ExprSchemable as _;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::prelude::SessionContext;
use frame_metadata::{RuntimeMetadataPrefixed, v14};
use futures::{StreamExt as _, TryStreamExt as _};
use parity_scale_codec::Encode;
use redb::ReadableTable as _;
use sc_client_api::StateBackend as _;
use sc_client_api::backend::Backend as _;
use scale_info::TypeDef;
use serde_json::json;
use shukuzo_core::block::Header;
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_store::chain::Request;
use shukuzo_store::file::{self, Kind};
use shukuzo_store::pruning::Pruning;
use shukuzo_store::verify::Proven;
use shukuzo_store::{ErrorKind, Store};
use shukuzo_test_support::{runtime, spec};
use shukuzo_test_utils::directory::Scratch;
use sp_core::crypto::{AccountId32, Ss58Codec as _};
use sp_runtime::OpaqueExtrinsic;
use sp_runtime::generic::UncheckedExtrinsic;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::{StateVersion, well_known_keys};
use sp_trie::{LayoutV1, TrieConfiguration as _};

use crate::history::tests::tree::Tree;
use crate::history::tests::wide::Wide;
use crate::history::{self, tests};
use crate::session::{Head, Session};

pub(crate) const FILES: redb::TableDefinition<'_, (Kind, u32), file::Record> =
    redb::TableDefinition::new("files");

mod blocks;
pub(crate) mod bodies;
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
#[path = "../../tests/sql/slice.rs"]
pub(crate) mod slice;
mod status;
mod tables;
#[expect(trivial_numeric_casts, reason = "the derived Encode casts each variant index to usize")]
mod tree;
#[expect(trivial_numeric_casts, reason = "the derived Encode casts each variant index to usize")]
mod wide;

fn constant(value: &ScalarValue) -> String {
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

/// Sessions a head starts from its one planning template register into their own states, so
/// neither the template nor another session sees what one registers.
#[tokio::test]
async fn sessions_from_one_template_keep_their_registrations() {
    let (_directory, store, _, _document) = store(1, None);
    let owner = Head::new(Arc::clone(&store));
    let head = store.authority_set().head().unwrap().clone();
    let start = || Session::try_new(&owner, head.clone(), 64 << 20);
    let (mut first, second) = (start().unwrap(), start().unwrap());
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

    drop((first, second));
    let finish = async || {
        let stream = start().unwrap().stream("SELECT 1", Vec::new()).await.unwrap();
        let batches: Vec<_> = stream.try_collect().await.unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    };
    finish().await;
    let schema = start().unwrap().schema("SELECT 1 AS value", Vec::new()).await.unwrap();
    assert_eq!(schema.fields().field(0).name(), "value");
    drop(schema);
    finish().await;
}

async fn session(store: &Arc<Store>, bytes: usize) -> Session {
    Session::try_new(
        &Head::new(Arc::clone(store)),
        store.authority_set().head().unwrap().clone(),
        bytes,
    )
    .unwrap()
}

/// The code capture a statement at `head` makes, which its code-reading providers share.
fn prepared(
    store: &Arc<Store>,
    head: &shukuzo_store::finality::Finalized,
) -> Arc<crate::preparation::Preparation> {
    Arc::new(
        crate::preparation::Preparation::within(
            store.read_view(),
            head,
            0..=head.header().number,
            None,
        )
        .unwrap(),
    )
}

fn statement(session: &Session) -> crate::tables::Statement {
    crate::tables::Statement::capture(session.tables(), &session.state().runtime_env().memory_pool)
}

fn captured(statement: &crate::tables::Statement, entry: &Entry) -> Arc<history::Capture> {
    Arc::new(
        history::Capture::history(
            &statement.client,
            entry,
            0..=statement.client.open().head.number,
            "tables",
        )
        .unwrap(),
    )
}

async fn refused_growth(session: &Session, sql: &str, operation: &str) {
    let error = first_error(session, sql).await;
    let status = tonic::Status::from(crate::wording(&error));
    assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status}");
    assert!(status.message().contains(&format!("{operation}: ")), "{status}");
}

/// Preparation and opening the stream succeed, then its first poll refuses the read.
async fn first_error(session: &Session, sql: &str) -> DataFusionError {
    let (plan, _) = session.prepare(sql, Vec::new(), false).await.unwrap();
    DataFrame::new(session.state().clone(), plan)
        .execute_stream()
        .await
        .unwrap()
        .try_next()
        .await
        .unwrap_err()
}

/// Plans `sql` without parameters and collects its rows in the plan's schema.
async fn rows(session: &mut Session, sql: &str) -> RecordBatch {
    let plan = session
        .prepare(sql, Vec::new(), false)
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
    reopen_with_cache(directory, document, 32, 64 << 20)
}

pub(crate) fn reopen_uncached(directory: &Path, document: &[u8]) -> Arc<Store> {
    reopen_with_cache(directory, document, 32, 0)
}

fn reopen_with_blocks_per_file(
    directory: &Path,
    document: &[u8],
    blocks_per_file: u32,
) -> Arc<Store> {
    reopen_with_cache(directory, document, blocks_per_file, 64 << 20)
}

fn reopen_with_cache(
    directory: &Path,
    document: &[u8],
    blocks_per_file: u32,
    cache_bytes: u64,
) -> Arc<Store> {
    let chain = Request::try_new(
        document,
        &runtime::executor(),
        Some(core::num::NonZeroU32::new(blocks_per_file).unwrap()),
        None,
    )
    .unwrap()
    .0;
    Store::open(
        directory,
        chain,
        None,
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            effects: shukuzo_store::sync::testing::observed,
            budgets: shukuzo_store::Budgets { cache_bytes },
        },
        None,
        &shukuzo_store::testing::RANDOMNESS,
    )
    .unwrap()
}

/// Replace an unread selection with a missing one. Both interrupt the sources timeline.
fn missing_state(directory: &Path, state: u32) {
    let database = redb::Database::open(directory.join("store.redb")).unwrap();
    let write = database.begin_write().unwrap();
    let rows = redb::TableDefinition::<((u8, &str), (&str, u32)), &[u8]>::new("declarations");
    assert!(
        write
            .open_table(rows)
            .unwrap()
            .insert(
                ((0, ""), ("", state)),
                shukuzo_store::code::declared::Runtime::Missing.encode().as_slice()
            )
            .unwrap()
            .is_some()
    );
    write.commit().unwrap();
}

/// Removes every imported file record of `kinds` from a closed store directory and returns how
/// many it removed.
fn forget(directory: &Path, kinds: &[Kind]) -> usize {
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
    let view = tables.store.read_view();
    let (through, _) = shukuzo_store::code::state(*blocks.end());
    match entry {
        Entry::Main(shukuzo_core::merkle::Key::Prefix(target_prefix)) => {
            let mut charge = shukuzo_core::memory::Charge::default();
            let names = view
                .declared_names(shukuzo_store::code::declared::Kind::Storage, 0..=through)
                .unwrap();
            for (pallet, members) in names {
                for member in members {
                    let rows = view
                        .declarations(
                            shukuzo_store::code::declared::Kind::Storage,
                            &pallet,
                            &member,
                            through,
                            &mut charge,
                        )
                        .unwrap();
                    let matches = rows.iter().any(|(_, held)| {
                        matches!(
                            held,
                            shukuzo_store::code::declared::Held::Typed {
                                declared: Some((definition, _)),
                                retained: _
                            } if matches!(
                                definition.as_ref(),
                                shukuzo_store::code::declared::Definition::Storage { prefix, entry: _ }
                                    if prefix == &target_prefix
                            )
                        )
                    });
                    if matches {
                        let name = datafusion::common::TableReference::partial(
                            pallet.as_str(),
                            member.as_str(),
                        );
                        let declared = crate::storage::Declared::read(
                            &view,
                            &name,
                            *blocks.end(),
                            shukuzo_core::memory::Charge::default(),
                        )
                        .unwrap();
                        let chain: Vec<_> = declared.declarations().cloned().collect();
                        let aligned =
                            crate::storage::point_shape(None, &name, &chain, *blocks.end())
                                .unwrap();
                        return aligned.fields();
                    }
                }
            }
            shukuzo_store::schema::raw("suffix", "value")
        }
        Entry::Main(_) => shukuzo_store::schema::raw("suffix", "value"),
        Entry::Extrinsics => crate::storage::body_fields(
            &view,
            *blocks.end(),
            &mut shukuzo_core::memory::Charge::default(),
        )
        .unwrap(),
        Entry::Child(_) | Entry::Index(_) => shukuzo_store::schema::raw("key", "value"),
    }
}

fn code(pallets: Vec<v14::PalletMetadata>) -> Vec<u8> {
    let metadata: RuntimeMetadataPrefixed = runtime::pallets_metadata(pallets);
    runtime::metadata_code(1, 1, metadata)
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
    closed(raw_states(&code(Vec::new()), &[7; 32], count, 2), Default::default(), format, snapshots)
}

/// `count` keys under `prefix` at blocks 0 through `last`, each holding `block * count + key`;
/// block 2 deletes every fourth.
fn raw_states(
    code: &[u8],
    prefix: &[u8],
    count: u32,
    last: u32,
) -> Vec<BTreeMap<Vec<u8>, Vec<u8>>> {
    (0..=last)
        .map(|block| {
            let mut state = BTreeMap::from([(well_known_keys::CODE.to_vec(), code.to_vec())]);
            for key in 0..count {
                if block != 2 || key % 4 != 0 {
                    let _ = state
                        .insert([prefix, &key.encode()].concat(), (block * count + key).encode());
                }
            }
            state
        })
        .collect()
}

/// A runtime declaring `Ledger.Map`, a map of u32 to u32, and `Ledger.Blobs`, a map of u32 to
/// bytes.
fn ledger_map() -> Vec<u8> {
    let map = |name, value| v14::StorageEntryMetadata {
        name,
        modifier: v14::StorageEntryModifier::Optional,
        ty: v14::StorageEntryType::Map {
            hashers: vec![v14::StorageHasher::Identity],
            key: scale_info::meta_type::<u32>(),
            value,
        },
        default: Vec::new(),
        docs: Vec::new(),
    };
    code(vec![v14::PalletMetadata {
        name: "Ledger",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Ledger",
            entries: vec![
                map("Map", scale_info::meta_type::<u32>()),
                map("Blobs", scale_info::meta_type::<Vec<u8>>()),
            ],
        }),
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index: 0,
    }])
}

/// `Ledger.Map` holding `count` keys from genesis through block 2.
pub(crate) fn genesis_store(count: u32) -> (Scratch, Arc<Store>) {
    genesis_store_at(count, 2)
}

/// `Ledger.Map` holding `count` keys from genesis through block `last`.
pub(crate) fn genesis_store_at(count: u32, last: u32) -> (Scratch, Arc<Store>) {
    let prefix = frame_decode::storage::encode_storage_key_prefix("Ledger", "Map");
    let states = raw_states(&ledger_map(), &prefix, count, last);
    let (directory, store, headers, mut authority, _) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
    (directory, store)
}

pub(crate) fn closed(
    states: Vec<BTreeMap<Vec<u8>, Vec<u8>>>,
    bodies: [Vec<OpaqueExtrinsic>; 3],
    format: Option<u16>,
    snapshots: &[(Entry, u32)],
) -> (Scratch, Arc<Store>, Proven, Vec<u8>) {
    imported(states, bodies, format, snapshots, true)
}

pub(crate) fn imported(
    states: Vec<BTreeMap<Vec<u8>, Vec<u8>>>,
    bodies: [Vec<OpaqueExtrinsic>; 3],
    format: Option<u16>,
    snapshots: &[(Entry, u32)],
    close: bool,
) -> (Scratch, Arc<Store>, Proven, Vec<u8>) {
    let parent = states[0][well_known_keys::CODE].clone();
    bootstrapped(parent, states, bodies, &Setup { format, snapshots, close })
}

/// How [`bootstrapped`] declares its chain and imports its blocks.
struct Setup<'input> {
    /// The SS58 format the chain spec declares, where it declares one.
    format: Option<u16>,
    /// The entries written as snapshot files, each at its block.
    snapshots: &'input [(Entry, u32)],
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
    // reason: history begins after the bootstrap block, so 4092 bootstraps the state 4093 keeps.
    let mut bootstrap = states[0].clone();
    let _ = bootstrap.insert(well_known_keys::CODE.to_vec(), parent);
    from_bootstrap(bootstrap, states, bodies, setup)
}

/// [`bootstrapped`] over the whole state `bootstrap` of the bootstrap block 4092.
fn from_bootstrap<const N: usize>(
    bootstrap: BTreeMap<Vec<u8>, Vec<u8>>,
    states: Vec<BTreeMap<Vec<u8>, Vec<u8>>>,
    bodies: [Vec<OpaqueExtrinsic>; N],
    setup: &Setup<'_>,
) -> (Scratch, Arc<Store>, Proven, Vec<u8>) {
    let &Setup { format, snapshots, close } = setup;
    assert_eq!(states.len(), bodies.len());
    assert_eq!(bodies[0], []);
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
                    StateVersion::V0,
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
    let document = serde_json::to_vec(&document).unwrap();
    let chain =
        Request::try_new(&document, &runtime::executor(), core::num::NonZeroU32::new(32), None)
            .unwrap()
            .0;
    let directory = shukuzo_test_utils::directory::scratch();
    let store = shukuzo_store::testing::open(
        directory.path(),
        chain,
        Some(Pruning::default()),
        shukuzo_store::sync::testing::observed,
    );
    let mut authority = store.authority_set();
    let mut rows = Vec::new();
    for (index, header) in headers.iter().enumerate() {
        let finalized = authority.advance(core::slice::from_ref(header), None).unwrap().unwrap();
        if index == 0 {
            shukuzo_store::testing::bootstrap(
                &store,
                states[0].iter().map(|(key, value)| shukuzo_store::Row {
                    child: None,
                    key: key.clone(),
                    value: StorageBytes { hashed: value.len() >= 33, bytes: value.clone() },
                }),
                &finalized,
            );
            assert_eq!(tests::close(&store), Some(4092..=4092));
        } else {
            let writes = shukuzo_test_support::history::changes(&states[index - 1], &states[index]);
            // reason: a file range's last block commits once every complete range before it closed.
            if store.chain().is_file_range_end(header.number) {
                while tests::close(&store).is_some() {}
            }
            shukuzo_store::testing::commit(
                &store,
                header.clone(),
                writes,
                Vec::new(),
                bodies[index].encode(),
                &finalized,
            )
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
        Arc::new(shukuzo_core::memory::Budget::try_new(512 << 20).unwrap()).charge(0).unwrap(),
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
pub(crate) fn peer<F: FnOnce(&shukuzo_store::chain::extension::Extension) -> Pruning>(
    document: &[u8],
    headers: &[Header],
    states: &[BTreeMap<Vec<u8>, Vec<u8>>],
    bodies: &[Vec<OpaqueExtrinsic>],
    at: usize,
    pruning: F,
) -> (Scratch, Arc<Store>) {
    // reason: a store bootstraps at its chain's first configured hard fork; the genesis state,
    // and so the chain, stay those of `document`.
    let mut forked: serde_json::Value = serde_json::from_slice(document).unwrap();
    forked["shukuzo"]["hardForks"]
        .as_array_mut()
        .unwrap()
        .retain(|fork| fork["block"][1].as_u64().unwrap() >= u64::from(headers[at].number));
    let directory = shukuzo_test_utils::directory::scratch();
    let chain = Request::try_new(
        &serde_json::to_vec(&forked).unwrap(),
        &runtime::executor(),
        core::num::NonZeroU32::new(32),
        None,
    )
    .unwrap()
    .0;
    let pruning = pruning(chain.extension());
    let store = shukuzo_store::testing::open(
        directory.path(),
        chain,
        Some(pruning),
        shukuzo_store::sync::testing::observed,
    );
    let mut authority = store.authority_set();
    let finalized = authority.advance(core::slice::from_ref(&headers[at]), None).unwrap().unwrap();
    shukuzo_store::testing::bootstrap(
        &store,
        states[at].iter().map(|(key, value)| shukuzo_store::Row {
            child: None,
            key: key.clone(),
            value: StorageBytes { hashed: value.len() >= 33, bytes: value.clone() },
        }),
        &finalized,
    );
    for index in at + 1..headers.len() {
        let finalized =
            authority.advance(core::slice::from_ref(&headers[index]), None).unwrap().unwrap();
        while close(&store).is_some() {}
        let writes = shukuzo_test_support::history::changes(&states[index - 1], &states[index]);
        shukuzo_store::testing::commit(
            &store,
            headers[index].clone(),
            writes,
            Vec::new(),
            bodies[index].encode(),
            &finalized,
        )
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
    let (plan, _statement) = session.prepare(sql, Vec::new(), false).await.unwrap();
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
    let table = snapshot(
        &session,
        Entry::Main(Entry::of(&[7; 32]).into_owned()),
        4095,
        fields(session.tables(), Entry::Main(Entry::of(&[7; 32]).into_owned()), 4093..=4095),
    );
    let context = context(&session);
    let _ = context.register_table("rows", Arc::new(table)).unwrap();
    let mut stream =
        context.sql("SELECT * FROM rows").await.unwrap().execute_stream().await.unwrap();
    drop(context);
    drop(session);
    drop(store);
    assert!(store_owner.upgrade().is_some());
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

#[tokio::test]
async fn dropped_stream_stops_producer() {
    let count = 4;
    let (_directory, store, _, _document) = store(count, None);
    let mut session = session(&store, 2 << 20).await;
    *session.state_mut().config_mut() = session.state().config().clone().with_batch_size(1);
    let context = context(&session);
    let pool = Arc::clone(&session.state().runtime_env().memory_pool);
    let (socket, server) = crate::boundary::tests::pair(store.read_view());
    let requests = crate::probe::tests::Watch::requests(&socket);
    let client = Arc::new(crate::boundary::Client::connect(socket).unwrap().unwrap());
    let entry = Entry::Main(Entry::of(&[7; 32]).into_owned());
    let history =
        Arc::new(history::Capture::history(&client, &entry, 4093..=4095, "tables").unwrap());
    let owner = Arc::downgrade(&history);
    let schema = shukuzo_store::schema::raw("key", "value");
    let source = history::HistoryTable {
        inputs: vec![history::Input {
            typed: None,
            read: history::Read::Range {
                source: history::Source::Captured(history),
                kind: file::Storage::Changes(entry),
                blocks: 4093..=4095,
            },
        }],
        schema,
        selection: None,
        pool: Arc::clone(&pool),
        ss58: None,
        view: None,
    };
    let mut stream = PartitionStream::execute(&source, context.task_ctx());
    drop(source);
    let first = stream.next().await.unwrap().unwrap();
    assert!(first.num_rows() > 0 && first.num_rows() * 3 < 2 * count as usize);
    drop(first);
    assert!(pool.reserved() > 0);
    assert!(owner.upgrade().is_some());
    let before = requests.passes();
    drop(stream);
    assert!(owner.upgrade().is_none());
    // The abandoned scan and its history close while the statement is still open.
    assert_eq!(requests.passes(), before + 2);
    drop(client);
    server.join().unwrap().unwrap();
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_survives_dropped_query() {
    let count = 16_384;
    let (_directory, store) = genesis_store(count);
    let mut session = session(&store, 256 << 20).await;
    let head = session.tables().head.header().clone();
    let pool = Arc::clone(&session.state().runtime_env().memory_pool);
    let plan = session
        .prepare("SELECT * FROM changes.Ledger.Map WHERE block BETWEEN 0 AND 2", Vec::new(), false)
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
        ("SELECT count(*) FROM Ledger.Map VERSION AS OF 2", i64::from(count / 4 * 3)),
        ("SELECT count(*) FROM changes.Ledger.Map WHERE block = 2", i64::from(count)),
    ] {
        let batch = rows(&mut session, sql).await;
        assert_eq!(batch.column(0).as_primitive::<Int64Type>().value(0), expected);
        assert_eq!(session.tables().head.header(), &head);
    }
    assert_eq!(pool.reserved(), 0);
}

const NATIVE_POOL_BYTES: usize = 8 << 20;

#[tokio::test]
async fn history_reads_hold_bounded_native_batches() {
    // reason: each snapshot exceeds the pool by one native batch of incompressible 1 KiB
    // values, so reading it whole would exceed the pool.
    let keys = ((NATIVE_POOL_BYTES + shukuzo_store::import::BATCH_BYTES) >> 10) as u32;
    let mut random = 0x9E37_79B9_7F4A_7C15_u64;
    let code = code(Vec::new());
    let states = (0..3)
        .map(|_| {
            (0..keys)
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
                .chain([(well_known_keys::CODE.to_vec(), code.clone())])
                .collect()
        })
        .collect();
    let (_directory, store, _, _) = closed(states, Default::default(), None, &[]);
    let entry = Entry::Main(Entry::of(&[7; 32]).into_owned());
    let session = session(&store, NATIVE_POOL_BYTES).await;
    let table =
        snapshot(&session, entry.clone(), 4095, fields(session.tables(), entry, 4093..=4095));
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
    assert!(snapshot.file().bytes() > NATIVE_POOL_BYTES as u64);
    drop(snapshot);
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
                ty: v14::StorageEntryType::Plain(scale_info::meta_type::<Vec<Wide>>()),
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
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), code.clone()),
                (key.clone(), items.encode()),
            ])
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
            "SELECT count(item) FROM (SELECT unnest(value) AS item FROM changes.Wide.Items WHERE block BETWEEN 1 AND 4)",
        )
        .await;
        assert_eq!(counted.column(0).as_primitive::<Int64Type>().value(0), 4 * 1024);
    }
}

#[tokio::test]
async fn storage_points_apply_writes_and_tombstones() {
    let (_directory, store, _, _document) =
        closed(write_states(), [const { Vec::new() }; 3], None, &[]);
    let session = session(&store, 64 << 20).await;
    let context = context(&session);
    // reason: a key's row names the block that last changed it, the bootstrap block 4092 included.
    for (block, expected) in [
        (4093, vec![(0_u32, 11_u32, 4092_u32), (1, 21, 4092), (2, 31, 4092), (3, 41, 4092)]),
        (4094, vec![(0, 12, 4094), (1, 21, 4092), (2, 32, 4094), (3, 41, 4092)]),
        (4095, vec![(1, 21, 4092), (2, 33, 4095), (3, 41, 4092)]),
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
            .map(|(key, value, written)| {
                (
                    hex::encode([&[7; 32][..], &key.encode()].concat()),
                    written,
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
    let code = code(Vec::new());
    let later = [9; 32];
    let states: Vec<BTreeMap<Vec<u8>, Vec<u8>>> = (0..3_u32)
        .map(|block| {
            let mut state = BTreeMap::from([(well_known_keys::CODE.to_vec(), code.clone())]);
            if block == 2 {
                let _ = state.insert([&later[..], &1_u32.encode()].concat(), 7_u32.encode());
            }
            state
        })
        .collect();
    let (_directory, store, _, _document) = closed(states, Default::default(), None, &[]);
    let session = session(&store, 64 << 20).await;
    let context = context(&session);
    let entry = Entry::Main(Entry::of(&later).into_owned());
    let key = [&later[..], &1_u32.encode()].concat();
    let captured = store
        .history(
            &session.tables().head,
            &[shukuzo_store::import::Requested {
                entries: BTreeSet::from([entry.clone()]),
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
        let (row, _) = store.require_point(&session.tables().head, &entry, block).unwrap().row(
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

#[test]
fn timestamp_literals_accept_string_views() {
    let text = ScalarValue::new_utf8view("1970-01-01T00:00:01Z");
    assert_eq!(crate::block::time::value(&text), Some(1_000_000_000));
}

#[tokio::test]
async fn ss58_display_uses_selected_prefix_and_preserves_account_bytes() {
    for format in [0, 42, 1000, 16383] {
        let (_directory, store, _, _document) = store(2, Some(format));
        let session = session(&store, 64 << 20).await;
        let context = context(&session);
        let accounts: arrow::array::ArrayRef =
            Arc::new(BinaryArray::from(vec![Some(&[255; 32][..]), None]));
        let views =
            arrow::compute::cast(&accounts, &arrow::datatypes::DataType::BinaryView).unwrap();
        let _ = context
            .register_batch(
                "accounts",
                RecordBatch::try_from_iter([("account", accounts), ("bytes", views)]).unwrap(),
            )
            .unwrap();
        let batches = context.sql("SELECT account, ss58(account) AS address, from_ss58(ss58(account)) AS decoded, encode(account, 'hex') AS hex, ss58(bytes) AS encoded FROM accounts").await.unwrap().collect().await.unwrap();
        let batch = &batches[0];
        assert_eq!(batch.column(1), batch.column(4));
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
        if format == 42 {
            let value: arrow::array::ArrayRef = Arc::new(arrow::array::NullArray::new(3));
            let _ = context
                .register_batch("input", RecordBatch::try_from_iter([("value", value)]).unwrap())
                .unwrap();
            let batches = context
                .sql("SELECT ss58(value), from_ss58(value) FROM input")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            assert_eq!(batches[0].num_rows(), 3);
            for column in batches[0].columns() {
                assert_eq!(column.null_count(), 3);
            }
            let error = context
                .sql("SELECT ss58(decode('ff', 'hex'))")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap_err();
            assert!(
                shukuzo_core::error::report(&error)
                    .contains("32-byte account value at batch row 0"),
                "{error}"
            );
        }
        assert_eq!(address, account.to_ss58check_with_version(format.into()));
        assert_eq!(
            count(
                &context,
                &format!("SELECT count(*) FROM accounts WHERE account = from_ss58('{address}')")
            )
            .await,
            1
        );
        let foreign = account.to_ss58check_with_version(105_u16.into());
        let error = match context.sql(&format!("SELECT from_ss58('{foreign}')")).await {
            Ok(frame) => frame.collect().await.unwrap_err(),
            Err(error) => error,
        };
        assert!(shukuzo_core::error::report(&error).contains(&foreign), "{error}");
    }
}

#[tokio::test]
async fn ss58_requires_a_chain_prefix_only_for_conversion() {
    let (_directory, store, _, _document) = store(2, None);
    let session = session(&store, 64 << 20).await;
    let context = context(&session);
    let address = AccountId32::new([255; 32]).to_ss58check_with_version(0_u16.into());
    let bytes = format!("decode('{}', 'hex')", "ff".repeat(32));
    assert_eq!(count(&context, &format!("SELECT count({bytes})")).await, 1);
    for sql in [format!("SELECT count(from_ss58('{address}'))"), format!("SELECT ss58({bytes})")] {
        let error = match context.sql(&sql).await {
            Ok(frame) => frame.collect().await.unwrap_err(),
            Err(error) => error,
        };
        assert_eq!(
            crate::wording(error.find_root()).to_string(),
            "ss58 requires properties.ss58Format in the chain specification"
        );
    }
}

#[tokio::test]
async fn ss58_refuses_invalid_addresses_at_their_batch_row() {
    let (_directory, store, _, _document) = store(2, Some(42));
    let session = session(&store, 64 << 20).await;
    let context = context(&session);
    let reserved = AccountId32::new([255; 32]).to_ss58check_with_version(46_u16.into());
    for (invalid, reason) in [
        ("not an address", "invalid base58 character"),
        ("1", "invalid length or leading zeroes"),
        (&reserved, "expected SS58 prefix 42"),
        ("5CDvHBym6RLoxTdX9MS1acpaDbNxaFagqM5LpBiFGjWT6o1m", "invalid checksum"),
        (&"a".repeat(51), "exceeds 50 characters at batch row 0"),
    ] {
        let error = match context.sql(&format!("SELECT from_ss58('{invalid}')")).await {
            Ok(frame) => frame.collect().await.unwrap_err(),
            Err(error) => error,
        };
        let message = shukuzo_core::error::report(&error);
        assert!(message.contains("from_ss58") && message.contains(reason), "{error}");
    }
    let valid = AccountId32::new([7; 32]).to_ss58check_with_version(42_u16.into());
    let value: arrow::array::ArrayRef =
        Arc::new(arrow::array::StringArray::from(vec![valid, "1".repeat(51)]));
    let _ = context
        .register_batch("input", RecordBatch::try_from_iter([("value", value)]).unwrap())
        .unwrap();
    let error = context
        .sql("SELECT from_ss58(value) FROM input")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap_err();
    let DataFusionError::Execution(message) = error.find_root() else {
        panic!("overlength SS58 text lost its execution error: {error}");
    };
    assert_eq!(message, "from_ss58 AccountId32 exceeds 50 characters at batch row 1");
}

#[tokio::test]
async fn history_keeps_writes_at_snapshot_point() {
    let entry = Entry::Main(Entry::of(&[7; 32]).into_owned());
    let (_directory, store, _proven, _document) =
        closed(write_states(), [const { Vec::new() }; 3], None, &[(entry.clone(), 4095)]);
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
    let expected: Vec<_> = [(0_u32, None), (2, Some(33_u32))]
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
                    ty: v14::StorageEntryType::Plain(scale_info::meta_type::<Option<u32>>()),
                    default: None::<u32>.encode(),
                    docs: Vec::new(),
                },
                v14::StorageEntryMetadata {
                    name: "Recursive",
                    modifier: v14::StorageEntryModifier::Optional,
                    ty: v14::StorageEntryType::Plain(scale_info::meta_type::<Tree>()),
                    default: Tree::Leaf(0).encode(),
                    docs: Vec::new(),
                },
                v14::StorageEntryMetadata {
                    name: "Map",
                    modifier: v14::StorageEntryModifier::Optional,
                    ty: v14::StorageEntryType::Map {
                        hashers: vec![v14::StorageHasher::Identity],
                        key: scale_info::meta_type::<u32>(),
                        value: scale_info::meta_type::<Option<u32>>(),
                    },
                    default: None::<u32>.encode(),
                    docs: Vec::new(),
                },
                v14::StorageEntryMetadata {
                    name: "Vectors",
                    modifier: v14::StorageEntryModifier::Optional,
                    ty: v14::StorageEntryType::Map {
                        hashers: vec![v14::StorageHasher::Identity],
                        key: scale_info::meta_type::<u32>(),
                        value: scale_info::meta_type::<Vec<Option<u32>>>(),
                    },
                    default: Vec::<Option<u32>>::new().encode(),
                    docs: Vec::new(),
                },
                v14::StorageEntryMetadata {
                    name: "NullableVectors",
                    modifier: v14::StorageEntryModifier::Optional,
                    ty: v14::StorageEntryType::Map {
                        hashers: vec![v14::StorageHasher::Identity],
                        key: scale_info::meta_type::<Option<u32>>(),
                        value: scale_info::meta_type::<Vec<Option<u32>>>(),
                    },
                    default: Vec::<Option<u32>>::new().encode(),
                    docs: Vec::new(),
                },
                v14::StorageEntryMetadata {
                    name: "Nested",
                    modifier: v14::StorageEntryModifier::Optional,
                    ty: v14::StorageEntryType::Plain(
                        scale_info::meta_type::<Vec<Vec<Option<u32>>>>(),
                    ),
                    default: Vec::<Vec<Option<u32>>>::new().encode(),
                    docs: Vec::new(),
                },
                v14::StorageEntryMetadata {
                    name: "Trees",
                    modifier: v14::StorageEntryModifier::Optional,
                    ty: v14::StorageEntryType::Plain(scale_info::meta_type::<Vec<Tree>>()),
                    default: Vec::<Tree>::new().encode(),
                    docs: Vec::new(),
                },
                v14::StorageEntryMetadata {
                    name: "RecursiveKeys",
                    modifier: v14::StorageEntryModifier::Optional,
                    ty: v14::StorageEntryType::Map {
                        hashers: vec![v14::StorageHasher::Identity],
                        key: scale_info::meta_type::<Tree>(),
                        value: scale_info::meta_type::<Tree>(),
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
            let mut state = BTreeMap::from([(well_known_keys::CODE.to_vec(), code.clone())]);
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
        &[(Entry::Main(Entry::of(&recursive_keys).into_owned()), 4094)],
    );
    let session = session(&store, 64 << 20).await;
    let context = context(&session);
    for (block, rows, is_none) in [(4093, 1, 0), (4094, 1, 1), (4095, 0, 0)] {
        let (_, table) =
            typed_point(&session, Entry::Main(Entry::of(&optional).into_owned()), block)
                .await
                .unwrap();
        let _ = context.deregister_table("point").unwrap();
        let _ = context.register_table("point", Arc::new(table)).unwrap();
        assert_eq!(count(&context, "SELECT count(*) FROM point").await, rows);
        assert_eq!(
            count(&context, "SELECT count(*) FROM point WHERE value.tag = 'None'").await,
            is_none
        );
    }
    let (_, table) =
        typed_point(&session, Entry::Main(Entry::of(&map).into_owned()), 4095).await.unwrap();
    let _ = context.register_table("map", Arc::new(table)).unwrap();
    let batches = context
        .sql("SELECT key_0, value.tag, value.\"Some\" FROM map ORDER BY key_0")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let batch = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
    assert_eq!(batch.column(0).as_primitive::<UInt32Type>().values(), &[0, 1]);
    assert_eq!(
        batch.column(1).as_string::<i32>().iter().collect::<Vec<_>>(),
        vec![Some("Some"), Some("None")]
    );
    assert_eq!(
        batch.column(2).as_primitive::<UInt32Type>().iter().collect::<Vec<_>>(),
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
    let recursive_history = snapshot(
        &session,
        Entry::Main(Entry::of(&recursive).into_owned()),
        4095,
        fields(session.tables(), Entry::Main(Entry::of(&recursive).into_owned()), 4093..=4095),
    );
    let _ = context.register_table("recursive_history", Arc::new(recursive_history)).unwrap();
    let rows = collected(&context, "SELECT value FROM recursive_history ORDER BY block").await;
    assert_eq!(
        opaque(rows.column(0)),
        [
            Tree::Next(Box::new(Tree::Leaf(11))),
            Tree::Leaf(15),
            Tree::Next(Box::new(Tree::Next(Box::new(Tree::Leaf(21))))),
        ]
        .map(|tree| tree.encode())
    );
    let (_, last) =
        typed_point(&session, Entry::Main(Entry::of(&recursive).into_owned()), 4095).await.unwrap();
    let _ = context.register_table("recursive_last", Arc::new(last)).unwrap();
    let rows = collected(&context, "SELECT value FROM recursive_last").await;
    assert_eq!(
        opaque(rows.column(0)),
        [Tree::Next(Box::new(Tree::Next(Box::new(Tree::Leaf(21))))).encode()]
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
        assert_eq!(count(&context, "SELECT count(*) FROM vectors WHERE block IS NULL").await, 0);
    }
    let history = snapshot(
        &session,
        Entry::Main(Entry::of(&vectors).into_owned()),
        4095,
        fields(session.tables(), Entry::Main(Entry::of(&vectors).into_owned()), 4093..=4095),
    );
    let _ = context.register_table("vector_history", Arc::new(history)).unwrap();
    assert_eq!(count(&context, "SELECT count(*) FROM vector_history").await, 6);
    assert_eq!(
        count(
            &context,
            "SELECT count(*) FROM vector_history WHERE key_0 = 1 AND block = 4095 AND value IS NULL"
        )
        .await,
        1
    );
    assert_eq!(
        count(&context, "SELECT count(*) FROM vectors WHERE key_0 = 0 AND value[1] = 9").await,
        1
    );
    let (_, table) =
        typed_point(&session, Entry::Main(Entry::of(&nested).into_owned()), 4095).await.unwrap();
    let _ = context.register_table("nested", Arc::new(table)).unwrap();
    assert_eq!(
        count(&context, "SELECT count(*) FROM nested WHERE array_length(value[2]) = 0").await,
        1
    );
    assert_eq!(
        count(
            &context,
            "SELECT count(*) FROM nested WHERE value[1][1] IS NULL AND value[1][2] = 2"
        )
        .await,
        1
    );
    let (_, table) =
        typed_point(&session, Entry::Main(Entry::of(&trees).into_owned()), 4095).await.unwrap();
    let _ = context.register_table("trees", Arc::new(table)).unwrap();
    let rows = collected(&context, "SELECT unnest(value) AS value FROM trees").await;
    assert_eq!(
        opaque(rows.column(0)),
        [Tree::Next(Box::new(Tree::Leaf(2))), Tree::Next(Box::new(Tree::Leaf(12)))]
            .map(|tree| tree.encode())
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
                    Tree::Next(Box::new(Tree::Leaf(key))).encode(),
                    Tree::Next(Box::new(Tree::Leaf(value))).encode(),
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

/// The SCALE bytes of each row of a recursive type's values.
fn opaque(column: &dyn Array) -> Vec<Vec<u8>> {
    let bytes = column.as_binary::<i32>();
    (0..bytes.len()).map(|row| bytes.value(row).to_vec()).collect()
}

#[derive(scale_info::TypeInfo)]
enum Variant {
    Value(u16),
}

#[tokio::test]
async fn typed_extremes_survive_native_sql() {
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
                                key: scale_info::meta_type::<u32>(),
                                value: scale_info::meta_type::<(i128, u128)>(),
                            },
                            default: (0_i128, 0_u128).encode(),
                            docs: Vec::new(),
                        },
                        v14::StorageEntryMetadata {
                            name: "Choices",
                            modifier: v14::StorageEntryModifier::Optional,
                            ty: v14::StorageEntryType::Map {
                                hashers: vec![v14::StorageHasher::Identity],
                                key: scale_info::meta_type::<u32>(),
                                value: scale_info::meta_type::<Option<Option<Variant>>>(),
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
                ty: scale_info::meta_type::<UncheckedExtrinsic<(), (), (), ()>>(),
                version: 4,
                signed_extensions: Vec::new(),
            },
            scale_info::meta_type::<()>(),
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
        let code = runtime::metadata_code(1, 1, metadata.into());
        let mut state = BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]);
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
        let (_directory, store, _, _document) =
            closed(vec![state.clone(), state.clone(), state], Default::default(), None, &[]);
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
        assert_eq!(
            count(&context, "SELECT count(*) FROM choices WHERE value.tag = 'None'").await,
            1
        );
        assert_eq!(
            count(
                &context,
                "SELECT count(*) FROM choices WHERE value.tag = 'Some' AND value.\"Some\".tag = 'None'"
            )
            .await,
            1
        );
        let batches = context
            .sql("SELECT value.\"Some\".\"Some\".tag AS tag FROM choices WHERE value.\"Some\".tag = 'Some' ORDER BY key_0")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let tags: Vec<_> = batches
            .iter()
            .flat_map(|batch| {
                batch.column(0).as_string::<i32>().iter().map(|tag| tag.unwrap().to_owned())
            })
            .collect();
        assert_eq!(tags, (0..variants).map(|tag| format!("V{tag}")).collect::<Vec<_>>());
        assert_eq!(
            count(
                &context,
                "SELECT count(*) FROM choices WHERE value.\"Some\".\"Some\".tag = 'V0'"
            )
            .await,
            1
        );
        assert_eq!(
            count(
                &context,
                "SELECT count(*) FROM choices WHERE value.\"Some\".\"Some\".\"V1\" = 1"
            )
            .await,
            1
        );
        let table = snapshot(
            &session,
            Entry::Main(Entry::of(&choices).into_owned()),
            4095,
            tests::fields(
                session.tables(),
                Entry::Main(Entry::of(&choices).into_owned()),
                4093..=4095,
            ),
        );
        let _ = context.register_table("choice_history", Arc::new(table)).unwrap();
        // reason: the first history point reads its state; 4094 and 4095 write it again and
        // leave no row.
        assert_eq!(
            count(&context, "SELECT count(*) FROM choice_history").await,
            i64::from(variants + 2)
        );
    }
}

async fn typed_point(
    session: &Session,
    entry: Entry,
    block: u32,
) -> datafusion::common::Result<(core::ops::RangeInclusive<u32>, ViewTable)> {
    let Entry::Main(shukuzo_core::merkle::Key::Prefix(target_prefix)) = &entry else {
        panic!("typed point requires a prefixed entry");
    };
    let view = session.tables().store.read_view();
    let (through, _) = shukuzo_store::code::state(block);
    let mut charge = shukuzo_core::memory::Charge::default();
    let names =
        view.declared_names(shukuzo_store::code::declared::Kind::Storage, 0..=through).unwrap();
    let mut found = None;
    'search: for (pallet, members) in names {
        for member in members {
            let rows = view
                .declarations(
                    shukuzo_store::code::declared::Kind::Storage,
                    &pallet,
                    &member,
                    through,
                    &mut charge,
                )
                .unwrap();
            if rows.iter().any(|(_, held)| {
                matches!(
                    held,
                    shukuzo_store::code::declared::Held::Typed {
                        declared: Some((definition, _)),
                        retained: _
                    } if matches!(
                        definition.as_ref(),
                        shukuzo_store::code::declared::Definition::Storage { prefix, entry: _ }
                            if prefix == target_prefix
                    )
                )
            }) {
                let name =
                    datafusion::common::TableReference::partial(pallet.as_str(), member.as_str());
                let declared = crate::storage::Declared::read(
                    &view,
                    &name,
                    block,
                    shukuzo_core::memory::Charge::default(),
                )?;
                let (_, own) = declared.point(&name, block, &mut charge)?;
                found = Some(own);
                break 'search;
            }
        }
    }
    let storage = found.expect("declared storage entry");
    let plan = history::point(&statement(session), entry, block, Some(storage), None, None)?;
    let view = ViewTable::new(plan, None);
    Ok((block..=block, view))
}

mod native;

const CHANGED_KEYS: u32 = 32;
const CHANGED_VALUE_BYTES: usize = 8 << 10;

/// The key of `key` in `Ledger.Blobs`.
fn blob(key: u32) -> Vec<u8> {
    [&frame_decode::storage::encode_storage_key_prefix("Ledger", "Blobs")[..], &key.encode()]
        .concat()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_change_replacements_fit_the_retained_working_set() {
    let states = (0..3_u8)
        .map(|block| {
            let mut state = BTreeMap::from([(well_known_keys::CODE.to_vec(), ledger_map())]);
            if block > 0 {
                for key in 0..CHANGED_KEYS {
                    let _ = state.insert(blob(key), vec![block; CHANGED_VALUE_BYTES].encode());
                }
            }
            state
        })
        .collect();
    let (directory, store, _, _) = imported(states, Default::default(), None, &[], false);
    let payload_bytes = usize::try_from(CHANGED_KEYS).unwrap() * CHANGED_VALUE_BYTES;
    // reason: one version of each value plus workspace fits; two versions cannot fit.
    let batches = bounded_changes(&store, payload_bytes * 25 / 16).await.unwrap();
    // reason: blocks 4094 and 4095 each write every key.
    assert_eq!(
        batches[0].column(0).as_primitive::<Int64Type>().value(0),
        2 * i64::from(CHANGED_KEYS)
    );
    drop(Arc::into_inner(store).unwrap());
    drop(directory);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closed_change_counts_leave_predecessors_on_the_node() {
    let value_bytes = 512 << 10;
    let states = (0..3_u8)
        .map(|block| {
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), ledger_map()),
                (blob(0), vec![block + 1; value_bytes].encode()),
            ])
        })
        .collect();
    let (directory, store, _, _) = closed(states, Default::default(), None, &[]);
    // The worker cannot hold even one version. Only the count crosses the socket.
    let limit = value_bytes / 2;
    let batches = bounded_changes(&store, limit).await.unwrap();
    assert_eq!(batches[0].column(0).as_primitive::<Int64Type>().value(0), 2);
    let reader = session(&store, limit).await;
    refused_growth(&reader, "SELECT value FROM Ledger.Blobs VERSION AS OF 4094", "point").await;
    drop(reader);
    drop(Arc::into_inner(store).unwrap());
    drop(directory);
}

async fn bounded_changes(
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
            "SELECT count(*) FROM changes.Ledger.Blobs WHERE block BETWEEN 4093 AND 4095",
            Vec::new(),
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
    let fields = shukuzo_store::schema::raw("key", "value");
    let payload = [&[1][..], &64_u32.to_le_bytes(), &[7; 64]].concat();
    let rows = [2, 3].map(|block| file::Row::try_new(&[], block, &payload, usize::MAX).unwrap());
    let stored = versions(&Entry::Child(Box::default()), &rows);
    let mut reader = history::decode::versions(
        &stored,
        &Entry::Child(Box::default()),
        None,
        history::decode::Decoding {
            scan: None,
            active: &mut None,
            paths: None,
            fields: &fields,
            decoded: crate::table::charge(memory).unwrap(),
            batch_size: core::num::NonZeroUsize::MIN,
            ss58: None,
            errors: None,
            point_block: None,
            view: None,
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
    let value = second.column(3).as_binary::<i32>().values().clone();
    drop((first, second));
    // reason: each allocation keeps its own share; the kept buffer stays charged until it drops.
    assert_eq!(pool.reserved(), value.capacity());
    assert!(value.as_slice().contains(&7));
    drop(value);
    assert_eq!(pool.reserved(), 0);
}

const DECODER_POOL_BYTES: usize = 4 << 20;

#[tokio::test]
async fn typed_output_releases_finished_decoder_workspace() {
    let runtime_code = code(vec![tables::pallet("Ledger", scale_info::meta_type::<Vec<Wide>>())]);
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), runtime_code)]);
    let (_directory, store, _, _) =
        closed(vec![state.clone(), state.clone(), state], Default::default(), None, &[]);
    let name = datafusion::common::TableReference::partial("Ledger", "Value");
    let mut charge = shukuzo_core::memory::Charge::default();
    let declared = crate::storage::Declared::read(
        &store.read_view(),
        &name,
        4093,
        shukuzo_core::memory::Charge::default(),
    )
    .unwrap();
    let (chain, storage) = declared.point(&name, 4093, &mut charge).unwrap();
    let aligned = crate::storage::point_shape(None, &name, &chain, 4093).unwrap();
    let fields = aligned.fields();
    let typed = history::point_typed(storage, Some(aligned));
    let values: Vec<_> = (0..4).map(|_| Wide::Eight([3; 512])).collect();
    let values = values.encode();
    let payload = [&[1][..], &(values.len() as u32).to_le_bytes(), &values].concat();
    let rows = vec![file::Row::try_new(&[], 1, &payload, usize::MAX).unwrap()];
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(DECODER_POOL_BYTES));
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
        move |output| {
            let stored = versions(&Entry::Child(Box::default()), &rows);
            let batches = history::decode::versions(
                &stored,
                &Entry::Child(Box::default()),
                Some(&typed),
                history::decode::Decoding {
                    scan: None,
                    active: &mut None,
                    paths: None,
                    fields: &fields,
                    decoded: crate::table::charge(Arc::clone(output))?,
                    batch_size: core::num::NonZeroUsize::new(1).unwrap(),
                    ss58: None,
                    errors: None,
                    point_block: Some(4093),
                    view: Some(&history::Publication {
                        declarations: store.read_view(),
                        client: crate::boundary::loopback(
                            store.read_view(),
                            store.authority_set().head().unwrap(),
                            None,
                        )
                        .unwrap(),
                    }),
                },
            )?;
            let mut exported = 0;
            Ok(batches.map(move |batch| {
                let batch = batch?;
                assert_eq!(batch.num_rows(), 1);
                assert_eq!(
                    batch
                        .column(1)
                        .as_list::<i32>()
                        .values()
                        .as_struct()
                        .column(0)
                        .as_string::<i32>()
                        .value(0),
                    "Eight"
                );
                let bytes = crate::table::tests::batch_bytes(&batch);
                let live = input.size() + exported + bytes + (64_usize << 10);
                exported += bytes;
                assert!(decoder_pool.reserved() <= live);
                let other = MemoryConsumer::new("next query operator").register(&decoder_pool);
                other.try_grow(DECODER_POOL_BYTES - decoder_pool.reserved())?;
                Ok(batch)
            }))
        },
    )
    .try_collect::<Vec<_>>()
    .await
    .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert!(pool.reserved() > 0);
    let nested = batches[0].column(1).as_list::<i32>().values().as_struct().column(0).slice(0, 1);
    drop(batches);
    assert!(pool.reserved() > 0);
    assert_eq!(nested.as_string::<i32>().value(0), "Eight");
    drop(nested);
    assert_eq!(pool.reserved(), 0);
}

/// The versions of `entry` that `rows` hold.
pub(crate) fn versions<'row>(entry: &Entry, rows: &'row [file::Row]) -> Vec<file::Version<'row>> {
    let body = matches!(entry, Entry::Extrinsics);
    rows.iter().map(|row| if body { row.body_version() } else { row.version() }.unwrap()).collect()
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
        let mut state = BTreeMap::from([(well_known_keys::CODE.to_vec(), runtime.clone())]);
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

pub(crate) fn raw_read(
    statement: &crate::tables::Statement,
    entry: &Entry,
    blocks: core::ops::RangeInclusive<u32>,
    from: u32,
) -> datafusion::common::Result<(
    core::ops::RangeInclusive<u32>,
    datafusion::logical_expr::LogicalPlan,
)> {
    fixture_read(
        statement,
        entry,
        blocks,
        from,
        shukuzo_store::schema::raw("key", "value"),
        None,
        Vec::new(),
    )
}

fn snapshot(
    session: &Session,
    entry: Entry,
    last: u32,
    schema: arrow::datatypes::SchemaRef,
) -> ViewTable {
    let statement = statement(session);
    let blocks = 4093..=last;
    let typed = test_typed(&statement, &entry, &blocks, &schema).unwrap();
    let source = (file::Storage::Snapshot(entry.clone()), 4093..=4093);
    let (blocks, plan) =
        fixture_read(&statement, &entry, blocks, 4094, schema, typed, vec![source]).unwrap();
    crate::status::table(&statement, plan, Some(BTreeSet::from([entry])), blocks).unwrap()
}

fn fixture_read(
    statement: &crate::tables::Statement,
    entry: &Entry,
    blocks: core::ops::RangeInclusive<u32>,
    from: u32,
    schema: arrow::datatypes::SchemaRef,
    typed: Option<Arc<history::Typed>>,
    mut initial: Vec<(file::Storage, core::ops::RangeInclusive<u32>)>,
) -> datafusion::common::Result<(
    core::ops::RangeInclusive<u32>,
    datafusion::logical_expr::LogicalPlan,
)> {
    let captured = captured(statement, entry);
    captured
        .client
        .require(captured.id, BTreeSet::from([entry.clone()]), blocks.clone())
        .map_err(|error| error.into_error().context("history"))?;
    let start = from.max(*blocks.start());
    if start <= *blocks.end() {
        if start == 0 {
            initial.push((file::Storage::Snapshot(entry.clone()), 0..=0));
        }
        let changes = start.max(1);
        if changes <= *blocks.end() {
            initial.push((file::Storage::Changes(entry.clone()), changes..=*blocks.end()));
        }
    }
    let inputs = initial
        .into_iter()
        .map(|(kind, blocks)| history::Input {
            typed: typed.clone(),
            read: history::Read::Range {
                source: history::Source::Captured(Arc::clone(&captured)),
                kind,
                blocks,
            },
        })
        .collect();
    Ok((blocks, history::scan(statement, &schema, inputs)?))
}

fn recipe(
    scan: &history::Scan,
    active: &mut Option<Box<history::decode::Recipe>>,
    block: u32,
) -> Box<history::decode::Recipe> {
    let source = &scan.source;
    let typed = source.inputs.first().unwrap().typed.as_ref().unwrap();
    let mut decoding = history::decode::Decoding {
        scan: Some(scan),
        active,
        paths: source.selection.as_ref().and_then(|(_, paths, _)| paths.as_deref()),
        fields: &source.schema,
        decoded: crate::table::charge(Arc::new(scan.projection_memory.new_empty())).unwrap(),
        batch_size: core::num::NonZeroUsize::MIN,
        ss58: source.ss58,
        errors: None,
        point_block: None,
        view: source.view.as_ref(),
    };
    decoding.recipe(typed, block).unwrap()
}

pub(crate) fn typed_read(
    statement: &crate::tables::Statement,
    entry: &Entry,
    blocks: core::ops::RangeInclusive<u32>,
    from: u32,
    fields: arrow::datatypes::SchemaRef,
) -> datafusion::common::Result<(
    core::ops::RangeInclusive<u32>,
    datafusion::logical_expr::LogicalPlan,
)> {
    let typed = test_typed(statement, entry, &blocks, &fields)?;
    fixture_read(statement, entry, blocks, from, fields, typed, Vec::new())
}

fn test_typed(
    statement: &crate::tables::Statement,
    entry: &Entry,
    blocks: &core::ops::RangeInclusive<u32>,
    fields: &arrow::datatypes::SchemaRef,
) -> datafusion::common::Result<Option<Arc<history::Typed>>> {
    match entry {
        Entry::Main(shukuzo_core::merkle::Key::Prefix(target_prefix)) => {
            let mut charge = shukuzo_core::memory::Charge::default();
            let (through, _) = shukuzo_store::code::state(*blocks.end());
            let names = statement
                .view
                .declared_names(shukuzo_store::code::declared::Kind::Storage, 0..=through)
                .map_err(crate::error::external("history"))?;
            for (pallet, members) in names {
                for member in members {
                    let rows = statement
                        .view
                        .declarations(
                            shukuzo_store::code::declared::Kind::Storage,
                            &pallet,
                            &member,
                            through,
                            &mut charge,
                        )
                        .map_err(crate::error::external("history"))?;
                    let matching = rows.iter().any(|(_, held)| {
                        matches!(
                            held,
                            shukuzo_store::code::declared::Held::Typed {
                                declared: Some((definition, _)),
                                retained: _
                            } if matches!(
                                definition.as_ref(),
                                shukuzo_store::code::declared::Definition::Storage { prefix, entry: _ }
                                    if prefix == target_prefix
                            )
                        )
                    });
                    if matching {
                        let name = datafusion::common::TableReference::partial(
                            pallet.as_str(),
                            member.as_str(),
                        );
                        let declared = crate::storage::Declared::read(
                            &statement.view,
                            &name,
                            *blocks.end(),
                            shukuzo_core::memory::Charge::default(),
                        )?;
                        let runs = declared.runs(&name, blocks, &mut charge)?;
                        let [run] = runs.as_slice() else {
                            panic!("the entry has one declaration in this fixture")
                        };
                        return Ok(Some(history::point_typed(Arc::clone(&run.declared), None)));
                    }
                }
            }
            Ok(None)
        }
        Entry::Extrinsics => {
            if !fields.field_with_name("value").is_ok_and(|field| {
                matches!(field.data_type(), arrow::datatypes::DataType::Struct(_))
            }) {
                return Ok(None);
            }
            Ok(Some(history::bodies(
                crate::storage::BodySource::new(
                    &statement.view,
                    &datafusion::common::TableReference::bare("extrinsics"),
                    Some("address and extensions"),
                ),
                None,
                None,
            )))
        }
        Entry::Main(_) | Entry::Child(_) | Entry::Index(_) => Ok(None),
    }
}

pub(crate) fn table(
    statement: &crate::tables::Statement,
    entry: Entry,
    blocks: core::ops::RangeInclusive<u32>,
    schema: arrow::datatypes::SchemaRef,
) -> datafusion::common::Result<(core::ops::RangeInclusive<u32>, ViewTable)> {
    let from = *blocks.start();
    let (_, plan) = typed_read(statement, &entry, blocks.clone(), from, schema)?;
    let table =
        crate::status::table(statement, plan, Some(BTreeSet::from([entry])), blocks.clone())?;
    Ok((blocks, table))
}

#[test]
fn integer_arithmetic_reports_overflow_before_returning_values() {
    let (_directory, store, _, _document) = store(1, None);
    for sql in [
        "SELECT CAST(18446744073709551615 AS BIGINT UNSIGNED) + CAST(1 AS BIGINT UNSIGNED)",
        "SELECT CAST(18446744073709551615 AS BIGINT UNSIGNED) * CAST(2 AS BIGINT UNSIGNED)",
        "SELECT v.x + CAST(1 AS BIGINT UNSIGNED) FROM (VALUES (CAST(18446744073709551615 AS BIGINT UNSIGNED))) v(x)",
        "SELECT key FROM keys(CAST(18446744073709551615 AS BIGINT UNSIGNED) + CAST(1 AS BIGINT UNSIGNED)) WHERE block = 4094",
    ] {
        let session = futures::executor::block_on(session(&store, 64 << 20));
        let error = match session.execute(sql, Vec::new()) {
            Err(error) => format!("{error}"),
            Ok(mut reader) => format!("{}", reader.find_map(Result::err).unwrap()),
        };
        assert!(error.to_ascii_lowercase().contains("overflow"), "{sql}: {error}");
    }
    let query = "SELECT CAST(0 AS BIGINT UNSIGNED) - CAST(1 AS BIGINT UNSIGNED), \
                 CAST(0 AS INT UNSIGNED) - CAST(4294967295 AS INT UNSIGNED), \
                 x - y, y - x, sum(x - y) OVER () \
                 FROM (VALUES (CAST(0 AS BIGINT UNSIGNED), \
                 CAST(18446744073709551615 AS BIGINT UNSIGNED))) AS t(x, y)";
    let session = futures::executor::block_on(session(&store, 64 << 20));
    let mut reader = session.execute(query, Vec::new()).unwrap();
    let batch = reader.next().unwrap().unwrap();
    let max = i128::from(u64::MAX);
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(
        ScalarValue::try_from_array(batch.column(0), 0).unwrap(),
        ScalarValue::Decimal128(Some(-1), 20, 0)
    );
    assert_eq!(
        ScalarValue::try_from_array(batch.column(1), 0).unwrap(),
        ScalarValue::Int64(Some(-i64::from(u32::MAX)))
    );
    for (column, expected) in [(2, -max), (3, max)] {
        assert_eq!(
            ScalarValue::try_from_array(batch.column(column), 0).unwrap(),
            ScalarValue::Decimal128(Some(expected), 20, 0)
        );
    }
    assert_eq!(batch.column(4).as_primitive::<arrow::datatypes::Decimal128Type>().value(0), -max);
    assert!(reader.next().is_none());
}

#[tokio::test]
async fn using_columns_keep_their_common_type() {
    let (_directory, store, _, _) = store(1, Some(42));
    let mut session = session(&store, 64 << 20).await;
    let joined = "FROM (VALUES (8870605, 1, 0)) AS c(block, extrinsic, call)
                  JOIN (VALUES (8870605, 1)) AS e(block, extrinsic) USING (block, extrinsic)";
    let address = AccountId32::new([7; 32]).to_ss58check_with_version(42_u16.into());
    for (sql, expected) in [
        (
            String::from(
                "SELECT CAST(block AS VARCHAR) AS block FROM (VALUES (1)) AS t(block)
                 ORDER BY block = '1'",
            ),
            ScalarValue::Utf8(Some(String::from("1"))),
        ),
        (
            format!("SELECT block = 8870605 {joined} WHERE c.block = 8870605 AND call = 0"),
            ScalarValue::Boolean(Some(true)),
        ),
        (
            format!("SELECT block / 1e9 {joined}"),
            ScalarValue::Decimal128(Some(88_706_050_000_000), 36, 16),
        ),
        (
            format!("SELECT (block + 1) / 1e9 {joined}"),
            ScalarValue::Decimal128(Some(88_706_060_000_000), 36, 16),
        ),
        (
            String::from(
                "WITH t AS (SELECT CAST(0 AS BIGINT UNSIGNED) AS block)
                 SELECT block - CAST(1 AS BIGINT UNSIGNED) FROM t a JOIN t b USING (block)",
            ),
            ScalarValue::Decimal128(Some(-1), 20, 0),
        ),
        (
            format!(
                "WITH accounts AS (SELECT from_ss58('{address}') AS account)
                 SELECT account = '0x{}' AND account = from_ss58('{address}')
                 FROM accounts a JOIN accounts b USING (account)",
                "07".repeat(32)
            ),
            ScalarValue::Boolean(Some(true)),
        ),
    ] {
        let batch = rows(&mut session, &sql).await;
        assert_eq!(batch.num_rows(), 1, "{sql}");
        assert_eq!(ScalarValue::try_from_array(batch.column(0), 0).unwrap(), expected, "{sql}");
    }
    let mixed = "FROM (SELECT 1 AS block) a JOIN (SELECT CAST(1 AS INT) AS block) b USING (block)";
    for sql in [
        format!("SELECT c.block {joined} WHERE block = 8870605 AND call = 0"),
        format!("SELECT block = 1 {mixed}"),
        format!("SELECT block / 1e9 {mixed}"),
        String::from(
            "SELECT block FROM (VALUES (1)) AS c(block)
             JOIN (VALUES (1)) AS e(block) ON c.block = e.block",
        ),
    ] {
        let error = session.prepare(&sql, Vec::new(), false).await.unwrap_err();
        assert_eq!(
            crate::wording(&error).to_string(),
            "column block is in more than one relation",
            "{sql}"
        );
    }
}

#[test]
fn unsigned_differences_use_the_bound_parameter_type() {
    let (_directory, store) = genesis_store(1);
    let mut results = Vec::new();
    for (sql, value) in [
        ("SELECT CAST(0 AS BIGINT UNSIGNED) - $1", ScalarValue::UInt64(Some(1))),
        ("SELECT block - $1 FROM blocks WHERE block = 0", ScalarValue::UInt32(Some(1))),
        ("SELECT CAST(0 AS BIGINT UNSIGNED) - $1", ScalarValue::UInt64(Some(0))),
        ("SELECT CAST(0 AS BIGINT) - $1", ScalarValue::Int64(Some(-1))),
    ] {
        let session = futures::executor::block_on(session(&store, 64 << 20));
        let result = session.execute(sql, vec![value.into()]);
        results.push(
            result
                .and_then(|mut rows| {
                    ScalarValue::try_from_array(rows.next().unwrap()?.column(0), 0)
                })
                .map_err(|error| error.to_string()),
        );
    }
    assert_eq!(
        results,
        [
            Ok(ScalarValue::Decimal128(Some(-1), 20, 0)),
            Ok(ScalarValue::Int64(Some(-1))),
            Ok(ScalarValue::Decimal128(Some(0), 20, 0)),
            Ok(ScalarValue::Int64(Some(1))),
        ]
    );
}

#[test]
fn integer_sums_use_exact_decimals() {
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
        let session = futures::executor::block_on(session(&store, 64 << 20));
        let mut reader = session.execute(&sql, Vec::new()).unwrap();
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

#[test]
fn sql_rejects_ambiguous_struct_member_names() {
    let (_directory, store, _, _document) = store(1, None);
    for sql in [
        "SELECT named_struct('name', 1, 'name', 2)",
        "SELECT {'name': 1, 'name': 2}",
        "SELECT get_field(named_struct('name', 1, 'name', 2), 'name')",
    ] {
        let session = futures::executor::block_on(session(&store, 64 << 20));
        let error = match session.execute(sql, Vec::new()) {
            Err(error) => format!("{error}"),
            Ok(mut reader) => format!("{}", reader.find_map(Result::err).unwrap()),
        };
        assert!(error.contains("duplicate struct member \"name\""), "{sql}: {error}");
    }
}

#[test]
fn integer_sums_preserve_decimal_inputs_and_refuse_sliding_distinct() {
    let (_directory, store, _, _document) = store(1, None);
    let statement = futures::executor::block_on(session(&store, 64 << 20));
    let sql = "SELECT sum(x) FROM (VALUES (CAST(340282366920938463463374607431768211455 AS DECIMAL(39,0))), (CAST(340282366920938463463374607431768211455 AS DECIMAL(39,0)))) v(x)";
    let mut reader = statement.execute(sql, Vec::new()).unwrap();
    let batch = reader.next().unwrap().unwrap();
    assert_eq!(batch.num_rows(), 1);
    let expected = "680564733841876926926749214863536422910".parse::<i256>().unwrap();
    assert_eq!(
        ScalarValue::try_from_array(batch.column(0), 0).unwrap(),
        ScalarValue::Decimal256(Some(expected), 49, 0)
    );
    assert!(reader.next().is_none());
    drop(reader);

    let statement = futures::executor::block_on(session(&store, 64 << 20));
    let sql = "SELECT sum(DISTINCT x) OVER (ORDER BY x ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM (VALUES (1), (2), (3)) v(x)";
    let error = match statement.execute(sql, Vec::new()) {
        Err(error) => format!("{error}"),
        Ok(mut reader) => format!("{}", reader.find_map(Result::err).unwrap()),
    };
    assert!(error.contains("SUM(DISTINCT) over sliding window frames"), "{error}");
}

async fn ordered_rows(session: &Session, sql: &str) -> RecordBatch {
    let (plan, stream) = executed(session, sql).await;
    let display = datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
    assert!(!display.contains("SortExec"), "{sql}: {display}");
    let batches: Vec<_> = stream.try_collect().await.unwrap();
    arrow::compute::concat_batches(&plan.schema(), &batches).unwrap()
}
