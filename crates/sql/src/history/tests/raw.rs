use crate::history::tests::{Tree, closed, code};
use crate::history::{Relation, tests};
use crate::session::{Head, Session};
use crate::{history, state};
use arrow::array::{Array as _, AsArray as _};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{Transformed, TreeNode as _, TreeNodeRecursion};
use datafusion::common::{ParamValues, ScalarValue};
use datafusion::dataframe::DataFrame;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool as _, PeakRecordingPool};
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties as _, SendableRecordBatchStream,
};
use datafusion::prelude::{col, lit};
use frame_decode::storage::encode_storage_key_prefix;
use frame_metadata::v14;
use parity_scale_codec::Encode as _;
use parking_lot::Mutex;
use scale_info::{TypeInfo as _, meta_type};
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_store::chain::Request;
use shukuzo_store::file::{self, Kind};
use shukuzo_store::pruning::Pruning;
use shukuzo_store::{Store, Unfinalized};
use shukuzo_test_support::spec;
use sp_core::crypto::AccountId32;
use sp_runtime::traits::BlakeTwo256;
use sp_storage::well_known_keys::CODE;
use sp_storage::{ChildInfo, StateVersion};
use sp_trie::{LayoutV1, Trie as _, TrieConfiguration as _, TrieMut as _};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

#[derive(Debug)]
struct Count {
    source: Arc<dyn PartitionStream>,
    executions: Arc<Mutex<Vec<usize>>>,
}

impl PartitionStream for Count {
    fn schema(&self) -> &SchemaRef {
        self.source.schema()
    }

    fn execute(&self, ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        self.executions.lock().push(Arc::as_ptr(&self.source).cast::<()>() as usize);
        self.source.execute(ctx)
    }
}

async fn collect(frame: DataFrame, executions: &Arc<Mutex<Vec<usize>>>) -> Vec<RecordBatch> {
    collect_planned(frame, executions).await.0
}

/// The batches of `frame` and its executed plan; `executions` gains each execution of its history
/// scans and state folds.
async fn collect_planned(
    frame: DataFrame,
    executions: &Arc<Mutex<Vec<usize>>>,
) -> (Vec<RecordBatch>, Arc<dyn ExecutionPlan>) {
    let context = Arc::new(frame.task_ctx());
    let plan = frame.create_physical_plan().await.unwrap();
    let plan = plan
        .transform_up(|plan| {
            let Some(source) = plan.downcast_ref::<history::Scan>() else {
                return Ok(Transformed::no(plan));
            };
            let raw = Arc::new(source.source.as_ref().clone());
            let counted = StreamingTableExec::try_new(
                Arc::clone(&source.source.schema),
                vec![Arc::new(Count { source: raw, executions: Arc::clone(executions) })],
                None,
                Vec::new(),
                false,
                None,
            )?;
            let counted: Arc<dyn ExecutionPlan> = Arc::new(counted);
            Ok(Transformed::yes(counted))
        })
        .unwrap()
        .data;
    let batches = datafusion::physical_plan::collect(Arc::clone(&plan), context).await.unwrap();
    let _ = plan
        .apply(|node| {
            if node.name() == "State" {
                // reason: each execution of a fold registers its counters once.
                let runs = tests::metric(node, "rows_read").len();
                executions
                    .lock()
                    .extend(core::iter::repeat_n(Arc::as_ptr(node).cast::<()>().addr(), runs));
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
    (batches, plan)
}

/// The sum of the metric `name` over the nodes of `plan`.
fn total(plan: &Arc<dyn ExecutionPlan>, name: &str) -> usize {
    tests::metric(plan, name).into_iter().sum()
}

async fn filtered(
    context: &datafusion::prelude::SessionContext,
    schema: &SchemaRef,
    predicate: &datafusion::logical_expr::Expr,
) -> (Vec<RecordBatch>, Arc<dyn ExecutionPlan>) {
    let ordered = |frame: DataFrame| {
        frame
            .filter(predicate.clone())
            .unwrap()
            .sort(vec![
                col("child_trie_key").sort(true, true),
                col("key").sort(true, true),
                col("from_block").sort(true, true),
            ])
            .unwrap()
    };
    let expected = ordered(context.table("unfiltered").await.unwrap()).collect().await.unwrap();
    let (actual, plan) = collect_planned(
        ordered(context.table("state").await.unwrap()),
        &Arc::new(Mutex::new(Vec::new())),
    )
    .await;
    assert_eq!(
        arrow::compute::concat_batches(schema, &actual).unwrap(),
        arrow::compute::concat_batches(schema, &expected).unwrap(),
        "{predicate}"
    );
    (expected, plan)
}

fn key(name: &str) -> Vec<u8> {
    encode_storage_key_prefix("Storage", name).to_vec()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_index_batches_refuse_and_release_query_memory() {
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::execution::session_state::SessionStateBuilder;
    use futures::StreamExt as _;

    async fn released(pool: &Arc<GreedyMemoryPool>) {
        tokio::time::timeout(core::time::Duration::from_secs(5), async {
            while pool.reserved() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
    let runtime = code(vec![v14::PalletMetadata {
        name: "Ledger",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Storage",
            entries: ["Map", "Other"]
                .into_iter()
                .map(|name| v14::StorageEntryMetadata {
                    name,
                    modifier: v14::StorageEntryModifier::Optional,
                    ty: v14::StorageEntryType::Map {
                        hashers: vec![v14::StorageHasher::Identity; 2],
                        key: meta_type::<(AccountId32, u32)>(),
                        value: meta_type::<u32>(),
                    },
                    default: Vec::new(),
                    docs: Vec::new(),
                })
                .collect(),
        }),
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index: 7,
    }]);
    let before = BTreeMap::from([(CODE.to_vec(), runtime)]);
    let mut after = before.clone();
    let prefix = key("Map");
    for account in 0..128_u32 {
        let suffix = (AccountId32::new([0; 32]), account).encode();
        let _ = after.insert([prefix.as_slice(), &suffix].concat(), account.encode());
    }
    let states = [before, after];
    let (_directory, store, headers, mut authority, _) =
        tests::runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
    assert_eq!(tests::close(&store), Some(4093..=4093));
    tests::runtimes::append(&store, &mut authority, &headers[1], &states[0], &states[1]);
    let session = tests::session(&store, 64 << 20).await;
    let index = Entry::Index(scale_info::Path {
        segments: AccountId32::type_info().path.segments.into_iter().map(str::to_owned).collect(),
    });
    let mut planning = crate::tables::Statement::capture(
        session.tables(),
        &session.state().runtime_env().memory_pool,
        &[shukuzo_store::import::Requested {
            entries: Some(BTreeSet::from([index.clone()])),
            blocks: 4094..=4094,
        }],
    );
    let planning_pool = Arc::new(GreedyMemoryPool::new(64 << 20));
    planning.pool = planning_pool.clone();
    let value = ScalarValue::Binary(Some(vec![0; 32]));
    let table = || crate::index::table(&planning, index.clone(), &value, 4094..=4094);
    let first = table().unwrap();
    assert!(planning_pool.reserved() > 0);
    drop(first);
    planning.inputs.lock().clear();
    assert_eq!(planning_pool.reserved(), 0);
    let planning_refused = Arc::new(GreedyMemoryPool::new(1024));
    planning.pool = planning_refused.clone();
    let error = crate::index::table(&planning, index.clone(), &value, 4094..=4094).unwrap_err();
    assert!(shukuzo_core::error::report(&error).contains("memory"), "{error}");
    assert_eq!(planning_refused.reserved(), 0);
    planning.pool = planning_pool.clone();
    let plan =
        crate::index::table(&planning, index, &value, 4094..=4094).unwrap().logical_plan().clone();
    let frame = |pool: Arc<GreedyMemoryPool>| {
        DataFrame::new(
            SessionStateBuilder::new_from_existing(session.state().clone())
                .with_config(session.state().config().clone().with_batch_size(7))
                .with_runtime_env(
                    RuntimeEnvBuilder::new().with_memory_pool(pool).build_arc().unwrap(),
                )
                .build(),
            plan.clone(),
        )
    };
    let pool = Arc::new(GreedyMemoryPool::new(64 << 20));
    let batches = frame(pool.clone()).collect().await.unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 128);
    assert!(batches.iter().all(|batch| batch.num_rows() <= 7));
    assert!(pool.reserved() > 0);
    drop(batches);
    released(&pool).await;
    let refused = Arc::new(GreedyMemoryPool::new(1024));
    let error = frame(refused.clone()).collect().await.unwrap_err();
    assert!(
        shukuzo_core::error::report(&error).contains("memory"),
        "{}",
        shukuzo_core::error::report(&error)
    );
    released(&refused).await;
    let mut stream = frame(pool.clone()).execute_stream().await.unwrap();
    assert!((1..=7).contains(&stream.next().await.unwrap().unwrap().num_rows()));
    drop(stream);
    released(&pool).await;
    let batches = frame(pool.clone()).collect().await.unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 128);
    drop(batches);
    released(&pool).await;
}

#[tokio::test]
async fn bounded_open_history_survives_append_and_closing() {
    let runtime = code(vec![v14::PalletMetadata {
        name: "Ledger",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Storage",
            entries: ["Map", "Other"]
                .into_iter()
                .map(|name| v14::StorageEntryMetadata {
                    name,
                    modifier: v14::StorageEntryModifier::Optional,
                    ty: v14::StorageEntryType::Map {
                        hashers: vec![v14::StorageHasher::Identity],
                        key: meta_type::<AccountId32>(),
                        value: meta_type::<u32>(),
                    },
                    default: Vec::new(),
                    docs: Vec::new(),
                })
                .collect(),
        }),
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index: 7,
    }]);
    let prefix = key("Map");
    let first = [prefix.clone(), vec![7; 32]].concat();
    let second = [prefix.clone(), vec![8; 32]].concat();
    let before = BTreeMap::from([(CODE.to_vec(), runtime), (first.clone(), 10_u32.encode())]);
    let mut middle = before.clone();
    let _ = middle.insert(first.clone(), 11_u32.encode());
    let _ = middle.insert(second.clone(), 21_u32.encode());
    let mut after = middle.clone();
    let _ = after.remove(&first);
    let mut last = after.clone();
    let _ = last.insert([prefix.clone(), vec![9; 32]].concat(), 31_u32.encode());
    let states = [before, middle, after, last];
    let (directory, store, headers, mut authority, document) =
        tests::runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
    assert_eq!(tests::close(&store), Some(4093..=4093));
    tests::runtimes::append(&store, &mut authority, &headers[1], &states[0], &states[1]);
    let session = tests::session(&store, 64 << 20).await;
    let plan = session
        .prepare(
            r#"SELECT value FROM "Ledger"."Map" ORDER BY value"#,
            ParamValues::List(Vec::new()),
            false,
        )
        .await
        .map(|(plan, _)| plan)
        .unwrap();
    let entry = Entry::Main(Entry::of(&prefix).into_owned());
    let captured = store
        .history(
            session.head(),
            &[shukuzo_store::import::Requested {
                entries: Some(BTreeSet::from([entry.clone()])),
                blocks: 4094..=4094,
            }],
            None,
        )
        .unwrap();
    let mut files = Vec::new();
    let _ = captured
        .files(&entry, 4094..=4094, |kind, blocks| {
            files.push((kind.clone(), blocks));
            Ok(())
        })
        .unwrap();
    assert_eq!(files.len(), 1);
    let (_, raw) = history::read(
        &tests::statement(&session),
        entry.clone(),
        4094..=4094,
        4094,
        &Relation::Raw,
        None,
    )
    .unwrap();
    let index = scale_info::Path {
        segments: AccountId32::type_info().path.segments.into_iter().map(str::to_owned).collect(),
    };
    let selected = crate::tables::Statement::capture(
        session.tables(),
        &session.state().runtime_env().memory_pool,
        &[shukuzo_store::import::Requested {
            entries: Some(BTreeSet::from([Entry::Index(index.clone())])),
            blocks: 4094..=4094,
        }],
    );
    let indexed = crate::index::table(
        &selected,
        Entry::Index(selected.tables.store.chain().extension().index_path(&index).clone()),
        &ScalarValue::Binary(Some(vec![8; 32])),
        4094..=4094,
    )
    .unwrap();
    tests::runtimes::append(&store, &mut authority, &headers[2], &states[1], &states[2]);
    assert_eq!(tests::close(&store), Some(4094..=4095));
    let rows = DataFrame::new(session.state().clone(), plan).collect().await.unwrap();
    let values: Vec<_> = rows
        .iter()
        .flat_map(|batch| {
            batch.column(0).as_primitive::<arrow::datatypes::UInt32Type>().values().iter().copied()
        })
        .collect();
    assert_eq!(values, [11, 21]);
    let raw_rows = DataFrame::new(session.state().clone(), raw).collect().await.unwrap();
    assert_eq!(raw_rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    let index_rows = DataFrame::new(session.state().clone(), indexed.logical_plan().clone())
        .collect()
        .await
        .unwrap();
    assert_eq!(index_rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    let mut scan =
        captured.scan(&Kind::Storage(file::Storage::Changes(entry.clone())), 4094..=4094).unwrap();
    let mut scanned = Vec::new();
    while let Some(batch) =
        scan.read_with(&mut shukuzo_core::memory::Charge::default(), &|_| Ok(()), None).unwrap()
    {
        scanned.push(
            shukuzo_store::import::batch(
                &entry,
                &tests::versions(&entry, &batch),
                shukuzo_store::import::Keys::Complete,
                shukuzo_store::import::Empty::Include,
            )
            .unwrap(),
        );
    }
    assert_eq!(scanned.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    drop(scan);
    let latest = tests::session(&store, 64 << 20).await;
    let plan = latest
        .prepare(r#"SELECT value FROM "Ledger"."Map""#, ParamValues::List(Vec::new()), false)
        .await
        .map(|(plan, _)| plan)
        .unwrap();
    let latest_rows = DataFrame::new(latest.state().clone(), plan).collect().await.unwrap();
    assert_eq!(latest_rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert_eq!(
        latest_rows[0].column(0).as_primitive::<arrow::datatypes::UInt32Type>().value(0),
        21
    );
    let released = Arc::downgrade(&store);
    drop(files);
    drop(captured);
    drop(indexed);
    drop(selected);
    drop(session);
    drop(latest);
    drop(store);
    assert!(released.upgrade().is_none());
    let store = tests::reopen(directory.path(), &document);
    tests::runtimes::append(&store, &mut authority, &headers[3], &states[2], &states[3]);
    let session = tests::session(&store, 64 << 20).await;
    let plan = session
        .prepare(
            r#"SELECT value FROM "Ledger"."Map" ORDER BY value"#,
            ParamValues::List(Vec::new()),
            false,
        )
        .await
        .map(|(plan, _)| plan)
        .unwrap();
    let reopened_rows = DataFrame::new(session.state().clone(), plan).collect().await.unwrap();
    let reopened_values: Vec<_> = reopened_rows
        .iter()
        .flat_map(|batch| {
            batch.column(0).as_primitive::<arrow::datatypes::UInt32Type>().values().iter().copied()
        })
        .collect();
    assert_eq!(reopened_values, [21, 31]);
    let (_, changes) =
        history::read(&tests::statement(&session), entry, 4096..=4096, 4096, &Relation::Raw, None)
            .unwrap();
    let change_rows = DataFrame::new(session.state().clone(), changes).collect().await.unwrap();
    assert_eq!(change_rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    let change_values: Vec<_> = change_rows
        .iter()
        .flat_map(|batch| {
            batch
                .column_by_name("value")
                .unwrap()
                .as_binary::<i32>()
                .iter()
                .map(|value| value.map(<[u8]>::to_vec))
        })
        .collect();
    assert_eq!(change_values, [Some(31_u32.encode())]);
}

#[tokio::test]
async fn open_storage_diff_selects_the_requested_states() {
    let runtime = code(Vec::new());
    let states: Vec<_> = (0..65_u64)
        .map(|value| {
            BTreeMap::from([(CODE.to_vec(), runtime.clone()), (b"value".to_vec(), value.encode())])
        })
        .collect();
    let (_directory, store, headers, mut authority, _) =
        tests::runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
    assert_eq!(tests::close(&store), Some(4093..=4093));
    tests::runtimes::append_remaining(&store, &mut authority, &headers, &states);
    let session = tests::session(&store, 64 << 20).await;
    for _ in 0..4 {
        let plan = session
            .prepare(
                "SELECT previous_value, value FROM storage_diff(4156,4157) WHERE key=X'76616c7565'",
                ParamValues::List(Vec::new()),
                false,
            )
            .await
            .map(|(plan, _)| plan)
            .unwrap();
        let batches = DataFrame::new(session.state().clone(), plan).collect().await.unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        assert_eq!(batches[0].column(0).as_binary::<i32>().value(0), 63_u64.encode());
        assert_eq!(batches[0].column(1).as_binary::<i32>().value(0), 64_u64.encode());
    }
}

/// A storage difference's rows: each trie's key, as `storage_diff`'s `child_trie_key` names it,
/// with its value at the lower and at the upper block.
type Difference = BTreeMap<(Vec<u8>, Vec<u8>), (Option<Vec<u8>>, Option<Vec<u8>>)>;

/// The difference of the states at `from` and `to` as the store's transition keys name its keys,
/// as `archive_v1_storageDiff` reads them: each candidate of the main trie and of every child
/// trie whose root is a main candidate, where its values at both blocks differ.
fn transition_difference(store: &Store, from: u32, to: u32) -> Difference {
    use core::ops::ControlFlow;
    use sc_client_api::StateBackend as _;
    let state = |number| {
        let hash = sc_client_api::blockchain::HeaderBackend::hash(store, number).unwrap().unwrap();
        sc_client_api::Backend::state_at(
            store,
            hash,
            sc_client_api::backend::TrieCacheContext::Untrusted,
        )
        .unwrap()
    };
    let (previous, state) = (state(from), state(to));
    let ControlFlow::Continue(Some(candidates)) =
        state.transition_keys(&previous, from, &|| false).unwrap()
    else {
        panic!("transitions {from}..={to} are complete")
    };
    let keys = |child: Option<&ChildInfo>| {
        let mut keys = Vec::new();
        while let ControlFlow::Continue(Some(key)) =
            candidates.next(child, b"", keys.last().map(Vec::as_slice), &|| false).unwrap()
        {
            keys.push(key);
        }
        keys
    };
    let mut difference = Difference::new();
    let mut children = Vec::new();
    for key in keys(None) {
        if let Some(child) =
            key.strip_prefix(sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX)
        {
            children.push(ChildInfo::new_default(child));
        }
        let values = (previous.storage(&key).unwrap(), state.storage(&key).unwrap());
        if values.0 != values.1 {
            let _ = difference.insert((Vec::new(), key), values);
        }
    }
    for child in children {
        for key in keys(Some(&child)) {
            let values = (
                previous.child_storage(&child, &key).unwrap(),
                state.child_storage(&child, &key).unwrap(),
            );
            if values.0 != values.1 {
                let _ = difference.insert((child.prefixed_storage_key().to_vec(), key), values);
            }
        }
    }
    difference
}

/// `storage_diff(a, b)` is the difference of the states at `a` and `b` for every block and
/// across closed files and open rows: through a runtime upgrade, deletions and recreations, an
/// entry created and an entry emptied, and an empty diff of a block with itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn storage_diff_is_the_difference_of_the_two_states() {
    let runtimes = [
        code(Vec::new()),
        code(vec![v14::PalletMetadata {
            name: "Ledger",
            storage: None,
            calls: None,
            event: None,
            constants: Vec::new(),
            error: None,
            index: 0,
        }]),
    ];
    let states: Vec<BTreeMap<Vec<u8>, Vec<u8>>> = (0..72_u32)
        .map(|block| {
            let mut state = BTreeMap::from([
                (CODE.to_vec(), runtimes[usize::from(block >= 40)].clone()),
                (b"counter".to_vec(), block.encode()),
                (b"static".to_vec(), vec![7]),
            ]);
            for item in 0..8_u32 {
                if (block + item) % 5 != 0 {
                    let _ = state.insert(
                        [key("Map"), item.encode()].concat(),
                        (block / (item + 1)).encode(),
                    );
                }
                if block < 50 {
                    let _ = state.insert([key("Gone"), item.encode()].concat(), vec![1]);
                }
                if block >= 20 {
                    let _ =
                        state.insert([key("Late"), item.encode()].concat(), (block / 9).encode());
                }
            }
            state
        })
        .collect();
    let (_directory, store, headers, mut authority, _) =
        tests::runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
    tests::runtimes::append_remaining(&store, &mut authority, &headers, &states);
    let mut session = tests::session(&store, 64 << 20).await;
    let last = 4093 + states.len() as u32 - 1;
    let pairs = (4093..last).map(|block| (block, block + 1)).chain([
        (4093, last),
        (4100, 4140),
        (4130, 4150),
        (4120, 4120),
    ]);
    for (from, to) in pairs {
        let (before, after) = (&states[(from - 4093) as usize], &states[(to - 4093) as usize]);
        let expected: Vec<_> = before
            .keys()
            .chain(after.keys())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .filter(|key| before.get(*key) != after.get(*key))
            .map(|key| (key.clone(), before.get(key).cloned(), after.get(key).cloned()))
            .collect();
        let batch = tests::rows(
            &mut session,
            &format!(
                "SELECT child_trie_key, key, previous_value, value FROM storage_diff({from}, {to}) ORDER BY key"
            ),
        )
        .await;
        let binary = |column: usize, row: usize| {
            let array = batch.column(column).as_binary::<i32>();
            if array.is_valid(row) { Some(array.value(row).to_vec()) } else { None }
        };
        let actual: Vec<_> = (0..batch.num_rows())
            .map(|row| {
                assert_eq!(binary(0, row), Some(Vec::new()));
                (binary(1, row).unwrap(), binary(2, row), binary(3, row))
            })
            .collect();
        assert_eq!(actual, expected, "storage_diff({from}, {to})");
        let actual: Difference = actual
            .into_iter()
            .map(|(key, before, after)| ((Vec::new(), key), (before, after)))
            .collect();
        assert_eq!(
            transition_difference(&store, from, to),
            actual,
            "transition keys {from}..={to}"
        );
    }
}

/// The rows of `sql` planned now and run once `between` has run, or the error of either.
async fn run_after(
    session: &Session,
    sql: &str,
    between: impl FnOnce(),
) -> Result<RecordBatch, String> {
    let (plan, _) = session
        .prepare(sql, ParamValues::List(Vec::new()), false)
        .await
        .map_err(|error| shukuzo_core::error::report(&error))?;
    between();
    let schema = Arc::new(plan.schema().as_arrow().clone());
    let batches = DataFrame::new(session.state().clone(), plan)
        .collect()
        .await
        .map_err(|error| shukuzo_core::error::report(&error))?;
    Ok(arrow::compute::concat_batches(&schema, &batches).unwrap())
}

/// A storage difference serves its lower block, where it reads the values its keys held, the
/// keys of an entry emptied after it among them. The capture keeps its answer when removal
/// advances the first kept block. Later plans refuse below that floor, including after reopen,
/// and a difference from the first kept block returns its earlier rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn storage_diff_below_the_kept_history_refuses() {
    let states: Vec<BTreeMap<Vec<u8>, Vec<u8>>> = (0..12_u32)
        .map(|block| {
            let mut state = BTreeMap::from([
                (CODE.to_vec(), code(Vec::new())),
                (b"counter".to_vec(), block.encode()),
            ]);
            if block < 6 {
                for item in 0..4_u32 {
                    let _ = state.insert([key("Gone"), item.encode()].concat(), vec![1]);
                }
            }
            state
        })
        .collect();
    let (directory, store, headers, mut authority, document) =
        tests::runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
    tests::runtimes::append_remaining(&store, &mut authority, &headers, &states);
    let diff = |from: u32| {
        format!("SELECT key, previous_value, value FROM storage_diff({from}, 4100) ORDER BY key")
    };
    let refused = |result: Result<RecordBatch, String>| {
        let error = result.unwrap_err();
        assert!(error.contains("no history is kept at block 4097"), "{error}");
    };
    let session = tests::session(&store, 64 << 20).await;
    let below = run_after(&session, &diff(4097), || {}).await.unwrap();
    assert!(below.num_rows() > 4, "the emptied entry's keys and the counter differ");
    let kept = run_after(&session, &diff(4098), || {}).await.unwrap();
    assert_eq!(
        run_after(&session, &diff(4097), || {
            store.record_first_kept_test(4098).unwrap();
        })
        .await
        .unwrap(),
        below,
    );
    refused(run_after(&session, &diff(4097), || {}).await);
    assert_eq!(run_after(&session, &diff(4098), || {}).await.unwrap(), kept);
    drop(session);
    drop(store);
    let store = tests::reopen(directory.path(), &document);
    let session = tests::session(&store, 64 << 20).await;
    refused(run_after(&session, &diff(4097), || {}).await);
    assert_eq!(run_after(&session, &diff(4098), || {}).await.unwrap(), kept);
}

/// A diff reads each changed key's value at its first block through a reader whose workspace
/// lasts only that read: a diff of many keys over closed files fits a pool far below their sum.
#[tokio::test]
async fn storage_diff_holds_one_value_read_at_a_time() {
    let map = |number: u32| [key("Map"), number.encode()].concat();
    let before: BTreeMap<_, _> = (0..1024)
        .map(|number| (map(number), vec![1]))
        .chain([(CODE.to_vec(), code(Vec::new()))])
        .collect();
    let mut after = before.clone();
    for number in 0..1024 {
        let _ = after.insert(map(number), vec![2]);
    }
    let (_directory, store, _proven, _document) =
        closed(vec![before, after.clone(), after], Default::default(), None, true, &[], &[]);
    let mut session = tests::session(&store, 2 << 20).await;
    let batch = tests::rows(&mut session, "SELECT count(*) FROM storage_diff(4093, 4094)").await;
    assert_eq!(batch.column(0).as_primitive::<arrow::datatypes::Int64Type>().value(0), 1024);
}

/// A read of one entry selects the availability of that entry alone, however many entries the
/// store keeps beside it: in a capture of every entry, its rows name no other.
#[tokio::test]
async fn an_entry_read_selects_its_own_availability() {
    let entry = |number: u32| key(&format!("Entry{number}"));
    let state: BTreeMap<_, _> = (0..64)
        .map(|number| (entry(number), number.encode()))
        .chain([(CODE.to_vec(), code(Vec::new()))])
        .collect();
    let (_directory, store, _proven, _document) =
        closed(vec![state.clone(), state.clone(), state], Default::default(), None, true, &[], &[]);
    let session = tests::session(&store, 64 << 20).await;
    let captured = store
        .history(
            session.head(),
            &[shukuzo_store::import::Requested { entries: None, blocks: 4093..=4095 }],
            None,
        )
        .unwrap();
    let read = Entry::Main(Entry::of(&entry(7)).into_owned());
    let alone = BTreeSet::from([read.clone()]);
    let rows = captured.files(&read, 4093..=4095, |_, _| Ok(())).unwrap();
    assert_ne!(rows.as_slice(), []);
    for shukuzo_store::availability::Row { at, available, absent } in &rows {
        assert_eq!(**available, alone, "available at {at}");
        assert_eq!(absent.as_slice(), [], "absent at {at}");
    }
    captured.require(&alone, 4094..=4094, None).unwrap();
}

#[tokio::test]
async fn storage_diff_reads_change_rows_only() {
    let executions = Arc::new(Mutex::new(Vec::new()));
    let runtime = code(vec![v14::PalletMetadata {
        name: "Ledger",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Storage",
            entries: vec![
                v14::StorageEntryMetadata {
                    name: "Map",
                    modifier: v14::StorageEntryModifier::Optional,
                    ty: v14::StorageEntryType::Map {
                        hashers: vec![v14::StorageHasher::Identity],
                        key: meta_type::<u32>(),
                        value: meta_type::<Option<u32>>(),
                    },
                    default: Vec::new(),
                    docs: Vec::new(),
                },
                v14::StorageEntryMetadata {
                    name: "Items",
                    modifier: v14::StorageEntryModifier::Optional,
                    ty: v14::StorageEntryType::Plain(meta_type::<Vec<Option<u32>>>()),
                    default: Vec::new(),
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
    let map = |number: u32| [key("Map"), number.encode()].concat();
    let before = BTreeMap::from([
        (CODE.to_vec(), runtime),
        (map(1), Some(7_u32).encode()),
        (map(2), None::<u32>.encode()),
        (map(3), Some(3_u32).encode()),
        (key("Items"), vec![Some(1_u32), None].encode()),
        (b"delete".to_vec(), vec![0, 255]),
        (b"empty".to_vec(), vec![]),
        (b"revert".to_vec(), vec![1]),
        (b"equal".to_vec(), vec![3]),
    ]);
    let mut middle = before.clone();
    let _ = middle.insert(map(1), None::<u32>.encode());
    let _ = middle.insert(map(2), Some(11_u32).encode());
    let _ = middle.insert(map(4), Some(4_u32).encode());
    let _ = middle.insert(key("Items"), Vec::<Option<u32>>::new().encode());
    let _ = middle.remove(b"delete".as_slice());
    let _ = middle.insert(b"empty".to_vec(), vec![1]);
    let _ = middle.insert(b"revert".to_vec(), vec![2]);
    let _ = middle.insert(b"created".to_vec(), vec![]);
    let mut after = middle.clone();
    let _ = after.remove(&map(2));
    let _ = after.insert(key("Items"), vec![None, Some(5_u32)].encode());
    let _ = after.insert(b"empty".to_vec(), vec![]);
    let _ = after.insert(b"revert".to_vec(), vec![1]);
    let expected: BTreeMap<_, _> =
        [map(1), map(2), map(4), key("Items"), b"delete".to_vec(), b"created".to_vec()]
            .into_iter()
            .map(|key| {
                let values = (before.get(&key).cloned(), after.get(&key).cloned());
                (key, values)
            })
            .collect();
    let (_directory, store, proven, _document) = closed(
        vec![before.clone(), middle, after.clone()],
        Default::default(),
        None,
        true,
        &[],
        &[],
    );
    let session = tests::session(&store, 64 << 20).await;
    let (availability, table) = state::diff(&tests::statement(&session), 4093..=4095).unwrap();
    let context = tests::context(&session);
    let _ = context.register_table("difference", Arc::new(table)).unwrap();
    for sql in ["SELECT * FROM difference WHERE false", "SELECT * FROM difference LIMIT 0"] {
        let (batches, plan) = collect_planned(context.sql(sql).await.unwrap(), &executions).await;
        assert!(batches.iter().all(|batch| batch.num_rows() == 0));
        assert!(executions.lock().is_empty());
        assert_eq!(total(&plan, "entries_read"), 0);
    }
    assert!(executions.lock().is_empty());
    let (batches, plan) = collect_planned(
        context.sql("SELECT * FROM difference ORDER BY child_trie_key, key").await.unwrap(),
        &executions,
    )
    .await;
    let mut actual = BTreeMap::new();
    for batch in &batches {
        assert_eq!(batch.num_columns(), 4);
        for row in 0..batch.num_rows() {
            assert_eq!(batch.column(0).as_binary::<i32>().value(row), b"");
            let key = batch.column(1).as_binary::<i32>().value(row).to_vec();
            let values = [2, 3].map(|column| {
                let array = batch.column(column).as_binary::<i32>();
                if array.is_valid(row) { Some(array.value(row).to_vec()) } else { None }
            });
            assert!(actual.insert(key, (values[0].clone(), values[1].clone())).is_none());
        }
    }
    assert_eq!(actual, expected);
    {
        // reason: equal=true writes every entry at each block, including equal-valued keys;
        // the 4094..=4095 changes are this store's writes, read once from the first block
        // after the range's first. Predecessors are point reads, so no snapshot is scanned.
        let entries: BTreeSet<_> = before
            .keys()
            .chain(after.keys())
            .map(|key| Entry::Main(Entry::of(key).into_owned()))
            .collect();
        let mut expected = BTreeMap::<file::Storage, BTreeSet<_>>::new();
        for shukuzo_store::testing::KeptFile { kind, from, file } in
            store.files(None, 4093, 4096).unwrap()
        {
            let Kind::Storage(kind) = kind else { continue };
            let file::Storage::Changes(entry) = &kind else {
                continue;
            };
            let source = store.changes(&Kind::Storage(kind.clone()), from).unwrap();
            if *source.range().start() <= 4095
                && *source.range().end() >= 4094
                && entries.contains(entry)
            {
                let _ = expected.entry(kind.clone()).or_default().insert(file.hash());
            }
        }
        assert!(!expected.is_empty());
        // reason: each written entry's changes are one source, read once through its files.
        assert_eq!(total(&plan, "snapshots_read"), 0);
        assert_eq!(total(&plan, "changes_read"), expected.len());
        assert_eq!(total(&plan, "files_read"), expected.values().map(BTreeSet::len).sum::<usize>());
        assert_eq!(total(&plan, "last_block_read"), 4095);
        assert!(total(&plan, "rows_read") > 0);
        // reason: a page the store's cache holds is read without decoding it again.
        assert!(
            total(&plan, "payloads_read") + total(&plan, "payloads_cached")
                >= total(&plan, "files_read")
        );
    }
    let mut counts = BTreeMap::new();
    for source in executions.lock().iter() {
        *counts.entry(*source).or_insert(0) += 1;
    }
    assert!(!counts.is_empty());
    assert!(counts.values().all(|count| *count == 1), "{counts:?}");
    let single = executions.lock().len();
    executions.lock().clear();
    let entries = session
        .tables()
        .store
        .history(
            &session.tables().head,
            &[shukuzo_store::import::Requested { entries: None, blocks: availability.clone() }],
            None,
        )
        .unwrap()
        .entries(&availability)
        .unwrap()
        .0;
    for (block, expected) in [(4093, before), (4095, after)] {
        let mut actual = BTreeMap::new();
        for entry in &entries {
            let rows =
                history::point(&tests::statement(&session), entry.clone(), block, None, None, None)
                    .unwrap();
            let rows = collect(DataFrame::new(session.state().clone(), rows), &executions).await;
            for batch in rows {
                for row in 0..batch.num_rows() {
                    let key = batch.column(0).as_binary::<i32>().value(row).to_vec();
                    let value = batch.column(3).as_binary::<i32>().value(row).to_vec();
                    assert!(actual.insert(key, value).is_none());
                }
            }
        }
        assert_eq!(actual, expected);
    }
    let endpoints = executions.lock().len();
    // reason: the diff is one native fold; each endpoint visits an entry's inputs in one producer.
    assert_eq!((single, endpoints), (1, 2 * entries.len()));

    let (_, state) =
        state::table(&tests::statement(&session), 4092..=session.head().header().number).unwrap();
    let _ = context.register_table("state", Arc::new(state)).unwrap();
    let frame = context
        .table("state")
        .await
        .unwrap()
        .filter(col("key").eq(lit(ScalarValue::Binary(Some(map(2))))))
        .unwrap()
        .sort(vec![col("from_block").sort(true, false)])
        .unwrap();
    let rows = collect(frame, &executions).await;
    let rows = arrow::compute::concat_batches(&rows[0].schema(), &rows).unwrap();
    // reason: the bootstrap block 4092 keeps the key, and 4093 rewrites it with an equal value.
    assert_eq!(rows.num_rows(), 4);
    assert_eq!(
        rows.column(3).as_primitive::<arrow::datatypes::UInt64Type>().values().as_ref(),
        [4092, 4093, 4094, 4095]
    );
    assert_eq!(
        rows.column(4).as_primitive::<arrow::datatypes::UInt64Type>().values().as_ref(),
        [4093, 4094, 4095, 4096]
    );
    assert_eq!(
        rows.column(5).as_binary::<i32>().iter().collect::<Vec<_>>(),
        [
            Some(None::<u32>.encode().as_slice()),
            Some(None::<u32>.encode().as_slice()),
            Some(Some(11_u32).encode().as_slice()),
            None
        ]
    );
    assert_eq!(tests::count(&context, "SELECT count(*) FROM difference a JOIN difference b ON a.child_trie_key = b.child_trie_key AND a.key = b.key").await, 6);
    // reason: the proof's first block is the bootstrap block 4092.
    let earlier =
        Session::new(&Head::new(Arc::clone(&store)), proven.blocks()[2].1.clone(), 64 << 20)
            .await
            .unwrap();
    let (_, earlier_state) =
        state::table(&tests::statement(&earlier), 4092..=earlier.head().header().number).unwrap();
    let context = tests::context(&earlier);
    let _ = context.register_table("state", Arc::new(earlier_state)).unwrap();
    let rows =
        context.sql("SELECT max(to_block) FROM state").await.unwrap().collect().await.unwrap();
    assert_eq!(rows[0].column(0).as_primitive::<arrow::datatypes::UInt64Type>().value(0), 4095);

    let initial =
        Session::new(&Head::new(Arc::clone(&store)), proven.blocks()[1].1.clone(), 64 << 20)
            .await
            .unwrap();
    let (_, plan) = history::read(
        &crate::tables::Statement::capture(
            initial.tables(),
            &initial.state().runtime_env().memory_pool,
            &[shukuzo_store::import::Requested {
                entries: Some(BTreeSet::from([Entry::Main(Entry::of(b"created").into_owned())])),
                blocks: 4093..=4093,
            }],
        ),
        Entry::Main(Entry::of(b"created").into_owned()),
        4093..=4093,
        0,
        &Relation::Raw,
        None,
    )
    .unwrap();
    executions.lock().clear();
    let initial_rows = collect(DataFrame::new(initial.state().clone(), plan), &executions).await;
    assert_eq!(initial_rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
    // reason: the first file range's changes files begin at the first history point, so the
    // entry's one file is read there and holds no row.
    assert_eq!(executions.lock().len(), 1);
    let (_, point) = state::diff(&tests::statement(&session), 4093..=4093).unwrap();
    let context = tests::context(&session);
    let _ = context.register_table("same", Arc::new(point)).unwrap();
    assert_eq!(tests::count(&context, "SELECT count(*) FROM same").await, 0);
    assert!(
        shukuzo_core::error::report(
            &state::diff(&tests::statement(&session), core::ops::RangeInclusive::new(4095, 4093))
                .err()
                .unwrap()
        )
        .contains("range is empty or outside the operation")
    );
    assert!(
        state::diff(&tests::statement(&session), 4093..=4096)
            .err()
            .map(|error| shukuzo_core::error::report(&error))
            .unwrap()
            .contains("no history is kept at block 4096")
    );
    // reason: the store keeps nothing before its bootstrap block 4092, which keeps `:code`.
    assert!(
        state::diff(&tests::statement(&session), 0..=4091)
            .err()
            .map(|error| shukuzo_core::error::report(&error))
            .is_some_and(|error| error.contains("no history is kept at block 0"))
    );

    for (name, entry, ordered) in [
        ("native_raw", Entry::Main(Entry::of(b"delete").into_owned()), true),
        ("native_typed", Entry::Main(Entry::of(&key("Map")).into_owned()), false),
        ("native_body", Entry::Extrinsics, false),
    ] {
        use datafusion::catalog::TableProvider as _;
        let blocks = if matches!(entry, Entry::Extrinsics) { 4094..=4095 } else { 4093..=4095 };
        let captured = store
            .history(
                &session.tables().head,
                &[shukuzo_store::import::Requested {
                    entries: Some(BTreeSet::from([entry.clone()])),
                    blocks: blocks.clone(),
                }],
                None,
            )
            .unwrap();
        let mut files = Vec::new();
        let _ = captured
            .files(&entry, blocks, |kind, blocks| {
                files.push((kind.clone(), blocks));
                Ok(())
            })
            .unwrap();
        assert_ne!(files.len(), 0);
        if ordered {
            assert!(files.len() > 1);
        }
        let schema = if matches!(entry, Entry::Extrinsics) {
            shukuzo_store::schema::extrinsics(&arrow::datatypes::Field::new(
                "value",
                arrow::datatypes::DataType::Binary,
                true,
            ))
        } else {
            shukuzo_store::schema::raw("key", "value")
        };
        let read: Vec<Vec<RecordBatch>> = files
            .iter()
            .map(|(kind, blocks)| {
                let file = store.changes(&Kind::Storage(kind.clone()), *blocks.start()).unwrap();
                let mut scan = file.scan_keys(0..=4095, None, file::READ_BYTES).unwrap();
                let mut batches = Vec::new();
                while let Some(required) = scan.required().unwrap() {
                    if let Some(rows) = scan.read(required).unwrap() {
                        batches.push(
                            shukuzo_store::import::batch(
                                &entry,
                                &tests::versions(&entry, &rows),
                                shukuzo_store::import::Keys::Complete,
                                shukuzo_store::import::Empty::Include,
                            )
                            .unwrap(),
                        );
                    }
                }
                batches
            })
            .collect();
        let rows = |batches: Vec<RecordBatch>| {
            let mut rows: Vec<Vec<String>> = batches
                .iter()
                .flat_map(|batch| {
                    (0..batch.num_rows()).map(|row| {
                        batch
                            .columns()
                            .iter()
                            .map(|column| {
                                format!("{:?}", ScalarValue::try_from_array(column, row).unwrap())
                            })
                            .collect()
                    })
                })
                .collect();
            rows.sort();
            rows
        };
        let expected = rows(read.concat());
        let count = files.len();
        let partition_rows: Vec<usize> =
            read.iter().map(|batches| batches.iter().map(RecordBatch::num_rows).sum()).collect();
        let captured = Arc::new(captured);
        let partitions = files
            .into_iter()
            .map(|(kind, blocks)| -> Arc<dyn PartitionStream> {
                Arc::new(history::HistoryTable {
                    outcomes: None,
                    inputs: vec![history::Input {
                        typed: None,
                        read: history::Read::File {
                            view: Arc::clone(&captured),
                            kind,
                            blocks,
                            _allocation: None,
                        },
                    }],
                    schema: Arc::clone(&schema),
                    selection: None,
                    block_shares: 0,
                    pool: Arc::clone(&session.state().runtime_env().memory_pool),
                })
            })
            .collect();
        let source = Arc::new(
            datafusion::catalog::streaming::StreamingTable::try_new(
                Arc::clone(&schema),
                partitions,
            )
            .unwrap(),
        );
        let physical = source.scan(session.state(), None, &[], None).await.unwrap();
        assert_eq!(physical.properties().output_partitioning().partition_count(), count);
        for (partition, expected_rows) in partition_rows.iter().enumerate() {
            let batches = datafusion::physical_plan::common::collect(
                physical.execute(partition, context.task_ctx()).unwrap(),
            )
            .await
            .unwrap();
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), *expected_rows);
        }
        let _ = context.register_table(name, source).unwrap();
        let sql = if ordered {
            format!("SELECT * FROM {name} ORDER BY key, block")
        } else {
            format!("SELECT * FROM {name}")
        };
        let frame = context.sql(&sql).await.unwrap();
        let batches = frame.collect().await.unwrap();
        if ordered {
            let keys: Vec<_> = batches
                .iter()
                .flat_map(|batch| {
                    (0..batch.num_rows()).map(|row| {
                        (
                            batch.column(0).as_binary::<i32>().value(row).to_vec(),
                            batch
                                .column(1)
                                .as_primitive::<arrow::datatypes::UInt32Type>()
                                .value(row),
                        )
                    })
                })
                .collect();
            assert!(keys.windows(2).all(|rows| rows[0] <= rows[1]));
        }
        assert_eq!(rows(batches), expected);
    }
}

#[tokio::test]
async fn history_preserves_authenticated_absence() {
    let executions = Arc::new(Mutex::new(Vec::new()));
    let runtime = code(vec![v14::PalletMetadata {
        name: "Ledger",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Storage",
            entries: vec![v14::StorageEntryMetadata {
                name: "Trees",
                modifier: v14::StorageEntryModifier::Optional,
                ty: v14::StorageEntryType::Map {
                    hashers: vec![v14::StorageHasher::Identity],
                    key: meta_type::<Tree>(),
                    value: meta_type::<Vec<Option<Tree>>>(),
                },
                default: Vec::new(),
                docs: Vec::new(),
            }],
        }),
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index: 0,
    }]);
    let identity =
        shukuzo_store::runtime::Code::new(&runtime, &shukuzo_test_support::runtime::executor())
            .unwrap()
            .metadata()
            .unwrap()
            .identity();
    let first = [key("Trees"), Tree::Next(Box::new(Tree::Leaf(1))).encode()].concat();
    let second = [key("Trees"), Tree::Next(Box::new(Tree::Leaf(2))).encode()].concat();
    let before = BTreeMap::from([
        (CODE.to_vec(), runtime),
        (b"deleted".to_vec(), vec![7]),
        (first.clone(), vec![None, Some(Tree::Next(Box::new(Tree::Leaf(11))))].encode()),
        (second.clone(), Vec::<Option<Tree>>::new().encode()),
    ]);
    let mut after = before.clone();
    let _ = after.remove(b"deleted".as_slice());
    let _ = after.remove(&first);
    let _ = after.remove(&second);
    let (directory, store, _, document) = closed(
        vec![before.clone(), after.clone(), after],
        Default::default(),
        None,
        false,
        &[],
        &[],
    );
    let head = store.authority_set().head().unwrap().clone();
    drop(store);
    let kinds = [b"deleted".to_vec(), key("Trees")].map(|key| {
        Kind::Storage(file::Storage::Changes(Entry::Main(Entry::of(&key).into_owned())))
    });
    assert_eq!(tests::forget(directory.path(), &kinds), 2);
    let store = tests::reopen(directory.path(), &document);
    let session = Session::new(&Head::new(store), head, 64 << 20).await.unwrap();
    let (_, table) = state::diff(&tests::statement(&session), 4093..=4095).unwrap();
    let context = tests::context(&session);
    let _ = context.register_table("difference", Arc::new(table)).unwrap();
    let batches = collect(
        context.sql("SELECT key, previous_value, value FROM difference").await.unwrap(),
        &executions,
    )
    .await;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let key = batch.column(0).as_binary::<i32>().value(row);
            assert_eq!(batch.column(1).as_binary::<i32>().value(row), &before[key]);
            assert!(batch.column(2).is_null(row));
        }
    }
    {
        let executions = executions.lock();
        assert!(!executions.is_empty());
        assert_eq!(executions.len(), executions.iter().collect::<BTreeSet<_>>().len());
    }
    let (_, point) =
        tests::typed_point(&session, Entry::Main(Entry::of(&key("Trees")).into_owned()), 4095)
            .await
            .unwrap();
    let rows = DataFrame::new(session.state().clone(), point.logical_plan().clone())
        .collect()
        .await
        .unwrap();
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
    for end in [4094, 4095] {
        let (_, rows) = tests::table(
            &tests::statement(&session),
            Entry::Main(Entry::of(&key("Trees")).into_owned()),
            4094..=end,
            tests::fields(
                session.tables(),
                Entry::Main(Entry::of(&key("Trees")).into_owned()),
                4094..=end,
            ),
        )
        .unwrap();
        let _ = context.register_table("trees", Arc::new(rows)).unwrap();
        let rows = context.sql("SELECT * FROM trees").await.unwrap().collect().await.unwrap();
        let _ = context.deregister_table("trees").unwrap();
        assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        for batch in &rows {
            for row in 0..batch.num_rows() {
                assert_eq!(
                    batch
                        .column_by_name("block")
                        .unwrap()
                        .as_primitive::<arrow::datatypes::UInt32Type>()
                        .value(row),
                    4094
                );
                assert!(batch.column_by_name("hashed").unwrap().is_null(row));
            }
        }
    }
    let (_, rows) = history::read(
        &tests::statement(&session),
        Entry::Main(Entry::of(&key("Trees")).into_owned()),
        4094..=4095,
        4094,
        &Relation::Typed(tests::fields(
            session.tables(),
            Entry::Main(Entry::of(&key("Trees")).into_owned()),
            4094..=4095,
        )),
        None,
    )
    .unwrap();
    let _ = context
        .register_table(
            "deletions",
            Arc::new(datafusion::catalog::view::ViewTable::new(rows, None)),
        )
        .unwrap();
    let rows = tests::collected(&context, "SELECT key_0, value FROM deletions").await;
    let mut keys = tests::opaque(rows.column(0));
    keys.sort();
    assert_eq!(
        keys,
        [1, 2].map(|leaf| (Tree::Next(Box::new(Tree::Leaf(leaf))).encode(), identity))
    );
    assert_eq!(rows.column(1).null_count(), 2);
    let (_, raw) =
        state::table(&tests::statement(&session), 4092..=session.head().header().number).unwrap();
    let _ = context.register_table("state", Arc::new(raw)).unwrap();
    let raw_batches = context.sql("SELECT from_block, to_block, value FROM state WHERE key = decode('64656c65746564', 'hex') ORDER BY from_block").await.unwrap().collect().await.unwrap();
    let raw_rows = arrow::compute::concat_batches(&raw_batches[0].schema(), &raw_batches).unwrap();
    assert_eq!(raw_rows.num_rows(), 2);
    assert_eq!(
        raw_rows.column(0).as_primitive::<arrow::datatypes::UInt64Type>().values().as_ref(),
        [4092, 4094]
    );
    assert_eq!(
        raw_rows.column(1).as_primitive::<arrow::datatypes::UInt64Type>().values().as_ref(),
        [4094, 4096]
    );
    assert_eq!(raw_rows.column(2).as_binary::<i32>().value(0), [7]);
    assert!(raw_rows.column(2).is_null(1));
}

#[tokio::test]
async fn history_preserves_child_tries() {
    let executions = Arc::new(Mutex::new(Vec::new()));
    let first_child = ChildInfo::new_default(b"a");
    let second_child = ChildInfo::new_default(b"ab");
    let child = [
        BTreeMap::from([
            (
                first_child.storage_key().to_vec(),
                BTreeMap::from([(b"same".to_vec(), vec![1]), (Vec::new(), Vec::new())]),
            ),
            (second_child.storage_key().to_vec(), BTreeMap::from([(b"same".to_vec(), vec![2])])),
        ]),
        BTreeMap::from([
            (
                first_child.storage_key().to_vec(),
                BTreeMap::from([(b"same".to_vec(), vec![9]), (Vec::new(), vec![7])]),
            ),
            (second_child.storage_key().to_vec(), BTreeMap::from([(b"same".to_vec(), vec![2])])),
        ]),
        BTreeMap::from([
            (
                first_child.storage_key().to_vec(),
                BTreeMap::from([(b"same".to_vec(), vec![9]), (Vec::new(), Vec::new())]),
            ),
            (second_child.storage_key().to_vec(), BTreeMap::new()),
        ]),
    ];
    let runtime = code(Vec::new());
    let states: Vec<_> = child
        .iter()
        .enumerate()
        .map(|(index, children)| {
            let mut main = BTreeMap::from([
                (CODE.to_vec(), runtime.clone()),
                (b"same".to_vec(), vec![if index == 0 { 3 } else { 4 }]),
            ]);
            for (key, state) in children {
                if !state.is_empty() {
                    let _ = main.insert(
                        ChildInfo::new_default(key).prefixed_storage_key().to_vec(),
                        LayoutV1::<BlakeTwo256>::trie_root(state).as_bytes().to_vec(),
                    );
                }
            }
            main
        })
        .collect();
    // reason: history begins after the bootstrap block, so 4092 bootstraps the state 4093 keeps.
    let all_child: Vec<_> =
        core::iter::once(child[0].clone()).chain(child.iter().cloned()).collect();
    let all_states: Vec<_> =
        core::iter::once(states[0].clone()).chain(states.iter().cloned()).collect();
    let headers = shukuzo_test_support::history::chain(
        4092,
        sp_core::H256::zero(),
        all_states.iter().map(LayoutV1::<BlakeTwo256>::trie_root),
    );
    let forks: Vec<_> = headers
        .iter()
        .enumerate()
        .map(|(index, header)| spec::fork(index as u64, (header.hash(), header.number)))
        .collect();
    let top: BTreeMap<_, _> = [(CODE, runtime.as_slice()), (b"same".as_slice(), &[3][..])]
        .into_iter()
        .map(|(key, value)| {
            (format!("0x{}", hex::encode(key)), format!("0x{}", hex::encode(value)))
        })
        .collect();
    let children: BTreeMap<_, _> = child[0]
        .iter()
        .map(|(key, state)| {
            let state: BTreeMap<_, _> = state
                .iter()
                .map(|(key, value)| {
                    (format!("0x{}", hex::encode(key)), format!("0x{}", hex::encode(value)))
                })
                .collect();
            (format!("0x{}", hex::encode(key)), state)
        })
        .collect();
    let mut document = serde_json::json!({
        "name": "generated", "id": "generated", "bootNodes": [],
        "genesis": {"raw": {"top": top, "childrenDefault": children}},
    });
    spec::extension(&mut document, &forks);
    let chain = Request::new(
        &serde_json::to_vec(&document).unwrap(),
        &shukuzo_test_support::runtime::executor(),
        core::num::NonZeroU32::new(32),
    )
    .unwrap()
    .0;
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        directory.path(),
        chain,
        Vec::new(),
        Some(Pruning::default()),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: shukuzo_store::Pools {
                state: Arc::new(rayon::ThreadPoolBuilder::new().num_threads(2).build().unwrap()),
                closing: Arc::new(rayon::ThreadPoolBuilder::new().num_threads(2).build().unwrap()),
                effects: shukuzo_store::sync::testing::observed,
            },
            budgets: shukuzo_store::Budgets { cache_bytes: 64 << 20 },
        },
        None,
        &tests::RANDOMNESS,
    )
    .unwrap();
    let mut authority = store.authority_set();
    for (index, header) in headers.iter().enumerate() {
        let finalized = authority.advance(core::slice::from_ref(header), None).unwrap().unwrap();
        if index == 0 {
            let mut rows: Vec<_> = all_states[0]
                .iter()
                .map(|(key, value)| {
                    Ok(shukuzo_store::Row {
                        child: None,
                        key: key.clone(),
                        value: StorageBytes { hashed: value.len() >= 33, bytes: value.clone() },
                    })
                })
                .collect();
            for (key, state) in &all_child[0] {
                rows.extend(state.iter().map(|(entry, value)| {
                    Ok(shukuzo_store::Row {
                        child: Some(ChildInfo::new_default(key)),
                        key: entry.clone(),
                        value: StorageBytes { hashed: value.len() >= 33, bytes: value.clone() },
                    })
                }));
            }
            let _ = {
                let _import = store.import_lock().write();
                store.bootstrap(rows.into_iter(), &finalized, None)
            }
            .unwrap();
            assert_eq!(tests::close(&store), Some(4092..=4092));
        } else {
            let changes = all_child[index - 1]
                .iter()
                .map(|(key, before)| {
                    let after = &all_child[index][key];
                    let mut rows: BTreeMap<_, _> =
                        before.keys().map(|key| (key.clone(), None)).collect();
                    rows.extend(
                        after.iter().map(|(key, value)| (key.clone(), Some(value.clone()))),
                    );
                    rows.retain(|key, value| value.as_ref() != before.get(key));
                    (key.clone(), rows.into_iter().collect())
                })
                .collect();
            let _ = {
                let _import = store.import_lock().write();
                store.commit(
                    shukuzo_store::Candidate {
                        changes: Unfinalized::new(
                            header.clone(),
                            if index == 1 {
                                Vec::new()
                            } else {
                                vec![(b"same".to_vec(), Some(vec![4]))]
                            },
                            changes,
                            StateVersion::V1,
                        ),
                        body: shukuzo_test_support::history::empty_body(),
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
    }
    assert_eq!(tests::close(&store), Some(4094..=4095));
    let session = tests::session(&store, 64 << 20).await;
    let (_, difference) = state::diff(&tests::statement(&session), 4093..=4095).unwrap();
    let context = tests::context(&session);
    let _ = context.register_table("difference", Arc::new(difference)).unwrap();
    let batches =
        collect(context.sql("SELECT * FROM difference").await.unwrap(), &executions).await;
    let mut actual = BTreeMap::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let key = (
                batch.column(0).as_binary::<i32>().value(row).to_vec(),
                batch.column(1).as_binary::<i32>().value(row).to_vec(),
            );
            let [old, new] = [2, 3].map(|column| {
                let array = batch.column(column).as_binary::<i32>();
                if array.is_valid(row) { Some(array.value(row).to_vec()) } else { None }
            });
            assert!(actual.insert(key, (old, new)).is_none());
        }
    }
    let expected = BTreeMap::from([
        ((Vec::new(), b"same".to_vec()), (Some(vec![3]), Some(vec![4]))),
        (
            (Vec::new(), first_child.prefixed_storage_key().to_vec()),
            (
                states[0].get(first_child.prefixed_storage_key().as_slice()).cloned(),
                states[2].get(first_child.prefixed_storage_key().as_slice()).cloned(),
            ),
        ),
        (
            (Vec::new(), second_child.prefixed_storage_key().to_vec()),
            (states[0].get(second_child.prefixed_storage_key().as_slice()).cloned(), None),
        ),
        (
            (first_child.prefixed_storage_key().to_vec(), b"same".to_vec()),
            (Some(vec![1]), Some(vec![9])),
        ),
        ((second_child.prefixed_storage_key().to_vec(), b"same".to_vec()), (Some(vec![2]), None)),
    ]);
    assert_eq!(actual, expected);
    assert_eq!(transition_difference(&store, 4093, 4095), actual);
    {
        let executions = executions.lock();
        assert!(!executions.is_empty());
        assert_eq!(executions.len(), executions.iter().collect::<BTreeSet<_>>().len());
    }
    let (_, state) =
        state::table(&tests::statement(&session), 4092..=session.head().header().number).unwrap();
    let _ = context.register_table("state", Arc::new(state)).unwrap();
    let rows = context
        .sql("SELECT count(DISTINCT child_trie_key) FROM state WHERE key = decode('73616d65', 'hex')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(rows[0].column(0).as_primitive::<arrow::datatypes::Int64Type>().value(0), 3);
    let (all, plan) =
        collect_planned(context.table("state").await.unwrap(), &Arc::new(Mutex::new(Vec::new())))
            .await;
    let opened = total(&plan, "entries_read");
    let statement = tests::statement(&session);
    let (held, _charge) =
        statement.captured().entries(&(0..=statement.tables.head.header().number)).unwrap();
    let schema = all[0].schema();
    let _ = context
        .register_table(
            "unfiltered",
            Arc::new(
                datafusion::catalog::MemTable::try_new(Arc::clone(&schema), vec![all]).unwrap(),
            ),
        )
        .unwrap();
    let literal = |value| lit(ScalarValue::Binary(Some(value)));
    for predicate in [
        col("child_trie_key").eq(literal(Vec::new())),
        col("child_trie_key").eq(literal(first_child.prefixed_storage_key().to_vec())),
        col("child_trie_key").between(
            literal(first_child.prefixed_storage_key().to_vec()),
            literal(second_child.prefixed_storage_key().to_vec()),
        ),
        col("child_trie_key").gt(literal(first_child.prefixed_storage_key().to_vec())),
    ] {
        let (expected, plan) = filtered(&context, &schema, &predicate).await;
        let expected_tries: BTreeSet<_> = expected
            .iter()
            .flat_map(|batch| {
                batch.column(1).as_binary::<i32>().iter().map(|value| value.unwrap().to_vec())
            })
            .collect();
        let matched =
            held.iter().filter(|entry| expected_tries.contains(&state::trie(entry))).count();
        // reason: every entry is read over the same ranges, so a fold that opens only the
        // entries of the selected tries opens at most their share of every entry's reads.
        assert!(total(&plan, "entries_read") * held.len() <= opened * matched, "{predicate}");
    }
    let hull = col("child_trie_key").in_list(
        vec![literal(Vec::new()), literal(second_child.prefixed_storage_key().to_vec())],
        false,
    );
    let _ = filtered(&context, &schema, &hull).await;
}

/// One source partition folds every entry, whatever the number of entries.
async fn folded(context: &datafusion::prelude::SessionContext, sql: &str) -> i64 {
    let plan = context.sql(sql).await.unwrap().create_physical_plan().await.unwrap();
    let mut sources = 0;
    let _ = plan
        .apply(|node| {
            if node.children().is_empty() {
                sources += node.output_partitioning().partition_count();
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
    assert_eq!(sources, 1);
    tests::count(context, sql).await
}

/// Across multiple entries, the state count and the storage diff each complete in an 8 MB pool
/// from one source partition.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn state_and_diff_complete_in_pool() {
    let entries = 2_u32;
    let runtime = code(Vec::new());
    let states = (0..3)
        .map(|block| {
            let mut state = BTreeMap::from([(CODE.to_vec(), runtime.clone())]);
            for entry in 0..entries {
                let mut prefix = [7; 32];
                prefix[..4].copy_from_slice(&entry.to_be_bytes());
                for key in 0..8_u32 {
                    let written = block == 2 && key % 2 == 0;
                    let _ = state
                        .insert([&prefix[..], &key.encode()].concat(), u32::from(written).encode());
                }
                if entry == 0 {
                    let _ =
                        state.insert([&prefix[..], &2_u32.encode(), &[255]].concat(), vec![255]);
                }
            }
            state
        })
        .collect();
    let (_directory, store, _, _) = closed(states, Default::default(), None, false, &[], &[]);
    let session = tests::session(&store, 8 << 20).await;
    let context = tests::context(&session);
    let (_, table) =
        state::table(&tests::statement(&session), 4092..=session.head().header().number).unwrap();
    let _ = context.register_table("state", Arc::new(table)).unwrap();
    // reason: an unwritten key has one interval and a rewritten key two, each from the bootstrap
    // block whose snapshots keep its state.
    assert_eq!(folded(&context, "SELECT count(*) FROM state").await, i64::from(entries * 12 + 2));
    // Every key's first interval starts at the bootstrap block 4092, its snapshot, and the
    // rewritten keys' second at 4095.
    for (sql, expected) in [
        (
            "SELECT count(*) FROM state WHERE key <> X'3a636f6465' AND from_block = 4092",
            entries * 8 + 1,
        ),
        (
            "SELECT count(*) FROM state WHERE key <> X'3a636f6465' AND from_block = 4095 AND to_block = 4096",
            entries * 4,
        ),
        (
            "SELECT count(*) FROM state WHERE key = X'3a636f6465' AND from_block = 4092 AND to_block = 4096",
            1,
        ),
    ] {
        assert_eq!(tests::count(&context, sql).await, i64::from(expected), "{sql}");
    }

    let (all, plan) =
        collect_planned(context.table("state").await.unwrap(), &Arc::new(Mutex::new(Vec::new())))
            .await;
    let schema = all[0].schema();
    let _ = context
        .register_table(
            "unfiltered",
            Arc::new(
                datafusion::catalog::MemTable::try_new(Arc::clone(&schema), vec![all]).unwrap(),
            ),
        )
        .unwrap();
    let full_rows = total(&plan, "rows_read");
    let mut prefix = [7; 32];
    prefix[..4].copy_from_slice(&0_u32.to_be_bytes());
    let key = [&prefix[..], &2_u32.encode()].concat();
    let literal = |value| lit(ScalarValue::Binary(Some(value)));
    for (predicate, ceiling, row_limit) in [
        (col("key").eq(literal(key.clone())), 4095, 6),
        (
            col("key")
                .between(literal(key.clone()), literal([key.as_slice(), &[255, 255]].concat())),
            4095,
            6,
        ),
        (col("to_block").lt(lit(4095_u64)), 4094, full_rows),
        (col("to_block").eq(lit(4095_u64)), 4095, full_rows),
        (col("to_block").between(lit(4093_u64), lit(4095_u64)), 4095, full_rows),
        (col("from_block").eq(lit(4095_u64)), 4095, full_rows),
        (col("to_block").lt(lit(0_u64)), 4095, full_rows),
        (col("to_block").lt_eq(lit(u64::MAX)), 4095, full_rows),
        (col("to_block").in_list(vec![lit(4093_u64), lit(4094_u64)], false), 4094, full_rows),
        (col("to_block").lt(lit(4093_u64)).or(col("to_block").eq(lit(4094_u64))), 4094, full_rows),
    ] {
        let (_, plan) = filtered(&context, &schema, &predicate).await;
        let last = tests::metric(&plan, "last_block_read");
        assert!(last.iter().all(|block| *block <= ceiling), "{predicate}: {last:?}");
        let rows = total(&plan, "rows_read");
        assert!(rows <= row_limit, "{predicate}: {rows}");
    }

    let (_, table) = state::diff(&tests::statement(&session), 4093..=4095).unwrap();
    let _ = context.register_table("difference", Arc::new(table)).unwrap();
    assert_eq!(folded(&context, "SELECT count(*) FROM difference").await, i64::from(entries * 4));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remaining_state_intervals_follow_storage_keys() {
    let expected: Vec<_> =
        (0..8_u8).map(|suffix| [[7; 32].as_slice(), &[suffix]].concat()).collect();
    let mut state = BTreeMap::from([(CODE.to_vec(), code(Vec::new()))]);
    state.extend(expected.iter().cloned().map(|key| (key, vec![1])));
    let states = vec![state.clone(), state.clone(), state];
    let (_directory, store, headers, mut authority, _) =
        tests::runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    tests::runtimes::append_remaining(&store, &mut authority, &headers, &states);
    let mut session = tests::session(&store, 8 << 20).await;
    let batch = tests::rows(
        &mut session,
        "SELECT key FROM state WHERE key >= X'07' AND key < X'08' AND to_block = 3",
    )
    .await;
    let actual: Vec<_> = batch.column(0).as_binary::<i32>().iter().map(Option::unwrap).collect();
    assert_eq!(actual, expected);
}

/// `key` alone and no column return the rows of the full state scan without holding its values.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn state_projections_hold_only_their_columns() {
    let value = vec![5_u8; 1 << 20];
    let mut state = BTreeMap::from([(CODE.to_vec(), code(Vec::new()))]);
    state.extend((0..4_u8).map(|suffix| ([[7; 32].as_slice(), &[suffix]].concat(), value.clone())));
    let states = vec![state.clone(), state.clone(), state];
    let (_directory, store, headers, mut authority, _) =
        tests::runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    tests::runtimes::append_remaining(&store, &mut authority, &headers, &states);
    let head = Head::new(store);
    let declared = head.declared(None, Vec::new()).await.unwrap().unwrap();
    let scan = async |sql: &str| {
        let pool = Arc::new(PeakRecordingPool::new(Arc::new(GreedyMemoryPool::new(64 << 20))));
        let memory = Arc::clone(&pool);
        let mut session = head.served(&declared, memory, Vec::new()).unwrap();
        (tests::rows(&mut session, sql).await, pool.peak_reserved())
    };
    let (full, full_peak) = scan("SELECT * FROM state").await;
    let (keys, key_peak) = scan("SELECT key FROM state").await;
    let (counted, _) = scan("SELECT count(*) FROM state").await;
    assert_eq!(keys.column(0), full.column_by_name("key").unwrap());
    assert_eq!(
        counted.column(0).as_primitive::<arrow::datatypes::Int64Type>().values().as_ref(),
        [i64::try_from(full.num_rows()).unwrap()]
    );
    assert!(key_peak + value.len() / 2 < full_peak, "{key_peak} against {full_peak}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn relations_match_sdk_trie_reads() {
    let runtime = code(Vec::new());
    let main = |prefix: u8, key: u8| [[prefix; 32].as_slice(), &[key]].concat();
    let state = |rows: &[(Vec<u8>, &[u8])]| {
        let mut state = BTreeMap::from([(CODE.to_vec(), runtime.clone())]);
        state.extend(rows.iter().map(|(key, value)| (key.clone(), value.to_vec())));
        state
    };
    // reason: updates, a deletion and reinsertion, an equal rewrite, a short key and an entry
    // that is created, emptied and filled again under another key, whose first key a point
    // read must not find in the entry's older versions.
    let states = vec![
        state(&[
            (main(1, 0), b"1"),
            (main(1, 1), b"2"),
            (main(1, 2), b"3"),
            (main(2, 0), b"kept"),
            (b"short".to_vec(), b"x"),
        ]),
        state(&[
            (main(1, 0), b"10"),
            (main(1, 2), b"3"),
            (main(1, 3), b"4"),
            (main(2, 0), b"kept"),
            (main(3, 0), b"created"),
            (b"short".to_vec(), b"y"),
        ]),
        state(&[
            (main(1, 0), b"10"),
            (main(1, 1), b"5"),
            (main(1, 3), b"4"),
            (main(2, 0), b"kept"),
        ]),
        state(&[
            (main(1, 0), b"10"),
            (main(1, 1), b"5"),
            (main(1, 3), b"4"),
            (main(2, 0), b"kept"),
            (main(3, 1), b"again"),
        ]),
    ];
    let trie_states: Vec<BTreeMap<Vec<u8>, Vec<u8>>> = states
        .iter()
        .map(|state| {
            let mut db = sp_trie::MemoryDB::<BlakeTwo256>::default();
            let mut root = Default::default();
            {
                let mut trie =
                    sp_trie::TrieDBMutBuilder::<LayoutV1<BlakeTwo256>>::new(&mut db, &mut root)
                        .build();
                for (key, value) in state {
                    let _ = trie.insert(key, value).unwrap();
                }
            }
            sp_trie::TrieDBBuilder::<LayoutV1<BlakeTwo256>>::new(&db, &root)
                .build()
                .iter()
                .unwrap()
                .map(Result::unwrap)
                .collect()
        })
        .collect();
    for close in [true, false] {
        let (_directory, store, _, _) = tests::bootstrapped(
            runtime.clone(),
            states.clone(),
            [const { Vec::new() }; 4],
            &tests::Setup { format: None, equal: false, snapshots: &[], aliases: &[], close },
        );
        let session = tests::session(&store, 64 << 20).await;
        let context = tests::context(&session);
        let (_, table) =
            state::table(&tests::statement(&session), 4092..=session.head().header().number)
                .unwrap();
        let _ = context.register_table("state", Arc::new(table)).unwrap();
        let intervals = context
            .sql("SELECT key, from_block, to_block, value FROM state")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        for (block, expected) in (4093..).zip(&trie_states) {
            let mut actual = BTreeMap::new();
            for batch in &intervals {
                let keys = batch.column(0).as_binary::<i32>();
                let from = batch.column(1).as_primitive::<arrow::datatypes::UInt64Type>();
                let to = batch.column(2).as_primitive::<arrow::datatypes::UInt64Type>();
                let values = batch.column(3).as_binary::<i32>();
                for row in 0..batch.num_rows() {
                    if (from.value(row)..to.value(row)).contains(&block) && values.is_valid(row) {
                        let value = values.value(row).to_vec();
                        assert!(actual.insert(keys.value(row).to_vec(), value).is_none());
                    }
                }
            }
            assert_eq!(&actual, expected, "state at {block}, closed {close}");
        }
        for (first, last) in [(4093, 4094), (4093, 4095), (4094, 4095)] {
            let (_, table) = state::diff(&tests::statement(&session), first..=last).unwrap();
            let rows = context.read_table(Arc::new(table)).unwrap().collect().await.unwrap();
            let mut actual = BTreeMap::new();
            for batch in rows {
                let value = |column: usize, row| {
                    let values = batch.column(column).as_binary::<i32>();
                    if values.is_valid(row) { Some(values.value(row).to_vec()) } else { None }
                };
                for row in 0..batch.num_rows() {
                    let key = batch.column(1).as_binary::<i32>().value(row).to_vec();
                    assert!(actual.insert(key, (value(2, row), value(3, row))).is_none());
                }
            }
            let (old, new) =
                (&trie_states[(first - 4093) as usize], &trie_states[(last - 4093) as usize]);
            let expected: BTreeMap<_, _> = old
                .keys()
                .chain(new.keys())
                .filter(|key| old.get(*key) != new.get(*key))
                .map(|key| (key.clone(), (old.get(key).cloned(), new.get(key).cloned())))
                .collect();
            assert_eq!(actual, expected, "diff {first}..={last}, closed {close}");
        }
        let entries: BTreeSet<_> = trie_states
            .iter()
            .flat_map(|state| state.keys())
            .map(|key| Entry::Main(Entry::of(key).into_owned()))
            .collect();
        for (block, expected) in (4093..).zip(&trie_states) {
            let mut actual = BTreeMap::new();
            for entry in &entries {
                let rows = history::point(
                    &tests::statement(&session),
                    entry.clone(),
                    block,
                    None,
                    None,
                    None,
                )
                .unwrap();
                let batches =
                    DataFrame::new(session.state().clone(), rows).collect().await.unwrap();
                for batch in batches {
                    let values = batch.column(3).as_binary::<i32>();
                    for row in 0..batch.num_rows() {
                        assert!(values.is_valid(row), "point at {block}, closed {close}");
                        let key = batch.column(0).as_binary::<i32>().value(row).to_vec();
                        assert!(actual.insert(key, values.value(row).to_vec()).is_none());
                    }
                }
            }
            assert_eq!(&actual, expected, "points at {block}, closed {close}");
        }
        let keys: BTreeSet<_> = trie_states.iter().flat_map(|state| state.keys()).collect();
        for (block, expected) in (4093..).zip(&trie_states) {
            for key in &keys {
                let rows = history::point(
                    &tests::statement(&session),
                    Entry::Main(Entry::of(key).into_owned()),
                    block,
                    None,
                    None,
                    Some((*key).clone()),
                )
                .unwrap();
                let actual: Vec<_> = DataFrame::new(session.state().clone(), rows)
                    .collect()
                    .await
                    .unwrap()
                    .iter()
                    .flat_map(|batch| {
                        let keys = batch.column(0).as_binary::<i32>();
                        let values = batch.column(3).as_binary::<i32>();
                        (0..batch.num_rows())
                            .map(|row| {
                                assert!(
                                    values.is_valid(row),
                                    "point of {key:?} at {block}, closed {close}"
                                );
                                (keys.value(row).to_vec(), values.value(row).to_vec())
                            })
                            .collect::<Vec<_>>()
                    })
                    .collect();
                assert_eq!(
                    actual.len(),
                    usize::from(expected.contains_key(*key)),
                    "point count of {key:?} at {block}, closed {close}"
                );
                assert_eq!(
                    actual,
                    Vec::from_iter(
                        expected
                            .get_key_value(*key)
                            .map(|(key, value)| (key.clone(), value.clone()))
                    ),
                    "point of {key:?} at {block}, closed {close}"
                );
            }
        }
    }
}
