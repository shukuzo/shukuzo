use crate::history::tests::{Tree, closed, code};
use crate::history::{self, Relation, tests};
use crate::session::{Head, Session};
use arrow::array::{Array as _, AsArray as _};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{Transformed, TreeNode as _};
use datafusion::common::{ParamValues, ScalarValue};
use datafusion::dataframe::DataFrame;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool as _};
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use frame_decode::storage::encode_storage_key_prefix;
use frame_metadata::v14;
use parity_scale_codec::Encode as _;
use parking_lot::Mutex;
use scale_info::{TypeInfo as _, meta_type};
use shukuzo_core::merkle::Entry;
use shukuzo_store::file::{self, Kind};
use sp_core::crypto::AccountId32;
use sp_runtime::traits::BlakeTwo256;
use sp_storage::well_known_keys::CODE;
use sp_trie::{LayoutV1, Trie as _, TrieMut as _};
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

/// The batches of `frame`; `executions` gains each execution of its history scans.
async fn collect(frame: DataFrame, executions: &Arc<Mutex<Vec<usize>>>) -> Vec<RecordBatch> {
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
    datafusion::physical_plan::collect(plan, context).await.unwrap()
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
            entries: BTreeSet::from([index.clone()]),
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
            &session.tables().head,
            &[shukuzo_store::import::Requested {
                entries: BTreeSet::from([entry.clone()]),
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
        &tests::statement(&session, [entry.clone()]),
        entry.clone(),
        4094..=4094,
        4094,
        &Relation::Raw,
        None,
        Vec::new(),
    )
    .unwrap();
    let index = scale_info::Path {
        segments: AccountId32::type_info().path.segments.into_iter().map(str::to_owned).collect(),
    };
    let selected = crate::tables::Statement::capture(
        session.tables(),
        &session.state().runtime_env().memory_pool,
        &[shukuzo_store::import::Requested {
            entries: BTreeSet::from([Entry::Index(index.clone())]),
            blocks: 4094..=4094,
        }],
    );
    let indexed = crate::index::table(
        &selected,
        Entry::Index(index),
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
    let (_, changes) = history::read(
        &tests::statement(&session, [entry.clone()]),
        entry,
        4096..=4096,
        4096,
        &Relation::Raw,
        None,
        Vec::new(),
    )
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

/// A runtime declaring `Ledger.Map`, a map of u32 to an optional u32, and `Ledger.Items`, a plain
/// vector of optional u32.
fn ledger() -> Vec<u8> {
    code(vec![v14::PalletMetadata {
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
    }])
}

/// A `table_changes` plan reads the changes of its first block. The capture keeps its answer when
/// removal advances the first kept block. Later plans refuse below that floor, including after
/// reopen, and a read from the first kept block returns its earlier rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn table_changes_below_the_kept_floor_refuses() {
    let runtime = ledger();
    let map = |number: u32| [key("Map"), number.encode()].concat();
    let states: Vec<BTreeMap<Vec<u8>, Vec<u8>>> = (0..12_u32)
        .map(|block| {
            let mut state = BTreeMap::from([
                (CODE.to_vec(), runtime.clone()),
                (map(100), Some(block).encode()),
            ]);
            if block < 6 {
                for item in 0..4_u32 {
                    let _ = state.insert(map(item), Some(item).encode());
                }
            }
            state
        })
        .collect();
    let (directory, store, headers, mut authority, document) =
        tests::runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
    tests::runtimes::append_remaining(&store, &mut authority, &headers, &states);
    let changes = |from: u32| {
        format!(
            "SELECT block, key_0, value FROM table_changes('Ledger.Map', {from}, 4100) ORDER BY block, key_0"
        )
    };
    let refused = |result: Result<RecordBatch, String>| {
        let error = result.unwrap_err();
        assert!(error.contains("no history is kept at block 4097"), "{error}");
    };
    let session = tests::session(&store, 64 << 20).await;
    let below = run_after(&session, &changes(4097), || {}).await.unwrap();
    // reason: each block from 4097 rewrites key 100, and 4099 deletes the four others.
    assert_eq!(below.num_rows(), 8);
    let kept = run_after(&session, &changes(4098), || {}).await.unwrap();
    assert_eq!(
        run_after(&session, &changes(4097), || {
            store.record_first_kept_test(4098).unwrap();
        })
        .await
        .unwrap(),
        below,
    );
    refused(run_after(&session, &changes(4097), || {}).await);
    assert_eq!(run_after(&session, &changes(4098), || {}).await.unwrap(), kept);
    drop(session);
    drop(store);
    let store = tests::reopen(directory.path(), &document);
    let session = tests::session(&store, 64 << 20).await;
    refused(run_after(&session, &changes(4097), || {}).await);
    assert_eq!(run_after(&session, &changes(4098), || {}).await.unwrap(), kept);
}

/// A read of one entry selects the availability of that entry alone, however many entries the
/// capture names beside it: its rows name no other.
#[tokio::test]
async fn an_entry_read_selects_its_own_availability() {
    let entry = |number: u32| key(&format!("Entry{number}"));
    let state: BTreeMap<_, _> = (0..64)
        .map(|number| (entry(number), number.encode()))
        .chain([(CODE.to_vec(), code(Vec::new()))])
        .collect();
    let (_directory, store, _proven, _document) =
        closed(vec![state.clone(), state.clone(), state], Default::default(), None, &[]);
    let session = tests::session(&store, 64 << 20).await;
    let read = Entry::Main(Entry::of(&entry(7)).into_owned());
    let beside = Entry::Main(Entry::of(&entry(8)).into_owned());
    let captured = store
        .history(
            &session.tables().head,
            &[shukuzo_store::import::Requested {
                entries: BTreeSet::from([read.clone(), beside]),
                blocks: 4093..=4095,
            }],
            None,
        )
        .unwrap();
    let alone = BTreeSet::from([read.clone()]);
    let rows = captured.files(&read, 4093..=4095, |_, _| Ok(())).unwrap();
    assert_ne!(rows.as_slice(), []);
    for shukuzo_store::availability::Row { at, available, absent } in &rows {
        assert_eq!(**available, alone, "available at {at}");
        assert_eq!(absent.as_slice(), [], "absent at {at}");
    }
    captured.require(&alone, 4094..=4094, None).unwrap();
}

/// Point reads at each end of a window give the state at that block, a read from the first
/// history point holds no row and reads one file, and native reads partition and order rows per
/// entry kind.
#[tokio::test]
async fn native_reads_partition_and_order() {
    let executions = Arc::new(Mutex::new(Vec::new()));
    let runtime = ledger();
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
    let (_directory, store, proven, _document) =
        closed(vec![before.clone(), middle, after.clone()], Default::default(), None, &[]);
    let session = tests::session(&store, 64 << 20).await;
    let context = tests::context(&session);
    // reason: the oracle's entries over the window; a point read answers the keyed ones.
    let entries: BTreeSet<Entry> = store
        .availability(4093..=4095, store.head().unwrap().0)
        .unwrap()
        .iter()
        .flat_map(|row| row.available.iter())
        .filter(|entry| matches!(entry, Entry::Main(_) | Entry::Child(_)))
        .cloned()
        .collect();
    for (block, expected) in [(4093, before), (4095, after)] {
        let mut actual = BTreeMap::new();
        for entry in &entries {
            let rows = history::point(
                &tests::statement(&session, [entry.clone()]),
                entry.clone(),
                block,
                None,
                None,
                None,
            )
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
    // reason: each endpoint visits an entry's inputs in one producer.
    assert_eq!(executions.lock().len(), 2 * entries.len());

    let initial =
        Session::new(&Head::new(Arc::clone(&store)), proven.blocks()[1].clone(), 64 << 20).unwrap();
    let (_, plan) = history::read(
        &crate::tables::Statement::capture(
            initial.tables(),
            &initial.state().runtime_env().memory_pool,
            &[shukuzo_store::import::Requested {
                entries: BTreeSet::from([Entry::Main(Entry::of(b"created").into_owned())]),
                blocks: 4093..=4093,
            }],
        ),
        Entry::Main(Entry::of(b"created").into_owned()),
        4093..=4093,
        0,
        &Relation::Raw,
        None,
        Vec::new(),
    )
    .unwrap();
    executions.lock().clear();
    let initial_rows = collect(DataFrame::new(initial.state().clone(), plan), &executions).await;
    assert_eq!(initial_rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
    // reason: the first file range's changes files begin at the first history point, so the
    // entry's one file is read there and holds no row.
    assert_eq!(executions.lock().len(), 1);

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
                    entries: BTreeSet::from([entry.clone()]),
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
        (first.clone(), vec![None, Some(Tree::Next(Box::new(Tree::Leaf(11))))].encode()),
        (second.clone(), Vec::<Option<Tree>>::new().encode()),
    ]);
    let mut after = before.clone();
    let _ = after.remove(&first);
    let _ = after.remove(&second);
    let (directory, store, _, document) =
        closed(vec![before, after.clone(), after], Default::default(), None, &[]);
    let head = store.authority_set().head().unwrap().clone();
    drop(store);
    let kinds =
        [Kind::Storage(file::Storage::Changes(Entry::Main(Entry::of(&key("Trees")).into_owned())))];
    assert_eq!(tests::forget(directory.path(), &kinds), 1);
    let store = tests::reopen(directory.path(), &document);
    let session = Session::new(&Head::new(store), head, 64 << 20).unwrap();
    let context = tests::context(&session);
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
            &tests::statement(&session, [Entry::Main(Entry::of(&key("Trees")).into_owned())]),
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
        &tests::statement(&session, [Entry::Main(Entry::of(&key("Trees")).into_owned())]),
        Entry::Main(Entry::of(&key("Trees")).into_owned()),
        4094..=4095,
        4094,
        &Relation::Typed(tests::fields(
            session.tables(),
            Entry::Main(Entry::of(&key("Trees")).into_owned()),
            4094..=4095,
        )),
        None,
        Vec::new(),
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
            &tests::Setup { format: None, snapshots: &[], close },
        );
        let session = tests::session(&store, 64 << 20).await;
        let entries: BTreeSet<_> = trie_states
            .iter()
            .flat_map(|state| state.keys())
            .map(|key| Entry::Main(Entry::of(key).into_owned()))
            .collect();
        for (block, expected) in (4093..).zip(&trie_states) {
            let mut actual = BTreeMap::new();
            for entry in &entries {
                let rows = history::point(
                    &tests::statement(&session, [entry.clone()]),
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
                let entry = Entry::Main(Entry::of(key).into_owned());
                let rows = history::point(
                    &tests::statement(&session, [entry.clone()]),
                    entry,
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
