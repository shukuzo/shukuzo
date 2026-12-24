use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::array::{Array as _, AsArray as _};
use arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use datafusion::dataframe::DataFrame;
use frame_metadata::v14;
use futures::StreamExt as _;
use parity_scale_codec::Encode as _;
use scale_info::TypeInfo as _;
use shukuzo_core::merkle::Entry;
use shukuzo_store::file::{self, Kind};
use sp_core::crypto::AccountId32;
use sp_runtime::traits::BlakeTwo256;
use sp_storage::well_known_keys;
use sp_trie::{LayoutV1, Trie as _, TrieMut as _};

use crate::history;
use crate::history::tests::{self, Tree};
use crate::session::Session;
use crate::session::tests::Head;

fn key(name: &str) -> Vec<u8> {
    frame_decode::storage::encode_storage_key_prefix("Storage", name).to_vec()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_index_batches_keep_the_batch_size_and_restart_after_a_drop() {
    let runtime = tests::code(vec![tests::pallet(
        ("Ledger", 7),
        "Storage",
        ["Map", "Other"]
            .into_iter()
            .map(|name| {
                tests::entry(
                    name,
                    v14::StorageEntryType::Map {
                        hashers: vec![v14::StorageHasher::Identity; 2],
                        key: scale_info::meta_type::<(AccountId32, u32)>(),
                        value: scale_info::meta_type::<u32>(),
                    },
                    None,
                )
            })
            .collect(),
    )]);
    let before = BTreeMap::from([(well_known_keys::CODE.to_vec(), runtime)]);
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
    let planning = tests::statement(&session);
    let value = ScalarValue::Binary(Some(vec![0; 32]));
    let plan =
        crate::index::table(&planning, index, &value, 4094..=4094).unwrap().logical_plan().clone();
    let frame = || {
        DataFrame::new(
            datafusion::execution::session_state::SessionStateBuilder::new_from_existing(
                session.state().clone(),
            )
            .with_config(session.state().config().clone().with_batch_size(7))
            .build(),
            plan.clone(),
        )
    };
    let batches = frame().collect().await.unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 128);
    assert!(batches.iter().all(|batch| batch.num_rows() <= 7));
    drop(batches);
    let mut stream = frame().execute_stream().await.unwrap();
    assert!((1..=7).contains(&stream.next().await.unwrap().unwrap().num_rows()));
    drop(stream);
    let batches = frame().collect().await.unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 128);
}

#[tokio::test]
async fn bounded_open_history_survives_append_and_closing() {
    let runtime = tests::code(vec![tests::pallet(
        ("Ledger", 7),
        "Storage",
        ["Map", "Other"]
            .into_iter()
            .map(|name| {
                tests::entry(
                    name,
                    v14::StorageEntryType::Map {
                        hashers: vec![v14::StorageHasher::Identity],
                        key: scale_info::meta_type::<AccountId32>(),
                        value: scale_info::meta_type::<u32>(),
                    },
                    None,
                )
            })
            .collect(),
    )]);
    let prefix = key("Map");
    let first = [prefix.clone(), vec![7; 32]].concat();
    let second = [prefix.clone(), vec![8; 32]].concat();
    let before = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), runtime),
        (first.clone(), 10_u32.encode()),
    ]);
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
        .prepare(r#"SELECT value FROM "Ledger"."Map" ORDER BY value"#, Vec::new(), false)
        .await
        .map(|(plan, _)| plan)
        .unwrap();
    let entry = Entry::Main(Entry::of(&prefix).into_owned());
    let head = store.authority_set().head().unwrap().clone();
    let captured = store
        .history(
            &head,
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
    let (_, raw) = tests::raw_read(&tests::statement(&session), &entry, 4094..=4094, 4094).unwrap();
    let index = scale_info::Path {
        segments: AccountId32::type_info().path.segments.into_iter().map(str::to_owned).collect(),
    };
    let selected = tests::statement(&session);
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
    let mut scanned = 0;
    while let Some(batch) =
        scan.read_with(&mut shukuzo_core::memory::Charge::default(), &|_| Ok(()), None).unwrap()
    {
        scanned += batch.len();
    }
    assert_eq!(scanned, 2);
    drop(scan);
    let latest = tests::session(&store, 64 << 20).await;
    let plan = latest
        .prepare(r#"SELECT value FROM "Ledger"."Map""#, Vec::new(), false)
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
    crate::boundary::tests::drain();
    assert!(released.upgrade().is_none());
    let store = tests::reopen(directory.path(), &document);
    tests::runtimes::append(&store, &mut authority, &headers[3], &states[2], &states[3]);
    let session = tests::session(&store, 64 << 20).await;
    let plan = session
        .prepare(r#"SELECT value FROM "Ledger"."Map" ORDER BY value"#, Vec::new(), false)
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
        tests::raw_read(&tests::statement(&session), &entry, 4096..=4096, 4096).unwrap();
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
async fn run_after<F: FnOnce()>(
    session: &Session,
    sql: &str,
    between: F,
) -> Result<RecordBatch, String> {
    let (plan, _) = session
        .prepare(sql, Vec::new(), false)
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
    tests::code(vec![tests::pallet(
        ("Ledger", 0),
        "Storage",
        vec![
            tests::entry(
                "Map",
                v14::StorageEntryType::Map {
                    hashers: vec![v14::StorageHasher::Identity],
                    key: scale_info::meta_type::<u32>(),
                    value: scale_info::meta_type::<Option<u32>>(),
                },
                None,
            ),
            tests::entry(
                "Items",
                v14::StorageEntryType::Plain(scale_info::meta_type::<Vec<Option<u32>>>()),
                None,
            ),
        ],
    )])
}

/// A changes plan reads the changes of its first block. Because statements hold no store view
/// between requests, advancing the kept floor causes open and later plans below that floor to
/// refuse loudly, including after reopen, while reads from the first kept block return their rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn table_changes_below_the_kept_floor_refuses() {
    let runtime = ledger();
    let map = |number: u32| [key("Map"), number.encode()].concat();
    let states: Vec<BTreeMap<Vec<u8>, Vec<u8>>> = (0..12_u32)
        .map(|block| {
            let mut state = BTreeMap::from([
                (well_known_keys::CODE.to_vec(), runtime.clone()),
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
            "SELECT block, key_0, value FROM changes.Ledger.Map WHERE block BETWEEN {from} AND 4100 ORDER BY block, key_0"
        )
    };
    let refused = |result: Result<RecordBatch, String>| {
        let error = result.unwrap_err();
        assert!(error.contains("no history is kept at block 4097"), "{error}");
    };
    let mut session = tests::session(&store, 64 << 20).await;
    let below = run_after(&session, &changes(4097), || {}).await.unwrap();
    // reason: each block from 4097 rewrites key 100, and 4099 deletes the four others.
    assert_eq!(below.num_rows(), 8);
    let kept = run_after(&session, &changes(4098), || {}).await.unwrap();
    refused(
        run_after(&session, &changes(4097), || {
            store.record_first_kept_test(4098).unwrap();
        })
        .await,
    );
    session = tests::session(&store, 64 << 20).await;
    refused(run_after(&session, &changes(4097), || {}).await);
    assert_eq!(run_after(&session, &changes(4098), || {}).await.unwrap(), kept);
    drop(session);
    drop(store);
    let store = tests::reopen(directory.path(), &document);
    let session = tests::session(&store, 64 << 20).await;
    refused(run_after(&session, &changes(4097), || {}).await);
    assert_eq!(run_after(&session, &changes(4098), || {}).await.unwrap(), kept);
}

#[tokio::test]
async fn history_preserves_authenticated_absence() {
    let runtime = tests::code(vec![tests::pallet(
        ("Ledger", 0),
        "Storage",
        vec![tests::entry(
            "Trees",
            v14::StorageEntryType::Map {
                hashers: vec![v14::StorageHasher::Identity],
                key: scale_info::meta_type::<Tree>(),
                value: scale_info::meta_type::<Vec<Option<Tree>>>(),
            },
            None,
        )],
    )]);
    let first = [key("Trees"), Tree::Next(Box::new(Tree::Leaf(1))).encode()].concat();
    let second = [key("Trees"), Tree::Next(Box::new(Tree::Leaf(2))).encode()].concat();
    let before = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), runtime),
        (first.clone(), vec![None, Some(Tree::Next(Box::new(Tree::Leaf(11))))].encode()),
        (second.clone(), Vec::<Option<Tree>>::new().encode()),
    ]);
    let mut after = before.clone();
    let _ = after.remove(&first);
    let _ = after.remove(&second);
    let (_directory, store, _, _) =
        tests::closed(vec![before, after.clone(), after], Default::default(), None, &[]);
    let head = store.authority_set().head().unwrap().clone();
    let session = Session::try_new(&Head::new(store), head, 64 << 20).unwrap();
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
            &tests::statement(&session),
            Entry::Main(Entry::of(&key("Trees")).into_owned()),
            4094..=end,
            tests::fields(&session, Entry::Main(Entry::of(&key("Trees")).into_owned()), 4094..=end),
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
                assert!(batch.column_by_name("value").unwrap().is_null(row));
            }
        }
    }
    let (_, rows) = tests::typed_read(
        &tests::statement(&session),
        &Entry::Main(Entry::of(&key("Trees")).into_owned()),
        4094..=4095,
        4094,
        tests::fields(&session, Entry::Main(Entry::of(&key("Trees")).into_owned()), 4094..=4095),
    )
    .unwrap();
    let _ = context
        .register_table(
            "deletions",
            Arc::new(datafusion::catalog::view::ViewTable::new(rows, None)),
        )
        .unwrap();
    let rows = tests::runtimes::collect(&context, "SELECT key_0, value FROM deletions").await;
    let mut keys = tests::opaque(rows.column(0));
    keys.sort();
    assert_eq!(keys, [1, 2].map(|leaf| Tree::Next(Box::new(Tree::Leaf(leaf))).encode()));
    assert_eq!(rows.column(1).null_count(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn relations_match_sdk_trie_reads() {
    let runtime = tests::code(Vec::new());
    let main = |prefix: u8, key: u8| [[prefix; 32].as_slice(), &[key]].concat();
    let state = |rows: &[(Vec<u8>, &[u8])]| {
        let mut state = BTreeMap::from([(well_known_keys::CODE.to_vec(), runtime.clone())]);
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
                let entry = Entry::Main(Entry::of(key).into_owned());
                let rows = history::point(
                    &tests::statement(&session),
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
