//! A history scan decodes only the blocks the filters it receives admit: an account's
//! extrinsics, found by the blocks it signed in and joined to their events, decode the events
//! of those blocks, wherever they lie in the scanned files.
use core::num::NonZeroUsize;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::AsArray as _;
use arrow::datatypes::{Int64Type, UInt32Type};
use datafusion::common::tree_node::{TreeNode as _, TreeNodeRecursion};
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool, TrackConsumersPool};
use frame_metadata::v15;
use parity_scale_codec::Encode as _;
use shukuzo_store::Store;
use shukuzo_test_utils::directory::Scratch;
use sp_core::crypto::AccountId32;
use sp_runtime::generic::Preamble;
use sp_runtime::{MultiAddress, OpaqueExtrinsic};

use crate::history::tests::bodies::{
    Call, Event, EventRecord, Ledger, LedgerEvent, Phase, metadata,
};
use crate::history::{Scan, tests};
use crate::session::{Head, Session};

/// The blocks the store keeps, closed in the 32-block files 4064 to 4095 and 4096 to 4127.
const KEPT: core::ops::RangeInclusive<u32> = 4093..=4127;
/// The 32 blocks the statement reads, across both files.
const FIRST: u32 = 4094;
const BLOCKS: u32 = 32;

/// Each account and the blocks it signs one extrinsic in: one block, three blocks in both
/// files, and none.
const SIGNERS: [(u8, &[u32]); 3] = [(3, &[4110]), (5, &[4095, 4105, 4120]), (7, &[])];

fn statement(account: u8) -> String {
    let last = FIRST + BLOCKS - 1;
    let address = sp_core::crypto::Ss58Codec::to_ss58check_with_version(
        &AccountId32::new([account; 32]),
        42_u16.into(),
    );
    format!(
        r#"SELECT block, index, count(*) AS events
           FROM (
               SELECT x.block, x.extrinsic AS index, unnest(e.value) AS event
               FROM extrinsics x
               JOIN (SELECT * FROM changes.Ledger.Events WHERE block BETWEEN {FIRST} AND {last}) e ON e.block = x.block
               WHERE x.block BETWEEN {FIRST} AND {last}
                 AND x.address."Id" = '{address}'

           )
           WHERE event.phase."ApplyExtrinsic" = index
           GROUP BY block, index
           ORDER BY block, index"#
    )
}

/// The answer's `(block, index, events)` rows and the blocks the events scan decoded; none
/// when the plan never polled the events scan.
async fn answer(session: &Session, sql: &str) -> (Vec<(u32, u32, i64)>, Option<usize>) {
    let plan = session.prepare(sql, Vec::new(), false).await.map(|(plan, _)| plan).unwrap();
    let plan = session.state().create_physical_plan(&plan).await.unwrap();
    let batches = datafusion::physical_plan::collect(Arc::clone(&plan), session.state().task_ctx())
        .await
        .unwrap();
    let rows = batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(|row| {
                (
                    batch.column(0).as_primitive::<UInt32Type>().value(row),
                    batch.column(1).as_primitive::<UInt32Type>().value(row),
                    batch.column(2).as_primitive::<Int64Type>().value(row),
                )
            })
        })
        .collect();
    let mut scans = Vec::new();
    let _ = plan
        .apply(|node| {
            if node.name() == "History" {
                let decoded = node
                    .metrics()
                    .and_then(|metrics| metrics.sum_by_name("blocks_decoded"))
                    .map(|count| count.as_usize());
                scans.push((node.schema(), decoded));
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
    // reason: the events scan's values hold the phase; the extrinsics and index scans' do not.
    let events: Vec<_> = scans
        .iter()
        .filter(|(schema, _)| {
            schema.field_with_name("value").is_ok_and(|value| {
                matches!(value.data_type(), arrow::datatypes::DataType::List(item) if matches!(item.data_type(), arrow::datatypes::DataType::Struct(members) if members.find("phase").is_some()))
            })
        })
        .collect();
    let [(_, decoded)] = events.as_slice() else {
        panic!("one events scan: {scans:?}");
    };
    (rows, *decoded)
}

/// One bare extrinsic per block, with either the signed extrinsics or a new record default
/// in every runtime.
#[derive(Clone, Copy)]
enum Fixture {
    Signers,
    Upgrades,
}

fn store(fixture: Fixture) -> (Scratch, Arc<Store>, Vec<u8>) {
    let events = frame_decode::storage::encode_storage_key_prefix("Storage", "Events").to_vec();
    // reason: a key type of two storage maps is an index, which finds the blocks an account
    // signed in through the extrinsics it signed.
    let maps = ["Nonces", "Holds"].map(|name| v15::StorageEntryMetadata {
        name,
        modifier: v15::StorageEntryModifier::Optional,
        ty: v15::StorageEntryType::Map {
            hashers: vec![v15::StorageHasher::Identity],
            key: scale_info::meta_type::<AccountId32>(),
            value: scale_info::meta_type::<u32>(),
        },
        default: Vec::new(),
        docs: Vec::new(),
    });
    let record_key = frame_decode::storage::encode_storage_key_prefix("Storage", "Record").to_vec();
    let extrinsic = |preamble: Preamble<MultiAddress<AccountId32, u32>, [u8; 64], ()>| {
        let mut bytes = preamble.encode();
        bytes.extend(Call::Ledger(Ledger::Empty).encode());
        OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&bytes)).unwrap()
    };
    let record = |index: u32, block: u32| EventRecord {
        phase: Phase::ApplyExtrinsic(index),
        event: Event::Ledger(LedgerEvent::Stored(block.into())),
        topics: Vec::new(),
    };
    let runtime = |block| {
        let (spec, modifier, default) = match fixture {
            Fixture::Signers => (1, v15::StorageEntryModifier::Optional, Vec::new()),
            Fixture::Upgrades => {
                (block, v15::StorageEntryModifier::Default, record(0, block).encode())
            }
        };
        let mut declarations = Vec::from(maps.clone());
        declarations.push(v15::StorageEntryMetadata {
            name: "Record",
            modifier,
            ty: v15::StorageEntryType::Plain(scale_info::meta_type::<EventRecord>()),
            default,
            docs: Vec::new(),
        });
        let metadata =
            metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>(), declarations);
        shukuzo_test_support::runtime::metadata_code(spec, 1, metadata.into())
    };
    let mut state = BTreeMap::new();
    let mut states = Vec::new();
    let mut bodies = Vec::new();
    for block in KEPT {
        let _ = state.insert(sp_storage::well_known_keys::CODE.to_vec(), runtime(block));
        // reason: the first kept block, which the bootstrap executes, carries no body.
        let signer = SIGNERS.iter().find(|(_, blocks)| blocks.contains(&block));
        let mut body = Vec::new();
        let mut records = Vec::new();
        if block != *KEPT.start() {
            body.push(extrinsic(Preamble::Bare(4)));
            records.push(record(0, block));
        }
        if matches!(fixture, Fixture::Signers)
            && let Some((account, _)) = signer
        {
            body.push(extrinsic(Preamble::Signed(
                MultiAddress::Id(AccountId32::new([*account; 32])),
                [9; 64],
                (),
            )));
            records.push(record(1, block));
        }
        let _ = state.insert(events.clone(), records.encode());
        let _ = state.insert(record_key.clone(), record(0, block).encode());
        states.push(state.clone());
        bodies.push(body);
    }
    let bodies: [Vec<OpaqueExtrinsic>; 35] = bodies.try_into().unwrap();
    let (directory, store, _, document) = tests::bootstrapped(
        runtime(*KEPT.start()),
        states,
        bodies,
        &tests::Setup { format: Some(42), snapshots: &[], close: false },
    );
    while tests::close(&store).is_some() {}
    (directory, store, document)
}

#[tokio::test]
async fn joined_events_decode_only_the_blocks_an_account_signed_in() {
    let (_directory, store, _) = store(Fixture::Signers);
    let events = frame_decode::storage::encode_storage_key_prefix("Storage", "Events").to_vec();
    let entry =
        shukuzo_core::merkle::Entry::Main(shukuzo_core::merkle::Entry::of(&events).into_owned());
    let changes =
        shukuzo_store::file::Kind::Storage(shukuzo_store::file::Storage::Changes(entry.clone()));
    assert_eq!(
        store
            .files(Some(&[entry]), FIRST, FIRST + BLOCKS - 1)
            .unwrap()
            .iter()
            .filter(|shukuzo_store::testing::KeptFile { kind, from: _, file: _ }| *kind == changes)
            .count(),
        2,
        "the statement's blocks lie in two closed events files"
    );
    // reason: the single-partition join pushes its build rows' keys as one struct list. Without
    // the join's filter the scan decodes the range, and with only the build rows' bounds, which
    // a join pushes for more than 150 distinct rows and here for any, the blocks between them.
    // The answer is the same each way: the parent applies every filter the scan was given. An
    // account signing nothing leaves the join no build rows, and it never reads its probe side.
    for (pushdown, distinct) in [(true, 150), (true, 0), (false, 150)] {
        let mut session = tests::session(&store, 64 << 20).await;
        let options = session.state_mut().config_mut().options_mut();
        options
            .set("datafusion.optimizer.enable_dynamic_filter_pushdown", &pushdown.to_string())
            .unwrap();
        options.optimizer.hash_join_inlist_pushdown_max_distinct_values = distinct;
        for (account, blocks) in SIGNERS {
            let expected: Vec<_> = blocks.iter().map(|&block| (block, 1, 1)).collect();
            let (rows, decoded) = answer(&session, &statement(account)).await;
            let case = format!("account {account}, pushdown {pushdown}, {distinct} distinct");
            assert_eq!(rows, expected, "{case}");
            let admitted = match (blocks.first().zip(blocks.last()), pushdown, distinct) {
                (None, _, _) => None,
                (Some(_), false, _) => Some(BLOCKS as usize),
                (Some((first, last)), true, 0) => Some((last - first + 1) as usize),
                (Some(_), true, _) => Some(blocks.len()),
            };
            assert_eq!(decoded, admitted, "{case}");
        }
    }
}

#[tokio::test]
async fn newest_calls_read_only_entered_runs() {
    let (directory, store, document) = store(Fixture::Upgrades);
    let mut session = tests::session(&store, 64 << 20).await;
    let reads = crate::probe::tests::Watch::bodies(&store);
    let sql = format!(
        "SELECT block FROM calls WHERE block BETWEEN {FIRST} AND {} ORDER BY block DESC LIMIT 5",
        FIRST + BLOCKS - 1
    );
    let _ =
        session.prepare(&sql.replace("SELECT block", "SELECT *"), Vec::new(), false).await.unwrap();
    assert_eq!(reads.passes(), 0);
    let rows = tests::rows(&mut session, &sql).await;
    let blocks = rows.column(0).as_primitive::<UInt32Type>();
    assert!(blocks.values().iter().copied().eq((FIRST..FIRST + BLOCKS).rev().take(5)));
    assert_eq!(reads.passes(), 5);

    drop((reads, session, store));
    {
        let database = redb::Database::open(directory.path().join("store.redb")).unwrap();
        let write = database.begin_write().unwrap();
        let runtimes = redb::TableDefinition::<[u8; 32], &[u8]>::new("runtimes");
        write.open_table(runtimes).unwrap().retain(|_, _| false).unwrap();
        write.commit().unwrap();
    }
    let store = tests::reopen(directory.path(), &document);
    let mut session = tests::session(&store, 64 << 20).await;
    let lookup = sql.replace("FROM calls", &format!("FROM events(X'{}')", "03".repeat(32)));
    let explain = tests::rows(&mut session, &format!("EXPLAIN {lookup}")).await;
    assert!(explain.num_rows() > 0);
    let error = tests::first_error(&session, &lookup).await;
    assert!(shukuzo_core::error::report(&error).contains("database lacks a record"), "{error}");
}

#[tokio::test]
async fn forward_calls_read_each_run_once() {
    let (_directory, store, _) = store(Fixture::Upgrades);
    let mut session = tests::session(&store, 64 << 20).await;
    let reads = crate::probe::tests::Watch::bodies(&store);
    let sql = format!(
        "SELECT block FROM calls WHERE block BETWEEN {FIRST} AND {} ORDER BY block",
        FIRST + BLOCKS - 1
    );
    let _ =
        session.prepare(&sql.replace("SELECT block", "SELECT *"), Vec::new(), false).await.unwrap();
    assert_eq!(reads.passes(), 0);
    let rows = tests::rows(&mut session, &sql).await;
    let blocks = rows.column(0).as_primitive::<UInt32Type>();
    assert!(blocks.values().iter().copied().eq(FIRST..FIRST + BLOCKS));
    assert_eq!(reads.passes(), BLOCKS as usize);
}

/// Equal declarations in successive runtimes hold one decoder reservation.
#[tokio::test]
async fn held_value_programs_are_charged_to_the_selection() {
    let (_directory, store, _) = store(Fixture::Upgrades);
    let head = Head::new(Arc::clone(&store));
    event_payloads(&head).await;
    for (table, projection, count) in [
        ("changes.Ledger.Record", "value.phase", BLOCKS),
        ("extrinsics", r#"address."Id""#, BLOCKS),
        ("calls", "encoded", BLOCKS),
        ("calls", "encoded", 1),
    ] {
        let tracked = Arc::new(TrackConsumersPool::new(
            GreedyMemoryPool::new(64 << 20),
            NonZeroUsize::new(1).unwrap(),
        ));
        let pool: Arc<dyn MemoryPool> = tracked.clone();
        let declared = head.declared(None).unwrap().unwrap();
        let session = head.served(&declared, Arc::clone(&pool)).unwrap();
        let before = pool.reserved();
        let reads = crate::probe::tests::Watch::bodies(&store);
        let (logical, _) = session
            .prepare(
                &format!(
                    "SELECT block, {projection} FROM {table} WHERE block BETWEEN {FIRST} AND {}",
                    FIRST + count - 1
                ),
                Vec::new(),
                false,
            )
            .await
            .unwrap();
        let physical = session.state().create_physical_plan(&logical).await.unwrap();
        let mut selections = Vec::new();
        let _ = physical
            .apply(|plan| {
                if let Some(scan) = plan.downcast_ref::<Scan>() {
                    selections.push(scan.clone());
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        let [scan] = selections.as_slice() else {
            panic!("one history scan, not {}", selections.len());
        };
        let source = &scan.source;
        let selection_refs = source.selection.as_ref().map(|(memory, paths, fields)| {
            if table == "extrinsics" {
                let arrow::datatypes::DataType::Struct(members) =
                    fields.field_with_name("address").unwrap().data_type()
                else {
                    panic!("the address has variants");
                };
                assert_eq!(members.len(), 1);
                assert!(members.find("Id").is_some());
            } else {
                assert!(!paths.as_ref().unwrap().is_empty());
            }
            let metrics: Vec<_> = tracked
                .metrics()
                .into_iter()
                .filter(|metric| metric.name == memory.consumer().name())
                .collect();
            let [metric] = metrics.as_slice() else {
                panic!("one selection consumer: {metrics:?}");
            };
            assert_eq!(metric.reserved, memory.size());
            assert_eq!(
                metric.peak, metric.reserved,
                "the selection retains all charges made while narrowing its paths"
            );
            (Arc::downgrade(memory), Arc::downgrade(fields))
        });
        if table == "extrinsics" {
            assert!(selection_refs.is_some());
        }
        assert_eq!(reads.passes(), 0, "planned {table}");
        let planned = pool.reserved();
        let config = session.state().config().clone().with_batch_size(1);
        // Charge input buffers separately so only the projection changes the statement's figure.
        let runtime = datafusion::execution::runtime_env::RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(64 << 20)))
            .build_arc()
            .unwrap();
        let input = datafusion::execution::TaskContext::default()
            .with_session_config(config)
            .with_runtime(runtime);
        let output = crate::table::charge(Arc::new(scan.projection_memory.new_empty())).unwrap();
        let mut batches = crate::history::batches::batches(
            Arc::clone(source),
            Arc::new(input),
            Some(scan.clone()),
            None,
            output,
        )
        .unwrap();
        let mut reserved = None;
        let mut blocks = Vec::new();
        for batch in batches.by_ref() {
            let batch = batch.unwrap();
            let numbers = batch.column_by_name("block").unwrap().as_primitive::<UInt32Type>();
            blocks.extend_from_slice(numbers.values());
            drop(batch);
            let held = pool.reserved();
            assert!(held > planned, "{table}");
            assert_eq!(*reserved.get_or_insert(held), held, "{table}");
        }
        blocks.sort_unstable();
        assert!(blocks.into_iter().eq(FIRST..FIRST + count), "{table}");
        drop(batches);
        assert_eq!(pool.reserved(), planned, "{table}");
        let total = if table == "changes.Ledger.Record" { 0 } else { count as usize };
        assert_eq!(reads.passes(), total, "executed {table}");
        let retained = Arc::clone(source);
        drop((selections, physical, logical));
        if let Some((memory, paths)) = &selection_refs {
            assert!(memory.strong_count() > 0);
            assert!(paths.strong_count() > 0);
        }
        drop(retained);
        if let Some((memory, paths)) = &selection_refs {
            assert_eq!(memory.strong_count(), 0);
            assert_eq!(paths.strong_count(), 0);
        }
        assert_eq!(pool.reserved(), before, "the plan releases its selection");
    }
}

/// The last event program ends with the stream even while the plan is held.
async fn event_payloads(head: &Head) {
    let declared = head.declared(None).unwrap().unwrap();
    for (table, column) in [("events", "encoded"), ("events.Ledger.Stored", "value")] {
        for count in [1, BLOCKS] {
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 << 20));
            let session = head.served(&declared, Arc::clone(&pool)).unwrap();
            let before = pool.reserved();
            let sql = format!(
                "SELECT {column} FROM {table} WHERE block BETWEEN {FIRST} AND {}",
                FIRST + count - 1
            );
            let (logical, _) = session.prepare(&sql, Vec::new(), false).await.unwrap();
            let physical = session.state().create_physical_plan(&logical).await.unwrap();
            let planned = pool.reserved();
            let rows = datafusion::physical_plan::collect(
                Arc::clone(&physical),
                session.state().task_ctx(),
            )
            .await
            .unwrap();
            assert_eq!(
                rows.iter().map(arrow::array::RecordBatch::num_rows).sum::<usize>(),
                count as usize
            );
            drop(rows);
            assert_eq!(pool.reserved(), planned, "{sql}");
            drop((physical, logical));
            assert_eq!(pool.reserved(), before, "{sql}");
        }
    }
}
