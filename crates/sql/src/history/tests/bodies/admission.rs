//! A history scan decodes only the blocks the filters it receives admit: an account's
//! extrinsics, found by the blocks it signed in and joined to their events, decode the events
//! of those blocks, wherever they lie in the scanned files.
use crate::history::tests::bodies::{
    Call, Event, EventRecord, Ledger, LedgerEvent, Phase, metadata,
};
use crate::history::{Scan, Selection, tests};
use crate::session::{Head, Session};
use arrow::array::AsArray as _;
use arrow::datatypes::{DataType, Int64Type, UInt32Type};
use core::num::NonZeroUsize;
use datafusion::common::tree_node::{TreeNode as _, TreeNodeRecursion};
use datafusion::execution::memory_pool::{
    GreedyMemoryPool, MemoryConsumer, MemoryPool, TrackConsumersPool,
};
use frame_metadata::v15;
use parity_scale_codec::Encode as _;
use scale_info::meta_type;
use shukuzo_store::Store;
use shukuzo_store::schema::Selected;
use shukuzo_test_support::runtime::metadata_code;
use shukuzo_test_utils::directory::Scratch;
use sp_core::crypto::AccountId32;
use sp_runtime::generic::Preamble;
use sp_runtime::{MultiAddress, OpaqueExtrinsic};
use sp_storage::well_known_keys::CODE;
use std::collections::BTreeMap;
use std::sync::Arc;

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
    let account = hex::encode([account; 32]);
    format!(
        r#"SELECT block, index, count(*) AS events
           FROM (
               SELECT x.block, x.index, unnest(e.value) AS event
               FROM extrinsics x
               JOIN table_changes('Ledger.Events', {FIRST}, {last}) e ON e.block = x.block
               WHERE x.block BETWEEN {FIRST} AND {last}
                 AND x.signed_account = X'{account}'

           )
           WHERE event.phase.variants."ApplyExtrinsic"._0 = index
           GROUP BY block, index
           ORDER BY block, index"#
    )
}

/// The answer's `(block, index, events)` rows and the blocks the events scan decoded; none
/// when the plan never polled the events scan.
async fn answer(session: &Session, sql: &str) -> (Vec<(u32, u32, i64)>, Option<usize>) {
    let plan = session
        .prepare(sql, datafusion::common::ParamValues::List(Vec::new()), false)
        .await
        .map(|(plan, _)| plan)
        .unwrap();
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
                matches!(value.data_type(), DataType::List(item) if matches!(item.data_type(), DataType::Struct(members) if members.find("phase").is_some()))
            })
        })
        .collect();
    let [(_, decoded)] = events.as_slice() else {
        panic!("one events scan: {scans:?}");
    };
    (rows, *decoded)
}

/// The store keeping [`KEPT`]: each block's events, one bare extrinsic and the extrinsic its
/// signer in [`SIGNERS`] signs, closed in files.
fn store() -> (Scratch, Arc<Store>) {
    let events = frame_decode::storage::encode_storage_key_prefix("Storage", "Events").to_vec();
    // reason: a key type of two storage maps is an index, which finds the blocks an account
    // signed in through the extrinsics it signed.
    let maps = ["Nonces", "Holds"].map(|name| v15::StorageEntryMetadata {
        name,
        modifier: v15::StorageEntryModifier::Optional,
        ty: v15::StorageEntryType::Map {
            hashers: vec![v15::StorageHasher::Identity],
            key: meta_type::<AccountId32>(),
            value: meta_type::<u32>(),
        },
        default: Vec::new(),
        docs: Vec::new(),
    });
    let record_key = frame_decode::storage::encode_storage_key_prefix("Storage", "Record").to_vec();
    let mut declarations = Vec::from(maps);
    declarations.push(v15::StorageEntryMetadata {
        name: "Record",
        modifier: v15::StorageEntryModifier::Optional,
        ty: v15::StorageEntryType::Plain(meta_type::<EventRecord>()),
        default: Vec::new(),
        docs: Vec::new(),
    });
    let runtime = metadata_code(
        1,
        1,
        metadata(meta_type::<MultiAddress<AccountId32, u32>>(), declarations).into(),
    );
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
    let mut state = BTreeMap::from([(CODE.to_vec(), runtime.clone())]);
    let mut states = Vec::new();
    let mut bodies = Vec::new();
    for block in KEPT {
        // reason: the first kept block, which the bootstrap executes, carries no body.
        let signer = SIGNERS.iter().find(|(_, blocks)| blocks.contains(&block));
        let mut body = Vec::new();
        let mut records = Vec::new();
        if block != *KEPT.start() {
            body.push(extrinsic(Preamble::Bare(4)));
            records.push(record(0, block));
        }
        if let Some((account, _)) = signer {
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
    let (directory, store, _, _) = tests::bootstrapped(
        runtime,
        states,
        bodies,
        &tests::Setup { format: None, equal: false, snapshots: &[], aliases: &[], close: false },
    );
    while tests::close(&store).is_some() {}
    (directory, store)
}

#[tokio::test]
async fn joined_events_decode_only_the_blocks_an_account_signed_in() {
    let (_directory, store) = store();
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
    // reason: one partition plans a single-partition join, which pushes its build rows' keys as
    // one struct list, several a partitioned one, whose filter routes each row to its
    // partition's build rows. Without the join's filter the scan decodes the range, and with
    // only the build rows' bounds, which a join pushes for more than 150 distinct rows and
    // here for any, the blocks between them. The answer is the same each way: the parent
    // applies every filter the scan was given. An account signing nothing leaves the join no
    // build rows, and it never reads its probe side.
    for (partitions, pushdown, distinct) in
        [(1, true, 150), (4, true, 150), (1, true, 0), (1, false, 150), (4, false, 150)]
    {
        let mut session = tests::session(&store, 64 << 20).await;
        let options = session.state_mut().config_mut().options_mut();
        options.execution.target_partitions = partitions;
        options
            .set("datafusion.optimizer.enable_dynamic_filter_pushdown", &pushdown.to_string())
            .unwrap();
        options.optimizer.hash_join_inlist_pushdown_max_distinct_values = distinct;
        for (account, blocks) in SIGNERS {
            let expected: Vec<_> = blocks.iter().map(|&block| (block, 1, 1)).collect();
            let (rows, decoded) = answer(&session, &statement(account)).await;
            let case = format!(
                "account {account}, {partitions} partitions, pushdown {pushdown}, {distinct} distinct"
            );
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

/// A scan holds the charged decoder of a selected storage member until its plan is gone.
#[tokio::test]
async fn held_value_programs_are_charged_to_the_selection() {
    check_held_programs(ProgramSource::Storage).await;
}

/// A scan's selection charges the extrinsic programs it holds to its reservation, which releases
/// them with the plan.
#[tokio::test]
async fn held_extrinsic_value_programs_are_charged_to_the_selection() {
    check_held_programs(ProgramSource::Bodies).await;
}

/// The paths of `full` that `narrowed` keeps, as indices of the struct members from the root.
fn selected_paths(
    full: &DataType,
    narrowed: &DataType,
    prefix: &mut Vec<usize>,
    paths: &mut Vec<Vec<usize>>,
) {
    let (DataType::Struct(full_members), DataType::Struct(kept)) = (full, narrowed) else {
        paths.push(prefix.clone());
        return;
    };
    if full == narrowed {
        paths.push(prefix.clone());
        return;
    }
    for member in kept {
        let Some((index, source)) =
            full_members.iter().enumerate().find(|(_, source)| source.name() == member.name())
        else {
            panic!("the narrowed member {} is declared by the value", member.name());
        };
        prefix.push(index);
        selected_paths(source.data_type(), member.data_type(), prefix, paths);
        let _ = prefix.pop();
    }
}

#[derive(PartialEq, Eq)]
enum ProgramSource {
    Storage,
    Bodies,
}

async fn check_held_programs(relation: ProgramSource) {
    let changes = format!("table_changes('Ledger.Record', {FIRST}, {})", FIRST + BLOCKS - 1);
    let (projection, table): (&str, &str) = if relation == ProgramSource::Storage {
        ("value.phase", &changes)
    } else {
        ("call.name", "extrinsics")
    };
    let (_directory, store) = store();
    let tracked = Arc::new(TrackConsumersPool::new(
        GreedyMemoryPool::new(64 << 20),
        NonZeroUsize::new(1).unwrap(),
    ));
    let pool: Arc<dyn MemoryPool> = tracked.clone();
    let head = Head::new(store);
    let declared = head.declared(None, Vec::new()).await.unwrap().unwrap();
    let session = head.served(&declared, Arc::clone(&pool), Vec::new()).unwrap();
    let before = pool.reserved();
    let (logical, _) = session
        .prepare(
            &format!(
                "SELECT block, {projection} FROM {table} WHERE block BETWEEN {FIRST} AND {}",
                FIRST + BLOCKS - 1
            ),
            datafusion::common::ParamValues::List(Vec::new()),
            false,
        )
        .await
        .unwrap();
    let physical = session.state().create_physical_plan(&logical).await.unwrap();
    let mut selections = Vec::new();
    let _ = physical
        .apply(|plan| {
            if let Some(scan) = plan.downcast_ref::<Scan>() {
                selections.push(scan.source.clone());
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
    let [source] = selections.as_slice() else {
        panic!("one history scan, not {}", selections.len());
    };
    let Selection { _memory: memory, programs } = source.selection.as_ref().unwrap();
    let typed = &source.inputs.first().unwrap().typed;
    let typed = typed.as_ref().unwrap();
    let full = if relation == ProgramSource::Storage {
        typed.declared.storage.as_ref().unwrap().value().field()
    } else {
        typed.declared.extrinsics.as_ref().unwrap().field()
    };
    let narrowed = crate::history::compiled(programs, &typed.declared.metadata).unwrap();
    let mut paths = Vec::new();
    selected_paths(full.data_type(), narrowed.field().data_type(), &mut Vec::new(), &mut paths);
    let held: usize = programs
        .iter()
        .map(|(_, selected)| match (&relation, selected.as_ref()) {
            (ProgramSource::Storage, Selected::Storage { program, .. }) => program.size(),
            (ProgramSource::Bodies, Selected::Extrinsics { selection, .. }) => selection.size(),
            (ProgramSource::Storage, Selected::Extrinsics { selection: _ })
            | (ProgramSource::Bodies, Selected::Storage { program: _ }) => {
                panic!("the selection must decode the requested program kind")
            }
        })
        .sum();
    assert!(held > 0);
    if relation == ProgramSource::Storage {
        let allocation = Arc::new(MemoryConsumer::new("storage value programs").register(&pool));
        assert_eq!(allocation.size(), 0);
        let compiled = crate::history::programs(&source.inputs, &paths, &allocation).unwrap();
        assert_eq!(allocation.size(), held);
        drop((compiled, allocation));
    }
    let metrics: Vec<_> = tracked
        .metrics()
        .into_iter()
        .filter(|metric| metric.name == memory.consumer().name())
        .collect();
    let [metric] = metrics.as_slice() else {
        panic!("one selection consumer: {metrics:?}");
    };
    assert!(memory.size() >= held);
    assert_eq!(metric.reserved, memory.size());
    assert_eq!(
        metric.peak, metric.reserved,
        "the selection retains all charges made while compiling its programs"
    );
    let retained = Arc::clone(source);
    let memory = Arc::downgrade(memory);
    let programs = Arc::downgrade(programs);
    drop((selections, physical, logical));
    assert!(memory.strong_count() > 0);
    assert!(programs.strong_count() > 0);
    drop(retained);
    assert_eq!(memory.strong_count(), 0);
    assert_eq!(programs.strong_count(), 0);
    assert_eq!(pool.reserved(), before, "the plan releases its programs");
}
