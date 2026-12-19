use core::num::{NonZeroU32, NonZeroUsize};
use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::array::{
    Array as _, ArrayRef, AsArray as _, FixedSizeBinaryArray, RecordBatch,
    TimestampMillisecondArray, UInt32Array,
};
use arrow::datatypes::{DataType, Int64Type, TimestampMillisecondType, UInt32Type};
use datafusion::catalog::{MemTable, TableProvider as _};
use datafusion::common::DataFusionError;
use datafusion::physical_plan::ExecutionPlanProperties as _;
use datafusion::prelude::SessionContext;
use frame_metadata::v15;
use futures::TryStreamExt as _;
use parity_scale_codec::Encode;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use serde_json::{Value, json};
use shukuzo_core::merkle::Entry;
use shukuzo_store::ErrorKind;
use shukuzo_store::chain::Request;
use shukuzo_store::file::{self, Kind};
use shukuzo_store::finality::WarpSyncFragment;
use shukuzo_store::import::Direction;
use shukuzo_store::pruning::Pruning;
use sp_core::crypto::AccountId32;
use sp_core::{H256, Pair as _};
use sp_runtime::generic::Preamble;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::{Justifications, MultiAddress, OpaqueExtrinsic};
use sp_storage::{StateVersion, Storage, well_known_keys};

use crate::block;
use crate::history::tests::bodies::wire::{Call, Ledger};
use crate::history::tests::{self, bodies, point_read, runtimes};
use crate::session::Session;
use crate::session::tests::Head;

mod stream;

const DAY: u64 = 86_400_000;

pub(crate) fn table(
    session: &Session,
    blocks: RangeInclusive<u32>,
) -> datafusion::common::Result<datafusion::catalog::view::ViewTable> {
    block::provider(Arc::clone(session.client()), "blocks".into(), blocks)
}

/// `result` failed with the store error of `kind` that `expected` accepts.
fn refused<T>(
    result: datafusion::common::Result<T>,
    kind: ErrorKind,
    expected: fn(&shukuzo_store::StoreError) -> bool,
) {
    let Err(DataFusionError::Context(_, error)) = result else {
        panic!("a block refusal");
    };
    let DataFusionError::External(error) = *error else {
        panic!("a store refusal");
    };
    let error = error.downcast_ref::<shukuzo_store::StoreError>().unwrap();
    assert_eq!(error.kind(), kind, "{error}");
    assert!(expected(error), "{error:?}");
}

#[tokio::test]
async fn preserve_captured_values() {
    let old = tests::code(Vec::new());
    let mut next = old.clone();
    next.extend([0, 2, 1, b'x']);
    let states = [
        BTreeMap::from([(well_known_keys::CODE.to_vec(), old.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), next.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), next.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), old.clone())]),
    ];
    let (_directory, store, headers, mut authority, _document) =
        runtimes::setup(&states, json!({}), json!({}), 0);
    let initial = tests::session(&store, 64 << 20).await;
    let genesis = table(&initial, 0..=0).unwrap();
    assert_eq!(tests::close(&store), Some(0..=0));
    for point in 1..3 {
        runtimes::append(
            &store,
            &mut authority,
            &headers[point],
            &states[point - 1],
            &states[point],
        );
    }
    let session = tests::session(&store, 64 << 20).await;
    let blocks = table(&session, 0..=2).unwrap();
    let schema = blocks.schema();
    let context = tests::context(&session);
    let _ = context.register_table("blocks", Arc::new(blocks)).unwrap();
    let _ = context.register_table("genesis", Arc::new(genesis)).unwrap();
    runtimes::append(&store, &mut authority, &headers[3], &states[2], &states[3]);
    register(&context, &session, "later", 0..=2);
    let hash = |values: Vec<Option<H256>>| -> ArrayRef {
        Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                values.iter().map(|value| value.as_ref().map(H256::as_bytes)),
                32,
            )
            .unwrap(),
        )
    };
    let expected = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(UInt32Array::from(vec![0, 1, 2])),
            Arc::new(
                TimestampMillisecondArray::from(vec![None, Some(1000), Some(2000)])
                    .with_timezone("UTC"),
            ),
            hash(headers[..3].iter().map(|header| Some(header.hash())).collect()),
            hash(headers[..3].iter().map(|header| Some(header.parent_hash)).collect()),
            hash(headers[..3].iter().map(|header| Some(header.state_root)).collect()),
            hash(headers[..3].iter().map(|header| Some(header.extrinsics_root)).collect()),
            Arc::new(arrow::array::BinaryArray::from_iter_values(
                headers[..3].iter().map(Encode::encode),
            )),
        ],
    )
    .unwrap();
    let _ = context
        .register_table(
            "expected",
            Arc::new(MemTable::try_new(expected.schema(), vec![vec![expected.clone()]]).unwrap()),
        )
        .unwrap();
    assert_eq!(runtimes::collect(&context, "SELECT * FROM blocks ORDER BY block").await, expected);
    assert_eq!(runtimes::collect(&context, "SELECT * FROM later ORDER BY block").await, expected);
    for fields in [
        "count(*) AS n",
        "block, parent_hash, hash, timestamp",
        "block, state_root, hash, extrinsics_root",
        "sum(block) AS n, count(timestamp) AS timed",
        "block, lag(hash) OVER (ORDER BY block) AS previous",
    ] {
        let suffix = if fields.starts_with("count") || fields.starts_with("sum") {
            ""
        } else {
            " ORDER BY block"
        };
        let actual =
            runtimes::collect(&context, &format!("SELECT {fields} FROM blocks{suffix}")).await;
        let reference =
            runtimes::collect(&context, &format!("SELECT {fields} FROM expected{suffix}")).await;
        assert_eq!(actual, reference, "{fields}");
    }
    for predicate in [
        "block=1",
        "timestamp IS NULL",
        "timestamp IS NOT NULL",
        "hash<>parent_hash",
        "state_root=extrinsics_root",
        "block BETWEEN 1 AND 2",
    ] {
        let actual = runtimes::collect(
            &context,
            &format!("SELECT * FROM blocks WHERE {predicate} ORDER BY block"),
        )
        .await;
        let reference = runtimes::collect(
            &context,
            &format!("SELECT * FROM expected WHERE {predicate} ORDER BY block"),
        )
        .await;
        assert_eq!(actual, reference, "{predicate}");
    }
    assert_eq!(
        tests::count(
            &context,
            "SELECT count(*) FROM blocks a JOIN blocks b ON a.hash=b.parent_hash"
        )
        .await,
        2
    );
    assert_eq!(tests::count(&context, "SELECT count(*) FROM genesis").await, 1);
    refused(table(&session, 0..=3), ErrorKind::Unavailable, |error| {
        matches!(error, shukuzo_store::StoreError::MissingHistory { block: 3 })
    });
    refused(table(&session, RangeInclusive::new(2, 1)), ErrorKind::Request, |error| {
        matches!(error, shukuzo_store::StoreError::InvalidRange)
    });
    drop(initial);
    drop(session);
    drop(store);
    assert_eq!(runtimes::collect(&context, "SELECT * FROM blocks ORDER BY block").await, expected);
}

#[tokio::test]
async fn block_columns_are_lazy() {
    let old = tests::code(Vec::new());
    let invalid = runtimes::failing();
    let states = [
        BTreeMap::from([(well_known_keys::CODE.to_vec(), old.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), invalid.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), old.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), old.clone())]),
    ];
    let (_directory, store, headers, mut authority, _document) =
        runtimes::setup(&states, json!({}), json!({}), 0);
    runtimes::append(&store, &mut authority, &headers[1], &states[0], &states[1]);
    // reason: block 2 is the first executed by the invalid code written at block 1.
    runtimes::append(&store, &mut authority, &headers[2], &states[1], &states[2]);
    runtimes::append(&store, &mut authority, &headers[3], &states[2], &states[3]);
    let mut session = tests::session(&store, 64 << 20).await;
    for sql in [
        "SELECT count(*) FROM blocks",
        "SELECT block, parent_hash, hash FROM blocks",
        "SELECT * FROM chains",
    ] {
        let _ = tests::rows(&mut session, sql).await;
    }
    let blocks = table(&session, 0..=1).unwrap();
    let context = tests::context(&session);
    let _ = context.register_table("blocks", Arc::new(blocks)).unwrap();
    for sql in [
        "SELECT count(*) FROM blocks",
        "SELECT block, parent_hash, hash FROM blocks",
        "SELECT state_root, extrinsics_root FROM blocks",
        "SELECT timestamp FROM blocks",
        "SELECT a.block, b.hash FROM blocks a JOIN blocks b ON a.block=b.block",
    ] {
        let _ = context
            .sql(sql)
            .await
            .unwrap()
            .collect()
            .await
            .map_err(|error| format!("{sql}: {error}"))
            .unwrap();
    }
    let prepared = tests::prepared(&store, store.authority_set().head().unwrap());
    for (block, code) in [(0, &old), (1, &invalid)] {
        let source = prepared.source(block).unwrap().1.unwrap();
        assert_eq!(source.stored_hash(), BlakeTwo256::hash(code));
    }
    let (old_hash, invalid_hash) = (headers[0].hash(), headers[1].hash());
    for (sql, hashes) in [
        (
            "SELECT hash FROM blocks WHERE CAST(block AS DECIMAL(20,0))<0.5",
            BTreeSet::from([old_hash]),
        ),
        ("SELECT hash FROM blocks WHERE CAST(block AS DOUBLE)<0.5", BTreeSet::from([old_hash])),
        ("SELECT hash FROM blocks", BTreeSet::from([old_hash, invalid_hash])),
    ] {
        let rows = runtimes::collect(&context, sql).await;
        let column = rows.column(0).as_fixed_size_binary();
        let found = (0..rows.num_rows()).map(|row| H256::from_slice(column.value(row)));
        assert_eq!(found.collect::<BTreeSet<_>>(), hashes, "{sql}");
        assert_eq!(scanned(&context, sql).await, hashes.len() as f64, "{sql}");
    }
    let sql = "SELECT block FROM blocks WHERE hash IS NOT NULL ORDER BY block";
    let rows = runtimes::collect(&context, sql).await;
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[0, 1]);
    assert_eq!(scanned(&context, sql).await, 2.0, "{sql}");
    for sql in [
        "SELECT hash, parent_hash FROM blocks WHERE block=0",
        "SELECT hash FROM blocks WHERE block>=0 AND block<1",
        "SELECT hash FROM blocks WHERE block BETWEEN 0 AND 0",
        "SELECT hash FROM blocks WHERE CAST(block AS BIGINT)=0",
        "SELECT hash FROM blocks WHERE 0>=block",
        "SELECT hash FROM blocks WHERE block>1",
        "SELECT hash, parent_hash FROM blocks LIMIT 1",
        "SELECT hash FROM blocks WHERE false",
        "SELECT hash FROM blocks LIMIT 0",
        "EXPLAIN SELECT hash FROM blocks",
    ] {
        let _ = context
            .sql(sql)
            .await
            .unwrap()
            .collect()
            .await
            .map_err(|error| format!("{sql}: {error}"))
            .unwrap();
        if sql.starts_with("SELECT hash") {
            assert!(scanned(&context, sql).await <= 1.0, "{sql}");
        }
    }
}

/// The blocks the scan of `sql` produces: the most rows its answer holds, a node of its plan
/// outputs or a filter receives, as the scan reports no rows of its own.
async fn scanned(context: &SessionContext, sql: &str) -> f64 {
    let explained = runtimes::collect(context, &format!("EXPLAIN ANALYZE {sql}")).await;
    let plans = explained.column(1).as_string::<i32>();
    let received = (0..plans.len()).flat_map(|row| {
        plans.value(row).match_indices("selectivity=").filter_map(move |(at, _)| {
            let text = &plans.value(row)[at..];
            let (_, ratio) = text.split_once('(')?;
            let (_, total) = ratio.split_once('/')?;
            total.split_once(')')?.0.parse::<f64>().ok()
        })
    });
    let answered =
        f64::from(u32::try_from(runtimes::collect(context, sql).await.num_rows()).unwrap());
    point_read::counters(&explained, "output_rows")
        .into_iter()
        .chain(received)
        .fold(answered, f64::max)
}

#[tokio::test]
async fn preserve_closed_bodies() {
    for typed in [false, true] {
        let runtime = if typed {
            shukuzo_test_support::runtime::metadata_code(
                1,
                1,
                bodies::metadata(
                    scale_info::meta_type::<MultiAddress<AccountId32, u32>>(),
                    Vec::new(),
                )
                .into(),
            )
        } else {
            tests::code(Vec::new())
        };
        let bodies = [
            Vec::new(),
            (0..257)
                .map(|value| {
                    let mut bytes = Preamble::<(), (), ()>::Bare(4).encode();
                    bytes.extend(Call::Ledger(Ledger::Store(value)).encode());
                    OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&bytes)).unwrap()
                })
                .collect(),
            Vec::new(),
        ];
        let (directory, store, proven, _) = tests::closed(
            vec![BTreeMap::from([(well_known_keys::CODE.to_vec(), runtime)]); 3],
            bodies.clone(),
            None,
            &[],
        );

        let session = Session::try_new(
            &Head::new(Arc::clone(&store)),
            proven.blocks().last().unwrap().clone(),
            64 << 20,
        )
        .unwrap();
        let captured =
            store.blocks(store.authority_set().head().unwrap(), 4095..=4095, None).unwrap();
        let active = core::cell::Cell::new((true, true));
        assert!(matches!(
            captured.bodies_batch(
                4095..=4095,
                Direction::Forward,
                NonZeroUsize::new(1).unwrap(),
                NonZeroUsize::new(1).unwrap(),
                &mut shukuzo_core::memory::Charge::default(),
                Some(&|| {
                    let (first, second) = active.get();
                    active.set((second, false));
                    first
                }),
                None,
            ),
            Err(error) if error.kind() == ErrorKind::Request
        ));
        drop(captured);
        let head = store.authority_set().head().unwrap().clone();
        let captured = store.blocks(&head, 4093..=4095, None).unwrap();
        // reason: a capture answers within its blocks, as `headers` clamps its request.
        for (range, within) in [(4092..=4093, 4093..=4093), (4095..=4096, 4095..=4095)] {
            assert_eq!(
                captured.bodies(range, &mut shukuzo_core::memory::Charge::default()).unwrap(),
                captured.bodies(within, &mut shukuzo_core::memory::Charge::default()).unwrap()
            );
        }
        assert!(
            captured
                .bodies(
                    RangeInclusive::new(4094, 4093),
                    &mut shukuzo_core::memory::Charge::default()
                )
                .unwrap()
                .is_empty()
        );
        drop(captured);
        let context = tests::context(&session);
        register(&context, &session, "blocks", 4093..=4095);
        let rows =
            runtimes::collect(&context, "SELECT block, hash FROM blocks ORDER BY block").await;
        for fields in ["block", "block, hash"] {
            for (direction, expected) in [("ASC", [4093, 4094, 4095]), ("DESC", [4095, 4094, 4093])]
            {
                let sql =
                    format!("SELECT {fields} FROM blocks ORDER BY block {direction} LIMIT 20");
                let query = context.sql(&sql).await.unwrap();
                let plan = query.clone().create_physical_plan().await.unwrap();
                let text =
                    datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
                assert!(!text.contains("SortExec"), "{text}");
                let batches = query.collect().await.unwrap();
                let numbers = batches
                    .iter()
                    .flat_map(|batch| {
                        batch.column(0).as_primitive::<UInt32Type>().values().iter().copied()
                    })
                    .collect::<Vec<_>>();
                assert_eq!(numbers, expected, "{sql}");
                if fields == "block, hash" {
                    assert_eq!(batches.len(), 1);
                    for (row, number) in expected.into_iter().enumerate() {
                        assert_eq!(
                            batches[0].slice(row, 1),
                            rows.slice((number - 4093) as usize, 1)
                        );
                    }
                }
            }
        }
        let mut limited = tests::session(&store, 64 << 20).await;
        *limited.state_mut().config_mut() = limited.state().config().clone().with_batch_size(1);
        let (plan, mut stream) = tests::executed(
            &limited,
            "SELECT block, hash FROM blocks WHERE block BETWEEN 4093 AND 4095",
        )
        .await;
        for index in 0..3 {
            let batch = stream.try_next().await.unwrap().unwrap();
            assert_eq!(
                batch.column(0).as_primitive::<UInt32Type>().values(),
                &[4093 + index as u32]
            );
            assert_eq!(batch.columns(), rows.slice(index, 1).columns());
        }
        assert!(stream.try_next().await.unwrap().is_none());
        drop((stream, plan));
        for sql in [
            "SELECT block, hash FROM blocks WHERE block=4094",
            "SELECT block, hash FROM blocks WHERE block BETWEEN 4094 AND 4094 LIMIT 1",
            "SELECT block, hash FROM blocks WHERE block>=4093 AND block=4094 LIMIT 1",
            "SELECT block, hash FROM blocks LIMIT 1 OFFSET 1",
        ] {
            assert_eq!(runtimes::collect(&context, sql).await, rows.slice(1, 1), "{sql}");
        }
        assert_eq!(
            runtimes::collect(&context, "SELECT block, hash FROM blocks WHERE block>4094 LIMIT 1")
                .await,
            rows.slice(2, 1),
        );
        let captured =
            store.blocks(store.authority_set().head().unwrap(), 4093..=4095, None).unwrap();
        let actual = captured.bodies(4093..=4095, &mut Default::default()).unwrap();
        assert_eq!(actual.len(), 3);
        for (block, body) in (4093..=4095).zip(&bodies) {
            assert_eq!(actual[&block], body.iter().map(Encode::encode).collect::<Vec<_>>());
        }
        let extrinsics = tests::rows(
            &mut limited,
            "SELECT extrinsic FROM extrinsics WHERE block BETWEEN 4093 AND 4095 ORDER BY block, extrinsic",
        )
        .await;
        assert_eq!(extrinsics.num_rows(), 257);
        let (plan, _) = session
            .prepare(
                "SELECT extrinsic FROM extrinsics WHERE block BETWEEN 4093 AND 4095",
                Vec::new(),
                false,
            )
            .await
            .unwrap();
        let _ = context
            .register_table(
                "extrinsics",
                Arc::new(datafusion::catalog::view::ViewTable::new(plan, None)),
            )
            .unwrap();
        for (kind, number, sql) in [
            (
                Kind::Storage(file::Storage::Changes(Entry::Extrinsics)),
                4093,
                "SELECT extrinsic FROM extrinsics",
            ),
            (Kind::Chain(file::Chain::Block), 4092, "SELECT hash FROM blocks"),
        ] {
            let file = store.pin(&kind, number).unwrap().file();
            let path = directory.path().join(file.name());
            let expected = runtimes::collect(&context, sql).await;
            // reason: physical damage happens in place, where the store's open descriptor reads
            // it once the process no longer keeps the file's checked descriptors (SHUKUZO 3.11).
            let original = std::fs::read(&path).unwrap();
            let footer = original.len() - 1;
            let damaged = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            std::os::unix::fs::FileExt::write_all_at(
                &damaged,
                &[original[footer] ^ 1],
                footer as u64,
            )
            .unwrap();
            store.uncheck_test(&file);
            assert_eq!(tests::count(&context, "SELECT count(*) FROM blocks").await, 3);
            if matches!(kind, Kind::Storage(file::Storage::Changes(_))) {
                assert_eq!(
                    runtimes::collect(&context, "SELECT hash, parent_hash FROM blocks")
                        .await
                        .num_rows(),
                    3
                );
            }
            let error = context.sql(sql).await.unwrap().collect().await.unwrap_err();
            let status = tonic::Status::from(crate::error::wording(&error));
            assert_eq!(status.code(), tonic::Code::Internal, "{status}");
            let fact = crate::error::store_fact(&shukuzo_store::StoreError::MalformedFile { file });
            assert!(status.message().contains(&fact), "{status}");
            std::os::unix::fs::FileExt::write_all_at(&damaged, &original[footer..], footer as u64)
                .unwrap();
            assert_eq!(runtimes::collect(&context, sql).await, expected);
        }
        assert_eq!(
            runtimes::collect(&context, "SELECT block, hash FROM blocks ORDER BY block").await,
            rows
        );
        let error =
            tests::first_error(&session, "SELECT hash FROM blocks WHERE block BETWEEN 1 AND 4091")
                .await;
        assert_eq!(
            crate::error::wording(&error).to_string(),
            "blocks: this node keeps blocks 4092 to 4095."
        );
    }
}

#[tokio::test]
async fn block_batches_stay_within_batch_bytes() {
    let encoded = vec![0_u8; 5 << 20].encode();
    let body = || vec![OpaqueExtrinsic::from_bytes(&encoded).unwrap()];
    let code = tests::code(Vec::new());
    let setup = tests::Setup { format: None, snapshots: &[], close: false };
    let (_directory, store, proven, _) = tests::bootstrapped(
        code.clone(),
        vec![BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]); 4],
        [Vec::new(), body(), body(), body()],
        &setup,
    );
    let captured = store.blocks(proven.blocks().last().unwrap(), 4094..=4096, None).unwrap();
    for (direction, expected) in
        [(Direction::Forward, 4094..=4095), (Direction::Reverse, 4095..=4096)]
    {
        let (covered, bodies) = captured
            .bodies_batch(
                4094..=4096,
                direction,
                NonZeroUsize::MAX,
                NonZeroUsize::new(crate::table::BATCH_BYTES).unwrap(),
                &mut Default::default(),
                None,
                None,
            )
            .unwrap()
            .unwrap();
        assert_eq!(covered, expected);
        assert!(bodies.keys().copied().eq(expected));
        assert!(bodies.values().all(|items| items.len() == 1 && items[0] == encoded));
    }
}

fn timestamp_code(duration: u64) -> (Vec<u8>, Vec<u8>) {
    let mut metadata = bodies::metadata(
        scale_info::meta_type::<MultiAddress<AccountId32, u32>>(),
        vec![v15::StorageEntryMetadata {
            name: "Now",
            modifier: v15::StorageEntryModifier::Optional,
            ty: v15::StorageEntryType::Plain(scale_info::meta_type::<u64>()),
            default: Vec::new(),
            docs: Vec::new(),
        }],
    );
    metadata.pallets[0].name = String::from("Timestamp");
    metadata.pallets[0].storage.as_mut().unwrap().prefix = String::from("Storage");
    let key = Vec::from(frame_decode::storage::encode_storage_key_prefix("Storage", "Now"));
    (shukuzo_test_support::runtime::timed_code(1, 1, metadata.into(), duration), key)
}

#[tokio::test]
async fn block_timestamps_follow_slots_across_closing() {
    let (code, key) = timestamp_code(10);
    let states = [10_u64, 20, 20, 5, 30, 40].map(|value| {
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), code.clone()),
            (key.clone(), value.encode()),
        ])
    });
    let (directory, store, headers, mut authority, document) =
        runtimes::setup(&states, json!({}), json!({}), 0);
    for point in 1..5 {
        runtimes::append(
            &store,
            &mut authority,
            &headers[point],
            &states[point - 1],
            &states[point],
        );
    }
    let session = tests::session(&store, 64 << 20).await;
    let context = tests::context(&session);
    register(&context, &session, "captured", 0..=4);
    runtimes::append(&store, &mut authority, &headers[5], &states[4], &states[5]);
    while tests::close(&store).is_some() {}
    let rows = runtimes::collect(&context, "SELECT timestamp FROM captured ORDER BY block").await;
    assert_eq!(
        rows.column(0).as_ref(),
        &TimestampMillisecondArray::from(vec![None, Some(10), Some(20), Some(30), Some(40)])
            .with_timezone("UTC")
    );
    for (target, expected) in [
        (-1, None),
        (9999, None),
        (10000, Some(1)),
        (19999, Some(1)),
        (20000, Some(2)),
        (20001, Some(2)),
        (29999, Some(2)),
        (30000, Some(3)),
    ] {
        let rows = runtimes::collect(&context, &format!("SELECT max(block) FILTER (WHERE timestamp <= to_timestamp_micros({target})) AS block FROM captured HAVING count(*) = 5 AND count(timestamp) = 4 AND count(*) FILTER (WHERE timestamp <= to_timestamp_micros({target})) > 0")).await;
        assert_eq!(
            rows.column(0).as_primitive::<UInt32Type>().iter().collect::<Vec<_>>(),
            expected.into_iter().map(Some).collect::<Vec<_>>(),
            "target {target}"
        );
    }
    drop((context, session, store));
    let reopened = tests::reopen(directory.path(), &document);
    let mut session = tests::session(&reopened, 64 << 20).await;
    let rows = tests::rows(&mut session, "SELECT timestamp FROM blocks ORDER BY block DESC").await;
    assert_eq!(
        rows.column(0).as_ref(),
        &TimestampMillisecondArray::from(vec![
            Some(50),
            Some(40),
            Some(30),
            Some(20),
            Some(10),
            None
        ])
        .with_timezone("UTC")
    );
    for version in ["VERSION AS OF 2", "TIMESTAMP AS OF '1970-01-01T00:00:00.020000001Z'"] {
        let query = format!("SELECT block FROM blocks {version} ORDER BY block");
        let rows = tests::rows(&mut session, &query).await;
        assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[0, 1, 2]);
    }
    let join = tests::rows(&mut session, "SELECT a.block FROM blocks a JOIN blocks b ON a.timestamp = CAST(b.timestamp AS TIMESTAMP) ORDER BY a.block").await;
    assert_eq!(join.column(0).as_primitive::<UInt32Type>().values(), &[1, 2, 3, 4, 5]);
    for (predicate, numbers) in [
        ("timestamp < to_timestamp_nanos(20000001)", vec![1, 2]),
        ("timestamp = to_timestamp_nanos(20000001)", vec![]),
        ("timestamp >= to_timestamp_nanos(20000001)", vec![3, 4, 5]),
        ("to_timestamp_micros(20001) > timestamp", vec![1, 2]),
        ("timestamp < '1970-01-01T00:00:00.020000001Z'", vec![1, 2]),
        (
            "timestamp BETWEEN to_timestamp_nanos(10000001) AND to_timestamp_nanos(20000001)",
            vec![2],
        ),
        ("concat(block, 1) = '11'", vec![1]),
        ("block = 1 + 1 OR block = 2 + 1", vec![2, 3]),
    ] {
        let sql = format!("SELECT block FROM blocks WHERE {predicate} ORDER BY block");
        let rows = tests::rows(&mut session, &sql).await;
        assert_eq!(
            rows.column(0).as_primitive::<UInt32Type>().values(),
            numbers.as_slice(),
            "{sql}"
        );
    }
    let mut bounded = tests::session(&reopened, 64 << 20).await;
    let _ = tests::rows(
        &mut bounded,
        "SELECT block, parent_hash FROM blocks WHERE block = 1 + 1 OR block = 2 + 1 ORDER BY block",
    )
    .await;
    assert_eq!(bounded.control().blocks_read(), 2);

    let states = [10_u64, 20, 5].map(|time| {
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), code.clone()),
            (key.clone(), time.encode()),
        ])
    });
    let (_directory, store, _, _) = tests::closed(states.into(), Default::default(), None, &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    *session.state_mut().config_mut() = session.state().config().clone().with_batch_size(1);
    let (_, mut stream) = tests::executed(
        &session,
        "SELECT block, timestamp FROM blocks WHERE block BETWEEN 4093 AND 4095",
    )
    .await;
    for number in 4093..=4095 {
        let batch = stream.try_next().await.unwrap().unwrap();
        assert_eq!(batch.column(0).as_primitive::<UInt32Type>().values(), &[number]);
        assert_eq!(
            batch.column(1).as_primitive::<TimestampMillisecondType>().values(),
            &[10 * i64::from(number)]
        );
    }
    assert!(stream.try_next().await.unwrap().is_none());
    let error = store.read_view().clock().unwrap().require(&(4095..=4096)).unwrap_err();
    assert!(
        matches!(error, shukuzo_store::StoreError::MissingHistory { block: 4096 }),
        "{error:?}"
    );
}

#[tokio::test]
async fn number_filter_reads_only_its_source() {
    // reason: a file of about a thousand headers spans two Keys pages, so the first block's
    // page and block 1022's differ; the two starts move the page boundary. The head ends the
    // segment after the file, so the reopen reads the drained header outside the file.
    for first in [2, 34] {
        let states =
            vec![
                BTreeMap::from([(well_known_keys::CODE.to_vec(), tests::code(Vec::new()))]);
                (1056 - first) as usize
            ];
        let (directory, store, headers, mut authority, document) =
            runtimes::setup_with_blocks_per_file(&states, json!({}), json!({}), first, 1024);
        for point in 0..states.len() {
            if point > 0 {
                runtimes::append(
                    &store,
                    &mut authority,
                    &headers[point],
                    &states[point - 1],
                    &states[point],
                );
            }
            while tests::close(&store).is_some() {}
        }
        // reason: the first block file includes the block that bootstrapped the store.
        assert!(shukuzo_store::testing::close_gap_blocks(&store, first - 1..=1023).unwrap());
        let pin = store.pin(&Kind::Chain(file::Chain::Block), first - 1).unwrap();
        let file = pin.file();
        let [damaged, located] =
            [first, 1022].map(|number| pin.page_test(&number.to_be_bytes()).unwrap().unwrap());
        drop(pin);
        assert_ne!(damaged, located, "the damaged and located headers share a page");
        // reason: corrupting a page preserves captured metadata and fails only when its rows are
        // read.
        let path = directory.path().join(file.name());
        let mut bytes = std::fs::read(&path).unwrap();
        let selected = usize::try_from(damaged).unwrap();
        bytes[selected] ^= 1;
        std::fs::write(&path, &bytes).unwrap();
        drop(store);
        let store = tests::reopen_with_blocks_per_file(directory.path(), &document, 1024);
        let session = tests::session(&store, 64 << 20).await;
        let context = tests::context(&session);
        register(&context, &session, "blocks", first..=1025);
        let sql = "EXPLAIN ANALYZE SELECT hash FROM blocks WHERE block = 1022";
        let cold = runtimes::collect(&context, sql).await;
        assert_eq!(
            point_read::counters(&cold, "header_payloads_read"),
            vec![1.0],
            "a cold block lookup decodes one located header unit for first={first}"
        );
        assert_eq!(point_read::counters(&cold, "header_logical_decodes"), vec![1.0]);
        assert!(
            matches!(point_read::counters(&cold, "header_bytes_fetched").as_slice(), [bytes] if *bytes > 0.0)
        );
        let warm = runtimes::collect(&context, sql).await;
        // reason: a warm read opens the region from its checked descriptor and takes the
        // located page from the store's cache, so it decodes and reads no page.
        assert_eq!(point_read::counters(&warm, "header_payloads_read"), vec![0.0]);
        assert_eq!(point_read::counters(&warm, "header_bytes_fetched"), vec![0.0]);
        assert_eq!(point_read::counters(&warm, "header_logical_decodes"), vec![1.0]);
        let open = runtimes::collect(
            &context,
            "EXPLAIN ANALYZE SELECT hash FROM blocks WHERE block = 1025",
        )
        .await;
        assert_eq!(point_read::counters(&open, "header_payloads_read"), vec![0.0]);
        assert_eq!(point_read::counters(&open, "header_logical_decodes"), vec![0.0]);
        for number in [1025, 1022] {
            assert_eq!(
                tests::count(
                    &context,
                    &format!("SELECT count(*) FROM blocks WHERE block = {number}"),
                )
                .await,
                1
            );
        }
        let error = context
            .sql(&format!("SELECT hash FROM blocks WHERE block = {first}"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap_err();
        let status = tonic::Status::from(crate::error::wording(&error));
        assert_eq!(status.code(), tonic::Code::Internal, "{status}");
        let fact = crate::error::store_fact(&shukuzo_store::StoreError::MalformedFile { file });
        assert!(status.message().contains(&fact), "{status}");
        // reason: every number of the range has a held header, so the numbers alone read none,
        // the damaged page included.
        let numbers = format!("SELECT block FROM blocks WHERE block BETWEEN {first} AND 1025");
        let explained = runtimes::collect(&context, &format!("EXPLAIN ANALYZE {numbers}")).await;
        for counter in ["header_logical_decodes", "header_payloads_read", "header_bytes_fetched"] {
            assert_eq!(
                point_read::counters(&explained, counter),
                vec![0.0],
                "{counter} for first={first}"
            );
        }
        assert_eq!(
            runtimes::collect(&context, &numbers)
                .await
                .column(0)
                .as_primitive::<UInt32Type>()
                .values(),
            &(first..=1025).collect::<Vec<_>>()
        );
        let totals = "SELECT count(*), min(block), max(block) FROM blocks";
        let answer = runtimes::collect(&context, totals).await;
        assert_eq!(answer.column(0).as_primitive::<Int64Type>().value(0), i64::from(1026 - first));
        assert_eq!(answer.column(1).as_primitive::<UInt32Type>().value(0), first);
        assert_eq!(answer.column(2).as_primitive::<UInt32Type>().value(0), 1025);
        let explained = runtimes::collect(&context, &format!("EXPLAIN ANALYZE {totals}")).await;
        assert_eq!(point_read::counters(&explained, "header_logical_decodes"), vec![0.0]);
        // reason: the count follows from the range, so no scan runs.
        let explained =
            runtimes::collect(&context, "EXPLAIN ANALYZE SELECT count(*) FROM blocks").await;
        assert!(
            point_read::counters(&explained, "header_logical_decodes").is_empty(),
            "{explained:?}"
        );
    }
}

/// The numbers `bound` selects from `table`, with the header decodes of each scan reading them.
async fn bounded(context: &SessionContext, table: &str, bound: &str) -> (Vec<u32>, Vec<f64>) {
    let sql = format!("SELECT block, hash FROM {table} WHERE {bound} ORDER BY block");
    let rows = runtimes::collect(context, &sql).await;
    let explained = runtimes::collect(context, &format!("EXPLAIN ANALYZE {sql}")).await;
    (
        rows.column(0).as_primitive::<UInt32Type>().values().to_vec(),
        point_read::counters(&explained, "header_logical_decodes"),
    )
}

#[tokio::test]
async fn a_timestamp_bound_reads_only_what_it_selects() {
    let (code, key) = timestamp_code(1000);
    // reason: the state at index `second` holds that second, so the times strictly increase.
    let states = |count: u64| -> Vec<_> {
        (0..count)
            .map(|second| {
                BTreeMap::from([
                    (well_known_keys::CODE.to_vec(), code.clone()),
                    (key.clone(), (1_000 * second).encode()),
                ])
            })
            .collect()
    };
    {
        // reason: block `n` is at second `n`, and block 0 has no time.
        let states = states(84);
        let (directory, store, headers, mut authority, document) =
            runtimes::setup(&states, json!({}), json!({}), 0);
        for point in 1..80 {
            runtimes::append(
                &store,
                &mut authority,
                &headers[point],
                &states[point - 1],
                &states[point],
            );
            while tests::close(&store).is_some() {}
        }
        // reason: two block files hold the headers through 63, so each one read is a decode.
        for file in [0..=31, 32..=63] {
            assert!(shukuzo_store::testing::close_gap_blocks(&store, file).unwrap());
        }
        let session = tests::session(&store, 64 << 20).await;
        let context = tests::context(&session);
        register(&context, &session, "blocks", 0..=79);
        register(&context, &session, "filed", 0..=63);
        assert_eq!(
            bounded(&context, "blocks", "timestamp >= '1970-01-01T00:01:10Z'").await.0,
            (70..=79).collect::<Vec<_>>()
        );
        for (bound, expected) in [
            ("timestamp >= '1970-01-01T00:00:40Z'", 40..=63),
            ("timestamp > TIMESTAMP '1970-01-01 00:00:40'", 41..=63),
            ("timestamp < '1970-01-01T00:00:10Z'", 1..=9),
            ("timestamp <= TIMESTAMP '1970-01-01 00:00:10'", 1..=10),
            ("timestamp BETWEEN '1970-01-01T00:00:20Z' AND '1970-01-01T00:00:45.500Z'", 20..=45),
            (
                "timestamp > '1970-01-01T00:00:20.999Z' AND timestamp < '1970-01-01T00:00:25Z'",
                21..=24,
            ),
            ("timestamp = '1970-01-01T00:00:33Z'", 33..=33),
        ] {
            let (numbers, decodes) = bounded(&context, "filed", bound).await;
            assert_eq!(numbers, expected.collect::<Vec<_>>(), "{bound}");
            let read = f64::from(u32::try_from(numbers.len()).unwrap());
            assert_eq!(decodes, vec![read], "{bound}");
        }
        // reason: no block is at or after the bound, so no scan runs.
        assert_eq!(
            bounded(&context, "filed", "timestamp > '1970-01-01T00:01:03Z'").await,
            (Vec::new(), Vec::new())
        );
        assert_eq!(
            bounded(
                &context,
                "filed",
                "timestamp < '1970-01-01T00:00:03Z' OR timestamp >= '1970-01-01T00:01:02Z'"
            )
            .await
            .0,
            [1, 2, 62, 63]
        );
        // reason: a number and a time follow from the state, so their scan reads no header.
        for (sql, expected) in [
            (
                "SELECT block, timestamp FROM filed WHERE block <= 2 ORDER BY block",
                [(0_u32, None), (1, Some(1_000_i64)), (2, Some(2_000))].as_slice(),
            ),
            (
                "SELECT block, timestamp FROM filed ORDER BY block DESC LIMIT 2",
                [(63_u32, Some(63_000_i64)), (62, Some(62_000))].as_slice(),
            ),
            (
                "SELECT timestamp, block FROM filed WHERE timestamp > '1970-01-01T00:00:19Z' \
                 AND timestamp < '1970-01-01T00:00:22Z' ORDER BY block",
                [(20_u32, Some(20_000_i64)), (21, Some(21_000))].as_slice(),
            ),
        ] {
            let rows = runtimes::collect(&context, sql).await;
            let numbers = rows.column_by_name("block").unwrap().as_primitive::<UInt32Type>();
            let times = rows
                .column_by_name("timestamp")
                .unwrap()
                .as_primitive::<TimestampMillisecondType>();
            assert_eq!(
                numbers.values().iter().copied().zip(times.iter()).collect::<Vec<_>>(),
                expected,
                "{sql}"
            );
            let explained = runtimes::collect(&context, &format!("EXPLAIN ANALYZE {sql}")).await;
            for counter in
                ["header_bytes_fetched", "header_payloads_read", "header_logical_decodes"]
            {
                assert_eq!(point_read::counters(&explained, counter), vec![0.0], "{sql} {counter}");
            }
        }
        // reason: a proven time bound is a number bound, so the head at a time needs no time read
        // beyond the search and no filter over the rows.
        let sql = "SELECT max(block) FROM filed WHERE timestamp <= '1970-01-01T00:00:30.500Z'";
        assert_eq!(
            runtimes::collect(&context, sql).await.column(0).as_primitive::<UInt32Type>().value(0),
            30
        );
        let explained = runtimes::collect(&context, &format!("EXPLAIN ANALYZE {sql}")).await;
        assert!(!explained.column(1).as_string::<i32>().value(0).contains("FilterExec"));
        assert_eq!(point_read::counters(&explained, "header_logical_decodes"), vec![0.0]);
        drop((context, session));
        assert_eq!(store.read_view().clock().unwrap().blocks(), 1..=79);
        for point in 80..states.len() {
            runtimes::append(
                &store,
                &mut authority,
                &headers[point],
                &states[point - 1],
                &states[point],
            );
        }
        let later = tests::session(&store, 64 << 20).await;
        let later_context = tests::context(&later);
        register(&later_context, &later, "blocks", 0..=83);
        let sql = "SELECT max(block) FROM blocks WHERE timestamp <= '1970-01-01T00:01:21.500Z'";
        for _ in 0..2 {
            assert_eq!(
                runtimes::collect(&later_context, sql)
                    .await
                    .column(0)
                    .as_primitive::<UInt32Type>()
                    .value(0),
                81
            );
            let explained =
                runtimes::collect(&later_context, &format!("EXPLAIN ANALYZE {sql}")).await;
            assert!(!explained.column(1).as_string::<i32>().value(0).contains("FilterExec"));
            assert_eq!(point_read::counters(&explained, "header_logical_decodes"), vec![0.0]);
        }
        drop((later_context, later, store));
        let reopened = tests::reopen(directory.path(), &document);
        assert_eq!(reopened.read_view().clock().unwrap().blocks(), 1..=83);
    }
    {
        let (_directory, store, _, _, _) = runtimes::setup(&states(1), json!({}), json!({}), 2);
        let mut session = tests::session(&store, 64 << 20).await;
        let alias = tests::rows(
            &mut session,
            "SELECT b.n FROM blocks AS b(n,t,h,p,s,e,header) ORDER BY b.n",
        )
        .await;
        assert_eq!(alias.column(0).as_primitive::<UInt32Type>().values(), &[0, 1, 2]);
        let rows = tests::rows(&mut session, "SELECT block, hash FROM blocks ORDER BY block").await;
        assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[0, 1, 2]);
    }
    let states = states(7);
    let (_directory, store, headers, mut authority, _document) =
        runtimes::setup(&states, json!({}), json!({}), 4093);
    for point in 1..states.len() {
        runtimes::append(
            &store,
            &mut authority,
            &headers[point],
            &states[point - 1],
            &states[point],
        );
    }
    let session = tests::session(&store, 64 << 20).await;
    let context = tests::context(&session);
    register(&context, &session, "blocks", 4093..=4099);
    assert_eq!(
        bounded(&context, "blocks", "block >= 4094 AND timestamp >= '1970-01-01T01:08:16Z'")
            .await
            .0,
        [4096, 4097, 4098, 4099]
    );
    assert_eq!(store.read_view().clock().unwrap().blocks(), 4093..=4099);
    let mut session = tests::session(&store, 64 << 20).await;
    let (_, stream) = tests::executed(&session, "SELECT * FROM blocks").await;
    let error = stream.try_collect::<Vec<_>>().await.unwrap_err();
    let text = crate::error::wording(&error).to_string();
    assert!(
        text.contains("runtime from block 4093")
            && text.contains("headers whose time it cannot state"),
        "{text}"
    );
    let latest =
        tests::rows(&mut session, "SELECT timestamp FROM blocks ORDER BY block DESC LIMIT 1").await;
    assert_eq!(latest.column(0).as_primitive::<TimestampMillisecondType>().values(), &[4_099_000]);
    assert_eq!(
        tests::rows(&mut session, "SELECT timestamp FROM blocks LIMIT 0").await.num_rows(),
        0
    );
    for sql in [
        "SELECT * FROM blocks WHERE block >= 4093",
        "SELECT block, hash FROM blocks WHERE block >= 4093",
    ] {
        assert_eq!(tests::rows(&mut session, sql).await.num_rows(), 7, "{sql}");
    }
    let rows = tests::rows(
        &mut session,
        "SELECT block FROM blocks WHERE timestamp >= '1970-01-01T01:08:16Z' ORDER BY block",
    )
    .await;
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[4096, 4097, 4098, 4099]);
}

#[tokio::test]
async fn one_statement_keeps_body_absence_between_two_scans_and_an_import() {
    let states =
        vec![BTreeMap::from([(well_known_keys::CODE.to_vec(), tests::code(Vec::new()))]); 3];
    let body = vec![OpaqueExtrinsic::from_bytes(&vec![4_u8, 1, 2, 3].encode()).unwrap()];
    let bodies = [Vec::new(), Vec::new(), body.clone()];
    let (_sender_directory, sender, proven, document) =
        tests::closed(states.clone(), bodies.clone(), None, &[]);
    let headers = proven.blocks().iter().map(|head| head.header().clone()).collect::<Vec<_>>();
    let states = core::iter::once(states[0].clone()).chain(states).collect::<Vec<_>>();
    let bodies = core::iter::once(Vec::new()).chain(bodies).collect::<Vec<_>>();
    let (_receiver_directory, receiver) =
        tests::peer(&document, &headers, &states, &bodies, 3, |_| Pruning::default());
    let session = tests::session(&receiver, 64 << 20).await;
    let body_sql = "SELECT block, extrinsic FROM extrinsics WHERE block=4095";
    let error = tests::first_error(&session, body_sql).await;
    assert_eq!(
        crate::error::wording(&error).to_string(),
        "extrinsics: no history is kept at block 4095"
    );
    let sql = "SELECT block, hash FROM blocks WHERE block=4095 UNION ALL SELECT block, hash FROM blocks WHERE block=4095";
    let (logical, _) = session.prepare(sql, Vec::new(), false).await.unwrap();
    let physical = session.state().create_physical_plan(&logical).await.unwrap();
    assert_eq!(physical.output_partitioning().partition_count(), 2);
    let first = physical
        .execute(0, session.state().task_ctx())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(first.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert_eq!(first[0].column(1).as_fixed_size_binary().value(0), headers[3].hash().as_bytes());
    let captured = receiver
        .history(
            receiver.authority_set().head().unwrap(),
            &[shukuzo_store::import::Requested {
                entries: BTreeSet::from([Entry::Extrinsics]),
                blocks: 4095..=4095,
            }],
            None,
        )
        .unwrap();
    let available = captured.rows(&BTreeSet::from([Entry::Extrinsics]), 4095..=4095, None).unwrap();
    assert!(available.as_slice().iter().all(|row| !row.available.contains(&Entry::Extrinsics)));

    let _ = shukuzo_store::close::testing::copy_test(
        &sender,
        &receiver,
        &Kind::Storage(file::Storage::Changes(Entry::Extrinsics)),
        4093,
        proven.budget().unwrap(),
    )
    .unwrap();
    let second = physical
        .execute(1, session.state().task_ctx())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(second, first);
    let unchanged = captured.rows(&BTreeSet::from([Entry::Extrinsics]), 4095..=4095, None).unwrap();
    assert_eq!(unchanged, available);
    let fresh_session = tests::session(&receiver, 64 << 20).await;
    let (fresh, _) = fresh_session.prepare(body_sql, Vec::new(), false).await.unwrap();
    let batches = datafusion::dataframe::DataFrame::new(fresh_session.state().clone(), fresh)
        .collect()
        .await
        .unwrap();
    assert_eq!(batches[0].column(1).as_primitive::<UInt32Type>().values(), &[0]);
    let fresh =
        receiver.blocks(receiver.authority_set().head().unwrap(), 4095..=4095, None).unwrap();
    assert_eq!(
        fresh.bodies(4095..=4095, &mut Default::default()).unwrap()[&4095],
        [body[0].encode()]
    );
}

fn proof_at(
    view: &shukuzo_store::ReadView,
    statement: &crate::tables::Statement,
    block: u32,
) -> Option<Vec<u8>> {
    assert_eq!(view.revision(), statement.client.open().revision);
    let head = view
        .finalized(Some(&sp_runtime::generic::BlockId::Hash(statement.client.open().head.hash())))
        .unwrap()
        .unwrap();
    let rows = view.blocks(&head, block..=block, None).unwrap();
    let mut headers = rows.headers(
        block..=block,
        Direction::Forward,
        shukuzo_store::import::HeaderProof::Held,
        None,
    );
    let (row, _) = headers.next().unwrap().unwrap();
    assert_eq!(row.header.number, block);
    row.proof
}

#[tokio::test]
async fn one_statement_keeps_block_revision_between_two_scans_and_closing() {
    let states =
        vec![BTreeMap::from([(well_known_keys::CODE.to_vec(), tests::code(Vec::new()))]); 288];
    let (_directory, store, headers, mut authority, _document) =
        runtimes::setup_with_blocks_per_file(&states, json!({}), json!({}), 0, 288);
    for point in 1..256 {
        runtimes::append(
            &store,
            &mut authority,
            &headers[point],
            &states[point - 1],
            &states[point],
        );
    }
    let session = tests::session(&store, 64 << 20).await;
    let sql = "SELECT block, hash FROM blocks WHERE block=254 UNION ALL SELECT block, hash FROM blocks WHERE block=254";
    let (logical, statement) = session.prepare(sql, Vec::new(), false).await.unwrap();
    let physical = session.state().create_physical_plan(&logical).await.unwrap();
    assert_eq!(physical.output_partitioning().partition_count(), 2);
    let first = physical
        .execute(0, session.state().task_ctx())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(first.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    let entries = BTreeSet::from([Entry::Extrinsics]);
    let view = store.read_view();
    let head = store.authority_set().head().unwrap().clone();
    let captured = view
        .history(
            &head,
            &[shukuzo_store::import::Requested { entries: entries.clone(), blocks: 254..=254 }],
            None,
        )
        .unwrap();
    assert!(
        captured.blocks().bodies(254..=254, &mut Default::default()).unwrap().contains_key(&254)
    );
    assert_eq!(proof_at(&view, &statement, 254), None);
    let available = captured.rows(&entries, 254..=254, None).unwrap();
    assert!(available.as_slice().iter().any(|row| row.available.contains(&Entry::Extrinsics)));

    let proof = vec![4_u8, 5, 6];
    sc_client_api::backend::Backend::append_justification(
        store.as_ref(),
        headers[254].hash(),
        (sp_consensus_grandpa::GRANDPA_ENGINE_ID, proof.clone()),
    )
    .unwrap();
    assert!(store.close().unwrap().is_none());
    for point in 256..states.len() {
        runtimes::append(
            &store,
            &mut authority,
            &headers[point],
            &states[point - 1],
            &states[point],
        );
    }
    let closed = store.close().unwrap().unwrap();
    assert!(closed.contains(&254));
    assert_eq!(*closed.end(), 287);
    assert!(store.boundary().unwrap().is_none());
    let second = physical
        .execute(1, session.state().task_ctx())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(second, first);
    assert_eq!(captured.rows(&entries, 254..=254, None).unwrap(), available);
    assert_eq!(proof_at(&view, &statement, 254), None);
    let fresh_session = tests::session(&store, 64 << 20).await;
    let (_, fresh) = fresh_session.prepare(sql, Vec::new(), false).await.unwrap();
    assert_eq!(proof_at(&store.read_view(), &fresh, 254), Some(proof));
}

#[tokio::test]
async fn one_statement_keeps_gap_revision_through_file_replacement() {
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), tests::code(Vec::new()))]);
    let (_source_directory, source, proven, document) =
        tests::closed(vec![state.clone(); 3], [Vec::new(), Vec::new(), Vec::new()], None, &[]);
    let headers = proven.blocks().iter().map(|head| head.header().clone()).collect::<Vec<_>>();
    assert_eq!(headers.len(), 4);
    let key = sp_consensus_grandpa::AuthorityPair::from_seed(&[1; 32]);
    let mut document: Value = serde_json::from_slice(&document).unwrap();
    let forks = document["shukuzo"]["hardForks"].as_array_mut().unwrap();
    // reason: block 4094 must acquire its first justification after the statement captures it.
    let _ = forks.remove(2);
    for fork in forks {
        fork["authorities"] = json!([[key.public(), 1]]);
    }
    let chain = Request::try_new(
        &serde_json::to_vec(&document).unwrap(),
        &shukuzo_test_support::runtime::executor(),
        NonZeroU32::new(32),
        None,
    )
    .unwrap()
    .0;
    let directory = shukuzo_test_utils::directory::scratch();
    let store = shukuzo_store::testing::open(
        directory.path(),
        chain,
        Some(Pruning::default()),
        shukuzo_store::sync::testing::observed,
    );
    let fragments = headers
        .iter()
        .enumerate()
        .filter(|(index, _)| *index != 2)
        .map(|(set, header)| WarpSyncFragment {
            header: header.clone(),
            justification: shukuzo_test_support::justification::justification(
                header,
                core::slice::from_ref(&key),
                1,
                set as u64,
            ),
        })
        .collect::<Vec<_>>();
    {
        let _import = store.import_lock().write();
        store.warp(&fragments).unwrap();
        let mut operation = store.begin_operation().unwrap();
        let _ = operation
            .reset_storage(
                Storage { top: state, children_default: Default::default() },
                StateVersion::V1,
            )
            .unwrap();
        operation
            .set_block_data(headers[3].clone(), Some(Vec::new()), None, None, NewBlockState::Final)
            .unwrap();
        store.commit_operation(operation).unwrap();
    }
    for kind in [
        Kind::Storage(file::Storage::Snapshot(Entry::Main(
            Entry::of(well_known_keys::CODE).into_owned(),
        ))),
        Kind::Chain(file::Chain::Merkle),
    ] {
        let _ = store.pin(&kind, 4095).unwrap().reader().unwrap();
    }
    assert!(store.boundary().unwrap().is_none());
    assert!(store.close().unwrap().is_none());
    let _ = shukuzo_store::testing::record_ancestry(
        &store,
        headers[..3].iter().rev().map(|header| (header.clone(), Vec::new())).collect(),
    )
    .unwrap();
    assert_eq!(store.justification_floor().unwrap(), Some(4092));
    assert_eq!(store.justified().unwrap(), Some(4095));
    for shukuzo_store::testing::KeptFile { kind, from, file: _ } in source.files(None, 4092, 4096).unwrap().into_iter().filter(|shukuzo_store::testing::KeptFile { kind, from: _, file: _ }| matches!(kind, Kind::Chain(file::Chain::Merkle)) || matches!(kind, Kind::Storage(file::Storage::Snapshot(entry)|file::Storage::Changes(entry)) if *entry == Entry::Main(Entry::of(well_known_keys::CODE).into_owned()))) {
        let _ = shukuzo_store::close::testing::copy_test(&source, &store, &kind, from, proven.budget().unwrap()).unwrap();
    }
    let session = tests::session(&store, 64 << 20).await;
    let sql = "SELECT block, hash FROM blocks WHERE block=4094 UNION ALL SELECT block, hash FROM blocks WHERE block=4094";
    let (logical, statement) = session.prepare(sql, Vec::new(), false).await.unwrap();
    let physical = session.state().create_physical_plan(&logical).await.unwrap();
    assert_eq!(physical.output_partitioning().partition_count(), 2);
    let first = physical
        .execute(0, session.state().task_ctx())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(first.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    let entries = BTreeSet::from([Entry::Extrinsics]);
    let view = store.read_view();
    let head = store.authority_set().head().unwrap().clone();
    let captured = view
        .history(
            &head,
            &[shukuzo_store::import::Requested { entries: entries.clone(), blocks: 4094..=4094 }],
            None,
        )
        .unwrap();
    assert!(
        captured.blocks().bodies(4094..=4094, &mut Default::default()).unwrap().contains_key(&4094)
    );
    assert_eq!(proof_at(&view, &statement, 4094), None);
    let available = captured.rows(&entries, 4094..=4094, None).unwrap();

    assert!(shukuzo_store::testing::close_gap_blocks(&store, 4094..=4095).unwrap());
    let before = store.pin(&Kind::Chain(file::Chain::Block), 4092).unwrap().file();
    assert!(shukuzo_store::testing::close_gap_blocks(&store, 4092..=4095).unwrap());
    let proof = shukuzo_test_support::justification::encode(
        shukuzo_test_support::justification::justification(
            &headers[2],
            core::slice::from_ref(&key),
            2,
            1,
        ),
    );
    assert_eq!(
        store
            .settle_justifications(
                4092,
                &headers[..3]
                    .iter()
                    .rev()
                    .map(|header| {
                        let proof = (header.number == 4094).then(|| {
                            Justifications::from((
                                sp_consensus_grandpa::GRANDPA_ENGINE_ID,
                                proof.clone(),
                            ))
                        });
                        (header.hash(), proof)
                    })
                    .collect::<Vec<_>>()
            )
            .unwrap(),
        shukuzo_store::Settlement::Settled(4092),
    );
    assert_ne!(before, store.pin(&Kind::Chain(file::Chain::Block), 4092).unwrap().file());
    let visible = store.availability(4092..=4095, store.head().unwrap().0).unwrap();
    let required = BTreeSet::from([Entry::Main(Entry::of(well_known_keys::CODE).into_owned())]);
    assert_eq!(
        shukuzo_store::availability::require(&visible, &required).unwrap_err().kind(),
        ErrorKind::Unavailable
    );
    // reason: block 4093 keeps its warp fragment's justification, so a second is refused as the
    // SDK refuses one (`sc-client-db` `append_justification`).
    let retired = store
        .append_justification(headers[1].hash(), (sp_consensus_grandpa::GRANDPA_ENGINE_ID, vec![1]))
        .unwrap_err();
    assert!(retired.to_string().contains("Duplicate consensus engine ID"), "{retired}");
    let second = physical
        .execute(1, session.state().task_ctx())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(second, first);
    assert_eq!(captured.rows(&entries, 4094..=4094, None).unwrap(), available);
    assert_eq!(proof_at(&view, &statement, 4094), None);
    let fresh_session = tests::session(&store, 64 << 20).await;
    let (_, fresh) = fresh_session.prepare(sql, Vec::new(), false).await.unwrap();
    assert_eq!(proof_at(&store.read_view(), &fresh, 4094), Some(proof));
}

#[tokio::test]
async fn reversed_blocks_keep_runtime_runs_and_limits() {
    let first = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        bodies::metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>(), Vec::new())
            .into(),
    );
    let second = shukuzo_test_support::runtime::metadata_code(
        2,
        1,
        bodies::metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>(), Vec::new())
            .into(),
    );
    let states = [&first, &first, &second, &second]
        .into_iter()
        .map(|code| BTreeMap::from([(well_known_keys::CODE.to_vec(), code.clone())]))
        .collect::<Vec<_>>();
    let (_directory, store, headers, mut authority, _document) =
        runtimes::setup(&states, json!({}), json!({}), 0);
    for point in 1..states.len() {
        runtimes::append(
            &store,
            &mut authority,
            &headers[point],
            &states[point - 1],
            &states[point],
        );
    }
    for batch_size in [1, 2] {
        let mut session = tests::session(&store, 64 << 20).await;
        let config = session.state().config().clone().with_batch_size(batch_size);
        *session.state_mut().config_mut() = config;
        let context = tests::context(&session);
        register(&context, &session, "blocks", 0..=3);
        let columns = "block, hash, timestamp, state_root, parent_hash, extrinsics_root";
        let full = context.sql(&format!("SELECT {columns} FROM blocks")).await.unwrap();
        let schema = Arc::new(full.schema().as_arrow().clone());
        let batches = full.collect().await.unwrap();
        let _ = context
            .register_table(
                "reference",
                Arc::new(MemTable::try_new(Arc::clone(&schema), vec![batches]).unwrap()),
            )
            .unwrap();
        for suffix in [
            "ORDER BY block DESC",
            "ORDER BY block ASC LIMIT 20",
            "ORDER BY block DESC LIMIT 20",
            "WHERE block BETWEEN 1 AND 2 ORDER BY block DESC LIMIT 2",
            "WHERE CAST(block AS BIGINT) = 1 ORDER BY block DESC LIMIT 2",
            "WHERE block > 4294967295 ORDER BY block DESC LIMIT 2",
            "WHERE block < 0 ORDER BY block DESC LIMIT 2",
            "WHERE block = 1 OR block = 2 ORDER BY block DESC LIMIT 2",
            "WHERE CAST(block AS DOUBLE) > 0.5 ORDER BY block DESC LIMIT 2",
            "ORDER BY block DESC LIMIT 1",
            "ORDER BY block DESC LIMIT 2 OFFSET 1",
            "ORDER BY block ASC LIMIT 2 OFFSET 1",
            "ORDER BY block DESC, timestamp LIMIT 2",
            "ORDER BY block ASC, hash DESC LIMIT 3 OFFSET 1",
        ] {
            let query =
                context.sql(&format!("SELECT {columns} FROM blocks {suffix}")).await.unwrap();
            let plan = query.clone().create_physical_plan().await.unwrap();
            let text =
                datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
            // reason: a later key stays sorted above the scan, which stops at its first key.
            if suffix.contains(',') {
                assert!(text.contains("sort_prefix=[block@0"), "{text}");
            } else if !text.contains("FilterExec") {
                assert!(!text.contains("SortExec") || text.contains("EmptyExec"), "{text}");
            }
            let actual = query.collect().await.unwrap();
            let expected = context
                .sql(&format!("SELECT {columns} FROM reference {suffix}"))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let actual = arrow::compute::concat_batches(&schema, &actual).unwrap();
            let expected = arrow::compute::concat_batches(&schema, &expected).unwrap();
            assert_eq!(actual, expected, "batch size {batch_size}: {suffix}");
        }
        for (inner, outer) in [("ASC", "DESC"), ("DESC", "ASC")] {
            for limit in ["LIMIT 2", "LIMIT 2 OFFSET 0", "LIMIT 1 OFFSET 1"] {
                let sql = format!(
                    "SELECT block FROM (SELECT block FROM blocks ORDER BY block {inner} {limit}) ORDER BY block {outer}"
                );
                let actual = context.sql(&sql).await.unwrap().collect().await.unwrap();
                let expected = context
                    .sql(&sql.replace("FROM blocks", "FROM reference"))
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                assert_eq!(
                    arrow::compute::concat_batches(&actual[0].schema(), &actual).unwrap(),
                    arrow::compute::concat_batches(&expected[0].schema(), &expected).unwrap(),
                    "batch size {batch_size}: {sql}"
                );
            }
        }
    }
}

#[tokio::test]
async fn block_gather_bounds_four_oversized_native_bodies() {
    // Each body exceeds the native 8 MiB batch and carries its block's own bytes.
    let encoded = [1_u8, 2, 3, 4].map(|byte| vec![byte; 9 << 20].encode());
    let [one, two, three, four] =
        encoded.each_ref().map(|bytes| vec![OpaqueExtrinsic::from_bytes(bytes).unwrap()]);
    let code = tests::code(Vec::new());
    let setup = tests::Setup { format: None, snapshots: &[], close: false };
    let (_directory, store, _, _) = tests::bootstrapped(
        code.clone(),
        vec![BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]); 5],
        [Vec::new(), one, two, three, four],
        &setup,
    );
    for (close, first, last) in [(false, 4094, 4097), (true, 4093, 4095)] {
        if close {
            assert_eq!(tests::close(&store), Some(4094..=4095));
        }
        for budget in [48 << 20, 24 << 20] {
            let blocks =
                store.blocks(store.authority_set().head().unwrap(), first..=last, None).unwrap();
            let mut charge =
                Arc::new(shukuzo_core::memory::Budget::try_new(budget).unwrap()).charge(0).unwrap();
            for direction in [Direction::Forward, Direction::Reverse] {
                let mut next = first..=last;
                while !next.is_empty() {
                    let mut taken = charge.split(0);
                    let (covered, bodies) = blocks
                        .bodies_batch(
                            next.clone(),
                            direction,
                            NonZeroUsize::MAX,
                            NonZeroUsize::new(crate::table::BATCH_BYTES).unwrap(),
                            &mut taken,
                            None,
                            None,
                        )
                        .unwrap()
                        .unwrap();
                    assert!(bodies.keys().copied().eq(covered.clone()));
                    for (number, items) in &bodies {
                        if *number == 4093 {
                            assert_eq!(items.len(), 0);
                        } else {
                            assert_eq!(items.len(), 1);
                            assert!(
                                items[0] == encoded[(*number - 4094) as usize],
                                "block {number}"
                            );
                        }
                    }
                    assert_eq!(
                        bodies.values().map(Vec::len).sum::<usize>(),
                        usize::from(*covered.end() >= 4094)
                    );
                    next = match direction {
                        Direction::Forward => {
                            assert_eq!(covered.start(), next.start());
                            *covered.end() + 1..=last
                        }
                        Direction::Reverse => {
                            assert_eq!(covered.end(), next.end());
                            first..=*covered.start() - 1
                        }
                    };
                }
            }
        }
    }
}

#[tokio::test]
async fn code_hashes_follow_three_runtimes_both_ways() {
    let codes = [1, 2, 3].map(|spec| {
        shukuzo_test_support::runtime::metadata_code(
            spec,
            1,
            bodies::metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>(), Vec::new())
                .into(),
        )
    });
    for runs in [&[0, 0, 1, 1, 2, 2][..], &[0, 0, 0, 0]] {
        let states = runs
            .iter()
            .map(|&code| BTreeMap::from([(well_known_keys::CODE.to_vec(), codes[code].clone())]))
            .collect::<Vec<_>>();
        let (_directory, store, headers, mut authority, _document) =
            runtimes::setup(&states, json!({}), json!({}), 0);
        runtimes::append_remaining(&store, &mut authority, &headers, &states);
        let stored = |block: usize| BlakeTwo256::hash(&states[block][well_known_keys::CODE]);
        let mut single = BTreeMap::new();
        for batch_size in [1, 2, 4, 8192] {
            let mut session = tests::session(&store, 64 << 20).await;
            let config = session.state().config().clone().with_batch_size(batch_size);
            *session.state_mut().config_mut() = config;
            let prepared = tests::prepared(&store, store.authority_set().head().unwrap());
            for direction in ["ASC", "DESC"] {
                let mut blocks = (0..states.len()).collect::<Vec<_>>();
                if direction == "DESC" {
                    blocks.reverse();
                }
                let sql = format!(
                    "SELECT block, code_hash FROM blocks JOIN runtimes ON block BETWEEN first_block AND last_block ORDER BY block {direction}"
                );
                let rows = tests::rows(&mut session, &sql).await;
                assert_eq!(rows.num_rows(), blocks.len());
                for (row, &block) in blocks.iter().enumerate() {
                    let number = u32::try_from(block).unwrap();
                    let source = prepared.source(number).unwrap().1.unwrap();
                    assert_eq!(source.stored_hash(), stored(block));
                    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().value(row), number);
                    assert_eq!(
                        rows.column(1).as_fixed_size_binary().value(row),
                        stored(block.saturating_sub(1)).as_bytes()
                    );
                }
                if batch_size == 1 {
                    let _ = single.insert(direction, rows);
                } else {
                    assert_eq!(rows, single[direction]);
                }
            }
        }
    }
}

fn register(context: &SessionContext, session: &Session, name: &str, blocks: RangeInclusive<u32>) {
    let table = table(session, blocks).unwrap();
    let _ = context.register_table(name, Arc::new(table)).unwrap();
}

#[tokio::test]
async fn temporal_timestamp_comes_from_the_executing_declaration() {
    let (old, key) = timestamp_code(20);
    let new = tests::code(Vec::new());
    let mut states = [10_u64, 20, 30].map(|time| {
        BTreeMap::from([
            (Vec::from(well_known_keys::CODE), new.clone()),
            (key.clone(), time.encode()),
        ])
    });
    assert!(states[0].insert(Vec::from(well_known_keys::CODE), old).is_some());
    let (_directory, store, headers, mut authority, _document) =
        runtimes::setup(&states, json!({}), json!({}), 0);
    for point in 1..states.len() {
        runtimes::append(
            &store,
            &mut authority,
            &headers[point],
            &states[point - 1],
            &states[point],
        );
    }
    let mut session = tests::session(&store, 64 << 20).await;
    let rows =
        tests::rows(&mut session, "SELECT block, timestamp FROM blocks ORDER BY block").await;
    assert_eq!(rows.column(1).null_count(), 1);
    let expected =
        DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, Some(Arc::from("UTC")));
    assert_eq!(rows.column(1).data_type(), &expected);
    assert_eq!(rows.column(1).as_primitive::<TimestampMillisecondType>().value(1), 20);
    assert_eq!(rows.column(1).as_primitive::<TimestampMillisecondType>().value(2), 2000);
}

#[tokio::test]
async fn temporal_version_keeps_the_slot_prefix_after_reopen() {
    let (runtime, key) = timestamp_code(20);
    let states = [10_u64, 20, 30, 29, 40].map(|time| {
        BTreeMap::from([
            (Vec::from(well_known_keys::CODE), runtime.clone()),
            (key.clone(), time.encode()),
        ])
    });
    let (directory, store, headers, mut authority, document) =
        runtimes::setup(&states, json!({}), json!({}), 0);
    for point in 1..=2 {
        runtimes::append(
            &store,
            &mut authority,
            &headers[point],
            &states[point - 1],
            &states[point],
        );
    }
    let head = Arc::new(Head::new(Arc::clone(&store)));
    let sql = "SELECT value FROM Timestamp.Now TIMESTAMP AS OF '1970-01-01T01:00:00.029999+01:00'";
    for (query, value) in [
        (sql, 20),
        ("SELECT value FROM Timestamp.Now TIMESTAMP AS OF TIMESTAMP '1970-01-01 00:00:00.020'", 20),
        ("SELECT value FROM Timestamp.Now TIMESTAMP AS OF '1970-01-01T00:00:00.040Z'", 30),
    ] {
        let mut session = head.session(None, 64 << 20).unwrap().unwrap();
        let rows = tests::rows(&mut session, query).await;
        assert_eq!(
            rows.column(0).as_primitive::<arrow::datatypes::UInt64Type>().values(),
            &[value]
        );
    }
    let session = head.session(None, 64 << 20).unwrap().unwrap();
    timestamp_parameters(&session).await;
    for (time, expected) in [
        ("'1970-01-01T00:00:00.019Z'", "1970-01-01T00:00:00.020Z (block 1)"),
        ("'1970-01-01T00:00:00.040000001Z'", "1970-01-01T00:00:00.040Z (block 2)"),
        (
            "'1970-01-01T00:00:00.020'",
            "TIMESTAMP AS OF '1970-01-01T00:00:00.020': not a timestamp, date, or time with its offset.",
        ),
        ("now()", "TIMESTAMP AS OF now(): not a timestamp, date, or time with its offset."),
    ] {
        let query = format!("SELECT value FROM Timestamp.Now TIMESTAMP AS OF {time}");
        let error = session.prepare(&query, Vec::new(), false).await.err().unwrap();
        assert!(shukuzo_core::error::report(&error).contains(expected), "{query}: {error}");
    }
    drop(session);
    for point in 3..states.len() {
        runtimes::append(
            &store,
            &mut authority,
            &headers[point],
            &states[point - 1],
            &states[point],
        );
    }
    let mut newest = head.session(None, 64 << 20).unwrap().unwrap();
    let rows = tests::rows(&mut newest, sql).await;
    assert_eq!(rows.column(0).as_primitive::<arrow::datatypes::UInt64Type>().values(), &[20]);
    drop((newest, head, store));
    let reopened = tests::reopen(directory.path(), &document);
    let reopened_head = Head::new(reopened);
    let at = sp_runtime::generic::BlockId::Number(2);
    let mut pinned = reopened_head.session(Some(&at), 64 << 20).unwrap().unwrap();
    let fixed_rows = tests::rows(&mut pinned, sql).await;
    assert_eq!(fixed_rows.column(0).as_primitive::<arrow::datatypes::UInt64Type>().values(), &[20]);
    let mut current = reopened_head.session(None, 64 << 20).unwrap().unwrap();
    let versioned =
        tests::rows(&mut current, "SELECT value FROM Timestamp.Now VERSION AS OF 3").await;
    assert_eq!(versioned.column(0).as_primitive::<arrow::datatypes::UInt64Type>().values(), &[29]);
}

#[tokio::test]
async fn a_date_is_its_first_instant_in_utc() {
    let (runtime, key) = timestamp_code(DAY / 2);
    let states = [DAY - 2, DAY - 1, DAY, DAY + 1].map(|time| {
        BTreeMap::from([
            (Vec::from(well_known_keys::CODE), runtime.clone()),
            (key.clone(), time.encode()),
        ])
    });
    let (_directory, store, headers, mut authority, _) =
        runtimes::setup(&states, json!({}), json!({}), 0);
    for point in 1..states.len() {
        runtimes::append(
            &store,
            &mut authority,
            &headers[point],
            &states[point - 1],
            &states[point],
        );
    }
    let head = Head::new(Arc::clone(&store));
    for (time, expected) in [
        ("'1970-01-01T23:59:59.999Z'", DAY - 1),
        ("'1970-01-02'", DAY),
        ("'1970-01-02T00:00:00Z'", DAY),
    ] {
        let mut session = head.session(None, 64 << 20).unwrap().unwrap();
        let query = format!("SELECT value FROM Timestamp.Now TIMESTAMP AS OF {time}");
        let rows = tests::rows(&mut session, &query).await;
        assert_eq!(
            rows.column(0).as_primitive::<arrow::datatypes::UInt64Type>().values(),
            &[expected],
            "{time}"
        );
    }
}

async fn timestamp_parameters(session: &Session) {
    let at_parameter = "SELECT value FROM Timestamp.Now TIMESTAMP AS OF $1";
    for value in [
        datafusion::common::ScalarValue::Utf8(Some(String::from("1970-01-01T00:00:00.020Z"))),
        datafusion::common::ScalarValue::TimestampMillisecond(Some(20), Some(Arc::from("UTC"))),
    ] {
        let (logical, _) = session.prepare(at_parameter, vec![value.into()], false).await.unwrap();
        let batches = datafusion::dataframe::DataFrame::new(session.state().clone(), logical)
            .collect()
            .await
            .unwrap();
        assert_eq!(
            batches[0].column(0).as_primitive::<arrow::datatypes::UInt64Type>().values(),
            &[20]
        );
    }
}

#[tokio::test]
async fn temporal_block_coverage_follows_the_authored_number() {
    let (_directory, store, _, _) = tests::store(1, None);
    let mut session = tests::session(&store, 64 << 20).await;
    for name in ["blocks", "public.blocks"] {
        let sql = format!("SELECT count(*) FROM {name} LIMIT 0");
        assert_eq!(tests::rows(&mut session, &sql).await.num_rows(), 0);
        let error = tests::first_error(&session, &format!("SELECT count(*) FROM {name}")).await;
        let wording = crate::error::wording(&error);
        assert_eq!(wording.to_string(), format!("{name}: this node keeps blocks 4092 to 4095."));
        assert_eq!(tonic::Status::from(wording).code(), tonic::Code::NotFound);
    }
    let rows = tests::rows(
        &mut session,
        "WITH held AS (SELECT block AS height FROM blocks) SELECT height FROM held WHERE height BETWEEN 4093 AND 4094 ORDER BY height",
    )
    .await;
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[4093, 4094]);
}

#[tokio::test]
async fn the_first_timed_block_bounds_a_window_before_capture() {
    let (runtime, key) = timestamp_code(1000);
    let states = [11_u64, 12, 13].map(|value| {
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), runtime.clone()),
            (key.clone(), value.encode()),
        ])
    });
    let (_directory, store, _, _) = tests::closed(Vec::from(states), Default::default(), None, &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    for (first, literal) in [
        (4093, "'1970-01-01T01:08:13Z'"),
        (4093, "TIMESTAMP '1970-01-01 01:08:13'"),
        (4094, "'1970-01-01T01:08:14Z'"),
    ] {
        let sql = format!("SELECT block FROM blocks WHERE timestamp >= {literal} ORDER BY block");
        let rows = tests::rows(&mut session, &sql).await;
        let expected: Vec<u32> = (first..=4095).collect();
        assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), expected.as_slice());
        let plan = tests::rows(&mut session, &format!("EXPLAIN {sql}")).await;
        let text = plan.column(1).as_string::<i32>();
        let physical = text.value(text.len() - 1);
        assert!(physical.contains(&format!("Blocks: block={first}..=4095")), "{physical}");
        assert!(!physical.contains("FilterExec"), "{physical}");
    }
    let at = tests::rows(
        &mut session,
        "SELECT value FROM Timestamp.Now TIMESTAMP AS OF '1970-01-01T01:08:14Z'",
    )
    .await;
    let version =
        tests::rows(&mut session, "SELECT value FROM Timestamp.Now VERSION AS OF 4094").await;
    assert_eq!(at, version);
    let span = "this node keeps blocks from 1970-01-01T01:08:13Z (block 4093) to 1970-01-01T01:08:15Z (block 4095).";
    let remedy = "this node holds the runtime from block 4093. Blocks 1..=4092 are headers whose time it cannot state.";
    for (source, condition, clause, written, reason) in [
        (
            "blocks",
            "WHERE ",
            "timestamp >= '1970-01-01T01:08:12.999Z'",
            "timestamp >= '1970-01-01T01:08:12.999Z'",
            remedy,
        ),
        (
            "blocks",
            "WHERE ",
            "timestamp < '1970-01-01T01:08:15Z'",
            "timestamp < '1970-01-01T01:08:15Z'",
            remedy,
        ),
        (
            "blocks",
            "WHERE ",
            "timestamp BETWEEN '1970-01-01T01:08:12Z' AND '1970-01-01T01:08:15Z'",
            "timestamp BETWEEN '1970-01-01T01:08:12Z' AND '1970-01-01T01:08:15Z'",
            remedy,
        ),
        (
            "Timestamp.Now",
            "",
            "TIMESTAMP AS OF '1970-01-01T01:08:12.999Z'",
            "TIMESTAMP AS OF '1970-01-01T01:08:12.999Z'",
            span,
        ),
    ] {
        let sql = format!("SELECT * FROM {source} {condition}{clause}");
        let error = session.prepare(&sql, Vec::new(), false).await.err().unwrap();
        assert_eq!(crate::error::wording(&error).to_string(), format!("{written}: {reason}"));
    }
    let bad_date = session
        .prepare(
            "SELECT block FROM blocks WHERE timestamp >= TIMESTAMP '2024-02-30 00:00:00'",
            Vec::new(),
            false,
        )
        .await
        .err()
        .unwrap();
    let bad_date_text = crate::error::wording(&bad_date).to_string();
    assert!(
        bad_date_text.contains("2024-02-30") && !bad_date_text.contains("holds the runtime"),
        "{bad_date_text}"
    );
}

#[tokio::test]
async fn temporal_timestamp_coverage_is_checked_when_read() {
    let (runtime, key) = timestamp_code(0);
    let state =
        BTreeMap::from([(Vec::from(well_known_keys::CODE), runtime), (key, 542_u64.encode())]);
    let (_directory, store, headers, mut authority, _document) =
        runtimes::setup(&[state.clone(), state.clone()], json!({}), json!({}), 0);
    runtimes::append(&store, &mut authority, &headers[1], &state, &state);
    let mut session = tests::session(&store, 64 << 20).await;
    let rows = tests::rows(&mut session, "SELECT block FROM blocks WHERE block = 1").await;
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[1]);
    let sql = "SELECT timestamp FROM blocks WHERE block = 1 LIMIT 0";
    assert_eq!(tests::rows(&mut session, sql).await.num_rows(), 0);
    let error = tests::first_error(&session, "SELECT timestamp FROM blocks WHERE block = 1").await;
    let message = shukuzo_core::error::report(&error);
    assert!(message.contains("timestamp") && message.contains("block 1"), "{message}");
}

#[tokio::test]
async fn suffix_stream_refuses_at_gap() {
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), tests::code(Vec::new()))]);
    let body = OpaqueExtrinsic::from_bytes(&vec![4_u8, 0, 1].encode()).unwrap();
    let (_directory, store, _, _) =
        tests::closed(vec![state; 3], [Vec::new(), vec![body.clone()], vec![body]], None, &[]);
    let session = tests::session(&store, 64 << 20).await;
    let (_, mut stream) =
        tests::executed(&session, "SELECT block FROM extrinsics ORDER BY block DESC").await;
    let mut blocks = Vec::new();
    let error = loop {
        match stream.try_next().await {
            Ok(Some(rows)) => {
                blocks.extend_from_slice(rows.column(0).as_primitive::<UInt32Type>().values())
            }
            Ok(None) => panic!("missing history must end the stream with an error"),
            Err(error) => break error,
        }
    };
    assert_eq!(blocks, [4095, 4094]);
    assert_eq!(
        crate::error::wording(&error).to_string(),
        "extrinsics: no history is kept at block 4092"
    );
}

#[tokio::test]
async fn limit_inside_coverage() {
    let (code, key) = timestamp_code(10);
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), code), (key, 1_u64.encode())]);
    let (_directory, store, _, _) = tests::closed(vec![state; 3], Default::default(), None, &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    let rows = tests::rows(
        &mut session,
        "SELECT block, timestamp, hash FROM blocks ORDER BY block DESC LIMIT 1",
    )
    .await;
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[4095]);
    assert!(!rows.column(1).is_null(0));
}

#[tokio::test]
async fn timestamp_order() {
    let (code, key) = timestamp_code(10);
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), code), (key, 1_u64.encode())]);
    let states = vec![state; 4];
    let (_directory, store, headers, mut authority, _) =
        runtimes::setup(&states, json!({}), json!({}), 0);
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
    let session = tests::session(&store, 64 << 20).await;
    for (order, expected) in [
        ("WHERE block > 0 ORDER BY timestamp DESC", [3, 2]),
        ("ORDER BY timestamp NULLS FIRST", [0, 1]),
        ("ORDER BY timestamp DESC NULLS LAST", [3, 2]),
    ] {
        let sql = format!("SELECT block FROM blocks {order} LIMIT 2");
        let rows = tests::ordered_rows(&session, &sql).await;
        assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &expected);
    }
}

#[tokio::test]
async fn filtered_blocks_capture_once_per_file() {
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), tests::code(Vec::new()))]);
    let states = vec![state; 6];
    let (_directory, store, headers, mut authority, _) =
        runtimes::setup(&states, json!({}), json!({}), 0);
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
    let mut head = Head::new(Arc::clone(&store));
    let captures =
        Arc::new(crate::probe::tests::HistoryCaptures(core::sync::atomic::AtomicUsize::new(0)));
    let config = head.template_mut().config().take().unwrap();
    *head.template_mut().config() = Some(config.with_extension(Arc::clone(&captures)));
    let session = head.session(None, 64 << 20).unwrap().unwrap();
    let target = hex::encode(headers[1].parent_hash);
    let sql = format!(
        "SELECT block FROM blocks WHERE parent_hash = X'{target}' ORDER BY block DESC LIMIT 1"
    );
    let rows = tests::ordered_rows(&session, &sql).await;
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[1]);
    assert_eq!(session.control().blocks_read(), 5);
    assert_eq!(captures.0.load(core::sync::atomic::Ordering::Relaxed), 1);
}
