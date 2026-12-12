use crate::block;
use crate::history::tests;
use crate::history::tests::bodies::{Call, Ledger, metadata};
use crate::history::tests::point_read::counters;
use crate::history::tests::runtimes::{append, collect, failing, setup, setup_keeping};
use crate::history::tests::{closed, code, count};
use crate::session::control::StatementControl;
use crate::session::{Head, Session};
use arrow::array::{
    Array as _, ArrayRef, AsArray as _, BinaryArray, BinaryBuilder, FixedSizeBinaryArray,
    ListBuilder, RecordBatch, StringArray, TimestampMillisecondArray, UInt32Array,
};
use arrow::datatypes::{DataType, Field, Int64Type, TimestampMillisecondType, UInt32Type};
use datafusion::catalog::{MemTable, TableProvider as _};
use datafusion::common::{DataFusionError, ParamValues};
use datafusion::physical_plan::ExecutionPlanProperties as _;
use datafusion::prelude::SessionContext;
use frame_decode::storage::encode_storage_key_prefix;
use frame_metadata::v15;
use futures::TryStreamExt as _;
use parity_scale_codec::Encode;
use scale_info::{MetaType, TypeDefPrimitive, meta_type};
use serde_json::{Value, json};
use shukuzo_store::{BlockTimeOrder, ErrorKind, Store};
use shukuzo_test_support::runtime::metadata_code;

use core::num::NonZeroU32;
use core::ops::RangeInclusive;
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_store::file::{self, Kind};
use shukuzo_store::pruning::Pruning;
use shukuzo_store::verify::Proven;
use shukuzo_test_support::spec;
use shukuzo_test_utils::directory::Scratch;
use sp_core::crypto::AccountId32;
use sp_core::{H256, Pair as _};
use sp_runtime::generic::Preamble;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::{Justifications, MultiAddress, OpaqueExtrinsic};
use sp_storage::well_known_keys::CODE;
use sp_storage::{StateVersion, Storage};
use sp_trie::{LayoutV1, TrieConfiguration as _};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

mod stream;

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
    let old = code(Vec::new());
    let mut next = old.clone();
    next.extend([0, 2, 1, b'x']);
    let states = [
        BTreeMap::from([(CODE.to_vec(), old.clone())]),
        BTreeMap::from([(CODE.to_vec(), next.clone())]),
        BTreeMap::from([(CODE.to_vec(), next.clone())]),
        BTreeMap::from([(CODE.to_vec(), old.clone())]),
    ];
    let (_directory, store, headers, mut authority, _document) =
        setup(&states, json!({}), json!({}), 0);
    let initial = tests::session(&store, 64 << 20).await;
    let genesis = block::table(
        &tests::prepared(&store, &initial.tables().head),
        0..=0,
        &StatementControl::new(None),
    )
    .unwrap();
    assert_eq!(tests::close(&store), Some(0..=0));
    for point in 1..3 {
        append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
    }
    let session = tests::session(&store, 64 << 20).await;
    let blocks = block::table(
        &tests::prepared(&store, &session.tables().head),
        0..=2,
        &StatementControl::new(None),
    )
    .unwrap();
    let schema = blocks.schema();
    let context = tests::context(&session);
    let _ = context.register_table("blocks", Arc::new(blocks)).unwrap();
    let _ = context.register_table("genesis", Arc::new(genesis)).unwrap();
    append(&store, &mut authority, &headers[3], &states[2], &states[3]);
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
    let old_hash = BlakeTwo256::hash(&old);
    let next_hash = BlakeTwo256::hash(&next);
    let encoded: Vec<_> = headers[..3].iter().map(Encode::encode).collect();
    let mut bodies = ListBuilder::new(BinaryBuilder::new()).with_field(Arc::new(Field::new(
        "item",
        DataType::Binary,
        false,
    )));
    bodies.append(false);
    bodies.append(true);
    bodies.append(true);
    let expected = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(UInt32Array::from(vec![0, 1, 2])),
            hash(headers[..3].iter().map(|header| Some(header.hash())).collect()),
            hash(headers[..3].iter().map(|header| Some(header.parent_hash)).collect()),
            hash(headers[..3].iter().map(|header| Some(header.state_root)).collect()),
            hash(headers[..3].iter().map(|header| Some(header.extrinsics_root)).collect()),
            Arc::new(BinaryArray::from_iter_values(encoded.iter().map(Vec::as_slice))),
            Arc::new(bodies.finish()),
            Arc::new(TimestampMillisecondArray::from(vec![None; 3]).with_timezone("UTC")),
            hash(vec![Some(old_hash), Some(next_hash), Some(next_hash)]),
            hash(vec![Some(old_hash), Some(next_hash), Some(next_hash)]),
            hash(vec![None, Some(old_hash), Some(next_hash)]),
            Arc::new(StringArray::from(vec!["stored"; 3])),
            Arc::new(StringArray::from(vec![None, Some("stored"), Some("stored")])),
            Arc::new(BinaryArray::from(vec![None::<&[u8]>; 3])),
        ],
    )
    .unwrap();
    let _ = context
        .register_table(
            "expected",
            Arc::new(MemTable::try_new(expected.schema(), vec![vec![expected.clone()]]).unwrap()),
        )
        .unwrap();
    assert_eq!(collect(&context, "SELECT * FROM blocks ORDER BY number").await, expected);
    assert_eq!(collect(&context, "SELECT * FROM later ORDER BY number").await, expected);
    for fields in [
        "count(*) AS n",
        "number, header, hash, body, justification",
        "number, stored_code_hash, state_code_hash, execution_code_hash",
        "number, state_code_source, execution_code_source",
        "sum(number) AS n, count(body) AS bodies",
        "number, lag(hash) OVER (ORDER BY number) AS previous",
    ] {
        let suffix = if fields.starts_with("count") || fields.starts_with("sum") {
            ""
        } else {
            " ORDER BY number"
        };
        let actual = collect(&context, &format!("SELECT {fields} FROM blocks{suffix}")).await;
        let reference = collect(&context, &format!("SELECT {fields} FROM expected{suffix}")).await;
        assert_eq!(actual, reference, "{fields}");
    }
    for predicate in [
        "number=1",
        "body IS NULL",
        "body IS NOT NULL",
        "stored_code_hash<>execution_code_hash",
        "state_code_hash=execution_code_hash",
        "execution_code_source IS NULL",
        "number BETWEEN 1 AND 2",
    ] {
        let actual =
            collect(&context, &format!("SELECT * FROM blocks WHERE {predicate} ORDER BY number"))
                .await;
        let reference =
            collect(&context, &format!("SELECT * FROM expected WHERE {predicate} ORDER BY number"))
                .await;
        assert_eq!(actual, reference, "{predicate}");
    }
    assert_eq!(
        count(&context, "SELECT count(*) FROM blocks a JOIN blocks b ON a.hash=b.parent_hash")
            .await,
        2
    );
    assert_eq!(count(&context, "SELECT count(*) FROM genesis").await, 1);
    refused(
        block::table(
            &tests::prepared(&store, &session.tables().head),
            0..=3,
            &StatementControl::new(None),
        ),
        ErrorKind::Unavailable,
        |error| matches!(error, shukuzo_store::StoreError::MissingHistory { block: 3 }),
    );
    refused(
        block::table(
            &tests::prepared(&store, &session.tables().head),
            RangeInclusive::new(2, 1),
            &StatementControl::new(None),
        ),
        ErrorKind::Request,
        |error| matches!(error, shukuzo_store::StoreError::InvalidRange),
    );
    drop(initial);
    drop(session);
    drop(store);
    assert_eq!(collect(&context, "SELECT * FROM blocks ORDER BY number").await, expected);
}

#[tokio::test]
async fn block_columns_are_lazy() {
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
    append(&store, &mut authority, &headers[1], &states[0], &states[1]);
    // reason: block 2 is the first executed by the invalid code written at block 1.
    append(&store, &mut authority, &headers[2], &states[1], &states[2]);
    append(&store, &mut authority, &headers[3], &states[2], &states[3]);
    let mut session = tests::session(&store, 64 << 20).await;
    for sql in [
        "SELECT count(*) FROM blocks",
        "SELECT number, header, hash FROM blocks",
        "SELECT stored_code_hash FROM blocks",
        "SELECT * FROM chains",
    ] {
        let _ = tests::rows(&mut session, sql).await;
    }
    let blocks = block::table(
        &tests::prepared(&store, &session.tables().head),
        0..=1,
        &StatementControl::new(None),
    )
    .unwrap();
    let context = tests::context(&session);
    let _ = context.register_table("blocks", Arc::new(blocks)).unwrap();
    for sql in [
        "SELECT count(*) FROM blocks",
        "SELECT number, header, hash FROM blocks",
        "SELECT body, justification FROM blocks",
        "SELECT timestamp FROM blocks",
        "SELECT stored_code_hash FROM blocks",
        "SELECT execution_code_hash, execution_code_source FROM blocks",
        "SELECT a.number, b.hash FROM blocks a JOIN blocks b ON a.number=b.number",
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
    let row = collect(&context, "SELECT stored_code_hash FROM blocks WHERE number=1").await;
    assert_eq!(
        row.column(0).as_fixed_size_binary().value(0),
        BlakeTwo256::hash(&invalid).as_bytes()
    );
    // reason: code that commits prepares, so block 1's state code is read rather than refused;
    // the blocks a scan produces are those whose state code it reads.
    let (old_hash, invalid_hash) = (BlakeTwo256::hash(&old), BlakeTwo256::hash(&invalid));
    for (sql, hashes) in [
        (
            "SELECT state_code_hash FROM blocks WHERE CAST(number AS DECIMAL(20,0))<0.5",
            BTreeSet::from([old_hash]),
        ),
        (
            "SELECT state_code_hash FROM blocks WHERE CAST(number AS DOUBLE)<0.5",
            BTreeSet::from([old_hash]),
        ),
        ("SELECT state_code_hash FROM blocks", BTreeSet::from([old_hash, invalid_hash])),
    ] {
        let rows = collect(&context, sql).await;
        let column = rows.column(0).as_fixed_size_binary();
        let found = (0..rows.num_rows()).map(|row| H256::from_slice(column.value(row)));
        assert_eq!(found.collect::<BTreeSet<_>>(), hashes, "{sql}");
        assert_eq!(scanned(&context, sql).await, 2.0, "{sql}");
    }
    let sql = "SELECT number FROM blocks WHERE state_code_source='stored' ORDER BY number";
    let rows = collect(&context, sql).await;
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[0, 1]);
    assert_eq!(scanned(&context, sql).await, 2.0, "{sql}");
    for sql in [
        "SELECT state_code_hash, state_code_source FROM blocks WHERE number=0",
        "SELECT state_code_hash FROM blocks WHERE number>=0 AND number<1",
        "SELECT state_code_hash FROM blocks WHERE number BETWEEN 0 AND 0",
        "SELECT state_code_hash FROM blocks WHERE CAST(number AS BIGINT)=0",
        "SELECT state_code_hash FROM blocks WHERE 0>=number",
        "SELECT state_code_hash FROM blocks WHERE number>1",
        "SELECT state_code_hash, state_code_source FROM blocks LIMIT 1",
        "SELECT state_code_hash FROM blocks WHERE false",
        "SELECT body FROM blocks LIMIT 0",
        "EXPLAIN SELECT state_code_source FROM blocks",
    ] {
        let _ = context
            .sql(sql)
            .await
            .unwrap()
            .collect()
            .await
            .map_err(|error| format!("{sql}: {error}"))
            .unwrap();
        if sql.starts_with("SELECT state_code") {
            assert!(scanned(&context, sql).await <= 1.0, "{sql}");
        }
    }
}

/// The blocks the scan of `sql` produces: the most rows its answer holds, a node of its plan
/// outputs or a filter receives, as the scan reports no rows of its own.
async fn scanned(context: &SessionContext, sql: &str) -> f64 {
    let explained = collect(context, &format!("EXPLAIN ANALYZE {sql}")).await;
    let plans = explained.column(1).as_string::<i32>();
    let received = (0..plans.len()).flat_map(|row| {
        plans.value(row).match_indices("selectivity=").filter_map(move |(at, _)| {
            let text = &plans.value(row)[at..];
            let (_, ratio) = text.split_once('(')?;
            let (_, total) = ratio.split_once('/')?;
            total.split_once(')')?.0.parse::<f64>().ok()
        })
    });
    let answered = f64::from(u32::try_from(collect(context, sql).await.num_rows()).unwrap());
    counters(&explained, "output_rows").into_iter().chain(received).fold(answered, f64::max)
}

/// A closed store whose block 4094 holds one bare `Ledger::Store` extrinsic per value, under a
/// runtime that declares that call when `typed`.
fn closed_bodies(
    typed: bool,
    values: impl IntoIterator<Item = u64>,
) -> (Scratch, Arc<Store>, Proven, [Vec<OpaqueExtrinsic>; 3]) {
    let runtime = if typed {
        metadata_code(
            1,
            1,
            metadata(meta_type::<MultiAddress<AccountId32, u32>>(), Vec::new()).into(),
        )
    } else {
        code(Vec::new())
    };
    let bodies = [
        Vec::new(),
        values
            .into_iter()
            .map(|value| {
                let mut bytes = Preamble::<(), (), ()>::Bare(4).encode();
                bytes.extend(Call::Ledger(Ledger::Store(value)).encode());
                OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&bytes)).unwrap()
            })
            .collect(),
        Vec::new(),
    ];
    let (directory, store, proven, _) =
        closed(vec![BTreeMap::from([(CODE.to_vec(), runtime)]); 3], bodies.clone(), None, &[], &[]);
    (directory, store, proven, bodies)
}

#[tokio::test]
async fn preserve_closed_bodies() {
    for typed in [false, true] {
        let (directory, store, proven, bodies) = closed_bodies(typed, 0..257);
        let session = Session::new(
            &Head::new(Arc::clone(&store)),
            proven.blocks().last().unwrap().1.clone(),
            64 << 20,
        )
        .await
        .unwrap();
        let captured = store.blocks(&session.tables().head, 4095..=4095, None).unwrap();
        let active = core::cell::Cell::new((true, true));
        assert!(matches!(
            captured.bodies_batch(
                4095..=4095,
                shukuzo_store::import::Direction::Forward,
                core::num::NonZeroUsize::new(1).unwrap(),
                core::num::NonZeroUsize::new(1).unwrap(),
                &mut shukuzo_core::memory::Charge::default(),
                Some(&|| {
                    let (first, second) = active.get();
                    active.set((second, false));
                    first
                }),
            ),
            Err(error) if error.kind() == ErrorKind::Request
        ));
        drop(captured);
        let context = tests::context(&session);
        register(&context, &session, "blocks", 4093..=4095);
        let rows = collect(&context, "SELECT number, body FROM blocks ORDER BY number").await;
        for sql in [
            "SELECT number, body FROM blocks WHERE number=4094",
            "SELECT number, body FROM blocks WHERE number BETWEEN 4094 AND 4094 LIMIT 1",
            "SELECT number, body FROM blocks WHERE number>=4093 AND array_length(body)=257 LIMIT 1",
            "SELECT number, body FROM blocks LIMIT 1 OFFSET 1",
        ] {
            assert_eq!(collect(&context, sql).await, rows.slice(1, 1), "{sql}");
        }
        assert_eq!(
            collect(&context, "SELECT number, body FROM blocks WHERE number>4094 LIMIT 1").await,
            rows.slice(2, 1),
        );
        let actual = rows.column(1).as_list::<i32>();
        // reason: 4093 is the first history point, whose empty body is kept.
        for (index, body) in bodies.iter().enumerate() {
            assert!(actual.is_valid(index));
            let value = actual.value(index);
            assert_eq!(
                value
                    .as_binary::<i32>()
                    .iter()
                    .map(|value| value.unwrap().to_vec())
                    .collect::<Vec<_>>(),
                body.iter().map(Encode::encode).collect::<Vec<_>>()
            );
        }
        assert_eq!(
            count(&context, "SELECT count(*) FROM blocks WHERE array_length(body)=257").await,
            1
        );
        assert_eq!(count(&context, "SELECT count(*) FROM blocks WHERE body IS NULL").await, 0);
        assert_eq!(
            count(&context, "SELECT count(*) FROM blocks WHERE array_length(body)=0").await,
            2
        );
        for (kind, number, sql) in [
            (
                Kind::Storage(file::Storage::Changes(Entry::Extrinsics)),
                4093,
                "SELECT body FROM blocks",
            ),
            (Kind::Chain(file::Chain::Block), 4092, "SELECT hash FROM blocks"),
        ] {
            let file = store.pin(&kind, number).unwrap().file();
            let path = directory.path().join(file.name());
            let expected = collect(&context, sql).await;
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
            assert_eq!(count(&context, "SELECT count(*) FROM blocks").await, 3);
            if matches!(kind, Kind::Storage(file::Storage::Changes(_))) {
                assert_eq!(
                    collect(&context, "SELECT hash, header FROM blocks").await.num_rows(),
                    3
                );
            }
            let error = context.sql(sql).await.unwrap().collect().await.unwrap_err();
            assert!(
                matches!(
                    error.find_root(),
                    DataFusionError::External(error)
                        if matches!(
                            error.downcast_ref::<shukuzo_store::StoreError>(),
                            Some(error @ shukuzo_store::StoreError::MalformedFile { file: found })
                                if error.kind() == ErrorKind::Damaged && *found == file
                        )
                ),
                "{error}"
            );
            std::os::unix::fs::FileExt::write_all_at(&damaged, &original[footer..], footer as u64)
                .unwrap();
            assert_eq!(collect(&context, sql).await, expected);
        }
        assert_eq!(
            collect(&context, "SELECT number, body FROM blocks ORDER BY number").await,
            rows
        );
        refused(
            block::table(
                &tests::prepared(&store, &session.tables().head),
                1..=4091,
                &StatementControl::new(None),
            ),
            ErrorKind::Unavailable,
            |error| matches!(error, shukuzo_store::StoreError::MissingHeader { block: 1 }),
        );
    }
}

#[tokio::test]
async fn block_batches_stay_within_batch_bytes() {
    let body = || vec![OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&vec![0; 5 << 20])).unwrap()];
    let (_directory, store, proven, _) = closed(
        vec![BTreeMap::from([(CODE.to_vec(), code(Vec::new()))]); 3],
        [Vec::new(), body(), body()],
        None,
        &[],
        &[],
    );
    let session = Session::new(
        &Head::new(Arc::clone(&store)),
        proven.blocks().last().unwrap().1.clone(),
        64 << 20,
    )
    .await
    .unwrap();
    let context = tests::context(&session);
    register(&context, &session, "blocks", 4093..=4095);
    let batches =
        context.sql("SELECT number, body FROM blocks").await.unwrap().collect().await.unwrap();
    assert_eq!(
        batches
            .iter()
            .map(|batch| batch.column(0).as_primitive::<UInt32Type>().values().to_vec())
            .collect::<Vec<_>>(),
        [vec![4093, 4094], vec![4095]]
    );
}

#[tokio::test]
async fn in_number_order_are_not_sorted() {
    let (_directory, store, proven, _) = closed_bodies(false, 0..2);
    let session = Session::new(
        &Head::new(Arc::clone(&store)),
        proven.blocks().last().unwrap().1.clone(),
        64 << 20,
    )
    .await
    .unwrap();
    let context = tests::context(&session);
    register(&context, &session, "blocks", 4093..=4095);
    for fields in ["number", "number, body"] {
        for (direction, expected) in
            [("ASC", vec![4093, 4094, 4095]), ("DESC", vec![4095, 4094, 4093])]
        {
            let query = context
                .sql(&format!("SELECT {fields} FROM blocks ORDER BY number {direction} LIMIT 20"))
                .await
                .unwrap();
            let plan = query.clone().create_physical_plan().await.unwrap();
            let text =
                datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
            assert!(!text.contains("SortExec"), "{text}");
            let batches = query.collect().await.unwrap();
            let numbers = batches
                .iter()
                .flat_map(|batch| batch.column(0).as_primitive::<UInt32Type>().values().to_vec())
                .collect::<Vec<_>>();
            assert_eq!(numbers, expected, "{fields} {direction}: {text}");
            if fields == "number, body" {
                assert_eq!(batches.len(), 1, "one body batch: {text}");
            }
        }
    }
}

fn timestamp_code(ty: MetaType) -> (Vec<u8>, Value, Vec<u8>) {
    timestamp_code_with_prefix(&ty, "Storage")
}

fn timestamp_code_with_prefix(ty: &MetaType, prefix: &str) -> (Vec<u8>, Value, Vec<u8>) {
    let mut metadata = metadata(
        meta_type::<MultiAddress<AccountId32, u32>>(),
        vec![v15::StorageEntryMetadata {
            name: "Now",
            modifier: v15::StorageEntryModifier::Optional,
            ty: v15::StorageEntryType::Plain(*ty),
            default: Vec::new(),
            docs: Vec::new(),
        }],
    );
    metadata.pallets[0].name = String::from("Timestamp");
    metadata.pallets[0].storage.as_mut().unwrap().prefix = String::from(prefix);
    let key = Vec::from(encode_storage_key_prefix(prefix, "Now"));
    let extension = json!({"timestamp": [H256::from_slice(&key), TypeDefPrimitive::U64]});
    (metadata_code(1, 1, metadata.into()), extension, key)
}

#[tokio::test]
async fn block_timestamps_follow_merkle_values() {
    let (code, extension, key) = timestamp_code(meta_type::<u64>());
    let mut states: Vec<_> = [10_u64, 20, 20, 5, 30, 40]
        .into_iter()
        .map(|time| BTreeMap::from([(CODE.to_vec(), code.clone()), (key.clone(), time.encode())]))
        .collect();
    let mut neighbour = key.clone();
    neighbour[31] ^= 1;
    let _ = states[1].insert(neighbour, 99_u64.encode());
    let child = [key.as_slice(), &[0x11]].concat();
    let _ = states[2].insert(child, 99_u64.encode());
    let (_directory, store, headers, mut authority, _document) =
        setup(&states, json!({}), extension, 0);
    assert_eq!(tests::close(&store), Some(0..=0));
    for point in 1..5 {
        append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
    }
    let session = tests::session(&store, 64 << 20).await;
    let context = tests::context(&session);
    register(&context, &session, "blocks", 0..=4);
    append(&store, &mut authority, &headers[5], &states[4], &states[5]);
    register(&context, &session, "later", 0..=4);
    let expected = collect(&context, "SELECT number, timestamp FROM blocks ORDER BY number").await;
    assert_eq!(
        expected.column(1).as_primitive::<TimestampMillisecondType>(),
        &TimestampMillisecondArray::from(vec![None, Some(20), Some(20), Some(5), Some(30)])
            .with_timezone("UTC")
    );
    assert_eq!(
        collect(&context, "SELECT number, timestamp FROM later ORDER BY number").await,
        expected
    );
    assert_eq!(
        count(
            &context,
            "SELECT count(*) FROM blocks WHERE timestamp <= TIMESTAMP '1970-01-01 00:00:00.020000'"
        )
        .await,
        3
    );
    // reason: the bound finds the reversal at block 2 in memory, so the whole range is read, and
    // leaves the record to the closing worker.
    assert_eq!(store.block_time_order().unwrap(), BlockTimeOrder::Verified(0));
    assert_eq!(record_times(&store), BlockTimeOrder::FirstBad(2));
    for (target, expected) in [
        (-1, None),
        (4_999, None),
        (5_000, Some(3)),
        (10_000, Some(3)),
        (20_000, Some(3)),
        (29_999, Some(3)),
        (30_000, Some(4)),
    ] {
        let rows = collect(&context, &format!("SELECT max(number) FILTER (WHERE timestamp <= to_timestamp_micros({target})) AS number FROM blocks HAVING count(*) = 5 AND count(timestamp) = 4 AND count(*) FILTER (WHERE timestamp <= to_timestamp_micros({target})) > 0")).await;
        assert_eq!(
            rows.column(0).as_primitive::<UInt32Type>().iter().collect::<Vec<_>>(),
            expected.into_iter().map(Some).collect::<Vec<_>>(),
            "target {target}"
        );
    }
    register(&context, &session, "part", 2..=2);
    assert_eq!(
        collect(&context, "SELECT timestamp FROM part")
            .await
            .column(0)
            .as_primitive::<TimestampMillisecondType>()
            .values()
            .as_ref(),
        &[20]
    );
    refused(
        block::table(
            &tests::prepared(&store, &session.tables().head),
            RangeInclusive::new(2, 1),
            &StatementControl::new(None),
        ),
        ErrorKind::Request,
        |error| matches!(error, shukuzo_store::StoreError::InvalidRange),
    );
    refused(
        block::table(
            &tests::prepared(&store, &session.tables().head),
            0..=5,
            &StatementControl::new(None),
        ),
        ErrorKind::Unavailable,
        |error| matches!(error, shukuzo_store::StoreError::MissingHistory { block: 5 }),
    );
}

#[tokio::test]
async fn block_timestamps_preserve_closed_sources() {
    let (code, extension, key) = timestamp_code(meta_type::<u64>());
    let states: Vec<_> = [10_u64, 20, 5, 40]
        .into_iter()
        .map(|time| BTreeMap::from([(CODE.to_vec(), code.clone()), (key.clone(), time.encode())]))
        .collect();
    let (directory, store, headers, mut authority, document) = setup_keeping(
        &states,
        json!({}),
        extension,
        4093,
        Pruning {
            states: Some(NonZeroU32::new(1).unwrap()),
            blocks: Some(NonZeroU32::new(1).unwrap()),
        },
    );
    {
        let initial = tests::session(&store, 64 << 20).await;
        let context = tests::context(&initial);
        register(&context, &initial, "initial", 4093..=4093);
        assert_eq!(tests::close(&store), Some(4093..=4093));
        for point in 1..3 {
            append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
        }
        let session = tests::session(&store, 64 << 20).await;
        register(&context, &session, "captured", 4093..=4095);
        assert_eq!(tests::close(&store), Some(4094..=4095));
        append(&store, &mut authority, &headers[3], &states[2], &states[3]);
        register(&context, &session, "closed", 4093..=4095);
        let captured =
            session.tables().store.blocks(&session.tables().head, 4093..=4095, None).unwrap();
        let key = store.chain().extension().timestamp().unwrap().0;
        let timestamps = captured
            .timestamps_for_key(
                &key,
                captured.blocks(),
                &mut shukuzo_core::memory::Charge::default(),
            )
            .unwrap();
        let file = store.pin(&Kind::Chain(file::Chain::Merkle), 4093).unwrap().file();
        let path = directory.path().join(file.name());
        // reason: physical damage happens in place, where the store's open descriptor reads it
        // once the process no longer keeps the file's checked descriptors (SHUKUZO 3.11).
        let original = std::fs::read(&path).unwrap();
        let footer = original.len() - 1;
        let damaged = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        std::os::unix::fs::FileExt::write_all_at(&damaged, &[original[footer] ^ 1], footer as u64)
            .unwrap();
        store.uncheck_test(&file);
        let error = captured
            .timestamps_for_key(
                &key,
                captured.blocks(),
                &mut shukuzo_core::memory::Charge::default(),
            )
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Damaged);
        assert!(
            matches!(error, shukuzo_store::StoreError::MalformedFile { file: found } if found == file),
            "{error:?}"
        );
        std::os::unix::fs::FileExt::write_all_at(&damaged, &original[footer..], footer as u64)
            .unwrap();
        assert_eq!(
            captured
                .timestamps_for_key(
                    &key,
                    captured.blocks(),
                    &mut shukuzo_core::memory::Charge::default()
                )
                .unwrap(),
            timestamps
        );
        #[expect(
            clippy::disallowed_methods,
            reason = "the test owns the threads that read one captured value concurrently."
        )]
        std::thread::scope(|scope| {
            for _ in 0..4 {
                let _ = scope.spawn(|| {
                    for _ in 0..4 {
                        assert_eq!(
                            captured
                                .timestamps_for_key(
                                    &key,
                                    captured.blocks(),
                                    &mut shukuzo_core::memory::Charge::default()
                                )
                                .unwrap(),
                            timestamps
                        );
                    }
                });
            }
        });
        let expected =
            collect(&context, "SELECT number, timestamp FROM captured ORDER BY number").await;
        assert_eq!(
            expected.column(1).as_primitive::<TimestampMillisecondType>(),
            &TimestampMillisecondArray::from(vec![10, 20, 5]).with_timezone("UTC")
        );
        assert_eq!(
            collect(&context, "SELECT number, timestamp FROM closed ORDER BY number").await,
            expected
        );
        assert_eq!(
            collect(&context, "SELECT timestamp FROM initial")
                .await
                .column(0)
                .as_primitive::<TimestampMillisecondType>()
                .value(0),
            10
        );
        register(&context, &session, "part", 4094..=4094);
        assert_eq!(
            collect(&context, "SELECT timestamp FROM part")
                .await
                .column(0)
                .as_primitive::<TimestampMillisecondType>()
                .value(0),
            20
        );
    }
    drop(store);
    let store = tests::reopen(directory.path(), &document);
    {
        let session = Session::new(
            &Head::new(Arc::clone(&store)),
            authority.head().unwrap().clone(),
            64 << 20,
        )
        .await
        .unwrap();
        let context = tests::context(&session);
        register(&context, &session, "blocks", 4093..=4096);
        let expected =
            collect(&context, "SELECT number, timestamp FROM blocks ORDER BY number").await;
        let _ = store.prune().unwrap();
        assert_eq!(
            collect(&context, "SELECT number, timestamp FROM blocks ORDER BY number").await,
            expected
        );
    }
    let _ = store.prune().unwrap();
    let session =
        Session::new(&Head::new(Arc::clone(&store)), authority.head().unwrap().clone(), 64 << 20)
            .await
            .unwrap();
    let context = tests::context(&session);
    register(&context, &session, "head", 4096..=4096);
    assert_eq!(
        collect(&context, "SELECT timestamp FROM head")
            .await
            .column(0)
            .as_primitive::<TimestampMillisecondType>()
            .value(0),
        40
    );
    let (runtime, extension, key) = timestamp_code(meta_type::<u64>());
    let states = vec![BTreeMap::from([(CODE.to_vec(), runtime), (key, 40_u64.encode())]); 7];
    let (_directory, store, headers, mut authority, _) =
        setup(&states, json!({}), extension.clone(), 4093);
    assert_eq!(tests::close(&store), Some(4093..=4093));
    for point in 1..5 {
        append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
        if point == 2 {
            store
                .close()
                .map(|closed| assert_eq!(closed, Some(4092 + point as u32..=4093 + point as u32)))
                .unwrap();
        }
    }
    let head = authority.head().unwrap();
    let joined = store.blocks(head, 4093..=4097, None).unwrap();
    let times = joined
        .timestamps_for_key(
            &store.chain().extension().timestamp().unwrap().0,
            joined.blocks(),
            &mut shukuzo_core::memory::Charge::default(),
        )
        .unwrap();
    for number in 4093..=4097 {
        assert_eq!(
            times.iter().find(|(range, _)| range.contains(&number)).unwrap().1,
            Some(StorageBytes::inline(40_u64.encode())),
            "unchanged timestamp at {number}"
        );
    }
}

#[tokio::test]
async fn number_filter_reads_only_its_source() {
    // reason: a file of about a thousand headers spans two Keys pages, so the first block's
    // page and block 1022's differ; the two starts move the page boundary. The head ends the
    // segment after the file, so the reopen reads the drained header outside the file.
    for first in [2, 34] {
        let states =
            vec![BTreeMap::from([(CODE.to_vec(), code(Vec::new()))]); (1056 - first) as usize];
        let (directory, store, headers, mut authority, document) =
            tests::runtimes::setup_with_blocks_per_file(&states, json!({}), json!({}), first, 1024);
        for point in 0..states.len() {
            if point > 0 {
                append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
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
        let sql = "EXPLAIN ANALYZE SELECT hash FROM blocks WHERE number = 1022";
        let cold = collect(&context, sql).await;
        assert_eq!(
            counters(&cold, "header_payloads_read"),
            vec![1.0],
            "a cold number lookup decodes one located header unit for first={first}"
        );
        assert_eq!(counters(&cold, "header_logical_decodes"), vec![1.0]);
        assert!(
            matches!(counters(&cold, "header_bytes_scanned").as_slice(), [bytes] if *bytes > 0.0)
        );
        let warm = collect(&context, sql).await;
        // reason: a warm read opens the region from its checked descriptor and takes the
        // located page from the store's cache, so it decodes and reads no page.
        assert_eq!(counters(&warm, "header_payloads_read"), vec![0.0]);
        assert_eq!(counters(&warm, "header_bytes_scanned"), vec![0.0]);
        assert_eq!(counters(&warm, "header_logical_decodes"), vec![1.0]);
        let open =
            collect(&context, "EXPLAIN ANALYZE SELECT hash FROM blocks WHERE number = 1025").await;
        assert_eq!(counters(&open, "header_payloads_read"), vec![0.0]);
        assert_eq!(counters(&open, "header_logical_decodes"), vec![0.0]);
        for number in [1025, 1022] {
            assert_eq!(
                count(&context, &format!("SELECT count(*) FROM blocks WHERE number = {number}"),)
                    .await,
                1
            );
        }
        let error = context
            .sql(&format!("SELECT hash FROM blocks WHERE number = {first}"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap_err();
        assert!(
            matches!(error.find_root(), DataFusionError::External(error) if matches!(error.downcast_ref::<shukuzo_store::StoreError>(), Some(error) if error.kind() == ErrorKind::Damaged)),
            "{error}"
        );
        // reason: every number of the range has a held header, so the numbers alone read none,
        // the damaged page included.
        let numbers = format!("SELECT number FROM blocks WHERE number BETWEEN {first} AND 1025");
        let explained = collect(&context, &format!("EXPLAIN ANALYZE {numbers}")).await;
        for counter in ["header_logical_decodes", "header_payloads_read", "header_bytes_scanned"] {
            assert_eq!(counters(&explained, counter), vec![0.0], "{counter} for first={first}");
        }
        assert_eq!(
            collect(&context, &numbers).await.column(0).as_primitive::<UInt32Type>().values(),
            &(first..=1025).collect::<Vec<_>>()
        );
        let totals = "SELECT count(*), min(number), max(number) FROM blocks";
        let answer = collect(&context, totals).await;
        assert_eq!(answer.column(0).as_primitive::<Int64Type>().value(0), i64::from(1026 - first));
        assert_eq!(answer.column(1).as_primitive::<UInt32Type>().value(0), first);
        assert_eq!(answer.column(2).as_primitive::<UInt32Type>().value(0), 1025);
        let explained = collect(&context, &format!("EXPLAIN ANALYZE {totals}")).await;
        assert_eq!(counters(&explained, "header_logical_decodes"), vec![0.0]);
        // reason: the count follows from the range, so no scan runs.
        let explained = collect(&context, "EXPLAIN ANALYZE SELECT count(*) FROM blocks").await;
        assert!(counters(&explained, "header_logical_decodes").is_empty(), "{explained:?}");
    }
}

/// The numbers `bound` selects from `table`, with the header decodes of each scan reading them.
async fn bounded(context: &SessionContext, table: &str, bound: &str) -> (Vec<u32>, Vec<f64>) {
    let sql = format!("SELECT number, hash FROM {table} WHERE {bound} ORDER BY number");
    let rows = collect(context, &sql).await;
    let explained = collect(context, &format!("EXPLAIN ANALYZE {sql}")).await;
    (
        rows.column(0).as_primitive::<UInt32Type>().values().to_vec(),
        counters(&explained, "header_logical_decodes"),
    )
}

#[tokio::test]
async fn a_timestamp_bound_reads_only_what_it_selects() {
    let (code, extension, key) = timestamp_code(meta_type::<u64>());
    // reason: the state at index `second` holds that second, so the times strictly increase.
    let states = |count: u64| -> Vec<_> {
        (0..count)
            .map(|second| {
                BTreeMap::from([
                    (CODE.to_vec(), code.clone()),
                    (key.clone(), (1_000 * second).encode()),
                ])
            })
            .collect()
    };
    {
        // reason: block `n` is at second `n`, and block 0 has no time.
        let states = states(84);
        let (directory, store, headers, mut authority, document) =
            setup(&states, json!({}), extension.clone(), 0);
        for point in 1..80 {
            append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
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
        assert_eq!(store.block_time_order().unwrap(), BlockTimeOrder::Verified(0));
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
                "SELECT number, timestamp FROM filed WHERE number <= 2 ORDER BY number",
                [(0_u32, None), (1, Some(1_000_i64)), (2, Some(2_000))].as_slice(),
            ),
            (
                "SELECT number, timestamp FROM filed ORDER BY number DESC LIMIT 2",
                [(63_u32, Some(63_000_i64)), (62, Some(62_000))].as_slice(),
            ),
            (
                "SELECT timestamp, number FROM filed WHERE timestamp > '1970-01-01T00:00:19Z' \
                 AND timestamp < '1970-01-01T00:00:22Z' ORDER BY number",
                [(20_u32, Some(20_000_i64)), (21, Some(21_000))].as_slice(),
            ),
        ] {
            let rows = collect(&context, sql).await;
            let numbers = rows.column_by_name("number").unwrap().as_primitive::<UInt32Type>();
            let times = rows
                .column_by_name("timestamp")
                .unwrap()
                .as_primitive::<TimestampMillisecondType>();
            assert_eq!(
                numbers.values().iter().copied().zip(times.iter()).collect::<Vec<_>>(),
                expected,
                "{sql}"
            );
            let explained = collect(&context, &format!("EXPLAIN ANALYZE {sql}")).await;
            for counter in
                ["header_bytes_scanned", "header_payloads_read", "header_logical_decodes"]
            {
                assert_eq!(counters(&explained, counter), vec![0.0], "{sql} {counter}");
            }
        }
        // reason: a proven time bound is a number bound, so the head at a time needs no time read
        // beyond the search and no filter over the rows.
        let sql = "SELECT max(number) FROM filed WHERE timestamp <= '1970-01-01T00:00:30.500Z'";
        assert_eq!(
            collect(&context, sql).await.column(0).as_primitive::<UInt32Type>().value(0),
            30
        );
        let explained = collect(&context, &format!("EXPLAIN ANALYZE {sql}")).await;
        assert!(!explained.column(1).as_string::<i32>().value(0).contains("FilterExec"));
        assert_eq!(counters(&explained, "header_logical_decodes"), vec![0.0]);
        drop((context, session));
        // reason: every statement above checked the times in memory. The record is the closing
        // worker's, whose step after a commit extends it through the finalized head.
        assert_eq!(store.block_time_order().unwrap(), BlockTimeOrder::Verified(0));
        assert_eq!(record_times(&store), BlockTimeOrder::Verified(79));
        // reason: blocks finalized after that step lie above the record, so a statement checks
        // them in memory: its bound stays a number bound and the record does not move.
        for point in 80..states.len() {
            append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
        }
        let later = tests::session(&store, 64 << 20).await;
        let later_context = tests::context(&later);
        register(&later_context, &later, "blocks", 0..=83);
        let sql = "SELECT max(number) FROM blocks WHERE timestamp <= '1970-01-01T00:01:21.500Z'";
        for _ in 0..2 {
            assert_eq!(
                collect(&later_context, sql).await.column(0).as_primitive::<UInt32Type>().value(0),
                81
            );
            let explained = collect(&later_context, &format!("EXPLAIN ANALYZE {sql}")).await;
            assert!(!explained.column(1).as_string::<i32>().value(0).contains("FilterExec"));
            assert_eq!(counters(&explained, "header_logical_decodes"), vec![0.0]);
            assert_eq!(store.block_time_order().unwrap(), BlockTimeOrder::Verified(79));
        }
        // reason: a store opened with its record behind its head catches up at the worker's
        // first step.
        drop((later_context, later, store));
        let reopened = tests::reopen(directory.path(), &document);
        assert_eq!(reopened.block_time_order().unwrap(), BlockTimeOrder::Verified(79));
        assert_eq!(record_times(&reopened), BlockTimeOrder::Verified(83));
    }
    // reason: state kept from block 4093 proves no order from block 1, so the number bound
    // alone narrows the read and no check is recorded.
    let states = states(7);
    let (_directory, store, headers, mut authority, _document) =
        setup(&states, json!({}), extension, 4093);
    for point in 1..states.len() {
        append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
    }
    let session = tests::session(&store, 64 << 20).await;
    let context = tests::context(&session);
    register(&context, &session, "blocks", 4093..=4099);
    assert_eq!(
        bounded(&context, "blocks", "number >= 4094 AND timestamp >= '1970-01-01T00:00:03Z'")
            .await
            .0,
        [4096, 4097, 4098, 4099]
    );
    assert_eq!(record_times(&store), BlockTimeOrder::Verified(0));
}

/// `blocks` and `runtime_history` read the statement's one code capture, which its status reads
/// too, rather than capturing code history again for themselves.
#[tokio::test]
async fn statement_captures_code_history_once() {
    let old = code(Vec::new());
    let mut next = old.clone();
    next.extend([0, 2, 1, b'x']);
    let states = [
        BTreeMap::from([(CODE.to_vec(), old.clone())]),
        BTreeMap::from([(CODE.to_vec(), next.clone())]),
        BTreeMap::from([(CODE.to_vec(), next)]),
    ];
    let (_directory, store, headers, mut authority, _document) =
        setup(&states, json!({}), json!({}), 0);
    for point in 1..states.len() {
        append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
    }
    let session = tests::session(&store, 64 << 20).await;
    for sql in [
        "SELECT number, state_code_hash, execution_code_hash FROM blocks WHERE number = 1",
        "SELECT * FROM runtime_history",
        "SELECT b.number FROM blocks b JOIN runtime_history r ON b.number = r.from_block",
    ] {
        let parsed = crate::session::statement(session.state(), sql).unwrap();
        let references = session.state().resolve_table_references(&parsed).unwrap();
        crate::preparation::tests::CAPTURES.set(0);
        let (statement, _) = crate::tables::Statement::new(
            Arc::clone(session.tables()),
            store.read_view(),
            None,
            session.state(),
            (references, crate::tables::Points::Rows),
            Vec::new(),
            crate::session::planning::Planning::statement(&parsed).unwrap(),
        )
        .unwrap();
        // reason: status reads the statement's capture after planning.
        let _ = statement.preparation().unwrap();
        assert_eq!(crate::preparation::tests::CAPTURES.get(), 1, "{sql}");
    }
}

/// One runtime run spanning several produced batches types every batch's blocks, and the
/// execution run, one block behind it, too.
#[tokio::test]
async fn runtime_runs_span_produced_batches() {
    let code = code(Vec::new());
    let states: Vec<_> = (0..4).map(|_| BTreeMap::from([(CODE.to_vec(), code.clone())])).collect();
    let (_directory, store, headers, mut authority, _document) =
        setup(&states, json!({}), json!({}), 0);
    for point in 1..states.len() {
        append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
    }
    let mut results = Vec::new();
    for batch_size in [1, 8192] {
        let mut session = tests::session(&store, 64 << 20).await;
        let config = session.state().config().clone().with_batch_size(batch_size);
        *session.state_mut().config_mut() = config;
        let context = tests::context(&session);
        register(&context, &session, "blocks", 0..=3);
        let rows = collect(
            &context,
            "SELECT number, state_code_hash, state_code_source, execution_code_hash, execution_code_source FROM blocks ORDER BY number",
        )
        .await;
        let hash = BlakeTwo256::hash(&code);
        let states = rows.column(1).as_fixed_size_binary();
        let executions = rows.column(3).as_fixed_size_binary();
        for row in 0..4 {
            assert_eq!(states.value(row), hash.as_bytes(), "batch {batch_size}");
            assert_eq!(rows.column(2).as_string::<i32>().value(row), "stored");
            if row == 0 {
                assert!(executions.is_null(0), "genesis was not executed");
            } else {
                assert_eq!(executions.value(row), hash.as_bytes(), "batch {batch_size}");
                assert_eq!(rows.column(4).as_string::<i32>().value(row), "stored");
            }
        }
        results.push(rows);
    }
    assert_eq!(results[0], results[1]);
}

#[tokio::test]
async fn one_statement_keeps_body_absence_between_two_scans_and_an_import() {
    let states = vec![BTreeMap::from([(CODE.to_vec(), code(Vec::new()))]); 3];
    let body = vec![OpaqueExtrinsic::from_bytes(&vec![4_u8, 1, 2, 3].encode()).unwrap()];
    let bodies = [Vec::new(), Vec::new(), body.clone()];
    let (_sender_directory, sender, proven, document) =
        closed(states.clone(), bodies.clone(), None, &[], &[]);
    let headers = proven.blocks().iter().map(|(_, head)| head.header().clone()).collect::<Vec<_>>();
    let states = core::iter::once(states[0].clone()).chain(states).collect::<Vec<_>>();
    let bodies = core::iter::once(Vec::new()).chain(bodies).collect::<Vec<_>>();
    let (_receiver_directory, receiver) =
        tests::peer(&document, &headers, &states, &bodies, 3, |_| Pruning::default());
    let session = tests::session(&receiver, 64 << 20).await;
    let body_sql = "SELECT number, body FROM blocks WHERE number=4095";
    let error =
        session.prepare(body_sql, ParamValues::List(Vec::new()), false).await.err().unwrap();
    assert!(shukuzo_core::error::report(&error).contains("block 4095"), "{error}");
    let sql = "SELECT number, header FROM blocks WHERE number=4095 UNION ALL SELECT number, header FROM blocks WHERE number=4095";
    let (logical, _) = session.prepare(sql, ParamValues::List(Vec::new()), false).await.unwrap();
    let physical = session.state().create_physical_plan(&logical).await.unwrap();
    assert_eq!(physical.output_partitioning().partition_count(), 2);
    let first = physical
        .execute(0, session.state().task_ctx())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(first.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert_eq!(first[0].column(1).as_binary::<i32>().value(0), headers[3].encode());
    let captured = receiver
        .history(
            &session.tables().head,
            &[shukuzo_store::import::Requested {
                entries: Some(BTreeSet::from([Entry::Extrinsics])),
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
    let (fresh, _) = session.prepare(body_sql, ParamValues::List(Vec::new()), false).await.unwrap();
    let batches = datafusion::dataframe::DataFrame::new(session.state().clone(), fresh)
        .collect()
        .await
        .unwrap();
    let actual = batches[0].column(1).as_list::<i32>();
    assert!(actual.is_valid(0));
    assert_eq!(actual.value(0).as_binary::<i32>().value(0), body[0].encode());
}

#[tokio::test]
async fn one_statement_keeps_block_revision_between_two_scans_and_closing() {
    let states = vec![BTreeMap::from([(CODE.to_vec(), code(Vec::new()))]); 288];
    let (_directory, store, headers, mut authority, _document) =
        tests::runtimes::setup_with_blocks_per_file(&states, json!({}), json!({}), 0, 288);
    for point in 1..256 {
        append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
    }
    let session = tests::session(&store, 64 << 20).await;
    let sql = "SELECT number, body, justification, state_code_hash, execution_code_hash FROM blocks WHERE number=254 UNION ALL SELECT number, body, justification, state_code_hash, execution_code_hash FROM blocks WHERE number=254";
    let (logical, statement) =
        session.prepare(sql, ParamValues::List(Vec::new()), false).await.unwrap();
    let physical = session.state().create_physical_plan(&logical).await.unwrap();
    assert_eq!(physical.output_partitioning().partition_count(), 2);
    let first = physical
        .execute(0, session.state().task_ctx())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(first.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert!(first[0].column(1).is_valid(0));
    assert!(first[0].column(2).is_null(0));
    let entries = BTreeSet::from([Entry::Extrinsics]);
    let captured = statement.captured();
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
        append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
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

    let (fresh, _) = session
        .prepare(
            "SELECT justification FROM blocks WHERE number=254",
            ParamValues::List(Vec::new()),
            false,
        )
        .await
        .unwrap();
    let fresh = datafusion::dataframe::DataFrame::new(session.state().clone(), fresh)
        .collect()
        .await
        .unwrap();
    assert_eq!(fresh[0].column(0).as_binary::<i32>().value(0), proof);
}

#[tokio::test]
async fn one_statement_keeps_gap_revision_through_file_replacement() {
    use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
    use shukuzo_store::chain::Request;
    use shukuzo_store::finality::WarpSyncFragment;
    use sp_consensus_grandpa::{AuthorityPair, GRANDPA_ENGINE_ID};

    let state = BTreeMap::from([(CODE.to_vec(), code(Vec::new()))]);
    let (_source_directory, source, proven, document) =
        closed(vec![state.clone(); 3], [Vec::new(), Vec::new(), Vec::new()], None, &[], &[]);
    let headers = proven.blocks().iter().map(|(_, head)| head.header().clone()).collect::<Vec<_>>();
    assert_eq!(headers.len(), 4);
    let key = AuthorityPair::from_seed(&[1; 32]);
    let mut document: Value = serde_json::from_slice(&document).unwrap();
    let forks = document["shukuzo"]["hardForks"].as_array_mut().unwrap();
    // reason: block 4094 must acquire its first justification after the statement captures it.
    let _ = forks.remove(2);
    for fork in forks {
        fork["authorities"] = json!([[key.public(), 1]]);
    }
    let chain = Request::new(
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
        Kind::Storage(file::Storage::Snapshot(Entry::Main(Entry::of(CODE).into_owned()))),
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
    for shukuzo_store::testing::KeptFile { kind, from, file: _ } in source.files(None, 4092, 4096).unwrap().into_iter().filter(|shukuzo_store::testing::KeptFile { kind, from: _, file: _ }| matches!(kind, Kind::Chain(file::Chain::Merkle)) || matches!(kind, Kind::Storage(file::Storage::Snapshot(entry)|file::Storage::Changes(entry)) if *entry == Entry::Main(Entry::of(CODE).into_owned()))) {
        let _ = shukuzo_store::close::testing::copy_test(&source, &store, &kind, from, proven.budget().unwrap()).unwrap();
    }
    let session = tests::session(&store, 64 << 20).await;
    let sql = "SELECT number, body, justification FROM blocks WHERE number=4094 UNION ALL SELECT number, body, justification FROM blocks WHERE number=4094";
    let (logical, statement) =
        session.prepare(sql, ParamValues::List(Vec::new()), false).await.unwrap();
    let physical = session.state().create_physical_plan(&logical).await.unwrap();
    assert_eq!(physical.output_partitioning().partition_count(), 2);
    let first = physical
        .execute(0, session.state().task_ctx())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(first.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert!(first[0].column(1).is_valid(0));
    assert!(first[0].column(2).is_null(0));
    let entries = BTreeSet::from([Entry::Extrinsics]);
    let captured = statement.captured();
    let available = captured.rows(&entries, 4094..=4094, None).unwrap();

    assert!(shukuzo_store::testing::close_gap_blocks(&store, 4094..=4095).unwrap());
    let before = store.pin(&Kind::Chain(file::Chain::Block), 4092).unwrap().file();
    assert!(shukuzo_store::testing::close_gap_blocks(&store, 4092..=4095).unwrap());
    let proof = shukuzo_test_support::justification::justification(
        &headers[2],
        core::slice::from_ref(&key),
        2,
        1,
    )
    .encode();
    assert_eq!(
        store
            .settle_justifications(
                4092,
                &headers[..3]
                    .iter()
                    .rev()
                    .map(|header| {
                        let proof = (header.number == 4094)
                            .then(|| Justifications::from((GRANDPA_ENGINE_ID, proof.clone())));
                        (header.hash(), proof)
                    })
                    .collect::<Vec<_>>()
            )
            .unwrap(),
        shukuzo_store::Settlement::Settled(4092),
    );
    assert_ne!(before, store.pin(&Kind::Chain(file::Chain::Block), 4092).unwrap().file());
    let visible = store.availability(4092..=4095).unwrap();
    let required = BTreeSet::from([Entry::Main(Entry::of(CODE).into_owned())]);
    assert_eq!(
        shukuzo_store::availability::require(&visible, &required).unwrap_err().kind(),
        ErrorKind::Unavailable
    );
    // reason: block 4093 keeps its warp fragment's justification, so a second is refused as the
    // SDK refuses one (`sc-client-db` `append_justification`).
    let retired =
        store.append_justification(headers[1].hash(), (GRANDPA_ENGINE_ID, vec![1])).unwrap_err();
    assert!(retired.to_string().contains("Duplicate consensus engine ID"), "{retired}");
    let second = physical
        .execute(1, session.state().task_ctx())
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(second, first);
    assert_eq!(captured.rows(&entries, 4094..=4094, None).unwrap(), available);
    let (fresh, _) = session
        .prepare(
            "SELECT justification FROM blocks WHERE number=4094",
            ParamValues::List(Vec::new()),
            false,
        )
        .await
        .unwrap();
    let fresh = datafusion::dataframe::DataFrame::new(session.state().clone(), fresh)
        .collect()
        .await
        .unwrap();
    assert_eq!(fresh[0].column(0).as_binary::<i32>().value(0), proof);
}

#[tokio::test]
async fn block_gather_emits_oversized_bodies_before_reading_the_range() {
    let body =
        || vec![OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&vec![0; 12 << 20])).unwrap()];
    let (_directory, store, proven, _) = closed(
        vec![BTreeMap::from([(CODE.to_vec(), code(Vec::new()))]); 3],
        [Vec::new(), body(), body()],
        None,
        &[],
        &[],
    );
    let session = Session::new(
        &Head::new(Arc::clone(&store)),
        proven.blocks().last().unwrap().1.clone(),
        64 << 20,
    )
    .await
    .unwrap();
    let context = tests::context(&session);
    register(&context, &session, "blocks", 4093..=4095);
    let batches =
        context.sql("SELECT number, body FROM blocks").await.unwrap().collect().await.unwrap();
    assert_eq!(
        batches
            .iter()
            .map(|batch| batch.column(0).as_primitive::<UInt32Type>().values().to_vec())
            .collect::<Vec<_>>(),
        [vec![4093], vec![4094], vec![4095]]
    );
    let expected = body()[0].encode();
    for (index, batch) in batches.iter().enumerate() {
        let actual = batch.column(1).as_list::<i32>();
        assert!(actual.is_valid(0));
        let values = actual.value(0);
        let values = values.as_binary::<i32>();
        if index == 0 {
            assert!(values.is_empty());
        } else {
            assert_eq!(values.len(), 1);
            assert_eq!(values.value(0), expected);
        }
    }
}
#[tokio::test]
async fn reversed_blocks_keep_runtime_runs_and_limits() {
    let first = metadata_code(
        1,
        1,
        metadata(meta_type::<MultiAddress<AccountId32, u32>>(), Vec::new()).into(),
    );
    let second = metadata_code(
        2,
        1,
        metadata(meta_type::<MultiAddress<AccountId32, u32>>(), Vec::new()).into(),
    );
    let states = [&first, &first, &second, &second]
        .into_iter()
        .map(|code| BTreeMap::from([(CODE.to_vec(), code.clone())]))
        .collect::<Vec<_>>();
    let (_directory, store, headers, mut authority, _document) =
        setup(&states, json!({}), json!({}), 0);
    for point in 1..states.len() {
        append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
    }
    for batch_size in [1, 2] {
        let mut session = tests::session(&store, 64 << 20).await;
        let config = session.state().config().clone().with_batch_size(batch_size);
        *session.state_mut().config_mut() = config;
        let context = tests::context(&session);
        register(&context, &session, "blocks", 0..=3);
        let columns = "number, header, body, timestamp, state_code_hash, state_code_source, execution_code_hash, execution_code_source";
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
            "ORDER BY number DESC",
            "ORDER BY number DESC LIMIT 20",
            "WHERE number BETWEEN 1 AND 2 ORDER BY number DESC LIMIT 2",
            "WHERE CAST(number AS BIGINT) = 1 ORDER BY number DESC LIMIT 2",
            "WHERE number > 4294967295 ORDER BY number DESC LIMIT 2",
            "WHERE number < 0 ORDER BY number DESC LIMIT 2",
            "WHERE number = 1 OR number = 2 ORDER BY number DESC LIMIT 2",
            "WHERE CAST(number AS DOUBLE) > 0.5 ORDER BY number DESC LIMIT 2",
            "ORDER BY number DESC LIMIT 1",
            "ORDER BY number DESC LIMIT 2 OFFSET 1",
            "ORDER BY number ASC LIMIT 2 OFFSET 1",
            "ORDER BY number DESC, timestamp LIMIT 2",
            "ORDER BY number ASC, header DESC LIMIT 3 OFFSET 1",
        ] {
            let query =
                context.sql(&format!("SELECT {columns} FROM blocks {suffix}")).await.unwrap();
            let plan = query.clone().create_physical_plan().await.unwrap();
            let text =
                datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
            // reason: a later key stays sorted above the scan, which stops at its first key.
            if suffix.contains(',') {
                assert!(text.contains("sort_prefix=[number@0"), "{text}");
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
                    "SELECT number FROM (SELECT number FROM blocks ORDER BY number {inner} {limit}) ORDER BY number {outer}"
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
    let states = vec![BTreeMap::from([(CODE.to_vec(), code(Vec::new()))]); 5];
    let body =
        || vec![OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&vec![0; 12 << 20])).unwrap()];
    let bodies = core::iter::once(Vec::new()).chain((0..4).map(|_| body())).collect::<Vec<_>>();
    let headers = shukuzo_test_support::history::headers(
        0,
        H256::zero(),
        states.iter().zip(&bodies).map(|(state, body)| {
            (
                LayoutV1::<BlakeTwo256>::trie_root(state),
                BlakeTwo256::ordered_trie_root(
                    body.iter().map(Encode::encode).collect(),
                    StateVersion::V1,
                ),
            )
        }),
    );
    let forks = headers
        .iter()
        .enumerate()
        .map(|(index, header)| spec::fork(index as u64, (header.hash(), header.number)))
        .collect::<Vec<_>>();
    let document =
        serde_json::to_vec(&spec::document("generated", states[0].clone(), &forks)).unwrap();
    let (_directory, store) =
        tests::peer(&document, &headers, &states, &bodies, 0, |_| Pruning::default());
    let session = tests::session(&store, 64 << 20).await;
    let context = tests::context(&session);
    register(&context, &session, "blocks", 1..=4);
    let expected = bodies[1][0].encode();
    for reverse in [false, true] {
        let direction = if reverse { "DESC" } else { "ASC" };
        let frame = context
            .sql(&format!("SELECT number, body FROM blocks ORDER BY number {direction}"))
            .await
            .unwrap();
        let batches = frame.collect().await.unwrap();
        let mut numbers = (1_u32..=4).map(|number| vec![number]).collect::<Vec<_>>();
        if reverse {
            numbers.reverse();
        }
        assert_eq!(
            batches
                .iter()
                .map(|batch| batch.column(0).as_primitive::<UInt32Type>().values().to_vec())
                .collect::<Vec<_>>(),
            numbers,
        );
        for batch in batches {
            let actual = batch.column(1).as_list::<i32>();
            assert!(actual.is_valid(0));
            let values = actual.value(0);
            let values = values.as_binary::<i32>();
            assert_eq!(values.len(), 1);
            assert_eq!(values.value(0), expected);
        }
    }
}

#[tokio::test]
async fn code_hashes_follow_three_runtimes_both_ways() {
    let codes = [1, 2, 3].map(|spec| {
        metadata_code(
            spec,
            1,
            metadata(meta_type::<MultiAddress<AccountId32, u32>>(), Vec::new()).into(),
        )
    });
    let states =
        [0, 0, 1, 1, 2, 2].map(|code| BTreeMap::from([(CODE.to_vec(), codes[code].clone())]));
    let (_directory, store, headers, mut authority, _document) =
        setup(&states, json!({}), json!({}), 0);
    for point in 1..states.len() {
        append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
    }
    let stored = |block: usize| Some(BlakeTwo256::hash(&states[block][CODE]).0);
    let hashes = |column: &ArrayRef| {
        let column = column.as_fixed_size_binary();
        (0..column.len())
            .map(|row| {
                column.is_valid(row).then(|| <[u8; 32]>::try_from(column.value(row)).unwrap())
            })
            .collect::<Vec<_>>()
    };
    for batch_size in [1, 2, 4] {
        let mut session = tests::session(&store, 64 << 20).await;
        let config = session.state().config().clone().with_batch_size(batch_size);
        *session.state_mut().config_mut() = config;
        let context = tests::context(&session);
        register(&context, &session, "blocks", 0..=5);
        for direction in ["ASC", "DESC"] {
            let mut blocks = (0..states.len()).collect::<Vec<_>>();
            if direction == "DESC" {
                blocks.reverse();
            }
            let rows = collect(
                &context,
                &format!(
                    "SELECT number, stored_code_hash, state_code_hash, execution_code_hash FROM blocks ORDER BY number {direction}"
                ),
            )
            .await;
            let actual = (
                rows.column(0).as_primitive::<UInt32Type>().values().to_vec(),
                hashes(rows.column(1)),
                hashes(rows.column(2)),
                hashes(rows.column(3)),
            );
            let expected = (
                blocks.iter().map(|block| u32::try_from(*block).unwrap()).collect::<Vec<_>>(),
                blocks.iter().map(|block| stored(*block)).collect::<Vec<_>>(),
                blocks.iter().map(|block| stored(*block)).collect::<Vec<_>>(),
                blocks
                    .iter()
                    .map(|block| block.checked_sub(1).and_then(stored))
                    .collect::<Vec<_>>(),
            );
            assert_eq!(actual, expected, "batch size {batch_size}, {direction}");
        }
    }
}

fn register(context: &SessionContext, session: &Session, name: &str, blocks: RangeInclusive<u32>) {
    let prepared = tests::prepared(&session.tables().store, &session.tables().head);
    let control = StatementControl::new(None);
    let table = block::table(&prepared, blocks, &control).unwrap();
    let _ = context.register_table(name, Arc::new(table)).unwrap();
}

/// The step the node's closing worker takes after a commit, and the record it leaves.
fn record_times(store: &Arc<Store>) -> BlockTimeOrder {
    crate::record_finalized_order(store).unwrap();
    store.block_time_order().unwrap()
}

#[tokio::test]
async fn temporal_timestamp_comes_from_the_executing_declaration() {
    let (old, _, key) = timestamp_code(meta_type::<u64>());
    let new = code(Vec::new());
    let mut states = [10_u64, 20, 30]
        .map(|time| BTreeMap::from([(Vec::from(CODE), new.clone()), (key.clone(), time.encode())]));
    assert!(states[0].insert(Vec::from(CODE), old).is_some());
    let (_directory, store, headers, mut authority, _document) =
        setup(&states, json!({}), json!({}), 0);
    for point in 1..states.len() {
        append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
    }
    let mut session = tests::session(&store, 64 << 20).await;
    let rows =
        tests::rows(&mut session, "SELECT number, timestamp FROM blocks ORDER BY number").await;
    assert_eq!(rows.column(1).null_count(), 2);
    let expected =
        DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, Some(Arc::from("UTC")));
    assert_eq!(rows.column(1).data_type(), &expected);
    assert_eq!(rows.column(1).as_primitive::<TimestampMillisecondType>().value(1), 20);
}

/// The order ends before a block whose runtime declares no time: the record stops there, and a
/// time selects no block.
#[tokio::test]
async fn temporal_order_ends_before_a_block_without_a_time() {
    let (first, _, key) = timestamp_code(meta_type::<u64>());
    let untimed = metadata(meta_type::<MultiAddress<AccountId32, u32>>(), Vec::new());
    let second = metadata_code(1, 1, untimed.into());
    let mut states = [10_u64, 20, 30].map(|time| {
        BTreeMap::from([(Vec::from(CODE), second.clone()), (key.clone(), time.encode())])
    });
    assert!(states[0].insert(Vec::from(CODE), first).is_some());
    let (_directory, store, headers, mut authority, _document) =
        setup(&states, json!({}), json!({}), 0);
    for point in 1..states.len() {
        append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
    }
    assert_eq!(record_times(&store), BlockTimeOrder::Verified(1));
    let session = tests::session(&store, 64 << 20).await;
    let sql = "SELECT block FROM Ledger.Events TIMESTAMP AS OF '1970-01-01T00:00:00.020Z'";
    let error = Box::pin(session.execute(sql, ParamValues::List(Vec::new()))).await.err().unwrap();
    let report = shukuzo_core::error::report(&error);
    assert!(report.contains("block times require a timestamp at block 2"), "{report}");
    assert_eq!(record_times(&store), BlockTimeOrder::Verified(1));
}

#[tokio::test]
async fn temporal_version_keeps_the_certified_prefix_after_reopen() {
    let (runtime, _, key) = timestamp_code(meta_type::<u64>());
    let states = [10_u64, 20, 30, 29, 40].map(|time| {
        BTreeMap::from([(Vec::from(CODE), runtime.clone()), (key.clone(), time.encode())])
    });
    let (directory, store, headers, mut authority, document) =
        setup(&states, json!({}), json!({}), 0);
    for point in 1..=2 {
        append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
    }
    let head = Arc::new(Head::new(Arc::clone(&store)));
    let sql = "SELECT value FROM Timestamp.Now TIMESTAMP AS OF '1970-01-01T01:00:00.029999+01:00'";
    for query in
        [sql, "SELECT value FROM Timestamp.Now TIMESTAMP AS OF TIMESTAMP '1970-01-01 00:00:00.020'"]
    {
        let mut session = head.session(None, 64 << 20).await.unwrap().unwrap();
        let rows = tests::rows(&mut session, query).await;
        assert_eq!(rows.column(0).as_primitive::<arrow::datatypes::UInt64Type>().values(), &[20]);
    }
    let session = head.session(None, 64 << 20).await.unwrap().unwrap();
    timestamp_parameters(&session).await;
    for (time, expected) in [
        ("'1970-01-01T00:00:00.019Z'", "at or after block 1"),
        ("'1970-01-01T00:00:00.030Z'", "before the session block 2"),
        ("'1970-01-01T00:00:00.020'", "RFC 3339 literal with an offset"),
        ("now()", "RFC 3339 literal with an offset"),
    ] {
        let query = format!("SELECT value FROM Timestamp.Now TIMESTAMP AS OF {time}");
        let error =
            session.prepare(&query, ParamValues::List(Vec::new()), false).await.err().unwrap();
        assert!(shukuzo_core::error::report(&error).contains(expected), "{query}: {error}");
    }
    drop(session);
    assert_eq!(store.block_time_order().unwrap(), BlockTimeOrder::Verified(0));
    assert_eq!(record_times(&store), BlockTimeOrder::Verified(2));
    for point in 3..states.len() {
        append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
    }
    let newest = head.session(None, 64 << 20).await.unwrap().unwrap();
    let error = Box::pin(newest.execute(sql, ParamValues::List(Vec::new()))).await.err().unwrap();
    assert!(shukuzo_core::error::report(&error).contains("blocks 2 and 3"), "{error}");
    assert_eq!(record_times(&store), BlockTimeOrder::FirstBad(3));
    drop((head, store));
    let reopened = tests::reopen(directory.path(), &document);
    assert_eq!(reopened.block_time_order().unwrap(), BlockTimeOrder::FirstBad(3));
    let reopened_head = Head::new(reopened);
    let at = sp_runtime::generic::BlockId::Number(2);
    let mut pinned = reopened_head.session(Some(&at), 64 << 20).await.unwrap().unwrap();
    let fixed_rows = tests::rows(&mut pinned, sql).await;
    assert_eq!(fixed_rows.column(0).as_primitive::<arrow::datatypes::UInt64Type>().values(), &[20]);
    let mut current = reopened_head.session(None, 64 << 20).await.unwrap().unwrap();
    let versioned =
        tests::rows(&mut current, "SELECT value FROM Timestamp.Now VERSION AS OF 3").await;
    assert_eq!(versioned.column(0).as_primitive::<arrow::datatypes::UInt64Type>().values(), &[29]);
}

#[tokio::test]
async fn a_date_is_its_first_instant_in_utc() {
    const DAY: u64 = 86_400_000;
    let (runtime, _, key) = timestamp_code(meta_type::<u64>());
    let states = [DAY - 2, DAY - 1, DAY, DAY + 1].map(|time| {
        BTreeMap::from([(Vec::from(CODE), runtime.clone()), (key.clone(), time.encode())])
    });
    let (_directory, store, headers, mut authority, _) = setup(&states, json!({}), json!({}), 0);
    for point in 1..states.len() {
        append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
    }
    let head = Head::new(Arc::clone(&store));
    for (time, expected) in [
        ("'1970-01-01T23:59:59.999Z'", DAY - 1),
        ("'1970-01-02'", DAY),
        ("'1970-01-02T00:00:00Z'", DAY),
    ] {
        let mut session = head.session(None, 64 << 20).await.unwrap().unwrap();
        let query = format!("SELECT value FROM Timestamp.Now TIMESTAMP AS OF {time}");
        let rows = tests::rows(&mut session, &query).await;
        assert_eq!(
            rows.column(0).as_primitive::<arrow::datatypes::UInt64Type>().values(),
            &[expected],
            "{time}"
        );
    }
}

#[derive(Clone, Copy)]
enum TimeOrder {
    Increasing,
    Reversed,
}

impl TimeOrder {
    const fn opposite(self) -> Self {
        match self {
            Self::Increasing => Self::Reversed,
            Self::Reversed => Self::Increasing,
        }
    }
}

#[tokio::test]
async fn temporal_override_rechecks_a_previously_verified_prefix() {
    timestamp_override_order(TimeOrder::Increasing).await;
}

#[tokio::test]
async fn temporal_override_rechecks_a_previously_refused_prefix() {
    timestamp_override_order(TimeOrder::Reversed).await;
}

async fn timestamp_override_order(initial: TimeOrder) {
    let changed = initial.opposite();
    let (directory, document, alternative) = timestamp_override_history(initial);
    let (fresh, fresh_document, _) = timestamp_override_history(initial);
    let baseline = tests::reopen(directory.path(), &document);
    check_timestamp_version(&baseline, initial).await;
    let (old, new) = match initial {
        TimeOrder::Increasing => (BlockTimeOrder::Verified(4), BlockTimeOrder::FirstBad(3)),
        TimeOrder::Reversed => (BlockTimeOrder::FirstBad(3), BlockTimeOrder::Verified(4)),
    };
    assert_eq!(record_times(&baseline), old);
    drop(baseline);

    let clean =
        tests::reopen_overriding(fresh.path(), &fresh_document, 32, vec![alternative.clone()]);
    assert_eq!(clean.block_time_order().unwrap(), BlockTimeOrder::Verified(0));
    check_timestamp_version(&clean, changed).await;
    assert_eq!(record_times(&clean), new);

    let reopened =
        tests::reopen_overriding(directory.path(), &document, 32, vec![alternative.clone()]);
    check_timestamp_version(&reopened, changed).await;
    assert_eq!(record_times(&reopened), new);
    drop(reopened);
    let identical = tests::reopen_overriding(directory.path(), &document, 32, vec![alternative]);
    assert_eq!(identical.block_time_order().unwrap(), new);
    check_timestamp_version(&identical, changed).await;
}

fn timestamp_override_history(order: TimeOrder) -> (Scratch, Vec<u8>, Vec<u8>) {
    let (runtime, _, key) = timestamp_code(meta_type::<u64>());
    let (alternative, _, other) = timestamp_code_with_prefix(&meta_type::<u64>(), "Alternative");
    let ordered = [10_u64, 20, 30, 40, 50];
    let reversed = [10_u64, 20, 40, 30, 50];
    let (original, overridden) = match order {
        TimeOrder::Increasing => (ordered, reversed),
        TimeOrder::Reversed => (reversed, ordered),
    };
    let states: Vec<_> = original
        .into_iter()
        .zip(overridden)
        .map(|(original, overridden)| {
            BTreeMap::from([
                (Vec::from(CODE), runtime.clone()),
                (key.clone(), original.encode()),
                (other.clone(), overridden.encode()),
            ])
        })
        .collect();
    let (directory, store, headers, mut authority, document) =
        setup(&states, json!({}), json!({}), 0);
    for point in 1..states.len() {
        append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
    }
    drop(store);
    (directory, document, alternative)
}

async fn check_timestamp_version(store: &Arc<Store>, order: TimeOrder) {
    let mut session = tests::session(store, 64 << 20).await;
    let sql = "SELECT value FROM Timestamp.Now TIMESTAMP AS OF '1970-01-01T00:00:00.025Z'";
    if matches!(order, TimeOrder::Reversed) {
        let result = Box::pin(session.execute(sql, ParamValues::List(Vec::new()))).await;
        let error = result.err().expect("an interior reversal must refuse timestamp selection");
        let report = shukuzo_core::error::report(&error);
        assert!(report.contains("blocks 2 and 3 are out of order"), "{report}");
    } else {
        let rows = tests::rows(&mut session, sql).await;
        assert_eq!(rows.schema().field(0).data_type(), &DataType::UInt64);
        assert_eq!(rows.column(0).as_primitive::<arrow::datatypes::UInt64Type>().values(), &[20]);
    }
}

#[tokio::test]
async fn temporal_discards_existing_height_only_order() {
    let (directory, document, _) = timestamp_override_history(TimeOrder::Reversed);
    {
        let database = redb::Database::open(directory.path().join("store.redb")).unwrap();
        let write = database.begin_write().unwrap();
        let _ = write
            .open_table(redb::TableDefinition::<u8, u32>::new("metadata"))
            .unwrap()
            .insert(16, 4)
            .unwrap();
        write.commit().unwrap();
    }
    let store = tests::reopen(directory.path(), &document);
    check_timestamp_version(&store, TimeOrder::Reversed).await;
    assert_eq!(record_times(&store), BlockTimeOrder::FirstBad(3));
}

async fn timestamp_parameters(session: &Session) {
    let at_parameter = "SELECT value FROM Timestamp.Now TIMESTAMP AS OF $1";
    for value in [
        datafusion::common::ScalarValue::Utf8(Some(String::from("1970-01-01T00:00:00.020Z"))),
        datafusion::common::ScalarValue::TimestampMillisecond(Some(20), Some(Arc::from("UTC"))),
    ] {
        let (logical, _) = session
            .prepare(
                at_parameter,
                ParamValues::List(vec![datafusion::common::metadata::ScalarAndMetadata::from(
                    value,
                )]),
                false,
            )
            .await
            .unwrap();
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
    let sql = "SELECT count(*) FROM blocks LIMIT 0";
    let error = session.prepare(sql, ParamValues::List(Vec::new()), false).await.err().unwrap();
    assert!(
        shukuzo_core::error::report(&error).contains("no header is kept at block 1"),
        "{error}"
    );
    let rows = tests::rows(
        &mut session,
        "WITH held AS (SELECT number AS height FROM blocks) SELECT height FROM held WHERE height BETWEEN 4093 AND 4094 ORDER BY height",
    )
    .await;
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[4093, 4094]);
}

#[tokio::test]
async fn temporal_timestamp_coverage_is_checked_before_limit_zero() {
    let (runtime, _, key) = timestamp_code(meta_type::<String>());
    let state = BTreeMap::from([
        (Vec::from(CODE), runtime),
        (key, String::from("not a timestamp").encode()),
    ]);
    let (_directory, store, headers, mut authority, _document) =
        setup(&[state.clone(), state.clone()], json!({}), json!({}), 0);
    append(&store, &mut authority, &headers[1], &state, &state);
    let mut session = tests::session(&store, 64 << 20).await;
    let rows = tests::rows(&mut session, "SELECT number FROM blocks WHERE number = 1").await;
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[1]);
    let sql = "SELECT timestamp FROM blocks WHERE number = 1 LIMIT 0";
    let error = session
        .stream(sql, ParamValues::List(Vec::new()))
        .await
        .err()
        .expect("the timestamp declaration is invalid before output admission");
    let message = shukuzo_core::error::report(&error);
    assert!(message.contains("timestamp") && message.contains("block 1"), "{message}");
}
