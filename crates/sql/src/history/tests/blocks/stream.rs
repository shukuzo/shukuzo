use crate::history::tests;
use crate::history::tests::runtimes::{append, setup};
use crate::history::tests::{blocks, code};
use crate::session::control::StatementControl;
use crate::session::{Head, Session};
use crate::{block, table};
use arrow::array::{Array as _, AsArray as _, UInt32Array};
use arrow::datatypes::{TimestampMillisecondType, UInt32Type};
use core::ops::RangeInclusive;
use core::sync::atomic::{AtomicUsize, Ordering};
use datafusion::common::Result;
use datafusion::execution::context::SessionContext;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool, MemoryReservation};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::session_state::SessionStateBuilder;
use futures::TryStreamExt as _;
use parity_scale_codec::Encode;
use scale_info::meta_type;
use serde_json::json;
use sp_storage::well_known_keys::CODE;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

#[derive(Debug)]
struct Pool {
    inner: GreedyMemoryPool,
    batches: AtomicUsize,
    bytes: AtomicUsize,
    active: AtomicUsize,
    /// The growths each consumer asked for, by its name.
    grows: parking_lot::Mutex<BTreeMap<String, usize>>,
}

impl Pool {
    fn new(bytes: usize) -> Self {
        Self {
            inner: GreedyMemoryPool::new(bytes),
            batches: AtomicUsize::new(0),
            bytes: AtomicUsize::new(0),
            active: AtomicUsize::new(0),
            grows: parking_lot::Mutex::new(BTreeMap::new()),
        }
    }
}

impl fmt::Display for Pool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.inner, f)
    }
}

impl MemoryPool for Pool {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn register(&self, consumer: &datafusion::execution::memory_pool::MemoryConsumer) {
        self.inner.register(consumer);
        if consumer.name() == "block" {
            let _ = self.active.fetch_add(1, Ordering::Release);
        }
    }
    fn unregister(&self, consumer: &datafusion::execution::memory_pool::MemoryConsumer) {
        self.inner.unregister(consumer);
        if consumer.name() == "block" {
            let _ = self.active.fetch_sub(1, Ordering::Release);
        }
    }
    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional);
    }
    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.inner.shrink(reservation, shrink);
    }
    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        *self.grows.lock().entry(reservation.consumer().name().to_owned()).or_insert(0) += 1;
        self.inner.try_grow(reservation, additional)?;
        if reservation.consumer().name() == "block" {
            let _ = self.batches.fetch_add(1, Ordering::Relaxed);
            let _ = self.bytes.fetch_add(additional, Ordering::Relaxed);
        }
        Ok(())
    }
    fn reserved(&self) -> usize {
        self.inner.reserved()
    }
    fn memory_limit(&self) -> datafusion::execution::memory_pool::MemoryLimit {
        self.inner.memory_limit()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn block_limit_completes_with_bounded_batches() {
    // reason: one batch more than the consumer's and the in-flight one together, so the scan
    // releases a batch before it constructs the next.
    const BATCH: u32 = 128;
    const BATCHES: u32 = 3;
    const LAST: u32 = BATCHES * BATCH;
    let states = vec![BTreeMap::from([(CODE.to_vec(), code(Vec::new()))]); LAST as usize + 1];
    let (_directory, store, headers, mut authority, _document) =
        tests::runtimes::setup_with_blocks_per_file(&states, json!({}), json!({}), 0, 2048);
    for index in 1..states.len() {
        append(&store, &mut authority, &headers[index], &states[index - 1], &states[index]);
    }
    let session = tests::session(&store, 64 << 20).await;
    let prepared = tests::prepared(&store, &session.tables().head);
    let config = session.state().config().clone().with_batch_size(BATCH as usize);
    let batch_bytes = UInt32Array::from(vec![0_u32; config.batch_size()]).get_array_memory_size();
    // reason: the numbers read no header, so construction holds one batch; emission holds the
    // producer batch plus the product's in-flight reservation until the consumer releases it.
    let bound = batch_bytes + table::tests::IN_FLIGHT_BATCHES * batch_bytes;
    let pool = Arc::new(Pool::new(bound));
    let context = SessionContext::new_with_state(
        SessionStateBuilder::new_from_existing(tests::context(&session).state())
            .with_config(config)
            .with_runtime_env(
                RuntimeEnvBuilder::new().with_memory_pool(pool.clone()).build_arc().unwrap(),
            )
            .build(),
    );
    let _ = context
        .register_table(
            "blocks",
            Arc::new(
                block::table(&prepared, 1..=LAST, &Arc::new(StatementControl::default())).unwrap(),
            ),
        )
        .unwrap();
    let rows =
        context.sql("SELECT number FROM blocks LIMIT 1").await.unwrap().collect().await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].num_rows(), 1);
    assert_eq!(rows[0].column(0).as_primitive::<UInt32Type>().value(0), 1);
    assert!(pool.reserved() > 0);
    drop(rows);
    tokio::time::timeout(core::time::Duration::from_secs(5), async {
        while pool.active.load(Ordering::Acquire) != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(pool.batches.load(Ordering::Relaxed), 1);
    assert_eq!(
        pool.bytes.load(Ordering::Relaxed),
        UInt32Array::from(vec![1_u32]).get_array_memory_size()
    );
    pool.batches.store(0, Ordering::Relaxed);
    pool.bytes.store(0, Ordering::Relaxed);
    let mut stream =
        context.sql("SELECT number FROM blocks").await.unwrap().execute_stream().await.unwrap();
    let mut numbers = Vec::new();
    let mut batches = 0;
    while let Some(batch) = stream.try_next().await.unwrap() {
        batches += 1;
        numbers.extend_from_slice(batch.column(0).as_primitive::<UInt32Type>().values());
    }
    drop(stream);
    assert_eq!(batches, BATCHES);
    assert_eq!(numbers, (1..=LAST).collect::<Vec<_>>());
    assert_eq!(pool.batches.load(Ordering::Relaxed), BATCHES as usize);
    assert_eq!(pool.reserved(), 0);
    for (bytes, sql) in [
        (
            UInt32Array::from(vec![1_u32]).get_array_memory_size() - 1,
            "SELECT number FROM blocks LIMIT 1",
        ),
        (bound - 1, "SELECT number FROM blocks"),
    ] {
        let refused = Arc::new(Pool::new(bytes));
        let small = SessionContext::new_with_state(
            SessionStateBuilder::new_from_existing(context.state())
                .with_runtime_env(
                    RuntimeEnvBuilder::new().with_memory_pool(refused.clone()).build_arc().unwrap(),
                )
                .build(),
        );
        let error = small.sql(sql).await.unwrap().collect().await.unwrap_err();
        assert!(matches!(error, datafusion::common::DataFusionError::ResourcesExhausted(_)));
        tokio::time::timeout(core::time::Duration::from_secs(5), async {
            while refused.active.load(Ordering::Acquire) != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(refused.reserved(), 0);
        assert_eq!(refused.batches.load(Ordering::Relaxed), 0);
    }
}

/// A header scan over Block files admits its rows' bytes once per batch and opens each file
/// once per batch that reads it: neither its reservation nor its store reads grow per header.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn header_scans_grow_per_batch_and_file() {
    const FILE: u32 = 32;
    const FILES: u32 = 3;
    let states =
        vec![BTreeMap::from([(CODE.to_vec(), code(Vec::new()))]); ((FILES + 2) * FILE) as usize];
    let (_directory, store, headers, mut authority, _document) =
        tests::runtimes::setup_with_blocks_per_file(&states, json!({}), json!({}), 0, FILE);
    for index in 1..states.len() {
        append(&store, &mut authority, &headers[index], &states[index - 1], &states[index]);
    }
    let scanned = FILE..=(FILES + 1) * FILE - 1;
    assert!(*store.unclosed().unwrap().unwrap().start() > *scanned.end());
    let session = tests::session(&store, 64 << 20).await;
    let pool = Arc::new(Pool::new(64 << 20));
    let shared: Arc<dyn MemoryPool> = pool.clone();
    let head = &session.tables().head;
    let prepared = Arc::new(
        crate::preparation::Preparation::new(
            &store,
            head,
            0..=head.header().number,
            Some(crate::history::query(&shared).unwrap()),
        )
        .unwrap(),
    );
    let context = SessionContext::new_with_state(
        SessionStateBuilder::new_from_existing(tests::context(&session).state())
            .with_config(session.state().config().clone().with_batch_size(FILE as usize))
            .with_runtime_env(
                RuntimeEnvBuilder::new().with_memory_pool(shared).build_arc().unwrap(),
            )
            .build(),
    );
    let blocks =
        block::table(&prepared, scanned.clone(), &Arc::new(StatementControl::default())).unwrap();
    let _ = context.register_table("blocks", Arc::new(blocks)).unwrap();
    pool.grows.lock().clear();
    let batches =
        context.sql("SELECT number, header FROM blocks").await.unwrap().collect().await.unwrap();
    let numbers = batches
        .iter()
        .flat_map(|batch| batch.column(0).as_primitive::<UInt32Type>().values().to_vec())
        .collect::<Vec<_>>();
    assert_eq!((batches.len(), numbers), (FILES as usize, scanned.collect::<Vec<_>>()));
    let grows = pool.grows.lock();
    assert_eq!(grows["store reads"], FILES as usize, "one workspace per Block file: {grows:?}");
    // reason: a batch grows the producer for its slots, its rows' bytes and its output; the scan
    // once for its header queue and once for the slots of the call that finds the headers ended.
    assert_eq!(grows["blocks producer"], 3 * FILES as usize + 2, "{grows:?}");
}

#[tokio::test]
async fn block_chunks_preserve_bodies_and_timestamps() {
    for typed in [false, true] {
        let (_directory, store, proven, bodies) = blocks::closed_bodies(typed, [17]);
        let session = Session::new(
            &Head::new(Arc::clone(&store)),
            proven.blocks().last().unwrap().clone(),
            64 << 20,
        )
        .unwrap();
        let context = SessionContext::new_with_state(
            SessionStateBuilder::new_from_existing(tests::context(&session).state())
                .with_config(session.state().config().clone().with_batch_size(1))
                .build(),
        );
        blocks::register(&context, &session, "blocks", 4093..=4095);
        let batches =
            context.sql("SELECT number, body FROM blocks").await.unwrap().collect().await.unwrap();
        assert_eq!(batches.len(), 3);
        for (index, batch) in batches.iter().enumerate() {
            assert_eq!(batch.num_rows(), 1);
            assert_eq!(batch.column(0).as_primitive::<UInt32Type>().value(0), 4093 + index as u32);
            let actual = batch.column(1).as_list::<i32>();
            // reason: 4093 is the first history point, whose empty body is kept.
            assert!(actual.is_valid(0));
            assert_eq!(
                actual
                    .value(0)
                    .as_binary::<i32>()
                    .iter()
                    .map(|value| value.unwrap().to_vec())
                    .collect::<Vec<_>>(),
                bodies[index].iter().map(Encode::encode).collect::<Vec<_>>()
            );
        }
        let head = &session.tables().head;
        let captured = session.tables().store.blocks(head, 4093..=4095, None).unwrap();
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
    }
    let (runtime, extension, key) = blocks::timestamp_code(meta_type::<u64>());
    let times = [10_u64, 20, 5];
    let states = times
        .iter()
        .map(|time| {
            BTreeMap::from([(CODE.to_vec(), runtime.clone()), (key.clone(), time.encode())])
        })
        .collect::<Vec<_>>();
    let (_directory, store, headers, mut authority, _document) =
        setup(&states, json!({}), extension, 4093);
    assert_eq!(tests::close(&store), Some(4093..=4093));
    for index in 1..states.len() {
        append(&store, &mut authority, &headers[index], &states[index - 1], &states[index]);
    }
    assert_eq!(tests::close(&store), Some(4094..=4095));
    let session = tests::session(&store, 64 << 20).await;
    let context = SessionContext::new_with_state(
        SessionStateBuilder::new_from_existing(tests::context(&session).state())
            .with_config(session.state().config().clone().with_batch_size(1))
            .build(),
    );
    blocks::register(&context, &session, "blocks", 4093..=4095);
    let batches =
        context.sql("SELECT number, timestamp FROM blocks").await.unwrap().collect().await.unwrap();
    assert_eq!(batches.len(), 3);
    for (index, batch) in batches.iter().enumerate() {
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(batch.column(0).as_primitive::<UInt32Type>().value(0), 4093 + index as u32);
        assert_eq!(
            batch.column(1).as_primitive::<TimestampMillisecondType>().value(0),
            i64::try_from(times[index]).unwrap()
        );
    }
    let captured =
        session.tables().store.blocks(&session.tables().head, 4093..=4095, None).unwrap();
    // reason: a timestamp request names kept states, so one past them is refused.
    let error = captured
        .timestamps_for_key(
            &store.chain().extension().timestamp().unwrap().0,
            4095..=4096,
            &mut shukuzo_core::memory::Charge::default(),
        )
        .unwrap_err();
    assert!(
        matches!(error, shukuzo_store::StoreError::MissingHistory { block: 4096 }),
        "{error:?}"
    );
}
