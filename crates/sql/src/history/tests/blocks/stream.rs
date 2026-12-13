use core::sync::atomic::{AtomicUsize, Ordering};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use arrow::array::{Array as _, AsArray as _, UInt32Array};
use arrow::datatypes::UInt32Type;
use datafusion::common::Result;
use datafusion::execution::context::SessionContext;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool, MemoryReservation};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::session_state::SessionStateBuilder;
use futures::TryStreamExt as _;
use serde_json::json;

use crate::history::tests::{self, runtimes};
use crate::{block, table};

const BATCH: u32 = 128;
const BATCHES: u32 = 3;
const LAST: u32 = BATCHES * BATCH;
#[derive(Debug)]
struct Pool {
    inner: GreedyMemoryPool,
    batches: AtomicUsize,
    bytes: AtomicUsize,
    active: AtomicUsize,
}

impl Pool {
    fn new(bytes: usize) -> Self {
        Self {
            inner: GreedyMemoryPool::new(bytes),
            batches: AtomicUsize::new(0),
            bytes: AtomicUsize::new(0),
            active: AtomicUsize::new(0),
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
    let states =
        vec![
            BTreeMap::from([(sp_storage::well_known_keys::CODE.to_vec(), tests::code(Vec::new()))]);
            LAST as usize + 1
        ];
    let (_directory, store, headers, mut authority, _document) =
        runtimes::setup_with_blocks_per_file(&states, json!({}), json!({}), 0, 2048);
    for index in 1..states.len() {
        runtimes::append(
            &store,
            &mut authority,
            &headers[index],
            &states[index - 1],
            &states[index],
        );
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
        .register_table("blocks", Arc::new(block::table(&prepared, 1..=LAST).unwrap()))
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn header_scans_grow_per_batch_and_file() {
    let states =
        vec![
            BTreeMap::from([(sp_storage::well_known_keys::CODE.to_vec(), tests::code(Vec::new()))]);
            160
        ];
    let (_directory, store, headers, mut authority, _document) =
        runtimes::setup_with_blocks_per_file(&states, json!({}), json!({}), 0, 32);
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
    let scanned = 32..=127;
    assert!(*store.unclosed().unwrap().unwrap().start() > *scanned.end());
    let session = tests::session(&store, 64 << 20).await;
    let shared: Arc<dyn MemoryPool> = Arc::new(Pool::new(64 << 20));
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
            .with_config(session.state().config().clone().with_batch_size(32))
            .with_runtime_env(
                RuntimeEnvBuilder::new().with_memory_pool(shared).build_arc().unwrap(),
            )
            .build(),
    );
    let blocks = block::table(&prepared, scanned).unwrap();
    let _ = context.register_table("blocks", Arc::new(blocks)).unwrap();
    let batches =
        context.sql("SELECT number, header FROM blocks").await.unwrap().collect().await.unwrap();
    assert_eq!(batches.len(), 3);
    for (index, batch) in batches.iter().enumerate() {
        let first = 32 * (1 + index as u32);
        assert_eq!(
            batch.column(0).as_primitive::<UInt32Type>().values(),
            &(first..first + 32).collect::<Vec<_>>()
        );
    }
}
