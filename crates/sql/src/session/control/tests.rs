mod corpus;

use crate::session::Head;
use crate::session::control::StatementControl;
use arrow::array::{ArrayRef, AsArray as _, RecordBatch, UInt32Array};
use arrow::datatypes::{DataType, Int64Type};
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use datafusion::common::config::ConfigOptions;
use datafusion::common::{ParamValues, Result};
use datafusion::execution::context::SessionConfig;
use datafusion::execution::memory_pool::{
    GreedyMemoryPool, MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{
    ColumnarValue, LogicalPlan, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility, create_udf,
};
use datafusion::optimizer::analyzer::{Analyzer, AnalyzerRule};
use futures::{StreamExt as _, TryStreamExt as _};
use parking_lot::Mutex;
use std::sync::Arc;
use tokio::sync::Semaphore;

#[tokio::test]
async fn cancelled_statements_reach_no_provider_or_analyzer() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let head = Head::new(store);
    for schema in [false, true] {
        for sql in ["SELECT * FROM missing_relation", "EXPLAIN SELECT * FROM missing_relation"] {
            let control = StatementControl::new(None);
            control.cancel();
            let session =
                head.session(None, 64 << 20).await.unwrap().unwrap().with_control(control);
            let parameters = ParamValues::List(Vec::new());
            let error = if schema {
                session.schema(sql, parameters).await.err().unwrap()
            } else {
                session.stream(sql, parameters).await.err().unwrap()
            };
            assert!(format!("{error}").contains("SQL statement cancelled"), "{error}");
        }
    }
}

#[derive(Debug)]
struct ParkPlanning {
    started: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    released: Mutex<std::sync::mpsc::Receiver<()>>,
    pool: Arc<dyn MemoryPool>,
}

#[derive(Debug)]
struct CompletingPool {
    inner: GreedyMemoryPool,
    gate: Mutex<Option<(tokio::sync::oneshot::Sender<()>, std::sync::mpsc::Receiver<()>)>>,
}

impl core::fmt::Display for CompletingPool {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        core::fmt::Display::fmt(&self.inner, f)
    }
}

impl MemoryPool for CompletingPool {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.inner.grow(reservation, additional);
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        let gate = self.gate.lock().take();
        if let Some((entered, released)) = gate {
            entered.send(()).unwrap();
            released.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        self.inner.shrink(reservation, shrink);
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        self.inner.try_grow(reservation, additional)
    }

    fn reserved(&self) -> usize {
        self.inner.reserved()
    }

    fn memory_limit(&self) -> MemoryLimit {
        self.inner.memory_limit()
    }
}

#[tokio::test]
async fn planning_completion_follows_reservation_and_receipt_release() {
    let (entered, finishing) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::sync_channel(1);
    let memory: Arc<dyn MemoryPool> = Arc::new(CompletingPool {
        inner: GreedyMemoryPool::new(1),
        gate: Mutex::new(Some((entered, released))),
    });
    let reservation = MemoryConsumer::new("planning completion").register(&memory);
    reservation.try_grow(1).unwrap();
    let process = Arc::new(Semaphore::new(1));
    let connection = Arc::new(Semaphore::new(1));
    let control = StatementControl::new(Some((Arc::clone(&process), Arc::clone(&connection))));
    let request =
        tokio::spawn(crate::session::control::run(None, control, Vec::new(), reservation, || {
            Ok(7)
        }));
    finishing.await.unwrap();
    tokio::task::yield_now().await;
    let reported = request.is_finished();
    let held = (process.available_permits(), connection.available_permits(), memory.reserved());
    release.send(()).unwrap();
    assert_eq!(request.await.unwrap().unwrap(), 7);
    assert!(!reported, "planning returned while reservation cleanup was still running");
    assert_eq!(held, (0, 0, 1));
    assert_eq!(process.available_permits(), 1);
    assert_eq!(connection.available_permits(), 1);
    assert_eq!(memory.reserved(), 0);
}

impl AnalyzerRule for ParkPlanning {
    fn name(&self) -> &str {
        "park_planning"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        if let Some(started) = self.started.lock().take() {
            let memory = MemoryConsumer::new("parked planning").register(&self.pool);
            memory.try_grow(1)?;
            started.send(()).unwrap();
            self.released.lock().recv_timeout(Duration::from_secs(5)).unwrap();
        }
        Ok(plan)
    }
}

#[tokio::test]
async fn cancelled_planning_keeps_capacity_until_its_worker_ends() {
    for abort in [false, true] {
        let (_scratch, store, _, _) = crate::history::tests::store(0, None);
        let (started, running) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::sync_channel(1);
        let memory: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64 << 20));
        let mut head = Head::new(store);
        head.template.analyzer().get_or_insert_with(Analyzer::new).rules.push(Arc::new(
            ParkPlanning {
                started: Mutex::new(Some(started)),
                released: Mutex::new(released),
                pool: Arc::clone(&memory),
            },
        ));
        let process = Arc::new(Semaphore::new(1));
        let connection = Arc::new(Semaphore::new(1));
        let control = StatementControl::new(Some((Arc::clone(&process), Arc::clone(&connection))));
        let declared = head.declared(None, Vec::new()).await.unwrap().unwrap();
        let session = head
            .served(&declared, Arc::clone(&memory), Vec::new())
            .unwrap()
            .with_control(Arc::clone(&control));
        let request =
            tokio::spawn(
                async move { session.stream("SELECT 7", ParamValues::List(Vec::new())).await },
            );
        running.await.unwrap();
        if abort {
            request.abort();
            assert!(request.await.err().unwrap().is_cancelled());
        } else {
            control.cancel();
            let error = request.await.unwrap().err().unwrap();
            assert!(format!("{error}").contains("SQL statement cancelled"), "{error}");
        }
        assert_eq!(process.available_permits(), 0);
        assert_eq!(connection.available_permits(), 0);
        assert!(memory.reserved() > 0);
        release.send(()).unwrap();
        let returned = process.acquire().await.unwrap();
        drop(returned);
        assert_eq!(connection.available_permits(), 1);
        assert_eq!(memory.reserved(), 0);
    }
}

#[tokio::test]
async fn cancelled_native_work_keeps_its_statement_permit() {
    let process = Arc::new(Semaphore::new(1));
    let connection = Arc::new(Semaphore::new(1));
    let control = StatementControl::new(Some((Arc::clone(&process), Arc::clone(&connection))));
    let permit = Arc::new(control.acquire().await.unwrap().unwrap());
    let context =
        Arc::new(TaskContext::default().with_session_config(
            SessionConfig::new().with_extension(control).with_extension(permit),
        ));
    let column: ArrayRef = Arc::new(UInt32Array::from(vec![7]));
    let batch = RecordBatch::try_from_iter([("value", column)]).unwrap();
    let (started, running) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::sync_channel(1);
    let mut stream = crate::table::stream("native read", batch.schema(), context, move |_, _| {
        started.send(()).unwrap();
        released.recv_timeout(Duration::from_secs(5)).unwrap();
        Ok(core::iter::once(Ok(batch)))
    });
    let request = tokio::spawn(async move { stream.next().await });
    running.await.unwrap();
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());
    assert_eq!(process.available_permits(), 0);
    assert_eq!(connection.available_permits(), 0);
    release.send(()).unwrap();
    let returned = process.acquire().await.unwrap();
    drop(returned);
    assert_eq!(connection.available_permits(), 1);
}

#[tokio::test]
async fn a_stream_holds_serving_capacity_between_batches() {
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let head = Head::new(store);
    let process = Arc::new(Semaphore::new(1));
    let connection = Arc::new(Semaphore::new(1));
    let control = StatementControl::new(Some((Arc::clone(&process), Arc::clone(&connection))));
    let session = head.session(None, 64 << 20).await.unwrap().unwrap().with_control(control);
    let mut stream = session.stream("SELECT 7", ParamValues::List(Vec::new())).await.unwrap();
    let batch = stream.next().await.unwrap().unwrap();
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(process.available_permits(), 0);
    assert_eq!(connection.available_permits(), 0);
    assert!(stream.next().await.is_none());
    drop(stream);
    assert_eq!(process.available_permits(), 1);
    assert_eq!(connection.available_permits(), 1);
}

#[tokio::test]
async fn admitted_partitions_and_aggregates_preserve_answers() {
    let (_scratch, store) = crate::history::tests::genesis_store(16);
    let process = Arc::new(Semaphore::new(1));
    let connection = Arc::new(Semaphore::new(1));
    let calls = Arc::new(AtomicUsize::new(0));
    let unguarded = Arc::new(AtomicUsize::new(0));
    let mut head = Head::new(store);
    let count = Arc::clone(&calls);
    let missed = Arc::clone(&unguarded);
    let shared = Arc::clone(&process);
    let client = Arc::clone(&connection);
    head.template.scalar_functions().get_or_insert_default().push(Arc::new(create_udf(
        "observe_number",
        vec![DataType::UInt32],
        DataType::UInt32,
        Volatility::Volatile,
        Arc::new(move |arguments| {
            let _ = count.fetch_add(1, Ordering::SeqCst);
            if shared.available_permits() != 0 || client.available_permits() != 0 {
                let _ = missed.fetch_add(1, Ordering::SeqCst);
            }
            Ok(arguments[0].clone())
        }),
    )));
    let copied = head
        .session(None, 64 << 20)
        .await
        .unwrap()
        .unwrap()
        .stream("SELECT number FROM blocks", ParamValues::List(Vec::new()))
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let context = datafusion::prelude::SessionContext::new();
    let _ = context
        .register_batch(
            "blocks",
            arrow::compute::concat_batches(&copied[0].schema(), &copied).unwrap(),
        )
        .unwrap();
    context.register_udf(create_udf(
        "observe_number",
        vec![DataType::UInt32],
        DataType::UInt32,
        Volatility::Volatile,
        Arc::new(|arguments| Ok(arguments[0].clone())),
    ));
    for sql in [
        "SELECT observe_number(number) AS value FROM blocks UNION ALL SELECT observe_number(number) AS value FROM blocks ORDER BY value",
        "SELECT sum(observe_number(number)) AS total FROM blocks",
        "SELECT observe_number(a.number) AS value FROM blocks a JOIN blocks b ON a.number = b.number ORDER BY value",
    ] {
        let oracle = sql.replace(
            "sum(observe_number(number))",
            "sum(CAST(observe_number(number) AS DECIMAL(28, 0)))",
        );
        let expected = context.sql(&oracle).await.unwrap().collect().await.unwrap();
        let control = StatementControl::new(Some((Arc::clone(&process), Arc::clone(&connection))));
        let session = head.session(None, 64 << 20).await.unwrap().unwrap().with_control(control);
        let before = calls.load(Ordering::SeqCst);
        let stream = session.stream(sql, ParamValues::List(Vec::new())).await.unwrap();
        let actual = collect(stream).await;
        let expected = arrow::compute::concat_batches(&expected[0].schema(), &expected).unwrap();
        let actual = arrow::compute::concat_batches(&actual[0].schema(), &actual).unwrap();
        assert_eq!(actual.schema().fields(), expected.schema().fields(), "{sql}");
        assert_eq!(actual.columns(), expected.columns(), "{sql}");
        assert!(calls.load(Ordering::SeqCst) > before, "{sql}");
        assert_eq!(unguarded.load(Ordering::SeqCst), 0, "{sql}");
        assert_eq!(process.available_permits(), 1);
        assert_eq!(connection.available_permits(), 1);
    }
}

async fn collect(stream: SendableRecordBatchStream) -> Vec<RecordBatch> {
    tokio::time::timeout(Duration::from_secs(5), stream.try_collect()).await.unwrap().unwrap()
}

#[derive(Default)]
struct Load {
    running: Mutex<Running>,
    changed: parking_lot::Condvar,
}

#[derive(Default)]
struct Running {
    released: bool,
    active: usize,
    peak: usize,
}

fn measured(load: Arc<Load>, entered: tokio::sync::mpsc::Sender<()>) -> ScalarUDF {
    create_udf(
        "measured",
        vec![DataType::Int64],
        DataType::Int64,
        Volatility::Volatile,
        Arc::new(move |arguments| {
            let mut running = load.running.lock();
            running.active += 1;
            running.peak = running.peak.max(running.active);
            entered.try_send(()).unwrap();
            let _ = load.changed.wait_while_for(
                &mut running,
                |state| !state.released,
                Duration::from_secs(10),
            );
            running.active -= 1;
            Ok(arguments[0].clone())
        }),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_statements_respect_capacity_and_keep_their_answers() {
    const STATEMENTS: usize = 12;
    const CAPACITY: usize = 2;
    let (_scratch, store, _, _) = crate::history::tests::store(0, None);
    let process = Arc::new(Semaphore::new(CAPACITY));
    let connection = Arc::new(Semaphore::new(CAPACITY));
    let load = Arc::new(Load::default());
    let (entered, mut arriving) = tokio::sync::mpsc::channel(STATEMENTS);
    let mut head = Head::new(store);
    head.template
        .scalar_functions()
        .get_or_insert_default()
        .push(Arc::new(measured(Arc::clone(&load), entered)));
    let declared = head.declared(None, Vec::new()).await.unwrap().unwrap();
    let mut tasks = Vec::with_capacity(STATEMENTS);
    let limit = 16_usize << 20;
    for statement in 0..STATEMENTS {
        let pool = Arc::new(datafusion::execution::memory_pool::PeakRecordingPool::new(Arc::new(
            GreedyMemoryPool::new(limit),
        )));
        let memory = Arc::clone(&pool);
        let control = StatementControl::new(Some((Arc::clone(&process), Arc::clone(&connection))));
        let session = head.served(&declared, memory, Vec::new()).unwrap().with_control(control);
        tasks.push(tokio::spawn(async move {
            let sql = format!("SELECT measured({statement})");
            let mut rows = session.stream(&sql, ParamValues::List(Vec::new())).await.unwrap();
            let batch = rows.try_next().await.unwrap().unwrap();
            assert_eq!(
                batch.column(0).as_primitive::<Int64Type>().value(0),
                i64::try_from(statement).unwrap()
            );
            assert!(rows.try_next().await.unwrap().is_none());
            drop(rows);
            assert!(pool.peak_reserved() <= limit, "{sql}");
            assert_eq!(pool.reserved(), 0, "{sql}");
        }));
    }
    let simultaneous = tokio::time::timeout(Duration::from_secs(10), async {
        for _ in 0..CAPACITY {
            assert!(arriving.recv().await.is_some());
        }
        (process.available_permits(), connection.available_permits())
    })
    .await;
    load.running.lock().released = true;
    let _ = load.changed.notify_all();
    assert_eq!(simultaneous.unwrap(), (0, 0));
    for task in tasks {
        task.await.unwrap();
    }
    let running = load.running.lock();
    assert_eq!(running.peak, CAPACITY);
    assert_eq!(running.active, 0);
    assert_eq!(process.available_permits(), CAPACITY);
    assert_eq!(connection.available_permits(), CAPACITY);
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct PanicsTyping(Signature);

impl ScalarUDFImpl for PanicsTyping {
    fn name(&self) -> &str {
        "panics_typing"
    }

    fn signature(&self) -> &Signature {
        &self.0
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        panic!("typed")
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        panic!("typed")
    }
}

/// Registers `panics_typing`, whose typing panics, and `panics`, whose call panics.
fn panicking(head: &mut Head) {
    let functions = head.template.scalar_functions().get_or_insert_default();
    functions.push(Arc::new(ScalarUDF::new_from_impl(PanicsTyping(Signature::any(
        1,
        Volatility::Volatile,
    )))));
    functions.push(Arc::new(create_udf(
        "panics",
        vec![DataType::Int64],
        DataType::Int64,
        Volatility::Volatile,
        Arc::new(|_: &[ColumnarValue]| -> Result<ColumnarValue> { panic!("invoked") }),
    )));
}

/// A panic in a statement's planning or in its rows ends that statement with an error, the rows
/// end after it, and the statement's serving permits return. `DECIMAL(5,-2)` panics in
/// `DataFusion` 55's simplifier (`casts.rs:268`).
#[tokio::test]
async fn a_panic_ends_its_statement_with_an_error() {
    let (_scratch, store) = crate::history::tests::genesis_store(0);
    let mut head = Head::new(store);
    panicking(&mut head);
    let process = Arc::new(Semaphore::new(1));
    let connection = Arc::new(Semaphore::new(1));
    let serving = || Some((Arc::clone(&process), Arc::clone(&connection)));
    for (sql, message) in [
        ("SELECT CAST(number AS DECIMAL(5,-2)) = 100 FROM blocks", "the statement panicked: "),
        ("SELECT panics_typing(7)", "the statement panicked: typed"),
    ] {
        let session = head.session(None, 64 << 20).await.unwrap().unwrap();
        let error = session
            .with_control(StatementControl::new(serving()))
            .stream(sql, ParamValues::List(Vec::new()))
            .await
            .err()
            .unwrap();
        assert!(format!("{error}").contains(message), "{sql}: {error}");
        assert_eq!((process.available_permits(), connection.available_permits()), (1, 1));
    }
    let session = head.session(None, 64 << 20).await.unwrap().unwrap();
    let mut rows = session
        .with_control(StatementControl::new(serving()))
        .stream("SELECT panics(7)", ParamValues::List(Vec::new()))
        .await
        .unwrap();
    let error = rows.next().await.unwrap().unwrap_err();
    assert!(format!("{error}").contains("the statement panicked: invoked"), "{error}");
    assert!(rows.next().await.is_none());
    drop(rows);
    assert_eq!((process.available_permits(), connection.available_permits()), (1, 1));
}
