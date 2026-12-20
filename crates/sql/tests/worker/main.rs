use core::time::Duration;
use std::io;
use std::os::unix::process::ExitStatusExt as _;
use std::path::Path;
use std::process::ExitCode;
use std::sync::{Arc, Mutex};

use arrow::array::{Int32Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::ipc::writer::IpcWriteOptions;
use arrow_flight::decode::{DecodedPayload, FlightDataDecoder};
use arrow_flight::encode::{DictionaryHandling, FlightDataEncoderBuilder};
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::flight_service_server::{FlightService as _, FlightServiceServer};
use arrow_flight::sql::{
    ActionCreatePreparedStatementRequest, Command, CommandPreparedStatementQuery,
    CommandStatementQuery, DoPutPreparedStatementResult, ProstMessageExt as _,
};
use arrow_flight::{Action, FlightData, FlightDescriptor};
use datafusion::common::ScalarValue;
use futures::{StreamExt as _, TryStreamExt as _};
use prost::Message as _;
use shukuzo_allocator::Allocator;
use shukuzo_core::block::Header;
use shukuzo_core::merkle::StorageBytes;
use shukuzo_sql::boundary::ReadGate;
use shukuzo_sql::flight::{self, DeclarationKey, Metrics, Server};
use shukuzo_store::Store;
use shukuzo_store::pruning::Pruning;
use shukuzo_test_support::spec;
use shukuzo_workers::pool::{self, Limits, Started, Supervisor};
use substrate_prometheus_endpoint::Registry;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tonic::{Code, Request, Status};

#[global_allocator]
static ALLOCATOR: Allocator = Allocator;

#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<u8>>>);

impl io::Write for Capture {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Capture {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }
}

#[expect(
    clippy::print_stderr,
    clippy::print_stdout,
    reason = "custom test harness reports pass/fail on standard streams"
)]
fn main() -> ExitCode {
    #[expect(
        clippy::disallowed_methods,
        reason = "the inherited control socket selects the zygote role before runtime startup"
    )]
    if std::env::var_os(shukuzo_workers::zygote::SOCKET).is_some() {
        return match shukuzo_workers::zygote::run(
            shukuzo_sql::worker::load,
            shukuzo_sql::worker::serve,
        ) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("worker zygote failed: {error}");
                ExitCode::FAILURE
            }
        };
    }

    let runtime =
        tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    runtime.block_on(async {
        flight_service_end_to_end().await;
        read_only_wording_and_decimal_division().await;
        stack_positive_controls().await;
        result_message_above_max_result_bytes_refused().await;
        if cfg!(target_os = "linux") {
            allocation_refusal_carries_four_exact_figures().await;
        }
    });
    println!("shukuzo-sql worker integration tests: ok");
    ExitCode::SUCCESS
}

fn chain(
    hard_forks: &[sc_consensus_grandpa::AuthoritySetHardFork<shukuzo_core::block::Block>],
) -> shukuzo_store::chain::Request {
    shukuzo_store::chain::Request::try_new(
        &spec::small(hard_forks),
        &shukuzo_test_support::runtime::isolated_executor(),
        core::num::NonZeroU32::new(32),
        None,
    )
    .unwrap()
    .0
}

fn top() -> std::collections::BTreeMap<Vec<u8>, Vec<u8>> {
    let input = chain(&[spec::small_genesis()]);
    shukuzo_store::chain::Request::try_new(
        &spec::small(&[spec::small_genesis()]),
        input.executor(),
        core::num::NonZeroU32::new(32),
        None,
    )
    .unwrap()
    .1
    .top
}

fn make_store(path: &Path) -> (Arc<Store>, [Header; 2]) {
    let input = chain(&[spec::small_genesis()]);
    let first = Header {
        number: 100,
        parent_hash: sp_core::H256::zero(),
        state_root: input.genesis().state_root,
        extrinsics_root: input.genesis().extrinsics_root,
        digest: Default::default(),
    };
    let second = shukuzo_test_support::history::child(&first, first.state_root);
    let forks: Vec<_> = [&first, &second]
        .into_iter()
        .enumerate()
        .map(|(set_id, header)| spec::fork(set_id as u64, (header.hash(), header.number)))
        .collect();
    let store = shukuzo_store::testing::open(
        path,
        chain(&forks),
        Some(Pruning::default()),
        shukuzo_store::sync::testing::observed,
    );
    (store, [first, second])
}

fn bootstrap(store: &Store, head: &shukuzo_store::finality::Finalized) {
    let top = top();
    let rows = top.iter().map(|(key, value)| shukuzo_store::Row {
        child: None,
        key: key.clone(),
        value: StorageBytes { hashed: value.len() >= 33, bytes: value.clone() },
    });
    shukuzo_store::testing::bootstrap(store, rows, head);
}

struct WorkerBackend {
    store: Arc<Store>,
    pool: pool::Pool<DeclarationKey>,
    reads: ReadGate,
    blocking: tokio::runtime::Handle,
}

fn worker_ending_status(
    ending: Option<&pool::Ending>,
    stack_bytes: Option<usize>,
    metrics: Option<&Metrics>,
) -> Status {
    let Some(pool::Ending { status, refusal, preempted }) = ending else {
        return flight::stopped_status();
    };
    if *preempted {
        return flight::preempted_status(refusal.as_ref());
    }
    if let Some(code) = status.code() {
        return flight::exited_status(code, refusal.as_ref(), stack_bytes, metrics);
    }
    match status.signal() {
        Some(signal) => flight::signaled_status(signal),
        None => flight::stopped_status(),
    }
}

impl WorkerBackend {
    async fn capture(
        &self,
        at: Option<&flight::BlockTarget>,
        socket: &Arc<pool::Request>,
    ) -> Result<shukuzo_sql::boundary::Publication, Status> {
        let store = Arc::clone(&self.store);
        let reads = self.reads.clone();
        let target = at.copied();
        let forms = shukuzo_sql::boundary::forms_for(&store, socket, pool::Request::socket);
        let captured = self
            .blocking
            .spawn_blocking(move || {
                shukuzo_sql::boundary::Publication::capture(
                    store.read_view(),
                    target.as_ref(),
                    forms,
                    reads,
                )
            })
            .await
            .map_err(|error| Status::internal(format!("{error}")))?
            .map_err(flight::failure_status)?;
        captured.ok_or_else(|| Status::failed_precondition("store has no committed finalized head"))
    }
}

impl flight::StatementBackend for WorkerBackend {
    fn run_single_with_head(
        &self,
        at: Option<&flight::BlockTarget>,
        task: shukuzo_sql::boundary::Task,
        metrics: Option<Arc<Metrics>>,
    ) -> flight::SingleFuture {
        let backend = Self {
            store: Arc::clone(&self.store),
            pool: self.pool.clone(),
            reads: self.reads.clone(),
            blocking: self.blocking.clone(),
        };
        let at = at.copied();
        Box::pin(async move {
            let Some(call) = backend.pool.acquire().await else {
                return Err(Status::unavailable("query worker pool is closed"));
            };
            let publication = backend.capture(at.as_ref(), &call.request).await?;
            let (_, head) = publication.head();
            let (client_end, server_end) = std::os::unix::net::UnixStream::pair()
                .map_err(|error| Status::internal(format!("{error}")))?;
            let worker_sock = Arc::clone(&call.request);
            drop(backend.blocking.spawn_blocking(move || {
                let (Ok(()) | Err(_)) = shukuzo_sql::boundary::serve_flight_call(
                    worker_sock,
                    pool::Request::socket,
                    &Arc::new(server_end),
                    None,
                    publication,
                );
            }));
            let answer = backend
                .blocking
                .spawn_blocking(move || {
                    let mut wire = shukuzo_sql::boundary::FlightWire::new(client_end);
                    wire.send_task(&task)?;
                    wire.next_answer()
                })
                .await
                .map_err(|error| Status::internal(format!("{error}")))?;
            match answer {
                Ok(Some(shukuzo_sql::boundary::AnswerFrame::End(
                    shukuzo_sql::boundary::Terminal::Refusal { code, message },
                ))) => Err(Status::new(Code::from_i32(code), message)),
                Ok(Some(shukuzo_sql::boundary::AnswerFrame::End(terminal))) => Ok((terminal, head)),
                Ok(Some(shukuzo_sql::boundary::AnswerFrame::FlightData(_))) => {
                    Err(Status::internal("unexpected FlightData frame on metadata call"))
                }
                Ok(None) | Err(shukuzo_sql::boundary::Failure::Closed) => {
                    let ending = call.status.await.ok();
                    Err(worker_ending_status(
                        ending.as_ref(),
                        backend.pool.stack_bytes(),
                        metrics.as_deref(),
                    ))
                }
                Err(error) => Err(flight::failure_status(error)),
            }
        })
    }

    fn execute(
        &self,
        at: Option<&flight::BlockTarget>,
        query: shukuzo_sql::boundary::QueryPayload,
        metrics: Option<Arc<Metrics>>,
        timers: (Option<flight::HistogramTimer>, Option<flight::HistogramTimer>),
    ) -> flight::DataStream {
        let backend = Self {
            store: Arc::clone(&self.store),
            pool: self.pool.clone(),
            reads: self.reads.clone(),
            blocking: self.blocking.clone(),
        };
        let at = at.copied();
        let stream = futures::stream::once(async move {
            let Some(call) = backend.pool.acquire().await else {
                return Err(Status::unavailable("query worker pool is closed"));
            };
            let publication = backend.capture(at.as_ref(), &call.request).await?;
            let (client_end, server_end) = std::os::unix::net::UnixStream::pair()
                .map_err(|error| Status::internal(format!("{error}")))?;
            let server_arc = Arc::new(server_end);
            let cancel_arc = Arc::clone(&server_arc);
            let worker_sock = Arc::clone(&call.request);
            drop(backend.blocking.spawn_blocking(move || {
                let (Ok(()) | Err(_)) = shukuzo_sql::boundary::serve_flight_call(
                    worker_sock,
                    pool::Request::socket,
                    &server_arc,
                    None,
                    publication,
                );
            }));
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            let task = shukuzo_sql::boundary::Task::Execute { query };
            drop(backend.blocking.spawn_blocking(move || {
                let mut wire = shukuzo_sql::boundary::FlightWire::new(client_end);
                if let Err(error) = wire.send_task(&task) {
                    let _ = tx.blocking_send(Err(error));
                    return;
                }
                loop {
                    match wire.next_answer() {
                        Ok(Some(frame)) => {
                            let is_data =
                                matches!(frame, shukuzo_sql::boundary::AnswerFrame::FlightData(_));
                            let end = matches!(frame, shukuzo_sql::boundary::AnswerFrame::End(_));
                            if tx.blocking_send(Ok(frame)).is_err()
                                || (is_data && wire.ack_frame().is_err())
                                || end
                            {
                                break;
                            }
                        }
                        Ok(None) => break,
                        Err(error) => {
                            let _ = tx.blocking_send(Err(error));
                            break;
                        }
                    }
                }
            }));
            let stack_bytes = backend.pool.stack_bytes();
            let state = (rx, Some(call), cancel_arc, stack_bytes, metrics, timers, false);
            Ok::<_, Status>(futures::stream::unfold(
                state,
                async |(mut rx, mut call, cancel_arc, stack_bytes, metrics, timers, done)| {
                    if done {
                        let _ = cancel_arc.shutdown(std::net::Shutdown::Both);
                        return None;
                    }
                    match rx.recv().await {
                        Some(Ok(shukuzo_sql::boundary::AnswerFrame::FlightData(frame))) => {
                            match frame.into_flight_data() {
                                Ok(data) => Some((
                                    Ok(*data),
                                    (rx, call, cancel_arc, stack_bytes, metrics, timers, false),
                                )),
                                Err(error) => Some((
                                    Err(flight::failure_status(error)),
                                    (rx, call, cancel_arc, stack_bytes, metrics, timers, true),
                                )),
                            }
                        }
                        Some(Ok(shukuzo_sql::boundary::AnswerFrame::End(
                            shukuzo_sql::boundary::Terminal::Cost { blocks, bytes, peak },
                        ))) => Some((
                            Err(flight::trailers_status(blocks, bytes, peak)),
                            (rx, call, cancel_arc, stack_bytes, metrics, timers, true),
                        )),
                        Some(Ok(shukuzo_sql::boundary::AnswerFrame::End(
                            shukuzo_sql::boundary::Terminal::Done,
                        ))) => None,
                        Some(Ok(shukuzo_sql::boundary::AnswerFrame::End(
                            shukuzo_sql::boundary::Terminal::Refusal { code, message },
                        ))) => Some((
                            Err(Status::new(Code::from_i32(code), message)),
                            (rx, call, cancel_arc, stack_bytes, metrics, timers, true),
                        )),
                        Some(Ok(shukuzo_sql::boundary::AnswerFrame::End(_))) => Some((
                            Err(Status::internal("unexpected terminal frame on DoGet")),
                            (rx, call, cancel_arc, stack_bytes, metrics, timers, true),
                        )),
                        Some(Err(shukuzo_sql::boundary::Failure::Closed)) | None => {
                            let ending = match call.take() {
                                Some(active) => active.status.await.ok(),
                                None => None,
                            };
                            let status = worker_ending_status(
                                ending.as_ref(),
                                stack_bytes,
                                metrics.as_deref(),
                            );
                            Some((
                                Err(status),
                                (rx, call, cancel_arc, stack_bytes, metrics, timers, true),
                            ))
                        }
                        Some(Err(error)) => Some((
                            Err(flight::failure_status(error)),
                            (rx, call, cancel_arc, stack_bytes, metrics, timers, true),
                        )),
                    }
                },
            ))
        })
        .try_flatten();
        Box::pin(stream)
    }
}

struct RunningServer {
    server: Server,
    started: Started,
    registry: Registry,
    journal: Capture,
    task: tokio::task::JoinHandle<()>,
}

impl RunningServer {
    async fn start(store: Arc<Store>, query_memory: usize, stack_bytes: usize) -> Self {
        let registry = Registry::new();
        let metrics = Metrics::register(&registry).unwrap();
        let cpus = core::num::NonZeroUsize::new(2).unwrap();
        let reads = ReadGate::new(cpus);
        let blocking = tokio::runtime::Handle::current();
        let limits = Limits {
            query_memory,
            query_bytes: flight::QUERY_BYTES,
            stack_bytes,
            call_bytes: shukuzo_sql::boundary::CALL_BYTES,
            cpus,
            pre_fork: 2,
        };
        let key: DeclarationKey = flight::declaration_key(&store).unwrap();
        let (pool, supervisor): (_, Supervisor<DeclarationKey>) =
            pool::channel(&limits, key).unwrap();
        let loader =
            flight::DeclarationLoader::new(Arc::clone(&store), reads.clone(), blocking.clone());
        let (started, running) = supervisor.start(|key| loader.load(key)).await.unwrap();
        let journal = Capture::default();
        let mut sink = journal.clone();
        let task = tokio::spawn(async move {
            let _ = running.run(|key| loader.load(key), |_| {}, &mut sink).await;
        });
        let server = Server::from_backend(
            Arc::new(WorkerBackend { store, pool, reads, blocking }),
            Some(metrics),
        );
        Self { server, started, registry, journal, task }
    }

    async fn shutdown(self) {
        drop(self.server);
        let _ = self.task.await;
    }

    fn stack_refusals(&self) -> u64 {
        self.registry
            .gather()
            .into_iter()
            .find(|family| family.get_name() == "shukuzo_sql_stack_refusals_total")
            .map_or(0, |family| family.get_metric()[0].get_counter().get_value() as u64)
    }
}

fn sql_descriptor(sql: &str) -> Request<FlightDescriptor> {
    Request::new(FlightDescriptor::new_cmd(
        CommandStatementQuery { query: String::from(sql), transaction_id: None }
            .as_any()
            .encode_to_vec(),
    ))
}

async fn run_sql(server: &Server, sql: &str) -> Result<(Vec<RecordBatch>, String), Status> {
    let info = server.get_flight_info(sql_descriptor(sql)).await?.into_inner();
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let data = server.do_get(Request::new(ticket)).await?.into_inner();
    let mut decoder = FlightDataDecoder::new(data.map_err(Into::into));
    let mut batches = Vec::new();
    let status = loop {
        match decoder.try_next().await {
            Ok(Some(message)) => {
                if let DecodedPayload::RecordBatch(batch) = message.payload {
                    batches.push(batch);
                }
            }
            Ok(None) => panic!("expected cost trailer"),
            Err(error) => break Status::from(error),
        }
    };
    if status.code() != Code::Ok {
        return Err(status);
    }
    let cost = flight::cost_line(Some(status.metadata())).unwrap();
    Ok((batches, cost))
}

async fn flight_service_end_to_end() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, [first, second]) = make_store(directory.path());
    let mut authorities = store.authority_set();
    let head_100 = authorities.advance(&[first], None).unwrap().unwrap();
    bootstrap(&store, &head_100);
    let running = RunningServer::start(Arc::clone(&store), 2 << 30, flight::STACK_BYTES).await;

    // Basic query + cost trailer + peak measurement.
    let (batches, cost) =
        run_sql(&running.server, "SELECT max(block) AS head FROM blocks WHERE block >= 100")
            .await
            .unwrap();
    assert_eq!(
        ScalarValue::try_from_array(batches[0].column(0), 0).unwrap(),
        ScalarValue::UInt32(Some(100))
    );
    if cfg!(target_os = "linux") {
        assert!(cost.contains("bytes held"), "{cost}");
        assert!(!cost.ends_with(", 0 bytes held"), "expected non-zero allocator peak: {cost}");
    } else {
        assert!(cost.ends_with(", memory unmeasured"), "expected unmeasured off Linux: {cost}");
    }

    // Prepared statement + scalar and nested (List) parameter binding over real DoPut gRPC.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let grpc_server = running.server.clone();
    let incoming =
        futures::stream::unfold(listener, async |listener| match listener.accept().await {
            Ok((stream, _)) => Some((Ok::<_, io::Error>(stream), listener)),
            Err(error) => Some((Err(error), listener)),
        });
    let serving = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(
                FlightServiceServer::new(grpc_server)
                    .max_decoding_message_size(flight::MAX_MESSAGE_BYTES)
                    .max_encoding_message_size(flight::MAX_RESULT_BYTES),
            )
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown_rx.await;
            })
            .await
            .unwrap();
    });
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client =
        FlightServiceClient::new(channel).max_decoding_message_size(flight::MAX_RESULT_BYTES);
    let create = ActionCreatePreparedStatementRequest {
        query: String::from(
            "SELECT $1 + 1 AS n, array_element($2, 2) AS second, \
             $2 = make_array(CAST(10 AS INT), CAST(20 AS INT), CAST(30 AS INT)) AS matched",
        ),
        transaction_id: None,
    };
    let mut replies = client
        .do_action(Request::new(Action::new(
            "CreatePreparedStatement",
            create.as_any().encode_to_vec(),
        )))
        .await
        .unwrap()
        .into_inner();
    let body = replies.try_next().await.unwrap().unwrap().body;
    let any = arrow_flight::sql::Any::decode(body).unwrap();
    let Command::ActionCreatePreparedStatementResult(prepared) = Command::try_from(any).unwrap()
    else {
        panic!("expected CreatePreparedStatementResult");
    };
    let list_values = Int32Array::from(vec![10, 20, 30]);
    let list = arrow::array::ListArray::new(
        Arc::new(Field::new("item", DataType::Int32, true)),
        arrow::buffer::OffsetBuffer::new(vec![0, 3].into()),
        Arc::new(list_values),
        None,
    );
    let params = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("$1", DataType::Int64, false),
            Field::new(
                "$2",
                DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
                false,
            ),
        ])),
        vec![Arc::new(arrow::array::Int64Array::from(vec![42])), Arc::new(list)],
    )
    .unwrap();
    let mut frames: Vec<FlightData> = FlightDataEncoderBuilder::new()
        .with_options(IpcWriteOptions::default())
        .with_schema(params.schema())
        .with_dictionary_handling(DictionaryHandling::Resend)
        .build(futures::stream::iter([Ok(params)]))
        .try_collect()
        .await
        .unwrap();
    frames[0].flight_descriptor = Some(FlightDescriptor::new_cmd(
        CommandPreparedStatementQuery {
            prepared_statement_handle: prepared.prepared_statement_handle,
        }
        .as_any()
        .encode_to_vec(),
    ));
    let mut put_replies =
        client.do_put(Request::new(futures::stream::iter(frames))).await.unwrap().into_inner();
    let put_result = put_replies.try_next().await.unwrap().unwrap();
    let bound = DoPutPreparedStatementResult::decode(put_result.app_metadata).unwrap();
    let bound_handle = bound.prepared_statement_handle.unwrap();
    let bound_info = client
        .get_flight_info(Request::new(FlightDescriptor::new_cmd(
            CommandPreparedStatementQuery { prepared_statement_handle: bound_handle }
                .as_any()
                .encode_to_vec(),
        )))
        .await
        .unwrap()
        .into_inner();
    let bound_ticket = bound_info.endpoint[0].ticket.clone().unwrap();
    let bound_stream = client.do_get(Request::new(bound_ticket)).await.unwrap().into_inner();
    let mut bound_dec = FlightDataDecoder::new(bound_stream.map_err(Into::into));
    let mut bound_batches = Vec::new();
    while let Some(message) = bound_dec.try_next().await.unwrap() {
        if let DecodedPayload::RecordBatch(batch) = message.payload {
            bound_batches.push(batch);
        }
    }
    assert_eq!(bound_batches.len(), 1);
    assert_eq!(
        ScalarValue::try_from_array(bound_batches[0].column(0), 0).unwrap(),
        ScalarValue::Int64(Some(43))
    );
    assert_eq!(
        ScalarValue::try_from_array(bound_batches[0].column(1), 0).unwrap(),
        ScalarValue::Int32(Some(20))
    );
    assert_eq!(
        ScalarValue::try_from_array(bound_batches[0].column(2), 0).unwrap(),
        ScalarValue::Boolean(Some(true))
    );

    // Back-to-back near-limit result messages (~7.5 MiB each, just below 8 MiB MAX_RESULT_BYTES)
    // must stream cleanly end-to-end over loopback gRPC.
    let near_limit_bytes = flight::MAX_RESULT_BYTES - (512 << 10);
    let wide_sql =
        format!("SELECT repeat('a', {near_limit_bytes}) AS wide FROM generate_series(1, 2)");
    let wide_info = client.get_flight_info(sql_descriptor(&wide_sql)).await.unwrap().into_inner();
    let wide_ticket = wide_info.endpoint[0].ticket.clone().unwrap();
    let wide_stream = client.do_get(Request::new(wide_ticket)).await.unwrap().into_inner();
    let mut wide_dec = FlightDataDecoder::new(wide_stream.map_err(Into::into));
    let mut wide_rows = 0_usize;
    while let Some(message) = wide_dec.try_next().await.unwrap() {
        if let DecodedPayload::RecordBatch(batch) = message.payload {
            for row in 0..batch.num_rows() {
                let ScalarValue::Utf8(Some(text)) =
                    ScalarValue::try_from_array(batch.column(0), row).unwrap()
                else {
                    panic!("expected Utf8 wide row");
                };
                assert_eq!(text.len(), near_limit_bytes);
                wide_rows += 1;
            }
        }
    }
    assert_eq!(wide_rows, 2);

    let _ = shutdown_tx.send(());
    serving.await.unwrap();

    // Head pinning: advance to 101, pinned ticket for 100 still returns 100.
    let info_100 = running
        .server
        .get_flight_info(sql_descriptor("SELECT max(block) FROM blocks WHERE block >= 100"))
        .await
        .unwrap()
        .into_inner();
    let head_101 = authorities.advance(&[second], None).unwrap().unwrap();
    {
        let _closing = store.import_lock().upgradable_read();
        let _ = store.close().unwrap();
    }
    shukuzo_store::testing::commit_empty(&store, &head_101).unwrap();
    let ticket_100 = info_100.endpoint[0].ticket.clone().unwrap();
    let stream_100 = running.server.do_get(Request::new(ticket_100)).await.unwrap().into_inner();
    let mut dec = FlightDataDecoder::new(stream_100.map_err(Into::into));
    let _schema = dec.try_next().await.unwrap().unwrap();
    let DecodedPayload::RecordBatch(batch_100) = dec.try_next().await.unwrap().unwrap().payload
    else {
        panic!("expected batch");
    };
    drop(dec);
    assert_eq!(
        ScalarValue::try_from_array(batch_100.column(0), 0).unwrap(),
        ScalarValue::UInt32(Some(100))
    );
    let (latest_batches, _) =
        run_sql(&running.server, "SELECT max(block) FROM blocks WHERE block >= 100").await.unwrap();
    assert_eq!(
        ScalarValue::try_from_array(latest_batches[0].column(0), 0).unwrap(),
        ScalarValue::UInt32(Some(101))
    );

    // Cancellation: an unpolled DoGet acquires no worker, and dropping an active DoGet running a
    // non-terminating statement kills the worker and frees the sole slot within a tight bound.
    let image = running.started.image;
    assert!(running.journal.text().is_empty(), "unexpected journal: {}", running.journal.text());
    running.shutdown().await;

    let one_slot_budget = if cfg!(target_os = "linux") {
        let probe_limits = Limits {
            query_memory: 0,
            query_bytes: flight::QUERY_BYTES,
            stack_bytes: flight::STACK_BYTES,
            call_bytes: shukuzo_sql::boundary::CALL_BYTES,
            cpus: core::num::NonZeroUsize::new(2).unwrap(),
            pre_fork: 2,
        };
        pool::minimum_budget(&probe_limits, image).unwrap() + (8 << 20)
    } else {
        2 << 30
    };
    let single =
        RunningServer::start(Arc::clone(&store), one_slot_budget, flight::STACK_BYTES).await;
    let endless = "SELECT a.value, b.value FROM generate_series(1, 1000000) AS a(value) \
                   CROSS JOIN generate_series(1, 1000000) AS b(value)";
    let info = single.server.get_flight_info(sql_descriptor(endless)).await.unwrap().into_inner();
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let unread = single.server.do_get(Request::new(ticket.clone())).await.unwrap().into_inner();
    drop(unread);
    let mut active = single.server.do_get(Request::new(ticket)).await.unwrap().into_inner();
    let _first = active.next().await.unwrap().unwrap();
    if cfg!(target_os = "linux") {
        // With only one worker slot in the budget, a second query must wait while `active` holds it.
        let blocked = tokio::time::timeout(
            Duration::from_millis(200),
            run_sql(&single.server, "SELECT 1 AS ok"),
        )
        .await;
        assert!(blocked.is_err(), "expected second query to wait while sole slot is occupied");
    }
    drop(active);
    let (ok_batches, _) =
        tokio::time::timeout(Duration::from_secs(5), run_sql(&single.server, "SELECT 1 AS ok"))
            .await
            .expect("dropping DoGet must kill worker and free slot promptly")
            .unwrap();
    assert_eq!(ok_batches[0].num_rows(), 1);
    assert!(single.journal.text().is_empty(), "unexpected journal: {}", single.journal.text());
    single.shutdown().await;
}

async fn read_only_wording_and_decimal_division() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, [first, _]) = make_store(directory.path());
    let head = store.authority_set().advance(&[first], None).unwrap().unwrap();
    bootstrap(&store, &head);
    let running = RunningServer::start(Arc::clone(&store), 2 << 30, flight::STACK_BYTES).await;

    for (sql, expected) in [
        ("COPY (SELECT 1) TO '/x' STORED AS CSV", "DML not supported: COPY"),
        (
            "CREATE EXTERNAL TABLE example STORED AS CSV LOCATION '/x'",
            "DDL not supported: CreateExternalTable",
        ),
        ("CREATE TABLE example AS SELECT 1", "DDL not supported: CreateMemoryTable"),
        ("CREATE VIEW v AS SELECT 1", "DDL not supported: CreateView"),
        (
            "SET datafusion.execution.target_partitions = 200",
            "Statement not supported: SetVariable",
        ),
        ("SELECT * FROM missing_table", "table 'missing_table' not found"),
        ("SELECT nope FROM blocks WHERE block = 100", "column 'nope' not found"),
        ("SELECT 1 / 0", "division by zero"),
    ] {
        let error = run_sql(&running.server, sql).await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{sql}: {error}");
        assert_eq!(error.message(), expected, "{sql}");
    }

    let tao = "218.4546098130000000";
    for (sql, expected) in [
        ("SELECT CAST(5 AS BIGINT) / 1e9 / 1e9 AS value", "0.00000000000000000500"),
        ("SELECT CAST(7000000000 AS BIGINT UNSIGNED) / 1000000000 AS value", "7.0000000000000000"),
        (
            "SELECT (CAST(block AS BIGINT UNSIGNED) * 2184546098 + 13) / 1e9 AS value FROM blocks WHERE block = 100",
            tao,
        ),
    ] {
        let (batches, _) = run_sql(&running.server, sql).await.unwrap();
        assert_eq!(
            ScalarValue::try_from_array(batches[0].column(0), 0).unwrap().to_string(),
            expected,
            "{sql}"
        );
    }
    running.shutdown().await;
}

async fn stack_positive_controls() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, [first, _]) = make_store(directory.path());
    let head = store.authority_set().advance(&[first], None).unwrap().unwrap();
    bootstrap(&store, &head);
    let stack_bytes = if cfg!(target_os = "linux") { 2 << 20 } else { flight::STACK_BYTES };
    let running = RunningServer::start(Arc::clone(&store), 2 << 30, stack_bytes).await;
    let expected_stack_bytes = running.started.stack_bytes;

    let parser_ctrl = format!("{}SELECT 1", "EXPLAIN ".repeat(20_000));
    let planner_ctrl = format!("SELECT st{} FROM (SELECT NULL AS st)", "['x']".repeat(5_000));
    let mut windows = String::from("SELECT ");
    for index in 0..2_500 {
        if index > 0 {
            windows.push_str(", ");
        }
        windows.push_str(&format!("sum(n) OVER (ORDER BY n + {index}) AS w{index}"));
    }
    windows.push_str(" FROM (SELECT 1 AS n)");
    let drop_depth = if cfg!(target_os = "linux") { 150_000 } else { 180_000 };
    let drop_ctrl =
        format!("SELECT * FROM t{}{}", " UNPIVOT(v FOR k IN(a))".repeat(drop_depth), ")");

    let controls: [(&str, String); 4] = [
        ("parser", parser_ctrl),
        ("planner", planner_ctrl),
        ("executor", windows),
        ("drop", drop_ctrl),
    ];
    let mut expected_count = 0_u64;
    for (name, sql) in controls {
        // Test via get_flight_info / do_get (whichever phase blows the stack).
        let error = run_sql(&running.server, &sql).await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{name}: {error}");
        match expected_stack_bytes {
            Some(limit) => {
                assert!(error.message().contains(&limit.to_string()), "{name}: {error}");
            }
            None => {
                assert!(error.message().contains("thread stack limit"), "{name}: {error}");
            }
        }
        assert!(error.message().contains("deep nesting"), "{name}: {error}");
        assert!(error.message().contains("long chain of operators"), "{name}: {error}");
        expected_count += 1;
        assert_eq!(running.stack_refusals(), expected_count, "{name}");
    }
    assert!(
        running.journal.text().is_empty(),
        "stack guard-page refusals must write no journal line: {}",
        running.journal.text()
    );
    running.shutdown().await;
}

async fn result_message_above_max_result_bytes_refused() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, [first, _]) = make_store(directory.path());
    let head = store.authority_set().advance(&[first], None).unwrap().unwrap();
    bootstrap(&store, &head);
    let running = RunningServer::start(Arc::clone(&store), 2 << 30, flight::STACK_BYTES).await;

    let sql = format!("SELECT repeat('a', {}) AS huge", flight::MAX_RESULT_BYTES + (1 << 20));
    let error = run_sql(&running.server, &sql).await.unwrap_err();
    assert_eq!(error.code(), Code::ResourceExhausted, "{error}");
    assert!(error.message().contains(&flight::MAX_RESULT_BYTES.to_string()), "{error}");
    running.shutdown().await;
}

async fn allocation_refusal_carries_four_exact_figures() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, [first, _]) = make_store(directory.path());
    let head = store.authority_set().advance(&[first], None).unwrap().unwrap();
    bootstrap(&store, &head);
    // Tight budget (~768 MiB) so a large allocation triggers EXIT_ALLOCATION (75).
    let budget = 768 << 20;
    let running = RunningServer::start(Arc::clone(&store), budget, flight::STACK_BYTES).await;

    let sql = "SELECT repeat('x', 268435456) FROM generate_series(1, 4)";
    let error = run_sql(&running.server, sql).await.unwrap_err();
    assert_eq!(error.code(), Code::ResourceExhausted, "{error}");
    for expected in ["asked ", "limit ", "free ", &format!("budget {budget} bytes")] {
        assert!(error.message().contains(expected), "{error}");
    }
    running.shutdown().await;
}
