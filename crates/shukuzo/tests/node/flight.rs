use core::time::Duration;
use shukuzo_core::merkle::StorageBytes;
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;
use std::time::SystemTime;

use arrow::array::{
    Array as _, ArrayRef, AsArray as _, BinaryArray, BooleanArray, Decimal128Array,
    DictionaryArray, FixedSizeListArray, Float64Array, Int32Array, ListArray, NullArray,
    RecordBatch, RunArray, StringArray, StringViewArray, StructArray, UnionArray, new_empty_array,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{DataType, Field, Int32Type, Schema, UInt32Type, UInt64Type, UnionFields};
use arrow::ipc::CompressionType;
use arrow::ipc::writer::{DictionaryTracker, IpcDataGenerator, IpcWriteContext, IpcWriteOptions};
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_server::FlightService as _;
use arrow_flight::sql::client::FlightSqlServiceClient;
use arrow_flight::sql::{
    ActionCreatePreparedStatementRequest, ActionCreatePreparedStatementResult, Any,
    CommandGetDbSchemas, CommandGetTables, CommandPreparedStatementQuery, CommandStatementQuery,
    ProstMessageExt as _, SqlInfo, TicketStatementQuery,
};
use arrow_flight::{
    Action, CancelFlightInfoRequest, CancelFlightInfoResult, CancelStatus, FlightData,
    FlightDescriptor, FlightInfo, Ticket,
};
use frame_decode::storage::encode_storage_key_prefix;
use frame_metadata::v14;
use futures::{FutureExt as _, TryStreamExt as _};
use parity_scale_codec::Encode;
use prost::Message;
use scale_info::{TypeInfo, meta_type};
use shukuzo_node::flight;
use shukuzo_node::flight::PEER_CONNECTIONS;
use shukuzo_sql::flight::{
    CONNECTION_QUERIES, Clock, Connection, MAX_CONNECTIONS, MAX_HANDLES, MAX_MESSAGE_BYTES,
    MAX_TICKETS, Server,
};
use shukuzo_sql::session::{Head, Session};
use shukuzo_store::finality::Finalized;
use shukuzo_store::pruning::Pruning;
use shukuzo_store::{Store, Unfinalized};
use shukuzo_test_support::{history, runtime, spec};
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_storage::StateVersion;
use sp_storage::well_known_keys::CODE;
use sp_trie::{LayoutV1, TrieConfiguration as _};
use tokio::io::AsyncReadExt as _;
use tokio::net::TcpListener;
use tonic::transport::Channel;
use tonic::{Code, Request, Status};

use crate::flight::variants::{Choice, Tree};
use shukuzo_test_utils::wait;

#[expect(trivial_numeric_casts, reason = "the derived Encode and TypeInfo cast each variant index")]
mod variants;

#[derive(Encode, TypeInfo)]
struct Packet {
    wide: u128,
    maybe: Option<Option<()>>,
    choice: Choice,
    tree: Tree,
}

fn build_store(path: &Path) -> (Arc<Store>, shukuzo_store::chain::Request, Vec<Finalized>) {
    let metadata = runtime::storage_metadata(
        ("Ledger", 3),
        "Ledger",
        "Packets",
        v14::StorageEntryType::Map {
            hashers: vec![v14::StorageHasher::Identity],
            key: meta_type::<u32>(),
            value: meta_type::<Packet>(),
        },
    );
    let mut state = BTreeMap::from([(CODE.to_vec(), runtime::metadata_code(1, 1, metadata))]);
    let prefix = encode_storage_key_prefix("Ledger", "Packets");
    for (key, packet) in [
        Packet {
            wide: u128::MAX,
            maybe: Some(None),
            choice: Choice::Some(None),
            tree: Tree::Next(Box::new(Tree::End)),
        },
        Packet { wide: 0, maybe: None, choice: Choice::Empty, tree: Tree::End },
    ]
    .into_iter()
    .enumerate()
    {
        let _ =
            state.insert([&prefix[..], &Encode::encode(&(key as u32))].concat(), packet.encode());
    }
    // reason: history begins after the bootstrap block, so 99 bootstraps the state 100 keeps.
    let headers = history::chain(
        99,
        H256::zero(),
        core::iter::repeat_n(LayoutV1::<BlakeTwo256>::trie_root(&state), 4),
    );
    let forks: Vec<_> = headers
        .iter()
        .map(|header| spec::fork(header.number.into(), (header.hash(), header.number)))
        .collect();
    let chain = shukuzo_store::chain::Request::new(
        &serde_json::to_vec(&spec::document("generated", state.clone(), &forks)).unwrap(),
        &crate::support::executor(),
        core::num::NonZeroU32::new(32),
    )
    .unwrap()
    .0;
    let store = Store::open(
        path,
        chain.clone(),
        Vec::new(),
        Some(Pruning::default()),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: crate::support::pools(),
            budgets: shukuzo_store::Budgets {
                cache_bytes: 64 << 20,
                open_files: shukuzo_node::service::OPEN_FILES,
            },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap();
    let mut authorities = store.authority_set();
    let mut heads = headers
        .into_iter()
        .map(|header| authorities.advance(&[header], None).unwrap().unwrap())
        .collect::<Vec<_>>();
    {
        let _import = store.import_lock().write();
        let _ = store
            .bootstrap(
                state.into_iter().map(|(key, value)| {
                    Ok(shukuzo_store::Row {
                        child: None,
                        key,
                        value: StorageBytes { hashed: value.len() >= 33, bytes: value },
                    })
                }),
                &heads[0],
                None,
            )
            .unwrap();
    }
    {
        let _closing = store.import_lock().upgradable_read();
        assert_eq!(store.close().unwrap(), Some(99..=99));
    }
    let _ = heads.remove(0);
    commit(&store, &heads[0]);
    {
        let _closing = store.import_lock().upgradable_read();
        store.close().map(|closed| assert_eq!(closed, Some(100..=100)))
    }
    .unwrap();
    (store, chain, heads)
}

fn store(path: &Path) -> (Arc<Store>, Vec<Finalized>) {
    let (store, _, heads) = build_store(path);
    (store, heads)
}

struct Image {
    chain: shukuzo_store::chain::Request,
    heads: Vec<Finalized>,
    files: Vec<(std::path::PathBuf, Vec<u8>)>,
}

fn image() -> &'static Image {
    static IMAGE: std::sync::LazyLock<Image> = std::sync::LazyLock::new(|| {
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, chain, heads) = build_store(directory.path());
        drop(store);
        let files = crate::setup::store_files(directory.path(), directory.path());
        eprintln!(
            "Flight store: {} files, {} bytes per private copy",
            files.len(),
            files.iter().map(|(_, bytes)| bytes.len()).sum::<usize>()
        );
        Image { chain, heads, files }
    });
    &IMAGE
}

fn restored(path: &Path) -> (Arc<Store>, Vec<Finalized>) {
    let image = image();
    crate::setup::copy_store(path, &image.files);
    let store = Store::open(
        path,
        image.chain.clone(),
        Vec::new(),
        Some(Pruning::default()),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: crate::support::pools(),
            budgets: shukuzo_store::Budgets {
                cache_bytes: 64 << 20,
                open_files: shukuzo_node::service::OPEN_FILES,
            },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap();
    assert_eq!(store.head(), Some((100, image.heads[0].header().hash())));
    (store, image.heads.clone())
}

struct Serving {
    abort: tokio::task::AbortHandle,
    ended: futures::future::Shared<
        futures::future::BoxFuture<'static, Result<(), Arc<tokio::task::JoinError>>>,
    >,
}

impl Serving {
    fn new(event: impl Future<Output = ()> + Send + 'static) -> Self {
        let task = tokio::spawn(event);
        let abort = task.abort_handle();
        Self { abort, ended: async move { task.await.map_err(Arc::new) }.boxed().shared() }
    }

    fn abort(&self) {
        self.abort.abort();
    }

    async fn died(&self) -> String {
        format!("the Flight server ended: {:?}", self.ended.clone().await)
    }

    async fn stopped(&self) -> Result<(), Arc<tokio::task::JoinError>> {
        wait::value(
            "the Flight server stops",
            wait::STOP,
            || format!("server task finished: {}", self.abort.is_finished()),
            core::future::pending(),
            self.ended.clone(),
        )
        .await
    }

    async fn wait<T>(&self, what: &str, event: impl Future<Output = T>) -> T {
        wait::value(
            what,
            shukuzo_test_utils::process::PROGRESS,
            || "the Flight response is incomplete".to_owned(),
            async { format!("{} while waiting until {what}", self.died().await) },
            event,
        )
        .await
    }
}

impl Drop for Serving {
    fn drop(&mut self) {
        self.abort.abort();
    }
}

async fn start(store: Arc<Store>, bytes: usize, age: Duration) -> (String, Serving) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    let task = Serving::new(async move {
        flight::serve(
            vec![listener],
            Server::new(Arc::new(Head::new(store)), bytes, MAX_TICKETS, None).with_serving(
                Arc::new(tokio::sync::Semaphore::new(MAX_TICKETS)),
                shukuzo_node::service::TARGET,
            ),
            Duration::from_secs(10),
            age,
            16 << 20,
            shukuzo_store::SeedableRandomState::fixed(),
        )
        .await
        .unwrap();
    });
    (uri, task)
}

async fn client(uri: &str, serving: &Serving) -> FlightSqlServiceClient<Channel> {
    serving
        .wait("the Flight connection opens", async {
            FlightSqlServiceClient::new(
                Channel::from_shared(uri.to_owned())
                    .unwrap()
                    .connect_timeout(shukuzo_test_utils::process::PROGRESS)
                    .timeout(shukuzo_test_utils::process::PROGRESS)
                    .connect()
                    .await
                    .unwrap(),
            )
        })
        .await
}

async fn prepare(
    client: &mut FlightSqlServiceClient<Channel>,
    sql: String,
    serving: &Serving,
) -> arrow_flight::error::Result<arrow_flight::sql::client::PreparedStatement<Channel>> {
    serving.wait("the prepared statement is created", client.prepare(sql, None)).await
}

/// The transport failure of a connection the server ended, however it surfaces: a reset, a broken
/// pipe or a cancelled request.
const TRANSPORT: &str = "tonic::transport::Error(Transport";

/// What a refusal reads as when the server closed the socket at accept and the client saw no error.
const CLOSED_AT_ACCEPT: &str = "the server closed the socket at accept";

/// Whether the server admits a new socket to `address`: an admitted socket stays open until its
/// first-request deadline, ten seconds on, and one beyond the address's share is closed at accept.
async fn admits(address: core::net::SocketAddr) -> bool {
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), socket.read(&mut [0_u8; 1])).await.is_err()
}

/// A new connection to `uri` and its first query.
async fn attempt(
    uri: &str,
    sql: &str,
    serving: &Serving,
) -> Result<(FlightSqlServiceClient<Channel>, FlightInfo), String> {
    serving
        .wait("the Flight connection answers its first query", async {
            let channel = Channel::from_shared(uri.to_owned())
                .unwrap()
                .connect_timeout(shukuzo_test_utils::process::PROGRESS)
                .timeout(shukuzo_test_utils::process::PROGRESS)
                .connect()
                .await
                .map_err(|error| error.to_string())?;
            let mut client = FlightSqlServiceClient::new(channel);
            let info = client.execute(sql.into(), None).await.map_err(|error| error.to_string())?;
            Ok((client, info))
        })
        .await
}

fn ticket(info: &FlightInfo) -> Ticket {
    assert_eq!(info.endpoint.len(), 1);
    info.endpoint[0].ticket.clone().unwrap()
}

/// The result's batches; the `FlightInfo` states its status once, as application metadata, and the
/// stream states the same status once, in its schema message.
async fn rows(
    client: &mut FlightSqlServiceClient<Channel>,
    info: FlightInfo,
    serving: &Serving,
) -> Vec<RecordBatch> {
    serving
        .wait("the Flight result stream ends", async {
            let expected = info.clone().try_decode_schema().unwrap();
            assert!(!expected.metadata().contains_key("shukuzo.status"));
            let status = core::str::from_utf8(&info.app_metadata).unwrap().to_owned();
            let batches: Vec<_> =
                client.do_get(ticket(&info)).await.unwrap().try_collect().await.unwrap();
            for batch in &batches {
                assert_eq!(batch.schema().fields(), expected.fields());
                assert_eq!(batch.schema().metadata()["shukuzo.status"], status);
            }
            batches
        })
        .await
}

/// Waits until only `owners` own the store: the caller, the server's head owner, and, once a
/// call read the latest finalized head, the tables that owner holds for it.
async fn released(store: &Arc<Store>, owners: usize, serving: &Serving) {
    wait::eventually(
        "the connections' store owners ended",
        shukuzo_test_utils::process::PROGRESS,
        || format!("{} store owners; expected {owners}", Arc::strong_count(store)),
        serving.died(),
        async || Arc::strong_count(store) == owners,
    )
    .await;
}

fn commit(store: &Store, head: &Finalized) {
    let _import = store.import_lock().write();
    let _ = store
        .commit(
            shukuzo_store::Candidate {
                changes: Unfinalized::new(
                    head.header().clone(),
                    Vec::new(),
                    Vec::new(),
                    StateVersion::V1,
                    shukuzo_store::Parents::seeded(shukuzo_store::SeedableRandomState::fixed()),
                ),
                body: history::empty_body(),
                version: StateVersion::V1,
            },
            head,
        )
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flight_sql() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, heads) = restored(directory.path());
    let (uri, task) = start(Arc::clone(&store), 64 << 20, Duration::from_secs(60)).await;
    let mut client = client(&uri, &task).await;
    let sql = "SELECT key_0, value FROM \"Ledger\".\"Packets\" ORDER BY key_0";
    let (table_schema, expected_schema, expected) =
        wait::completed("the local query returns its rows", async {
            let head = Head::new(Arc::clone(&store));
            let local = Session::new(&head, heads[0].clone(), 64 << 20).await.unwrap();
            let full = local
                .execute("SELECT * FROM \"Ledger\".\"Packets\"", HashMap::<String, _>::new().into())
                .await
                .unwrap();
            let table_schema = full.schema();
            let refusal = tokio::task::spawn_blocking(move || full.collect::<Result<Vec<_>, _>>())
                .await
                .unwrap()
                .unwrap_err();
            assert!(
                refusal
                    .to_string()
                    .contains("storage row has no held write; writes are held from block 100"),
                "{refusal}"
            );
            let projected = Session::new(&head, heads[0].clone(), 64 << 20)
                .await
                .unwrap()
                .execute(sql, HashMap::<String, _>::new().into())
                .await
                .unwrap();
            let schema = projected.schema();
            let rows = tokio::task::spawn_blocking(move || {
                projected.collect::<Result<Vec<_>, _>>().unwrap()
            })
            .await
            .unwrap();
            (table_schema, schema, rows)
        })
        .await;
    let info =
        task.wait("the Flight query executes", client.execute(sql.into(), None)).await.unwrap();
    let mut other = crate::flight::client(&uri, &task).await;
    let other_info =
        task.wait("the Flight query executes", other.execute(sql.into(), None)).await.unwrap();
    let error = task
        .wait("the Flight result stream opens", other.inner_mut().do_get(ticket(&info)))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::NotFound);
    assert_eq!(rows(&mut other, other_info, &task).await, expected);

    let mut own_prepared = prepare(&mut client, sql.into(), &task).await.unwrap();
    let mut other_prepared = prepare(&mut other, sql.into(), &task).await.unwrap();
    let own_info = task.wait("the Flight query executes", own_prepared.execute()).await.unwrap();
    let error = task
        .wait(
            "the Flight information returns",
            other.inner_mut().get_flight_info(own_info.flight_descriptor.clone().unwrap()),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::NotFound);
    assert_eq!(rows(&mut client, own_info, &task).await, expected);
    assert_eq!(
        rows(
            &mut other,
            task.wait("the Flight query executes", other_prepared.execute()).await.unwrap(),
            &task
        )
        .await,
        expected
    );
    task.wait("the prepared statement closes", own_prepared.close()).await.unwrap();
    task.wait("the prepared statement closes", other_prepared.close()).await.unwrap();
    drop(other);
    assert_eq!(info.clone().try_decode_schema().unwrap().fields(), expected_schema.fields());
    let stated: serde_json::Value = serde_json::from_slice(&info.app_metadata).unwrap();
    let local: serde_json::Value =
        serde_json::from_str(&expected_schema.metadata()["shukuzo.status"]).unwrap();
    assert_eq!(stated, local);
    let used = ticket(&info);
    assert_eq!(rows(&mut client, info, &task).await, expected);
    assert!(
        task.wait("the Flight result stream opens", client.do_get(used))
            .await
            .unwrap_err()
            .to_string()
            .contains("unused ticket")
    );

    let request = CommandStatementQuery { query: sql.into(), transaction_id: None };
    let schema = task
        .wait(
            "the Flight schema returns",
            client
                .inner_mut()
                .get_schema(FlightDescriptor::new_cmd(request.as_any().encode_to_vec())),
        )
        .await
        .unwrap()
        .into_inner();
    let schema = Schema::try_from(schema).unwrap();
    assert_eq!(schema.fields(), expected_schema.fields());
    // reason: a described statement has no result yet, so its schema states no status.
    assert!(!schema.metadata().contains_key("shukuzo.status"));
    let command = CommandStatementQuery {
        query: "SELECT key_0, value FROM \"Ledger\".\"Packets\" VERSION AS OF 100".into(),
        transaction_id: None,
    };
    let schema = task
        .wait(
            "the Flight schema returns",
            client
                .inner_mut()
                .get_schema(FlightDescriptor::new_cmd(command.as_any().encode_to_vec())),
        )
        .await
        .unwrap()
        .into_inner();
    assert_eq!(Schema::try_from(schema).unwrap().fields(), expected_schema.fields());
    let info = task.wait("the Flight catalogs return", client.get_catalogs()).await.unwrap();
    let files = rows(&mut client, info, &task).await;
    assert_eq!(files[0].column(0).as_string::<i32>().value(0), "datafusion");
    let info = task
        .wait(
            "the Flight database schemas return",
            client.get_db_schemas(CommandGetDbSchemas {
                catalog: Some("datafusion".into()),
                db_schema_filter_pattern: Some("Led%".into()),
            }),
        )
        .await
        .unwrap();
    let schemas = rows(&mut client, info, &task).await;
    assert_eq!(schemas[0].num_rows(), 1);
    assert_eq!(schemas[0].column(1).as_string::<i32>().value(0), "Ledger");
    let info = task
        .wait(
            "the Flight tables return",
            client.get_tables(CommandGetTables {
                catalog: Some("datafusion".into()),
                db_schema_filter_pattern: Some("Ledger".into()),
                table_name_filter_pattern: Some("Packets".into()),
                table_types: vec!["VIEW".into()],
                include_schema: true,
            }),
        )
        .await
        .unwrap();
    let tables = rows(&mut client, info, &task).await;
    assert_eq!(tables[0].num_rows(), 1);
    let stored_schema = tables[0].column(4).as_binary::<i32>().value(0);
    let stored_schema =
        Schema::try_from(arrow_flight::IpcMessage(stored_schema.to_vec().into())).unwrap();
    assert_eq!(stored_schema.fields(), table_schema.fields());
    let info = task
        .wait(
            "the Flight SQL information returns",
            client.get_sql_info(vec![SqlInfo::FlightSqlServerReadOnly]),
        )
        .await
        .unwrap();
    assert_eq!(rows(&mut client, info, &task).await[0].num_rows(), 1);
    let info = task.wait("the Flight table types return", client.get_table_types()).await.unwrap();
    assert_eq!(
        rows(&mut client, info, &task).await[0].column(0).as_string::<i32>().value(0),
        "VIEW"
    );

    let mut prepared =
        prepare(&mut client, "SELECT $1 AS wide, $2 AS bytes".into(), &task).await.unwrap();
    let wide_column: ArrayRef = Arc::new(
        Decimal128Array::from(vec![i128::MAX / 10]).with_precision_and_scale(38, 0).unwrap(),
    );
    let parameters = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("wide", DataType::Decimal128(38, 0), false)
                .with_metadata(HashMap::from([("unit".into(), "atomic".into())])),
            Field::new("bytes", DataType::Binary, false),
        ])),
        vec![wide_column, Arc::new(BinaryArray::from(vec![b"\0\xff".as_slice()]))],
    )
    .unwrap();
    prepared.set_parameters(parameters.clone()).unwrap();
    let info = task.wait("the Flight query executes", prepared.execute()).await.unwrap();
    let result = rows(&mut client, info, &task).await;
    assert_eq!(result[0].columns(), parameters.columns());
    assert_eq!(result[0].schema().field(0).metadata(), parameters.schema().field(0).metadata());
    task.wait("the prepared statement closes", prepared.close()).await.unwrap();
    let _ = task
        .wait(
            "the Flight query executes",
            client.execute("CREATE TABLE other (value BIGINT)".into(), None),
        )
        .await
        .unwrap_err();
    let _ = task
        .wait(
            "the Flight query executes",
            client.execute("DELETE FROM \"Ledger\".\"Packets\"".into(), None),
        )
        .await
        .unwrap_err();
    for sql in ["SELECT * FROM", "SELECT missing FROM \"Ledger\".\"Packets\""] {
        let FlightError::Tonic(status) = task
            .wait("the Flight query executes", client.execute(sql.into(), None))
            .await
            .unwrap_err()
        else {
            panic!("native SQL status")
        };
        assert_eq!(status.code(), Code::InvalidArgument, "{sql}");
        assert!(!status.message().contains("ParserError("), "{sql}");
        assert!(!status.message().contains("DataFusionError"), "{sql}");
    }

    let old = task
        .wait("the Flight query executes", client.execute("SELECT 7 AS value".into(), None))
        .await
        .unwrap();
    commit(&store, &heads[1]);
    let old = rows(&mut client, old, &task).await;
    let status: serde_json::Value =
        serde_json::from_str(&old[0].schema().metadata()["shukuzo.status"]).unwrap();
    assert_eq!(status["head"]["number"], 100);
    let info = task
        .wait(
            "the Flight query executes",
            client.execute(
                "SELECT CAST('18446744073709551615' AS BIGINT UNSIGNED) AS value".into(),
                None,
            ),
        )
        .await
        .unwrap();
    let result = rows(&mut client, info, &task).await;
    assert_eq!(result[0].column(0).as_primitive::<UInt64Type>().value(0), u64::MAX);
    let status: serde_json::Value =
        serde_json::from_str(&result[0].schema().metadata()["shukuzo.status"]).unwrap();
    assert_eq!(status["head"]["number"], 101);
    for (sql, expected) in [
        ("SELECT CAST(7000000000 AS BIGINT UNSIGNED) / 1000000000 AS value", "7.0000"),
        ("SELECT CAST(7500000000 AS BIGINT UNSIGNED) / 1e9 AS value", "7.5000"),
        ("SELECT CAST(5 AS BIGINT) / 1e9 AS value", "0.0000"),
    ] {
        let info =
            task.wait("the Flight query executes", client.execute(sql.into(), None)).await.unwrap();
        let result = rows(&mut client, info, &task).await;
        assert_eq!(
            arrow::util::display::array_value_to_string(result[0].column(0), 0).unwrap(),
            expected,
            "{sql}"
        );
    }
    released(&store, 4, &task).await;

    let info = task
        .wait("the Flight query executes", client.execute("SELECT 9 AS value".into(), None))
        .await
        .unwrap();
    let discarded = ticket(&info);
    let mut response = task
        .wait(
            "the Flight action response starts",
            client.do_action(Action::new(
                "CancelFlightInfo",
                CancelFlightInfoRequest::new(info).encode_to_vec(),
            )),
        )
        .await
        .unwrap();
    let result =
        task.wait("the Flight response message", response.message()).await.unwrap().unwrap();
    assert_eq!(
        CancelFlightInfoResult::decode(result.body).unwrap().status,
        CancelStatus::Cancelled as i32
    );
    assert!(task.wait("the Flight response message", response.message()).await.unwrap().is_none());
    drop(response);
    let _ =
        task.wait("the Flight result stream opens", client.do_get(discarded)).await.unwrap_err();
    released(&store, 4, &task).await;

    let sql = "SELECT number FROM blocks WHERE number >= 100";
    let info = task
        .wait("the Flight query executes", client.execute(String::from(sql), None))
        .await
        .unwrap();
    drop(client);
    released(&store, 4, &task).await;
    let mut fresh = crate::flight::client(&uri, &task).await;
    let _ =
        task.wait("the Flight result stream opens", fresh.do_get(ticket(&info))).await.unwrap_err();
    let info = task
        .wait("the Flight query executes", fresh.execute("SELECT 11 AS value".into(), None))
        .await
        .unwrap();
    assert_eq!(rows(&mut fresh, info, &task).await[0].num_rows(), 1);

    let mut statements = Vec::new();
    for _ in 0..MAX_HANDLES {
        statements.push(prepare(&mut fresh, "SELECT $1".into(), &task).await.unwrap());
    }
    let error = prepare(&mut fresh, "SELECT 1".into(), &task).await.unwrap_err();
    assert!(error.to_string().contains(&format!("at most {MAX_HANDLES}")), "{error}");
    task.wait("the prepared statement closes", statements.pop().unwrap().close()).await.unwrap();
    task.wait(
        "the prepared statement closes",
        prepare(&mut fresh, "SELECT 1".into(), &task).await.unwrap().close(),
    )
    .await
    .unwrap();
    for statement in statements {
        task.wait("the prepared statement closes", statement.close()).await.unwrap();
    }
    drop(fresh);
    task.abort();
    assert!(task.stopped().await.unwrap_err().is_cancelled());
}

async fn connection_ended(
    task: &Serving,
    mut probe: impl AsyncFnMut() -> Result<(), FlightError>,
) -> String {
    wait::value(
        "maximum connection age ends the connection",
        wait::ANSWER,
        || "the prepared statement still belongs to the connection".to_owned(),
        task.died(),
        async {
            loop {
                if let Err(error) = probe().await {
                    break error.to_string();
                }
                // reason: the client exposes no notification for the connection dropping its handles.
                tokio::time::sleep(shukuzo_test_utils::process::INTERVAL).await;
            }
        },
    )
    .await
}

/// The maximum connection age ends a connection holding an unused ticket, so the ticket is gone
/// although it has not expired.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flight_connection_age_ends_a_connection_and_its_tickets() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, _) = restored(directory.path());
    let (uri, task) = start(store, 64 << 20, Duration::from_millis(500)).await;
    let mut client = client(&uri, &task).await;
    let info = task
        .wait(
            "the Flight query executes",
            client.execute("SELECT number FROM blocks WHERE number >= 100".into(), None),
        )
        .await
        .unwrap();
    let expires = SystemTime::try_from(info.endpoint[0].expiration_time.unwrap()).unwrap();
    let mut prepared = prepare(&mut client, "SELECT 1".into(), &task).await.unwrap();
    let ended = connection_ended(&task, async || {
        let probe = prepared.execute().await?;
        let _ = client.do_get(ticket(&probe)).await?.try_collect::<Vec<_>>().await?;
        Ok(())
    })
    .await;
    assert!(
        ended.contains(TRANSPORT)
            || ended.contains("prepared statement does not belong to this connection")
            || ended.contains("unused ticket does not belong to this connection"),
        "{ended}"
    );
    let result = task.wait("the Flight result stream opens", client.do_get(ticket(&info))).await;
    #[expect(
        clippy::disallowed_methods,
        reason = "the test compares the advertised ticket expiration with the server's wall clock"
    )]
    let now = SystemTime::now();
    assert!(now < expires, "the ticket expired before its connection's closure was observed");
    assert!(result.is_err(), "maximum connection age must end the connection that held the ticket");
    drop(client);
    task.abort();
    assert!(task.stopped().await.unwrap_err().is_cancelled());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flight_parameters_are_flat_scalars() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, _) = restored(directory.path());
    let (uri, task) = start(store, 64 << 20, Duration::from_secs(60)).await;
    let mut client = client(&uri, &task).await;
    let action =
        ActionCreatePreparedStatementRequest { query: "SELECT $1".into(), transaction_id: None };
    let mut result = task
        .wait(
            "the Flight action response starts",
            client.inner_mut().do_action(Action {
                // claim(raw-identifier): `Action` is Arrow Flight's struct and spells this field `type`
                r#type: "CreatePreparedStatement".into(),
                body: action.as_any().encode_to_vec().into(),
            }),
        )
        .await
        .unwrap()
        .into_inner();
    let body = task
        .wait("the Flight parameter response message", result.message())
        .await
        .unwrap()
        .unwrap()
        .body;
    let prepared = Any::decode(body)
        .unwrap()
        .unpack::<ActionCreatePreparedStatementResult>()
        .unwrap()
        .unwrap();
    let command = CommandPreparedStatementQuery {
        prepared_statement_handle: prepared.prepared_statement_handle,
    };
    let descriptor = FlightDescriptor::new_cmd(command.as_any().encode_to_vec());
    let messages = |column: ArrayRef, options: &IpcWriteOptions| {
        let batch = RecordBatch::try_from_iter([("value", column)]).unwrap();
        let mut dictionaries = DictionaryTracker::new(false);
        let mut schema: FlightData = IpcDataGenerator::default()
            .schema_to_bytes_with_dictionary_tracker(
                batch.schema().as_ref(),
                &mut dictionaries,
                options,
            )
            .into();
        schema.flight_descriptor = Some(descriptor.clone());
        let (encoded, data) = IpcDataGenerator::default()
            .encode(&batch, &mut dictionaries, options, &mut IpcWriteContext::default())
            .unwrap();
        core::iter::once(schema)
            .chain(encoded.into_iter().map(FlightData::from))
            .chain([FlightData::from(data)])
            .collect::<Vec<_>>()
    };
    let binary: ArrayRef = Arc::new(BinaryArray::from(vec![[7_u8; 64].as_slice()]));
    let wide =
        DataType::FixedSizeList(Arc::new(Field::new("item", DataType::UInt8, true)), 8 << 20);
    let union = UnionArray::try_new(
        UnionFields::try_new(
            [0, 1],
            [Field::new("large", wide.clone(), true), Field::new("none", DataType::Null, true)],
        )
        .unwrap(),
        vec![1_i8].into(),
        Some(vec![0_i32].into()),
        vec![new_empty_array(&wide), Arc::new(NullArray::new(1))],
    )
    .unwrap();
    let struct_column: ArrayRef = Arc::new(StructArray::new(
        vec![Field::new("data", DataType::Binary, false)].into(),
        vec![Arc::clone(&binary)],
        None,
    ));
    let refused: Vec<(ArrayRef, IpcWriteOptions, Code, &str)> = vec![
        (
            Arc::new(
                DictionaryArray::<Int32Type>::try_new(
                    Int32Array::from(vec![0]),
                    Arc::clone(&binary),
                )
                .unwrap(),
            ),
            IpcWriteOptions::default(),
            Code::InvalidArgument,
            "flat scalar types",
        ),
        (
            Arc::new(ListArray::new(
                Arc::new(Field::new("item", struct_column.data_type().clone(), false)),
                OffsetBuffer::new(vec![0_i32, 1].into()),
                struct_column,
                None,
            )),
            IpcWriteOptions::default(),
            Code::InvalidArgument,
            "flat scalar types",
        ),
        (
            Arc::new(
                FixedSizeListArray::try_new(
                    Arc::new(Field::new("item", union.data_type().clone(), true)),
                    1,
                    Arc::new(union),
                    Some(NullBuffer::new_null(1)),
                )
                .unwrap(),
            ),
            IpcWriteOptions::default(),
            Code::InvalidArgument,
            "flat scalar types",
        ),
        (
            Arc::new(
                RunArray::<Int32Type>::try_new(&Int32Array::from(vec![1]), &Arc::clone(&binary))
                    .unwrap(),
            ),
            IpcWriteOptions::default(),
            Code::InvalidArgument,
            "flat scalar types",
        ),
        (
            Arc::new(StringViewArray::from(vec!["view"])),
            IpcWriteOptions::default(),
            Code::InvalidArgument,
            "flat scalar types",
        ),
        (
            Arc::clone(&binary),
            IpcWriteOptions::default()
                .try_with_compression(Some(CompressionType::LZ4_FRAME))
                .unwrap(),
            Code::InvalidArgument,
            "uncompressed",
        ),
        (
            Arc::clone(&binary),
            IpcWriteOptions::default().try_with_compression(Some(CompressionType::ZSTD)).unwrap(),
            Code::InvalidArgument,
            "uncompressed",
        ),
        (
            Arc::new(BinaryArray::from(vec![vec![7_u8; 8 << 20].as_slice()])),
            IpcWriteOptions::default(),
            Code::OutOfRange,
            "too large",
        ),
    ];
    for (column, options, code, message) in refused {
        let kind = column.data_type().clone();
        let error = task
            .wait(
                "the Flight parameter response starts",
                client.inner_mut().do_put(futures::stream::iter(messages(column, &options))),
            )
            .await
            .unwrap_err();
        assert_eq!(error.code(), code, "{kind}: {error}");
        assert!(error.message().contains(message), "{kind}: {error}");
    }
    // reason: a hostile width that arrow's own conversion would accept and then panic on.
    let wide: ArrayRef = Arc::new(
        arrow::array::FixedSizeBinaryArray::try_from_iter([vec![0_u8; 12345]].into_iter()).unwrap(),
    );
    let mut hostile = messages(wide, &IpcWriteOptions::default());
    let header = hostile[0].data_header.to_vec();
    let width = 12345_i32.to_le_bytes();
    let at = header.windows(4).position(|bytes| bytes == width).unwrap();
    let mut patched = header.clone();
    patched[at..at + 4].copy_from_slice(&(-1_i32).to_le_bytes());
    hostile[0].data_header = patched.into();
    let error = task
        .wait(
            "the Flight parameter response starts",
            client.inner_mut().do_put(futures::stream::iter(hostile)),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument, "{error}");
    assert!(error.message().contains("flat scalar types"), "{error}");
    let flat: Vec<ArrayRef> = vec![
        Arc::new(arrow::array::UInt64Array::from(vec![u64::MAX])),
        Arc::new(Int32Array::from(vec![-7])),
        Arc::new(BooleanArray::from(vec![true])),
        Arc::new(Float64Array::from(vec![1.5])),
        Arc::new(StringArray::from(vec!["text"])),
        Arc::clone(&binary),
        Arc::new(Decimal128Array::from(vec![12_345_i128]).with_precision_and_scale(38, 9).unwrap()),
    ];
    for column in flat {
        let mut response = task
            .wait(
                "the Flight parameter response starts",
                client.inner_mut().do_put(futures::stream::iter(messages(
                    Arc::clone(&column),
                    &IpcWriteOptions::default(),
                ))),
            )
            .await
            .unwrap()
            .into_inner();
        assert!(
            task.wait("the Flight response message", response.message()).await.unwrap().is_some()
        );
        let info = task
            .wait(
                "the Flight information returns",
                client.inner_mut().get_flight_info(descriptor.clone()),
            )
            .await
            .unwrap()
            .into_inner();
        let result = rows(&mut client, info, &task).await;
        assert_eq!(result[0].column(0).as_ref(), column.as_ref());
    }
    drop(client);
    task.abort();
    assert!(task.stopped().await.unwrap_err().is_cancelled());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flight_refuses_invalid_parameters() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, _) = store(directory.path());
    let (uri, task) = start(Arc::clone(&store), 64 << 20, Duration::from_secs(60)).await;
    let mut client = client(&uri, &task).await;
    let mut prepared = prepare(&mut client, "SELECT $1".into(), &task).await.unwrap();
    for values in [Vec::<&str>::new(), vec!["first", "second"]] {
        let column: ArrayRef = Arc::new(StringArray::from(values));
        prepared.set_parameters(RecordBatch::try_from_iter([("value", column)]).unwrap()).unwrap();
        assert!(
            task.wait("the Flight query executes", prepared.execute())
                .await
                .unwrap_err()
                .to_string()
                .contains("one Arrow row")
        );
    }
    task.wait("the prepared statement closes", prepared.close()).await.unwrap();
    for (query, expected) in
        [("SELECT 1; SELECT 2", Code::Unimplemented), ("this is not SQL", Code::InvalidArgument)]
    {
        let mut statement = prepare(&mut client, query.into(), &task).await.unwrap();
        let error = task.wait("the Flight query executes", statement.execute()).await.unwrap_err();
        let FlightError::Tonic(status) = error else {
            panic!("SQL import must keep its wire status: {error}")
        };
        assert_eq!(status.code(), expected);
        task.wait("the prepared statement closes", statement.close()).await.unwrap();
    }
    let error = task
        .wait("the Flight result stream opens", client.inner_mut().do_get(Ticket::new(vec![255])))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument);
    drop(client);
    task.abort();
    assert!(task.stopped().await.unwrap_err().is_cancelled());

    let (uri, task) = start(store, 1, Duration::from_secs(60)).await;
    let mut client = crate::flight::client(&uri, &task).await;
    let error = match task
        .wait(
            "the Flight query executes",
            client.execute("SELECT * FROM \"Ledger\".\"Packets\"".into(), None),
        )
        .await
    {
        Err(error) => error,
        Ok(info) => {
            match task.wait("the Flight result stream opens", client.do_get(ticket(&info))).await {
                Err(error) => error,
                Ok(stream) => task
                    .wait("the refused Flight query's result stream ends", async {
                        stream.try_collect::<Vec<_>>().await
                    })
                    .await
                    .unwrap_err(),
            }
        }
    };
    let FlightError::Tonic(status) = error else {
        panic!("pool refusal must keep its wire status: {error}")
    };
    assert_eq!(status.code(), Code::ResourceExhausted);
    drop(client);
    task.abort();
    assert!(task.stopped().await.unwrap_err().is_cancelled());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flight_selects_authenticated_heads() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, heads) = restored(directory.path());
    for head in &heads[1..] {
        commit(&store, head);
    }
    let (uri, task) = start(store, 64 << 20, Duration::from_secs(60)).await;
    for head in &heads {
        for at in [head.header().number.to_string(), format!("{:#x}", head.header().hash())] {
            let mut client = client(&uri, &task).await;
            client.set_header("shukuzo-at", at);
            let info = task
                .wait(
                    "the Flight query executes",
                    client.execute(
                        "SELECT MAX(number) AS number FROM blocks WHERE number >= 100".into(),
                        None,
                    ),
                )
                .await
                .unwrap();
            let status: serde_json::Value = serde_json::from_slice(&info.app_metadata).unwrap();
            assert_eq!(status["head"]["number"], head.header().number);
            let batches = rows(&mut client, info, &task).await;
            assert_eq!(
                batches[0].column(0).as_primitive::<UInt32Type>().value(0),
                head.header().number
            );
            let info =
                task.wait("the Flight catalogs return", client.get_catalogs()).await.unwrap();
            let status: serde_json::Value = serde_json::from_slice(&info.app_metadata).unwrap();
            assert_eq!(status["head"]["number"], head.header().number);
            assert_eq!(rows(&mut client, info, &task).await[0].num_rows(), 1);
        }
    }
    for at in [
        "",
        "-1",
        "4294967296",
        "0x01",
        "0xgg00000000000000000000000000000000000000000000000000000000000000",
    ] {
        let mut client = client(&uri, &task).await;
        client.set_header("shukuzo-at", at);
        for result in [
            task.wait("the Flight query executes", client.execute("SELECT 1".into(), None)).await,
            task.wait("the Flight catalogs return", client.get_catalogs()).await,
        ] {
            let error = result.unwrap_err();
            let FlightError::Tonic(status) = error else { panic!("wire status: {error}") };
            assert_eq!(status.code(), Code::InvalidArgument);
            assert!(status.message().contains("UInt32 number or 0x-prefixed 32-byte hash"));
        }
    }
    let mut client = client(&uri, &task).await;
    client.set_header("shukuzo-at", heads[0].header().number.to_string());
    client.set_header("shukuzo-after", "100");
    for result in [
        task.wait("the Flight query executes", client.execute("SELECT 1".into(), None)).await,
        task.wait("the Flight catalogs return", client.get_catalogs()).await,
    ] {
        let error = result.unwrap_err();
        let FlightError::Tonic(status) = error else { panic!("wire status: {error}") };
        assert_eq!(status.code(), Code::InvalidArgument);
        assert_eq!(
            status.message(),
            "unknown request metadata shukuzo-after; Flight SQL reads shukuzo-at"
        );
    }
    drop(client);
    task.abort();
    assert!(task.stopped().await.unwrap_err().is_cancelled());
}

/// The first-request deadline `flight_kept_queries_leave_capacity_for_other_connections` waits out; its idle
/// sockets expire independently of active connections from the same address.
const FIRST_REQUEST: Duration = Duration::from_millis(500);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flight_kept_queries_leave_capacity_for_other_connections() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, _) = restored(directory.path());
    // reason: a dual-stack listener sees the IPv4 and IPv6 loopback clients as two peers.
    let listener = TcpListener::bind("[::]:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let task = Serving::new(async move {
        flight::serve(
            vec![listener],
            Server::new(Arc::new(Head::new(store)), 64 << 20, MAX_TICKETS, None).with_serving(
                Arc::new(tokio::sync::Semaphore::new(MAX_TICKETS)),
                shukuzo_node::service::TARGET,
            ),
            FIRST_REQUEST,
            Duration::from_secs(600),
            16 << 20,
            shukuzo_store::SeedableRandomState::fixed(),
        )
        .await
        .unwrap();
    });
    let (holder, other) = (format!("http://127.0.0.1:{port}"), format!("http://[::1]:{port}"));
    let mut idle = Vec::new();
    // reason: the idle sockets, two kept connections and one more fill the address's share.
    for _ in 0..PEER_CONNECTIONS - 3 {
        idle.push(
            task.wait(
                "the idle Flight socket connects",
                tokio::net::TcpStream::connect(("127.0.0.1", port)),
            )
            .await
            .unwrap(),
        );
    }
    let mut held = Vec::new();
    let mut tickets = Vec::new();
    for _ in 0..2 {
        let mut connection = client(&holder, &task).await;
        for _ in 0..CONNECTION_QUERIES {
            tickets.push(
                task.wait("the Flight query executes", connection.execute("SELECT 1".into(), None))
                    .await
                    .unwrap(),
            );
        }
        let refused = task
            .wait("the Flight query executes", connection.execute("SELECT 1".into(), None))
            .await
            .unwrap_err();
        assert!(
            refused.to_string().contains(&format!(
                "a Flight connection holds at most {CONNECTION_QUERIES} queries, unused tickets included"
            )),
            "{refused}"
        );
        held.push(connection);
    }
    let (mut same_address, same_info) = attempt(&holder, "SELECT 9", &task).await.unwrap();
    assert_eq!(rows(&mut same_address, same_info, &task).await.len(), 1);
    drop(same_address);
    let mut served = client(&other, &task).await;
    let info = task
        .wait("the Flight query executes", served.execute("SELECT 7 AS value".into(), None))
        .await
        .unwrap();
    assert_eq!(
        rows(&mut served, info, &task).await[0]
            .column(0)
            .as_primitive::<arrow::datatypes::Int64Type>()
            .value(0),
        7
    );
    // reason: a socket that sends no request is closed at the first-request deadline.
    // The server's own HTTP/2 settings arrive first; a close or reset follows at the deadline.
    for socket in &mut idle {
        let mut received = Vec::new();
        if let Err(error) =
            tokio::time::timeout(FIRST_REQUEST * 2, socket.read_to_end(&mut received))
                .await
                .expect("an idle socket outlived its first-request deadline")
        {
            assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
        }
    }
    drop(idle);
    // reason: an ended idle socket leaves connection capacity available.
    let mut returned = None;
    wait::eventually(
        "the idle sockets' share returned",
        shukuzo_test_utils::process::PROGRESS,
        || "the last capacity request was refused".to_owned(),
        task.died(),
        async || {
            match attempt(&holder, "SELECT 8 AS value", &task).await {
                Ok(attempted) => returned = Some(attempted),
                Err(error) => assert!(error.contains(TRANSPORT), "{error}"),
            }
            returned.is_some()
        },
    )
    .await;
    let (mut returned, info) = returned.unwrap();
    assert_eq!(rows(&mut returned, info, &task).await.len(), 1);
    drop((tickets, held, served, returned));
    task.abort();
}

/// One address takes connections and tickets until it is refused; it holds at most its share, and
/// another address is served beside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flight_peers_cannot_exhaust_the_process() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, _) = store(directory.path());
    // reason: one listener per family, as the node binds them, sees the IPv4 and IPv6 loopback
    // clients as two addresses.
    let (ipv4, ipv6) = (
        TcpListener::bind("127.0.0.1:0").await.unwrap(),
        TcpListener::bind("[::1]:0").await.unwrap(),
    );
    let holder_address = ipv4.local_addr().unwrap();
    let (holder, other) =
        (format!("http://{holder_address}"), format!("http://{}", ipv6.local_addr().unwrap()));
    let task = Serving::new(async move {
        flight::serve(
            vec![ipv4, ipv6],
            Server::new(Arc::new(Head::new(store)), 64 << 20, MAX_TICKETS, None).with_serving(
                Arc::new(tokio::sync::Semaphore::new(MAX_TICKETS)),
                shukuzo_node::service::TARGET,
            ),
            Duration::from_secs(10),
            Duration::from_secs(600),
            16 << 20,
            shukuzo_store::SeedableRandomState::fixed(),
        )
        .await
        .unwrap();
    });
    let mut held = Vec::new();
    let mut tickets = Vec::new();
    let issued = core::cell::Cell::new(0_usize);
    let refused = wait::value(
        "the peer reaches its connection or ticket share",
        shukuzo_test_utils::process::PROGRESS,
        || format!("{} tickets issued without a refusal", issued.get()),
        task.died(),
        async {
            loop {
                assert!(held.len() < MAX_CONNECTIONS, "one address held every connection");
                let opened = tokio::time::timeout(wait::ANSWER, async {
                    let channel =
                        match Channel::from_shared(holder.clone()).unwrap().connect().await {
                            Ok(channel) => channel,
                            // reason: a refusal at connect states the transport error in its debug form, as a
                            // refused request's status does.
                            Err(error) => return Err(format!("{error:?}")),
                        };
                    let mut connection = FlightSqlServiceClient::new(channel);
                    let ended = loop {
                        match connection.execute("SELECT 1".into(), None).await {
                            Ok(info) => {
                                tickets.push(info);
                                issued.set(tickets.len());
                            }
                            Err(error) => break error.to_string(),
                        }
                    };
                    Ok((connection, ended))
                })
                .await;
                let (connection, ended) = match opened {
                    Ok(Ok(opened)) => opened,
                    Ok(Err(refused)) => break refused,
                    // reason: a client whose connection closes before its request leaves reconnects, and
                    // each new connection is refused again, so a refused client can wait without an error;
                    // the server's own close of a new socket shows the refusal.
                    Err(_) => {
                        assert!(
                            !admits(holder_address).await,
                            "an unanswered connection was admitted"
                        );
                        // reason: the refusal is the address's share, not a closing server, when
                        // releasing one of its held connections makes the same address admissible.
                        drop(held.pop().expect("the address's share is held by its connections"));
                        wait::eventually(
                            "a released connection's place admits a new socket",
                            wait::ANSWER,
                            || "the address's share stayed full".to_owned(),
                            task.died(),
                            async || admits(holder_address).await,
                        )
                        .await;
                        break CLOSED_AT_ACCEPT.to_owned();
                    }
                };
                if ended.contains(TRANSPORT) {
                    break ended;
                }
                held.push(connection);
            }
        },
    )
    .await;
    assert!(refused.contains(TRANSPORT) || refused == CLOSED_AT_ACCEPT, "{refused}");
    assert!(held.len() <= PEER_CONNECTIONS, "one address held {} connections", held.len());
    assert!(
        tickets.len() <= MAX_TICKETS / 2,
        "one address held {} of {MAX_TICKETS} tickets",
        tickets.len()
    );
    let mut served = client(&other, &task).await;
    let info = task
        .wait("the Flight query executes", served.execute("SELECT 7 AS value".into(), None))
        .await
        .unwrap();
    assert_eq!(
        rows(&mut served, info, &task).await[0]
            .column(0)
            .as_primitive::<arrow::datatypes::Int64Type>()
            .value(0),
        7
    );
    drop((tickets, held));
    // reason: the server returns a closed connection's place to its address's share.
    let mut returned = None;
    wait::eventually(
        "the closed connections' share returned",
        shukuzo_test_utils::process::PROGRESS,
        || "the last capacity request was refused".to_owned(),
        task.died(),
        async || {
            match attempt(&holder, "SELECT 8 AS value", &task).await {
                Ok(attempted) => returned = Some(attempted),
                Err(error) => assert!(error.contains(TRANSPORT), "{error}"),
            }
            returned.is_some()
        },
    )
    .await;
    let (mut returned, info) = returned.unwrap();
    assert_eq!(rows(&mut returned, info, &task).await.len(), 1);
    drop((served, returned));
    task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flight_permits_queries_by_their_pools() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, _) = restored(directory.path());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    let task = Serving::new(async move {
        flight::serve(
            vec![listener],
            Server::new(Arc::new(Head::new(store)), 64 << 20, 1, None),
            Duration::from_secs(10),
            Duration::from_secs(60),
            16 << 20,
            shukuzo_store::SeedableRandomState::fixed(),
        )
        .await
        .unwrap();
    });
    let mut client = client(&uri, &task).await;
    let held = task
        .wait("the Flight query executes", client.execute("SELECT 1".into(), None))
        .await
        .unwrap();
    let refused = task
        .wait("the Flight query executes", client.execute("SELECT 2".into(), None))
        .await
        .unwrap_err();
    let assert_slot_limit = |refused: FlightError| {
        let FlightError::Tonic(status) = refused else {
            panic!("query admission preserves the Flight status: {refused}")
        };
        assert_eq!(status.code(), Code::ResourceExhausted);
        assert_eq!(status.message(), "Flight query slot limit 1 reached");
    };
    assert_slot_limit(refused);
    // reason: a call the head's declarations answer plans no query, so it holds no pool.
    let info = task
        .wait(
            "the Flight SQL information returns",
            client.get_sql_info(vec![SqlInfo::FlightSqlServerReadOnly]),
        )
        .await
        .unwrap();
    assert_eq!(rows(&mut client, info, &task).await[0].num_rows(), 1);
    let info = task.wait("the Flight table types return", client.get_table_types()).await.unwrap();
    assert_eq!(rows(&mut client, info, &task).await[0].num_rows(), 1);
    let info = task.wait("the Flight catalogs return", client.get_catalogs()).await.unwrap();
    assert_eq!(rows(&mut client, info, &task).await[0].num_rows(), 1);
    let info = task
        .wait(
            "the Flight database schemas return",
            client.get_db_schemas(CommandGetDbSchemas {
                catalog: None,
                db_schema_filter_pattern: None,
            }),
        )
        .await
        .unwrap();
    assert!(rows(&mut client, info, &task).await[0].num_rows() > 0);
    for include_schema in [false, true] {
        let info = task
            .wait(
                "the Flight tables return",
                client.get_tables(CommandGetTables {
                    catalog: None,
                    db_schema_filter_pattern: None,
                    table_name_filter_pattern: None,
                    table_types: Vec::new(),
                    include_schema,
                }),
            )
            .await
            .unwrap();
        assert!(rows(&mut client, info, &task).await[0].num_rows() > 0);
    }
    assert_eq!(rows(&mut client, held, &task).await.len(), 1);
    // reason: the server drops a finished result's stream, and with it its permit, after the
    // client has read the stream's end; until then the one refusal answers.
    let mut released = None;
    wait::eventually(
        "a finished result releases its permit",
        shukuzo_test_utils::process::PROGRESS,
        || "the last capacity request was refused".to_owned(),
        task.died(),
        async || {
            match client.execute("SELECT 3".into(), None).await {
                Ok(info) => released = Some(info),
                Err(error) => assert_slot_limit(error),
            }
            released.is_some()
        },
    )
    .await;
    let released = released.unwrap();
    assert_eq!(rows(&mut client, released, &task).await.len(), 1);
    drop(client);
    task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flight_messages_respect_client_limits() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, _) = store(directory.path());
    let (uri, task) = start(Arc::clone(&store), 64 << 20, Duration::from_secs(600)).await;
    let mut client = client(&uri, &task).await;
    let info = task
        .wait(
            "the Flight query executes",
            client.execute(
                format!("SELECT '{}' AS value FROM generate_series(1, 10000)", "x".repeat(1024)),
                None,
            ),
        )
        .await
        .unwrap();
    let rows = rows(&mut client, info, &task).await;
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 10_000);
    drop(client);
    task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wire_errors_preserve_class() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, _) = store(directory.path());
    let (uri, task) = start(store, 64 << 20, Duration::from_secs(60)).await;
    let unknown = H256::repeat_byte(0xAB);
    for (at, sql, code) in [
        (None, "SELEC 1", Code::InvalidArgument),
        (Some(format!("{unknown:#x}")), "SELECT 1", Code::NotFound),
        (Some(u32::MAX.to_string()), "SELECT 1", Code::NotFound),
    ] {
        let mut client = client(&uri, &task).await;
        if let Some(at) = at {
            client.set_header("shukuzo-at", at);
        }
        let error = task
            .wait("the Flight query executes", client.execute(sql.into(), None))
            .await
            .unwrap_err();
        let FlightError::Tonic(status) = error else { panic!("{error}") };
        assert_eq!(status.code(), code, "{sql}: {status}");
    }
    task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tables_match_with_and_without_schema() {
    let directory = shukuzo_test_utils::directory::scratch();
    let (store, _) = store(directory.path());
    let (uri, task) = start(store, 64 << 20, Duration::from_secs(60)).await;
    let mut client = client(&uri, &task).await;
    for (schema, table, types) in [
        (None, None, Vec::new()),
        (Some("Ledger"), None, Vec::new()),
        (None, Some("block%"), vec!["VIEW".to_owned()]),
        (None, None, vec!["TABLE".to_owned()]),
    ] {
        let mut listed = Vec::new();
        for include_schema in [false, true] {
            let info = task
                .wait(
                    "the Flight tables return",
                    client.get_tables(CommandGetTables {
                        catalog: None,
                        db_schema_filter_pattern: schema.map(Into::into),
                        table_name_filter_pattern: table.map(Into::into),
                        table_types: types.clone(),
                        include_schema,
                    }),
                )
                .await
                .unwrap();
            let batch = arrow::compute::concat_batches(
                &info.clone().try_decode_schema().unwrap().into(),
                &rows(&mut client, info, &task).await,
            )
            .unwrap();
            assert_eq!(batch.num_columns(), 4 + usize::from(include_schema));
            listed.push(batch.project(&[0, 1, 2, 3]).unwrap());
            if include_schema {
                for row in 0..batch.num_rows() {
                    let stored = Schema::try_from(arrow_flight::IpcMessage(
                        batch.column(4).as_binary::<i32>().value(row).to_vec().into(),
                    ))
                    .unwrap();
                    assert!(!stored.fields().is_empty());
                }
            }
        }
        assert_eq!(listed[0], listed[1], "{schema:?} {table:?} {types:?}");
    }
    drop(client);
    task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cumulative_parameter_limits_preserve_the_previous_binding() {
    tokio::time::timeout(wait::ANSWER, async {
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, _) = store(directory.path());
        let (uri, task) = start(store, 64 << 20, Duration::from_secs(60)).await;
        let mut client = client(&uri, &task).await;
        let action = ActionCreatePreparedStatementRequest {
            query: "SELECT $1".into(),
            transaction_id: None,
        };
        let mut response = task
            .wait(
                "the prepared statement is created",
                client.inner_mut().do_action(Action {
                    // claim(raw-identifier): `Action` is Arrow Flight's struct and spells this field `type`
                    r#type: "CreatePreparedStatement".into(),
                    body: action.as_any().encode_to_vec().into(),
                }),
            )
            .await
            .unwrap()
            .into_inner();
        let body = task
            .wait("the prepared statement's handle arrives", response.message())
            .await
            .unwrap()
            .unwrap()
            .body;
        let prepared = Any::decode(body)
            .unwrap()
            .unpack::<ActionCreatePreparedStatementResult>()
            .unwrap()
            .unwrap();
        let descriptor = FlightDescriptor::new_cmd(
            CommandPreparedStatementQuery {
                prepared_statement_handle: prepared.prepared_statement_handle,
            }
            .as_any()
            .encode_to_vec(),
        );
        let messages = |value: &[u8]| {
            let column: ArrayRef = Arc::new(BinaryArray::from(vec![value]));
            let batch = RecordBatch::try_from_iter([("value", column)]).unwrap();
            let options = IpcWriteOptions::default();
            let mut dictionaries = DictionaryTracker::new(false);
            let mut schema: FlightData = IpcDataGenerator::default()
                .schema_to_bytes_with_dictionary_tracker(
                    batch.schema().as_ref(),
                    &mut dictionaries,
                    &options,
                )
                .into();
            schema.flight_descriptor = Some(descriptor.clone());
            let (dictionaries, data) = IpcDataGenerator::default()
                .encode(&batch, &mut dictionaries, &options, &mut IpcWriteContext::default())
                .unwrap();
            assert!(dictionaries.is_empty());
            vec![schema, FlightData::from(data)]
        };
        let mut bound = task
            .wait(
                "the previous parameters are uploaded",
                client.inner_mut().do_put(futures::stream::iter(messages(b"previous"))),
            )
            .await
            .unwrap()
            .into_inner();
        assert!(
            task.wait("the previous parameter binding is acknowledged", bound.message())
                .await
                .unwrap()
                .is_some()
        );

        let mut wire = messages(b"wire");
        for message in &mut wire {
            message.app_metadata = vec![0; MAX_MESSAGE_BYTES / 2].into();
        }
        assert!(wire.iter().map(Message::encoded_len).sum::<usize>() > MAX_MESSAGE_BYTES);

        let mut decoded = messages(&vec![7; 3 * MAX_MESSAGE_BYTES / 4]);
        let mut header = decoded[1].data_header.to_vec();
        let message = arrow::ipc::root_as_message(&header).unwrap();
        let buffers = message.header_as_record_batch().unwrap().buffers().unwrap();
        assert_eq!(buffers.len(), 3);
        let at = header
            .windows(buffers.bytes().len())
            .position(|bytes| bytes == buffers.bytes())
            .unwrap();
        let values = buffers.get(2).0;
        header[at..at + values.len()].copy_from_slice(&values);
        decoded[1].data_header = header.into();
        assert!(decoded.iter().map(Message::encoded_len).sum::<usize>() < MAX_MESSAGE_BYTES);
        let message = arrow::ipc::root_as_message(&decoded[1].data_header).unwrap();
        let buffers = message.header_as_record_batch().unwrap().buffers().unwrap();
        assert!(
            buffers.iter().map(|buffer| buffer.length() as usize).sum::<usize>()
                > MAX_MESSAGE_BYTES
        );

        for (messages, refused) in [(wire, "wire bytes"), (decoded, "decoded buffer bytes")] {
            assert!(messages.iter().all(|message| message.encoded_len() < MAX_MESSAGE_BYTES));
            let error = task
                .wait(
                    "the oversized parameter binding is refused",
                    client.inner_mut().do_put(futures::stream::iter(messages)),
                )
                .await
                .unwrap_err();
            assert_eq!(error.code(), Code::ResourceExhausted);
            assert!(error.message().contains(refused), "{error}");
            let info = task
                .wait(
                    "the previous parameter binding executes",
                    client.inner_mut().get_flight_info(descriptor.clone()),
                )
                .await
                .unwrap()
                .into_inner();
            let batches = rows(&mut client, info, &task).await;
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].num_rows(), 1);
            assert_eq!(batches[0].column(0).as_binary::<i32>().value(0), b"previous");
        }
        drop(client);
        task.abort();
        assert!(task.stopped().await.unwrap_err().is_cancelled());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn flight_cancellation_refuses_foreign_or_malformed_tickets_atomically() {
    use arrow_flight::decode::FlightRecordBatchStream;

    fn clocked<T>(value: T, connection: &Arc<Connection>) -> Request<T> {
        let mut request = Request::new(value);
        let _ = request.extensions_mut().insert(Arc::clone(connection));
        let _ = request
            .extensions_mut()
            .insert(Clock::new(|| SystemTime::UNIX_EPOCH + Duration::from_secs(1000)));
        request
    }

    tokio::time::timeout(wait::ANSWER, async {
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, _) = store(directory.path());
        let server = Server::new(Arc::new(Head::new(store)), 4 << 20, 4, None);
        let owner = Arc::new(Connection::new(16 << 20));
        let other = Arc::new(Connection::new(16 << 20));
        let describe = |query| {
            FlightDescriptor::new_cmd(
                CommandStatementQuery { query, transaction_id: None }.as_any().encode_to_vec(),
            )
        };
        let owned = server
            .get_flight_info(clocked(describe("SELECT 7 AS value".into()), &owner))
            .await
            .unwrap()
            .into_inner();
        let foreign = server
            .get_flight_info(clocked(describe("SELECT 9 AS value".into()), &other))
            .await
            .unwrap()
            .into_inner();
        let mut empty = owned.clone();
        empty.endpoint.clear();
        let mut missing = owned.clone();
        missing.endpoint[0].ticket = None;
        let mut malformed = owned.clone();
        malformed.endpoint[0].ticket = Some(Ticket::new(vec![0xFF]));
        let mut wrong_command = owned.clone();
        wrong_command.endpoint[0].ticket = Some(Ticket::new(
            CommandStatementQuery { query: "SELECT 1".into(), transaction_id: None }
                .as_any()
                .encode_to_vec(),
        ));
        let mut short = owned.clone();
        short.endpoint[0].ticket = Some(Ticket::new(
            TicketStatementQuery { statement_handle: vec![0].into() }.as_any().encode_to_vec(),
        ));
        let mut unknown_handle = vec![0; 20];
        unknown_handle[..8].copy_from_slice(&u64::MAX.to_be_bytes());
        let mut unknown = owned.clone();
        unknown.endpoint[0].ticket = Some(Ticket::new(
            TicketStatementQuery { statement_handle: unknown_handle.into() }
                .as_any()
                .encode_to_vec(),
        ));
        let mixed = |second: &FlightInfo| {
            let mut info = owned.clone();
            info.endpoint.extend(second.endpoint.clone());
            info
        };
        for (info, expected) in [
            (None, Code::InvalidArgument),
            (Some(empty), Code::NotFound),
            (Some(foreign.clone()), Code::NotFound),
            (Some(mixed(&foreign)), Code::NotFound),
            (Some(mixed(&unknown)), Code::NotFound),
            (Some(mixed(&missing)), Code::InvalidArgument),
            (Some(mixed(&malformed)), Code::InvalidArgument),
            (Some(mixed(&wrong_command)), Code::InvalidArgument),
            (Some(mixed(&short)), Code::InvalidArgument),
        ] {
            let result = server
                .do_action(clocked(
                    Action::new(
                        "CancelFlightInfo",
                        CancelFlightInfoRequest { info }.encode_to_vec(),
                    ),
                    &owner,
                ))
                .await;
            let Err(error) = result else {
                panic!("invalid cancellation succeeded");
            };
            assert_eq!(error.code(), expected, "{error}");
        }
        for (connection, info, expected) in [(&owner, owned, "7"), (&other, foreign, "9")] {
            let response =
                server.do_get(clocked(ticket(&info), connection)).await.unwrap().into_inner();
            let batches =
                FlightRecordBatchStream::new_from_flight_data(response.map_err(FlightError::from))
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap();
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].num_rows(), 1);
            assert_eq!(
                arrow::util::display::array_value_to_string(batches[0].column(0), 0).unwrap(),
                expected,
            );
        }
        let info = server
            .get_flight_info(clocked(describe("SELECT 11".into()), &owner))
            .await
            .unwrap()
            .into_inner();
        let cancelled = ticket(&info);
        let mut result = server
            .do_action(clocked(
                Action::new("CancelFlightInfo", CancelFlightInfoRequest::new(info).encode_to_vec()),
                &owner,
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            CancelFlightInfoResult::decode(result.try_next().await.unwrap().unwrap().body)
                .unwrap()
                .status,
            CancelStatus::Cancelled as i32,
        );
        assert!(result.try_next().await.unwrap().is_none());
        let Err(error) = server.do_get(clocked(cancelled, &owner)).await else {
            panic!("cancelled ticket remained usable");
        };
        assert_eq!(error.code(), Code::NotFound);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn flight_refuses_present_transaction_ids_at_every_statement_entry() {
    fn clocked<T>(value: T, connection: &Arc<Connection>) -> Request<T> {
        let mut request = Request::new(value);
        let _ = request.extensions_mut().insert(Arc::clone(connection));
        let _ = request
            .extensions_mut()
            .insert(Clock::new(|| SystemTime::UNIX_EPOCH + Duration::from_secs(1000)));
        request
    }

    fn checked<T>(result: Result<T, Status>, transactional: bool) {
        match (result, transactional) {
            (Ok(_), false) => {}
            (Err(error), true) => {
                assert_eq!(error.code(), Code::Unimplemented);
                assert_eq!(error.message(), "read-only Flight SQL has no transactions");
            }
            (Ok(_), true) => panic!("statement accepted a transaction"),
            (Err(error), false) => panic!("statement without a transaction was refused: {error}"),
        }
    }

    tokio::time::timeout(wait::ANSWER, async {
        let directory = shukuzo_test_utils::directory::scratch();
        let (store, _) = store(directory.path());
        let server = Server::new(Arc::new(Head::new(store)), 4 << 20, 4, None);
        let connection = Arc::new(Connection::new(16 << 20));
        for transaction_id in
            [None, Some(bytes::Bytes::new()), Some(bytes::Bytes::from_static(&[1, 2, 3])), None]
        {
            let transactional = transaction_id.is_some();
            let descriptor = FlightDescriptor::new_cmd(
                CommandStatementQuery {
                    query: "SELECT 1".into(),
                    transaction_id: transaction_id.clone(),
                }
                .as_any()
                .encode_to_vec(),
            );
            checked(
                server.get_schema(clocked(descriptor.clone(), &connection)).await,
                transactional,
            );
            checked(server.get_flight_info(clocked(descriptor, &connection)).await, transactional);
            let prepared =
                ActionCreatePreparedStatementRequest { query: "SELECT 1".into(), transaction_id };
            checked(
                server
                    .do_action(clocked(
                        Action::new("CreatePreparedStatement", prepared.as_any().encode_to_vec()),
                        &connection,
                    ))
                    .await,
                transactional,
            );
        }
    })
    .await
    .unwrap();
}
