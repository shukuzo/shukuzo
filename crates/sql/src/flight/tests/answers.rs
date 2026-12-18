use std::sync::Arc;

use arrow::array::{Array as _, AsArray as _, RecordBatch, StringArray};
use arrow::compute;
use arrow::datatypes::{DataType, Field, Int32Type, Schema};
use arrow::ipc::MessageHeader;
use arrow_flight::FlightDescriptor;
use arrow_flight::decode::{DecodedPayload, FlightDataDecoder};
use arrow_flight::flight_service_server::FlightService as _;
use arrow_flight::sql::{
    Any, CommandGetCatalogs, CommandGetCrossReference, CommandGetExportedKeys,
    CommandGetImportedKeys, CommandGetPrimaryKeys, CommandGetXdbcTypeInfo, ProstMessageExt as _,
    XdbcDataType,
};
use datafusion::catalog::{
    CatalogProvider as _, CatalogProviderList, MemTable, MemoryCatalogProvider,
    MemoryCatalogProviderList, MemorySchemaProvider, SchemaProvider as _,
};
use datafusion::common::{Constraint, Constraints};
use datafusion::execution::memory_pool::MemoryPool;
use futures::TryStreamExt as _;
use prost::Message as _;
use tonic::Request;

use crate::flight::{self, Server, tests};
use crate::history;
use crate::session::Head;

async fn discovery(server: &Server, command: Any) -> RecordBatch {
    let descriptor = FlightDescriptor::new_cmd(command.encode_to_vec());
    let schema = server.get_schema(Request::new(descriptor.clone())).await.unwrap().into_inner();
    let schema = Arc::new(Schema::try_from(schema).unwrap());
    let mut info = server.get_flight_info(Request::new(descriptor)).await.unwrap().into_inner();
    assert!(info.app_metadata.is_empty());
    let ticket = info.endpoint.pop().unwrap().ticket.unwrap();
    assert_eq!(*schema, info.try_decode_schema().unwrap());
    let data = server.do_get(Request::new(ticket)).await.unwrap().into_inner();
    let mut messages = FlightDataDecoder::new(data.map_err(Into::into));
    let mut batches = Vec::new();
    while let Some(message) = messages.try_next().await.unwrap() {
        assert_eq!(message.app_metadata().len(), 0);
        match message.payload {
            DecodedPayload::Schema(sent) => {
                assert_eq!(sent.fields(), schema.fields());
                assert!(tests::status(&sent)["head"].is_object());
            }
            DecodedPayload::RecordBatch(batch) => batches.push(batch),
            DecodedPayload::None => panic!("discovery sends only schema and batches"),
        }
    }
    compute::concat_batches(&schema, &batches).unwrap()
}

#[tokio::test]
async fn type_info_orders_the_sql_families_and_filters_by_code() {
    let (_scratch, store) = history::tests::genesis_store(1);
    let server = Server::new(
        Arc::new(Head::new(store)),
        64 << 20,
        1 << 30,
        None,
        tokio::runtime::Handle::current(),
    );
    let all = discovery(&server, CommandGetXdbcTypeInfo { data_type: None }.as_any()).await;
    assert_eq!(all.num_columns(), 19);
    assert_eq!(
        all.column(0).as_string::<i32>().iter().collect::<Vec<_>>(),
        [
            "boolean",
            "bytes",
            "bytes(32)",
            "list",
            "struct",
            "decimal(39, 0)",
            "integer",
            "account",
            "text",
            "timestamp"
        ]
        .map(Some)
    );
    assert_eq!(
        all.column(1).as_primitive::<Int32Type>().values().as_ref(),
        &[-7, -3, -2, 0, 0, 3, 4, 12, 12, 93]
    );
    let data_type = Some(i32::from(XdbcDataType::XdbcVarchar));
    let text = discovery(&server, CommandGetXdbcTypeInfo { data_type }.as_any()).await;
    assert_eq!(text, all.slice(7, 2));
}

#[tokio::test]
async fn reference_commands_share_the_empty_foreign_key_schema() {
    let (_scratch, store) = history::tests::genesis_store(1);
    let server = Server::new(
        Arc::new(Head::new(store)),
        64 << 20,
        1 << 30,
        None,
        tokio::runtime::Handle::current(),
    );
    for command in [
        CommandGetImportedKeys { catalog: None, db_schema: None, table: String::from("Map") }
            .as_any(),
        CommandGetExportedKeys { catalog: None, db_schema: None, table: String::from("Map") }
            .as_any(),
        CommandGetCrossReference {
            pk_catalog: None,
            pk_db_schema: None,
            pk_table: String::from("Map"),
            fk_catalog: None,
            fk_db_schema: None,
            fk_table: String::from("Blobs"),
        }
        .as_any(),
    ] {
        let result = discovery(&server, command).await;
        assert_eq!(result.num_rows(), 0);
        let schema = result.schema();
        assert_eq!(
            schema.fields().iter().map(|field| field.name().as_str()).collect::<Vec<_>>(),
            [
                "pk_catalog_name",
                "pk_db_schema_name",
                "pk_table_name",
                "pk_column_name",
                "fk_catalog_name",
                "fk_db_schema_name",
                "fk_table_name",
                "fk_column_name",
                "key_sequence",
                "fk_key_name",
                "pk_key_name",
                "update_rule",
                "delete_rule"
            ]
        );
        for (index, field) in schema.fields().iter().enumerate() {
            let kind = match index {
                8 => DataType::Int32,
                11 | 12 => DataType::UInt8,
                _ => DataType::Utf8,
            };
            assert_eq!(field.data_type(), &kind);
            assert_eq!(field.is_nullable(), matches!(index, 0 | 1 | 4 | 5 | 9 | 10));
        }
    }
}

#[tokio::test]
async fn primary_keys_use_constraint_order_and_exact_names() {
    let (_scratch, store) = history::tests::genesis_store(1);
    let server = Server::new(
        Arc::new(Head::new(store)),
        64 << 20,
        1 << 30,
        None,
        tokio::runtime::Handle::current(),
    );
    let mut command =
        CommandGetPrimaryKeys { catalog: None, db_schema: None, table: String::from("blocks") };
    let empty = discovery(&server, command.as_any()).await;
    assert_eq!(empty.num_rows(), 0);
    assert_eq!(
        *empty.schema(),
        Schema::new(vec![
            Field::new("catalog_name", DataType::Utf8, true),
            Field::new("db_schema_name", DataType::Utf8, true),
            Field::new("table_name", DataType::Utf8, false),
            Field::new("column_name", DataType::Utf8, false),
            Field::new("key_name", DataType::Utf8, true),
            Field::new("key_sequence", DataType::Int32, false),
        ])
    );

    let catalogs: Arc<dyn CatalogProviderList> = Arc::new(MemoryCatalogProviderList::new());
    let table = MemTable::try_new(
        Arc::new(Schema::new(vec![
            Field::new("second", DataType::UInt32, false),
            Field::new("first", DataType::UInt32, false),
        ])),
        vec![Vec::new()],
    )
    .unwrap()
    .with_constraints(Constraints::new_unverified(vec![
        Constraint::Unique(vec![0]),
        Constraint::PrimaryKey(vec![1, 0]),
    ]));
    let schema = Arc::new(MemorySchemaProvider::new());
    command.table = String::from("Map");
    let _ = schema.register_table(command.table.clone(), Arc::new(table)).unwrap();
    for name in ["z", "a"] {
        let catalog = MemoryCatalogProvider::new();
        let _ =
            catalog.register_schema("Ledger", Arc::<MemorySchemaProvider>::clone(&schema)).unwrap();
        let _ = catalogs.register_catalog(String::from(name), Arc::new(catalog));
    }
    let all = flight::primary_keys(&catalogs, command.clone()).await.unwrap();
    assert_eq!(
        all.column(0).as_string::<i32>().iter().collect::<Vec<_>>(),
        ["a", "a", "z", "z"].map(Some)
    );
    assert_eq!(
        all.column(3).as_string::<i32>().iter().collect::<Vec<_>>(),
        ["first", "second", "first", "second"].map(Some)
    );
    assert_eq!(all.column(4).null_count(), 4);
    assert_eq!(all.column(5).as_primitive::<Int32Type>().values().as_ref(), &[1, 2, 1, 2]);
    command.catalog = Some(String::from("z"));
    command.db_schema = Some(String::from("Ledger"));
    assert_eq!(flight::primary_keys(&catalogs, command.clone()).await.unwrap(), all.slice(2, 2));
    command.db_schema = Some(String::from("Led%"));
    assert_eq!(flight::primary_keys(&catalogs, command).await.unwrap(), empty);
}

#[tokio::test]
async fn discovery_lists_the_installed_catalogs_and_declared_point_keys() {
    let built = history::tests::slice::build(32);
    let server = Server::new(
        Arc::new(Head::new(built.store)),
        64 << 20,
        1 << 30,
        None,
        tokio::runtime::Handle::current(),
    );
    let (session, _charge) =
        server.planning.session(&server.planning.declared(None).unwrap(), None).unwrap();
    let state = session.state();
    let mut names = state.catalog_list().catalog_names();
    names.sort_unstable();
    let catalogs = discovery(&server, CommandGetCatalogs {}.as_any()).await;
    assert_eq!(catalogs.column(0).as_string::<i32>(), &StringArray::from_iter_values(names));

    let command = CommandGetPrimaryKeys {
        catalog: None,
        db_schema: Some(String::from("SubtensorModule")),
        table: String::from("Keys"),
    };
    let keys = discovery(&server, command.as_any()).await;
    let catalog = state.config_options().catalog.default_catalog.as_str();
    for (index, expected) in [[catalog; 2], ["SubtensorModule"; 2], ["Keys"; 2], ["key_0", "key_1"]]
        .into_iter()
        .enumerate()
    {
        assert_eq!(keys.column(index).as_string::<i32>(), &StringArray::from_iter_values(expected));
    }
    assert_eq!(keys.column(4).null_count(), 2);
    assert_eq!(keys.column(5).as_primitive::<Int32Type>().values().as_ref(), &[1, 2]);

    let first = shukuzo_test_support::slice::slice().first.0.number + 1;
    let point = format!(
        "SELECT key_0 FROM SubtensorModule.Keys VERSION AS OF {first} WHERE key_0 = 1 AND key_1 = 2"
    );
    let detail = format!(
        "SubtensorModule.Keys block {first} (1 block), key given, where key_0 = UInt16(1) AND key_1 = UInt16(2)"
    );
    explain(&server, &point, &[("reads", &detail), ("holds", "nothing")]).await;
    let events = format!("SELECT block FROM events(X'{}') WHERE block = {first}", "03".repeat(32));
    let detail = format!("events block {first} (1 block), index key given");
    explain(&server, &events, &[("reads", &detail), ("holds", "nothing")]).await;
    let first = shukuzo_store::import::keys_after(first);
    let keys = format!("SELECT block FROM keys(X'{}') WHERE block = {first}", "03".repeat(32));
    let detail = format!("keys block {first} (1 block), index key given");
    explain(&server, &keys, &[("reads", &detail), ("holds", "nothing")]).await;

    let first = first.next_multiple_of(32);
    let last = first + 99;
    let changes = format!(
        "(SELECT block FROM changes.SubtensorModule.Keys WHERE block BETWEEN {first} AND {last})"
    );
    let detail = format!("SubtensorModule.Keys blocks {first} to {last} (100 blocks)");
    explain(
        &server,
        &format!("SELECT block FROM {changes}"),
        &[("reads", &detail), ("holds", "nothing")],
    )
    .await;

    let sql = format!(
        "SELECT value, block FROM changes.SubtensorModule.Keys WHERE block BETWEEN {first} AND {last} \
         ORDER BY value, block LIMIT 5"
    );
    let filtered = format!("{detail}, filter on several keys computed during execution");
    explain(&server, &sql, &[("reads", &filtered), ("holds", "nothing")]).await;

    let low = first + 4;
    let high = first + 94;
    let sql = format!("SELECT block FROM {changes} WHERE block = {low} OR block = {high}");
    let sparse = format!(
        "SubtensorModule.Keys blocks {low}, {high} (2 blocks), where block = UInt32({low}) OR block = UInt32({high})"
    );
    explain(&server, &sql, &[("reads", &sparse), ("holds", "nothing")]).await;

    let sql = format!(
        r#"SELECT extensions FROM extrinsics WHERE block BETWEEN {low} AND {high}
           AND (block = {low} OR block = {high})
           AND address."Id" = '5Ew3RCEpTDnigdxpJ5uqiKMSFUNKY9ic8Dk1QMCio1YVHfNT'"#
    );
    let indexed = format!(
        r#"extrinsics blocks {low} to {high} (91 blocks), index key given, where (block = UInt32({low}) OR block = UInt32({high})) AND address."Id" = Utf8View("5Ew3RCEpTDnigdxpJ5uqiKMSFUNKY9ic8Dk1QMCio1YVHfNT")"#
    );
    explain(&server, &sql, &[("reads", &indexed), ("holds", "nothing")]).await;

    // The join builds on the left and pushes its keys into the scan on the right.
    let sql = format!(
        "SELECT t.block FROM blocks b JOIN {changes} t ON t.block = b.block \
         WHERE b.block BETWEEN {first} AND {last} AND b.block % 100 = 7"
    );
    explain(
        &server,
        &sql,
        &[
            ("reads", "SubtensorModule.Keys blocks depend on a filter computed during execution"),
            ("holds", "left input to build the JOIN"),
        ],
    )
    .await;
}

async fn statement(server: &Server, sql: &str) -> FlightDataDecoder {
    let mut info = server.get_flight_info(tests::describe(sql)).await.unwrap().into_inner();
    assert!(info.app_metadata.is_empty());
    let ticket = info.endpoint.pop().unwrap().ticket.unwrap();
    let data = server.do_get(Request::new(ticket)).await.unwrap().into_inner();
    let data = data.inspect_ok(|message| {
        let header = arrow::ipc::root_as_message(&message.data_header).unwrap();
        assert!(matches!(
            header.header_type(),
            MessageHeader::Schema | MessageHeader::DictionaryBatch | MessageHeader::RecordBatch
        ));
    });
    let mut messages = FlightDataDecoder::new(data.map_err(Into::into));
    let first = messages.try_next().await.unwrap().unwrap();
    assert!(first.inner.app_metadata.is_empty());
    let DecodedPayload::Schema(schema) = first.payload else { panic!("schema comes first") };
    assert_eq!(schema.fields(), info.try_decode_schema().unwrap().fields());
    assert!(tests::status(&schema)["head"].is_object());
    messages
}

async fn answer(mut messages: FlightDataDecoder) -> (Vec<RecordBatch>, (u64, u64, usize)) {
    let mut batches = Vec::new();
    let status = loop {
        match messages.try_next().await {
            Ok(Some(data)) => {
                let DecodedPayload::RecordBatch(batch) = data.payload else {
                    panic!("only record batches follow the schema")
                };
                assert!(data.inner.app_metadata.is_empty());
                batches.push(batch);
            }
            Ok(None) => panic!("a completed statement has a cost"),
            Err(error) => break tonic::Status::from(error),
        }
    };
    assert_eq!(status.code(), tonic::Code::Ok, "{status}");
    assert!(messages.try_next().await.unwrap().is_none());
    let cost = status.metadata().get(flight::COST).unwrap();
    (batches, serde_json::from_slice(cost.as_encoded_bytes()).unwrap())
}

#[tokio::test]
async fn only_a_completed_statement_reports_its_own_cost() {
    let (_directory, store, _, _) = history::tests::store(0, None);
    let server = Server::new(
        Arc::new(Head::new(store)),
        64 << 20,
        1 << 30,
        None,
        tokio::runtime::Handle::current(),
    );
    let sql = "SELECT * FROM generate_series(1, 16384)";
    let many = statement(&server, sql).await;
    let empty = statement(&server, "SELECT 1 WHERE false").await;
    let (batches, totals) = answer(many).await;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).collect::<Vec<_>>(), [8192, 8192]);
    let size = size_of::<arrow::array::Int64Array>() + 8192 * size_of::<i64>();
    assert_eq!(totals, (0, 0, size));
    let (reused, cost) = answer(statement(&server, "SELECT 1 WHERE false").await).await;
    assert_eq!(reused, []);
    assert_eq!(cost, (0, 0, 0));
    assert_eq!(answer(empty).await, (reused, cost));
    let mut partial = statement(&server, sql).await;
    let first = partial.try_next().await.unwrap().unwrap();
    assert!(matches!(first.payload, DecodedPayload::RecordBatch(_)));
    assert!(first.inner.app_metadata.is_empty());
    drop(partial);
    // On a hit the idle state's pool wins over the fresh pool handed to served.
    let fresh: Arc<dyn MemoryPool> =
        Arc::new(crate::session::pool::Pool::new(server.planning.bytes));
    let offered = Arc::as_ptr(&fresh);
    let next =
        server.planning.head.served(&server.planning.declared(None).unwrap(), fresh).unwrap();
    assert!(!core::ptr::eq(Arc::as_ptr(next.control().pool()), offered));
    drop(next);
    let mut failed = statement(&server, "SELECT 1 / n FROM generate_series(0, 2) AS t(n)").await;
    let error = tonic::Status::from(failed.try_next().await.unwrap_err());
    assert_ne!(error.code(), tonic::Code::Ok);
    assert!(!error.metadata().contains_key(flight::COST));
    assert!(failed.try_next().await.unwrap().is_none());
}

#[tokio::test]
async fn flight_counts_the_headers_and_their_requested_bytes() {
    // The first file is closed and the head is outside it.
    let (directory, built) = history::tests::genesis_store_at(1, 32);
    let chain = Arc::clone(built.chain());
    drop(built);
    let open = || {
        shukuzo_store::Store::open(
            directory.path(),
            shukuzo_store::chain::Request::from(Arc::clone(&chain)),
            None,
            shukuzo_store::Resources {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                effects: shukuzo_store::sync::testing::observed,
                budgets: shukuzo_store::Budgets { cache_bytes: 0 },
            },
            None,
            &shukuzo_store::testing::RANDOMNESS,
        )
        .unwrap()
    };
    let store = open();
    let head = store.finalized(None).unwrap().unwrap();
    let range = 1..=2;
    let source = store.blocks(&head, range.clone(), None).unwrap();
    let mut reads = shukuzo_store::file::Reads::default();
    let rows = source
        .headers(
            range,
            shukuzo_store::import::Direction::Forward,
            shukuzo_store::import::HeaderProof::Omit,
            Some(&mut reads),
        )
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert!(reads.requested_bytes > 0, "{reads:?}");
    // Reopen for the same cold reads over the same two headers.
    drop((rows, source, head, store));
    let server = Server::new(
        Arc::new(Head::new(open())),
        64 << 20,
        1 << 30,
        None,
        tokio::runtime::Handle::current(),
    );
    let sql = "SELECT hash FROM blocks WHERE block BETWEEN 1 AND 2";
    let (batches, (blocks, bytes, peak)) = answer(statement(&server, sql).await).await;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    assert_eq!((blocks, bytes), (2, reads.requested_bytes));
    assert!(peak > 0);
    explain(
        &server,
        "SELECT hash FROM blocks WHERE block BETWEEN 10 AND 20",
        &[("reads", "blocks 10 to 20 (11 blocks)"), ("holds", "nothing")],
    )
    .await;
}

#[tokio::test]
async fn flight_has_no_cost_after_a_buffered_sort_refusal() {
    let (_directory, store, _, _) = history::tests::store(0, None);
    let head = Arc::new(Head::new(store));
    let column = 16_384 * size_of::<i64>();
    let limit = column + column / 2;
    let server =
        Server::new(Arc::clone(&head), limit, 1 << 30, None, tokio::runtime::Handle::current());
    let sql = "SELECT n FROM generate_series(1, 16384) AS t(n) ORDER BY n DESC";
    let mut failed = statement(&server, sql).await;
    let error = failed.try_next().await.unwrap_err().to_string();
    let ipc =
        arrow_flight::SchemaAsIpc::new(failed.schema().unwrap(), &server.planning.ipc_options);
    let held =
        column + arrow_flight::FlightData::from(ipc).encoded_len() + tonic::codec::HEADER_SIZE;
    let expected = format!(
        "held {held} of the {limit} bytes a statement holds, {column} of them in ORDER BY, when ORDER BY asked for {column} more"
    );
    assert!(error.contains(&expected), "{error}");
    assert!(failed.try_next().await.unwrap().is_none());
    let server = Server::new(head, 64 << 20, 1 << 30, None, tokio::runtime::Handle::current());
    let (batches, (blocks, bytes, peak)) = answer(statement(&server, sql).await).await;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 16384);
    assert_eq!((blocks, bytes), (0, 0));
    assert!(peak > limit);
}

#[tokio::test]
async fn analyze_reports_the_same_measurements_as_the_trailer() {
    let built = history::tests::slice::build(32);
    let server = Server::new(
        Arc::new(Head::new(built.store)),
        64 << 20,
        1 << 30,
        None,
        tokio::runtime::Handle::current(),
    );
    analyze(&server, "SELECT 1", 0).await;
    let first = shukuzo_test_support::slice::slice().first.0.number + 1;
    let sql = format!("SELECT hash FROM blocks WHERE block BETWEEN {first} AND {}", first + 1);
    // Compare two reads of the same warm pages.
    drop(answer(statement(&server, &sql).await).await);
    analyze(&server, &sql, 2).await;

    let last = first + 1;
    let times = format!("SELECT timestamp FROM blocks WHERE block BETWEEN {first} AND {last}");
    explain(&server, &times, &[("holds", "nothing")]).await;
    analyze(&server, &times, 0).await;
    let events = format!("SELECT count(*) FROM events WHERE block BETWEEN {first} AND {last}");
    let detail = format!("events blocks {first} to {last} (2 blocks), no column decoded");
    explain(&server, &events, &[("reads", &detail), ("holds", "nothing")]).await;
    explain(&server, "SELECT * FROM (VALUES (1, 'a')) AS t(k, v)", &[("holds", "nothing")]).await;
    explain(
        &server,
        "SELECT * FROM generate_series(1, 10) ORDER BY 1 DESC",
        &[("holds", "all input for ORDER BY")],
    )
    .await;
}

#[tokio::test]
async fn explain_generated_block_join() {
    let (_scratch, store) = history::tests::genesis_store(1);
    let server = Server::new(
        Arc::new(Head::new(store)),
        64 << 20,
        1 << 30,
        None,
        tokio::runtime::Handle::current(),
    );
    explain(
        &server,
        "SELECT count(*) FROM blocks a JOIN blocks b ON a.block = b.block",
        &[("holds", "matching rows from the right JOIN input")],
    )
    .await;
    explain(
        &server,
        "SELECT count(*) FROM blocks a JOIN blocks b ON a.hash = b.parent_hash",
        &[
            ("reads", "blocks 0 to 2 (3 blocks)"),
            ("reads", "blocks 0 to 2 (3 blocks)"),
            ("holds", "left input to build the JOIN"),
        ],
    )
    .await;
}

#[tokio::test]
async fn explain_grouping_across_partitions() {
    let (_scratch, store) = history::tests::genesis_store(1);
    let server = Server::new(
        Arc::new(Head::new(store)),
        64 << 20,
        1 << 30,
        None,
        tokio::runtime::Handle::current(),
    );
    explain(
        &server,
        "SELECT hash, count(*) FROM (SELECT hash FROM blocks WHERE block = 1 UNION ALL SELECT hash FROM blocks WHERE block = 2) t GROUP BY hash",
        &[
            ("reads", "block 1 (1 block)"),
            ("reads", "block 2 (1 block)"),
            ("holds", "one result per group for GROUP BY"),
        ],
    )
    .await;
}

#[tokio::test]
async fn explain_ordered_groups() {
    let (_scratch, store) = history::tests::genesis_store(1);
    let server = Server::new(
        Arc::new(Head::new(store)),
        64 << 20,
        1 << 30,
        None,
        tokio::runtime::Handle::current(),
    );
    explain(&server, "SELECT block, count(*) FROM blocks GROUP BY block", &[("holds", "nothing")])
        .await;
    explain(
        &server,
        "SELECT array_agg(block) FROM blocks",
        &[("holds", "input values for aggregation")],
    )
    .await;
    explain(
        &server,
        "WITH RECURSIVE t(n) AS (SELECT block FROM blocks UNION SELECT n + 1 FROM t WHERE n < 0) SELECT * FROM t",
        &[("holds", "working rows for WITH RECURSIVE")],
    ).await;
}

#[tokio::test]
async fn explain_limited_distinct() {
    let (_scratch, store) = history::tests::genesis_store(1);
    let server = Server::new(
        Arc::new(Head::new(store)),
        64 << 20,
        1 << 30,
        None,
        tokio::runtime::Handle::current(),
    );
    explain(
        &server,
        "SELECT DISTINCT hash FROM blocks WHERE block BETWEEN 1 AND 2 LIMIT 1",
        &[("reads", "blocks 1 to 2 (2 blocks)"), ("holds", "nothing")],
    )
    .await;
    for name in ["runtimes", "metadata"] {
        let detail = format!("{name} blocks 0 to 2 (3 blocks)");
        let sql = format!("SELECT * FROM {name} LIMIT 1");
        explain(&server, &sql, &[("reads", &detail), ("holds", "nothing")]).await;
    }
}

async fn explain(server: &Server, sql: &str, expected: &[(&str, &str)]) {
    let (plans, (blocks, bytes, _)) =
        answer(statement(server, &format!("EXPLAIN {sql}")).await).await;
    assert_eq!((blocks, bytes), (0, 0));
    let [plan] = plans.as_slice() else { panic!("one report per statement") };
    let actions = plan.column(0).as_string::<i32>();
    let details = plan.column(1).as_string::<i32>();
    let mut rows = (0..plan.num_rows())
        .map(|row| (actions.value(row), details.value(row)))
        .collect::<Vec<_>>();
    assert!(rows.is_sorted_by_key(|(action, _)| *action == "holds"), "{sql}");
    let mut expected = expected.to_vec();
    rows.sort_unstable();
    expected.sort_unstable();
    assert_eq!(rows, expected, "{sql}");
}

async fn analyze(server: &Server, sql: &str, expected: u64) {
    let statement_sql = format!("EXPLAIN ANALYZE {sql}");
    let described = server.get_schema(tests::describe(&statement_sql)).await.unwrap().into_inner();
    let (batches, totals) = answer(statement(server, &statement_sql).await).await;
    let [report] = batches.as_slice() else { panic!("one report per statement") };
    assert_eq!(report.schema().fields(), Schema::try_from(described).unwrap().fields());
    let (blocks, bytes, peak) = totals;
    assert_eq!(blocks, expected);
    assert!(peak > 0);
    let last = report.num_rows() - 1;
    assert_eq!(report.column(0).as_string::<i32>().value(last), "cost");
    assert_eq!(
        report.column(1).as_string::<i32>().value(last),
        format!("{blocks} blocks read, {bytes} bytes fetched, {peak} bytes held")
    );
    let (_, actual) = answer(statement(server, sql).await).await;
    assert_eq!(totals, actual);
}
