use std::sync::Arc;

use arrow::array::{Array as _, AsArray as _, RecordBatch, StringArray};
use arrow::compute;
use arrow::datatypes::{DataType, Field, Int32Type, Schema, UnionFields, UnionMode};
use arrow::ipc::MessageHeader;
use arrow::ipc::writer::IpcWriteOptions;
use arrow::record_batch::RecordBatchWriter as _;
use arrow_flight::decode::{DecodedPayload, FlightDataDecoder};
use arrow_flight::encode::{DictionaryHandling, FlightDataEncoderBuilder};
use arrow_flight::sql::{
    Any, CommandGetCatalogs, CommandGetCrossReference, CommandGetExportedKeys,
    CommandGetImportedKeys, CommandGetPrimaryKeys, CommandGetSqlInfo, CommandGetXdbcTypeInfo,
    ProstMessageExt as _, SqlInfo, XdbcDataType,
};
use datafusion::catalog::{
    CatalogProvider as _, CatalogProviderList, MemTable, MemoryCatalogProvider,
    MemoryCatalogProviderList, MemorySchemaProvider, SchemaProvider as _,
};
use datafusion::common::{Constraint, Constraints, ScalarValue};
use datafusion::logical_expr::{Expr, LogicalPlanBuilder};
use datafusion::optimizer::analyzer::AnalyzerRule as _;
use datafusion::physical_plan;
use futures::{TryStreamExt as _, stream};
use prost::Message as _;
use shukuzo_store::Store;

use crate::boundary::{QueryPayload, Terminal};
use crate::export::{Format, Text, Writer};
use crate::flight::tests;
use crate::session::tests::Head;
use crate::session::{Session, planner};
use crate::{history, worker};

async fn discovery(store: &Arc<Store>, command: Any) -> RecordBatch {
    let raw = command.encode_to_vec();
    let schema = Arc::new(
        tests::describe_schema(store, None, QueryPayload::Discovery(raw.clone())).await.unwrap(),
    );
    let (frames, terminal) = tests::execute_frames(store, None, QueryPayload::Discovery(raw)).await;
    assert!(matches!(terminal, Terminal::Done), "{terminal:?}");
    let mut messages = FlightDataDecoder::new(stream::iter(frames.into_iter().map(Ok)));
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
    let all = discovery(&store, CommandGetXdbcTypeInfo { data_type: None }.as_any()).await;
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
    let text = discovery(&store, CommandGetXdbcTypeInfo { data_type }.as_any()).await;
    assert_eq!(text, all.slice(7, 2));
}

#[tokio::test]
async fn sql_info_names_the_quote_and_the_escape() {
    let (_scratch, store) = history::tests::genesis_store(1);
    let info = [(SqlInfo::SqlIdentifierQuoteChar, "\""), (SqlInfo::SqlSearchStringEscape, "\\")];
    let command =
        CommandGetSqlInfo { info: info.map(|(name, _)| i32::from(name).cast_unsigned()).to_vec() };
    let result = discovery(&store, command.as_any()).await;
    let values = result.column(1).as_union();
    let texts: Vec<_> = (0..result.num_rows())
        .map(|row| values.value(row).as_string::<i32>().value(0).to_owned())
        .collect();
    assert_eq!(texts, info.map(|(_, text)| text));
}

#[tokio::test]
async fn reference_commands_share_the_empty_foreign_key_schema() {
    let (_scratch, store) = history::tests::genesis_store(1);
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
        let result = discovery(&store, command).await;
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
    let mut command =
        CommandGetPrimaryKeys { catalog: None, db_schema: None, table: String::from("blocks") };
    let empty = discovery(&store, command.as_any()).await;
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
    let all = worker::primary_keys(&catalogs, command.clone()).await.unwrap();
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
    assert_eq!(worker::primary_keys(&catalogs, command.clone()).await.unwrap(), all.slice(2, 2));
    command.db_schema = Some(String::from("Led%"));
    assert_eq!(worker::primary_keys(&catalogs, command).await.unwrap(), empty);
}

fn assert_offsets(schema: &Schema) {
    for field in schema.flattened_fields() {
        let kind = field.data_type();
        if let DataType::Dictionary(_, values) = kind {
            assert_offsets(&Schema::new(vec![Field::new("value", *values.clone(), true)]));
        }
        assert!(!matches!(kind, DataType::Utf8View | DataType::BinaryView), "{field:?}");
    }
}

/// One build of the recorded slice serves every check, which only reads it.
#[tokio::test]
async fn the_recorded_slice_answers_as_declared() {
    let built = history::tests::slice::build(32);
    every_table_declares_offset_strings_and_bytes_at_every_depth(&built.store).await;
    coerced_functions_emit_offsets_in_plans_flight_and_exports(&built.store).await;
    offsets_only_project_results_with_views(&built.store).await;
    prepared_text_fields_match_the_bound_result(&built.store).await;
    discovery_lists_the_installed_catalogs_and_declared_point_keys(&built.store).await;
    analyze_reports_the_same_measurements_as_the_trailer(&built.store).await;
    a_scan_reads_only_the_blocks_its_filters_want(&built.store).await;
    a_join_reads_no_more_blocks_than_its_limit_wants(&built.store).await;
}

async fn every_table_declares_offset_strings_and_bytes_at_every_depth(store: &Arc<Store>) {
    let session = Head::new(Arc::clone(store)).session(None).unwrap().unwrap();
    let catalogs = session.state().catalog_list();
    let mut tables = 0;
    for name in catalogs.catalog_names() {
        let catalog = catalogs.catalog(&name).unwrap();
        for schema in catalog.schema_names() {
            let provider = catalog.schema(&schema).unwrap();
            for table in provider.table_names() {
                let relation = provider.table(&table).await.unwrap().unwrap();
                assert_offsets(&relation.schema());
                tables += 1;
            }
        }
    }
    assert!(tables > 0);
}

async fn coerced_functions_emit_offsets_in_plans_flight_and_exports(store: &Arc<Store>) {
    let first = shukuzo_test_support::slice::slice().first.0.number + 1;
    let head = Head::new(Arc::clone(store));
    for expression in [
        "left(pallet, block)",
        "right(pallet, extrinsic)",
        "substr_index(pallet, '.', block)",
        "translate(pallet, 'a', NULL)",
        "regexp_match(pallet, NULL)",
        "reverse(block)",
        "lower(NULL)",
        "upper(NULL)",
        "btrim(NULL)",
        "ltrim(NULL)",
        "rtrim(NULL)",
        "initcap(NULL)",
        "substr(NULL, 1)",
        "split_part(NULL, '.', 1)",
        "string_to_array(NULL, ',')",
    ] {
        let sql = format!("SELECT {expression} AS result FROM calls WHERE block = {first} LIMIT 1");
        let batch = check_function(&head, &sql).await;
        let result = batch.column(0);
        if expression.starts_with("regexp_match") || expression.starts_with("string_to_array") {
            assert_eq!(result.as_list::<i32>().values().data_type(), &DataType::Utf8);
        } else {
            assert_eq!(result.data_type(), &DataType::Utf8, "{expression}");
        }
    }

    let sql = "SELECT substr('Balances', 2, 3), substring('Balances' FROM 4), position('l' IN 'Balances')";
    let batch = check_function(&head, sql).await;
    assert_eq!(batch.column(0).as_string::<i32>().value(0), "ala");
    assert_eq!(batch.column(1).as_string::<i32>().value(0), "ances");
    assert_eq!(batch.column(2).as_primitive::<Int32Type>().value(0), 3);
    let sql = "DESCRIBE SELECT left(pallet, block) FROM calls";
    let description = check_function(&head, sql).await;
    assert_eq!(description.column(1).as_string::<i32>().value(0), "Utf8");
    let source = format!("SELECT * FROM calls WHERE block = {first} LIMIT 1");
    check_compositions(&head, store, first, &source).await;
}

async fn check_compositions(head: &Head, store: &Arc<Store>, first: u32, source: &str) {
    let block = format!("SELECT * FROM blocks WHERE block = {first}");
    for query in [
        "SELECT count(*) FROM b WHERE hash = lower(NULL)",
        "SELECT left(CASE WHEN true THEN '2020-01-01' ELSE timestamp END, 4) FROM b",
        "SELECT left(CASE WHEN true THEN pallet ELSE header END, 1) FROM c JOIN b USING (block)",
        "SELECT left(pallet, block) || X'61' FROM c",
        "SELECT CASE WHEN true THEN left(pallet, block) ELSE X'61' END FROM c",
        "SELECT left(pallet, block) FROM c WHERE left(pallet, block) = pallet",
        "SELECT p FROM (SELECT left(pallet, block) AS p FROM c) t WHERE p <> 'Sys'",
        "SELECT CASE WHEN block > 0 THEN left(pallet, block) ELSE pallet END FROM c",
        "SELECT CASE WHEN block > 0 THEN pallet ELSE left(pallet, block) END FROM c",
        "SELECT coalesce(left(pallet, block), pallet) FROM c",
        "SELECT nullif(left(pallet, block), pallet) FROM c",
        "SELECT concat(left(pallet, block), 'x') FROM c",
        "SELECT map(['key'], [left(pallet, block)]) FROM c",
        "SELECT named_struct('a', left(pallet, block)) FROM c",
        "SELECT make_array(left(pallet, block), pallet) FROM c",
        "SELECT left(pallet, block) FROM c UNION ALL SELECT pallet FROM c LIMIT 1",
        "SELECT left(pallet, block) FROM c UNION SELECT right(pallet, block) FROM c LIMIT 1",
        "SELECT p FROM (SELECT left(pallet, block) p FROM c) t JOIN c ON t.p = c.pallet",
        "SELECT min(CASE WHEN true THEN pallet ELSE left(pallet, block) END) FROM c",
        "SELECT first_value(CASE WHEN true THEN pallet ELSE left(pallet, block) END) OVER () FROM c",
    ] {
        let _ =
            check_function(head, &format!("WITH c AS ({source}), b AS ({block}) {query}")).await;
    }
    for query in [
        "SELECT * FROM (VALUES (lower(NULL))) t",
        "SELECT left(CASE WHEN true THEN 'a' ELSE X'61' END, 1)",
        "SELECT right(CASE WHEN true THEN 'a' ELSE X'61' END, 1)",
        "SELECT reverse(CASE WHEN true THEN 'a' ELSE X'61' END)",
        "SELECT regexp_match(CASE WHEN true THEN 'a' ELSE X'61' END, 'a')",
        "SELECT left(a, 1) FROM (SELECT 'a' AS a UNION ALL SELECT X'61' AS a) t",
        "SELECT min(left(CASE WHEN true THEN 'a' ELSE X'61' END, 1))",
        "SELECT first_value(left(CASE WHEN true THEN 'a' ELSE X'61' END, 1)) OVER ()",
    ] {
        let _ = check_function(head, query).await;
    }
    let seed = "SELECT left(pallet, block) AS p FROM c";
    let sql = format!("WITH c AS ({source}) SELECT (SELECT t.p FROM c LIMIT 1) FROM ({seed}) t");
    let session = head.session(None).unwrap().unwrap();
    let _ = check_plan(&session, &sql).await;
    let wide = "SELECT * FROM (VALUES (left(CASE WHEN true THEN 'a' ELSE X'61' END, 1))) t";
    let _ = check_plan(&session, wide).await;
    for query in [
        "SELECT p FROM t WHERE EXISTS (SELECT 1 FROM c WHERE c.pallet = t.p)",
        "SELECT (SELECT max(c.pallet) FROM c WHERE c.pallet = t.p) FROM t",
        "SELECT p FROM t WHERE p IN (SELECT c.pallet FROM c WHERE c.pallet = t.p)",
    ] {
        let sql = format!("WITH c AS ({source}), t AS ({seed}) {query}");
        let _ = check_function(head, &sql).await;
    }
    let sql = format!("WITH c AS ({source}) SELECT * FROM ({seed}) a JOIN ({seed}) b ON a.p = b.p");
    let joined = check_batch(head, &sql).await;
    let (rows, _) = statement(store, &sql).await;
    assert_offsets(&rows[0].schema());
    assert_eq!(rows[0].columns(), joined.columns());
    assert_eq!(joined.schema().field(0).name(), "p");
    assert_eq!(joined.schema().field(1).name(), "p");
    let _ = Text::try_new(&joined.schema()).unwrap().columns(&joined).unwrap();
    let mut csv = Writer::try_new(Vec::new(), joined.schema(), Format::Csv).unwrap();
    csv.write(&joined).unwrap();
    csv.close().unwrap();
    for format in [Format::Json, Format::Parquet] {
        let error = Writer::try_new(Vec::new(), joined.schema(), format).unwrap_err();
        assert!(error.to_string().contains("duplicate"), "{error}");
    }
    let sql = format!(
        "WITH RECURSIVE c AS ({source}), t(p) AS ({seed} UNION ALL SELECT p FROM t WHERE p = 'never') SELECT * FROM t"
    );
    let _ = check_function(head, &sql).await;
}

async fn check_plan(session: &Session, sql: &str) -> Vec<String> {
    let (plan, _statement) = session.prepare(sql, Vec::new()).await.unwrap();
    let names = plan.schema().fields().iter().map(|field| field.name().clone()).collect();
    let state = session.state();
    let analyzed =
        state.analyzer().execute_and_check(plan, state.config_options(), |_, _| {}).unwrap();
    assert_offsets(analyzed.schema().as_arrow());
    names
}

async fn check_function(head: &Head, sql: &str) -> RecordBatch {
    let batch = check_batch(head, sql).await;
    check_exports(&batch);
    batch
}

async fn check_batch(head: &Head, sql: &str) -> RecordBatch {
    let session = head.session(None).unwrap().unwrap();
    let names = check_plan(&session, sql).await;
    let rows = session.stream(sql, Vec::new()).await.unwrap();
    let schema = rows.schema();
    assert_offsets(&schema);
    assert!(schema.fields().iter().map(|field| field.name()).eq(&names), "{sql}");
    let batches: Vec<RecordBatch> = rows.try_collect().await.unwrap();
    assert!(!batches.is_empty(), "{sql}");
    compute::concat_batches(&schema, &batches).unwrap()
}

fn check_exports(batch: &RecordBatch) {
    let _ = Text::try_new(&batch.schema()).unwrap().columns(batch).unwrap();
    for format in [Format::Csv, Format::Json, Format::Parquet] {
        let mut writer = Writer::try_new(Vec::new(), batch.schema(), format).unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
    }
}

async fn offsets_only_project_results_with_views(store: &Arc<Store>) {
    let session = Head::new(Arc::clone(store)).session(None).unwrap().unwrap();
    let state = session.state();
    let (plan, _statement) = session.prepare("SELECT pallet FROM calls", Vec::new()).await.unwrap();
    assert_eq!(planner::Offsets.analyze(plan.clone(), state.config_options()).unwrap(), plan);

    let field = Field::new("text", DataType::Utf8View, true);
    let fields = UnionFields::try_new([0], [field]).unwrap();
    for mode in [UnionMode::Dense, UnionMode::Sparse] {
        let value = ScalarValue::Union(None, fields.clone(), mode);
        let plan = LogicalPlanBuilder::values(vec![vec![Expr::Literal(value, None)]])
            .unwrap()
            .build()
            .unwrap();
        let error = planner::Offsets.analyze(plan, state.config_options()).unwrap_err();
        assert!(error.to_string().contains("Cannot automatically convert Union"), "{error}");
    }

    let value = ScalarValue::Dictionary(
        Box::new(DataType::Int32),
        Box::new(ScalarValue::new_utf8view("one")),
    );
    let plan = LogicalPlanBuilder::values(vec![vec![Expr::Literal(value, None)]])
        .unwrap()
        .build()
        .unwrap();
    let plan = state.create_physical_plan(&plan).await.unwrap();
    assert_offsets(&plan.schema());
    let mut batches = physical_plan::collect(plan, state.task_ctx()).await.unwrap();
    let _ = batches[0].schema_metadata_mut().insert("shukuzo.status", "{}");
    let frames: Vec<_> = FlightDataEncoderBuilder::new()
        .with_options(IpcWriteOptions::default())
        .with_schema(batches[0].schema())
        .with_dictionary_handling(DictionaryHandling::Resend)
        .build(stream::iter(batches.into_iter().map(Ok)))
        .try_collect()
        .await
        .unwrap();
    let mut decoded = FlightDataDecoder::new(stream::iter(frames.into_iter().map(Ok)));
    let _ = decoded.try_next().await.unwrap().unwrap();
    let message = decoded.try_next().await.unwrap().unwrap();
    let DecodedPayload::RecordBatch(batch) = message.payload else {
        panic!("expected a dictionary batch")
    };
    assert_eq!(
        batch.column(0).data_type(),
        &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
    );
    check_exports(&batch);
}

async fn prepared_text_fields_match_the_bound_result(store: &Arc<Store>) {
    let first = shukuzo_test_support::slice::slice().first.0.number + 1;
    for (output, length, binding) in
        [("pallet", "3", "Tim"), ("left(pallet, block)", "block", "Timestamp")]
    {
        let sql = format!(
            "SELECT {output} FROM calls WHERE left(pallet, {length}) = $1 AND block = {first}"
        );
        let (dataset, parameters) = tests::prepare_statement(store, None, &sql).await.unwrap();
        assert_eq!(parameters.field(0).data_type(), &DataType::Utf8);
        let batch = RecordBatch::try_new(
            Arc::new(parameters),
            vec![Arc::new(StringArray::from(vec![binding]))],
        )
        .unwrap();
        let encoded = tests::encode_binding(&batch);
        let payload = QueryPayload::Sql { sql: sql.clone(), parameters: encoded.clone() };
        let described = tests::describe_schema(store, None, payload.clone()).await.unwrap();
        assert_eq!(dataset.fields(), described.fields());
        let (rows, _) = execute_payload(store, payload).await;
        assert_eq!(rows[0].column(0).as_string::<i32>().value(0), "Timestamp");
    }
    let sql =
        format!("SELECT address FROM calls WHERE block >= {first} AND address IS NOT NULL LIMIT 1");
    let (rows, _) = statement(store, &sql).await;
    let address = rows[0].column(0).as_struct();
    assert_eq!(address.column_by_name("Id").unwrap().data_type(), &DataType::Utf8);
}

async fn discovery_lists_the_installed_catalogs_and_declared_point_keys(store: &Arc<Store>) {
    let head = Head::new(Arc::clone(store));
    let session = head.session(None).unwrap().unwrap();
    let state = session.state();
    let mut names = state.catalog_list().catalog_names();
    names.sort_unstable();
    let catalogs = discovery(store, CommandGetCatalogs {}.as_any()).await;
    assert_eq!(catalogs.column(0).as_string::<i32>(), &StringArray::from_iter_values(names));

    let command = CommandGetPrimaryKeys {
        catalog: None,
        db_schema: Some(String::from("SubtensorModule")),
        table: String::from("Keys"),
    };
    let keys = discovery(store, command.as_any()).await;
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
    explain(store, &point, &[("reads", &detail), ("holds", "nothing")]).await;
    let events = format!("SELECT block FROM events(X'{}') WHERE block = {first}", "03".repeat(32));
    let detail = format!("events block {first} (1 block), index key given, index only");
    explain(store, &events, &[("reads", &detail), ("holds", "nothing")]).await;
    let first = shukuzo_store::import::keys_after(first);
    let keys = format!("SELECT block FROM keys(X'{}') WHERE block = {first}", "03".repeat(32));
    let detail = format!("keys block {first} (1 block), index key given");
    explain(store, &keys, &[("reads", &detail), ("holds", "nothing")]).await;
    for (relation, key) in [("events", "index key given, index only"), ("keys", "index key given")]
    {
        let sql = format!(
            "SELECT block FROM {relation}(X'{}') \
             WHERE block = (SELECT max(block) FROM blocks WHERE block > {first})",
            "03".repeat(32)
        );
        let detail =
            format!("{relation} blocks depend on a filter computed during execution, {key}");
        explain(store, &sql, &[("reads", &detail), ("holds", "nothing")]).await;
    }

    let first = first.next_multiple_of(32);
    let last = first + 99;
    let changes = format!(
        "(SELECT block FROM changes.SubtensorModule.Keys WHERE block BETWEEN {first} AND {last})"
    );
    let detail = format!("SubtensorModule.Keys blocks {first} to {last} (100 blocks)");
    explain(
        store,
        &format!("SELECT block FROM {changes}"),
        &[("reads", &detail), ("holds", "nothing")],
    )
    .await;

    let sql = format!(
        "SELECT value, block FROM changes.SubtensorModule.Keys WHERE block BETWEEN {first} AND {last} \
         ORDER BY value, block LIMIT 5"
    );
    let filtered = format!("{detail}, filter on several keys computed during execution");
    explain(store, &sql, &[("reads", &filtered), ("holds", "nothing")]).await;

    let low = first + 4;
    let high = first + 94;
    let sql = format!("SELECT block FROM {changes} WHERE block = {low} OR block = {high}");
    let sparse = format!("SubtensorModule.Keys blocks {low}, {high} (2 blocks)");
    explain(store, &sql, &[("reads", &sparse), ("holds", "nothing")]).await;

    let sql = format!(
        r#"SELECT extensions FROM extrinsics WHERE block BETWEEN {low} AND {high}
           AND (block = {low} OR block = {high})
           AND address."Id" = '5Ew3RCEpTDnigdxpJ5uqiKMSFUNKY9ic8Dk1QMCio1YVHfNT'"#
    );
    let indexed = format!(
        r#"extrinsics blocks {low}, {high} (2 blocks), index key given, where address."Id" = Utf8("5Ew3RCEpTDnigdxpJ5uqiKMSFUNKY9ic8Dk1QMCio1YVHfNT")"#
    );
    explain(store, &sql, &[("reads", &indexed), ("holds", "nothing")]).await;

    let sql = format!(
        "SELECT t.block FROM blocks b JOIN {changes} t ON t.block = b.block \
         WHERE b.block BETWEEN {first} AND {last} AND b.block % 100 = 7"
    );
    explain(
        store,
        &sql,
        &[
            ("reads", "SubtensorModule.Keys blocks depend on a filter computed during execution"),
            ("holds", "left input to build the JOIN"),
        ],
    )
    .await;
}

async fn a_scan_reads_only_the_blocks_its_filters_want(store: &Arc<Store>) {
    let slice = shukuzo_test_support::slice::slice();
    let first = slice.first.0.number + 1;
    let last = store.finalized(None).unwrap().unwrap().header().number;
    let [low, middle, high] = [first + 3, first + 40, first + 90];
    let head = format!("(SELECT max(block) FROM blocks WHERE block > {low})");
    for (relation, column) in [
        ("blocks", "hash"),
        ("events", "event"),
        ("extrinsics", "hash"),
        ("calls", "call"),
        ("events.System.ExtrinsicSuccess", "value"),
        ("calls.Timestamp.set", "value"),
        ("changes.Timestamp.Now", "value"),
    ] {
        let sql = |filter: &str| {
            format!("SELECT block, {column} FROM {relation} {filter} ORDER BY block")
        };
        for (filter, wanted) in [
            (
                format!("WHERE block IN ({low}, {middle}, {high}, {middle})"),
                vec![low, middle, high],
            ),
            (
                format!("WHERE block = {high} OR block BETWEEN {low} AND {low} + 1"),
                vec![low, low + 1, high],
            ),
            (
                format!(
                    "WHERE block BETWEEN {low} AND {low} + 3 AND block NOT IN ({low} + 1, {low} + 2)"
                ),
                vec![low, low + 3],
            ),
            (format!("WHERE block = {head} - 5"), vec![last - 5]),
            (format!("WHERE block >= {head} - 1"), vec![last - 1, last]),
            (format!("WHERE block BETWEEN {head} - 4 AND {head} - 3"), vec![last - 4, last - 3]),
            (
                String::from("WHERE block <> (SELECT max(block) FROM blocks WHERE block < 0)"),
                vec![],
            ),
            (
                format!("JOIN (VALUES ({low}), ({high})) AS wanted (w) ON block = w"),
                vec![low, high],
            ),
            (
                format!(
                    "WHERE block IN (SELECT block FROM blocks WHERE block > {low} \
                     ORDER BY block DESC LIMIT 2)"
                ),
                vec![last - 1, last],
            ),
            (
                format!(
                    "WHERE block IN (SELECT block FROM blocks WHERE block > {low} \
                     AND (block = {middle} OR block % 1000 = {high} % 1000))"
                ),
                vec![middle, high],
            ),
        ] {
            let (rows, (blocks, _, _)) = statement(store, &sql(&filter)).await;
            assert_eq!(blocks, u64::try_from(wanted.len()).unwrap(), "{relation}: {filter}");
            let mut expected = Vec::new();
            for block in wanted {
                let rows = statement(store, &sql(&format!("WHERE block = {block}"))).await.0;
                assert!(!rows.is_empty(), "{relation}: {block}");
                expected.extend(rows);
            }
            let Some(schema) = expected.first().map(RecordBatch::schema) else {
                assert!(rows.is_empty(), "{relation}: {filter}");
                continue;
            };
            assert_eq!(
                compute::concat_batches(&schema, &rows).unwrap(),
                compute::concat_batches(&schema, &expected).unwrap(),
                "{relation}: {filter}"
            );
        }
        let limited = format!(
            "SELECT * FROM (SELECT block, {column} FROM {relation} \
             WHERE block >= {low} ORDER BY block LIMIT 1) WHERE block = {head}"
        );
        assert_eq!(statement(store, &limited).await.0, [], "{relation}");
        let sql = sql(&format!(
            "WHERE block = (SELECT block FROM blocks WHERE block IN ({low}, {high}))"
        ));
        let payload = QueryPayload::Sql { sql, parameters: Vec::new() };
        let (_, terminal) = tests::execute_frames(store, None, payload).await;
        let Terminal::Refusal { code: _, message } = terminal else {
            panic!("{relation}: {terminal:?}")
        };
        assert!(message.contains("more than one row"), "{relation}: {message}");
    }
}

async fn a_join_reads_no_more_blocks_than_its_limit_wants(store: &Arc<Store>) {
    let first = shukuzo_test_support::slice::slice().first.0.number + 1;
    let last = store.finalized(None).unwrap().unwrap().header().number;
    for (relation, on) in [
        ("SubtensorModule.Tempo", "e.event = held.key_0"),
        ("SubtensorModule.Tempo", "e.event % 7 = held.key_0"),
        ("SubtensorModule.SubnetTAO", "e.event = held.value - held.value + 1"),
        ("runtimes", "e.block BETWEEN held.first_block AND held.last_block"),
        ("metadata", "e.block >= held.first_block"),
    ] {
        let sql = format!(
            "SELECT e.block FROM {relation} held JOIN events e ON {on} \
             WHERE e.block >= {first} LIMIT 1"
        );
        let (rows, (blocks, _, _)) = statement(store, &sql).await;
        assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1, "{sql}");
        assert!(blocks < u64::from(last - first), "{sql}: {blocks}");
    }
}

async fn statement(store: &Arc<Store>, sql: &str) -> (Vec<RecordBatch>, (u64, u64, Option<u64>)) {
    execute_payload(store, QueryPayload::Sql { sql: String::from(sql), parameters: Vec::new() })
        .await
}

async fn execute_payload(
    store: &Arc<Store>,
    payload: QueryPayload,
) -> (Vec<RecordBatch>, (u64, u64, Option<u64>)) {
    let described = tests::describe_schema(store, None, payload.clone()).await.unwrap();
    let (frames, terminal) = tests::execute_frames(store, None, payload).await;
    for message in &frames {
        let header = arrow::ipc::root_as_message(&message.data_header).unwrap();
        assert!(matches!(
            header.header_type(),
            MessageHeader::Schema | MessageHeader::DictionaryBatch | MessageHeader::RecordBatch
        ));
    }
    let Terminal::Cost { blocks, bytes, peak } = terminal else {
        panic!("expected Cost terminal, got {terminal:?}");
    };
    let mut messages = FlightDataDecoder::new(stream::iter(frames.into_iter().map(Ok)));
    let first = messages.try_next().await.unwrap().unwrap();
    assert!(first.inner.app_metadata.is_empty());
    let DecodedPayload::Schema(schema) = first.payload else { panic!("schema comes first") };
    assert_eq!(schema.fields(), described.fields());
    assert!(tests::status(&schema)["head"].is_object());
    let mut batches = Vec::new();
    while let Some(data) = messages.try_next().await.unwrap() {
        let DecodedPayload::RecordBatch(batch) = data.payload else {
            panic!("only record batches follow the schema")
        };
        assert!(data.inner.app_metadata.is_empty());
        batches.push(batch);
    }
    (batches, (blocks, bytes, peak))
}

#[tokio::test]
async fn only_a_completed_statement_reports_its_own_cost() {
    let (_directory, store, _, _) = history::tests::store(0, None);
    let sql = "SELECT * FROM generate_series(1, 16384)";
    let (batches, (blocks, bytes, _)) = statement(&store, sql).await;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).collect::<Vec<_>>(), [8192, 8192]);
    assert_eq!((blocks, bytes), (0, 0));
    let (empty, cost) = statement(&store, "SELECT 1 WHERE false").await;
    assert_eq!(empty, []);
    assert_eq!((cost.0, cost.1), (0, 0));
    let (_, terminal) = tests::execute_frames(
        &store,
        None,
        QueryPayload::Sql {
            sql: String::from("SELECT 1 / n FROM generate_series(0, 2) AS t(n)"),
            parameters: Vec::new(),
        },
    )
    .await;
    assert!(matches!(terminal, Terminal::Refusal { code: _, message: _ }), "{terminal:?}");
}

#[tokio::test]
async fn flight_counts_the_headers_and_their_requested_bytes() {
    let (directory, built) = history::tests::genesis_store_at(1, 32);
    let chain = Arc::clone(built.chain());
    drop(built);
    let open = || {
        Store::open(
            directory.path(),
            shukuzo_store::chain::Request::from(Arc::clone(&chain)),
            None,
            shukuzo_store::Resources {
                hasher: shukuzo_store::SeedableRandomState::fixed(),
                effects: shukuzo_store::sync::testing::observed,
                budgets: shukuzo_store::Budgets {
                    cache_bytes: 0,
                    ..shukuzo_store::Budgets::DEFAULT
                },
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
    drop((rows, source, head, store));
    let reopened = open();
    let sql = "SELECT hash FROM blocks WHERE block BETWEEN 1 AND 2";
    let (batches, (blocks, bytes, _peak)) = statement(&reopened, sql).await;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    assert_eq!((blocks, bytes), (2, reads.requested_bytes));
    explain(
        &reopened,
        "SELECT hash FROM blocks WHERE block BETWEEN 10 AND 20",
        &[("reads", "blocks 10 to 20 (11 blocks)"), ("holds", "nothing")],
    )
    .await;
}

async fn analyze_reports_the_same_measurements_as_the_trailer(store: &Arc<Store>) {
    analyze(store, "SELECT 1", 0).await;
    let first = shukuzo_test_support::slice::slice().first.0.number + 1;
    let sql = format!("SELECT hash FROM blocks WHERE block BETWEEN {first} AND {}", first + 1);
    drop(statement(store, &sql).await);
    analyze(store, &sql, 2).await;

    let last = first + 1;
    let times = format!("SELECT timestamp FROM blocks WHERE block BETWEEN {first} AND {last}");
    explain(store, &times, &[("holds", "nothing")]).await;
    analyze(store, &times, 0).await;
    let events = format!("SELECT count(*) FROM events WHERE block BETWEEN {first} AND {last}");
    let detail = format!("events blocks {first} to {last} (2 blocks), no column decoded");
    explain(store, &events, &[("reads", &detail), ("holds", "nothing")]).await;
    explain(store, "SELECT * FROM (VALUES (1, 'a')) AS t(k, v)", &[("holds", "nothing")]).await;
    explain(
        store,
        "SELECT * FROM generate_series(1, 10) ORDER BY 1 DESC",
        &[("holds", "all input for ORDER BY")],
    )
    .await;
}

#[tokio::test]
async fn explain_names_what_a_statement_reads_and_holds() {
    let (_scratch, store) = history::tests::genesis_store(1);
    explain(
        &store,
        "SELECT count(*) FROM blocks a JOIN blocks b ON a.block = b.block",
        &[("holds", "matching rows from the right JOIN input")],
    )
    .await;
    explain(
        &store,
        "SELECT count(*) FROM blocks a JOIN blocks b ON a.hash = b.parent_hash",
        &[
            ("reads", "blocks 0 to 2 (3 blocks)"),
            ("reads", "blocks 0 to 2 (3 blocks)"),
            ("holds", "left input to build the JOIN"),
        ],
    )
    .await;
    explain(
        &store,
        "SELECT hash, count(*) FROM (SELECT hash FROM blocks WHERE block = 1 UNION ALL SELECT hash FROM blocks WHERE block = 2) t GROUP BY hash",
        &[
            ("reads", "block 1 (1 block)"),
            ("reads", "block 2 (1 block)"),
            ("holds", "one result per group for GROUP BY"),
        ],
    )
    .await;
    explain(&store, "SELECT block, count(*) FROM blocks GROUP BY block", &[("holds", "nothing")])
        .await;
    explain(
        &store,
        "SELECT array_agg(block) FROM blocks",
        &[("holds", "input values for aggregation")],
    )
    .await;
    explain(
        &store,
        "WITH RECURSIVE t(n) AS (SELECT block FROM blocks UNION SELECT n + 1 FROM t WHERE n < 0) SELECT * FROM t",
        &[("holds", "working rows for WITH RECURSIVE")],
    )
    .await;
    explain(
        &store,
        "SELECT DISTINCT hash FROM blocks WHERE block BETWEEN 1 AND 2 LIMIT 1",
        &[("reads", "blocks 1 to 2 (2 blocks)"), ("holds", "nothing")],
    )
    .await;
    for name in ["runtimes", "metadata"] {
        let detail = format!("{name} blocks 0 to 2 (3 blocks)");
        let sql = format!("SELECT * FROM {name} LIMIT 1");
        explain(&store, &sql, &[("reads", &detail), ("holds", "nothing")]).await;
    }
}

async fn explain(store: &Arc<Store>, sql: &str, expected: &[(&str, &str)]) {
    let (plans, (blocks, bytes, _)) = statement(store, &format!("EXPLAIN {sql}")).await;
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

async fn analyze(store: &Arc<Store>, sql: &str, expected: u64) {
    let statement_sql = format!("EXPLAIN ANALYZE {sql}");
    let described = tests::describe_schema(
        store,
        None,
        QueryPayload::Sql { sql: statement_sql.clone(), parameters: Vec::new() },
    )
    .await
    .unwrap();
    let (batches, totals) = statement(store, &statement_sql).await;
    let [report] = batches.as_slice() else { panic!("one report per statement") };
    assert_eq!(report.schema().fields(), described.fields());
    let (blocks, bytes, peak) = totals;
    assert_eq!(blocks, expected);
    let last = report.num_rows() - 1;
    assert_eq!(report.column(0).as_string::<i32>().value(last), "cost");
    let cost = crate::session::control::Cost { blocks, bytes, peak };
    assert_eq!(report.column(1).as_string::<i32>().value(last), format!("{cost}"));
    let (_, actual) = statement(store, sql).await;
    assert_eq!(totals, actual);
}
