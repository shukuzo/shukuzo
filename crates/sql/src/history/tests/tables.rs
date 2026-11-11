use crate::history::tests;
use crate::history::tests::{Tree, closed, code, runtimes};
use crate::session::{Head, Session};
use arrow::array::{Array as _, AsArray as _};
use arrow::datatypes::{Schema, UInt32Type};
use arrow_flight::FlightDescriptor;
use arrow_flight::flight_service_server::FlightService as _;
use arrow_flight::sql::{CommandGetTables, CommandStatementQuery, ProstMessageExt as _};
use datafusion::common::{ParamValues, ScalarValue, TableReference};
use datafusion::dataframe::DataFrame;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed, v14};
use parity_scale_codec::Encode;
use scale_info::{MetaType, TypeInfo, meta_type};
use serde_json::json;
use shukuzo_store::file::{self, Kind};
use shukuzo_store::runtime::Code;
use shukuzo_test_support::runtime::metadata_code;
use sp_storage::well_known_keys::CODE;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use tonic::Request;

#[tokio::test]
async fn generated_surface_has_no_stubs() {
    let code = shukuzo_test_utils::vectors::protected("shapes/finney/runtime.code");
    let (_directory, store, _, _, _document) =
        runtimes::setup(&[BTreeMap::from([(CODE.to_vec(), code)])], json!({}), json!({}), 0);
    let mut session = tests::session(&store, 64 << 20).await;
    let captured = Arc::clone(session.tables());
    let RuntimeMetadata::V16(metadata) = &captured.code.as_ref().unwrap().metadata.original().1
    else {
        panic!("unexpected metadata version")
    };
    let rows =
        tests::rows(&mut session, "SELECT table_schema, table_name FROM information_schema.tables")
            .await;
    let schemas = rows.column(0).as_string::<i32>();
    let names = rows.column(1).as_string::<i32>();
    let actual: BTreeSet<_> = (0..rows.num_rows())
        .filter(|&row| schemas.value(row) != "information_schema")
        .map(|row| TableReference::partial(schemas.value(row), names.value(row)))
        .collect();
    let default_schema = session.state().config_options().catalog.default_schema.clone();
    let mut tables: BTreeSet<_> =
        ["blocks", "chains", "extrinsics", "runtimes", "runtime_history", "state"]
            .into_iter()
            .map(|name| TableReference::partial(default_schema.clone(), name))
            .collect();
    let mut entries = 0;
    for pallet in &metadata.pallets {
        if let Some(storage) = &pallet.storage {
            for entry in &storage.entries {
                entries += 1;
                let _ =
                    tables.insert(TableReference::partial(pallet.name.clone(), entry.name.clone()));
                let _ = tables.insert(TableReference::partial(
                    pallet.name.clone(),
                    format!("{}_history", entry.name),
                ));
            }
        }
    }
    assert_eq!(
        actual.symmetric_difference(&tables).collect::<Vec<_>>(),
        Vec::<&TableReference>::new()
    );
    // Table functions exist only in a statement's planning state, beside its calls.
    assert_eq!(
        session.state().table_functions().keys().cloned().collect::<BTreeSet<_>>(),
        BTreeSet::from(["generate_series".to_owned(), "range".to_owned()])
    );
    for sql in [
        "SELECT * FROM runtime_call(0, 'Core', 'version')",
        "SELECT * FROM view_function(0, 'Proxy', 'is_superset', 0, 0)",
    ] {
        let error = session
            .prepare(sql, ParamValues::List(Vec::new()), false)
            .await
            .map(|(plan, _)| plan)
            .unwrap_err();
        assert!(shukuzo_core::error::report(&error).contains("not found"), "{error}");
    }
    assert!(entries > 100);
    let error = session
        .prepare("SELECT * FROM \"Core\".\"version\"()", ParamValues::List(Vec::new()), false)
        .await
        .map(|(plan, _)| plan)
        .unwrap_err();
    assert!(shukuzo_core::error::report(&error).contains("must use a bare name"), "{error}");
}

#[tokio::test]
async fn generated_storage_names_preserve_metadata() {
    let code = code(vec![v14::PalletMetadata {
        name: "Visible",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Physical",
            entries: vec![v14::StorageEntryMetadata {
                name: "value.dot",
                modifier: v14::StorageEntryModifier::Optional,
                ty: v14::StorageEntryType::Plain(meta_type::<u32>()),
                default: 0_u32.encode(),
                docs: Vec::new(),
            }],
        }),
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index: 8,
    }]);
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "value.dot");
    let states = (10..13_u32)
        .map(|value| {
            BTreeMap::from([(CODE.to_vec(), code.clone()), (key.to_vec(), value.encode())])
        })
        .collect();
    let (_directory, store, _, _document) =
        closed(states, Default::default(), None, true, &[], &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    for sql in [
        "SELECT value FROM \"Visible\".\"value.dot\"",
        "SELECT value FROM entry_at('\"Visible\".\"value.dot\"', 4095)",
        "SELECT value FROM entry_at('datafusion.\"Visible\".\"value.dot\"', 4095)",
        "WITH r AS (SELECT value FROM entry_at('\"Visible\".\"value.dot\"', 4095)) SELECT value FROM r",
        "SELECT a.value FROM entry_at('\"Visible\".\"value.dot\"', 4095) a JOIN entry_at('\"Visible\".\"value.dot\"', 4094) b ON a.value = b.value + 1",
        "SELECT value FROM \"Visible\".\"value.dot_history\" WHERE block = 4095",
    ] {
        let rows = tests::rows(&mut session, sql).await;
        assert_eq!(rows.num_rows(), 1, "{sql}");
        assert_eq!(rows.column(0).as_primitive::<UInt32Type>().value(0), 12, "{sql}");
    }
    for sql in [
        "SELECT * FROM visible.\"value.dot\"",
        "SELECT * FROM \"Physical\".\"value.dot\"",
        "SELECT * FROM entry_at('other.\"Visible\".\"value.dot\"', 4095)",
    ] {
        let error = session
            .prepare(sql, ParamValues::List(Vec::new()), false)
            .await
            .map(|(plan, _)| plan)
            .unwrap_err();
        assert!(shukuzo_core::error::report(&error).contains("not found"), "{sql}: {error}");
    }
}

#[tokio::test]
async fn refuse_collisions_without_partial_registration() {
    let code = std::fs::read(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../vectors/shapes/finney/runtime.code"),
    )
    .unwrap();
    let metadata = Code::new(&code, &tests::executor()).unwrap().metadata().unwrap();
    let RuntimeMetadata::V16(metadata) = &metadata.original().1 else {
        panic!("unexpected metadata version")
    };
    for case in ["entry", "history", "pallet", "public", "information_schema"] {
        let mut metadata = metadata.clone();
        let pallet = metadata
            .pallets
            .iter()
            .position(|pallet| {
                pallet.storage.is_some() && pallet.event.is_some() && pallet.name != "System"
            })
            .unwrap();
        let expected = match case {
            "entry" | "history" => {
                let storage = metadata.pallets[pallet].storage.as_mut().unwrap();
                let mut duplicate = storage.entries[0].clone();
                duplicate.name = format!(
                    "{}{}",
                    duplicate.name,
                    match case {
                        "history" => "_history",
                        _ => "",
                    }
                );
                let expected = TableReference::partial(
                    metadata.pallets[pallet].name.clone(),
                    duplicate.name.clone(),
                );
                metadata.pallets[pallet].storage.as_mut().unwrap().entries.push(duplicate);
                expected
            }
            "pallet" => {
                metadata.pallets.push(metadata.pallets[pallet].clone());
                TableReference::bare(metadata.pallets[pallet].name.clone())
            }
            "public" | "information_schema" => {
                metadata.pallets[pallet].name = case.into();
                TableReference::bare(case)
            }
            _ => unreachable!(),
        };
        let code = metadata_code(1, 1, RuntimeMetadataPrefixed::from(metadata));
        let (_directory, store, _, authority, _document) =
            runtimes::setup(&[BTreeMap::from([(CODE.to_vec(), code)])], json!({}), json!({}), 0);
        let error = Session::new(
            &Head::new(Arc::clone(&store)),
            authority.head().unwrap().clone(),
            64 << 20,
        )
        .await
        .expect_err("colliding declarations refuse session construction");
        let datafusion::common::DataFusionError::Plan(message) = error.find_root() else {
            panic!("{case}: {error}")
        };
        assert!(
            message == &format!("SQL object {expected} is declared more than once"),
            "{case}: {error}"
        );
    }
}

fn pallet(name: &'static str, ty: MetaType) -> v14::PalletMetadata {
    v14::PalletMetadata {
        name,
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Physical",
            entries: vec![v14::StorageEntryMetadata {
                name: "Value",
                modifier: v14::StorageEntryModifier::Optional,
                ty: v14::StorageEntryType::Plain(ty),
                default: Vec::new(),
                docs: Vec::new(),
            }],
        }),
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index: 8,
    }
}

#[tokio::test]
async fn storage_history_omits_an_unwritten_block_between_writes() {
    let code = code(vec![pallet("Visible", meta_type::<u32>())]);
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value");
    let states = [None, Some(10_u32), Some(10), Some(12)].map(|value| {
        let mut state = BTreeMap::from([(CODE.to_vec(), code.clone())]);
        if let Some(value) = value {
            let _ = state.insert(key.to_vec(), value.encode());
        }
        state
    });
    let (_directory, store, headers, mut authority, _document) =
        runtimes::setup(&states, json!({}), json!({}), 0);
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
    let metadata = store.runtime(&code).unwrap().metadata().unwrap().identity();
    for close in [false, true] {
        if close {
            store.close_all().unwrap();
        }
        let mut session = tests::session(&store, 64 << 20).await;
        let storage = |from, to| {
            format!("storage('Visible', 'Value', X'{}', {from}, {to})", hex::encode(metadata))
        };
        let rows = tests::rows(
            &mut session,
            &format!("SELECT block, value FROM {} ORDER BY block", storage(1, 3)),
        )
        .await;
        assert_eq!(
            (0..rows.num_rows())
                .map(|row| (
                    rows.column(0).as_primitive::<UInt32Type>().value(row),
                    rows.column(1).as_primitive::<UInt32Type>().value(row),
                ))
                .collect::<Vec<_>>(),
            [(1, 10), (3, 12)]
        );
        let unwritten =
            tests::rows(&mut session, &format!("SELECT block, value FROM {}", storage(2, 2))).await;
        assert_eq!(unwritten.num_rows(), 0);
        let point =
            tests::rows(&mut session, r#"SELECT value FROM entry_at('"Visible"."Value"', 2)"#)
                .await;
        assert_eq!(point.num_rows(), 1);
        assert_eq!(point.column(0).as_primitive::<UInt32Type>().value(0), 10);
    }
}

#[tokio::test]
async fn keep_the_captured_metadata() {
    let states = [
        BTreeMap::from([(CODE.to_vec(), code(vec![pallet("Before", meta_type::<u32>())]))]),
        BTreeMap::from([(CODE.to_vec(), code(vec![pallet("After", meta_type::<bool>())]))]),
        BTreeMap::from([(CODE.to_vec(), code(vec![pallet("After", meta_type::<bool>())]))]),
    ];
    let (_directory, store, headers, mut authority, _document) =
        runtimes::setup(&states, json!({}), json!({}), 0);
    let before = tests::session(&store, 64 << 20).await;
    runtimes::append(&store, &mut authority, &headers[1], &states[0], &states[1]);
    // reason: block 2 is the first executed by the code written at block 1.
    runtimes::append(&store, &mut authority, &headers[2], &states[1], &states[2]);
    let after = tests::session(&store, 64 << 20).await;
    for (session, present, absent) in [(&before, "Before", "After"), (&after, "After", "Before")] {
        let tables = session.state().catalog_list().catalog("datafusion").unwrap();
        assert!(tables.schema(present).is_some());
        assert!(tables.schema(absent).is_none());
        assert!(tables.schema(present).unwrap().table_names().contains(&"Value".into()));
    }
}

#[tokio::test]
async fn generated_points_stop_at_the_head_schema_range() {
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value").to_vec();
    let integer = code(vec![pallet("Visible", meta_type::<u32>())]);
    let boolean = code(vec![pallet("Visible", meta_type::<bool>())]);
    // reason: each `:code` is written one block before the layout it executes.
    let states = vec![
        BTreeMap::from([(CODE.to_vec(), boolean), (key.clone(), 10_u32.encode())]),
        BTreeMap::from([(CODE.to_vec(), integer.clone()), (key.clone(), true.encode())]),
        BTreeMap::from([(CODE.to_vec(), integer), (key, 12_u32.encode())]),
    ];
    // reason: the integer layout of 4093 is executed by the bootstrap state's `:code`.
    let (_directory, store, _, _document) = tests::bootstrapped::<3>(
        states[1][CODE].clone(),
        states,
        Default::default(),
        &tests::Setup { format: None, equal: true, snapshots: &[], aliases: &[], close: true },
    );
    let mut session = tests::session(&store, 64 << 20).await;
    for block in [4093, 4094] {
        let error = session
            .prepare(
                &format!("SELECT * FROM entry_at('\"Visible\".\"Value\"', {block})"),
                ParamValues::List(Vec::new()),
                false,
            )
            .await
            .map(|(plan, _)| plan)
            .unwrap_err();
        assert!(
            shukuzo_core::error::report(&error).contains("differs from the declared one"),
            "{error}"
        );
    }
    for sql in [
        "SELECT value FROM entry_at('\"Visible\".\"Value\"', 4095)",
        "SELECT value FROM \"Visible\".\"Value_history\"",
    ] {
        let rows = tests::rows(&mut session, sql).await;
        assert_eq!(rows.num_rows(), 1, "{sql}");
        assert_eq!(rows.column(0).as_primitive::<UInt32Type>().value(0), 12, "{sql}");
    }
}

#[tokio::test]
async fn typed_points_keep_unwritten_rows_after_upgrade() {
    let runtime = |value| {
        let mut declaration = pallet("Visible", value);
        declaration.storage.as_mut().unwrap().entries[0].ty = v14::StorageEntryType::Map {
            hashers: vec![v14::StorageHasher::Identity],
            key: meta_type::<u32>(),
            value,
        };
        code(vec![declaration])
    };
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Value");
    let key = |index: u32| [prefix.as_slice(), &index.encode()].concat();
    // reason: each `:code` is written one block before the layout it executes.
    let states = vec![
        BTreeMap::from([
            (CODE.to_vec(), runtime(meta_type::<bool>())),
            (key(0), 37_u32.encode()),
            (key(1), 10_u32.encode()),
        ]),
        BTreeMap::from([
            (CODE.to_vec(), runtime(meta_type::<u32>())),
            (key(0), 37_u32.encode()),
            (key(1), true.encode()),
        ]),
        BTreeMap::from([
            (CODE.to_vec(), runtime(meta_type::<u32>())),
            (key(0), 37_u32.encode()),
            (key(1), 12_u32.encode()),
        ]),
    ];
    // reason: the integer layout of 4093 is executed by the bootstrap state's `:code`.
    let (_directory, store, _, _document) = tests::bootstrapped::<3>(
        states[1][CODE].clone(),
        states,
        Default::default(),
        &tests::Setup { format: None, equal: false, snapshots: &[], aliases: &[], close: true },
    );
    let mut session = tests::session(&store, 64 << 20).await;
    // reason: schema changes do not create storage snapshots, so the unwritten key keeps
    // its last write at 4093.
    for relation in ["\"Visible\".\"Value\"", "entry_at('\"Visible\".\"Value\"', 4095)"] {
        let sql = format!("SELECT key_0, block, value FROM {relation} ORDER BY key_0");
        assert_eq!(points(&mut session, &sql).await, [(0, 4093, 37), (1, 4095, 12)], "{relation}");
    }
}

/// The `(key_0, block, value)` rows of a `u32`-keyed, `u32`-valued point statement.
async fn points(session: &mut Session, sql: &str) -> Vec<(u32, u32, u32)> {
    let batch = tests::rows(session, sql).await;
    let [keys, blocks, values] =
        [0, 1, 2].map(|column| batch.column(column).as_primitive::<UInt32Type>());
    (0..batch.num_rows())
        .map(|row| (keys.value(row), blocks.value(row), values.value(row)))
        .collect()
}

#[tokio::test]
async fn typed_points_report_the_selected_version() {
    let runtime = code(vec![{
        let mut declaration = pallet("Visible", meta_type::<u32>());
        declaration.storage.as_mut().unwrap().entries[0].ty = v14::StorageEntryType::Map {
            hashers: vec![v14::StorageHasher::Identity],
            key: meta_type::<u32>(),
            value: meta_type::<u32>(),
        };
        declaration
    }]);
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Value");
    let state = |values: [u32; 3]| {
        let mut state = BTreeMap::from([(CODE.to_vec(), runtime.clone())]);
        for (index, value) in (0_u32..).zip(values) {
            let _ = state.insert([prefix.as_slice(), &index.encode()].concat(), value.encode());
        }
        state
    };
    // reason: key 0 is never written after the first history point 4093, key 1 is written at 4094
    // and key 2 at 4095; two writes over three live keys trigger no snapshot at 4095.
    let states = vec![state([37, 10, 1]), state([37, 11, 1]), state([37, 11, 2])];
    let (_directory, store, _, _document) = tests::bootstrapped::<3>(
        runtime.clone(),
        states,
        Default::default(),
        &tests::Setup { format: None, equal: false, snapshots: &[], aliases: &[], close: true },
    );
    let mut session = tests::session(&store, 64 << 20).await;
    for (relation, expected) in [
        ("\"Visible\".\"Value\"", [(0, 4093, 37), (1, 4094, 11), (2, 4095, 2)]),
        ("entry_at('\"Visible\".\"Value\"', 4095)", [(0, 4093, 37), (1, 4094, 11), (2, 4095, 2)]),
        ("entry_at('\"Visible\".\"Value\"', 4094)", [(0, 4093, 37), (1, 4094, 11), (2, 4093, 1)]),
    ] {
        let sql = format!("SELECT key_0, block, value FROM {relation} ORDER BY key_0");
        assert_eq!(points(&mut session, &sql).await, expected, "{relation}");
        let sql = format!("SELECT key_0, value FROM {relation} ORDER BY key_0");
        let batch = tests::rows(&mut session, &sql).await;
        let values: Vec<_> = (0..batch.num_rows())
            .map(|row| {
                [0, 1].map(|column| batch.column(column).as_primitive::<UInt32Type>().value(row))
            })
            .collect();
        assert_eq!(values, expected.map(|(key, _, value)| [key, value]), "{relation}");
    }
}

#[tokio::test]
async fn generated_history_preserves_compatible_metadata() {
    #[derive(Encode, TypeInfo)]
    struct NestedBefore {
        amount: u32,
    }
    #[derive(Encode, TypeInfo)]
    struct Before {
        nested: NestedBefore,
    }
    #[derive(Encode, TypeInfo)]
    struct NestedAfter {
        amount: u32,
    }
    #[derive(Encode, TypeInfo)]
    struct After {
        nested: NestedAfter,
    }
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value").to_vec();
    let before = code(vec![pallet("Visible", meta_type::<Before>())]);
    let after = code(vec![pallet("Visible", meta_type::<After>())]);
    let states = vec![
        BTreeMap::from([
            (CODE.to_vec(), before),
            (key.clone(), Before { nested: NestedBefore { amount: 10 } }.encode()),
        ]),
        BTreeMap::from([
            (CODE.to_vec(), after.clone()),
            (key.clone(), After { nested: NestedAfter { amount: 11 } }.encode()),
        ]),
        BTreeMap::from([
            (CODE.to_vec(), after),
            (key, After { nested: NestedAfter { amount: 12 } }.encode()),
        ]),
    ];
    let (_directory, store, _, _document) =
        closed(states, Default::default(), None, true, &[], &[]);
    let session = tests::session(&store, 64 << 20).await;
    for (relation, expected) in [
        ("\"Visible\".\"Value_history\"", vec![10, 11, 12]),
        ("entry_at('\"Visible\".\"Value\"', 4093)", vec![10]),
        ("\"Visible\".\"Value\"", vec![12]),
    ] {
        let plan = session
            .prepare(
                &format!("SELECT value FROM {relation} ORDER BY block"),
                ParamValues::List(Vec::new()),
                false,
            )
            .await
            .map(|(plan, _)| plan)
            .map_err(|error| format!("{relation}: {error}"))
            .unwrap();
        let arrow::datatypes::DataType::Struct(fields) = plan.schema().field(0).data_type() else {
            panic!("record fields")
        };
        assert_eq!(
            fields[0].metadata()["scale_path"],
            NestedAfter::type_info().path.segments.join("::")
        );
        let batches = DataFrame::new(session.state().clone(), plan).collect().await.unwrap();
        let values: Vec<_> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_struct()
                    .column(0)
                    .as_struct()
                    .column(0)
                    .as_primitive::<UInt32Type>()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(values, expected, "{relation}");
    }
}

#[tokio::test]
async fn table_columns_do_not_read_history() {
    let code = code(vec![pallet("Visible", meta_type::<u32>())]);
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value");
    let state = BTreeMap::from([(CODE.to_vec(), code), (key.to_vec(), 17_u32.encode())]);
    for first in [0, 4095] {
        let (_directory, store, _, _, _document) =
            runtimes::setup(core::slice::from_ref(&state), json!({}), json!({}), first);
        let mut session = tests::session(&store, 64 << 20).await;
        let rows = tests::rows(&mut session, "SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = 'Visible' ORDER BY table_name, ordinal_position").await;
        let [tables, names] = [0, 1].map(|column| rows.column(column).as_string::<i32>());
        let columns: Vec<_> = (0..rows.num_rows())
            .map(|row| (tables.value(row).to_owned(), names.value(row).to_owned()))
            .collect();
        assert_eq!(
            columns,
            ["Value", "Value_history"]
                .into_iter()
                .flat_map(|table| ["block", "hashed", "value"]
                    .map(|column| (table.to_owned(), column.to_owned())))
                .collect::<Vec<_>>()
        );
        let before_server = Arc::strong_count(&store);
        let server =
            crate::flight::Server::new(Arc::new(Head::new(Arc::clone(&store))), 1, 1, None);
        let warm = CommandGetTables { include_schema: true, ..Default::default() };
        let _ = server
            .get_schema(attached(FlightDescriptor::new_cmd(prost::Message::encode_to_vec(
                &warm.as_any(),
            ))))
            .await
            .unwrap();
        let owners = Arc::strong_count(&store);
        for sql in [
            r#"SELECT * FROM "Visible"."Value""#,
            r#"SELECT * FROM "Visible"."Value_history""#,
            "SELECT * FROM state",
            "SELECT body FROM blocks",
        ] {
            let command = CommandStatementQuery { query: sql.into(), transaction_id: None };
            let result = server
                .get_schema(attached(FlightDescriptor::new_cmd(prost::Message::encode_to_vec(
                    &command.as_any(),
                ))))
                .await
                .map_err(|error| format!("{sql}: {error}"))
                .unwrap();
            let fields = Schema::try_from(result.into_inner()).unwrap();
            assert!(!fields.fields().is_empty());
            // reason: a described statement has no result yet, so its schema states no status.
            assert!(!fields.metadata().contains_key("shukuzo.status"), "{sql}");
            assert_eq!(Arc::strong_count(&store), owners, "{sql}");
        }
        let command = CommandGetTables { include_schema: true, ..Default::default() };
        let _ = server
            .get_schema(attached(FlightDescriptor::new_cmd(prost::Message::encode_to_vec(
                &command.as_any(),
            ))))
            .await
            .unwrap();
        assert_eq!(Arc::strong_count(&store), owners);
        drop(server);
        assert_eq!(
            Arc::strong_count(&store),
            before_server,
            "the template catalogue ends with its server"
        );
        for sql in [
            r#"DESCRIBE "Visible"."Value""#,
            r#"DESC "Visible"."Value_history""#,
            r#"DESCRIBE SELECT value FROM "Visible"."Value""#,
        ] {
            assert_eq!(
                tests::rows(&mut session, sql).await.num_rows(),
                if sql.contains("SELECT") { 1 } else { 3 },
                "{sql}"
            );
        }
        for sql in [
            r#"SELECT * FROM "Visible"."Value" LIMIT 0"#,
            r#"SELECT * FROM "Visible"."Value_history" WHERE false"#,
            r#"WITH selected AS (SELECT * FROM "Visible"."Value") SELECT count(*) FROM selected"#,
            r#"SELECT 1 WHERE EXISTS (SELECT 1 FROM "Visible"."Value")"#,
            r#"SELECT (SELECT count(*) FROM "Visible"."Value_history") AS total"#,
        ] {
            let _ = session.prepare(sql, ParamValues::List(Vec::new()), false).await.unwrap();
        }
    }
    let (_directory, store, _, _document) =
        closed(vec![state; 3], Default::default(), None, true, &[], &[]);
    let session = tests::session(&store, 64 << 20).await;
    let tables = session.state().catalog_list().catalog("datafusion").unwrap();
    for schema in ["public", "Visible"] {
        let declarations = tables.schema(schema).unwrap();
        for name in declarations.table_names() {
            let fields = declarations.table(&name).await.unwrap().unwrap().schema();
            let relation = TableReference::partial(schema, name.as_str()).to_quoted_string();
            let plan = session
                .prepare(
                    &format!("SELECT * FROM {relation} LIMIT 0"),
                    ParamValues::List(Vec::new()),
                    false,
                )
                .await
                .map(|(plan, _)| plan)
                .unwrap();
            assert_eq!(fields.fields(), plan.schema().fields(), "{relation}");
        }
    }
}

#[tokio::test]
async fn recursive_values_read_as_their_bytes_at_each_block() {
    let code = code(vec![pallet("Visible", meta_type::<Tree>())]);
    let identity = Code::new(&code, &tests::executor()).unwrap().metadata().unwrap().identity();
    let upgraded = tests::code(vec![pallet("Visible", meta_type::<bool>())]);
    let upgraded_identity =
        Code::new(&upgraded, &tests::executor()).unwrap().metadata().unwrap().identity();
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value");
    for case in ["all", "absent", "deleted", "upgraded", "open"] {
        let mut states = [11, 12, 13].map(|value| {
            BTreeMap::from([
                (CODE.to_vec(), code.clone()),
                (key.to_vec(), Tree::Next(Box::new(Tree::Leaf(value))).encode()),
            ])
        });
        if case == "deleted" {
            for state in &mut states[1..] {
                let _ = state.remove(key.as_slice());
            }
        }
        if case == "absent" {
            for state in &mut states {
                let _ = state.remove(key.as_slice());
            }
        }
        if case == "upgraded" {
            // reason: the upgrade writes `:code` at 4094; block 4095 executes it.
            let _ = states[1].insert(CODE.to_vec(), upgraded.clone());
            let _ = states[2].insert(CODE.to_vec(), upgraded.clone());
            let _ = states[2].insert(key.to_vec(), true.encode());
        }
        let (_directory, store, _, _document) = if case == "open" {
            tests::imported(states.into(), Default::default(), None, true, &[], &[], false)
        } else {
            closed(states.into(), Default::default(), None, true, &[], &[])
        };
        let mut session = tests::session(&store, 64 << 20).await;
        for block in [4093, 4094, 4095] {
            // reason: the head metadata types every block but the upgraded case's, whose blocks
            // each read under the metadata that typed them.
            let sql = if case == "upgraded" {
                let metadata = if block < 4095 { identity } else { upgraded_identity };
                format!(
                    "SELECT block, value FROM storage('Visible', 'Value', X'{}', {block}, {block})",
                    hex::encode(metadata)
                )
            } else {
                format!("SELECT block, value FROM entry_at('\"Visible\".\"Value\"', {block})")
            };
            let row = tests::rows(&mut session, &sql).await;
            if case == "absent" || case == "deleted" && block > 4093 {
                assert_eq!(row.num_rows(), 0, "{case}: {block}");
                continue;
            }
            assert_eq!(row.num_rows(), 1, "{case}: {block}");
            assert_eq!(row.column(0).as_primitive::<UInt32Type>().value(0), block, "{case}");
            if case == "upgraded" && block == 4095 {
                assert!(row.column(1).as_boolean().value(0));
                continue;
            }
            assert_eq!(
                tests::opaque(row.column(1)),
                [(Tree::Next(Box::new(Tree::Leaf(11 + block - 4093))).encode(), identity)],
                "{case}: {block}"
            );
        }
        if case == "upgraded" {
            let sql = format!(
                "SELECT * FROM storage('Visible', 'Value', X'{}', 4095, 4095)",
                hex::encode(identity)
            );
            let error = session
                .prepare(&sql, ParamValues::List(Vec::new()), false)
                .await
                .map(|(plan, _)| plan)
                .unwrap_err();
            let error = shukuzo_core::error::report(&error);
            assert!(error.contains("metadata identity is not selected"), "{error}");
        }
        if case == "deleted" {
            // reason: the range form keeps the authenticated deletion as a row without a value.
            let sql = format!(
                "SELECT block, value FROM storage('Visible', 'Value', X'{}', 4093, 4095) ORDER BY block",
                hex::encode(identity)
            );
            let rows = tests::rows(&mut session, &sql).await;
            assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[4093, 4094]);
            assert_eq!(rows.column(1).null_count(), 1);
            assert!(rows.column(1).is_null(1));
        }
    }
}

#[tokio::test]
async fn blocks_after_the_head_refuse_points_and_ranges() {
    let code = code(vec![pallet("Visible", meta_type::<u32>())]);
    let identity = Code::new(&code, &tests::executor()).unwrap().metadata().unwrap().identity();
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value");
    let states = [11_u32, 12, 13].map(|value| {
        BTreeMap::from([(CODE.to_vec(), code.clone()), (key.to_vec(), value.encode())])
    });
    let (_directory, store, _, _document) =
        closed(states.into(), Default::default(), None, true, &[], &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    let row = tests::rows(
        &mut session,
        "SELECT block, value FROM entry_at('\"Visible\".\"Value\"', 4093)",
    )
    .await;
    assert_eq!(row.num_rows(), 1);
    assert_eq!(row.column(0).as_primitive::<UInt32Type>().value(0), 4093);
    assert_eq!(row.column(1).as_primitive::<UInt32Type>().value(0), 11);
    for (sql, message) in [
        (
            "SELECT * FROM entry_at('\"Visible\".\"Value\"', 4096)".to_owned(),
            "no history is kept at block 4096",
        ),
        (
            format!(
                "SELECT * FROM storage('Visible', 'Value', X'{}', 4096, 4096)",
                hex::encode(identity)
            ),
            "4096",
        ),
    ] {
        let error =
            session.prepare(&sql, ParamValues::List(Vec::new()), false).await.map(|(plan, _)| plan);
        let error = match error {
            Ok(plan) => DataFrame::new(session.state().clone(), plan)
                .collect()
                .await
                .map(|_| ())
                .unwrap_err(),
            Err(error) => error,
        };
        let error = shukuzo_core::error::report(&error);
        assert!(error.contains(message), "{sql}: {error}");
    }
}

#[tokio::test]
async fn empty_declared_entry_is_absent() {
    let code = code(vec![v14::PalletMetadata {
        name: "Visible",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Physical",
            entries: vec![v14::StorageEntryMetadata {
                name: "Empty",
                modifier: v14::StorageEntryModifier::Optional,
                ty: v14::StorageEntryType::Plain(meta_type::<u32>()),
                default: 0_u32.encode(),
                docs: Vec::new(),
            }],
        }),
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index: 8,
    }]);
    let metadata = Code::new(&code, &tests::executor()).unwrap().metadata().unwrap();
    let identity = metadata.identity();
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Empty");
    let entry =
        shukuzo_core::merkle::Entry::Main(shukuzo_core::merkle::Entry::of(&prefix).into_owned());
    let state = BTreeMap::from([(CODE.to_vec(), code)]);
    let (_directory, store, _, _document) =
        closed(vec![state; 3], Default::default(), None, true, &[], &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    let captured = store
        .history(
            session.head(),
            &[shukuzo_store::import::Requested {
                entries: Some(BTreeSet::from([entry.clone()])),
                blocks: 4093..=4095,
            }],
            None,
        )
        .unwrap();
    let mut scan = captured
        .scan(&Kind::Storage(file::Storage::Changes(entry)), 4093..=4095, 64 << 20)
        .unwrap();
    while let Some(required) = scan.required().unwrap() {
        if let Some(rows) = scan.read(required).unwrap() {
            assert_eq!(rows, []);
        }
    }
    for sql in [
        r#"SELECT * FROM "Visible"."Empty""#.to_owned(),
        r#"SELECT * FROM entry_at('"Visible"."Empty"', 4094)"#.to_owned(),
        r#"SELECT * FROM "Visible"."Empty_history""#.to_owned(),
        format!(
            "SELECT * FROM storage('Visible', 'Empty', X'{}', 4093, 4095)",
            hex::encode(identity)
        ),
    ] {
        for suffix in ["", " LIMIT 0"] {
            let rows = tests::rows(&mut session, &format!("{sql}{suffix}")).await;
            assert_eq!(
                rows.schema_ref().field_with_name("value").unwrap().data_type(),
                &arrow::datatypes::DataType::UInt32
            );
            assert_eq!(rows.num_rows(), 0, "{sql}");
        }
    }
}

#[tokio::test]
async fn schema_bindings_use_parameters() {
    let code = code(vec![pallet("Visible", meta_type::<u32>())]);
    let metadata = Code::new(&code, &tests::executor()).unwrap().metadata().unwrap();
    let identity = metadata.identity();
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value");
    let states = (10..13_u32)
        .map(|value| {
            BTreeMap::from([(CODE.to_vec(), code.clone()), (key.to_vec(), value.encode())])
        })
        .collect();
    let (_directory, store, _, _document) =
        closed(states, Default::default(), None, true, &[], &[]);
    let session = tests::session(&store, 64 << 20).await;
    let parameters: ParamValues = vec![ScalarValue::UInt32(Some(2))].into();
    let sql = r#"WITH selected AS (SELECT value FROM entry_at('"Visible"."Value"', 4093 + 2)), again AS (SELECT value FROM selected) SELECT a.value FROM again a JOIN entry_at('"Visible"."Value"', 4093) b ON a.value = b.value + $1"#;
    let first =
        session.prepare(sql, parameters.clone(), false).await.map(|(plan, _)| plan).unwrap();
    let second = session
        .prepare(
            r#"SELECT value FROM entry_at('"Visible"."Value"', 4094) WHERE value = $expected"#,
            ParamValues::Map(std::collections::HashMap::from([(
                "expected".into(),
                ScalarValue::UInt32(Some(11)).into(),
            )])),
            false,
        )
        .await
        .map(|(plan, _)| plan)
        .unwrap();
    let repeated = session.prepare(sql, parameters, false).await.map(|(plan, _)| plan).unwrap();
    let historical = session.prepare(
        &format!("SELECT value FROM storage('Visible', 'Value', {}, 4093, 4093 + 2) WHERE block = $1 + 2", tests::constant(&ScalarValue::Binary(Some(identity.to_vec())))),
        vec![ScalarValue::UInt32(Some(4093))].into(), false,
    ).await.map(|(plan, _)| plan).unwrap();
    for (plan, expected) in [(first, 12), (second, 11), (repeated, 12), (historical, 12)] {
        let rows = DataFrame::new(session.state().clone(), plan).collect().await.unwrap();
        let values: Vec<_> = rows
            .iter()
            .flat_map(|batch| batch.column(0).as_primitive::<UInt32Type>().values().to_vec())
            .collect();
        assert_eq!(values, [expected]);
    }
    for (sql, diagnostic) in [
        ("SELECT * FROM generate_series(start := 1, stop := 2)", "Unsupported function argument"),
        (
            r#"SELECT * FROM entry_at('"Visible"."Value"', n := 4093)"#,
            "Unsupported function argument",
        ),
        (
            r#"SELECT * FROM entry_at('"Visible"."Value"', N => 4093)"#,
            "Unsupported function argument",
        ),
        (
            r#"SELECT * FROM LATERAL entry_at('"Visible"."Value"', "n" := 4093)"#,
            "Unsupported function argument",
        ),
        (
            r#"SELECT * FROM entry_at('"Visible"."Value"', 4093, n := 4095)"#,
            "Unsupported function argument",
        ),
        (r#"SELECT * FROM "Visible"."Value_at"(4093)"#, "must use a bare name"),
        (
            "SELECT * FROM datafusion.public.storage('Visible', 'Value', NULL, 4093, 4095)",
            "must use a bare name",
        ),
        ("SELECT * FROM entry_at()", "invalid arguments"),
        (r#"SELECT * FROM entry_at('"Visible"."Value"', -1)"#, "nonnegative integer"),
        (r#"SELECT * FROM entry_at('"Visible"."Value"', value)"#, "bound constants"),
        ("SELECT * FROM storage('Visible', 'Value', X'00', 4093, 4095)", "metadata identity"),
    ] {
        let error = session
            .prepare(sql, ParamValues::List(Vec::new()), false)
            .await
            .map(|(plan, _)| plan)
            .unwrap_err();
        assert!(shukuzo_core::error::report(&error).contains(diagnostic), "{sql}: {error}");
    }
    for (sql, parameters) in [
        (
            r#"SELECT * FROM entry_at('"Visible"."Value"', $missing)"#,
            ParamValues::Map(std::collections::HashMap::new()),
        ),
        (
            r#"SELECT * FROM entry_at('"Visible"."Value"', $1)"#,
            vec![ScalarValue::UInt32(Some(4093))].into(),
        ),
        (
            "SELECT * FROM storage($1, $2, $3, 4093, 4095)",
            vec![
                ScalarValue::Utf8(Some("Visible".into())),
                ScalarValue::Utf8(Some("Value".into())),
                ScalarValue::Binary(Some(identity.to_vec())),
            ]
            .into(),
        ),
    ] {
        let error =
            session.prepare(sql, parameters, false).await.map(|(plan, _)| plan).unwrap_err();
        assert!(shukuzo_core::error::report(&error).contains("bound constants"), "{sql}: {error}");
    }
    let plan = session
        .prepare(
            "SELECT $1 AS value",
            vec![ScalarValue::Utf8(Some("native parameter".into()))].into(),
            false,
        )
        .await
        .map(|(plan, _)| plan)
        .unwrap();
    let rows = DataFrame::new(session.state().clone(), plan).collect().await.unwrap();
    assert_eq!(rows[0].column(0).as_string::<i32>().value(0), "native parameter");
}

#[derive(Clone, Encode, TypeInfo)]
struct Node {
    value: u16,
    next: Option<Box<Self>>,
}

#[tokio::test]
async fn saved_examples_execute() {
    let entry = |name, modifier, ty| v14::StorageEntryMetadata {
        name,
        modifier,
        ty,
        default: Vec::new(),
        docs: Vec::new(),
    };
    let code = code(vec![v14::PalletMetadata {
        name: "Types",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Types",
            entries: vec![
                entry(
                    "Nodes",
                    v14::StorageEntryModifier::Optional,
                    v14::StorageEntryType::Map {
                        hashers: vec![v14::StorageHasher::Twox64Concat],
                        key: meta_type::<u32>(),
                        value: meta_type::<Node>(),
                    },
                ),
                entry(
                    "Options",
                    v14::StorageEntryModifier::Optional,
                    v14::StorageEntryType::Plain(meta_type::<Option<Option<u64>>>()),
                ),
            ],
        }),
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index: 8,
    }]);
    let metadata = Code::new(&code, &tests::executor()).unwrap().metadata().unwrap();
    let identity = metadata.identity();
    let nodes = frame_decode::storage::encode_storage_key_prefix("Types", "Nodes");
    let options = frame_decode::storage::encode_storage_key_prefix("Types", "Options");
    let key = |account: u32| {
        [nodes.as_slice(), &sp_crypto_hashing::twox_64(&account.encode()), &account.encode()]
            .concat()
    };
    let leaf = |value| Node { value, next: None };
    let chain = |parent, child| Node { value: parent, next: Some(Box::new(leaf(child))) };
    let states = [
        (chain(7, 9), chain(5, 6), None::<Option<u64>>),
        (chain(7, 9), chain(5, 8), Some(None)),
        (chain(7, 10), leaf(5), Some(Some(u64::MAX))),
    ]
    .map(|(first, second, value)| {
        BTreeMap::from([
            (CODE.to_vec(), code.clone()),
            (key(1), first.encode()),
            (key(2), second.encode()),
            (options.to_vec(), value.encode()),
        ])
    });
    let (_directory, store, _, _) = closed(states.into(), Default::default(), None, true, &[], &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    let rows = tests::rows(
        &mut session,
        "SELECT key_0, block, value FROM \"Types\".\"Nodes_history\" ORDER BY block, key_0",
    )
    .await;
    let values = tests::opaque(rows.column(2));
    assert_eq!(
        (0..rows.num_rows())
            .map(|row| (
                rows.column(0).as_primitive::<UInt32Type>().value(row),
                rows.column(1).as_primitive::<UInt32Type>().value(row),
                values[row].clone(),
            ))
            .collect::<Vec<_>>(),
        [
            (1, 4093, chain(7, 9)),
            (2, 4093, chain(5, 6)),
            (1, 4094, chain(7, 9)),
            (2, 4094, chain(5, 8)),
            (1, 4095, chain(7, 10)),
            (2, 4095, leaf(5)),
        ]
        .map(|(key, block, node)| (key, block, (node.encode(), identity)))
    );
    let rows =
        tests::rows(&mut session, include_str!("../../../../../docs/types/options.sql")).await;
    let absent = rows.column(1).as_boolean();
    let tags = rows.column(2).as_primitive::<arrow::datatypes::UInt8Type>();
    let none = rows.column(3).as_boolean();
    let some = rows.column(4).as_primitive::<arrow::datatypes::UInt64Type>();
    assert_eq!(
        (0..rows.num_rows())
            .map(|row| (
                rows.column(0).as_primitive::<UInt32Type>().value(row),
                absent.value(row),
                tags.is_valid(row).then(|| tags.value(row)),
                none.is_valid(row).then(|| none.value(row)),
                some.is_valid(row).then(|| some.value(row)),
            ))
            .collect::<Vec<_>>(),
        [
            (4093, true, None, None, None),
            (4094, false, Some(0), Some(true), None),
            (4095, false, Some(1), None, Some(u64::MAX)),
        ]
    );
}

#[tokio::test]
async fn heads_before_the_first_history_point_have_no_typed_relations() {
    let state =
        BTreeMap::from([(CODE.to_vec(), code(vec![pallet("Visible", meta_type::<u32>())]))]);
    let (_directory, store, _, _) =
        closed(vec![state; 3], Default::default(), None, true, &[], &[]);
    for (number, typed) in [(4092, false), (4093, true)] {
        let head =
            store.finalized(Some(&sp_runtime::generic::BlockId::Number(number))).unwrap().unwrap();
        assert_eq!(store.first_history_point().unwrap(), 4093);
        let mut session =
            Session::new(&Head::new(Arc::clone(&store)), head, 64 << 20).await.unwrap();
        let storage = session
            .prepare(
                r#"SELECT * FROM "Visible"."Value_history""#,
                ParamValues::List(Vec::new()),
                false,
            )
            .await
            .map(|(plan, _)| plan);
        assert_eq!(storage.is_ok(), typed, "{storage:?}");
        let extrinsics = tests::rows(&mut session, "SELECT count(*) FROM extrinsics").await;
        assert_eq!(extrinsics.column(0).as_primitive::<arrow::datatypes::Int64Type>().value(0), 0);
    }
}

#[tokio::test]
async fn history_code_sources_start_at_first_history_point() {
    let state =
        BTreeMap::from([(CODE.to_vec(), code(vec![pallet("Visible", meta_type::<u32>())]))]);
    let (_directory, store, _, _document) =
        closed(vec![state; 3], Default::default(), None, true, &[], &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    let rows = tests::rows(&mut session, r#"SELECT * FROM "Visible"."Value_history""#).await;
    assert_eq!(rows.num_rows(), 0);
}

#[tokio::test]
async fn open_storage_diff_reads_the_first_history_point() {
    let [parent, first, last] = [
        Vec::new(),
        vec![pallet("Visible", meta_type::<u32>())],
        vec![pallet("Visible", meta_type::<u64>())],
    ]
    .map(code);
    let states = vec![
        BTreeMap::from([(CODE.to_vec(), first.clone())]),
        BTreeMap::from([(CODE.to_vec(), first.clone())]),
        BTreeMap::from([(CODE.to_vec(), last.clone())]),
    ];
    // reason: the first history point 4093 writes `:code` over the bootstrap block 4092, whose
    // state the flat tables hold until the first range closes.
    let (_directory, store, _, _document) = tests::bootstrapped::<3>(
        parent,
        states,
        Default::default(),
        &tests::Setup { format: None, equal: false, snapshots: &[], aliases: &[], close: false },
    );
    let mut session = tests::session(&store, 64 << 20).await;
    let rows = tests::rows(
        &mut session,
        "SELECT previous_value, value FROM storage_diff(4093, 4095) WHERE key = X'3a636f6465'",
    )
    .await;
    assert_eq!(rows.num_rows(), 1);
    assert_eq!(rows.column(0).as_binary::<i32>().value(0), first.as_slice());
    assert_eq!(rows.column(1).as_binary::<i32>().value(0), last.as_slice());
}

/// A warp sync's state import, the finality of the block after it and the closing of that first
/// history point's snapshot, which the closing thread writes beside import, leave the head tables
/// readable in the same process exactly as a restart over the same store reads them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn head_tables_follow_state_import() {
    use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
    use shukuzo_core::block::Header;
    use shukuzo_store::Store;
    use shukuzo_store::pruning::Pruning;
    use sp_runtime::traits::{BlakeTwo256, Hash as _};
    use sp_storage::StateVersion;
    use sp_trie::{LayoutV1, TrieConfiguration as _};

    let code = code(vec![pallet("Visible", meta_type::<u32>())]);
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value").to_vec();
    let states = [7_u32, 8].map(|value| {
        BTreeMap::from([(CODE.to_vec(), code.clone()), (key.clone(), value.encode())])
    });
    let mut headers: Vec<Header> = Vec::new();
    for (index, state) in states.iter().enumerate() {
        headers.push(Header {
            number: 4092 + index as u32,
            parent_hash: match headers.last() {
                Some(parent) => parent.hash(),
                None => sp_core::H256::zero(),
            },
            state_root: LayoutV1::<BlakeTwo256>::trie_root(state),
            extrinsics_root: BlakeTwo256::ordered_trie_root(Vec::new(), StateVersion::V1),
            digest: Default::default(),
        });
    }
    // reason: every block's hard fork restates the one set, so the store's fold finalizes each
    // under the set its configured hard fork declares without a justification.
    let hard_forks: Vec<_> = headers
        .iter()
        .map(|header| shukuzo_test_support::spec::fork(0, (header.hash(), header.number)))
        .collect();
    let document = serde_json::to_vec(&shukuzo_test_support::spec::document(
        "generated",
        states[0].clone(),
        &hard_forks,
    ))
    .unwrap();
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        directory.path(),
        shukuzo_store::chain::Request::new(
            &document,
            &tests::executor(),
            core::num::NonZeroU32::new(32),
        )
        .unwrap()
        .0,
        Vec::new(),
        Some(Pruning::default()),
        shukuzo_store::Resources {
            pools: shukuzo_store::Pools {
                state: Arc::new(rayon::ThreadPoolBuilder::new().num_threads(2).build().unwrap()),
                closing: Arc::new(rayon::ThreadPoolBuilder::new().num_threads(2).build().unwrap()),
                sync: shukuzo_store::sync::testing::observed,
            },
            budgets: shukuzo_store::Budgets {
                cache_bytes: 64 << 20,
                open_files: tests::OPEN_FILES,
            },
        },
        None,
        &tests::RANDOMNESS,
    )
    .unwrap();
    let mut operation = store.begin_operation().unwrap();
    let _ = operation
        .reset_storage(
            sp_storage::Storage { top: states[0].clone(), children_default: Default::default() },
            StateVersion::V1,
        )
        .unwrap();
    operation.set_block_data(headers[0].clone(), None, None, None, NewBlockState::Final).unwrap();
    store.commit_operation(operation).unwrap();
    let mut operation = store.begin_operation().unwrap();
    store.begin_state_operation(&mut operation, headers[0].hash()).unwrap();
    operation.update_storage(vec![(key.clone(), Some(8_u32.encode()))], Vec::new()).unwrap();
    operation
        .set_block_data(headers[1].clone(), Some(Vec::new()), None, None, NewBlockState::Final)
        .unwrap();
    store.commit_operation(operation).unwrap();
    store.close_all().unwrap();
    let read = async |store: &Arc<Store>| {
        let mut session = tests::session(store, 64 << 20).await;
        let rows = tests::rows(&mut session, r#"SELECT value FROM "Visible"."Value""#).await;
        (0..rows.num_rows())
            .map(|row| rows.column(0).as_primitive::<UInt32Type>().value(row))
            .collect::<Vec<_>>()
    };
    assert_eq!(read(&store).await, [8]);
    drop(store);
    assert_eq!(read(&tests::reopen(directory.path(), &document)).await, [8]);
}

/// A request carrying its connection, as the Flight transport attaches one to every request.
fn attached<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    let _ = request.extensions_mut().insert(Arc::new(crate::flight::Connection::new(16 << 20)));
    request
}
