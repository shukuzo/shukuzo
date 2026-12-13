use crate::history::tests;
use crate::history::tests::runtimes::{append, setup, setup_keeping};
use crate::session::{Head, Session};
use arrow::array::AsArray as _;
use arrow::datatypes::UInt32Type;
use core::assert_matches;
use datafusion::common::ParamValues;
use datafusion::dataframe::DataFrame;
use frame_metadata::{RuntimeMetadataPrefixed, v14};
use parity_scale_codec::Encode as _;
use scale_info::meta_type;
use shukuzo_test_support::runtime::metadata_code;
use sp_storage::well_known_keys::CODE;
use std::collections::BTreeMap;
use std::sync::Arc;

fn declaration<T: scale_info::TypeInfo + 'static>() -> RuntimeMetadataPrefixed {
    shukuzo_test_support::runtime::pallets_metadata(vec![v14::PalletMetadata {
        name: "Measure",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Physical",
            entries: ["Left", "Right"]
                .into_iter()
                .map(|name| v14::StorageEntryMetadata {
                    name,
                    modifier: v14::StorageEntryModifier::Optional,
                    ty: v14::StorageEntryType::Plain(meta_type::<T>()),
                    default: Vec::new(),
                    docs: Vec::new(),
                })
                .collect(),
        }),
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index: 7,
    }])
}

#[tokio::test]
async fn versions_bind_to_their_authored_sources() {
    let mut metadata = declaration::<u32>();
    let frame_metadata::RuntimeMetadata::V14(metadata_fields) = &mut metadata.1 else {
        panic!("unexpected metadata version")
    };
    let entries = &mut metadata_fields.pallets[0].storage.as_mut().unwrap().entries;
    let mut entry = entries[0].clone();
    entry.name = "Left_at".into();
    entries.push(entry);
    let states = [BTreeMap::from([
        (CODE.to_vec(), metadata_code(1, 1, metadata)),
        (
            frame_decode::storage::encode_storage_key_prefix("Physical", "Left").to_vec(),
            7_u32.encode(),
        ),
        (
            frame_decode::storage::encode_storage_key_prefix("Physical", "Right").to_vec(),
            9_u32.encode(),
        ),
        (
            frame_decode::storage::encode_storage_key_prefix("Physical", "Left_at").to_vec(),
            11_u32.encode(),
        ),
    ])];
    let (_directory, store, _, _, _document) =
        setup(&states, serde_json::json!({}), serde_json::json!({}), 4094);
    assert_eq!(tests::close(&store), Some(4094..=4094));
    let mut session = tests::session(&store, 64 << 20).await;
    let row = tests::rows(
        &mut session,
        r#"SELECT l.value, r.value AS right_value, s.value AS suffix_value, t.value AS repeated FROM "Measure"."Left" VERSION AS OF 4094 l CROSS JOIN datafusion."Measure"."Right" VERSION AS OF 4094 r CROSS JOIN "Measure"."Left_at" VERSION AS OF 4094 s CROSS JOIN "Measure"."Left" VERSION AS OF 4094 t"#,
    )
    .await;
    assert_eq!(row.num_rows(), 1);
    for (column, expected) in [7, 9, 11, 7].into_iter().enumerate() {
        assert_eq!(row.column(column).as_primitive::<UInt32Type>().value(0), expected);
    }
    for (sql, diagnostic) in [
        (
            "SELECT * FROM Left VERSION AS OF 4094",
            "unsupported table version on Left: this relation has no block coordinate",
        ),
        (
            r#"SELECT * FROM "Measure"."Missing" VERSION AS OF 4094"#,
            "no runtime of the chain declares the storage entry Measure.Missing",
        ),
        (
            r#"SELECT * FROM "Missing"."Left" VERSION AS OF 4094"#,
            "no runtime of the chain declares the storage entry Missing.Left",
        ),
        (r#"SELECT * FROM other."Measure"."Left" VERSION AS OF 4094"#, "unsupported table version"),
        (r#"SELECT * FROM "Measure"."Left_at"(4094)"#, "must use a bare name"),
    ] {
        let error = session
            .prepare(sql, ParamValues::List(Vec::new()), false)
            .await
            .map(|(plan, _)| plan)
            .unwrap_err();
        assert!(shukuzo_core::error::report(&error).contains(diagnostic), "{sql}: {error}");
    }
}

#[tokio::test]
async fn qualified_names_preserve_identity_and_aliases() {
    let mut metadata = declaration::<u32>();
    let frame_metadata::RuntimeMetadata::V14(fields) = &mut metadata.1 else {
        panic!("unexpected metadata version")
    };
    fields.pallets[0].name = "pallet.dot".into();
    fields.pallets[0].storage.as_mut().unwrap().entries[0].name = "entry.dot".into();
    let states = [BTreeMap::from([
        (CODE.to_vec(), metadata_code(1, 1, metadata)),
        (
            frame_decode::storage::encode_storage_key_prefix("Physical", "entry.dot").to_vec(),
            13_u32.encode(),
        ),
    ])];
    let (_directory, store, _, _, _document) =
        setup(&states, serde_json::json!({}), serde_json::json!({}), 4094);
    assert_eq!(tests::close(&store), Some(4094..=4094));
    let mut session = tests::session(&store, 64 << 20).await;
    for sql in [
        r#"SELECT r.value AS "value.dot" FROM "pallet.dot"."entry.dot" VERSION AS OF 4094 AS r"#,
        r#"WITH "selected.rows" AS (SELECT r.value FROM datafusion."pallet.dot"."entry.dot" VERSION AS OF 4094 r) SELECT a.value AS "value.dot" FROM "selected.rows" a JOIN "pallet.dot"."entry.dot" VERSION AS OF 4094 b ON a.value = b.value"#,
    ] {
        let row = tests::rows(&mut session, sql).await;
        assert_eq!(row.num_rows(), 1);
        assert_eq!(row.schema().field(0).name(), "value.dot");
        assert_eq!(row.column(0).as_primitive::<UInt32Type>().value(0), 13);
    }
}

#[tokio::test]
async fn an_absent_version_exposes_its_value_metadata() {
    let code = metadata_code(1, 1, declaration::<u32>());
    let states = [
        BTreeMap::from([
            (CODE.to_vec(), code.clone()),
            (
                frame_decode::storage::encode_storage_key_prefix("Physical", "Left").to_vec(),
                7_u32.encode(),
            ),
        ]),
        BTreeMap::from([(CODE.to_vec(), code)]),
    ];
    let (_directory, store, headers, mut authority, _document) =
        setup(&states, serde_json::json!({}), serde_json::json!({}), 4094);
    assert_eq!(tests::close(&store), Some(4094..=4094));
    append(&store, &mut authority, &headers[1], &states[0], &states[1]);
    assert_eq!(tests::close(&store), Some(4095..=4095));
    let mut session = tests::session(&store, 64 << 20).await;
    let rows = tests::rows(
        &mut session,
        "SELECT block, hashed, value FROM Measure.Left VERSION AS OF 4095",
    )
    .await;
    assert_eq!(rows.num_rows(), 0);
    let schema = rows.schema();
    let value = schema.field_with_name("value").unwrap();
    assert_eq!(value.metadata()["default"], "0x");
    assert_eq!(value.metadata()["modifier"], "Optional");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prepared_tables_end_with_statement() {
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Left").to_vec();
    let states: Vec<_> = (7_u32..=8)
        .map(|value| {
            BTreeMap::from([
                (CODE.to_vec(), metadata_code(value, 1, declaration::<u32>())),
                (key.clone(), value.encode()),
            ])
        })
        .collect();
    let (directory, store, headers, mut authority, document) = setup_keeping(
        &states,
        serde_json::json!({}),
        serde_json::json!({}),
        4094,
        shukuzo_store::pruning::Pruning {
            states: Some(core::num::NonZeroU32::new(1).unwrap()),
            blocks: Some(core::num::NonZeroU32::new(1).unwrap()),
        },
    );
    assert_eq!(tests::close(&store), Some(4094..=4094));
    let head = authority.head().unwrap().clone();
    let entry =
        shukuzo_core::merkle::Entry::Main(shukuzo_core::merkle::Entry::of(&key).into_owned());
    let older = shukuzo_store::file::Kind::Storage(shukuzo_store::file::Storage::Snapshot(entry));
    let predecessor = store.pin(&older, 4094).unwrap().file();
    let path = directory.path().join(predecessor.name());
    drop(store);
    let store = tests::reopen(directory.path(), &document);
    let session = Session::new(&Head::new(Arc::clone(&store)), head, 64 << 20).unwrap();
    let (plan, statement) = session
        .prepare(
            "SELECT block, value FROM table_changes('Measure.Left', 4094) ORDER BY block",
            ParamValues::List(Vec::new()),
            false,
        )
        .await
        .unwrap();
    let captured = Arc::downgrade(statement.captured.as_ref().unwrap());
    drop(statement);
    append(&store, &mut authority, &headers[1], &states[0], &states[1]);
    assert_eq!(tests::close(&store), Some(4095..=4095));
    let _ = store.prune().unwrap();
    assert!(path.exists(), "a running statement keeps its input");
    assert!(captured.upgrade().is_some(), "the prepared tables hold the history capture");
    let batches = DataFrame::new(session.state().clone(), plan).collect().await.unwrap();
    let rows: Vec<_> = batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(move |row| {
                (
                    batch.column(0).as_primitive::<UInt32Type>().value(row),
                    batch.column(1).as_primitive::<UInt32Type>().value(row),
                )
            })
        })
        .collect();
    let expected: [(u32, u32); 0] = [];
    assert_eq!(rows, expected);
    assert!(captured.upgrade().is_none(), "a completed statement releases its history capture");
    assert_eq!(store.prune().unwrap(), Some(4095));
    assert_matches!(
        store.changes(&older, 4094),
        Err(shukuzo_store::StoreError::MissingHistory { block: 4094 })
    );
    assert_eq!(store.pin(&older, 4094).unwrap().file(), predecessor);
    let replay = store.replay_parent(&headers[1]).unwrap().unwrap();
    assert_eq!(replay.root(), &headers[0].state_root);
    let named = store
        .files(None, 0, u32::MAX)
        .unwrap()
        .iter()
        .any(|listed| directory.path().join(listed.file.name()) == path);
    assert_eq!(path.exists(), named, "a completed statement releases its input");
    assert_eq!(session.tables().head.header().number, 4094);
}

#[tokio::test]
async fn point_reads_keep_the_native_value_schema_and_do_not_read_before_poll() {
    use core::sync::atomic::Ordering;
    use futures::TryStreamExt as _;

    let code = metadata_code(1, 1, declaration::<String>());
    let key = Vec::from(frame_decode::storage::encode_storage_key_prefix("Physical", "Left"));
    let states = [
        BTreeMap::from([(Vec::from(CODE), code.clone()), (key, String::from("text").encode())]),
        BTreeMap::from([(Vec::from(CODE), code)]),
    ];
    let (_directory, store, headers, mut authority, _document) =
        setup(&states, serde_json::json!({}), serde_json::json!({}), 4094);
    assert_eq!(tests::close(&store), Some(4094..=4094));
    append(&store, &mut authority, &headers[1], &states[0], &states[1]);
    assert_eq!(tests::close(&store), Some(4095..=4095));
    let observation = Arc::new(crate::table::tests::Observations::default());

    for (block, expected) in [(4094_u32, Some("text")), (4095, None)] {
        let mut session = tests::session(&store, 64 << 20).await;
        let config = session.state().config().clone().with_extension(Arc::clone(&observation));
        *session.state_mut().config_mut() = config;
        let pool = Arc::clone(&session.state().runtime_env().memory_pool);
        let before = observation.starts.load(Ordering::SeqCst);
        let sql = format!(r#"SELECT value AS answer FROM "Measure"."Left" VERSION AS OF {block}"#);
        let stream = session.stream(&sql, ParamValues::List(Vec::new())).await.unwrap();
        assert_eq!(observation.starts.load(Ordering::SeqCst), before);
        let schema = stream.schema();
        assert_eq!(schema.field(0).data_type(), &arrow::datatypes::DataType::Utf8View);
        assert!(schema.field(0).metadata().contains_key("scale_type"));
        let batches = stream.try_collect::<Vec<_>>().await.unwrap();
        let rows = arrow::compute::concat_batches(&schema, &batches).unwrap();
        assert_eq!(
            rows.column(0).as_string_view().iter().collect::<Vec<_>>(),
            expected.map(Some).into_iter().collect::<Vec<_>>()
        );
        assert_eq!(observation.starts.load(Ordering::SeqCst), before + 1);
        drop((rows, batches, schema));
        tokio::time::timeout(core::time::Duration::from_secs(5), async {
            while pool.reserved() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
}

async fn missing_raw_coverage(sql: &str, expected: &str) {
    let (_directory, store, _, _) = super::store(3, None);
    let session = super::session(&store, 64 << 20).await;
    let error = session.prepare(sql, ParamValues::List(Vec::new()), false).await.err().unwrap();
    assert!(shukuzo_core::error::report(&error).contains(expected), "{sql}: {error}");
}

#[tokio::test]
async fn temporal_changes_require_their_whole_window_before_reading() {
    let prefix = frame_decode::storage::encode_storage_key_prefix("Ledger", "Map");
    let states = super::raw_states(&super::ledger_map(), &prefix, 3, 2);
    let (_directory, store, _, _) = super::closed(states, Default::default(), None, &[]);
    let session = super::session(&store, 64 << 20).await;
    let sql = "SELECT count(*) FROM table_changes('Ledger.Map', 4091, 4095) LIMIT 0";
    let error = session.prepare(sql, ParamValues::List(Vec::new()), false).await.err().unwrap();
    let report = shukuzo_core::error::report(&error);
    assert!(report.contains("no history is kept at block 4091"), "{report}");
}

#[tokio::test]
async fn temporal_runtime_history_refuses_unknown_intervals_before_reading() {
    missing_raw_coverage(
        "SELECT count(*) FROM runtime_history LIMIT 0",
        "runtime_history cannot establish the runtime at block",
    )
    .await;
}
