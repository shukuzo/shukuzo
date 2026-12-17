use core::assert_matches;
use core::sync::atomic::Ordering;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::AsArray as _;
use arrow::datatypes::UInt32Type;
use datafusion::common::tree_node::{TreeNode as _, TreeNodeRecursion};
use frame_metadata::{RuntimeMetadataPrefixed, v14};
use futures::TryStreamExt as _;
use parity_scale_codec::Encode as _;
use sp_storage::well_known_keys;

use crate::history::tests;
use crate::session::{Head, Session};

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
                    ty: v14::StorageEntryType::Plain(scale_info::meta_type::<T>()),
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
        (
            well_known_keys::CODE.to_vec(),
            shukuzo_test_support::runtime::metadata_code(1, 1, metadata),
        ),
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
        tests::runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 4094);
    assert_eq!(tests::close(&store), Some(4094..=4094));
    let mut session = tests::session(&store, 64 << 20).await;
    let row = tests::rows(
        &mut session,
        r#"SELECT l.value, r.value AS right_value, s.value AS suffix_value, t.value AS repeated FROM "Measure"."Left" VERSION AS OF 4094 l CROSS JOIN chain."Measure"."Right" VERSION AS OF 4094 r CROSS JOIN "Measure"."Left_at" VERSION AS OF 4094 s CROSS JOIN "Measure"."Left" VERSION AS OF 4094 t"#,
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
            "no runtime of the chain declares Measure.Missing",
        ),
        (
            r#"SELECT * FROM "Missing"."Left" VERSION AS OF 4094"#,
            "no runtime of the chain declares Missing.Left",
        ),
        (r#"SELECT * FROM other."Measure"."Left" VERSION AS OF 4094"#, "unsupported table version"),
        (r#"SELECT * FROM "Measure"."Left_at"(4094)"#, "must use a bare name"),
    ] {
        let error =
            session.prepare(sql, Vec::new(), false).await.map(|(plan, _)| plan).unwrap_err();
        assert!(shukuzo_core::error::report(&error).contains(diagnostic), "{sql}: {error}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prepared_tables_end_with_statement() {
    let key = [
        frame_decode::storage::encode_storage_key_prefix("Physical", "Left").as_slice(),
        &1_u32.encode(),
    ]
    .concat();
    let map_declaration = |value| {
        shukuzo_test_support::runtime::metadata_code(
            value,
            1,
            shukuzo_test_support::runtime::pallets_metadata(vec![v14::PalletMetadata {
                name: "Measure",
                storage: Some(v14::PalletStorageMetadata {
                    prefix: "Physical",
                    entries: vec![v14::StorageEntryMetadata {
                        name: "Left",
                        modifier: v14::StorageEntryModifier::Optional,
                        ty: v14::StorageEntryType::Map {
                            hashers: vec![v14::StorageHasher::Identity],
                            key: scale_info::meta_type::<u32>(),
                            value: scale_info::meta_type::<u32>(),
                        },
                        default: Vec::new(),
                        docs: Vec::new(),
                    }],
                }),
                calls: None,
                event: None,
                constants: Vec::new(),
                error: None,
                index: 7,
            }]),
        )
    };
    let states: Vec<_> = (7_u32..=8)
        .map(|value| {
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), map_declaration(value)),
                (key.clone(), value.encode()),
            ])
        })
        .collect();
    let (directory, store, headers, mut authority, document) = tests::runtimes::setup_keeping(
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
    let session = Session::try_new(&Head::new(Arc::clone(&store)), head, 64 << 20).unwrap();
    let (plan, statement) = session
        .prepare(
            "SELECT block, value FROM changes.Measure.Left WHERE block >= 4094 ORDER BY block",
            Vec::new(),
            false,
        )
        .await
        .unwrap();
    drop(statement);
    let physical = session.state().create_physical_plan(&plan).await.unwrap();
    drop(plan);
    let mut captured = std::sync::Weak::new();
    let _ = physical
        .apply(|node| {
            if let Some(scan) = node.downcast_ref::<crate::history::Scan>() {
                captured = Arc::downgrade(&scan.source);
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
    tests::runtimes::append(&store, &mut authority, &headers[1], &states[0], &states[1]);
    assert_eq!(tests::close(&store), Some(4095..=4095));
    let _ = store.prune().unwrap();
    assert!(path.exists(), "a running statement keeps its input");
    assert!(captured.upgrade().is_some(), "the prepared scan holds its publication");
    let batches =
        datafusion::physical_plan::collect(physical, session.state().task_ctx()).await.unwrap();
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
    assert!(captured.upgrade().is_none(), "a completed scan releases its publication");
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
    let code = shukuzo_test_support::runtime::metadata_code(1, 1, declaration::<String>());
    let key = Vec::from(frame_decode::storage::encode_storage_key_prefix("Physical", "Left"));
    let states = [
        BTreeMap::from([
            (Vec::from(well_known_keys::CODE), code.clone()),
            (key, String::from("text").encode()),
        ]),
        BTreeMap::from([(Vec::from(well_known_keys::CODE), code)]),
    ];
    let (_directory, store, headers, mut authority, _document) =
        tests::runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 4094);
    assert_eq!(tests::close(&store), Some(4094..=4094));
    tests::runtimes::append(&store, &mut authority, &headers[1], &states[0], &states[1]);
    assert_eq!(tests::close(&store), Some(4095..=4095));
    let observation = Arc::new(crate::table::tests::Observations::default());

    for (block, expected) in [(4094_u32, Some("text")), (4095, None)] {
        let mut session = tests::session(&store, 64 << 20).await;
        let config = session.state().config().clone().with_extension(Arc::clone(&observation));
        *session.state_mut().config_mut() = config;
        let pool = Arc::clone(&session.state().runtime_env().memory_pool);
        let before = observation.starts.load(Ordering::SeqCst);
        let sql = format!(r#"SELECT value AS answer FROM "Measure"."Left" VERSION AS OF {block}"#);
        let stream = session.stream(&sql, Vec::new()).await.unwrap();
        assert_eq!(observation.starts.load(Ordering::SeqCst), before);
        let schema = stream.schema();
        assert_eq!(schema.field(0).data_type(), &arrow::datatypes::DataType::Utf8View);
        assert!(schema.field(0).metadata().is_empty());
        let batches = stream.try_collect::<Vec<_>>().await.unwrap();
        let rows = arrow::compute::concat_batches(&schema, &batches).unwrap();
        assert_eq!(
            rows.column(0).as_string_view().iter().collect::<Vec<_>>(),
            expected.map(Some).into_iter().collect::<Vec<_>>()
        );
        assert_eq!(observation.starts.load(Ordering::SeqCst), before + 1);
        drop((rows, batches, schema));
        assert_eq!(pool.reserved(), 0);
    }

    let mut session = tests::session(&store, 64 << 20).await;
    let rows =
        tests::rows(&mut session, "SELECT block, value FROM Measure.Left VERSION AS OF 4095").await;
    assert_eq!(rows.num_rows(), 0);
    let schema = rows.schema();
    let value = schema.field_with_name("value").unwrap();
    assert!(value.metadata().is_empty());
}

#[tokio::test]
async fn temporal_changes_require_history_when_read() {
    let prefix = frame_decode::storage::encode_storage_key_prefix("Ledger", "Map");
    let states = tests::raw_states(&tests::ledger_map(), &prefix, 3, 2);
    let (_directory, store, _, _) = tests::closed(states, Default::default(), None, &[]);
    let session = tests::session(&store, 64 << 20).await;
    let sql = "SELECT count(*) FROM changes.Ledger.Map WHERE block BETWEEN 4091 AND 4095 LIMIT 0";
    let error = tests::first_error(&session, sql.strip_suffix(" LIMIT 0").unwrap()).await;
    let report = shukuzo_core::error::report(&error);
    assert!(report.contains("no history is kept at block 4091"), "{report}");
    assert!(session.stream(sql, Vec::new()).await.unwrap().try_next().await.unwrap().is_none());
}

#[tokio::test]
async fn runtimes_start_after_the_bootstrap_state() {
    let (_directory, store, _, _) = tests::store(3, None);
    let mut session = tests::session(&store, 64 << 20).await;
    let rows = tests::rows(&mut session, "SELECT first_block, last_block FROM runtimes").await;
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[4093]);
    assert_eq!(rows.column(1).as_primitive::<UInt32Type>().values(), &[4095]);
}

#[tokio::test]
async fn changes_stop_at_the_first_gap_in_scan_order() {
    let prefix = frame_decode::storage::encode_storage_key_prefix("Ledger", "Map");
    let states = tests::raw_states(&tests::ledger_map(), &prefix, 3, 2);
    let (_directory, store, _, _) = tests::closed(states, Default::default(), None, &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    for (start, end, direction, expected, gap) in
        [(4091, 4095, "DESC", [4095, 4094], 4092), (4093, 4097, "ASC", [4094, 4095], 4096)]
    {
        let sql = format!(
            "SELECT block FROM changes.Ledger.Map WHERE key_0 = 1 AND block BETWEEN {start} AND {end} ORDER BY block {direction}"
        );
        let one = tests::rows(&mut session, &format!("{sql} LIMIT 1")).await;
        assert_eq!(one.column(0).as_primitive::<UInt32Type>().values(), &expected[..1]);
        let (_, mut stream) = tests::executed(&session, &sql).await;
        let mut blocks = Vec::new();
        let error = loop {
            match stream.try_next().await {
                Ok(Some(rows)) => {
                    blocks.extend_from_slice(rows.column(0).as_primitive::<UInt32Type>().values())
                }
                Ok(None) => panic!("the change scan reached a gap"),
                Err(error) => break error,
            }
        };
        assert_eq!(blocks, expected);
        assert_eq!(
            crate::error::wording(&error).to_string(),
            format!(
                "changes: no history is kept at block {gap}; `shukuzo status` names the history this store keeps"
            )
        );
    }
}
