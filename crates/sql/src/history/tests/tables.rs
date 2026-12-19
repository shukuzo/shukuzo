use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

use arrow::array::{Array as _, AsArray as _};
use arrow::datatypes::{DataType, Schema, UInt32Type};
use arrow_flight::FlightDescriptor;
use arrow_flight::flight_service_server::FlightService as _;
use arrow_flight::sql::{CommandGetTables, CommandStatementQuery, ProstMessageExt as _};
use datafusion::common::tree_node::{TreeNode as _, TreeNodeRecursion};
use datafusion::common::{ScalarValue, TableReference};
use datafusion::dataframe::DataFrame;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool, PeakRecordingPool};
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed, v14};
use futures::TryStreamExt as _;
use parity_scale_codec::Encode;
use sc_client_api::backend::{Backend as _, BlockImportOperation as _, NewBlockState};
use scale_info::{MetaType, TypeInfo};
use serde_json::json;
use shukuzo_store::file::{self, Kind};
use shukuzo_store::pruning::Pruning;
use shukuzo_store::runtime::Code;
use sp_runtime::generic::BlockId;
use sp_storage::well_known_keys;
use tonic::Request;

use crate::history::tests::{self, Tree, code, runtimes};
use crate::session::{Head, Session};

#[tokio::test]
async fn generated_surface_has_no_stubs() {
    let code = shukuzo_test_utils::vectors::protected("shapes/finney/runtime.code");
    let (_directory, store, _, _, _document) = runtimes::setup(
        &[BTreeMap::from([(well_known_keys::CODE.to_vec(), code.clone())])],
        json!({}),
        json!({}),
        0,
    );
    let mut session = tests::session(&store, 64 << 20).await;
    let captured = Arc::clone(session.tables());
    let head_metadata = captured.store.runtime(&code).unwrap().metadata().unwrap();
    let RuntimeMetadata::V16(metadata) = &head_metadata.original().1 else {
        panic!("unexpected metadata version")
    };
    let rows =
        tests::rows(&mut session, "SELECT table_schema, table_name FROM information_schema.tables WHERE table_catalog = 'chain'")
            .await;
    let schemas = rows.column(0).as_string::<i32>();
    let names = rows.column(1).as_string::<i32>();
    let actual: BTreeSet<_> = (0..rows.num_rows())
        .filter(|&row| schemas.value(row) != "information_schema")
        .map(|row| TableReference::partial(schemas.value(row), names.value(row)))
        .collect();
    let default_schema = session.state().config_options().catalog.default_schema.clone();
    let mut tables: BTreeSet<_> =
        ["blocks", "calls", "chains", "events", "extrinsics", "metadata", "runtimes"]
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
            }
        }
    }
    assert_eq!(
        actual.symmetric_difference(&tables).collect::<Vec<_>>(),
        Vec::<&TableReference>::new()
    );
    assert_eq!(
        session.state().table_functions().keys().cloned().collect::<BTreeSet<_>>(),
        BTreeSet::from(["events", "generate_series", "keys", "range"].map(String::from))
    );
    assert!(entries > 100);
    let error = session
        .prepare("SELECT * FROM \"Core\".\"version\"()", Vec::new(), false)
        .await
        .map(|(plan, _)| plan)
        .unwrap_err();
    assert!(shukuzo_core::error::report(&error).contains("must use a bare name"), "{error}");
}

#[tokio::test]
async fn generated_storage_names_preserve_metadata() {
    let declaration = |name, prefix, index| v14::PalletMetadata {
        name,
        storage: Some(v14::PalletStorageMetadata {
            prefix,
            entries: vec![v14::StorageEntryMetadata {
                name: "value.dot",
                modifier: v14::StorageEntryModifier::Optional,
                ty: v14::StorageEntryType::Plain(scale_info::meta_type::<u32>()),
                default: 0_u32.encode(),
                docs: Vec::new(),
            }],
        }),
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index,
    };
    let code =
        code(vec![declaration("Visible", "Physical", 8), declaration("pallet.dot", "Dotted", 9)]);
    let dotted = frame_decode::storage::encode_storage_key_prefix("Dotted", "value.dot");
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "value.dot");
    let states = (10..13_u32)
        .map(|value| {
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), code.clone()),
                (key.to_vec(), value.encode()),
                (dotted.to_vec(), value.encode()),
            ])
        })
        .collect();
    let (_directory, store, _, _document) = tests::closed(states, Default::default(), None, &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    for sql in [
        r#"SELECT value FROM changes.Visible."value.dot" WHERE block = 4095 AND block = 4095"#,
        "SELECT value FROM \"pallet.dot\".\"value.dot\"",
        "SELECT value FROM \"pallet.dot\".\"value.dot\" VERSION AS OF 4095",
        "SELECT value FROM chain.\"pallet.dot\".\"value.dot\" VERSION AS OF 4095",
        "WITH r AS (SELECT value FROM \"pallet.dot\".\"value.dot\" VERSION AS OF 4095) SELECT value FROM r",
        "SELECT a.value FROM \"pallet.dot\".\"value.dot\" VERSION AS OF 4095 a JOIN \"pallet.dot\".\"value.dot\" VERSION AS OF 4094 b ON a.value = b.value + 1",
        "SELECT value FROM changes.\"pallet.dot\".\"value.dot\" WHERE block = 4095 AND block = 4095",
    ] {
        let rows = tests::rows(&mut session, sql).await;
        assert_eq!(rows.num_rows(), 1, "{sql}");
        assert_eq!(rows.column(0).as_primitive::<UInt32Type>().value(0), 12, "{sql}");
    }
    for sql in [
        "SELECT * FROM visible.\"value.dot\"",
        "SELECT * FROM \"Physical\".\"value.dot\"",
        "SELECT * FROM other.\"pallet.dot\".\"value.dot\" VERSION AS OF 4095",
    ] {
        let error =
            session.prepare(sql, Vec::new(), false).await.map(|(plan, _)| plan).unwrap_err();
        let message = shukuzo_core::error::report(&error);
        assert!(
            message.contains("no runtime of the chain declares")
                || message.contains("unsupported table version"),
            "{sql}: {error}"
        );
    }
    for sql in [
        r#"SELECT r.value AS "value.dot" FROM "pallet.dot"."value.dot" VERSION AS OF 4094 AS r"#,
        r#"WITH "selected.rows" AS (SELECT r.value FROM chain."pallet.dot"."value.dot" VERSION AS OF 4094 r) SELECT a.value AS "value.dot" FROM "selected.rows" a JOIN "pallet.dot"."value.dot" VERSION AS OF 4094 b ON a.value = b.value"#,
    ] {
        let row = tests::rows(&mut session, sql).await;
        assert_eq!(row.num_rows(), 1);
        assert_eq!(row.schema().field(0).name(), "value.dot");
        assert_eq!(row.column(0).as_primitive::<UInt32Type>().value(0), 11);
    }
}

#[tokio::test]
async fn refuse_collisions_without_partial_registration() {
    let code = std::fs::read(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../vectors/shapes/finney/runtime.code"),
    )
    .unwrap();
    let metadata = Code::try_new(&code, &shukuzo_test_support::runtime::executor())
        .unwrap()
        .metadata()
        .unwrap();
    let RuntimeMetadata::V16(metadata) = &metadata.original().1 else {
        panic!("unexpected metadata version")
    };
    for case in ["entry", "pallet", "public", "information_schema"] {
        let mut metadata = metadata.clone();
        let pallet = metadata
            .pallets
            .iter()
            .position(|pallet| {
                pallet.storage.is_some() && pallet.event.is_some() && pallet.name != "System"
            })
            .unwrap();
        let expected = match case {
            "entry" => {
                let storage = metadata.pallets[pallet].storage.as_mut().unwrap();
                let duplicate = storage.entries[0].clone();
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
        let code = shukuzo_test_support::runtime::metadata_code(
            1,
            1,
            RuntimeMetadataPrefixed::from(metadata),
        );
        let (_directory, store, _, authority, _document) = runtimes::setup(
            &[BTreeMap::from([(well_known_keys::CODE.to_vec(), code)])],
            json!({}),
            json!({}),
            0,
        );
        let error = Session::try_new(
            &Head::new(Arc::clone(&store)),
            authority.head().unwrap().clone(),
            64 << 20,
        )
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

pub(crate) fn pallet(name: &'static str, ty: MetaType) -> v14::PalletMetadata {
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
    let code = code(vec![pallet("Visible", scale_info::meta_type::<u32>())]);
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value");
    let states = [None, Some(10_u32), Some(10), Some(12)].map(|value| {
        let mut state = BTreeMap::from([(well_known_keys::CODE.to_vec(), code.clone())]);
        if let Some(value) = value {
            let _ = state.insert(key.to_vec(), value.encode());
        }
        state
    });
    let (_directory, store, headers, mut authority, _document) =
        runtimes::setup(&states, json!({}), json!({}), 0);
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
    for close in [false, true] {
        if close {
            store.close_all().unwrap();
        }
        let mut session = tests::session(&store, 64 << 20).await;
        let changes = |from, to| {
            format!("(SELECT * FROM changes.Visible.Value WHERE block BETWEEN {from} AND {to})")
        };
        let rows = tests::rows(
            &mut session,
            &format!("SELECT block, value FROM {} ORDER BY block", changes(1, 3)),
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
            tests::rows(&mut session, &format!("SELECT block, value FROM {}", changes(2, 2))).await;
        assert_eq!(unwritten.num_rows(), 0);
        let point =
            tests::rows(&mut session, r#"SELECT value FROM "Visible"."Value" VERSION AS OF 2"#)
                .await;
        assert_eq!(point.num_rows(), 1);
        assert_eq!(point.column(0).as_primitive::<UInt32Type>().value(0), 10);
    }
}

#[tokio::test]
async fn keep_the_captured_metadata() {
    let states = [
        BTreeMap::from([(
            well_known_keys::CODE.to_vec(),
            code(vec![pallet("Before", scale_info::meta_type::<u32>())]),
        )]),
        BTreeMap::from([(
            well_known_keys::CODE.to_vec(),
            code(vec![pallet("After", scale_info::meta_type::<bool>())]),
        )]),
        BTreeMap::from([(
            well_known_keys::CODE.to_vec(),
            code(vec![pallet("After", scale_info::meta_type::<bool>())]),
        )]),
    ];
    let (_directory, store, headers, mut authority, _document) =
        runtimes::setup(&states, json!({}), json!({}), 0);
    let before = tests::session(&store, 64 << 20).await;
    runtimes::append(&store, &mut authority, &headers[1], &states[0], &states[1]);
    let upgrade = tests::session(&store, 64 << 20).await;
    // Block 2 is the first executed by the code written at block 1.
    runtimes::append(&store, &mut authority, &headers[2], &states[1], &states[2]);
    let after = tests::session(&store, 64 << 20).await;
    for (session, present, absent) in
        [(&before, "Before", "After"), (&upgrade, "Before", "After"), (&after, "After", "Before")]
    {
        let tables = session.state().catalog_list().catalog("chain").unwrap();
        assert_eq!(tables.schema(present).unwrap().table_names(), ["Value"]);
        assert!(tables.schema(absent).is_none());
    }
    let sql = r#"SELECT value FROM "Before"."Value""#;
    let rows = after.prepare(sql, Vec::new(), false).await.err();
    let call = after.prepare("SELECT Before.Value(block => 0)", Vec::new(), false).await.err();
    let missing = after
        .prepare("SELECT Never.Value()", Vec::new(), false)
        .await
        .expect_err("no runtime declared Never.Value");
    assert_eq!(
        crate::error::wording(&missing).to_string(),
        "no runtime of the chain declares Never.Value"
    );
    let fields = after.schema(sql, Vec::new()).await.err();
    for error in [rows, fields, call] {
        let error = error.expect("Before.Value is absent at the point");
        assert_eq!(
            crate::error::wording(&error).to_string(),
            "Before.Value is not declared at block 2. It is declared over blocks 0 to 1."
        );
    }
    let catalog = before.state().catalog_list().catalog("chain").unwrap();
    let pallet = catalog.schema("Before").unwrap();
    let error =
        pallet.table("Value").await.expect_err("a later publication cannot supply the fields");
    assert!(matches!(error, datafusion::common::DataFusionError::Plan(message)
        if message == "the declaration history for Before.Value at block 0 changed after the catalogue was opened"));
}

/// Pruning the last code that declared an entry changes the history, while the head
/// continues to list only its own entries.
#[tokio::test]
async fn pruning_a_code_drops_its_entries_from_the_listing() {
    let codes = [
        code(vec![pallet("Removed", scale_info::meta_type::<u32>())]),
        code(vec![pallet("Kept", scale_info::meta_type::<u32>())]),
        code(vec![pallet("Kept", scale_info::meta_type::<u64>())]),
    ];
    // reason: six writes through 63 exceed four times the one live `:code` key, so closing
    // snapshots `:code` there and pruning drops the writes of the first file.
    let writes = [(0, 0), (8, 1), (16, 0), (24, 1), (40, 2), (48, 1), (136, 2)];
    let states: Vec<_> = (0..=200_u32)
        .map(|number| {
            let code = writes[writes.partition_point(|(block, _)| *block <= number) - 1].1;
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), codes[code].clone()),
                (b"raw".to_vec(), number.encode()),
            ])
        })
        .collect();
    let kept = core::num::NonZeroU32::new(20);
    let (_directory, store, headers, mut authority, _document) = runtimes::setup_keeping(
        &states,
        json!({}),
        json!({}),
        0,
        Pruning { states: kept, blocks: kept },
    );
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
    while tests::close(&store).is_some() {}
    let head = Head::new(Arc::clone(&store));
    let listing = "SELECT table_schema FROM information_schema.columns WHERE table_catalog = 'chain' AND table_schema IN ('Kept', 'Removed') AND column_name = 'value' ORDER BY table_schema";
    for pruned in [false, true] {
        if pruned {
            assert!(store.prune().unwrap().is_some());
        }
        let mut session = head.session(None, 64 << 20).unwrap().unwrap();
        let rows = tests::rows(&mut session, listing).await;
        let schemas = rows.column(0).as_string::<i32>();
        assert_eq!(schemas.iter().collect::<Vec<_>>(), [Some("Kept")]);
        let names = store
            .read_view()
            .declared_names(shukuzo_store::code::declared::Kind::Storage, 0..=199)
            .unwrap();
        assert_eq!(names.contains_key("Removed"), !pruned);
        if !pruned {
            let at = BlockId::Number(199);
            let earlier = head.session(Some(&at), 64 << 20).unwrap().unwrap();
            for (session, block) in [(session, 200), (earlier, 199)] {
                let error = session
                    .schema("SELECT value FROM Removed.Value", Vec::new())
                    .await
                    .err()
                    .expect("listing a historical entry does not declare it at the head");
                assert_eq!(
                    crate::error::wording(&error).to_string(),
                    format!(
                        "Removed.Value is not declared at block {block}. It is declared over blocks 0 to 8, 17 to 24."
                    )
                );
            }
        }
    }
}

fn map_code(value: MetaType) -> Vec<u8> {
    let mut declaration = pallet("Visible", value);
    declaration.storage.as_mut().unwrap().entries[0].ty = v14::StorageEntryType::Map {
        hashers: vec![v14::StorageHasher::Identity],
        key: scale_info::meta_type::<u32>(),
        value,
    };
    code(vec![declaration])
}

#[tokio::test]
async fn typed_points_keep_unwritten_rows_after_upgrade() {
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Value");
    let key = |index: u32| [prefix.as_slice(), &index.encode()].concat();
    // reason: each `:code` is written one block before the layout it executes.
    let states = vec![
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), map_code(scale_info::meta_type::<bool>())),
            (key(0), 37_u32.encode()),
            (key(1), 10_u32.encode()),
        ]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), map_code(scale_info::meta_type::<u32>())),
            (key(0), 37_u32.encode()),
            (key(1), true.encode()),
        ]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), map_code(scale_info::meta_type::<u32>())),
            (key(0), 37_u32.encode()),
            (key(1), 12_u32.encode()),
        ]),
    ];
    // reason: the integer layout of 4093 is executed by the bootstrap state's `:code`.
    let (_directory, store, _, _document) = tests::bootstrapped::<3>(
        states[1][well_known_keys::CODE].clone(),
        states,
        Default::default(),
        &tests::Setup { format: None, snapshots: &[], close: true },
    );
    let mut session = tests::session(&store, 64 << 20).await;
    for relation in ["Visible.Value", "Visible.Value VERSION AS OF 4095"] {
        let sql = format!("SELECT key_0, value FROM {relation} ORDER BY key_0");
        let batch = tests::rows(&mut session, &sql).await;
        assert_eq!(batch.column(0).as_primitive::<UInt32Type>().values(), &[0, 1]);
        assert_eq!(batch.column(1).as_primitive::<UInt32Type>().values(), &[37, 12]);
        let sql = format!("SELECT key_0, block, value FROM {relation} WHERE key_0 = 1");
        assert_eq!(points(&mut session, &sql).await, [(1, 4095, 12)], "{relation}");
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
        let mut declaration = pallet("Visible", scale_info::meta_type::<u32>());
        declaration.storage.as_mut().unwrap().entries[0].ty = v14::StorageEntryType::Map {
            hashers: vec![v14::StorageHasher::Identity],
            key: scale_info::meta_type::<u32>(),
            value: scale_info::meta_type::<u32>(),
        };
        declaration
    }]);
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Value");
    let state = |values: [u32; 3]| {
        let mut state = BTreeMap::from([(well_known_keys::CODE.to_vec(), runtime.clone())]);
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
        &tests::Setup { format: None, snapshots: &[], close: true },
    );
    let mut session = tests::session(&store, 64 << 20).await;
    for (relation, expected) in [
        ("Visible.Value", [(0, 4092, 37), (1, 4094, 11), (2, 4095, 2)]),
        ("Visible.Value VERSION AS OF 4095", [(0, 4092, 37), (1, 4094, 11), (2, 4095, 2)]),
        ("Visible.Value VERSION AS OF 4094", [(0, 4092, 37), (1, 4094, 11), (2, 4092, 1)]),
    ] {
        let sql = format!("SELECT key_0, value FROM {relation} ORDER BY key_0");
        let batch = tests::rows(&mut session, &sql).await;
        let values: Vec<_> = (0..batch.num_rows())
            .map(|row| {
                [0, 1].map(|column| batch.column(column).as_primitive::<UInt32Type>().value(row))
            })
            .collect();
        assert_eq!(values, expected.map(|(key, _, value)| [key, value]), "{relation}");
        for (key, block, value) in expected {
            let sql = format!("SELECT key_0, block, value FROM {relation} WHERE key_0 = {key}");
            assert_eq!(points(&mut session, &sql).await, [(key, block, value)]);
        }
    }
}

#[derive(Encode, TypeInfo)]
struct NestedBefore {
    amount: u32,
}

#[derive(Encode, TypeInfo)]
struct NestedAfter {
    amount: u32,
}

#[derive(Encode, TypeInfo)]
struct NestedRecordBefore {
    nested: NestedBefore,
}

#[derive(Encode, TypeInfo)]
struct NestedRecordAfter {
    nested: NestedAfter,
}

#[tokio::test]
async fn changes_preserve_compatible_metadata() {
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value").to_vec();
    let before = code(vec![pallet("Visible", scale_info::meta_type::<NestedRecordBefore>())]);
    let after = code(vec![pallet("Visible", scale_info::meta_type::<NestedRecordAfter>())]);
    let states = vec![
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), before),
            (key.clone(), NestedRecordBefore { nested: NestedBefore { amount: 10 } }.encode()),
        ]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), after.clone()),
            (key.clone(), NestedRecordAfter { nested: NestedAfter { amount: 11 } }.encode()),
        ]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), after),
            (key, NestedRecordAfter { nested: NestedAfter { amount: 12 } }.encode()),
        ]),
    ];
    let (_directory, store, _, _document) = tests::closed(states, Default::default(), None, &[]);
    let session = tests::session(&store, 64 << 20).await;
    for (relation, expected) in [
        ("(SELECT * FROM changes.Visible.Value WHERE block BETWEEN 4094 AND 4095)", vec![11, 12]),
        ("\"Visible\".\"Value\" VERSION AS OF 4093", vec![10]),
        ("\"Visible\".\"Value\"", vec![12]),
    ] {
        let plan = session
            .prepare(
                &format!("SELECT value FROM {relation} ORDER BY value.nested.amount"),
                Vec::new(),
                false,
            )
            .await
            .map(|(plan, _)| plan)
            .map_err(|error| format!("{relation}: {error}"))
            .unwrap();
        let DataType::Struct(fields) = plan.schema().field(0).data_type() else {
            panic!("record fields")
        };
        let DataType::Struct(nested) = fields[0].data_type() else { panic!("nested fields") };
        assert_eq!(nested[0].name(), "amount");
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

#[derive(Encode, TypeInfo)]
struct Before {
    amount: u16,
    other: u16,
}

#[derive(Encode, TypeInfo)]
struct After {
    amount: u32,
    other: bool,
}

#[tokio::test]
async fn a_member_projection_ignores_a_changed_sibling() {
    for (old, new, member, sibling) in [
        (
            scale_info::meta_type::<Before>(),
            scale_info::meta_type::<After>(),
            "amount",
            "changes.Visible.Value.value.other",
        ),
        (scale_info::meta_type::<(u16, u16)>(), scale_info::meta_type::<(u32, bool)>(), "_0", "_1"),
    ] {
        let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value").to_vec();
        let before = code(vec![pallet("Visible", old)]);
        let after = code(vec![pallet("Visible", new)]);
        let states = vec![
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), before),
                (key.clone(), Before { amount: 10, other: 1 }.encode()),
            ]),
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), after.clone()),
                (key.clone(), Before { amount: 11, other: 2 }.encode()),
            ]),
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), after),
                (key, After { amount: 70_000, other: true }.encode()),
            ]),
        ];
        let (_directory, store, _, _) = tests::closed(states, Default::default(), None, &[]);
        let mut session = tests::session(&store, 64 << 20).await;
        let changes = "(SELECT * FROM changes.Visible.Value WHERE block BETWEEN 4094 AND 4095)";
        for sql in [
            format!("SELECT value.{member} FROM {changes} ORDER BY block"),
            format!("SELECT value['{member}'] FROM {changes} ORDER BY block"),
            format!("SELECT get_field(value, '{member}') FROM {changes} ORDER BY block"),
            format!("SELECT GET_FIELD(value, '{member}') FROM {changes} ORDER BY block"),
            format!(
                "SELECT x.v.{member} FROM (SELECT value AS v, block FROM {changes}) x ORDER BY x.block"
            ),
        ] {
            let rows = tests::rows(&mut session, &sql).await;
            assert_eq!(
                rows.column(0).as_primitive::<UInt32Type>().values(),
                &[11, 70_000],
                "{sql}"
            );
        }
        let error = tests::first_error(
            &session,
            "SELECT value FROM changes.Visible.Value WHERE block BETWEEN 4094 AND 4095",
        )
        .await;
        let message = shukuzo_core::error::report(&error);
        assert!(message.contains(sibling) && message.contains("4095"), "{message}");
    }
}

#[tokio::test]
async fn a_scalar_does_not_declare_a_record_member() {
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value").to_vec();
    let before = code(vec![pallet("Visible", scale_info::meta_type::<u32>())]);
    let after = code(vec![pallet("Visible", scale_info::meta_type::<After>())]);
    let states = vec![
        BTreeMap::from([(well_known_keys::CODE.to_vec(), before), (key.clone(), 10_u32.encode())]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), after.clone()),
            (key.clone(), 11_u32.encode()),
        ]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), after),
            (key, After { amount: 70_000, other: true }.encode()),
        ]),
    ];
    let (_directory, store, _, _) = tests::closed(states, Default::default(), None, &[]);
    let session = tests::session(&store, 64 << 20).await;
    let sql = "SELECT value.amount FROM changes.Visible.Value WHERE block BETWEEN 4094 AND 4095";
    let error = tests::first_error(&session, sql).await;
    let report = shukuzo_core::error::report(&error);
    assert!(
        report.contains("changes.Visible.Value.value.amount")
            && report.contains(
                "at block 4095 the declaration changes from absent (spec 1) to UInt32 (spec 1)"
            ),
        "{report}"
    );
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "the fixture compares only the declarations")]
struct First(u32);

#[derive(TypeInfo)]
#[expect(dead_code, reason = "the fixture compares only the declarations")]
struct Third(u32);

#[tokio::test]
async fn refusal_names_the_actual_earlier_declaration_through_a_bare_value() {
    let declare = |spec, ty| {
        let layout = vec![pallet("Visible", ty)];
        shukuzo_test_support::runtime::metadata_code(
            spec,
            1,
            shukuzo_test_support::runtime::pallets_metadata(layout),
        )
    };
    let first = declare(1, scale_info::meta_type::<First>());
    let bare = declare(2, scale_info::meta_type::<u32>());
    let third = declare(3, scale_info::meta_type::<Third>());
    let states = [first, bare, third.clone(), third]
        .map(|code| BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]));
    let (_directory, store, headers, mut authority, _) =
        runtimes::setup(&states, json!({}), json!({}), 4093);
    for (position, header) in headers.iter().enumerate().skip(1) {
        runtimes::append(&store, &mut authority, header, &states[position - 1], &states[position]);
    }
    let session = tests::session(&store, 64 << 20).await;
    let sql = "SELECT value FROM changes.Visible.Value WHERE block BETWEEN 4094 AND 4096";
    let error = tests::first_error(&session, sql).await;
    let report = shukuzo_core::error::report(&error);
    assert_eq!(
        report,
        "Error during planning: cannot read changes.Visible.Value.value over blocks 4094 to 4096: \
         at block 4096 the declaration changes from First (spec 1) to Third (spec 3). \
         This change is absent from blocks up to 4095 and from blocks 4096 on."
    );
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "the fixture declares the literal SCALE shape")]
enum NumericReading {
    Reading(u16),
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "the fixture declares the literal SCALE shape")]
enum BooleanReading {
    Reading(bool),
}

#[tokio::test]
async fn an_enum_tag_does_not_require_its_payloads_to_align() {
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value").to_vec();
    let before = code(vec![pallet("Visible", scale_info::meta_type::<NumericReading>())]);
    let after = code(vec![pallet("Visible", scale_info::meta_type::<BooleanReading>())]);
    let states = vec![
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), before),
            (key.clone(), (0_u8, 10_u16).encode()),
        ]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), after.clone()),
            (key.clone(), (0_u8, 11_u16).encode()),
        ]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), after), (key, (0_u8, true).encode())]),
    ];
    let (_directory, store, _, _) = tests::closed(states, Default::default(), None, &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    let rows = tests::rows(
        &mut session,
        "SELECT value.tag FROM changes.Visible.Value WHERE block BETWEEN 4094 AND 4095 ORDER BY block",
    )
    .await;
    let tags = rows.column(0).as_string::<i32>();
    assert_eq!(tags.iter().collect::<Vec<_>>(), [Some("Reading"), Some("Reading")]);
    let sql = "SELECT value.tag FROM Visible.Value";
    let point = tests::rows(&mut session, sql).await;
    let discovered = tests::session(&store, 64 << 20).await.schema(sql, Vec::new()).await.unwrap();
    assert_eq!(discovered.fields(), &point.schema());
}

#[tokio::test]
async fn value_projection_does_not_use_the_changed_key_arity() {
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Value");
    let second = [prefix.as_slice(), &(1_u32, 2_u32).encode()].concat();
    let mut older = pallet("Visible", scale_info::meta_type::<u16>());
    older.storage.as_mut().unwrap().entries[0].ty = v14::StorageEntryType::Map {
        hashers: vec![v14::StorageHasher::Identity],
        key: scale_info::meta_type::<(u32, u32)>(),
        value: scale_info::meta_type::<u16>(),
    };
    let before = code(vec![older]);
    let mut changed = pallet("Visible", scale_info::meta_type::<u16>());
    changed.storage.as_mut().unwrap().entries[0].ty = v14::StorageEntryType::Map {
        hashers: vec![v14::StorageHasher::Identity; 2],
        key: scale_info::meta_type::<(u32, u32)>(),
        value: scale_info::meta_type::<u16>(),
    };
    let after = code(vec![changed]);
    let states = vec![
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), before),
            (second.clone(), 7_u16.encode()),
        ]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), after.clone()),
            (second.clone(), 8_u16.encode()),
        ]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), after), (second, 9_u16.encode())]),
    ];
    let (_directory, store, _, _) = tests::closed(states, Default::default(), None, &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    let row = tests::rows(
        &mut session,
        "SELECT value FROM changes.Visible.Value WHERE block BETWEEN 4094 AND 4095 AND value IS NOT NULL ORDER BY block",
    )
    .await;
    assert_eq!(row.column(0).as_primitive::<arrow::datatypes::UInt16Type>().values(), &[8, 9]);
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "the fixture declares the literal SCALE shape")]
enum CompactKey {
    Amount(parity_scale_codec::Compact<u16>),
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "the fixture declares the literal SCALE shape")]
enum PlainKey {
    Amount(u32),
    Extra,
}

#[tokio::test]
async fn a_key_equality_encodes_the_literal_under_each_runtime() {
    let declaration = |key| {
        let mut entry = pallet("Visible", scale_info::meta_type::<u32>());
        entry.storage.as_mut().unwrap().entries[0].ty = v14::StorageEntryType::Map {
            hashers: vec![v14::StorageHasher::Twox64Concat],
            key,
            value: scale_info::meta_type::<u32>(),
        };
        code(vec![entry])
    };
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Value");
    let key =
        |encoded: Vec<u8>| [prefix.as_slice(), &sp_core::twox_64(&encoded), &encoded].concat();
    let old_key = key((0_u8, parity_scale_codec::Compact(7_u16)).encode());
    let before = declaration(scale_info::meta_type::<CompactKey>());
    let after = declaration(scale_info::meta_type::<PlainKey>());
    let states = vec![
        BTreeMap::from([(well_known_keys::CODE.to_vec(), before)]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), after.clone()),
            (old_key.clone(), 1_u32.encode()),
        ]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), after),
            (old_key, 1_u32.encode()),
            (key((0_u8, 7_u32).encode()), 2_u32.encode()),
            (key((0_u8, 65_536_u32).encode()), 3_u32.encode()),
            (key(vec![1_u8]), 4_u32.encode()),
        ]),
    ];
    let (_directory, store, _, _) = tests::closed(states, Default::default(), None, &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    let keys = tests::rows(
        &mut session,
        "SELECT key_0 FROM changes.Visible.Value WHERE block BETWEEN 4094 AND 4095 ORDER BY value",
    )
    .await;
    assert_eq!(keys.num_rows(), 4);
    for (row, expected) in [(1, vec![1_u32, 2]), (2, vec![3]), (3, vec![4])] {
        let argument = ScalarValue::try_from_array(keys.column(0), row).unwrap();
        let (plan, _) = session
            .prepare(
                "SELECT value FROM changes.Visible.Value WHERE block BETWEEN 4094 AND 4095 AND key_0 = $1 ORDER BY block",
                vec![argument.into()],
                false,
            )
            .await
            .unwrap();
        let values: Vec<_> = DataFrame::new(session.state().clone(), plan)
            .collect()
            .await
            .unwrap()
            .into_iter()
            .flat_map(|batch| batch.column(0).as_primitive::<UInt32Type>().values().to_vec())
            .collect();
        assert_eq!(values, expected);
    }
}

/// A key equality narrows the read when its operand folds to a constant before capture; an
/// operand that names a column or a subquery stays an ordinary predicate.
#[tokio::test]
async fn a_key_equality_narrows_by_a_bound_operand_only() {
    let (_directory, store) = tests::point_read::stored(8);
    let mut session = tests::session(&store, 64 << 20).await;
    let read = |filter: &str| {
        format!(
            r#"SELECT key_0 FROM "Measure"."Map" VERSION AS OF 4095 WHERE {filter} ORDER BY key_0"#
        )
    };
    for (filter, keys, bound) in [
        ("key_0 = 2 + 3", &[5_u32][..], true),
        ("2 + 3 = key_0", &[5], true),
        ("key_0 = CAST(2 AS INT) + 3", &[5], true),
        ("key_0 = value", &[0, 2, 3, 4, 5, 6, 7], false),
        ("key_0 = (SELECT 5)", &[5], false),
    ] {
        let sql = read(filter);
        let rows = tests::rows(&mut session, &sql).await;
        assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), keys, "{sql}");
        let mut plan = tests::session(&store, 64 << 20)
            .await
            .stream(&format!("EXPLAIN {sql}"), Vec::new())
            .await
            .unwrap();
        let batch = plan.try_next().await.unwrap().unwrap();
        let details = batch.column(1).as_string::<i32>();
        assert_eq!(
            details.iter().flatten().any(|line| line.contains(", key given")),
            bound,
            "{sql}: {details:?}"
        );
    }
    let with_block = |filter: &str| {
        format!(
            r#"SELECT key_0, block FROM "Measure"."Map" VERSION AS OF 4095 WHERE {filter} ORDER BY key_0"#
        )
    };
    let mut point = tests::session(&store, 64 << 20).await;
    let _ = tests::rows(&mut point, &with_block("key_0 = CAST(2 AS INT) + 3")).await;
    assert_eq!(point.control().blocks_read(), 1);
    let mut scan = tests::session(&store, 64 << 20).await;
    let _ = tests::rows(&mut scan, &with_block("key_0 = value")).await;
    assert_eq!(scan.control().blocks_read(), 2);
    let error = session
        .prepare("SELECT * FROM keys(random())", Vec::new(), false)
        .await
        .map(|(plan, _)| plan)
        .unwrap_err();
    assert!(
        shukuzo_core::error::report(&error)
            .contains("table-function arguments must be bound constants"),
        "{error}"
    );
}

// reason: 162 blocks after 4093 end on the file range that 4255 closes.
const RUN: usize = 54;
const STATES: usize = 3 * RUN + 1;
const ROW: usize = 4 << 20;

/// One scan reads an entry's changes over every runtime in the range and holds one run's reader
/// at a time.
#[tokio::test]
async fn changes_over_three_runtime_runs_are_one_scan() {
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value").to_vec();
    // reason: an entry declared with another default is another declaration, so each code
    // begins a run of its own.
    let codes = [1_u8, 2, 3].map(|byte| {
        let mut visible = pallet("Visible", scale_info::meta_type::<Vec<u8>>());
        let entry = &mut visible.storage.as_mut().unwrap().entries[0];
        entry.modifier = v14::StorageEntryModifier::Default;
        entry.default = vec![byte].encode();
        code(vec![visible])
    });
    // reason: block n is typed by the code of state n-1, so each run of blocks begins one state
    // after its code does, and the first block of each run writes a large row.
    let states = (0..STATES)
        .map(|state| {
            let value = vec![state as u8; if state % RUN == 1 { ROW } else { 1 }];
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), codes[(state / RUN).min(2)].clone()),
                (key.clone(), value.encode()),
            ])
        })
        .collect();
    let setup = tests::Setup { format: None, snapshots: &[], close: false };
    let bodies: [Vec<sp_runtime::OpaqueExtrinsic>; STATES] = core::array::from_fn(|_| Vec::new());
    let (_directory, store, _, _) = tests::bootstrapped(codes[0].clone(), states, bodies, &setup);
    while tests::close(&store).is_some() {}
    let changes = |blocks: usize, order: &str| {
        format!(
            "SELECT block, value FROM changes.Visible.Value WHERE block BETWEEN 4094 AND {} ORDER BY block{order}",
            4093 + blocks
        )
    };
    let values = |rows: &arrow::array::RecordBatch| -> Vec<(u32, usize, u8)> {
        let blocks = rows.column(0).as_primitive::<UInt32Type>().values().iter().copied();
        blocks
            .zip(rows.column(1).as_binary::<i32>().iter())
            .map(|(block, value)| {
                let value = value.unwrap();
                (block, value.len(), value[0])
            })
            .collect()
    };
    let expected: Vec<_> = (1..STATES)
        .map(|state| (4093 + state as u32, if state % RUN == 1 { ROW } else { 1 }, state as u8))
        .collect();

    // reason: this read checks the plan and the rows; the reads below are the ones a pool bounds.
    let mut session = tests::session(&store, 128 << 20).await;
    let nodes = tests::documented::partitions(&session, &changes(3 * RUN, "")).await;
    let scans: Vec<_> = nodes.iter().filter(|(name, _)| name == "History").collect();
    assert_eq!(scans, [&(String::from("History"), 1)], "{nodes:?}");
    assert!(!nodes.iter().any(|(name, _)| name.contains("Union")), "{nodes:?}");
    let ascending = values(&tests::rows(&mut session, &changes(3 * RUN, "")).await);
    assert_eq!(ascending, expected);
    let descending = values(&tests::rows(&mut session, &changes(3 * RUN, " DESC")).await);
    assert_eq!(descending, expected.iter().rev().copied().collect::<Vec<_>>());
    let limit = 2 * RUN + 1;
    let limited = changes(3 * RUN, &format!(" DESC LIMIT {limit}"));
    assert_eq!(values(&tests::rows(&mut session, &limited).await), descending[..limit]);

    // reason: a batch its reader keeps stays charged, so these reads keep no value. A reader
    // opened before its run is read holds the run's first, large row, so a pool one row above
    // the peak of one run has no room for three readers at once.
    let head = Head::new(store);
    let declared = head.declared(None).unwrap().unwrap();
    let read = async |blocks: usize, order: &str, pool: Arc<dyn MemoryPool>| {
        let mut session = head.served(&declared, pool).unwrap();
        let sql = format!(
            "SELECT block, value IS NULL FROM changes.Visible.Value WHERE block BETWEEN 4094 AND {} ORDER BY block{order}",
            4093 + blocks
        );
        tests::rows(&mut session, &sql).await.num_rows()
    };
    let one = Arc::new(PeakRecordingPool::new(Arc::new(GreedyMemoryPool::new(64 << 20))));
    let measured: Arc<dyn MemoryPool> = Arc::<PeakRecordingPool>::clone(&one);
    assert_eq!(read(RUN, "", measured).await, RUN);
    for order in ["", " DESC"] {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(one.peak_reserved() + ROW));
        assert_eq!(read(3 * RUN, order, pool).await, 3 * RUN, "{order}");
    }
}

#[derive(Encode, TypeInfo)]
struct WithFrozen {
    free: u32,
    frozen: u32,
}

#[derive(Encode, TypeInfo)]
struct WithoutFrozen {
    free: u32,
}

#[tokio::test]
async fn head_equality_skips_nonmatching_bytes_after_a_member_is_added() {
    let before = map_code(scale_info::meta_type::<WithoutFrozen>());
    let after = map_code(scale_info::meta_type::<WithFrozen>());
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Value");
    let key = |index: u32| [prefix.as_slice(), &index.encode()].concat();
    let states = vec![
        BTreeMap::from([(well_known_keys::CODE.to_vec(), before)]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), after.clone()),
            (key(0), WithoutFrozen { free: 11 }.encode()),
        ]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), after),
            (key(0), WithFrozen { free: 12, frozen: 3 }.encode()),
            (key(1), vec![0xFF]),
        ]),
    ];
    let (_directory, store, _, _) = tests::closed(states, Default::default(), None, &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    let row = tests::rows(&mut session, "SELECT value FROM Visible.Value WHERE key_0 = 0").await;
    let value = ScalarValue::try_from_array(row.column(0), 0).unwrap();
    let sql = "SELECT key_0 FROM Visible.Value WHERE value = $1";
    let (plan, _) = session.prepare(sql, vec![value.into()], false).await.unwrap();
    let rows = DataFrame::new(session.state().clone(), plan).collect().await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].column(0).as_primitive::<UInt32Type>().values(), &[0]);
}

/// An entry has one type on the whole chain: a member a later runtime drops stays in it and reads
/// null where the block's runtime declares none, so a read before, across and after the change
/// and a point read on either side have one schema. A member no runtime declares is refused when
/// the statement is planned.
#[tokio::test]
async fn a_dropped_member_reads_null_under_the_type_of_the_whole_chain() {
    let narrow = code(vec![pallet("Visible", scale_info::meta_type::<WithoutFrozen>())]);
    let wide = code(vec![pallet("Visible", scale_info::meta_type::<WithFrozen>())]);
    // reason: block n is typed by the code of state n-1, so the first runtime types block 4094
    // and the second blocks 4095 and 4096.
    let dropped = [
        WithFrozen { free: 10, frozen: 1 }.encode(),
        WithFrozen { free: 11, frozen: 2 }.encode(),
        WithoutFrozen { free: 12 }.encode(),
        WithoutFrozen { free: 13 }.encode(),
    ];
    let added = [
        WithoutFrozen { free: 10 }.encode(),
        WithoutFrozen { free: 11 }.encode(),
        WithFrozen { free: 12, frozen: 3 }.encode(),
        WithFrozen { free: 13, frozen: 4 }.encode(),
    ];
    for (first, second, values, expected) in [
        (wide.clone(), narrow.clone(), dropped, [Some(2), None, None]),
        (narrow, wide, added, [None, Some(3), Some(4)]),
    ] {
        let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value").to_vec();
        let states = values
            .into_iter()
            .enumerate()
            .map(|(state, value)| {
                let code = if state == 0 { first.clone() } else { second.clone() };
                BTreeMap::from([(well_known_keys::CODE.to_vec(), code), (key.clone(), value)])
            })
            .collect();
        let setup = tests::Setup { format: None, snapshots: &[], close: true };
        let (_directory, store, _, _) =
            tests::bootstrapped::<4>(first, states, Default::default(), &setup);
        let mut session = tests::session(&store, 64 << 20).await;
        let changes = "(SELECT * FROM changes.Visible.Value WHERE block BETWEEN 4094 AND 4096)";
        for selection in ["value.frozen", "value.frozen, value"] {
            let sql = format!("SELECT {selection} FROM {changes} ORDER BY block");
            let rows = tests::rows(&mut session, &sql).await;
            let read: Vec<_> = rows.column(0).as_primitive::<UInt32Type>().iter().collect();
            assert_eq!(read, expected, "{selection}");
        }
        let sql = format!("SELECT count(*), count(value.frozen) FROM {changes}");
        let rows = tests::rows(&mut session, &sql).await;
        let counted = [0, 1].map(|column| {
            rows.column(column).as_primitive::<arrow::datatypes::Int64Type>().value(0)
        });
        let declared = i64::try_from(expected.iter().flatten().count()).unwrap();
        assert_eq!(counted, [3, declared]);
        if expected[0].is_none() {
            continue;
        }
        let mut fields = Vec::new();
        for (relation, expected) in [
            (
                "(SELECT * FROM changes.Visible.Value WHERE block BETWEEN 4093 AND 4094)",
                vec![(11, Some(2))],
            ),
            (
                "(SELECT * FROM changes.Visible.Value WHERE block BETWEEN 4094 AND 4095)",
                vec![(11, Some(2)), (12, None)],
            ),
            (
                "(SELECT * FROM changes.Visible.Value WHERE block BETWEEN 4095 AND 4096)",
                vec![(12, None), (13, None)],
            ),
            ("Visible.Value VERSION AS OF 4094", vec![(11, Some(2))]),
            ("Visible.Value VERSION AS OF 4095", vec![(12, None)]),
            ("Visible.Value", vec![(13, None)]),
        ] {
            let sql = format!(
                "SELECT value, value.free, value.frozen FROM {relation} ORDER BY value.free"
            );
            let rows = tests::rows(&mut session, &sql).await;
            let free = rows.column(1).as_primitive::<UInt32Type>().values().iter().copied();
            let read: Vec<_> =
                free.zip(rows.column(2).as_primitive::<UInt32Type>().iter()).collect();
            assert_eq!(read, expected, "{relation}");
            fields.push(rows.schema().field(0).clone());
        }
        assert!(fields.iter().all(|field| field == &fields[0]), "{fields:#?}");

        let error = session
            .prepare(
                "SELECT value.missing FROM changes.Visible.Value WHERE block BETWEEN 4095 AND 4096",
                Vec::new(),
                false,
            )
            .await
            .expect_err("a member no runtime declares is refused at planning");
        assert!(error.to_string().contains("missing"), "{error}");
    }
}

#[tokio::test]
async fn point_schema_follows_the_history_through_the_requested_head() {
    let declare = |spec, ty| {
        let layout = vec![pallet("Visible", ty)];
        shukuzo_test_support::runtime::metadata_code(
            spec,
            1,
            shukuzo_test_support::runtime::pallets_metadata(layout),
        )
    };
    let integer = declare(1, scale_info::meta_type::<u32>());
    let wide = declare(2, scale_info::meta_type::<u64>());
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value").to_vec();
    let states = [
        (&integer, 10_u32.encode()),
        (&wide, 11_u32.encode()),
        (&wide, 12_u64.encode()),
        (&integer, 13_u64.encode()),
        (&integer, 14_u32.encode()),
    ]
    .map(|(code, value)| {
        BTreeMap::from([(well_known_keys::CODE.to_vec(), code.clone()), (key.clone(), value)])
    });
    let setup = tests::Setup { format: None, snapshots: &[], close: true };
    let (_directory, store, _, _) =
        tests::bootstrapped::<5>(integer, Vec::from(states), Default::default(), &setup);
    let sql = r#"SELECT value FROM "Visible"."Value""#;
    let command = CommandStatementQuery { query: sql.into(), transaction_id: None };
    for order in [[4097, 4094], [4094, 4097]] {
        let head = Arc::new(Head::new(Arc::clone(&store)));
        let server = crate::flight::Server::new(
            Arc::clone(&head),
            64 << 20,
            1 << 30,
            None,
            tokio::runtime::Handle::current(),
        );
        let _first = head.declared(Some(&BlockId::Number(order[0]))).unwrap().unwrap();
        for block in order {
            let mut request = attached(FlightDescriptor::new_cmd(prost::Message::encode_to_vec(
                &command.as_any(),
            )));
            let _ = request.metadata_mut().insert("shukuzo-at", block.to_string().parse().unwrap());
            let fields =
                Schema::try_from(server.get_schema(request).await.unwrap().into_inner()).unwrap();
            let mut session =
                head.session(Some(&BlockId::Number(block)), 64 << 20).unwrap().unwrap();
            let rows = tests::rows(&mut session, sql).await;
            let expected = if block == 4094 { DataType::UInt32 } else { DataType::UInt64 };
            assert_eq!(rows.column(0).data_type(), &expected);
            assert_eq!(fields.field(0).data_type(), &expected, "{order:?} at {block}");
        }
    }
}

/// A value two runtimes type incompatibly reads on either side of the change under that side's
/// type, and a range across the change is refused with both declarations and the block between
/// them.
#[tokio::test]
async fn an_incompatible_value_reads_on_either_side_of_its_change() {
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value").to_vec();
    let declare = |spec, ty| {
        let layout = vec![pallet("Visible", ty)];
        shukuzo_test_support::runtime::metadata_code(
            spec,
            1,
            shukuzo_test_support::runtime::pallets_metadata(layout),
        )
    };
    let integer = declare(1, scale_info::meta_type::<u32>());
    let boolean = declare(2, scale_info::meta_type::<bool>());
    // reason: block n is typed by the code of state n-1, so the integer types blocks 4093 and
    // 4094, the boolean blocks 4095 and 4096, then the integer block 4097.
    let states = vec![
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), integer.clone()),
            (key.clone(), 10_u32.encode()),
        ]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), boolean.clone()),
            (key.clone(), 11_u32.encode()),
        ]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), boolean.clone()),
            (key.clone(), true.encode()),
        ]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), integer.clone()),
            (key.clone(), false.encode()),
        ]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), integer.clone()), (key, 12_u32.encode())]),
    ];
    let setup = tests::Setup { format: None, snapshots: &[], close: true };
    let (_directory, store, _, _) =
        tests::bootstrapped::<5>(integer, states, Default::default(), &setup);
    let mut session = tests::session(&store, 64 << 20).await;
    for (relation, datatype, count) in [
        (
            "(SELECT * FROM changes.Visible.Value VERSION AS OF 4094 WHERE block BETWEEN 4093 AND 4094)",
            DataType::UInt32,
            1,
        ),
        (
            "(SELECT * FROM changes.Visible.Value VERSION AS OF 4096 WHERE block BETWEEN 4095 AND 4096)",
            DataType::Boolean,
            2,
        ),
        ("Visible.Value VERSION AS OF 4094", DataType::UInt32, 1),
        ("Visible.Value VERSION AS OF 4096", DataType::Boolean, 1),
        ("Visible.Value VERSION AS OF 4093", DataType::UInt32, 1),
        ("Visible.Value", DataType::UInt32, 1),
    ] {
        let rows = tests::rows(&mut session, &format!("SELECT value FROM {relation}")).await;
        assert_eq!((rows.column(0).data_type(), rows.num_rows()), (&datatype, count), "{relation}");
    }
    for (first, last) in [(4094, 4095), (4096, 4097)] {
        let sql = format!(
            "SELECT value FROM changes.Visible.Value VERSION AS OF {last} WHERE block BETWEEN {first} AND {last}"
        );
        let error = tests::first_error(&session, &sql).await;
        let report = shukuzo_core::error::report(&error);
        assert!(
            report.contains(&format!("changes.Visible.Value.value over blocks {first} to {last}")),
            "{report}"
        );
        assert!(report.contains(&format!("at block {last}")), "{report}");
        assert!(report.contains("(spec 1)") && report.contains("(spec 2)"), "{report}");
    }
    let rows = tests::rows(
        &mut session,
        "SELECT value FROM changes.Visible.Value WHERE block BETWEEN 4094 AND 4097 AND block = 4097",
    )
    .await;
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[12]);
    let error = tests::first_error(&session, "SELECT value FROM changes.Visible.Value WHERE block BETWEEN 4094 AND 4097 AND block = 4095").await;
    let report = shukuzo_core::error::report(&error);
    assert!(report.contains("4097") && report.contains("(spec 2)"), "{report}");
    let head = Head::new(Arc::clone(&store));
    let mut boolean_head = head.session(Some(&BlockId::Number(4096)), 64 << 20).unwrap().unwrap();
    let rows = tests::rows(&mut boolean_head, "SELECT value FROM Visible.Value").await;
    assert_eq!(rows.column(0).as_boolean().iter().collect::<Vec<_>>(), [Some(false)]);
    let batch =
        tests::rows(&mut session, "SELECT value FROM Visible.Value VERSION AS OF 4097").await;
    assert_eq!(batch.column(0).as_primitive::<UInt32Type>().values(), &[12]);
    // reason: every declaration of the name, the one decoding the row included, is typed from
    // its kept identity and schema; a warm read looks up no runtime.
    let before = shukuzo_store::sync::testing::counts(&store).runtime_lookups;
    let _ = tests::rows(&mut session, "SELECT value FROM Visible.Value VERSION AS OF 4097").await;
    assert_eq!(shukuzo_store::sync::testing::counts(&store).runtime_lookups - before, 0);
}

#[tokio::test]
async fn storage_point_interprets_carried_bytes_under_its_current_declaration() {
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value").to_vec();
    let before = code(vec![pallet("Visible", scale_info::meta_type::<u16>())]);
    let after = code(vec![pallet("Visible", scale_info::meta_type::<i16>())]);
    let states = vec![
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), before.clone()),
            (key.clone(), 7_u16.encode()),
        ]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), after.clone()),
            (key.clone(), u16::MAX.encode()),
        ]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), after), (key, u16::MAX.encode())]),
    ];
    let (_directory, store, _, _) = tests::closed(states, Default::default(), None, &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    let rows =
        tests::rows(&mut session, "SELECT block, value FROM Visible.Value VERSION AS OF 4095")
            .await;
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[4094]);
    assert_eq!(rows.column(1).as_primitive::<arrow::datatypes::Int16Type>().values(), &[-1]);
}

#[tokio::test]
async fn only_deletes_belong_to_the_last_declaration_of_a_removed_prefix() {
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value").to_vec();
    let before = code(vec![pallet("Visible", scale_info::meta_type::<u32>())]);
    let after = code(Vec::new());
    for delete in [true, false] {
        let mut end = BTreeMap::from([(well_known_keys::CODE.to_vec(), before.clone())]);
        if !delete {
            let _ = end.insert(key.clone(), 11_u32.encode());
        }
        let states = vec![
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), before.clone()),
                (key.clone(), 7_u32.encode()),
            ]),
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), after.clone()),
                (key.clone(), 8_u32.encode()),
            ]),
            end.clone(),
            end,
        ];
        let setup = tests::Setup { format: None, snapshots: &[], close: true };
        let (_directory, store, _, _) =
            tests::bootstrapped::<4>(before.clone(), states, Default::default(), &setup);
        let mut session = tests::session(&store, 64 << 20).await;
        let sql = "SELECT block, value FROM changes.Visible.Value WHERE block = 4095";
        if delete {
            let rows = tests::rows(&mut session, sql).await;
            assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[4095]);
            assert!(rows.column(1).is_null(0));
        } else {
            let stream = session.stream(sql, Vec::new()).await.unwrap();
            let error = stream.try_collect::<Vec<_>>().await.unwrap_err();
            let report = shukuzo_core::error::report(&error);
            assert!(
                report.contains("4095")
                    && report.contains("undeclared prefix of changes.Visible.Value"),
                "{report}"
            );
        }
    }
}

#[tokio::test]
async fn a_delete_under_the_previous_prefix_belongs_to_the_same_exact_name() {
    let old_key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value").to_vec();
    let new_key = frame_decode::storage::encode_storage_key_prefix("Moved", "Value").to_vec();
    let before = code(vec![pallet("Visible", scale_info::meta_type::<u32>())]);
    let mut moved = pallet("Visible", scale_info::meta_type::<bool>());
    moved.storage.as_mut().unwrap().prefix = "Moved";
    let after = code(vec![moved]);
    let states = vec![
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), before),
            (old_key.clone(), 7_u32.encode()),
        ]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), after.clone()),
            (old_key, 8_u32.encode()),
        ]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), after), (new_key, true.encode())]),
    ];
    let (_directory, store, _, _) = tests::closed(states, Default::default(), None, &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    let rows = tests::rows(
        &mut session,
        "SELECT block, value FROM changes.Visible.Value WHERE block = 4095 ORDER BY value NULLS FIRST",
    )
    .await;
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[4095, 4095]);
    assert!(rows.column(1).is_null(0));
    assert!(rows.column(1).as_boolean().value(1));

    let sql = "EXPLAIN SELECT block, value FROM changes.Visible.Value WHERE block = 4095";
    let stream = session.stream(sql, Vec::new()).await.unwrap();
    let plan = futures::TryStreamExt::try_collect::<Vec<_>>(stream).await.unwrap();
    assert!(plan[0].column(0).as_string::<i32>().iter().eq([Some("reads"), Some("holds")]));
    let details = plan[0].column(1).as_string::<i32>();
    assert_eq!(details.value(0), "Visible.Value block 4095 (1 block)");
    assert_eq!(details.value(1), "nothing");
}

#[derive(Encode, TypeInfo)]
struct Item {
    amount: u32,
}

#[tokio::test]
async fn aligned_query_exports_keep_their_field_and_buffer_owners() {
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value").to_vec();
    let runtime = code(vec![pallet("Visible", scale_info::meta_type::<Vec<Item>>())]);
    let states = vec![
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), runtime.clone()),
            (key.clone(), vec![Item { amount: 10 }].encode()),
        ]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), runtime.clone()),
            (key.clone(), vec![Item { amount: 11 }].encode()),
        ]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), runtime),
            (key, vec![Item { amount: 12 }].encode()),
        ]),
    ];
    let (_directory, store, _, _) = tests::closed(states, Default::default(), None, &[]);
    let sql = "SELECT value FROM changes.Visible.Value WHERE block BETWEEN 4094 AND 4095";

    let session = tests::session(&store, 64 << 20).await;
    let pool = Arc::clone(&session.state().runtime_env().memory_pool);
    let schema = session.schema(sql, Vec::new()).await.unwrap();
    let schema_only = Arc::clone(schema.fields());
    assert!(pool.reserved() > 0);
    let ipc = arrow_flight::SchemaResult::try_from(arrow_flight::SchemaAsIpc::new(
        &schema_only,
        &arrow::ipc::writer::IpcWriteOptions::default(),
    ))
    .unwrap();
    assert!(!ipc.schema.is_empty());
    drop((schema_only, schema));
    assert_eq!(pool.reserved(), 0);

    let session = tests::session(&store, 64 << 20).await;
    let pool = Arc::clone(&session.state().runtime_env().memory_pool);
    let (caller_schema, batch) = tokio::task::spawn_blocking(move || {
        let mut reader = session.execute(sql, Vec::new()).unwrap();
        (reader.schema(), reader.next().unwrap().unwrap())
    })
    .await
    .unwrap();
    assert!(Arc::ptr_eq(&batch.schema(), &caller_schema));
    let detached = caller_schema.field(0).data_type();
    let actual = batch.column(0).data_type();
    let DataType::List(schema_item) = detached else { panic!("list in the result schema") };
    let DataType::List(array_item) = actual else { panic!("list in the result batch") };
    assert!(Arc::ptr_eq(schema_item, array_item));
    assert_eq!(
        batch
            .column(0)
            .as_list::<i32>()
            .values()
            .as_struct()
            .column(0)
            .as_primitive::<UInt32Type>()
            .value(0),
        11
    );
    assert!(pool.reserved() > 0, "the batch retains the native data reservation");
    drop(batch);
    tokio::time::timeout(core::time::Duration::from_secs(5), async {
        while pool.reserved() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(caller_schema.field(0).metadata().is_empty());
}

#[tokio::test]
async fn table_columns_do_not_read_history() {
    let code = code(vec![pallet("Visible", scale_info::meta_type::<u32>())]);
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value");
    let state =
        BTreeMap::from([(well_known_keys::CODE.to_vec(), code), (key.to_vec(), 17_u32.encode())]);
    for first in [0, 4095] {
        let (_directory, store, _, _, _document) =
            runtimes::setup(core::slice::from_ref(&state), json!({}), json!({}), first);
        let mut session = tests::session(&store, 64 << 20).await;
        let rows = tests::rows(&mut session, "SELECT table_name, column_name FROM information_schema.columns WHERE table_catalog = 'chain' AND table_schema = 'Visible' ORDER BY table_name, ordinal_position").await;
        let [tables, names] = [0, 1].map(|column| rows.column(column).as_string::<i32>());
        let columns: Vec<_> = (0..rows.num_rows())
            .map(|row| (tables.value(row).to_owned(), names.value(row).to_owned()))
            .collect();
        assert_eq!(
            columns,
            ["Value"]
                .into_iter()
                .flat_map(|table| ["block", "timestamp", "value"]
                    .map(|column| (table.to_owned(), column.to_owned())))
                .collect::<Vec<_>>()
        );
        let before_server = Arc::strong_count(&store);
        let server = crate::flight::Server::new(
            Arc::new(Head::new(Arc::clone(&store))),
            1,
            1 << 30,
            None,
            tokio::runtime::Handle::current(),
        );
        let warm = CommandGetTables { include_schema: true, ..Default::default() };
        let _ = server
            .get_schema(attached(FlightDescriptor::new_cmd(prost::Message::encode_to_vec(
                &warm.as_any(),
            ))))
            .await
            .unwrap();
        let owners = Arc::strong_count(&store);
        for sql in [
            r#"SELECT * FROM "Visible"."Value" WHERE block >= 4095"#,
            "SELECT extrinsic FROM extrinsics",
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
        for sql in
            [r#"DESCRIBE "Visible"."Value""#, r#"DESCRIBE SELECT value FROM "Visible"."Value""#]
        {
            assert_eq!(
                tests::rows(&mut session, sql).await.num_rows(),
                if sql.contains("SELECT") { 1 } else { 3 },
                "{sql}"
            );
        }
        for sql in [
            r#"SELECT * FROM "Visible"."Value" WHERE block >= 4095 LIMIT 0"#,
            "SELECT * FROM Visible.Value WHERE block >= 4095 AND false",
            r#"WITH selected AS (SELECT * FROM "Visible"."Value" WHERE block >= 4095) SELECT count(*) FROM selected"#,
            r#"SELECT 1 WHERE EXISTS (SELECT 1 FROM "Visible"."Value")"#,
            "SELECT (SELECT count(*) FROM Visible.Value) AS total",
        ] {
            let _ = session.prepare(sql, Vec::new(), false).await.unwrap();
        }
    }
    let states = vec![state; 3];
    let (_directory, store, headers, mut authority, _) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
    let session = tests::session(&store, 64 << 20).await;
    let tables = session.state().catalog_list().catalog("chain").unwrap();
    for schema in ["public", "Visible"] {
        let declarations = tables.schema(schema).unwrap();
        for name in declarations.table_names() {
            let fields = declarations.table(&name).await.unwrap().unwrap().schema();
            let relation = TableReference::partial(schema, name.as_str()).to_quoted_string();
            let (columns, filter) = match name.as_str() {
                "extrinsics" => {
                    let columns: Vec<_> =
                        fields.fields().iter().map(|field| field.name().as_str()).collect();
                    (columns.join(", "), " WHERE block BETWEEN 1 AND 2")
                }
                "events" | "calls" => (String::from("*"), " WHERE block < 0"),
                _ => (String::from("*"), ""),
            };
            let plan = session
                .prepare(
                    &format!("SELECT {columns} FROM {relation}{filter} LIMIT 0"),
                    Vec::new(),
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
    let code = code(vec![pallet("Visible", scale_info::meta_type::<Tree>())]);
    let upgraded = tests::code(vec![pallet("Visible", scale_info::meta_type::<bool>())]);
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value");
    for case in ["all", "absent", "deleted", "upgraded", "open"] {
        let mut states = [11, 12, 13].map(|value| {
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), code.clone()),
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
            let _ = states[1].insert(well_known_keys::CODE.to_vec(), upgraded.clone());
            let _ = states[2].insert(well_known_keys::CODE.to_vec(), upgraded.clone());
            let _ = states[2].insert(key.to_vec(), true.encode());
        }
        let (_directory, store, _, _document) = if case == "open" {
            tests::imported(states.into(), Default::default(), None, &[], false)
        } else {
            tests::closed(states.into(), Default::default(), None, &[])
        };
        let mut session = tests::session(&store, 64 << 20).await;
        for block in [4093, 4094, 4095] {
            let sql = format!("SELECT value FROM Visible.Value VERSION AS OF {block}");
            let row = tests::rows(&mut session, &sql).await;
            if case == "absent" || case == "deleted" && block > 4093 {
                assert_eq!(row.num_rows(), 0, "{case}: {block}");
                continue;
            }
            assert_eq!(row.num_rows(), 1, "{case}: {block}");
            if case == "upgraded" && block == 4095 {
                assert!(row.column(0).as_boolean().value(0));
                continue;
            }
            assert_eq!(
                tests::opaque(row.column(0)),
                [Tree::Next(Box::new(Tree::Leaf(11 + block - 4093))).encode()],
                "{case}: {block}"
            );
        }
        if case == "upgraded" {
            let sql = "SELECT * FROM changes.Visible.Value WHERE block BETWEEN 4094 AND 4095";
            let error = tests::first_error(&session, sql).await;
            assert!(shukuzo_core::error::report(&error).contains("at block 4095"), "{error}");
        }
        if case == "deleted" {
            // reason: the range form keeps the authenticated deletion as a row without a value.
            let rows = tests::rows(&mut session,
                "SELECT block, value FROM changes.Visible.Value WHERE block BETWEEN 4094 AND 4095 ORDER BY block",
            ).await;
            assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[4094]);
            assert_eq!(rows.column(1).null_count(), 1);
        }
    }
}

#[tokio::test]
async fn blocks_after_the_head_refuse_points_and_ranges() {
    let code = code(vec![pallet("Visible", scale_info::meta_type::<u32>())]);
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value");
    let states = [11_u32, 12, 13].map(|value| {
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), code.clone()),
            (key.to_vec(), value.encode()),
        ])
    });
    let (_directory, store, _, _document) =
        tests::closed(states.into(), Default::default(), None, &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    let row =
        tests::rows(&mut session, "SELECT value FROM \"Visible\".\"Value\" VERSION AS OF 4093")
            .await;
    assert_eq!(row.num_rows(), 1);
    assert_eq!(row.column(0).as_primitive::<UInt32Type>().value(0), 11);
    for (sql, message) in [
        (
            "SELECT * FROM \"Visible\".\"Value\" VERSION AS OF 4096".to_owned(),
            "Visible.Value VERSION AS OF 4096: this session reads up to block 4095.",
        ),
        ("SELECT * FROM changes.Visible.Value WHERE block = 4096".to_owned(), "4096"),
    ] {
        let error = session.prepare(&sql, Vec::new(), false).await.map(|(plan, _)| plan);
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
                ty: v14::StorageEntryType::Plain(scale_info::meta_type::<u32>()),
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
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Empty");
    let entry =
        shukuzo_core::merkle::Entry::Main(shukuzo_core::merkle::Entry::of(&prefix).into_owned());
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]);
    let (_directory, store, _, _document) =
        tests::closed(vec![state; 3], Default::default(), None, &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    let captured = store
        .history(
            &session.tables().head,
            &[shukuzo_store::import::Requested {
                entries: BTreeSet::from([entry.clone()]),
                blocks: 4093..=4095,
            }],
            None,
        )
        .unwrap();
    let mut scan =
        captured.scan(&Kind::Storage(file::Storage::Changes(entry)), 4093..=4095).unwrap();
    while let Some(rows) =
        scan.read_with(&mut shukuzo_core::memory::Charge::default(), &|_| Ok(()), None).unwrap()
    {
        assert_eq!(rows, []);
    }
    for sql in [
        r#"SELECT block, value FROM "Visible"."Empty""#.to_owned(),
        r#"SELECT block, value FROM "Visible"."Empty" VERSION AS OF 4094"#.to_owned(),
        "SELECT * FROM changes.Visible.Empty WHERE block BETWEEN 4094 AND 4095".to_owned(),
    ] {
        for suffix in ["", " LIMIT 0"] {
            let rows = tests::rows(&mut session, &format!("{sql}{suffix}")).await;
            assert_eq!(
                rows.schema_ref().field_with_name("value").unwrap().data_type(),
                &DataType::UInt32
            );
            assert_eq!(rows.num_rows(), 0, "{sql}");
        }
    }
}

#[tokio::test]
async fn schema_bindings_use_parameters() {
    let code = code(vec![pallet("Visible", scale_info::meta_type::<u32>())]);
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value");
    let states = (10..13_u32)
        .map(|value| {
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), code.clone()),
                (key.to_vec(), value.encode()),
            ])
        })
        .collect();
    let (_directory, store, _, _document) = tests::closed(states, Default::default(), None, &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    let parameters = vec![ScalarValue::UInt32(Some(2)).into()];
    let sql = r#"WITH selected AS (SELECT value FROM Visible.Value VERSION AS OF 4095), again AS (SELECT value FROM selected) SELECT a.value FROM again a JOIN "Visible"."Value" VERSION AS OF 4093 b ON a.value = b.value + $1"#;
    let first =
        session.prepare(sql, parameters.clone(), false).await.map(|(plan, _)| plan).unwrap();
    let second = session
        .prepare(
            r#"SELECT value FROM "Visible"."Value" VERSION AS OF 4094 WHERE value = $1"#,
            vec![ScalarValue::UInt32(Some(11)).into()],
            false,
        )
        .await
        .map(|(plan, _)| plan)
        .unwrap();
    let repeated = session.prepare(sql, parameters, false).await.map(|(plan, _)| plan).unwrap();
    let historical = session.prepare(
        "SELECT value FROM changes.Visible.Value WHERE block BETWEEN $1 AND 4093 + 2 AND block = $2 + 2",
        vec![ScalarValue::UInt32(Some(4094)).into(), ScalarValue::UInt32(Some(4093)).into()],
        false,
    ).await.map(|(plan, _)| plan).unwrap();
    for (plan, expected) in [(first, 12), (second, 11), (repeated, 12), (historical, 12)] {
        let rows = DataFrame::new(session.state().clone(), plan).collect().await.unwrap();
        let values: Vec<_> = rows
            .iter()
            .flat_map(|batch| batch.column(0).as_primitive::<UInt32Type>().values().to_vec())
            .collect();
        assert_eq!(values, [expected]);
    }
    let rows = tests::rows(
        &mut session,
        r#"SELECT * FROM GENERATE_SERIES(1, 2) a JOIN "generate_series"(2, 3) b USING (value)"#,
    )
    .await;
    assert_eq!(rows.column(0).as_primitive::<arrow::datatypes::Int64Type>().values(), &[2]);
    let sql = "SELECT count(*) FROM changes.Visible.Value WHERE block BETWEEN $1 AND $2";
    for (end, count) in [(4094, 1), (4095, 2)] {
        let plan = session
            .prepare(
                sql,
                vec![ScalarValue::UInt32(Some(4094)).into(), ScalarValue::UInt32(Some(end)).into()],
                false,
            )
            .await
            .map(|(plan, _)| plan)
            .unwrap();
        let rows = DataFrame::new(session.state().clone(), plan).collect().await.unwrap();
        assert_eq!(rows[0].column(0).as_primitive::<arrow::datatypes::Int64Type>().value(0), count);
    }
    let series = tests::rows(&mut session, "SELECT * FROM range(1, 2)").await;
    assert_eq!(series.num_rows(), 1);
    for (sql, diagnostic) in [
        (
            "SELECT * FROM Visible.Value VERSION AS OF -1",
            "VERSION AS OF -1: a block is a number from 0 to 4095.",
        ),
        (
            "SELECT * FROM Visible.Value VERSION AS OF value",
            "VERSION AS OF value: a block is a number from 0 to 4095.",
        ),
    ] {
        let error =
            session.prepare(sql, Vec::new(), false).await.map(|(plan, _)| plan).unwrap_err();
        assert!(shukuzo_core::error::report(&error).contains(diagnostic), "{sql}: {error}");
    }
    for value in [Some(2), None] {
        let (plan, _) = session
            .prepare(
                "SELECT $1 AS x UNION ALL SELECT 1 AS x",
                vec![ScalarValue::Int64(value).into()],
                false,
            )
            .await
            .unwrap();
        assert_eq!(plan.schema().field(0).is_nullable(), value.is_none());
    }
    for wrapper in ["EXPLAIN", "EXPLAIN VERBOSE", "EXPLAIN ANALYZE", "DESCRIBE", "DESC"] {
        let (bound, _) = session
            .prepare(
                &format!("{wrapper} SELECT $1 AS x, [$1 / 1e9] AS y"),
                vec![ScalarValue::Int64(Some(1)).into()],
                false,
            )
            .await
            .unwrap();
        let (literal, _) = session
            .prepare(&format!("{wrapper} SELECT 1 AS x, [1 / 1e9] AS y"), Vec::new(), false)
            .await
            .unwrap();
        assert_eq!(bound, literal, "{wrapper}");
    }
    for (literal, function) in [("[]", "make_array()"), ("ARRAY[1, 2]", "make_array(1, 2)")] {
        let explain = async |expr: &str| {
            session
                .prepare(&format!("EXPLAIN SELECT {expr} AS x"), Vec::new(), false)
                .await
                .unwrap()
                .0
        };
        assert_eq!(explain(literal).await, explain(function).await, "{literal}");
    }
    for id in ["?", "$", "$expected"] {
        let error = session
            .prepare(&format!("SELECT {id}"), vec![ScalarValue::Int64(Some(1)).into()], false)
            .await
            .map(|(plan, _)| plan)
            .unwrap_err();
        assert_eq!(crate::error::wording(&error).to_string(), format!("Unknown placeholder: {id}"));
    }
    for (sql, values) in [
        (r#"SELECT * FROM "Visible"."Value" VERSION AS OF $1"#, Vec::new()),
        ("DESCRIBE SELECT $2 AS x", vec![ScalarValue::Int64(Some(1)).into()]),
        ("DESCRIBE SELECT $1 AS x", Vec::new()),
    ] {
        let error = session.prepare(sql, values, false).await.map(|(plan, _)| plan).unwrap_err();
        assert!(
            shukuzo_core::error::report(&error).contains("No value found for placeholder"),
            "{sql}: {error}"
        );
    }
    for (sql, parameters, expected) in [
        (
            "SELECT value FROM Visible.Value VERSION AS OF $1",
            vec![ScalarValue::UInt32(Some(4093)).into()],
            10,
        ),
        (
            r#"SELECT value FROM "changes"."Visible"."Value" WHERE block = $1"#,
            vec![ScalarValue::UInt32(Some(4094)).into()],
            11,
        ),
    ] {
        let plan = session.prepare(sql, parameters, false).await.map(|(plan, _)| plan).unwrap();
        let rows = DataFrame::new(session.state().clone(), plan).collect().await.unwrap();
        assert_eq!(rows[0].column(0).as_primitive::<UInt32Type>().values(), &[expected]);
    }
    let plan = session
        .prepare(
            "SELECT $1 AS value",
            vec![ScalarValue::Utf8(Some("native parameter".into())).into()],
            false,
        )
        .await
        .map(|(plan, _)| plan)
        .unwrap();
    let rows = DataFrame::new(session.state().clone(), plan).collect().await.unwrap();
    assert_eq!(rows[0].column(0).as_string::<i32>().value(0), "native parameter");
}

/// Each refusal says what was written, the fact with its numbers, and what to write instead.
#[tokio::test]
async fn refusals_say_what_was_written_and_what_to_write() {
    let (_directory, store) = tests::point_read::stored(2);
    let session = tests::session(&store, 64 << 20).await;
    let head = session.tables().head.header().number;
    for (sql, expected) in [
        (
            String::from("SELECT value FROM Measure.Map AS OF 5"),
            String::from("line 1, column 37: Expected: end of statement, found: 5"),
        ),
        (
            String::from(
                "SELECT value FROM Measure.Map TIMESTAMP AS OF '2024-03-01 12:00' WHERE key_0 = 1",
            ),
            String::from(
                "TIMESTAMP AS OF '2024-03-01 12:00': not a timestamp, date, or time with its offset.",
            ),
        ),
        (
            format!("SELECT value FROM Measure.Map VERSION AS OF {} WHERE key_0 = 1", head + 1),
            format!(
                "Measure.Map VERSION AS OF {}: this session reads up to block {head}.",
                head + 1
            ),
        ),
        (
            String::from("SELECT value FROM Measure.Map VERSION AS OF -1 WHERE key_0 = 1"),
            format!("VERSION AS OF -1: a block is a number from 0 to {head}."),
        ),
        (
            String::from("SELECT value FROM Measure.Map VERSION AS OF 'abc' WHERE key_0 = 1"),
            format!("VERSION AS OF 'abc': a block is a number from 0 to {head}."),
        ),
        (
            String::from("SELECT value FROM Measure.Map VERSION AS OF 1.5 WHERE key_0 = 1"),
            format!("VERSION AS OF 1.5: a block is a number from 0 to {head}."),
        ),
        (
            String::from("SELECT value FROM Measure.Map VERSION AS OF 0 - 1"),
            String::from("line 1, column 47: Expected: end of statement, found: -"),
        ),
        (
            String::from("SELECT * FROM GENERATE_SERIES()"),
            String::from("generate_series function requires 1 to 3 arguments"),
        ),
        (
            format!("SELECT 1{}", "+1".repeat(599)),
            String::from("the statement has 1200 tokens; a statement has at most 1024."),
        ),
        (
            format!("SELECT length('{}')", "x".repeat(70_000)),
            String::from("the statement is 70017 bytes; a statement has at most 65536."),
        ),
    ] {
        let error =
            session.prepare(&sql, Vec::new(), false).await.map(|(plan, _)| plan).unwrap_err();
        assert_eq!(crate::error::wording(&error).to_string(), expected, "{sql:.80}");
    }
}

#[tokio::test]
async fn unsupported_versions_fail_before_table_resolution() {
    let (_directory, store) = tests::point_read::stored(2);
    let session = tests::session(&store, 64 << 20).await;
    for version in [
        "FOR SYSTEM_TIME AS OF 4093",
        "AT (TIMESTAMP => '2026-01-01')",
        "BEFORE (OFFSET => 3)",
        "TIMESTAMP AS OF now()",
        "CHANGES (INFORMATION => DEFAULT) AT (TIMESTAMP => '2026-01-01')",
    ] {
        let sql = format!("SELECT * FROM Measure.Map {version}");
        let error =
            session.prepare(&sql, Vec::new(), false).await.map(|(plan, _)| plan).unwrap_err();
        let expected = if version.starts_with("TIMESTAMP AS OF") {
            format!("{version}: not a timestamp, date, or time with its offset.")
        } else {
            String::from("unsupported table version on Measure.Map")
        };
        assert!(shukuzo_core::error::report(&error).contains(&expected), "{sql}: {error}");
    }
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
                        key: scale_info::meta_type::<u32>(),
                        value: scale_info::meta_type::<Node>(),
                    },
                ),
                entry(
                    "Options",
                    v14::StorageEntryModifier::Optional,
                    v14::StorageEntryType::Plain(scale_info::meta_type::<Option<Option<u64>>>()),
                ),
            ],
        }),
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index: 8,
    }]);
    let nodes = frame_decode::storage::encode_storage_key_prefix("Types", "Nodes");
    let options = frame_decode::storage::encode_storage_key_prefix("Types", "Options");
    let key = |account: u32| {
        [nodes.as_slice(), &sp_crypto_hashing::twox_64(&account.encode()), &account.encode()]
            .concat()
    };
    let leaf = |value| Node { value, next: None };
    let chain = |parent, child| Node { value: parent, next: Some(Box::new(leaf(child))) };
    let states = [
        (chain(7, 9), chain(5, 6), Some(Some(0))),
        (chain(7, 9), chain(5, 6), None::<Option<u64>>),
        (chain(7, 9), chain(5, 8), Some(None)),
        (chain(7, 10), leaf(5), Some(Some(u64::MAX))),
    ]
    .map(|(first, second, value)| {
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), code.clone()),
            (key(1), first.encode()),
            (key(2), second.encode()),
            (options.to_vec(), value.encode()),
        ])
    });
    let (_directory, store, _, _) = tests::bootstrapped(
        code,
        states.into(),
        [const { Vec::new() }; 4],
        &tests::Setup { format: None, snapshots: &[], close: true },
    );
    let mut session = tests::session(&store, 64 << 20).await;
    let rows = tests::rows(
        &mut session,
        "SELECT key_0, block, value FROM changes.Types.Nodes WHERE block BETWEEN 4094 AND 4096 ORDER BY block, key_0",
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
        [(2, 4095, chain(5, 8)), (1, 4096, chain(7, 10)), (2, 4096, leaf(5))]
            .map(|(key, block, node)| (key, block, node.encode()))
    );
    let rows =
        tests::rows(&mut session, "SELECT block, value IS NULL AS removed, value.tag, value.\"Some\".tag AS inner_tag, \
         value.\"Some\".\"Some\" AS inner_value FROM changes.Types.Options WHERE block >= 4093 ORDER BY block").await;
    let removed = rows.column(1).as_boolean();
    let tags = rows.column(2).as_string::<i32>();
    let inner_tags = rows.column(3).as_string::<i32>();
    let some = rows.column(4).as_primitive::<arrow::datatypes::UInt64Type>();
    assert_eq!(
        (0..rows.num_rows())
            .map(|row| (
                rows.column(0).as_primitive::<UInt32Type>().value(row),
                removed.value(row),
                tags.is_valid(row).then(|| tags.value(row)),
                inner_tags.is_valid(row).then(|| inner_tags.value(row)),
                some.is_valid(row).then(|| some.value(row)),
            ))
            .collect::<Vec<_>>(),
        [
            (4094, false, Some("None"), None, None),
            (4095, false, Some("Some"), Some("None"), None),
            (4096, false, Some("Some"), Some("Some"), Some(u64::MAX)),
        ]
    );
}

#[tokio::test]
async fn heads_before_the_first_history_point_have_no_typed_relations() {
    let state = BTreeMap::from([(
        well_known_keys::CODE.to_vec(),
        code(vec![pallet("Visible", scale_info::meta_type::<u32>())]),
    )]);
    let (_directory, store, _, _) = tests::closed(vec![state; 3], Default::default(), None, &[]);
    for (number, typed) in [(4092, false), (4093, true)] {
        let head = store.finalized(Some(&BlockId::Number(number))).unwrap().unwrap();
        assert_eq!(store.first_history_point().unwrap(), 4093);
        let mut session = Session::try_new(&Head::new(Arc::clone(&store)), head, 64 << 20).unwrap();
        let storage = session
            .prepare("SELECT block, value FROM Visible.Value", Vec::new(), false)
            .await
            .map(|(plan, _)| plan);
        assert_eq!(storage.is_ok(), typed, "{storage:?}");
        let error = tests::first_error(&session, "SELECT count(*) FROM extrinsics").await;
        assert_eq!(
            crate::error::wording(&error).to_string(),
            "extrinsics: no history is kept at block 1"
        );
        if typed {
            let rows =
                tests::rows(&mut session, "SELECT count(*) FROM extrinsics WHERE block = 4093")
                    .await;
            assert_eq!(rows.column(0).as_primitive::<arrow::datatypes::Int64Type>().value(0), 0);
        }
    }
}

/// The first history point 4093 writes `Visible.Value` over the bootstrap block 4092, whose state
/// the flat tables hold until the first range closes.
#[tokio::test]
async fn open_table_changes_read_the_first_history_point() {
    let code = code(vec![pallet("Visible", scale_info::meta_type::<u32>())]);
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value").to_vec();
    let bootstrap = BTreeMap::from([(well_known_keys::CODE.to_vec(), code.clone())]);
    let states = [7_u32, 8, 9]
        .map(|value| {
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), code.clone()),
                (key.clone(), value.encode()),
            ])
        })
        .into();
    let (_directory, store, _, _document) = tests::from_bootstrap::<3>(
        bootstrap,
        states,
        Default::default(),
        &tests::Setup { format: None, snapshots: &[], close: false },
    );
    let mut session = tests::session(&store, 64 << 20).await;
    let rows = tests::rows(
        &mut session,
        "SELECT block, value FROM changes.Visible.Value WHERE block BETWEEN 4093 AND 4095 ORDER BY block",
    )
    .await;
    assert_eq!(
        (0..rows.num_rows())
            .map(|row| (
                rows.column(0).as_primitive::<UInt32Type>().value(row),
                rows.column(1).as_primitive::<UInt32Type>().value(row),
            ))
            .collect::<Vec<_>>(),
        [(4093, 7), (4094, 8), (4095, 9)]
    );
}

/// A warp sync's state import, the finality of the block after it and the closing of that first
/// history point's snapshot, which the closing thread writes beside import, leave the head tables
/// readable in the same process exactly as a restart over the same store reads them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn head_tables_follow_state_import() {
    let code = code(vec![pallet("Visible", scale_info::meta_type::<u32>())]);
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value").to_vec();
    let states = [7_u32, 8].map(|value| {
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), code.clone()),
            (key.clone(), value.encode()),
        ])
    });
    let headers = shukuzo_test_support::history::chain(
        4092,
        sp_core::H256::zero(),
        states.iter().map(<sp_trie::LayoutV1<sp_runtime::traits::BlakeTwo256> as sp_trie::TrieConfiguration>::trie_root),
    );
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
    let store = shukuzo_store::testing::open(
        directory.path(),
        shukuzo_store::chain::Request::try_new(
            &document,
            &shukuzo_test_support::runtime::executor(),
            core::num::NonZeroU32::new(32),
            None,
        )
        .unwrap()
        .0,
        Some(Pruning::default()),
        shukuzo_store::sync::testing::observed,
    );
    let mut operation = store.begin_operation().unwrap();
    let _ = operation
        .reset_storage(
            sp_storage::Storage { top: states[0].clone(), children_default: Default::default() },
            sp_storage::StateVersion::V1,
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
    let read = async |store: &Arc<shukuzo_store::Store>| {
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

fn attached<T>(message: T) -> Request<T> {
    Request::new(message)
}

#[tokio::test]
async fn whole_rows_check_key_arity_even_when_the_last_entry_is_keyless() {
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Value");
    let keyed = [prefix.as_slice(), &1_u32.encode()].concat();
    let mut older = pallet("Visible", scale_info::meta_type::<u16>());
    older.storage.as_mut().unwrap().entries[0].ty = v14::StorageEntryType::Map {
        hashers: vec![v14::StorageHasher::Identity],
        key: scale_info::meta_type::<u32>(),
        value: scale_info::meta_type::<u16>(),
    };
    let before = code(vec![older]);
    let after = code(vec![pallet("Visible", scale_info::meta_type::<u16>())]);
    let states = vec![
        BTreeMap::from([(well_known_keys::CODE.to_vec(), before), (keyed.clone(), 7_u16.encode())]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), after.clone()),
            (keyed.clone(), 8_u16.encode()),
        ]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), after),
            (keyed, 8_u16.encode()),
            (prefix.to_vec(), 9_u16.encode()),
        ]),
    ];
    let (_directory, store, _, _) = tests::closed(states, Default::default(), None, &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    let error = tests::first_error(
        &session,
        "SELECT * FROM changes.Visible.Value WHERE block BETWEEN 4094 AND 4095",
    )
    .await;
    let message = shukuzo_core::error::report(&error);
    assert!(message.contains("key_0") && message.contains("4095"), "{message}");
    let rows = tests::rows(
        &mut session,
        "SELECT value FROM changes.Visible.Value WHERE block BETWEEN 4094 AND 4095 AND value IS NOT NULL ORDER BY block",
    ).await;
    assert_eq!(rows.column(0).as_primitive::<arrow::datatypes::UInt16Type>().values(), &[8, 9]);
}

#[tokio::test]
async fn aligned_schema_drops_registry_local_type_numbers() {
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Value").to_vec();
    let before = code(vec![pallet("Visible", scale_info::meta_type::<u32>())]);
    let mut changed = pallet("Visible", scale_info::meta_type::<u32>());
    // reason: another default is another declaration, which its own runtime's registry types;
    // an entry states a default only under the modifier that reads it.
    let entry = &mut changed.storage.as_mut().unwrap().entries[0];
    entry.modifier = v14::StorageEntryModifier::Default;
    entry.default = 1_u32.encode();
    let after = code(vec![changed]);
    let states = vec![
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), before),
            (prefix.clone(), 7_u32.encode()),
        ]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), after.clone()),
            (prefix.clone(), 8_u32.encode()),
        ]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), after), (prefix, 9_u32.encode())]),
    ];
    let (_directory, store, _, _) = tests::closed(states, Default::default(), None, &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    let point = tests::rows(&mut session, "SELECT value FROM Visible.Value").await;
    assert!(!point.schema().field(0).metadata().contains_key("scale_type"));
    let range = tests::rows(
        &mut session,
        "SELECT value FROM changes.Visible.Value WHERE block BETWEEN 4094 AND 4095 ORDER BY block",
    )
    .await;
    assert_eq!(range.column(0).as_primitive::<UInt32Type>().values(), &[8, 9]);
    assert!(!range.schema().field(0).metadata().contains_key("scale_type"));
}

#[tokio::test]
async fn a_missing_runtime_leaves_an_old_prefix_owner_uncertain() {
    let old = frame_decode::storage::encode_storage_key_prefix("Physical", "Value").to_vec();
    let new = frame_decode::storage::encode_storage_key_prefix("Moved", "Value").to_vec();
    let before = code(vec![pallet("Visible", scale_info::meta_type::<u32>())]);
    let mut moved = pallet("Visible", scale_info::meta_type::<bool>());
    moved.storage.as_mut().unwrap().prefix = "Moved";
    let after = code(vec![moved]);
    // reason: the runtime of state 1 answers for its version only, so it has no metadata.
    let version = shukuzo_test_support::runtime::version("bare", 1, 1, &[("Core", 4)]);
    let bare = shukuzo_test_support::runtime::module(&[("Core_version", version.encode())]);
    let states = vec![
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), before.clone()),
            (old.clone(), 7_u32.encode()),
        ]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), bare), (old.clone(), 8_u32.encode())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), after.clone()), (old, 8_u32.encode())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), after), (new, true.encode())]),
    ];
    let (_directory, store, _, _) = tests::bootstrapped(
        before,
        states,
        [Vec::new(), Vec::new(), Vec::new(), Vec::new()],
        &tests::Setup { format: None, snapshots: &[], close: false },
    );
    let session = tests::session(&store, 64 << 20).await;
    let sql = "SELECT value FROM changes.Visible.Value WHERE block = 4096";
    let error = session
        .prepare(sql, Vec::new(), false)
        .await
        .expect_err("the owner before the move cannot be determined");
    let message = shukuzo_core::error::report(&error);
    for expected in ["changes.Visible.Value", "4095", "last owner"] {
        assert!(message.contains(expected), "{message}");
    }
}

#[tokio::test]
async fn a_read_below_the_first_kept_state_is_refused_at_its_own_first_block() {
    let states: Vec<_> = (0..=200_u32)
        .map(|number| {
            BTreeMap::from([
                (
                    well_known_keys::CODE.to_vec(),
                    code(vec![pallet("Kept", scale_info::meta_type::<u32>())]),
                ),
                (b"raw".to_vec(), number.encode()),
            ])
        })
        .collect();
    let (_directory, store, headers, mut authority, _document) = runtimes::setup_keeping(
        &states,
        json!({}),
        json!({}),
        0,
        Pruning { states: core::num::NonZeroU32::new(20), blocks: None },
    );
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
    while tests::close(&store).is_some() {}
    let _ = store.prune().unwrap();
    let head = Head::new(Arc::clone(&store));
    for (sql, refused) in [
        ("SELECT count(*) FROM extrinsics WHERE block BETWEEN 1 AND 150", "extrinsics"),
        ("SELECT count(*) FROM changes.Kept.Value WHERE block BETWEEN 1 AND 150", "changes"),
    ] {
        let session = head.session(None, 64 << 20).unwrap().unwrap();
        let result = session.stream(sql, Vec::new()).await;
        let error = result.unwrap().try_next().await.unwrap_err();
        assert_eq!(
            crate::error::wording(&error).to_string(),
            format!("{refused}: no history is kept at block 1"),
            "{sql}"
        );
    }
}

#[tokio::test]
async fn unused_key_uses_latest_transparent_hasher_not_earlier_opaque() {
    let map_pallet = |hasher| v14::PalletMetadata {
        name: "Visible",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Physical",
            entries: vec![v14::StorageEntryMetadata {
                name: "Map",
                modifier: v14::StorageEntryModifier::Optional,
                ty: v14::StorageEntryType::Map {
                    hashers: vec![hasher],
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
        index: 8,
    };
    let before = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        v14::RuntimeMetadataV14::new(
            vec![map_pallet(v14::StorageHasher::Blake2_256)],
            v14::ExtrinsicMetadata {
                ty: scale_info::meta_type::<()>(),
                version: 4,
                signed_extensions: Vec::new(),
            },
            scale_info::meta_type::<()>(),
        )
        .into(),
    );
    let after = shukuzo_test_support::runtime::metadata_code(
        2,
        1,
        v14::RuntimeMetadataV14::new(
            vec![map_pallet(v14::StorageHasher::Identity)],
            v14::ExtrinsicMetadata {
                ty: scale_info::meta_type::<()>(),
                version: 4,
                signed_extensions: Vec::new(),
            },
            scale_info::meta_type::<()>(),
        )
        .into(),
    );
    let states = vec![
        BTreeMap::from([(well_known_keys::CODE.to_vec(), before)]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), after.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), after)]),
    ];
    let (_directory, store, _, _) = tests::closed(states, Default::default(), None, &[]);
    let session = tests::session(&store, 64 << 20).await;
    let (plan, _) = session
        .prepare(
            "SELECT value FROM changes.Visible.Map WHERE block BETWEEN 4094 AND 4095",
            Vec::new(),
            false,
        )
        .await
        .unwrap();
    let mut key_type = None;
    let _ = plan
        .apply(|node| {
            if let datafusion::logical_expr::LogicalPlan::TableScan(scan) = node
                && let Ok(field) = scan.source.schema().field_with_name("key_0")
            {
                key_type = Some(field.data_type().clone());
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
    assert_eq!(key_type, Some(DataType::UInt32));
}

#[tokio::test]
async fn aligned_value_drops_disagreeing_modifier_and_default() {
    let mut after_pallet = pallet("Visible", scale_info::meta_type::<u32>());
    let entry = &mut after_pallet.storage.as_mut().unwrap().entries[0];
    entry.modifier = v14::StorageEntryModifier::Default;
    entry.default = 1_u32.encode();
    let before = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        v14::RuntimeMetadataV14::new(
            vec![pallet("Visible", scale_info::meta_type::<u32>())],
            v14::ExtrinsicMetadata {
                ty: scale_info::meta_type::<()>(),
                version: 4,
                signed_extensions: Vec::new(),
            },
            scale_info::meta_type::<()>(),
        )
        .into(),
    );
    let after = shukuzo_test_support::runtime::metadata_code(
        2,
        1,
        v14::RuntimeMetadataV14::new(
            vec![after_pallet],
            v14::ExtrinsicMetadata {
                ty: scale_info::meta_type::<()>(),
                version: 4,
                signed_extensions: Vec::new(),
            },
            scale_info::meta_type::<()>(),
        )
        .into(),
    );
    let states = vec![
        BTreeMap::from([(well_known_keys::CODE.to_vec(), before)]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), after.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), after)]),
    ];
    let (_directory, store, _, _) = tests::closed(states, Default::default(), None, &[]);
    let session = tests::session(&store, 64 << 20).await;
    let mixed = session
        .schema(
            "SELECT value FROM changes.Visible.Value WHERE block BETWEEN 4094 AND 4095",
            Vec::new(),
        )
        .await
        .unwrap();
    let mixed_meta = mixed.fields().field(0).metadata();
    assert!(mixed_meta.is_empty(), "{mixed_meta:?}");
    let single = tests::session(&store, 64 << 20)
        .await
        .schema("SELECT value FROM changes.Visible.Value WHERE block = 4095", Vec::new())
        .await
        .unwrap();
    let single_meta = single.fields().field(0).metadata();
    assert!(single_meta.is_empty(), "{single_meta:?}");
}

#[tokio::test]
async fn storage_root_option_distinguishes_removed_key_from_stored_none() {
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Value").to_vec();
    let runtime = code(vec![pallet("Visible", scale_info::meta_type::<Option<u32>>())]);
    let states = vec![
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), runtime.clone()),
            (prefix.clone(), Some(7_u32).encode()),
        ]),
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), runtime.clone()),
            (prefix, None::<u32>.encode()),
        ]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), runtime)]),
    ];
    let (_directory, store, _, _) = tests::closed(states, Default::default(), None, &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    let at_4093 = tests::rows(
        &mut session,
        "SELECT value IS NULL AS removed, value.tag, value.\"Some\" \
         FROM Visible.Value VERSION AS OF 4093",
    )
    .await;
    assert_eq!(at_4093.num_rows(), 1);
    assert!(!at_4093.column(0).as_boolean().value(0));
    assert_eq!(at_4093.column(1).as_string::<i32>().value(0), "Some");
    assert_eq!(at_4093.column(2).as_primitive::<UInt32Type>().value(0), 7);
    let at_4094 = tests::rows(
        &mut session,
        "SELECT value IS NULL AS removed, value.tag, value.\"Some\" \
         FROM Visible.Value VERSION AS OF 4094",
    )
    .await;
    assert_eq!(at_4094.num_rows(), 1);
    assert!(!at_4094.column(0).as_boolean().value(0));
    assert_eq!(at_4094.column(1).as_string::<i32>().value(0), "None");
    assert!(at_4094.column(2).is_null(0));
    let at_4095 =
        tests::rows(&mut session, "SELECT value.tag FROM Visible.Value VERSION AS OF 4095").await;
    assert_eq!(at_4095.num_rows(), 0);
    let rows = tests::rows(
        &mut session,
        "SELECT block, value IS NULL AS removed, value.tag, value.\"Some\" \
         FROM changes.Visible.Value WHERE block BETWEEN 4093 AND 4095 ORDER BY block",
    )
    .await;
    let blocks = rows.column(0).as_primitive::<UInt32Type>();
    let removed = rows.column(1).as_boolean();
    let tags = rows.column(2).as_string::<i32>();
    let some = rows.column(3).as_primitive::<UInt32Type>();
    let actual: Vec<_> = (0..rows.num_rows())
        .map(|row| {
            (
                blocks.value(row),
                removed.value(row),
                tags.is_valid(row).then(|| tags.value(row)),
                some.is_valid(row).then(|| some.value(row)),
            )
        })
        .collect();
    assert_eq!(actual, vec![(4094, false, Some("None"), None), (4095, true, None, None),]);
}

#[tokio::test]
async fn missing_point_entry_refuses_with_all_declaring_runs() {
    let both_only = code(vec![pallet("Both", scale_info::meta_type::<u32>())]);
    let middle = code(vec![pallet("Middle", scale_info::meta_type::<u32>())]);
    let both_and_later = code(vec![
        pallet("Both", scale_info::meta_type::<u32>()),
        pallet("Later", scale_info::meta_type::<u32>()),
    ]);
    let states = [
        BTreeMap::from([(well_known_keys::CODE.to_vec(), both_only)]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), middle)]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), both_and_later.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), both_and_later.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), both_and_later)]),
    ];
    let (_directory, store, headers, mut authority, _document) =
        runtimes::setup(&states, json!({}), json!({}), 0);
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
    for (sql, expected) in [
        (
            r#"SELECT value FROM "Later"."Value" VERSION AS OF 1"#,
            "Later.Value is not declared at block 1. It is declared over blocks 3 to 4.",
        ),
        (
            r#"SELECT value FROM "Both"."Value" VERSION AS OF 2"#,
            "Both.Value is not declared at block 2. It is declared over blocks 0 to 1, 3 to 4.",
        ),
        (
            r#"SELECT value FROM "Absent"."Value" VERSION AS OF 2"#,
            "no runtime of the chain declares Absent.Value",
        ),
    ] {
        let session = tests::session(&store, 64 << 20).await;
        let prepared = session
            .prepare(sql, Vec::new(), false)
            .await
            .expect_err("missing entry refuses prepare");
        assert_eq!(crate::error::wording(&prepared).to_string(), expected, "{sql}");
        let schema =
            session.schema(sql, Vec::new()).await.err().expect("missing entry refuses schema");
        assert_eq!(crate::error::wording(&schema).to_string(), expected, "{sql}");
    }
}

#[tokio::test]
async fn expression_subquery_depth_refuses_above_limit_and_allows_derived() {
    let (_directory, store) = tests::genesis_store(4);
    let mut session = tests::session(&store, 64 << 20).await;
    let cte_subquery =
        (1..=12).fold(vec![String::from("c0 AS (SELECT 0 AS v)")], |mut list, level| {
            list.push(format!("c{level} AS (SELECT (SELECT v FROM c{}) AS v)", level - 1));
            list
        });
    let cte_union =
        (1..=12).fold(vec![String::from("c0 AS (SELECT 0 AS v)")], |mut list, level| {
            list.push(format!(
                "c{level} AS (SELECT v FROM c{} UNION ALL SELECT v FROM c{})",
                level - 1,
                level - 1
            ));
            list
        });
    let deep_words =
        "the statement nests subqueries more than 8 deep once each WITH name stands for its body.";
    let large_words = "the statement comes to more than 1024 expressions and relations once each WITH name stands for its body.";
    for (sql, expected) in [
        (format!("SELECT {}7{}", "(SELECT ".repeat(8), ")".repeat(8)), Ok(7)),
        (format!("SELECT {}7{}", "(SELECT ".repeat(9), ")".repeat(9)), Err(deep_words)),
        (format!("{}SELECT 7 AS v{}", "SELECT v FROM (".repeat(9), ")".repeat(9)), Ok(7)),
        (format!("WITH {} SELECT v FROM c12", cte_subquery.join(", ")), Err(deep_words)),
        (format!("WITH {} SELECT v FROM c12", cte_union.join(", ")), Err(large_words)),
        (
            format!("COPY (WITH {} SELECT v FROM c12) TO '/x' STORED AS CSV", cte_union.join(", ")),
            Err(large_words),
        ),
        (
            String::from(
                "WITH a AS (SELECT 3 AS v) SELECT (SELECT v FROM a) + (SELECT v FROM a) + 1",
            ),
            Ok(7),
        ),
    ] {
        match expected {
            Ok(answer) => {
                let rows = tests::rows(&mut session, &sql).await;
                assert_eq!(
                    rows.column(0).as_primitive::<arrow::datatypes::Int64Type>().value(0),
                    answer,
                    "{sql}"
                );
            }
            Err(sentence) => {
                let refused = session
                    .prepare(&sql, Vec::new(), false)
                    .await
                    .expect_err("statement past bound refuses");
                let wording = crate::error::wording(&refused);
                assert_eq!(wording.to_string(), sentence, "{sql}");
                assert_eq!(tonic::Status::from(wording).code(), tonic::Code::ResourceExhausted);
            }
        }
    }
}

#[tokio::test]
async fn unread_runtime_refuses_even_without_storage_writes() {
    let old = code(vec![pallet("Visible", scale_info::meta_type::<u32>())]);
    let states = [old.clone(), runtimes::failing(), old.clone(), old]
        .map(|code| BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]));
    let (directory, store, _, document) = tests::bootstrapped(
        states[0][well_known_keys::CODE].clone(),
        Vec::from(states),
        [Vec::new(), Vec::new(), Vec::new(), Vec::new()],
        &tests::Setup { format: None, snapshots: &[], close: false },
    );
    let point = "SELECT count(*) FROM Visible.Value VERSION AS OF 4095";
    let changes = "SELECT value FROM changes.Visible.Value WHERE block BETWEEN 4094 AND 4096";
    let session = tests::session(&store, 64 << 20).await;
    for refused in [
        session.prepare(point, Vec::new(), false).await.err().unwrap(),
        tests::first_error(&session, changes).await,
        tests::first_error(&session, "SELECT value FROM changes.Visible.Value WHERE block = 4095")
            .await,
    ] {
        let text = crate::error::wording(&refused).to_string();
        assert!(text.contains("4095") && text.contains("runtime call failed"), "{text}");
    }
    drop((session, store));
    tests::missing_state(directory.path(), 4094);
    let store = tests::reopen(directory.path(), &document);
    let session = tests::session(&store, 64 << 20).await;
    for refused in [
        session.prepare(point, Vec::new(), false).await.err().unwrap(),
        session
            .prepare("SELECT * FROM Unknown.Item VERSION AS OF 4095", Vec::new(), false)
            .await
            .err()
            .unwrap(),
        tests::first_error(&session, changes).await,
    ] {
        let text = crate::error::wording(&refused).to_string();
        assert!(text.contains("at block 4095: runtime metadata is unavailable"), "{text}");
    }
}

#[tokio::test]
async fn retained_prefix_uses_the_last_block_of_its_owner() {
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value").to_vec();
    let before = code(vec![pallet("Visible", scale_info::meta_type::<u32>())]);
    let mut moved = pallet("Visible", scale_info::meta_type::<u32>());
    moved.storage.as_mut().unwrap().prefix = "Moved";
    let after = code(vec![moved]);
    let gap = runtimes::failing();
    for (restored, prior) in [(true, before.clone()), (false, gap.clone())] {
        let mut states =
            [before.clone(), gap.clone(), prior, after.clone(), after.clone()].map(|code| {
                BTreeMap::from([
                    (well_known_keys::CODE.to_vec(), code),
                    (key.clone(), 7_u32.encode()),
                ])
            });
        let _ = states[4].remove(&key);
        let (directory, store, _, document) = tests::bootstrapped::<5>(
            before.clone(),
            Vec::from(states),
            Default::default(),
            &tests::Setup { format: None, snapshots: &[], close: false },
        );
        drop(store);
        tests::missing_state(directory.path(), 4094);
        let store = tests::reopen(directory.path(), &document);
        let mut session = tests::session(&store, 64 << 20).await;
        let sql = "SELECT block, value FROM changes.Visible.Value WHERE block = 4097";
        if restored {
            let rows = tests::rows(&mut session, sql).await;
            assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[4097]);
            assert!(rows.column(1).is_null(0));
        } else {
            let error = session.prepare(sql, Vec::new(), false).await.unwrap_err();
            assert_eq!(
                crate::error::wording(&error).to_string(),
                "cannot read changes.Visible.Value: runtime metadata at block 4095 is unavailable, so the last owner of a retained storage prefix cannot be established"
            );
        }
    }
}
