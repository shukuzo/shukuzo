use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array as _, ArrayRef, AsArray as _};
use arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use datafusion::logical_expr::ColumnarValue;
use frame_metadata::v14;
use parity_scale_codec::Encode as _;
use sp_runtime::generic::BlockId;
use sp_storage::well_known_keys;

use crate::history::tests::{self, Tree, runtimes, tables};

#[tokio::test]
async fn value_metadata_comes_from_the_version_read() {
    let runtime = |ty, default: Vec<u8>, modifier| {
        tests::code(vec![tests::pallet(
            ("Visible", 8),
            "Physical",
            vec![v14::StorageEntryMetadata {
                name: "Value",
                modifier,
                ty: v14::StorageEntryType::Plain(ty),
                default,
                docs: Vec::new(),
            }],
        )])
    };
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value");
    // reason: each `:code` is written one block before the block it executes.
    let optional = runtime(
        scale_info::meta_type::<Option<u32>>(),
        Err::<Option<u32>, u16>(0x1234).encode(),
        v14::StorageEntryModifier::Optional,
    );
    let states = [
        BTreeMap::from([
            (
                well_known_keys::CODE.to_vec(),
                runtime(
                    scale_info::meta_type::<Option<u32>>(),
                    Some(2_u32).encode(),
                    v14::StorageEntryModifier::Default,
                ),
            ),
            (key.to_vec(), None::<u32>.encode()),
        ]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), optional.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), optional)]),
    ];
    let (_directory, store, _, _document) =
        tests::imported(states.into(), Default::default(), None, &[], true);
    let mut session = tests::session(&store).await;
    let result = tests::rows(
        &mut session,
        "SELECT Visible.Value(block => at_block) FROM (VALUES
         (0, 4094), (1, 4093), (2, 4095), (3, NULL), (4, 4094)
         ) AS points(ordinal, at_block) ORDER BY ordinal",
    )
    .await;
    let values = result.column(0).as_struct();
    assert_eq!(
        values.column_by_name("tag").unwrap().as_string::<i32>().iter().collect::<Vec<_>>(),
        [Some("Some"), Some("None"), None, None, Some("Some")]
    );
    assert_eq!(
        values
            .column_by_name("Some")
            .unwrap()
            .as_primitive::<arrow::datatypes::UInt32Type>()
            .iter()
            .collect::<Vec<_>>(),
        [Some(2), None, None, None, Some(2)]
    );
    assert_ne!(session.control().blocks_read(), 0);
    drop(result);
    // The key holds an empty option at 4093 and is absent after it; absent keys produce no row.
    for (block, rows, expected) in
        [(4093, 1, Some(("None", None))), (4094, 0, None), (4095, 0, None)]
    {
        let sql = format!("SELECT block, value FROM Visible.Value VERSION AS OF {block}");
        let batch = tests::rows(&mut session, &sql).await;
        assert_eq!(batch.num_rows(), rows, "{sql}");
        if let Some((tag, some)) = expected {
            let value = batch.column(1).as_struct();
            assert_eq!(
                value.column_by_name("tag").unwrap().as_string::<i32>().value(0),
                tag,
                "{sql}"
            );
            let payload = value
                .column_by_name("Some")
                .unwrap()
                .as_primitive::<arrow::datatypes::UInt32Type>();
            assert_eq!(payload.is_valid(0).then(|| payload.value(0)), some, "{sql}");
            assert_eq!(batch.column(0).null_count(), 0, "{sql}");
        }
        assert!(batch.schema().field(1).metadata().is_empty(), "{sql}");
    }

    let code = runtime(
        scale_info::meta_type::<u32>(),
        0xFE_u32.encode(),
        v14::StorageEntryModifier::Default,
    );
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]);
    let (_directory, store, _, _) = tests::closed(vec![state; 3], Default::default(), None, &[]);
    let mut session = tests::session(&store).await;
    for suffix in ["", " LIMIT 0"] {
        let sql = format!("SELECT block, value FROM Visible.Value VERSION AS OF 4094{suffix}");
        let batch = tests::rows(&mut session, &sql).await;
        assert_eq!(batch.num_rows(), 0);
        let schema = batch.schema();
        let field = schema.field_with_name("value").unwrap();
        assert!(field.metadata().is_empty());
    }
}

fn maps() -> (shukuzo_test_utils::directory::Scratch, Arc<shukuzo_store::Store>) {
    let runtime = tests::code(vec![tests::pallet(
        ("Visible", 8),
        "Physical",
        vec![
            (
                "Map",
                vec![v14::StorageHasher::Twox64Concat, v14::StorageHasher::Blake2_128Concat],
                scale_info::meta_type::<(u32, u16)>(),
                scale_info::meta_type::<Option<u32>>(),
            ),
            (
                "Recursive",
                vec![v14::StorageHasher::Identity],
                scale_info::meta_type::<Tree>(),
                scale_info::meta_type::<Option<u32>>(),
            ),
            (
                "Vector",
                vec![v14::StorageHasher::Identity],
                scale_info::meta_type::<u32>(),
                scale_info::meta_type::<Vec<Option<u32>>>(),
            ),
            (
                "Hash",
                vec![v14::StorageHasher::Blake2_256],
                scale_info::meta_type::<u32>(),
                scale_info::meta_type::<Option<u32>>(),
            ),
        ]
        .into_iter()
        .map(|(name, hashers, key, value)| v14::StorageEntryMetadata {
            name,
            modifier: v14::StorageEntryModifier::Optional,
            ty: v14::StorageEntryType::Map { hashers, key, value },
            default: vec![0xFD, 7],
            docs: Vec::new(),
        })
        .collect(),
    )]);
    let prefix =
        |entry| frame_decode::storage::encode_storage_key_prefix("Physical", entry).to_vec();
    let map = |left: u32, right: u16| {
        [
            prefix("Map"),
            sp_crypto_hashing::twox_64(&left.encode()).to_vec(),
            left.encode(),
            sp_crypto_hashing::blake2_128(&right.encode()).to_vec(),
            right.encode(),
        ]
        .concat()
    };
    let recursive = Tree::Next(Box::new(Tree::Leaf(1)));
    let hash = sp_crypto_hashing::blake2_256(&9_u32.encode());
    let states = (0..3)
        .map(|block| {
            let mut state = BTreeMap::from([
                (well_known_keys::CODE.to_vec(), runtime.clone()),
                (map(1, 2), Some(17_u32).encode()),
                (map(9, 2), None::<u32>.encode()),
                ([prefix("Recursive"), recursive.encode()].concat(), Some(77_u32).encode()),
                ([prefix("Hash"), hash.to_vec()].concat(), Some(19_u32).encode()),
            ]);
            if block < 2 {
                let _ = state.insert(
                    [prefix("Vector"), 1_u32.encode()].concat(),
                    if block == 0 { vec![Some(7_u32), None] } else { Vec::new() }.encode(),
                );
            }
            state
        })
        .collect();
    let (directory, store, _, _document) = tests::closed(states, Default::default(), None, &[]);
    (directory, store)
}

#[tokio::test]
async fn point_keys_follow_the_declared_hashers() {
    let (_directory, store) = maps();
    let session = tests::session(&store).await;
    let state = session.state();
    let catalog =
        state.catalog_list().catalog(&state.config_options().catalog.default_catalog).unwrap();
    let names = catalog.schema("Visible").unwrap();
    let table = names.table("Map").await.unwrap().unwrap();
    let [datafusion::common::Constraint::PrimaryKey(indices)] = &table.constraints().unwrap()[..]
    else {
        panic!("the map has one primary key");
    };
    let fields = table.schema();
    let keys = indices.iter().map(|index| fields.field(*index).name().as_str()).collect::<Vec<_>>();
    assert_eq!(keys, ["key_0", "key_1"]);
}

#[tokio::test]
async fn keyed_reads_keep_whole_values_and_digests() {
    let (_directory, store) = maps();
    let hash = sp_crypto_hashing::blake2_256(&9_u32.encode());
    let recursive = Tree::Next(Box::new(Tree::Leaf(1)));
    let mut session = tests::session(&store).await;
    let result = tests::rows(
        &mut session,
        "SELECT Visible.Map(id, 2, block => at_block) FROM (VALUES
         (0, 9, 4095), (1, 1, 4093), (2, 8, 4094), (3, NULL, 4095), (4, 1, 4093)
         ) AS points(ordinal, id, at_block) ORDER BY ordinal",
    )
    .await;
    let map = result.column(0).as_struct();
    assert_eq!(
        map.column_by_name("tag").unwrap().as_string::<i32>().iter().collect::<Vec<_>>(),
        [Some("None"), Some("Some"), None, None, Some("Some")]
    );
    assert_eq!(
        map.column_by_name("Some")
            .unwrap()
            .as_primitive::<arrow::datatypes::UInt32Type>()
            .iter()
            .collect::<Vec<_>>(),
        [None, Some(17), None, None, Some(17)]
    );
    assert_ne!(session.control().blocks_read(), 0);
    drop(result);
    let result = tests::rows(
        &mut session,
        &format!("SELECT Visible.Hash('0x{}', block => 4095)", hex::encode(hash)),
    )
    .await;
    assert_eq!(
        result
            .column(0)
            .as_struct()
            .column_by_name("Some")
            .unwrap()
            .as_primitive::<arrow::datatypes::UInt32Type>()
            .value(0),
        19
    );
    drop(result);
    let catalogs = session.state().catalog_list();
    let changes = catalogs.catalog("changes").unwrap();
    let entries = changes.schema("Visible").unwrap();
    let history = entries.table("Map").await.unwrap().unwrap();
    assert!(history.constraints().is_none_or(|constraints| constraints.is_empty()));
    let routines = tests::session(&store)
        .await
        .stream(
            "SELECT r.data_type, p.parameter_mode, p.parameter_name, p.data_type
         FROM information_schema.routines r
         JOIN information_schema.parameters p ON p.specific_name = r.routine_name
         WHERE r.routine_name = 'Visible.Map'
         ORDER BY p.parameter_mode, p.ordinal_position",
            Vec::new(),
        )
        .await
        .unwrap();
    let schema = routines.schema();
    let batches = futures::TryStreamExt::try_collect::<Vec<_>>(routines).await.unwrap();
    let routine = arrow::compute::concat_batches(&schema, &batches).unwrap();
    let fields = tests::rows(&mut session, "SELECT value FROM Visible.Map LIMIT 0").await;
    let result =
        datafusion::common::types::NativeType::from(fields.column(0).data_type()).to_string();
    assert_eq!(routine.num_rows(), 3);
    let strings = |index| routine.column(index).as_string::<i32>().iter().collect::<Vec<_>>();
    assert_eq!(strings(0), [Some(result.as_str()); 3]);
    assert_eq!(strings(1), [Some("IN"), Some("IN"), Some("OUT")]);
    assert_eq!(strings(2), [Some("key_0"), Some("key_1"), None]);
    assert_eq!(strings(3), [Some("UInt32"), Some("UInt16"), Some(result.as_str())]);
    for (left, right, expected, present) in
        [(1, 2, Some(17), true), (9, 2, None, true), (1, 3, None, false)]
    {
        let sql = format!(
            "SELECT key_0, key_1, block, value FROM Visible.Map WHERE key_1 = {right} AND key_0 = {left}"
        );
        let batch = tests::rows(&mut session, &sql).await;
        assert_eq!(batch.num_rows(), usize::from(present), "{sql}");
        for root in 0..2 {
            assert!(batch.schema().field(root).metadata().is_empty(), "{sql}");
        }
        assert!(batch.schema().field(3).metadata().is_empty(), "{sql}");
        if present {
            let value = batch.column(3).as_struct();
            let tag = value.column_by_name("tag").unwrap().as_string::<i32>().value(0);
            let payload = value
                .column_by_name("Some")
                .unwrap()
                .as_primitive::<arrow::datatypes::UInt32Type>();
            assert_eq!(tag, if expected.is_some() { "Some" } else { "None" });
            assert_eq!(payload.is_valid(0).then(|| payload.value(0)), expected);
            assert!(batch.column(2).is_valid(0));
        }
    }
    for (block, expected) in [(4093, Some(2)), (4094, Some(0)), (4095, None)] {
        let sql = format!("SELECT value FROM Visible.Vector VERSION AS OF {block} WHERE key_0 = 1");
        let batch = tests::rows(&mut session, &sql).await;
        assert_eq!(batch.num_rows(), usize::from(expected.is_some()));
        if let Some(expected) = expected {
            let value = batch.column(0).as_list::<i32>().value(0);
            assert_eq!(value.len(), expected);
            if expected == 2 {
                assert_eq!(value.null_count(), 1);
                assert_eq!(
                    value.as_primitive::<arrow::datatypes::UInt32Type>().iter().collect::<Vec<_>>(),
                    [Some(7), None]
                );
            }
        }
    }
    let sql =
        format!("SELECT key_0, value FROM Visible.Hash WHERE key_0 = X'{}'", hex::encode(hash));
    let batch = tests::rows(&mut session, &sql).await;
    assert_eq!(batch.column(0).as_fixed_size_binary().value(0), hash);
    assert_eq!(
        batch
            .column(1)
            .as_struct()
            .column_by_name("Some")
            .unwrap()
            .as_primitive::<arrow::datatypes::UInt32Type>()
            .value(0),
        19
    );
    let error = session
        .prepare("SELECT value FROM Visible.Hash WHERE key_0 = 9", Vec::new())
        .await
        .map(|(plan, _)| plan)
        .unwrap_err();
    assert!(error.to_string().contains("Blake2_256 digest"), "{error}");

    for (suffix, present) in
        [(recursive.encode(), true), (Tree::Next(Box::new(Tree::Leaf(2))).encode(), false)]
    {
        let key = ScalarValue::Binary(Some(suffix));
        let plan = session
            .prepare("SELECT value FROM Visible.Recursive WHERE key_0 = $1", vec![key.into()])
            .await
            .map(|(plan, _)| plan)
            .unwrap();
        let batches = datafusion::dataframe::DataFrame::new(session.state().clone(), plan)
            .collect()
            .await
            .unwrap();
        assert_eq!(
            batches.iter().map(arrow::array::RecordBatch::num_rows).sum::<usize>(),
            usize::from(present)
        );
        if present {
            assert_eq!(
                batches[0]
                    .column(0)
                    .as_struct()
                    .column_by_name("Some")
                    .unwrap()
                    .as_primitive::<arrow::datatypes::UInt32Type>()
                    .value(0),
                77
            );
        }
    }
}

async fn refused(session: &crate::session::Session, sql: &str) -> String {
    let error = async {
        let (plan, _statement) = session.prepare(sql, Vec::new()).await?;
        datafusion::dataframe::DataFrame::new(session.state().clone(), plan).collect().await
    }
    .await
    .unwrap_err();
    crate::error::wording(&error).to_string()
}

/// `Visible.Value` as 42 in the first block's runtime, "hi" in the last two, and `middle` between.
fn changed<const N: usize>(
    middle: [Vec<v14::PalletMetadata>; N],
) -> (shukuzo_test_utils::directory::Scratch, Arc<shukuzo_store::Store>) {
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Value").to_vec();
    let state = |pallets, value: Vec<u8>| {
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), tests::code(pallets)),
            (key.clone(), value),
        ])
    };
    let text =
        || state(vec![tables::pallet("Visible", scale_info::meta_type::<String>())], "hi".encode());
    let number = vec![tables::pallet("Visible", scale_info::meta_type::<u32>())];
    let mut states = vec![state(number, 42_u32.encode())];
    states.extend(middle.map(|pallets| state(pallets, 42_u32.encode())));
    states.extend([text(), text()]);
    let (directory, store, headers, mut authority, _) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
    (directory, store)
}

#[tokio::test]
async fn earlier_entry_calls_refuse_the_same_change_as_the_table() {
    let (_directory, store) = changed([]);
    let session = tests::session(&store).await;
    let table =
        refused(&session, "SELECT value FROM changes.Visible.Value WHERE block BETWEEN 0 AND 2")
            .await;
    for sql in [
        "SELECT Visible.Value(block => block) FROM blocks WHERE block = 0",
        "WITH t AS (SELECT 0 AS b) SELECT Visible.Value(block => b) FROM t",
    ] {
        let report = refused(&session, sql).await;
        assert!(report.contains("at block 2"), "{report}");
        let change = report.strip_prefix("cannot read Visible.Value.").unwrap();
        assert_eq!(table, format!("cannot read changes.Visible.Value.{change}"));
    }
}

#[tokio::test]
async fn a_constant_block_types_an_entry_call_by_its_own_declaration() {
    // The entry is absent at block 2 and text from block 3.
    let (_directory, store) = changed([Vec::new()]);
    let mut session = tests::session(&store).await;
    let (number, text) = (DataType::UInt32, DataType::Utf8);
    for (sql, ty, value) in [
        ("SELECT Visible.Value(block => 0)", &number, "42"),
        (r#"SELECT "Visible.Value"(2 - 1)"#, &number, "42"),
        ("SELECT Visible.Value(block => CAST('0' AS BIGINT))", &number, "42"),
        (
            "SELECT Visible.Value(block => 0) FROM blocks GROUP BY Visible.Value(block => 0)",
            &number,
            "42",
        ),
        ("SELECT Visible.Value(block => 3)", &text, "hi"),
        ("SELECT Visible.Value(block => 2)", &text, ""),
        ("SELECT Visible.Value(block => NULL)", &text, ""),
        ("SELECT CASE WHEN false THEN Visible.Value(block => 1 / 0) END", &text, ""),
    ] {
        let rows = tests::rows(&mut session, sql).await;
        assert_eq!(rows.schema().field(0).data_type(), ty, "{sql}");
        assert_eq!(rows.num_rows(), 1, "{sql}");
        let shown = arrow::util::display::array_value_to_string(rows.column(0), 0).unwrap();
        assert_eq!(shown, value, "{sql}");
    }
    let past = refused(&session, "SELECT Visible.Value(block => 4)").await;
    assert_eq!(past, "Visible.Value VERSION AS OF 4: this session reads up to block 3.");
}

#[tokio::test]
async fn a_parameter_block_types_an_entry_call_once_it_is_bound() {
    let (_directory, store) = changed([]);
    let head = crate::session::tests::Head::new(store);
    let session = |at| head.session(at).unwrap().unwrap();
    let sql = "SELECT Visible.Value(block => $1)";
    for (block, ty) in [(0, DataType::UInt32), (2, DataType::Utf8)] {
        let bound = vec![ScalarValue::Int64(Some(block)).into()];
        let schema = session(None).schema(sql, bound).await.unwrap();
        assert_eq!(schema.field(0).data_type(), &ty);
    }
    assert!(session(None).schemas(sql, None).await.unwrap().is_none());
    let unchanged = session(Some(&BlockId::Number(1))).schemas(sql, None).await.unwrap();
    assert_eq!(unchanged.unwrap().0.field(0).data_type(), &DataType::UInt32);
    let missing = refused(&session(None), sql).await;
    assert!(missing.contains("No value found for placeholder"), "{missing}");
}

#[tokio::test]
async fn a_null_key_cannot_hide_an_unavailable_block() {
    let (_directory, store) = maps();
    store.record_first_kept_test(4095).unwrap();
    let mut session = tests::session(&store).await;
    let kept = tests::rows(&mut session, "SELECT Visible.Map(NULL, 2, block => 4095)").await;
    assert!(kept.column(0).is_null(0));
    let missing = refused(&session, "SELECT Visible.Map(1, 2, block => 4094)").await;
    assert_eq!(missing, "point: no history is kept at block 4094");
    for sql in [
        "SELECT Visible.Map(NULL, 2, block => 4094)",
        "SELECT Visible.Map(k, 2, block => b) FROM (VALUES (1, 4095), (NULL, 4094)) AS t(k, b)",
    ] {
        assert_eq!(refused(&session, sql).await, missing, "{sql}");
    }
    for left in ["NULL", "1"] {
        let sql = format!("SELECT Visible.Map({left}, 2, block => 4096)");
        assert_eq!(
            refused(&session, &sql).await,
            "Visible.Map VERSION AS OF 4096: this session reads up to block 4095."
        );
    }
}

#[tokio::test]
async fn integral_decimal_keys_match_the_table() {
    let (_directory, store) = maps();
    let mut session = tests::session(&store).await;
    let calls = tests::rows(
        &mut session,
        "SELECT Visible.Map(CAST(1 AS DECIMAL(20,0)), 2),
            Visible.Map(CAST(2 AS BIGINT UNSIGNED) - CAST(1 AS BIGINT UNSIGNED), 2)",
    )
    .await;
    let table = tests::rows(
        &mut session,
        "SELECT value FROM Visible.Map WHERE key_0 = CAST(1 AS DECIMAL(20,0)) AND key_1 = 2",
    )
    .await;
    assert_eq!(table.num_rows(), 1);
    for call in calls.columns() {
        assert_eq!(call.null_count(), 0);
        assert_eq!(call.as_ref(), table.column(0).as_ref());
    }
    let error = refused(&session, "SELECT Visible.Map(CAST(0.1 AS DECIMAL(20,1)), 2)").await;
    assert!(error.contains("argument cannot convert"), "{error}");
}

#[tokio::test]
async fn keys_compare_with_values_of_other_types() {
    let (_directory, store) = maps();
    let mut session = tests::session(&store).await;
    let changes = "changes.Visible.Vector WHERE block BETWEEN 4094 AND 4095";
    for (relation, written) in [("Visible.Map WHERE key_1 = 2", 1), (changes, 2)] {
        let rows = |filter| format!("SELECT value FROM {relation} AND {filter}");
        let read = tests::rows(&mut session, &rows("key_0 = 1")).await;
        assert_eq!(read.num_rows(), written);
        for filter in [
            "key_0 = 1.0",
            "key_0 = CAST(1 AS DOUBLE)",
            "CAST(key_0 AS TEXT) = '1'",
            "CAST(CAST(key_0 AS DOUBLE) AS BIGINT) = 1",
        ] {
            assert_eq!(tests::rows(&mut session, &rows(filter)).await, read, "{filter}");
        }
        assert_eq!(tests::rows(&mut session, &rows("key_0 = 1.5")).await.num_rows(), 0);
    }
}

fn default_map(
    key: scale_info::MetaType,
) -> (shukuzo_test_utils::directory::Scratch, Arc<shukuzo_store::Store>) {
    let mut pallet = tables::pallet("Visible", scale_info::meta_type::<u32>());
    let entry = &mut pallet.storage.as_mut().unwrap().entries[0];
    entry.name = "DefaultMap";
    entry.ty = v14::StorageEntryType::Map {
        hashers: vec![v14::StorageHasher::Identity],
        key,
        value: scale_info::meta_type::<u32>(),
    };
    entry.modifier = v14::StorageEntryModifier::Default;
    entry.default = 42_u32.encode();
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), tests::code(vec![pallet]))]);
    let (directory, store, _, _, _) =
        runtimes::setup(&[state], serde_json::json!({}), serde_json::json!({}), 0);
    (directory, store)
}

#[tokio::test]
async fn scalar_entry_keys_span_request_frames() {
    let (_directory, store) = default_map(scale_info::meta_type::<Vec<u8>>());
    let mut session = tests::session(&store).await;
    let key = "01".repeat(crate::boundary::MAX_REQUEST_BYTES / 8192);
    let sql = format!(
        "SELECT Visible.DefaultMap(X'{key}', block => CASE WHEN id = 1 THEN NULL ELSE 0 END)
         FROM generate_series(1, 8192) AS t(id)"
    );
    let rows = tests::rows(&mut session, &sql).await;
    let values = rows.column(0).as_primitive::<arrow::datatypes::UInt32Type>();
    assert_eq!(rows.num_rows(), 8192);
    assert_eq!(values.null_count(), 1);
    assert!(values.iter().flatten().all(|value| value == 42));
}

#[tokio::test]
async fn null_selects_the_none_key() {
    for (key, expected) in
        [(scale_info::meta_type::<Option<u32>>(), Some(42)), (scale_info::meta_type::<u32>(), None)]
    {
        let (_directory, store) = default_map(key);
        let mut session = tests::session(&store).await;
        let rows = tests::rows(&mut session, "SELECT Visible.DefaultMap(NULL)").await;
        assert_eq!(
            ScalarValue::try_from_array(rows.column(0), 0).unwrap(),
            ScalarValue::UInt32(expected)
        );
    }
}

#[tokio::test]
async fn entry_arguments_must_fit_the_declared_key() {
    let (_directory, store) = default_map(scale_info::meta_type::<u16>());
    let mut session = tests::session(&store).await;
    let table =
        tests::rows(&mut session, "SELECT value FROM Visible.DefaultMap WHERE key_0 = -1").await;
    assert_eq!(table.num_rows(), 0);
    for number in [-1, 70000] {
        let key = ColumnarValue::Scalar(ScalarValue::Int64(Some(number)));
        let expected = key.cast_to(&DataType::UInt16, None).unwrap_err();
        let sql = format!("SELECT Visible.DefaultMap({number}, block => 0)");
        assert_eq!(refused(&session, &sql).await, crate::error::wording(&expected).to_string());
    }
    let calls = tests::rows(
        &mut session,
        "SELECT Visible.DefaultMap(k, block => 0)
        FROM (VALUES (7), (NULL)) AS keys(k) ORDER BY k NULLS LAST",
    )
    .await;
    assert_eq!(
        calls.column(0).as_primitive::<arrow::datatypes::UInt32Type>().iter().collect::<Vec<_>>(),
        [Some(42), None]
    );
}

#[tokio::test]
async fn digest_columns_use_the_pool_before_conversion() {
    let (_directory, store) = maps();
    let session = tests::session(&store).await;
    let digest = format!("0x{}", hex::encode([0_u8; 32]));
    let input = ColumnarValue::Array(Arc::new(arrow::array::StringArray::from_iter_values(
        core::iter::repeat_n(digest.as_str(), 8192),
    )));
    let name = datafusion::common::TableReference::partial("Visible", "Hash");
    let history =
        crate::storage::Declared::load(tests::statement(&session).client, &name, 4095).unwrap();
    let (_, own) = history.point(&name, 4095, &mut Default::default()).unwrap();
    let pool = Arc::new(shukuzo_core::memory::Budget::try_new(64 << 10).unwrap());
    let mut charge = pool.charge(0).unwrap();
    let result = crate::storage::KeyPart::bind(
        &own,
        0,
        own.hashers()[0],
        &input,
        crate::storage::KeyUse::Argument,
        &mut charge,
    );
    assert!(
        result.is_err(),
        "8192 digests fit without admission, {} bytes reserved",
        charge.bytes()
    );
}

#[tokio::test]
async fn unsigned_keys_reject_values_outside_the_wire_range() {
    let (_directory, store) = default_map(scale_info::meta_type::<u128>());
    let session = tests::session(&store).await;
    for key in [
        "-1",
        "CAST(-1 AS DECIMAL(39,0))",
        "CAST('340282366920938463463374607431768211456' AS DECIMAL(39,0))",
    ] {
        let error =
            refused(&session, &format!("SELECT Visible.DefaultMap({key}, block => 0)")).await;
        assert!(error.contains("argument key_0 cannot be encoded as Decimal256"), "{error}");
    }
}

#[tokio::test]
async fn a_struct_key_names_the_declared_type_on_failure() {
    let (_directory, store) = default_map(scale_info::meta_type::<(u16, u32)>());
    let session = tests::session(&store).await;
    let text =
        refused(&session, "SELECT Visible.DefaultMap(named_struct('_0', -1, '_1', 2), block => 0)")
            .await;
    assert!(
        text.contains("argument key_0 cannot be encoded as Struct")
            && text.contains("UInt16")
            && text.contains("UInt32"),
        "{text}"
    );
}

#[tokio::test]
async fn binary_keys_reserve_offsets_and_copied_values() {
    let (_directory, store) = default_map(scale_info::meta_type::<Vec<u8>>());
    let name = datafusion::common::TableReference::partial("Visible", "DefaultMap");
    let history = crate::storage::Declared::load(
        crate::boundary::tests::connect(store.read_view(), store.authority_set().head().unwrap())
            .unwrap(),
        &name,
        0,
    )
    .unwrap();
    let (_, own) = history.point(&name, 0, &mut Default::default()).unwrap();
    let input =
        arrow::array::FixedSizeBinaryArray::try_from_iter(core::iter::repeat_n([1_u8; 32], 8192))
            .unwrap();
    let bind = |array: ArrayRef, limit| {
        let pool = Arc::new(shukuzo_core::memory::Budget::try_new(limit).unwrap());
        let mut charge = pool.charge(0).unwrap();
        let result = crate::storage::KeyPart::bind(
            &own,
            0,
            own.hashers()[0],
            &ColumnarValue::Array(array),
            crate::storage::KeyUse::Argument,
            &mut charge,
        );
        (result.is_ok(), charge.bytes())
    };
    let full: ArrayRef = Arc::new(input);
    let (fits, held) = bind(Arc::clone(&full), 256 << 10);
    assert!(!fits, "8192 fixed keys fit with {held} bytes reserved");
    let offsets = 8193 * size_of::<i32>() + 1024;
    assert_eq!(bind(full, 512 << 10), (true, offsets + 8192 * 32));
    let some = arrow::array::FixedSizeBinaryArray::try_from_sparse_iter_with_size(
        (0..8192).map(|row| (row % 2 == 0).then_some([1_u8; 32])),
        32,
    )
    .unwrap();
    assert_eq!(bind(Arc::new(some), 512 << 10), (true, offsets + 4096 * 32));
    let short =
        arrow::array::FixedSizeBinaryArray::try_from_iter(core::iter::repeat_n([1_u8; 12], 8192))
            .unwrap();
    assert_eq!(bind(Arc::new(short), 256 << 10), (true, offsets + 8192 * 12));
}
