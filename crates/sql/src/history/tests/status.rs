use crate::history::tests;
use crate::history::tests::runtimes::{append, setup_keeping};
use crate::session::{Head, Session};
use arrow::array::{AsArray as _, RecordBatch, RecordBatchReader};
use arrow::datatypes::{Int64Type, UInt32Type};
use datafusion::common::ParamValues;
use frame_decode::storage::encode_storage_key_prefix;
use frame_metadata::{RuntimeMetadataPrefixed, v14};
use parity_scale_codec::Encode as _;
use scale_info::meta_type;
use serde_json::Value;
use shukuzo_test_support::runtime::metadata_code;

use core::num::NonZeroU32;
use shukuzo_core::merkle::Entry;
use shukuzo_store::Store;
use shukuzo_store::file::{self, Kind};
use shukuzo_store::finality::Finalized;
use shukuzo_store::pruning::Pruning;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::well_known_keys::CODE;
use std::collections::BTreeMap;
use std::sync::Arc;

fn status(batch: &RecordBatch) -> Value {
    serde_json::from_str(batch.schema().metadata().get("shukuzo.status").unwrap()).unwrap()
}

/// The runtime declaring one `Ledger.Count` value, at `spec_version`.
fn ledger(spec_version: u32) -> Vec<u8> {
    let metadata: RuntimeMetadataPrefixed =
        shukuzo_test_support::runtime::pallets_metadata(vec![v14::PalletMetadata {
            name: "Ledger",
            storage: Some(v14::PalletStorageMetadata {
                prefix: "Values",
                entries: vec![v14::StorageEntryMetadata {
                    name: "Count",
                    modifier: v14::StorageEntryModifier::Default,
                    ty: v14::StorageEntryType::Plain(meta_type::<u32>()),
                    default: 0_u32.encode(),
                    docs: Vec::new(),
                }],
            }),
            calls: None,
            event: None,
            constants: Vec::new(),
            error: None,
            index: 7,
        }]);
    metadata_code(spec_version, 1, metadata)
}

/// Executes `sql` in a session bounded at `head`.
async fn execute(
    store: &Arc<Store>,
    head: &Finalized,
    sql: &str,
) -> Box<dyn RecordBatchReader + Send> {
    Session::new(&Head::new(Arc::clone(store)), head.clone(), 64 << 20)
        .await
        .unwrap()
        .execute(sql, ParamValues::List(Vec::new()))
        .await
        .unwrap()
}

/// Drains a blocking result reader off the runtime's worker threads.
async fn drain(reader: Box<dyn RecordBatchReader + Send>) -> Vec<RecordBatch> {
    tokio::task::spawn_blocking(move || reader.collect::<Result<Vec<_>, _>>())
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn result_status_pinned() {
    let old = ledger(1);
    let new = ledger(2);
    let old_hash = format!("{:x}", BlakeTwo256::hash(&old));
    let new_hash = format!("{:x}", BlakeTwo256::hash(&new));
    let key = encode_storage_key_prefix("Values", "Count");
    let entry = Entry::Main(Entry::of(&key).into_owned());
    let before = BTreeMap::from([(CODE.to_vec(), old.clone()), (key.to_vec(), 13_u32.encode())]);
    let middle = BTreeMap::from([(CODE.to_vec(), new.clone()), (key.to_vec(), 14_u32.encode())]);
    let after = BTreeMap::from([(CODE.to_vec(), new), (key.to_vec(), 15_u32.encode())]);
    let states = [before, middle, after.clone(), after];
    let (directory, store, headers, mut authority, document) = setup_keeping(
        &states,
        serde_json::json!({}),
        serde_json::json!({}),
        4093,
        Pruning {
            states: Some(NonZeroU32::new(3).unwrap()),
            blocks: Some(NonZeroU32::new(3).unwrap()),
        },
    );
    let genesis_hash = format!("{:x}", store.chain().genesis().hash());
    assert_eq!(tests::close(&store), Some(4093..=4093));
    for index in 1..3 {
        append(&store, &mut authority, &headers[index], &states[index - 1], &states[index]);
    }
    assert_eq!(tests::close(&store), Some(4094..=4095));
    let head = authority.head().unwrap().clone();
    let mut range_status = None;
    for (sql, rows) in [
        ("SELECT value FROM \"Ledger\".\"Count\" VERSION AS OF 4094", 1),
        ("SELECT value FROM table_changes('Ledger.Count', 4094, 4095) ORDER BY block", 2),
        ("SELECT count(*) AS count FROM table_changes('Ledger.Count', 4094, 4095)", 1),
    ] {
        let reader = execute(&store, &head, sql).await;
        let expected_schema = reader.schema();
        let batches = drain(reader).await;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), rows);
        for batch in &batches {
            assert_eq!(batch.schema(), expected_schema);
        }
        let value = status(&batches[0]);
        assert_eq!(value["genesis_hash"], genesis_hash);
        assert_eq!(value["head"]["number"], 4095);
        assert_eq!(value["head"]["tables_code_hash"], new_hash);
        assert_eq!(value["head"]["hash"], format!("{:x}", head.hash()));
        assert_eq!(value["binding_hash"], format!("{:x}", store.chain().identity(4095).1));
        assert!(!value.as_object().unwrap().contains_key("chain_specification_hash"));
        assert_eq!(value["finality"]["route"], "grandpa");
        assert_eq!(
            value["finality"]["hard_forks_hash"],
            format!("{:x}", store.chain().hard_forks())
        );
        let inputs = value["inputs"].as_array().unwrap();
        assert_eq!(inputs.len(), 1, "{value:#}");
        let input = &inputs[0];
        assert_eq!(input["requested_entries"], serde_json::json!([hex::encode(entry.encode())]));
        assert!(!input.as_object().unwrap().contains_key("availability"));
        // reason: ranges stand for their blocks; the head hash fixes each covered header.
        assert!(!input.as_object().unwrap().contains_key("blocks"));
        if sql.contains("VERSION AS OF") {
            assert_eq!(batches[0].column(0).as_primitive::<UInt32Type>().value(0), 14);
            assert_eq!(input["from_block"], 4094);
            assert_eq!(input["to_block"], 4095);
            assert_eq!(
                input["state_code"],
                serde_json::json!([
                    {"from_block":4094,"to_block":4095,"hash":new_hash,"spec_version":2,"substitute_from_block":null},
                ])
            );
            assert_eq!(
                input["execution_code"],
                serde_json::json!([
                    {"from_block":4094,"to_block":4095,"hash":old_hash,"spec_version":1,"substitute_from_block":null},
                ])
            );
        } else {
            assert_eq!(input["from_block"], 4094);
            assert_eq!(input["to_block"], 4096);
            assert_eq!(
                input["state_code"],
                serde_json::json!([
                    {"from_block":4094,"to_block":4096,"hash":new_hash,"spec_version":2,"substitute_from_block":null},
                ])
            );
            assert_eq!(
                input["execution_code"],
                serde_json::json!([
                    {"from_block":4094,"to_block":4095,"hash":old_hash,"spec_version":1,"substitute_from_block":null},
                    {"from_block":4095,"to_block":4096,"hash":new_hash,"spec_version":2,"substitute_from_block":null},
                ])
            );
            if sql.contains("count(*)") {
                assert_eq!(batches[0].column(0).as_primitive::<Int64Type>().value(0), 2);
                assert_eq!(Some(value), range_status);
            } else {
                range_status = Some(value);
            }
        }
    }
    let parent = head.parent(headers[1].clone()).unwrap();
    let reader = execute(&store, &parent, "SELECT value FROM \"Ledger\".\"Count\"").await;
    let batches = drain(reader).await;
    assert_eq!(status(&batches[0])["head"]["number"], 4094);
    // reason: the head's tables use the code that executed 4094, written at 4093.
    assert_eq!(status(&batches[0])["head"]["tables_code_hash"], old_hash);
    assert_eq!(batches[0].column(0).as_primitive::<UInt32Type>().value(0), 14);
    assert_eq!(store.head().unwrap().0, 4095);

    let (_directory, complete) = tests::genesis_store(1);
    let complete_head = complete.authority_set().head().unwrap().clone();
    let raw_reader =
        Box::pin(execute(&complete, &complete_head, "SELECT count(*) FROM state")).await;
    let raw_batches = drain(raw_reader).await;
    let input = &status(&raw_batches[0])["inputs"][0];
    assert_eq!(input["from_block"], 0_u64);
    assert_eq!(input["to_block"], 3_u64);
    assert!(!input.as_object().unwrap().contains_key("availability"));

    for suffix in ["LIMIT 0", "WHERE false"] {
        let sql = format!("SELECT value FROM \"Ledger\".\"Count\" VERSION AS OF 4094 {suffix}");
        let reader = execute(&store, &head, &sql).await;
        let value: Value =
            serde_json::from_str(reader.schema().metadata().get("shukuzo.status").unwrap())
                .unwrap();
        assert_eq!(value["genesis_hash"], genesis_hash);
        assert_eq!(value["inputs"][0]["from_block"], 4094);
        let batches = drain(reader).await;
        assert!(batches.iter().all(|batch| batch.num_rows() == 0));
    }
    let mut session =
        Session::new(&Head::new(Arc::clone(&store)), head.clone(), 64 << 20).await.unwrap();
    session.state_mut().config_mut().options_mut().execution.target_partitions = 1;
    let reader = session
        .execute(
            "SELECT i, 1 / (10000 - i) FROM generate_series(1, 20000) AS g(i)",
            ParamValues::List(Vec::new()),
        )
        .await
        .unwrap();
    tokio::task::spawn_blocking(move || {
        let mut reader = reader;
        let first = reader.next().unwrap().unwrap();
        assert!(first.num_rows() > 0);
        assert!(first.schema().metadata().contains_key("shukuzo.status"));
        let error = loop {
            match reader.next() {
                Some(Err(error)) => break error,
                Some(Ok(_)) => {}
                None => panic!("expected division by zero"),
            }
        };
        assert!(error.to_string().to_lowercase().contains("zero"), "{error}");
    })
    .await
    .unwrap();

    let reader = execute(&store, &head, "SELECT value FROM \"Ledger\".\"Count\" VERSION AS OF 4094 UNION ALL SELECT value FROM \"Ledger\".\"Count\" VERSION AS OF 4095").await;
    let description: Value =
        serde_json::from_str(reader.schema().metadata().get("shukuzo.status").unwrap()).unwrap();
    assert_eq!(
        description["inputs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|input| input["from_block"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        vec![4094, 4095]
    );
    let batches = drain(reader).await;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    assert!(batches.iter().all(|batch| status(batch) == description));
    for sql in [
        "SELECT h.value FROM blocks b JOIN table_changes('Ledger.Count', 4094, 4095) h ON b.number = h.block WHERE b.number BETWEEN 4094 AND 4095",
        "SELECT value FROM table_changes('Ledger.Count', 4094, 4095) WHERE block BETWEEN 4094 AND 4095",
        "SELECT number FROM blocks WHERE number BETWEEN 4094 AND 4095",
    ] {
        let session =
            Session::new(&Head::new(Arc::clone(&store)), head.clone(), 64 << 20).await.unwrap();
        let plan = session
            .prepare(sql, ParamValues::List(Vec::new()), false)
            .await
            .map(|(plan, _)| plan)
            .unwrap();
        let physical = session.state().create_physical_plan(&plan).await.unwrap();
        let shown =
            datafusion::physical_plan::displayable(physical.as_ref()).indent(true).to_string();
        assert!(!shown.contains("CAST("), "{sql}\n{shown}");
    }

    let missing =
        store.pin(&Kind::Storage(file::Storage::Changes(entry.clone())), 4093).unwrap().file();
    let path = directory.path().join(missing.name());
    let hidden = directory.path().join("query-independent-file");
    std::fs::rename(&path, &hidden).unwrap();
    for sql in ["SELECT 1", "SELECT number FROM blocks WHERE number = 4095"] {
        let reader = execute(&store, &head, sql).await;
        let batches = drain(reader).await;
        let description = status(&batches[0]);
        assert_eq!(description["head"]["number"], 4095);
        assert_eq!(description["head"]["tables_code_hash"], new_hash);
        if sql == "SELECT 1" {
            assert_eq!(description["inputs"], serde_json::json!([]));
        } else {
            let batch = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
            assert_eq!(batch.column(0).as_primitive::<UInt32Type>().values(), &[4095]);
            let inputs = description["inputs"].as_array().unwrap();
            assert_eq!(inputs.len(), 1);
            assert_eq!(inputs[0]["requested_entries"], serde_json::json!([]));
        }
    }
    let reader = execute(
        &store,
        &head,
        "SELECT table_name FROM information_schema.tables WHERE table_schema = 'Ledger'",
    )
    .await;
    let batches = drain(reader).await;
    assert!(batches.iter().map(RecordBatch::num_rows).sum::<usize>() > 0);
    assert_eq!(status(&batches[0])["inputs"], serde_json::json!([]));
    assert_eq!(status(&batches[0])["head"]["tables_code_hash"], new_hash);
    std::fs::rename(hidden, path).unwrap();
    let file =
        store.pin(&Kind::Storage(file::Storage::Changes(entry.clone())), 4093).unwrap().file();
    drop(store);
    let store = tests::reopen(directory.path(), &document);
    let reader = execute(
        &store,
        &head,
        "SELECT value FROM table_changes('Ledger.Count', 4094, 4095) ORDER BY block",
    )
    .await;
    let captured = reader.schema();
    append(&store, &mut authority, &headers[3], &states[2], &states[3]);
    assert_eq!(store.head().unwrap().0, 4096);
    let value: Value =
        serde_json::from_str(captured.metadata().get("shukuzo.status").unwrap()).unwrap();
    assert_eq!(value["head"]["number"], 4095);
    let _ = store.prune().unwrap();
    assert!(directory.path().join(file.name()).exists());
    let batches = drain(reader).await;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    assert!(batches.iter().all(|batch| batch.schema() == captured));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn result_status_is_constant_size() {
    let code = ledger(1);
    let key = encode_storage_key_prefix("Values", "Count");
    let states: Vec<_> = (0..4_u32)
        .map(|value| {
            BTreeMap::from([(CODE.to_vec(), code.clone()), (key.to_vec(), value.encode())])
        })
        .collect();
    let (_directory, store, headers, mut authority, _document) = setup_keeping(
        &states,
        serde_json::json!({}),
        serde_json::json!({}),
        4093,
        Pruning::default(),
    );
    assert_eq!(tests::close(&store), Some(4093..=4093));
    tests::runtimes::append_remaining(&store, &mut authority, &headers, &states);
    let head = authority.head().unwrap().clone();
    let mut sizes = Vec::new();
    for sql in [
        "SELECT value FROM \"Ledger\".\"Count\" VERSION AS OF 4096",
        "SELECT value FROM table_changes('Ledger.Count', 4094)",
    ] {
        let reader = execute(&store, &head, sql).await;
        let status = reader.schema().metadata()["shukuzo.status"].clone();
        let value: Value = serde_json::from_str(&status).unwrap();
        let input = &value["inputs"][0];
        assert_eq!(input["to_block"], 4097, "{sql}");
        assert_eq!(input["state_code"].as_array().unwrap().len(), 1, "{sql}");
        sizes.push(status.len());
    }
    // reason: ranges stand for their blocks, so one block and four blocks state equal-width facts.
    assert_eq!(sizes[0], sizes[1], "{sizes:?}");
    assert!(sizes[0] < 1024, "{sizes:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prepared_status_follows_native_view_sources() {
    let (_directory, store) = tests::genesis_store(2);
    let session = tests::session(&store, 64 << 20).await;
    for (sql, count) in [
        ("WITH unused AS (SELECT * FROM blocks) SELECT 1", 0),
        ("SELECT number FROM blocks LIMIT 0", 1),
        ("SELECT b.number FROM blocks b CROSS JOIN blocks c LIMIT 0", 1),
        (
            "WITH used AS (SELECT number FROM blocks) SELECT a.number FROM used a CROSS JOIN used b LIMIT 0",
            1,
        ),
        ("WITH unused AS (SELECT * FROM state) SELECT number FROM blocks LIMIT 0", 1),
    ] {
        let (plan, statement) =
            session.prepare(sql, ParamValues::List(Vec::new()), false).await.unwrap();
        assert!(!statement.inputs.lock().is_empty(), "{sql}");
        let inputs = crate::status::read(&statement, &plan).await.unwrap();
        assert_eq!(inputs.len(), count, "{sql}: {inputs:?}");
        for input in inputs {
            assert_eq!(input["requested_entries"], serde_json::json!([]), "{sql}");
            assert_eq!(input["from_block"], 0, "{sql}");
            assert_eq!(input["to_block"], u64::from(session.head().header().number) + 1, "{sql}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn empty_history_preserves_status_inputs() {
    let code = ledger(1);
    let code_hash = format!("{:x}", BlakeTwo256::hash(&code));
    let state = BTreeMap::from([(CODE.to_vec(), code)]);
    let (_directory, store, _, _document) =
        tests::closed(vec![state; 3], Default::default(), None, true, &[], &[]);
    let head = store.authority_set().head().unwrap().clone();
    let key = encode_storage_key_prefix("Values", "Count");
    let entry = Entry::Main(Entry::of(&key).into_owned());
    let session = tests::session(&store, 64 << 20).await;
    let (_, statement) = session
        .prepare(
            "SELECT * FROM table_changes('Ledger.Count', 4094, 4095)",
            ParamValues::List(Vec::new()),
            false,
        )
        .await
        .unwrap();
    let selected =
        crate::history::sources(&statement.captured(), &entry, 4093..=4095, 4093).unwrap();
    assert!(selected.files.is_empty());
    assert!(selected.open.is_none());
    let expected = serde_json::json!({
        "from_block": 4094,
        "to_block": 4096,
        "requested_entries": [hex::encode(entry.encode())],
        "state_code": [{"from_block":4094,"to_block":4096,"hash":code_hash,"spec_version":1,"substitute_from_block":null}],
        "execution_code": [{"from_block":4094,"to_block":4096,"hash":code_hash,"spec_version":1,"substitute_from_block":null}],
    });
    for (sql, count, history, rows) in [
        ("SELECT * FROM table_changes('Ledger.Count', 4094, 4095)", 1, true, 0),
        ("SELECT * FROM table_changes('Ledger.Count', 4094, 4095) LIMIT 0", 1, true, 0),
        ("SELECT count(*) FROM table_changes('Ledger.Count', 4094, 4095)", 1, true, 1),
        (
            "WITH used AS (SELECT * FROM table_changes('Ledger.Count', 4094, 4095)) SELECT a.block FROM used a CROSS JOIN used b",
            1,
            true,
            0,
        ),
        (
            "SELECT h.block FROM table_changes('Ledger.Count', 4094, 4095) h CROSS JOIN blocks b WHERE b.number BETWEEN 4094 AND 4095",
            2,
            true,
            0,
        ),
        (
            "WITH unused AS (SELECT * FROM table_changes('Ledger.Count', 4094, 4095)) SELECT 1",
            0,
            false,
            1,
        ),
        (
            "WITH unused AS (SELECT * FROM table_changes('Ledger.Count', 4094, 4095)) SELECT number FROM blocks WHERE number=4095 LIMIT 0",
            1,
            false,
            0,
        ),
    ] {
        let reader = execute(&store, &head, sql).await;
        let description: Value =
            serde_json::from_str(&reader.schema().metadata()["shukuzo.status"]).unwrap();
        let inputs = description["inputs"].as_array().unwrap();
        assert_eq!(inputs.len(), count, "{sql}: {inputs:?}");
        let selected: Vec<_> = inputs
            .iter()
            .filter(|input| input["requested_entries"] == expected["requested_entries"])
            .collect();
        assert_eq!(selected.len(), usize::from(history), "{sql}: {inputs:?}");
        if history {
            assert_eq!(selected[0], &expected, "{sql}");
        }
        let batches = drain(reader).await;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), rows, "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn result_status_preserves_substitutes_and_the_execution_parent() {
    let old = ledger(1);
    let mut substitute = old.clone();
    substitute.extend([0, 2, 1, b'x']);
    let old_hash = format!("{:x}", BlakeTwo256::hash(&old));
    let substitute_hash = format!("{:x}", BlakeTwo256::hash(&substitute));
    assert_ne!(old_hash, substitute_hash);
    let key = encode_storage_key_prefix("Values", "Count");
    let states: Vec<_> = (10..14_u32)
        .map(|value| BTreeMap::from([(CODE.to_vec(), old.clone()), (key.to_vec(), value.encode())]))
        .collect();
    let (_directory, store, headers, mut authority, _document) = setup_keeping(
        &states,
        serde_json::json!({"12": format!("0x{}", hex::encode(substitute))}),
        serde_json::json!({}),
        10,
        Pruning::default(),
    );
    tests::runtimes::append_remaining(&store, &mut authority, &headers, &states);
    let head = authority.head().unwrap().clone();
    let run = |from: u32, to: u32, substituted: bool| {
        serde_json::json!({
            "from_block": from,
            "to_block": to,
            "hash": if substituted { &substitute_hash } else { &old_hash },
            "spec_version": 1,
            "substitute_from_block": substituted.then_some(12),
        })
    };
    for (point, state_substitute, execution_substitute) in
        [(11, false, false), (12, true, false), (13, true, true)]
    {
        let sql = format!("SELECT value FROM \"Ledger\".\"Count\" VERSION AS OF {point}");
        let batches = drain(execute(&store, &head, &sql).await).await;
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        let value = status(&batches[0]);
        let inputs = value["inputs"].as_array().unwrap();
        assert_eq!(inputs.len(), 1);
        assert_eq!(
            inputs[0]["state_code"],
            serde_json::json!([run(point, point + 1, state_substitute)])
        );
        assert_eq!(
            inputs[0]["execution_code"],
            serde_json::json!([run(point, point + 1, execution_substitute)])
        );
    }
    let batches = drain(
        execute(
            &store,
            &head,
            "SELECT value FROM table_changes('Ledger.Count', 11, 13) ORDER BY block",
        )
        .await,
    )
    .await;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
    let value = status(&batches[0]);
    let inputs = value["inputs"].as_array().unwrap();
    assert_eq!(inputs.len(), 1);
    assert_eq!(inputs[0]["state_code"], serde_json::json!([run(11, 12, false), run(12, 14, true)]));
    assert_eq!(
        inputs[0]["execution_code"],
        serde_json::json!([run(11, 13, false), run(13, 14, true)])
    );
}
