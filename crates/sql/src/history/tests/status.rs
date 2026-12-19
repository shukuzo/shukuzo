use core::num::NonZeroU32;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::array::{AsArray as _, RecordBatch, RecordBatchReader};
use arrow::datatypes::{Int64Type, UInt32Type};
use frame_metadata::{RuntimeMetadataPrefixed, v14};
use parity_scale_codec::Encode as _;
use serde_json::Value;
use shukuzo_core::merkle::Entry;
use shukuzo_store::Store;
use shukuzo_store::file::{self, Kind};
use shukuzo_store::finality::Finalized;
use shukuzo_store::pruning::Pruning;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::well_known_keys;

use crate::history::tests;
use crate::session::Session;
use crate::session::tests::Head;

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
                    ty: v14::StorageEntryType::Plain(scale_info::meta_type::<u32>()),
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
    shukuzo_test_support::runtime::metadata_code(spec_version, 1, metadata)
}

/// Executes `sql` in a session bounded at `head`.
async fn execute(
    store: &Arc<Store>,
    head: &Finalized,
    sql: &str,
) -> Box<dyn RecordBatchReader + Send> {
    let session = Session::try_new(&Head::new(Arc::clone(store)), head.clone(), 64 << 20).unwrap();
    let sql = sql.to_owned();
    tokio::task::spawn_blocking(move || session.execute(&sql, Vec::new()).unwrap()).await.unwrap()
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
    let key = frame_decode::storage::encode_storage_key_prefix("Values", "Count");
    let entry = Entry::Main(Entry::of(&key).into_owned());
    let before = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), old.clone()),
        (key.to_vec(), 13_u32.encode()),
    ]);
    let middle = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), new.clone()),
        (key.to_vec(), 14_u32.encode()),
    ]);
    let after =
        BTreeMap::from([(well_known_keys::CODE.to_vec(), new), (key.to_vec(), 15_u32.encode())]);
    let states = [before, middle, after.clone(), after];
    let (directory, store, headers, mut authority, document) = tests::runtimes::setup_keeping(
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
        tests::runtimes::append(
            &store,
            &mut authority,
            &headers[index],
            &states[index - 1],
            &states[index],
        );
    }
    assert_eq!(tests::close(&store), Some(4094..=4095));
    let head = authority.head().unwrap().clone();
    let mut range_status = None;
    for (sql, rows) in [
        ("SELECT value FROM \"Ledger\".\"Count\" VERSION AS OF 4094", 1),
        (
            "SELECT value FROM changes.Ledger.Count WHERE block BETWEEN 4094 AND 4095 ORDER BY block",
            2,
        ),
        ("SELECT count(*) AS count FROM changes.Ledger.Count WHERE block BETWEEN 4094 AND 4095", 1),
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
        } else {
            assert_eq!(input["from_block"], 4094);
            assert_eq!(input["to_block"], 4096);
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
    let changes_reader = Box::pin(execute(
        &complete,
        &complete_head,
        "SELECT count(*) FROM changes.Ledger.Map WHERE block BETWEEN 0 AND 2",
    ))
    .await;
    let changes_batches = drain(changes_reader).await;
    let input = &status(&changes_batches[0])["inputs"][0];
    assert_eq!(input["from_block"], 0_u64);
    assert_eq!(input["to_block"], 3_u64);
    assert!(!input.as_object().unwrap().contains_key("availability"));

    let session = tests::session(&complete, 64 << 20).await;
    for (sql, count) in [
        ("WITH unused AS (SELECT * FROM blocks) SELECT 1", 0),
        ("SELECT block FROM blocks LIMIT 0", 1),
        ("SELECT b.block FROM blocks b CROSS JOIN blocks c LIMIT 0", 1),
        (
            "WITH used AS (SELECT block FROM blocks) SELECT a.block FROM used a CROSS JOIN used b LIMIT 0",
            1,
        ),
        ("WITH unused AS (SELECT * FROM Ledger.Map) SELECT block FROM blocks LIMIT 0", 1),
    ] {
        let (plan, statement) = session.prepare(sql, Vec::new(), false).await.unwrap();
        let inputs = crate::status::read(&statement, &plan).unwrap();
        assert_eq!(inputs.len(), count, "{sql}: {inputs:?}");
        for input in inputs {
            assert_eq!(input["requested_entries"], serde_json::json!([]), "{sql}");
            assert_eq!(input["from_block"], 0, "{sql}");
            assert_eq!(
                input["to_block"],
                u64::from(session.client().open().head.number) + 1,
                "{sql}"
            );
        }
    }
    for sql in [
        "SELECT value FROM \"Ledger\".\"Count\" VERSION AS OF 4094 LIMIT 0",
        "SELECT value FROM \"Ledger\".\"Count\" VERSION AS OF 4094 WHERE false",
        "SELECT value FROM \"Ledger\".\"Count\" VERSION AS OF 4094 WHERE value = 14 AND value = 15",
        "SELECT v FROM (SELECT block AS b, value AS v FROM changes.\"Ledger\".\"Count\") WHERE b = 4094 AND v = 14 AND v = 15",
        "SELECT v FROM (SELECT block AS b, value AS v FROM changes.\"Ledger\".\"Count\") WHERE v = 14 AND v = 15 AND b = 4094",
        "WITH c AS (SELECT block AS b, value AS v FROM changes.\"Ledger\".\"Count\") SELECT v FROM c WHERE v = 14 AND v = 15 AND b = 4094",
        "SELECT v FROM (SELECT b, v FROM (SELECT block AS b, value AS v FROM changes.\"Ledger\".\"Count\") WHERE v = 14 AND v = 15) WHERE b = 4094",
        "SELECT v FROM (SELECT block AS b, value AS v FROM changes.\"Ledger\".\"Count\" UNION ALL SELECT block AS b, value AS v FROM changes.\"Ledger\".\"Count\") WHERE v = 14 AND v = 15 AND b = 4094",
        "SELECT v FROM (SELECT block AS b, value AS v FROM changes.\"Ledger\".\"Count\") WHERE b = 4094 AND false",
        "SELECT a.value FROM changes.\"Ledger\".\"Count\" a JOIN changes.\"Ledger\".\"Count\" b USING (block) WHERE a.block = 4094 AND a.value = 14 AND a.value = 15",
        "SELECT a.value FROM changes.\"Ledger\".\"Count\" a JOIN changes.\"Ledger\".\"Count\" b ON a.block = b.block WHERE a.block = 4094 AND b.block = 4094 AND a.value = 14 AND a.value = 15",
    ] {
        let reader = execute(&store, &head, sql).await;
        let value: Value =
            serde_json::from_str(reader.schema().metadata().get("shukuzo.status").unwrap())
                .unwrap();
        assert_eq!(value["genesis_hash"], genesis_hash);
        assert_eq!(
            value["inputs"],
            serde_json::json!([{
                "from_block": 4094,
                "to_block": 4095,
                "requested_entries": [hex::encode(entry.encode())],
            }]),
            "{sql}"
        );
        let batches = drain(reader).await;
        assert!(batches.iter().all(|batch| batch.num_rows() == 0));
    }
    let session = Session::try_new(&Head::new(Arc::clone(&store)), head.clone(), 64 << 20).unwrap();
    tokio::task::spawn_blocking(move || {
        let mut reader = session
            .execute("SELECT i, 1 / (10000 - i) FROM generate_series(1, 20000) AS g(i)", Vec::new())
            .unwrap();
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
        "SELECT h.value FROM blocks b JOIN (SELECT * FROM changes.Ledger.Count WHERE block BETWEEN 4094 AND 4095) h ON b.block = h.block WHERE b.block BETWEEN 4094 AND 4095",
        "SELECT value FROM changes.Ledger.Count WHERE block BETWEEN 4094 AND 4095 AND block BETWEEN 4094 AND 4095",
        "SELECT block FROM blocks WHERE block BETWEEN 4094 AND 4095",
    ] {
        let session =
            Session::try_new(&Head::new(Arc::clone(&store)), head.clone(), 64 << 20).unwrap();
        let plan = session.prepare(sql, Vec::new(), false).await.map(|(plan, _)| plan).unwrap();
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
    for sql in ["SELECT 1", "SELECT block FROM blocks WHERE block = 4095"] {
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
        "SELECT value FROM changes.Ledger.Count WHERE block BETWEEN 4094 AND 4095 ORDER BY block",
    )
    .await;
    let captured = reader.schema();
    tests::runtimes::append(&store, &mut authority, &headers[3], &states[2], &states[3]);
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
    let key = frame_decode::storage::encode_storage_key_prefix("Values", "Count");
    let states: Vec<_> = (0..4_u32)
        .map(|value| {
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), ledger(1 + value / 2)),
                (key.to_vec(), value.encode()),
            ])
        })
        .collect();
    let (_directory, store, headers, mut authority, _document) = tests::runtimes::setup_keeping(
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
        "SELECT value FROM changes.Ledger.Count WHERE block >= 4094",
    ] {
        let reader = execute(&store, &head, sql).await;
        let status = reader.schema().metadata()["shukuzo.status"].clone();
        let value: Value = serde_json::from_str(&status).unwrap();
        let input = &value["inputs"][0];
        assert_eq!(input["to_block"], 4097, "{sql}");
        let fields: BTreeSet<_> = input.as_object().unwrap().keys().map(String::as_str).collect();
        assert_eq!(
            fields,
            BTreeSet::from(["from_block", "requested_entries", "to_block"]),
            "{sql}"
        );
        sizes.push(status.len());
    }
    // reason: ranges stand for their blocks and runtimes, so one block and a range across two
    // runtimes state equal-width facts.
    assert_eq!(sizes[0], sizes[1], "{sizes:?}");
    assert!(sizes[0] < 1024, "{sizes:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn empty_history_preserves_status_inputs() {
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), ledger(1))]);
    let (_directory, store, _, _document) =
        tests::closed(vec![state; 3], Default::default(), None, &[]);
    let head = store.authority_set().head().unwrap().clone();
    let key = frame_decode::storage::encode_storage_key_prefix("Values", "Count");
    let entry = Entry::Main(Entry::of(&key).into_owned());
    let session = tests::session(&store, 64 << 20).await;
    let captured = tests::captured(&tests::statement(&session), &entry);
    let scan = captured
        .scan(
            file::Storage::Changes(entry.clone()),
            4094..=4095,
            shukuzo_store::import::Direction::Forward,
            None,
            "history",
        )
        .unwrap();
    assert!(store.unclosed().unwrap().is_none());
    let (rows, progress) = scan.client.visit(scan.id, NonZeroU32::MIN).unwrap();
    assert!(rows.0.is_empty() && !progress.continued);
    let expected = serde_json::json!({
        "from_block": 4094,
        "to_block": 4096,
        "requested_entries": [hex::encode(entry.encode())],
    });
    for (sql, count, history, rows) in [
        ("SELECT * FROM changes.Ledger.Count WHERE block BETWEEN 4094 AND 4095", 1, true, 0),
        (
            "SELECT * FROM changes.Ledger.Count WHERE block BETWEEN 4094 AND 4095 LIMIT 0",
            1,
            true,
            0,
        ),
        ("SELECT count(*) FROM changes.Ledger.Count WHERE block BETWEEN 4094 AND 4095", 1, true, 1),
        (
            "WITH used AS (SELECT * FROM changes.Ledger.Count WHERE block BETWEEN 4094 AND 4095) SELECT a.block FROM used a CROSS JOIN used b",
            1,
            true,
            0,
        ),
        (
            "SELECT h.block FROM (SELECT * FROM changes.Ledger.Count WHERE block BETWEEN 4094 AND 4095) h CROSS JOIN blocks b WHERE b.block BETWEEN 4094 AND 4095",
            2,
            true,
            0,
        ),
        (
            "WITH unused AS (SELECT * FROM changes.Ledger.Count WHERE block BETWEEN 4094 AND 4095) SELECT 1",
            0,
            false,
            1,
        ),
        (
            "WITH unused AS (SELECT * FROM changes.Ledger.Count WHERE block BETWEEN 4094 AND 4095) SELECT block FROM blocks WHERE block=4095 LIMIT 0",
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
