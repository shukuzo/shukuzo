use core::sync::atomic::Ordering;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{AsArray as _, RecordBatch};
use arrow::datatypes::{Int64Type, UInt32Type};
use frame_metadata::v14::{StorageEntryType, StorageHasher};
use futures::StreamExt as _;
use parity_scale_codec::Encode as _;
use scale_info::MetaType;
use shukuzo_store::Store;
use shukuzo_test_utils::directory::Scratch;

use crate::history::tests;
use crate::table;

pub(crate) fn closed_history<Values: IntoIterator<Item = Vec<u8>>>(
    value: &MetaType,
    values: Values,
) -> (Scratch, Arc<Store>) {
    let metadata = shukuzo_test_support::runtime::storage_metadata(
        ("Measure", 7),
        "Measure",
        "Writes",
        StorageEntryType::Map {
            hashers: vec![StorageHasher::Identity],
            key: scale_info::meta_type::<u32>(),
            value: *value,
        },
    );
    let first = BTreeMap::from([(
        Vec::from(sp_storage::well_known_keys::CODE),
        shukuzo_test_support::runtime::metadata_code(1, 1, metadata),
    )]);
    let mut written = first.clone();
    let prefix = frame_decode::storage::encode_storage_key_prefix("Measure", "Writes");
    for (number, bytes) in values.into_iter().enumerate() {
        let key = u32::try_from(number).unwrap().encode();
        let _ = written.insert([prefix.as_slice(), key.as_slice()].concat(), bytes);
    }
    let (directory, store, _, _) = tests::closed(
        vec![first, written.clone(), written],
        [Vec::new(), Vec::new(), Vec::new()],
        None,
        &[],
    );
    (directory, store)
}

#[tokio::test]
async fn limited_closed_history_preserves_native_admission() {
    let (_directory, store) =
        closed_history(&scale_info::meta_type::<u32>(), (0..64_u32).map(|id| id.encode()));
    let (_genesis, open) = tests::genesis_store(64);
    let (_head, changed) = tests::point_read::stored(64);
    for (source_store, source, max) in [
        (&changed, r#"key_0, value FROM "Measure"."Map""#, 1),
        (&open, "* FROM changes.Ledger.Map WHERE block BETWEEN 0 AND 2", 128),
    ] {
        let mut reader = tests::session(source_store, 64 << 20).await;
        let sql = format!("SELECT {source}");
        let full = tests::rows(&mut reader, &sql).await;
        let observations = Arc::new(table::tests::Observations::default());
        *reader.state_mut().config_mut() =
            reader.state().config().clone().with_extension(Arc::clone(&observations));
        let (plan, mut stream) = tests::executed(&reader, &format!("{sql} LIMIT 1")).await;
        let batch = stream.next().await.unwrap().unwrap();
        assert_eq!(batch.schema().fields(), full.schema().fields());
        assert_eq!(
            RecordBatch::try_new(full.schema(), batch.columns().to_vec()).unwrap(),
            full.slice(0, 1)
        );
        assert!(stream.next().await.is_none());
        drop(stream);
        assert_eq!(observations.rows.load(Ordering::SeqCst), 1, "{sql}");
        let reads = tests::metric(&plan, "rows_read").iter().sum::<usize>();
        assert!((1..=max).contains(&reads), "{sql}: {reads}");
    }
    let session = tests::session(&store, 2 << 20).await;
    let (plan, mut stream) = tests::executed(
        &session,
        "SELECT value FROM changes.Measure.Writes WHERE block BETWEEN 4094 AND 4095 LIMIT 1",
    )
    .await;
    let first = stream.next().await.unwrap().unwrap();
    assert_eq!(first.column(0).as_primitive::<UInt32Type>().values(), &[0]);
    assert!(stream.next().await.is_none());
    assert_eq!(tests::metric(&plan, "rows_read").iter().sum::<usize>(), 1);
}

#[tokio::test]
async fn closed_history_reports_the_worker_limit_for_a_large_row() {
    let bytes = vec![37_u8; 4 << 20];
    let (_directory, store) = closed_history(&scale_info::meta_type::<Vec<u8>>(), [bytes.encode()]);
    let sql = "SELECT value FROM changes.Measure.Writes WHERE block BETWEEN 4094 AND 4095";
    let admitted = tests::session(&store, 128 << 20).await;
    let (_, mut first) = tests::executed(&admitted, sql).await;
    let batch = first.next().await.unwrap().unwrap();
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(batch.column(0).as_binary::<i32>().value(0), bytes);
    assert!(first.next().await.is_none());

    let refused = tests::session(&store, 2 << 20).await;
    let pool = Arc::clone(&refused.state().runtime_env().memory_pool);
    let initial = pool.reserved();
    let (plan, mut second) = tests::executed(&refused, sql).await;
    let error = second.next().await.unwrap().unwrap_err();
    let message = shukuzo_core::error::report(&error);
    assert!(message.contains(" of the 2097152 bytes a statement holds, "), "{message}");
    assert!(
        matches!(error.find_root(), datafusion::common::DataFusionError::ResourcesExhausted(_)),
        "{error}"
    );
    assert!(second.next().await.is_none());
    drop((second, plan));
    assert_eq!(pool.reserved(), initial);
}

#[tokio::test]
async fn closed_history_refuses_a_row_beyond_the_node_budget() {
    let bytes = vec![37_u8; 9 << 20];
    let (_directory, store) = closed_history(&scale_info::meta_type::<Vec<u8>>(), [bytes.encode()]);
    let session = tests::session(&store, 128 << 20).await;
    let sql = "SELECT value FROM changes.Measure.Writes WHERE block BETWEEN 4094 AND 4095";
    let error = tests::first_error(&session, sql).await;
    let status = tonic::Status::from(crate::wording(&error));
    assert_eq!(status.code(), tonic::Code::ResourceExhausted);
    assert!(status.message().contains("node call memory exceeds"), "{status}");
}

#[tokio::test]
async fn closed_history_delivers_batches_and_refunds_a_paused_scan() {
    let (_directory, store) =
        closed_history(&scale_info::meta_type::<u32>(), (0..64_u32).map(|id| id.encode()));
    let (_head, changed) = tests::point_read::stored(64);
    for (source, sql, size) in [
        (&store, "SELECT value FROM changes.Measure.Writes WHERE block BETWEEN 4094 AND 4095", 4),
        (&changed, r#"SELECT key_0, value FROM "Measure"."Map""#, 1),
        (&changed, "SELECT * FROM changes.Measure.Map WHERE block BETWEEN 4094 AND 4095", 1),
        (&changed, r#"SELECT key_0, value FROM "Measure"."Map" VERSION AS OF 4094"#, 1),
    ] {
        let mut session = tests::session(source, 64 << 20).await;
        let observations = Arc::new(table::tests::Observations::default());
        *session.state_mut().config_mut() = session
            .state()
            .config()
            .clone()
            .with_batch_size(size)
            .with_extension(Arc::clone(&observations));
        let pool = Arc::clone(&session.state().runtime_env().memory_pool);
        let initial = pool.reserved();
        let (plan, mut stream) = tests::executed(&session, sql).await;
        let reads = || tests::metric(&plan, "rows_read").iter().sum::<usize>();
        assert_eq!(observations.starts.load(Ordering::SeqCst), 0, "{sql}");
        assert_eq!(reads(), 0, "{sql}");
        let batch = stream.next().await.unwrap().unwrap();
        assert_eq!(batch.num_rows(), size, "{sql}");
        assert_eq!(observations.rows.load(Ordering::SeqCst), size, "{sql}");
        let native = reads();
        assert!(native > 0, "{sql}");
        if size == 4 {
            assert_eq!(batch.column(0).as_primitive::<UInt32Type>().values(), &[0, 1, 2, 3]);
            assert!(native > size, "a native delivery leaves charged rows pending");
        } else if !sql.contains("changes") {
            assert_eq!(native, 1, "{sql}");
        }
        drop((batch, stream));
        assert_eq!(observations.rows.load(Ordering::SeqCst), size, "{sql}");
        assert_eq!(reads(), native, "{sql}");
        drop(plan);
        assert_eq!(pool.reserved(), initial);
    }
}

#[tokio::test]
async fn changes_count_genesis_lists_and_deletes_once() {
    let metadata = shukuzo_test_support::runtime::storage_metadata(
        ("Measure", 7),
        "Measure",
        "Lists",
        StorageEntryType::Map {
            hashers: vec![StorageHasher::Identity],
            key: scale_info::meta_type::<u32>(),
            value: scale_info::meta_type::<Vec<u32>>(),
        },
    );
    let prefix = frame_decode::storage::encode_storage_key_prefix("Measure", "Lists");
    let key = |id: u32| [prefix.as_slice(), &id.encode()].concat();
    let genesis = BTreeMap::from([
        (
            Vec::from(sp_storage::well_known_keys::CODE),
            shukuzo_test_support::runtime::metadata_code(1, 1, metadata),
        ),
        (key(0), Vec::<u32>::new().encode()),
        (key(1), vec![4_u32, 5].encode()),
    ]);
    let mut changed = genesis.clone();
    let _ = changed.remove(&key(1));
    let _ = changed.insert(key(2), vec![6_u32].encode());
    let states = [genesis, changed.clone(), changed];
    let (_directory, store, headers, mut authority, _) =
        tests::runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    tests::runtimes::append_remaining(&store, &mut authority, &headers, &states);
    for closed in [false, true] {
        if closed {
            while tests::close(&store).is_some() {}
        }
        let mut session = tests::session(&store, 16 << 20).await;
        let cases: [(u32, u32, &str, i64, i64); 5] = [
            (0, 2, "", 4, 3),
            (0, 0, "", 2, 2),
            (1, 1, "", 2, 1),
            (0, 2, "WHERE key_0 = 1", 2, 1),
            (0, 2, "WHERE block = 1 AND key_0 = 1", 1, 0),
        ];
        for (first, last, predicate, count, present) in cases {
            let sql = format!(
                "SELECT COUNT(*), COUNT(value) FROM (SELECT * FROM changes.Measure.Lists WHERE block BETWEEN {first} AND {last}) {predicate}"
            );
            let rows = tests::rows(&mut session, &sql).await;
            assert_eq!(rows.column(0).as_primitive::<Int64Type>().value(0), count, "{sql}");
            assert_eq!(rows.column(1).as_primitive::<Int64Type>().value(0), present, "{sql}");
            let count_sql = format!(
                "SELECT COUNT(*) FROM (SELECT * FROM changes.Measure.Lists WHERE block BETWEEN {first} AND {last}) {predicate}"
            );
            let counted = tests::rows(&mut session, &count_sql).await;
            assert_eq!(
                counted.column(0).as_primitive::<Int64Type>().value(0),
                count,
                "{count_sql}"
            );
        }
        let rows = tests::rows(
            &mut session,
            "SELECT value FROM changes.Measure.Lists WHERE block BETWEEN 0 AND 2 AND key_0 = 0",
        )
        .await;
        let values = rows.column(0).as_list::<i32>();
        assert_eq!(rows.num_rows(), 1);
        assert!(arrow::array::Array::is_valid(values, 0));
        assert_eq!(values.value_length(0), 0_i32);
    }
}

#[tokio::test]
async fn unprojected_value_has_no_program() {
    let (_directory, store) = closed_history(&scale_info::meta_type::<u32>(), [vec![1]]);
    let mut session = tests::session(&store, 64 << 20).await;
    let sql = "SELECT key_0 FROM changes.Measure.Writes WHERE block = 4094";
    let row = tests::rows(&mut session, sql).await;
    assert_eq!(row.column(0).as_primitive::<UInt32Type>().values(), &[0]);
    let error = tests::first_error(&session, &sql.replace("key_0", "value")).await;
    assert!(
        crate::error::wording(&error).to_string().contains("Not enough data to fill buffer"),
        "{error}"
    );
}
