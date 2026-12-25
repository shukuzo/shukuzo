use core::sync::atomic::Ordering;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{AsArray as _, RecordBatch};
use arrow::datatypes::{DataType, Int64Type, UInt32Type};
use frame_metadata::v14::{StorageEntryType, StorageHasher};
use futures::{StreamExt as _, TryStreamExt as _};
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
        let mut reader = tests::session(source_store).await;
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
    let session = tests::session(&store).await;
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
async fn closed_history_refuses_a_row_beyond_the_node_budget() {
    let bytes = vec![37_u8; 17 << 20];
    let (_directory, store) = closed_history(&scale_info::meta_type::<Vec<u8>>(), [bytes.encode()]);
    let session = tests::session(&store).await;
    let sql = "SELECT value FROM changes.Measure.Writes WHERE block BETWEEN 4094 AND 4095";
    let error = tests::first_error(&session, sql).await;
    let status = tonic::Status::from(crate::error::wording(&error));
    assert_eq!(status.code(), tonic::Code::ResourceExhausted);
    assert!(status.message().contains("node call memory exceeds"), "{status}");
}

#[tokio::test]
async fn a_dropped_scan_reads_no_further_rows() {
    let (_directory, store) =
        closed_history(&scale_info::meta_type::<u32>(), (0..64_u32).map(|id| id.encode()));
    let (_head, changed) = tests::point_read::stored(64);
    for (source, sql, size) in [
        (&store, "SELECT value FROM changes.Measure.Writes WHERE block BETWEEN 4094 AND 4095", 4),
        (&changed, r#"SELECT key_0, value FROM "Measure"."Map""#, 1),
        (&changed, "SELECT * FROM changes.Measure.Map WHERE block BETWEEN 4094 AND 4095", 1),
        (&changed, r#"SELECT key_0, value FROM "Measure"."Map" VERSION AS OF 4094"#, 1),
    ] {
        let mut session = tests::session(source).await;
        let observations = Arc::new(table::tests::Observations::default());
        *session.state_mut().config_mut() = session
            .state()
            .config()
            .clone()
            .with_batch_size(size)
            .with_extension(Arc::clone(&observations));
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
            assert!(native > size, "a native delivery leaves rows pending");
        } else if !sql.contains("changes") {
            assert_eq!(native, 1, "{sql}");
        }
        drop((batch, stream));
        assert_eq!(observations.rows.load(Ordering::SeqCst), size, "{sql}");
        assert_eq!(reads(), native, "{sql}");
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
        let mut session = tests::session(&store).await;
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

/// Whether a filter keeps the pair of keys.
type Keeps = fn(u16, u16) -> bool;

/// The changes a filter on the keys of a map keeps are the only ones a scan reads.
#[tokio::test]
async fn changes_read_only_the_rows_under_the_keys_a_filter_names() {
    let metadata = shukuzo_test_support::runtime::storage_metadata(
        ("Measure", 7),
        "Measure",
        "Pairs",
        StorageEntryType::Map {
            hashers: vec![StorageHasher::Identity; 2],
            key: scale_info::meta_type::<(u16, u16)>(),
            value: scale_info::meta_type::<u32>(),
        },
    );
    let code = shukuzo_test_support::runtime::metadata_code(1, 1, metadata);
    let prefix = frame_decode::storage::encode_storage_key_prefix("Measure", "Pairs");
    let states: Vec<_> = (0_u32..7)
        .map(|block| {
            let pairs = (0_u16..20).flat_map(|first| (0_u16..3).map(move |second| (first, second)));
            let mut state =
                BTreeMap::from([(Vec::from(sp_storage::well_known_keys::CODE), code.clone())]);
            state.extend(
                pairs
                    .filter(|(first, second)| u32::from(first + second) % 3 != block % 3)
                    .map(|pair| ([prefix.as_slice(), &pair.encode()].concat(), block.encode())),
            );
            state
        })
        .collect();
    let (_directory, store, headers, mut authority, _) =
        tests::runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    tests::runtimes::append_remaining(&store, &mut authority, &headers, &states);
    let filters: [(&str, Keeps); 5] = [
        ("key_0 IN (19, 3, 7)", |first, _| matches!(first, 3 | 7 | 19)),
        ("key_0 = 3 AND key_1 IN (0, 2)", |first, second| first == 3 && second != 1),
        ("key_0 = 5 OR (key_0 = 6 AND key_1 = 1)", |first, second| {
            first == 5 || (first == 6 && second == 1)
        }),
        ("key_0 IN (SELECT * FROM (VALUES (3), (7)))", |first, _| matches!(first, 3 | 7)),
        ("key_0 IN (20, 21)", |_, _| false),
    ];
    for closed in [false, true] {
        if closed {
            while tests::close(&store).is_some() {}
        }
        for order in ["", " DESC"] {
            let read = async |filter: &str| {
                let sql = format!(
                    "SELECT block, key_0, key_1, value FROM changes.Measure.Pairs WHERE {filter} ORDER BY block{order}, key_0, key_1"
                );
                let head = crate::session::tests::Head::new(Arc::clone(&store));
                let session = head.session(None).unwrap().unwrap();
                let (plan, stream) = tests::executed(&session, &sql).await;
                let batches: Vec<_> = stream.try_collect().await.unwrap();
                let mut rows = Vec::new();
                for batch in &batches {
                    let numbers = |column: usize| {
                        let column = arrow::compute::cast(batch.column(column), &DataType::UInt32);
                        column.unwrap().as_primitive::<UInt32Type>().iter().collect::<Vec<_>>()
                    };
                    let columns = [0, 1, 2, 3].map(numbers);
                    rows.extend(
                        (0..batch.num_rows())
                            .map(|row| columns.each_ref().map(|column| column[row])),
                    );
                }
                (rows, tests::metric(&plan, "rows_read").iter().sum::<usize>())
            };
            let (whole, _) = read("true").await;
            for (filter, keeps) in filters {
                let kept = |row: &&[Option<u32>; 4]| {
                    let [first, second] = [row[1], row[2]].map(|key| key.unwrap() as u16);
                    keeps(first, second)
                };
                let expected: Vec<_> = whole.iter().filter(kept).copied().collect();
                let (rows, read) = read(filter).await;
                assert_eq!(rows, expected, "{filter}{order}");
                assert_eq!(read, expected.len(), "{filter}{order}");
            }
        }
    }
}

/// A store of `blocks` blocks, each of which writes one key of a map, its own number.
fn numbered(blocks: u32) -> (Scratch, Arc<Store>) {
    let metadata = shukuzo_test_support::runtime::storage_metadata(
        ("Measure", 7),
        "Measure",
        "Writes",
        StorageEntryType::Map {
            hashers: vec![StorageHasher::Identity],
            key: scale_info::meta_type::<u32>(),
            value: scale_info::meta_type::<u32>(),
        },
    );
    let prefix = frame_decode::storage::encode_storage_key_prefix("Measure", "Writes");
    let now = frame_decode::storage::encode_storage_key_prefix("Timestamp", "Now");
    let mut state = BTreeMap::from([(
        Vec::from(sp_storage::well_known_keys::CODE),
        shukuzo_test_support::runtime::metadata_code(1, 1, metadata),
    )]);
    let states: Vec<_> = (0..blocks)
        .map(|block| {
            let key = [prefix.as_slice(), &block.encode()].concat();
            let _ = state.insert(key, (1000 - block).encode());
            let _ = state.insert(Vec::from(now), (u64::from(block) * 1000).encode());
            state.clone()
        })
        .collect();
    let (directory, store, headers, mut authority, _) =
        tests::runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    tests::runtimes::append_remaining(&store, &mut authority, &headers, &states);
    (directory, store)
}

/// A sort hands the scan its least kept value, which the scan applies before the other filters and
/// before it reads the rest of a row.
#[tokio::test]
async fn a_top_list_keeps_its_rows_whatever_it_orders_by() {
    let (_directory, store) = numbered(32);
    // The genesis block has no time, so it is last. A subquery filters above the scan, which must
    // not divide by the value it rejects.
    for (order, expected) in [
        ("ORDER BY value DESC", [0, 1]),
        ("ORDER BY block", [0, 1]),
        ("ORDER BY timestamp", [1, 2]),
        ("WHERE value <> (SELECT 1000) ORDER BY value DESC", [1, 2]),
        ("WHERE value <> (SELECT 995) ORDER BY 100 / (995 - value) DESC", [6, 7]),
    ] {
        let mut session = tests::session(&store).await;
        let config = session.state().config().clone().with_batch_size(4);
        *session.state_mut().config_mut() = config;
        let sql = format!("SELECT * FROM Measure.Writes {order} LIMIT 2");
        let rows = tests::rows(&mut session, &sql).await;
        let keys = rows.column_by_name("key_0").unwrap().as_primitive::<UInt32Type>();
        assert_eq!(keys.values(), &expected, "{sql}");
    }
}

/// The store keeps which files hold the writes of a key: its changes read no others.
#[tokio::test]
async fn the_changes_of_whole_keys_read_only_the_files_that_hold_them() {
    let (_directory, store) = numbered(161);
    while tests::close(&store).is_some() {}
    let session = tests::session(&store).await;
    let read = async |filter: &str| {
        let sql =
            format!("SELECT block FROM changes.Measure.Writes WHERE block <= 159 AND {filter}");
        let (plan, stream) = tests::executed(&session, &sql).await;
        let batches: Vec<_> = stream.try_collect().await.unwrap();
        let blocks = batches.iter().flat_map(|batch| batch.column(0).as_primitive::<UInt32Type>());
        let payloads = ["payloads_read", "payloads_cached"]
            .map(|name| tests::metric(&plan, name).into_iter().sum::<usize>());
        (blocks.flatten().collect::<Vec<_>>(), payloads.into_iter().sum::<usize>())
    };
    let (blocks, whole) = read("key_0 % 40 = 3").await;
    assert_eq!(blocks, [3, 43, 83, 123]);
    assert!(whole >= 5, "{whole}");
    for (filter, expected, files) in
        [("key_0 = 83", &[83][..], 1), ("key_0 IN (123, 43, 500)", &[43, 123], 2)]
    {
        let (blocks, payloads) = read(filter).await;
        assert_eq!(blocks, expected, "{filter}");
        assert_eq!(payloads, files, "{filter}");
    }
}

#[tokio::test]
async fn unprojected_value_has_no_program() {
    let (_directory, store) = closed_history(&scale_info::meta_type::<u32>(), [vec![1]]);
    let mut session = tests::session(&store).await;
    let sql = "SELECT key_0 FROM changes.Measure.Writes WHERE block = 4094";
    let row = tests::rows(&mut session, sql).await;
    assert_eq!(row.column(0).as_primitive::<UInt32Type>().values(), &[0]);
    let error = tests::first_error(&session, &sql.replace("key_0", "value")).await;
    assert!(
        crate::error::wording(&error).to_string().contains("Not enough data to fill buffer"),
        "{error}"
    );
}

#[tokio::test]
async fn multifile_changes_count_and_generate_series_scan_once() {
    let metadata = shukuzo_test_support::runtime::storage_metadata(
        ("Measure", 7),
        "Measure",
        "Total",
        StorageEntryType::Plain(scale_info::meta_type::<u32>()),
    );
    let code = shukuzo_test_support::runtime::metadata_code(1, 1, metadata);
    let key = Vec::from(frame_decode::storage::encode_storage_key_prefix("Measure", "Total"));
    let now_key = Vec::from(frame_decode::storage::encode_storage_key_prefix("Timestamp", "Now"));
    let mut states = Vec::with_capacity(161);
    for block in 0_u32..=160 {
        let mut state = BTreeMap::from([
            (Vec::from(sp_storage::well_known_keys::CODE), code.clone()),
            (now_key.clone(), (u64::from(block) * 1000_u64).encode()),
        ]);
        if block == 0 || !block.is_multiple_of(3) {
            let _ = state.insert(key.clone(), block.encode());
        } else {
            let _ = state.insert(key.clone(), (block - 1).encode());
        }
        states.push(state);
    }
    let (_directory, store, headers, mut authority, _) =
        tests::runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    tests::runtimes::append_remaining(&store, &mut authority, &headers, &states);
    while tests::close(&store).is_some() {}

    let mut head = crate::session::tests::Head::new(Arc::clone(&store));
    let captures =
        Arc::new(crate::probe::tests::HistoryCaptures(core::sync::atomic::AtomicUsize::new(0)));
    head.state_mut().config_mut().set_extension(Arc::clone(&captures));
    let session = head.session(None).unwrap().unwrap();

    let (plan, mut stream) = tests::executed(
        &session,
        "SELECT count(*) FROM changes.Measure.Total WHERE block BETWEEN 1 AND 159",
    )
    .await;
    let batch = stream.next().await.unwrap().unwrap();
    let expected_changes =
        i64::try_from((1_u32..=159).filter(|block| !block.is_multiple_of(3)).count()).unwrap();
    assert_eq!(batch.column(0).as_primitive::<Int64Type>().value(0), expected_changes);
    assert!(stream.next().await.is_none());
    assert_eq!(captures.0.load(Ordering::Relaxed), 1);
    assert_eq!(tests::metric(&plan, "payloads_read").iter().sum::<usize>(), 0);

    let mut session = tests::session(&store).await;
    let sampled = tests::rows(
        &mut session,
        "SELECT b AS block, Measure.Total(block => b) AS total FROM generate_series(1, 151, 30) AS t(b)",
    )
    .await;
    assert_eq!(sampled.column(0).as_primitive::<Int64Type>().values(), &[1, 31, 61, 91, 121, 151]);
    assert_eq!(sampled.column(1).as_primitive::<UInt32Type>().values(), &[1, 31, 61, 91, 121, 151]);

    for name in ["Measure.Total", "\"Measure.Total\""] {
        let by_time = tests::rows(
            &mut session,
            &format!(
                "SELECT {name}(timestamp => ts) AS total FROM generate_series(TIMESTAMP '1970-01-01T00:00:03Z', TIMESTAMP '1970-01-01T00:01:03Z', INTERVAL '30 seconds') AS t(ts)"
            ),
        )
        .await;
        assert_eq!(by_time.column(0).as_primitive::<UInt32Type>().values(), &[2, 32, 62]);
    }
}
