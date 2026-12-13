use crate::history::tests;
use crate::history::tests::runtimes::{append, setup};
use arrow::array::{Array as _, AsArray as _, RecordBatch};
use arrow::datatypes::{DataType, UInt16Type, UInt32Type};
use arrow::util::display::array_value_to_string;
use datafusion::common::metadata::ScalarAndMetadata;
use datafusion::common::{ParamValues, ScalarValue};
use datafusion::dataframe::DataFrame;
use frame_metadata::{RuntimeMetadataPrefixed, v14};
use parity_scale_codec::Encode as _;
use scale_info::{TypeInfo, meta_type};
use shukuzo_core::merkle::Entry;
use shukuzo_store::Store;
use shukuzo_store::file::{self, Kind};
use shukuzo_test_support::runtime::{metadata_code, storage_metadata};
use sp_core::crypto::{AccountId32, Ss58AddressFormat, Ss58Codec as _};
use sp_core::hashing::blake2_128;
use sp_storage::well_known_keys::CODE;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

fn declaration() -> RuntimeMetadataPrefixed {
    shukuzo_test_support::runtime::pallets_metadata(vec![v14::PalletMetadata {
        name: "Measure",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Physical",
            entries: vec![v14::StorageEntryMetadata {
                name: "Map",
                modifier: v14::StorageEntryModifier::Optional,
                ty: v14::StorageEntryType::Map {
                    hashers: vec![v14::StorageHasher::Blake2_128Concat],
                    key: meta_type::<u32>(),
                    value: meta_type::<u32>(),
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
    }])
}

fn key(id: u32) -> Vec<u8> {
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Map");
    [&prefix[..], &blake2_128(&id.encode()), &id.encode()].concat()
}

/// The distinct kept files the executed plan of `sql` read.
async fn files(session: &mut crate::session::Session, sql: &str) -> BTreeSet<String> {
    let explained = tests::rows(session, &format!("EXPLAIN ANALYZE {sql}")).await;
    let plans = explained.column(1).as_string::<i32>();
    let mut files = BTreeSet::new();
    for row in 0..plans.len() {
        let plan = plans.value(row);
        for (at, _) in plan.match_indices("[[") {
            let name: String = plan[at + 2..].chars().take(64).collect();
            if name.len() == 64 && name.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                let _ = files.insert(name);
            }
        }
        for (at, _) in plan.match_indices(", ") {
            let name: String = plan[at + 2..].chars().take(64).collect();
            if name.len() == 64 && name.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                let _ = files.insert(name);
            }
        }
    }
    files
}

/// A store whose snapshot at 4093 holds keys `0..count` and whose closed changes file changes
/// key 1 in every block through 4095.
pub(crate) fn stored(count: u32) -> (shukuzo_test_utils::directory::Scratch, Arc<Store>) {
    let code = metadata_code(1, 1, declaration());
    let first: BTreeMap<_, _> = core::iter::once((CODE.to_vec(), code))
        .chain((0..count).map(|id| (key(id), id.encode())))
        .collect();
    let mut states = vec![first];
    for number in 4094..=4096_u32 {
        let mut state = states.last().unwrap().clone();
        let _ = state.insert(key(1), (number * 10).encode());
        states.push(state);
    }
    let (directory, store, headers, mut authority, _document) =
        setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
    for point in 1..states.len() {
        append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
    }
    let _ = tests::close(&store);
    (directory, store)
}

fn point(id: u32) -> String {
    point_at(id, 4095)
}

fn point_at(id: u32, block: u32) -> String {
    format!(r#"SELECT value FROM "Measure"."Map" VERSION AS OF {block} WHERE key_0 = {id}"#)
}

#[tokio::test]
async fn a_window_checks_the_write_range_before_looking_up_a_key() {
    let (_directory, store) = stored(2);
    let mut session = tests::session(&store, 64 << 20).await;
    for sql in [
        "SELECT * FROM Measure.Map",
        "SELECT * FROM Measure.Map WHERE key_0 = 0",
        "SELECT timestamp FROM Measure.Map WHERE key_0 = 1 LIMIT 1",
        "SELECT timestamp FROM Measure.Map WHERE key_0 = 2",
        "SELECT timestamp FROM Measure.Map VERSION AS OF 4095 WHERE key_0 = 1",
    ] {
        let error = session.prepare(sql, ParamValues::List(Vec::new()), false).await.err().unwrap();
        let text = crate::wording(&error).to_string();
        assert!(
            text.contains("runtime from block 4093")
                && text.contains("4092..=4092")
                && text.contains("WHERE block >= 4093")
                && text.contains("without timestamp"),
            "{sql}: {text}"
        );
    }
    let rows =
        tests::rows(&mut session, "SELECT key_0, value, block FROM Measure.Map ORDER BY key_0")
            .await;
    assert_eq!(cells(&rows), [["0", "0", "4092"], ["1", "40960", "4096"]]);
    let aliased = tests::rows(
        &mut session,
        "SELECT m.k, m.v, m.b FROM Measure.Map AS m(k,b,t,h,v) ORDER BY m.k",
    )
    .await;
    assert_eq!(cells(&aliased), cells(&rows));
    let times = tests::rows(&mut session, "SELECT block, timestamp FROM table_changes('Measure.Map', 4093) WHERE timestamp >= '1970-01-01T01:08:15Z' ORDER BY block").await;
    assert_eq!(times.column(0).as_primitive::<UInt32Type>().values(), &[4095, 4096]);
    assert_eq!(
        times.column(1).as_primitive::<arrow::datatypes::TimestampMillisecondType>().values(),
        &[4_095_000, 4_096_000]
    );
    let rows = tests::rows(&mut session, "SELECT * FROM Measure.Map WHERE block >= 4093").await;
    assert_eq!(rows.num_rows(), 1);
    assert_eq!(rows.column_by_name("key_0").unwrap().as_primitive::<UInt32Type>().value(0), 1);
    assert_eq!(
        rows.column_by_name("timestamp")
            .unwrap()
            .as_primitive::<arrow::datatypes::TimestampMillisecondType>()
            .value(0),
        4_096_000
    );
}

#[tokio::test]
async fn a_point_schema_never_captures_history() {
    let (_directory, store) = stored(2);
    let mut head = crate::session::Head::new(store);
    let hook = Arc::new(crate::tables::tests::BeforeHistory(parking_lot::Mutex::new(Some(
        Box::new(|| panic!("schema discovery captured history")),
    ))));
    let config = head.template_mut().config().take().unwrap();
    *head.template_mut().config() = Some(config.with_extension(Arc::clone(&hook)));
    for sql in ["SELECT value FROM Measure.Map", "SELECT * FROM Measure.Map VERSION AS OF 4095"] {
        let session = head.session(None, 64 << 20).unwrap().unwrap();
        let _ = session.schema(sql, ParamValues::List(Vec::new())).await.unwrap();
        assert!(hook.0.lock().is_some());
    }
}

#[derive(parity_scale_codec::Encode, TypeInfo)]
struct TimedItem {
    timestamp: u32,
}

#[tokio::test]
async fn a_nested_timestamp_is_a_value_field() {
    let declaration = storage_metadata(
        ("Measure", 7),
        "Physical",
        "Map",
        v14::StorageEntryType::Plain(meta_type::<TimedItem>()),
    );
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Map");
    let state = BTreeMap::from([
        (CODE.to_vec(), metadata_code(1, 1, declaration)),
        (key.to_vec(), TimedItem { timestamp: 17 }.encode()),
    ]);
    let states = [state.clone(), state];
    let (_directory, store, headers, mut authority, _) =
        setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
    append(&store, &mut authority, &headers[1], &states[0], &states[1]);
    let mut session = tests::session(&store, 64 << 20).await;
    let batch = tests::rows(&mut session, "SELECT m.value.timestamp FROM Measure.Map AS m").await;
    assert_eq!(batch.column(0).as_primitive::<UInt32Type>().values(), &[17]);
}

#[tokio::test]
async fn surface_contract_preserves_relation_case() {
    let (_directory, store) = stored(2);
    let mut session = tests::session(&store, 64 << 20).await;
    let row = tests::rows(&mut session, "SELECT value FROM Measure.Map WHERE key_0 = 1").await;
    assert_eq!(row.column(0).as_primitive::<UInt32Type>().value(0), 40960);
}

#[tokio::test]
async fn opens_one_file() {
    let (_directory, store) = stored(64);
    let mut session = tests::session(&store, 64 << 20).await;
    // Key 1 changed after the snapshot, key 2 did not. Closing drained through 4095, so 4095
    // is a head block and 4094 a historical one.
    for block in [4095_u32, 4094] {
        for (id, expected) in [(1_u32, block * 10), (2, 2)] {
            let files_read = usize::from(block == 4094 && id == 1);
            let sql = point_at(id, block);
            let row = tests::rows(&mut session, &sql).await;
            assert_eq!(row.num_rows(), 1, "{sql}");
            assert_eq!(row.column(0).as_primitive::<UInt32Type>().value(0), expected);
            // reason: a key's flat row answers the head from the block that wrote it, opening no
            // file; a historical block first reads its closed range's changes file, whose kept
            // fences answer the unchanged key 2 with no reader (SHUKUZO 3.7, 3.11).
            let read = files(&mut session, &sql).await;
            assert_eq!(read.len(), files_read, "{sql} read {read:?}");
        }
    }
}

/// SQL reads of closed history mint no identity: a historical point read and a change read over
/// the closed changes complete while the test holds the identity registry, which minting takes,
/// and leave the registry and the footprint as they found them, so every share ends with the
/// statement. How many identities each read shares is the store's, which its tests count.
#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "the test owns the thread that queries while it holds the identity registry."
)]
async fn reads_mint_no_identity_and_share_an_entrys_files_once() {
    let (_directory, store) = stored(64);
    let registry = |store: &Store| {
        store
            .identities()
            .iter()
            .map(|(hash, identity)| (*hash, identity.as_ptr()))
            .collect::<BTreeMap<_, _>>()
    };
    let (before, footprint) = (registry(&store), store.footprint());
    let owners = store.identities().values().map(std::sync::Weak::strong_count).sum::<usize>();
    let read = {
        let store = Arc::clone(&store);
        move || {
            tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap().block_on(
                async {
                    let session = tests::session(&store, 64 << 20).await;
                    for sql in [
                        point_at(1, 4094),
                        point_at(2, 4094),
                        "SELECT count(*) FROM table_changes('Measure.Map', 4094, 4095)".to_owned(),
                    ] {
                        let (plan, _) = session
                            .prepare(&sql, ParamValues::List(Vec::new()), false)
                            .await
                            .unwrap();
                        let batches =
                            DataFrame::new(session.state().clone(), plan).collect().await.unwrap();
                        assert_eq!(
                            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                            1,
                            "{sql}"
                        );
                    }
                },
            )
        }
    };
    // reason: the receiver outlives the scope's join, so a reader released after the timeout
    // still delivers its result.
    let (sent, received) = std::sync::mpsc::sync_channel(1);
    let read = std::thread::scope(|scope| {
        // reason: the guard lives inside the scope, so a timed-out query is released by the
        // unwinding guard before the scope joins it.
        let guard = store.identities();
        let _ = scope.spawn(move || {
            read();
            sent.send(()).unwrap();
        });
        let read = received.recv_timeout(core::time::Duration::from_secs(10));
        drop(guard);
        read
    });
    read.expect("queries complete while the identity registry is held");
    assert_eq!(registry(&store), before);
    assert_eq!(store.footprint(), footprint);
    // reason: the registry holds each identity weakly, so its strong count is its owners.
    assert_eq!(
        store.identities().values().map(std::sync::Weak::strong_count).sum::<usize>(),
        owners,
        "every share ends with its statement"
    );
}

#[tokio::test]
async fn version_read_deduplicates_authenticated_overlapping_changes() {
    use crate::history::tests::Tree;
    let declaration = shukuzo_test_support::runtime::pallets_metadata(vec![v14::PalletMetadata {
        name: "Measure",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Physical",
            entries: vec![v14::StorageEntryMetadata {
                name: "Map",
                modifier: v14::StorageEntryModifier::Optional,
                ty: v14::StorageEntryType::Map {
                    hashers: vec![v14::StorageHasher::Blake2_128Concat],
                    key: meta_type::<u32>(),
                    value: meta_type::<Tree>(),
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
    }]);
    let code = metadata_code(1, 1, declaration);
    let metadata =
        shukuzo_store::runtime::Code::new(&code, &shukuzo_test_support::runtime::executor())
            .unwrap()
            .metadata()
            .unwrap();
    let identity = metadata.identity();
    let states: Vec<_> = [4093_u32, 4094, 4095]
        .into_iter()
        .map(|block| {
            BTreeMap::from([
                (CODE.to_vec(), code.clone()),
                (key(1), Tree::Next(Box::new(Tree::Leaf(block * 10))).encode()),
            ])
        })
        .collect();
    let (_directory, store, proven, _) = tests::closed(states, Default::default(), None, &[]);
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Map");
    let entry = Entry::Main(Entry::of(&prefix).into_owned());
    let kind = Kind::Storage(file::Storage::Changes(entry.clone()));
    let range = file::Range::Changes(4094..=4094);
    let encoded = Tree::Next(Box::new(Tree::Leaf(40_940))).encode();
    let mut payload = vec![1];
    payload.extend(u32::try_from(encoded.len()).unwrap().to_le_bytes());
    payload.extend(encoded);
    let budget = proven.budget().unwrap();
    let row = file::Row::new(&key(1), 4094, &payload, budget.limit()).unwrap();
    let _ =
        shukuzo_store::close::testing::record_rows(&store, &kind, &range, &[row], budget).unwrap();
    let files = store.files(Some(core::slice::from_ref(&entry)), 4093, 4095).unwrap();
    assert_eq!(
        files
            .iter()
            .filter(|shukuzo_store::testing::KeptFile { kind, from: _, file: _ }| matches!(kind, Kind::Storage(file::Storage::Changes(found)) if found == &entry))
            .count(),
        2
    );

    let mut session = tests::session(&store, 64 << 20).await;
    let sql = r#"SELECT block, value FROM "Measure"."Map" VERSION AS OF 4094"#;
    let row = tests::rows(&mut session, sql).await;
    assert_eq!(row.num_rows(), 1, "{sql}");
    assert_eq!(row.column(0).as_primitive::<UInt32Type>().value(0), 4094);
    assert_eq!(
        tests::opaque(row.column(1)),
        [(Tree::Next(Box::new(Tree::Leaf(40_940))).encode(), identity)]
    );
}

#[tokio::test]
async fn full_map_decodes_only_each_keys_latest_version() {
    let (_directory, store) = stored(256);
    let mut session = tests::session(&store, 16 << 20).await;
    for block in [4093, 4094, 4095, 4096] {
        let sql = format!(
            r#"SELECT key_0, value FROM "Measure"."Map" VERSION AS OF {block} ORDER BY key_0"#
        );
        let rows = tests::rows(&mut session, &sql).await;
        assert_eq!(rows.num_rows(), 256);
        let keys = rows.column(0).as_primitive::<UInt32Type>();
        let values = rows.column(1).as_primitive::<UInt32Type>();
        for (row, key) in (0..256).enumerate() {
            assert_eq!(keys.value(row), key);
            assert_eq!(values.value(row), if key == 1 && block > 4093 { block * 10 } else { key });
        }
        // reason: a scan reads the same files at the head as at a closed block.
        if block >= 4095 {
            let closed =
                r#"SELECT key_0, value FROM "Measure"."Map" VERSION AS OF 4094 ORDER BY key_0"#;
            assert!(
                files(&mut session, &sql).await.is_subset(&files(&mut session, closed).await),
                "head scan {sql}"
            );
        }
    }
}

/// The bytes each file scan of the executed plan of `sql` read.
async fn metric(session: &mut crate::session::Session, sql: &str, name: &str) -> Vec<f64> {
    let explained = tests::rows(session, &format!("EXPLAIN ANALYZE {sql}")).await;
    counters(&explained, name)
}

/// The operators in the plans of `sql`, outermost first.
pub(crate) async fn operators(session: &mut crate::session::Session, sql: &str) -> Vec<String> {
    let explained = tests::rows(session, &format!("EXPLAIN {sql}")).await;
    let plans = explained.column(1).as_string::<i32>();
    (0..plans.len())
        .flat_map(|row| plans.value(row).lines())
        .map(|line| line.trim_start().split(':').next().unwrap_or_default().to_owned())
        .collect()
}

pub(crate) fn counters(explained: &RecordBatch, name: &str) -> Vec<f64> {
    let marker = format!("{name}=");
    let plans = explained.column(1).as_string::<i32>();
    let mut bytes = Vec::new();
    for row in 0..plans.len() {
        for (at, _) in plans.value(row).match_indices(&marker) {
            let text = &plans.value(row)[at + marker.len()..];
            let end = text.find([',', ']']).unwrap();
            let (number, unit) = text[..end].split_once(' ').unwrap_or((&text[..end], "B"));
            let scale = match unit {
                "B" => 1.0,
                "K" => 1e3,
                "M" => 1e6,
                other => panic!("unit {other}"),
            };
            bytes.push(number.parse::<f64>().unwrap() * scale);
        }
    }
    bytes
}

fn file_bytes(directory: &Path, store: &Store, entry: Entry) -> u64 {
    let snapshot = store
        .files(Some(&[entry]), 4093, 4094)
        .unwrap()
        .into_iter()
        .find(|shukuzo_store::testing::KeptFile { kind, from: _, file: _ }| {
            matches!(kind, Kind::Storage(file::Storage::Snapshot(_)))
        })
        .unwrap()
        .file;
    std::fs::metadata(directory.join(snapshot.name())).unwrap().len()
}

#[tokio::test]
async fn reads_only_located_pages() {
    let (directory, store) = stored(100_000);
    let entry = Entry::Main(
        Entry::of(&frame_decode::storage::encode_storage_key_prefix("Physical", "Map"))
            .into_owned(),
    );
    let bound = file_bytes(directory.path(), &store, entry.clone());
    let mut session = tests::session(&store, 64 << 20).await;
    let id = 80_007;
    // reason: the flat row serves the head block 4095, reading no file page.
    let row = tests::rows(&mut session, &point(id)).await;
    assert_eq!(row.column(0).as_primitive::<UInt32Type>().value(0), id);
    assert!(
        metric(&mut session, &point(id), "bytes_scanned").await.iter().all(|bytes| *bytes == 0.0)
    );
    assert!(
        metric(&mut session, &point(id), "payloads_read")
            .await
            .iter()
            .all(|payloads| *payloads == 0.0)
    );
    // reason: an unchanged key's flat row answers 4094 too; key 1, written at 4095, reads its
    // version at 4094 from the located page of its range's changes file.
    let historical = point_at(1, 4094);
    let row = tests::rows(&mut session, &historical).await;
    assert_eq!(row.column(0).as_primitive::<UInt32Type>().value(0), 40_940);
    // reason: the version is inline in the located Keys page, which the store's cache holds by
    // then; the read visits that one page and decodes no other.
    let counted = tests::rows(&mut session, &format!("EXPLAIN ANALYZE {historical}")).await;
    assert_eq!(counters(&counted, "payloads_read"), vec![0.0]);
    assert_eq!(counters(&counted, "payloads_cached"), vec![1.0]);
    let scans = counters(&counted, "bytes_scanned");
    assert_ne!(scans, Vec::<f64>::new());
    for bytes in scans {
        assert!(bytes < bound as f64, "point read {bytes} bytes of {bound}");
    }
}

#[tokio::test]
async fn version_key_reads_within_its_file_in_a_small_pool() {
    let count = 8192_u32;
    let first: BTreeMap<_, _> =
        core::iter::once((CODE.to_vec(), metadata_code(1, 1, declaration())))
            .chain((0..count).map(|id| (key(id), id.encode())))
            .collect();
    let mut states = vec![first];
    for block in 4094..=4096_u32 {
        let mut state = states.last().unwrap().clone();
        state.extend((0..count).map(|id| (key(id), (block * 10 + id).encode())));
        states.push(state);
    }
    let (directory, mut store, headers, mut authority, _) =
        setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
    let chain = Arc::clone(store.chain());
    for point in 1..states.len() {
        append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
    }
    let _ = tests::close(&store);
    let entry = Entry::Main(
        Entry::of(&frame_decode::storage::encode_storage_key_prefix("Physical", "Map"))
            .into_owned(),
    );
    let changes = store
        .files(Some(&[entry]), 4093, 4096)
        .unwrap()
        .into_iter()
        .find(|shukuzo_store::testing::KeptFile { kind, from: _, file: _ }| {
            matches!(kind, Kind::Storage(file::Storage::Changes(_)))
        })
        .unwrap()
        .file;
    let bound = std::fs::metadata(directory.path().join(changes.name())).unwrap().len();
    assert!(bound > 64 << 10);
    let mut session = tests::session(&store, 1 << 20).await;
    let metadata = tests::rows(&mut session, &point(1).replace("SELECT value", "SELECT key_0"))
        .await
        .schema()
        .field(0)
        .metadata()
        .clone();
    for block in [4094, 4095] {
        for id in [1_u32, 8007, count + 1] {
            let sql = format!(
                "SELECT key_0, value FROM Measure.Map VERSION AS OF {block} WHERE key_0 = {id}"
            );
            let row = tests::rows(&mut session, &sql).await;
            let present = id < count;
            assert_eq!(row.num_rows(), usize::from(present), "{sql}");
            assert_eq!(row.schema().field(0).metadata(), &metadata);
            if present {
                assert_eq!(row.column(0).as_primitive::<UInt32Type>().value(0), id);
            }
            if present {
                assert_eq!(row.column(1).as_primitive::<UInt32Type>().value(0), block * 10 + id);
            }
            drop(session);
            drop(store);
            store = Store::open_existing(
                directory.path(),
                Arc::clone(&chain),
                shukuzo_store::Resources {
                    hasher: shukuzo_store::SeedableRandomState::fixed(),
                    effects: shukuzo_store::sync::testing::observed,
                    budgets: shukuzo_store::Budgets { cache_bytes: 64 << 20 },
                },
            )
            .unwrap();
            session = tests::session(&store, 1 << 20).await;
            let explained = tests::rows(&mut session, &format!("EXPLAIN ANALYZE {sql}")).await;
            let scans = counters(&explained, "bytes_scanned");
            assert!(!present || !scans.is_empty(), "{sql}: no file scan metric");
            let scanned = scans.iter().sum::<f64>();
            assert!(scanned < bound as f64, "{sql}: {scanned} >= {bound}");
            if block == 4094 && present {
                assert!(scanned > 0.0, "{sql}: no cold file bytes");
                let pages = counters(&explained, "payloads_read");
                assert!(pages.iter().sum::<f64>() > 0.0, "{sql}: no cold pages");
            }
        }
    }
}

#[tokio::test]
async fn version_predicates_preserve_canonical_key_domains() {
    use shukuzo_core::storage::KeyBatch;

    let cases = [
        (
            meta_type::<Option<u32>>(),
            vec![None::<u32>.encode(), Some(0_u32).encode(), Some(1_u32).encode()],
            Some(100_u32).encode(),
            Vec::new(),
        ),
        (
            meta_type::<Result<u32, u32>>(),
            vec![Ok::<u32, u32>(0).encode(), Err::<u32, u32>(0).encode()],
            Err::<u32, u32>(100).encode(),
            Vec::new(),
        ),
        (
            meta_type::<Result<String, u32>>(),
            vec![Ok::<String, u32>("present".into()).encode(), Err::<String, u32>(0).encode()],
            Ok::<String, u32>("absent".into()).encode(),
            (0..100_000_u32).map(|id| Ok::<String, u32>(id.to_string()).encode()).collect(),
        ),
    ];
    for (key_type, present, absent, padding) in cases {
        let declaration = || {
            storage_metadata(
                ("Measure", 7),
                "Physical",
                "Map",
                v14::StorageEntryType::Map {
                    hashers: vec![v14::StorageHasher::Blake2_128Concat],
                    key: key_type,
                    value: meta_type::<u32>(),
                },
            )
        };
        let code = metadata_code(1, 1, declaration());
        let metadata = shukuzo_store::runtime::Metadata::new(&declaration().encode()).unwrap();
        let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Map");
        let state: BTreeMap<_, _> = core::iter::once((CODE.to_vec(), code))
            .chain(present.iter().enumerate().map(|(index, encoded)| {
                (
                    [&prefix[..], &blake2_128(encoded), encoded].concat(),
                    (index as u32 + 10).encode(),
                )
            }))
            .chain(padding.iter().map(|encoded| {
                ([&prefix[..], &blake2_128(encoded), encoded].concat(), 0_u32.encode())
            }))
            .collect();
        let states = vec![state; 3];
        let (directory, store, headers, mut authority, _) =
            setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
        for point in 1..states.len() {
            append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
        }
        let _ = tests::close(&store);
        let bound = (!padding.is_empty()).then(|| {
            file_bytes(directory.path(), &store, Entry::Main(Entry::of(&prefix).into_owned()))
        });
        let storage = store
            .storage(&metadata, &Entry::Main(Entry::of(&prefix).into_owned()))
            .unwrap()
            .unwrap();
        let session = tests::session(&store, 1 << 20).await;
        for (index, encoded) in present.iter().chain(core::iter::once(&absent)).enumerate() {
            let suffix = [&blake2_128(encoded)[..], encoded.as_slice()].concat();
            let keys = KeyBatch::new(
                storage.keys(),
                storage.hashers(),
                &[&suffix],
                &mut shukuzo_core::memory::Charge::default(),
            )
            .unwrap();
            let (_, column) = keys.columns().next().unwrap();
            let mut charge = shukuzo_core::memory::Charge::default();
            let declaration = shukuzo_core::schema::alignment::Declaration::new_charged(
                storage.types(),
                0,
                &mut charge,
            )
            .unwrap();
            let domain =
                shukuzo_core::schema::alignment::Domain::new_charged(&[declaration], &mut charge)
                    .unwrap();
            let column = domain.project(&Arc::clone(column)).unwrap();
            let argument = ScalarValue::try_from_array(&column, 0).unwrap();
            let (sql, parameters) = if argument.is_null() {
                (
                    "SELECT value FROM Measure.Map VERSION AS OF 4095 WHERE key_0 IS NULL",
                    ParamValues::List(Vec::new()),
                )
            } else {
                (
                    "SELECT value FROM Measure.Map VERSION AS OF 4095 WHERE key_0 = $1",
                    vec![argument.clone()].into(),
                )
            };
            let plan = session.prepare(sql, parameters.clone(), false).await.unwrap().0;
            let fields = Arc::new(plan.schema().as_arrow().clone());
            let batches = DataFrame::new(session.state().clone(), plan).collect().await.unwrap();
            let row = arrow::compute::concat_batches(&fields, &batches).unwrap();
            let found = index < present.len();
            assert_eq!(row.num_rows(), usize::from(found), "{sql}");
            if found {
                assert_eq!(
                    row.column(0).as_primitive::<UInt32Type>().value(0),
                    index as u32 + 10,
                    "{sql}"
                );
            }
            if let Some(bound) = bound {
                let explain = format!("EXPLAIN ANALYZE {sql}");
                let plan = session.prepare(&explain, parameters, false).await.unwrap().0;
                let rows = DataFrame::new(session.state().clone(), plan).collect().await.unwrap();
                let scanned = counters(&rows[0], "bytes_scanned");
                assert!(!found || !scanned.is_empty(), "{sql}: no file scan metric");
                for bytes in scanned {
                    assert!(bytes <= bound as f64, "{sql}: {bytes} > {bound}");
                }
            }
        }
    }
}

#[tokio::test]
async fn changes_key_lookup_decodes_only_located_pages() {
    const SIDE: u32 = 64;
    let declaration = storage_metadata(
        ("Measure", 7),
        "Physical",
        "Map",
        v14::StorageEntryType::Map {
            hashers: vec![v14::StorageHasher::Identity; 2],
            key: meta_type::<(u32, u32)>(),
            value: meta_type::<u32>(),
        },
    );
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Map");
    let key = |row: u32, column: u32| [&prefix[..], &row.encode(), &column.encode()].concat();
    let initial: BTreeMap<_, _> =
        core::iter::once((CODE.to_vec(), metadata_code(1, 1, declaration)))
            .chain(
                (0..SIDE)
                    .flat_map(|row| (0..SIDE).map(move |column| (row, column)))
                    .map(|(row, column)| (key(row, column), (row * SIDE + column).encode())),
            )
            .collect();
    let mut changed = initial.clone();
    let _ = changed.insert(key(42, 17), 999_999_u32.encode());
    let states = [initial.clone(), initial, changed];
    let (_directory, store, headers, mut authority, _document) =
        setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    for point in 1..states.len() {
        append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
    }
    while tests::close(&store).is_some() {}
    let mut session = tests::session(&store, 64 << 20).await;
    let table = "table_changes('Measure.Map', 0, 2)";
    let full_sql = format!("SELECT count(*) FROM {table}");
    let full = metric(&mut session, &full_sql, "payloads_read").await;
    assert!(!full.is_empty(), "history scan must expose native counters");
    let full: f64 = full.iter().sum();
    assert!(full > 2.0, "the test data must occupy several native payload units: {full}");
    for (filter, expected, located) in [
        ("key_0 = 42", u64::from(SIDE) + 1, 2.0),
        ("key_0 = 42 AND key_1 = 17", 2, 1.0),
        ("block = 2", 1, 1.0),
        ("block = 2 AND key_0 = 42", 1, 1.0),
        ("block = 2 AND key_0 = 41", 0, 1.0),
        ("key_0 = 999", 0, 0.0),
    ] {
        let sql = format!("SELECT count(*) FROM {table} WHERE {filter}");
        let explained = tests::rows(&mut session, &format!("EXPLAIN ANALYZE {sql}")).await;
        let decoded = counters(&explained, "payloads_read");
        assert!(!decoded.is_empty(), "{sql}: no native payload counter");
        // reason: the full scan above left every page in the store's cache, so the selected
        // pages are taken from it, none decoded again.
        assert_eq!(decoded.iter().sum::<f64>(), 0.0, "{sql}: decoded pages");
        let cached = counters(&explained, "payloads_cached").iter().sum::<f64>();
        if filter == "key_0 = 42 AND key_1 = 17" {
            assert_eq!(cached, located, "{sql}: key seek's native pages");
        } else {
            assert!(cached <= located, "{sql}: cached {cached} native pages");
        }
        assert!(located < full, "{sql}: selected scan must prune payload units");
        let rows = tests::rows(&mut session, &sql).await;
        assert_eq!(
            rows.column(0).as_primitive::<arrow::datatypes::Int64Type>().value(0),
            expected as i64,
            "{sql}"
        );
    }
    for (filter, expected) in
        [("h.key_0 = 42 OR h.key_0 = 43", 2 * u64::from(SIDE) + 1), ("key_0 IS NULL", 0)]
    {
        let sql = format!("SELECT count(*) FROM {table} AS h WHERE {filter}");
        let rows = tests::rows(&mut session, &sql).await;
        assert_eq!(
            rows.column(0).as_primitive::<arrow::datatypes::Int64Type>().value(0),
            expected as i64,
            "{sql}"
        );
    }
    let values = tests::rows(
        &mut session,
        &format!("SELECT block, value FROM {table} WHERE key_0 = 42 AND key_1 = 17 ORDER BY block"),
    )
    .await;
    assert_eq!(values.column(0).as_primitive::<UInt32Type>().values().as_ref(), &[0, 2]);
    assert_eq!(
        values.column(1).as_primitive::<UInt32Type>().values().as_ref(),
        &[42 * SIDE + 17, 999_999]
    );
}

/// A key equality narrows the read whichever way the statement spells the account: its bytes,
/// its address, or `from_ss58` of its address.
#[tokio::test]
async fn an_account_key_narrows_under_every_spelling() {
    const ACCOUNTS: u32 = 4096;
    let declaration = storage_metadata(
        ("Measure", 7),
        "Physical",
        "Map",
        v14::StorageEntryType::Map {
            hashers: vec![v14::StorageHasher::Blake2_128Concat],
            key: meta_type::<AccountId32>(),
            value: meta_type::<u32>(),
        },
    );
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Map");
    let account = |id: u32| {
        let mut account = [0; 32];
        account[..4].copy_from_slice(&id.to_le_bytes());
        account
    };
    let key = |id| [&prefix[..], &blake2_128(&account(id)), &account(id)].concat();
    let initial: BTreeMap<_, _> =
        core::iter::once((CODE.to_vec(), metadata_code(1, 1, declaration)))
            .chain((0..ACCOUNTS).map(|id| (key(id), id.encode())))
            .collect();
    let mut changed = initial.clone();
    let _ = changed.insert(key(42), 999_999_u32.encode());
    let states = [initial.clone(), initial, changed];
    let (_directory, store, headers, mut authority, _document) =
        setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    for point in 1..states.len() {
        append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
    }
    while tests::close(&store).is_some() {}
    let mut session = tests::session(&store, 64 << 20).await;
    let address = AccountId32::new(account(42)).to_ss58check();
    let spellings = [
        format!("X'{}'", hex::encode(account(42))),
        format!("'{address}'"),
        format!("from_ss58('{address}')"),
    ];
    // reason: a point read reports the rows the store returned. A history read reports its
    // pages, each decoded once and then taken from the store's cache, so the two counters
    // together are the pages a statement reads.
    for (source, values, measures) in [
        (r#""Measure"."Map" VERSION AS OF 1"#, &[42_u32][..], &["rows_read"][..]),
        (
            "table_changes('Measure.Map', 0, 2)",
            &[42, 999_999],
            &["payloads_read", "payloads_cached"],
        ),
    ] {
        let mut reads = Vec::new();
        for filter in core::iter::once(String::from("value IN (42, 999999)"))
            .chain(spellings.iter().map(|spelling| format!("key_0 = {spelling}")))
        {
            let sql = format!("SELECT value FROM {source} WHERE {filter} ORDER BY value");
            let rows = tests::rows(&mut session, &sql).await;
            assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), values, "{sql}");
            let explained = tests::rows(&mut session, &format!("EXPLAIN ANALYZE {sql}")).await;
            let read: f64 = measures.iter().flat_map(|name| counters(&explained, name)).sum();
            reads.push((files(&mut session, &sql).await, read));
        }
        let [scan, bytes, text, function] = reads.try_into().unwrap();
        assert!(bytes.1 < scan.1, "{source}: the key reads {} of {}", bytes.1, scan.1);
        assert_eq!(text, bytes, "{source}: the address");
        assert_eq!(function, bytes, "{source}: from_ss58");
    }
}

#[tokio::test]
async fn version_key_is_the_source_read() {
    let (_directory, store) = stored(64);
    let mut session = tests::session(&store, 64 << 20).await;
    for block in [4094, 4095] {
        for (id, rows) in [(1_u32, 1), (2, 1), (64, 0)] {
            let sql = format!(
                r#"SELECT value FROM "Measure"."Map" VERSION AS OF {block} WHERE key_0 = {id}"#
            );
            let (plan, _statement) =
                session.prepare(&sql, ParamValues::List(Vec::new()), false).await.unwrap();
            let frame = DataFrame::new(session.state().clone(), plan);
            let physical = frame.clone().create_physical_plan().await.unwrap();
            let display =
                datafusion::physical_plan::displayable(physical.as_ref()).indent(true).to_string();
            let operators: Vec<_> = display.lines().map(str::trim).collect();
            assert_eq!(
                operators.get(1..).unwrap(),
                ["CooperativeExec", "History latest keys"],
                "{sql}"
            );
            assert!(operators.first().unwrap().starts_with("FilterExec"), "{sql}");
            assert_eq!(tests::rows(&mut session, &sql).await.num_rows(), rows, "{sql}");
            assert!(files(&mut session, &sql).await.len() <= 1, "{sql}");
        }
    }
}

#[tokio::test]
async fn wide_storage_keys_and_values_use_numeric_byte_order() {
    use sp_core::U256;

    let declaration = storage_metadata(
        ("Measure", 7),
        "Physical",
        "Map",
        v14::StorageEntryType::Map {
            hashers: vec![v14::StorageHasher::Blake2_128Concat],
            key: meta_type::<U256>(),
            value: meta_type::<U256>(),
        },
    );
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Map");
    let numeric = [U256::from(1_u32), U256::from(256_u32)];
    let state: BTreeMap<_, _> =
        core::iter::once((Vec::from(CODE), metadata_code(1, 1, declaration)))
            .chain(numeric.iter().map(|value| {
                let native = value.encode();
                ([&prefix[..], &blake2_128(&native), native.as_slice()].concat(), native)
            }))
            .collect();
    let states = vec![state; 2];
    let (_directory, store, headers, mut authority, _) =
        setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
    append(&store, &mut authority, &headers[1], &states[0], &states[1]);

    let mut session = tests::session(&store, 64 << 20).await;
    let rows =
        tests::rows(&mut session, "SELECT key_0, value FROM Measure.Map ORDER BY key_0").await;
    assert_eq!(rows.num_rows(), 2);
    for (row, value) in numeric.iter().enumerate() {
        let expected = value.to_big_endian();
        assert_eq!(rows.column(0).as_fixed_size_binary().value(row), expected);
        assert_eq!(rows.column(1).as_fixed_size_binary().value(row), expected);
    }

    let hex = "00".repeat(30);
    let sql = format!("SELECT value FROM Measure.Map WHERE key_0 = X'{hex}0100'");
    let rows = tests::rows(&mut session, &sql).await;
    assert_eq!(rows.num_rows(), 1);
    assert_eq!(rows.column(0).as_fixed_size_binary().value(0), numeric[1].to_big_endian());
}

#[tokio::test]
async fn account_text_comparisons_accept_equivalent_prefixes_and_refuse_bad_text() {
    #[derive(TypeInfo)]
    #[expect(dead_code, reason = "only the declared record shape is read")]
    struct Owner {
        account: AccountId32,
    }

    let declaration = storage_metadata(
        ("Measure", 7),
        "Physical",
        "Map",
        v14::StorageEntryType::Map {
            hashers: vec![v14::StorageHasher::Blake2_128Concat],
            key: meta_type::<AccountId32>(),
            value: meta_type::<Owner>(),
        },
    );
    let account = AccountId32::new([0x4A; 32]);
    let native = account.encode();
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Map");
    let state = BTreeMap::from([
        (Vec::from(CODE), metadata_code(1, 1, declaration)),
        ([&prefix[..], &blake2_128(&native), native.as_slice()].concat(), native),
    ]);
    let states = vec![state; 2];
    let (_directory, store, headers, mut authority, _) =
        setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
    append(&store, &mut authority, &headers[1], &states[0], &states[1]);

    let first = account.to_ss58check_with_version(Ss58AddressFormat::from(42_u16));
    let second = account.to_ss58check_with_version(Ss58AddressFormat::from(105_u16));
    let mut session = tests::session(&store, 64 << 20).await;
    let selection = format!(
        "SELECT '{first}' = value.account AS a, value.account <> '{second}' AS b, value.account IS NOT DISTINCT FROM '{second}' AS c, value.account IN ('{first}', NULL) AS d FROM Measure.Map WHERE key_0 = '{second}'"
    );
    let rows = tests::rows(&mut session, &selection).await;
    assert_eq!(rows.num_rows(), 1);
    for (column, expected) in [true, false, true, true].into_iter().enumerate() {
        assert_eq!(
            ScalarValue::try_from_array(rows.column(column), 0).unwrap(),
            ScalarValue::Boolean(Some(expected)),
            "{selection}"
        );
    }

    let alias = tests::rows(
        &mut session,
        &format!("WITH a AS (SELECT value.account AS account FROM Measure.Map), b AS (SELECT '{first}' AS address) SELECT b.address IN (a.account) FROM a CROSS JOIN b"),
    ).await;
    assert_eq!(
        ScalarValue::try_from_array(alias.column(0), 0).unwrap(),
        ScalarValue::Boolean(Some(true))
    );

    let statement = tests::session(&store, 64 << 20).await;
    let mut parameter = statement
        .execute(
            "SELECT value.account = $1 FROM Measure.Map WHERE key_0 = $1",
            ParamValues::List(vec![ScalarAndMetadata::new(ScalarValue::Utf8(Some(second)), None)]),
        )
        .await
        .unwrap();
    let rows = parameter.next().unwrap().unwrap();
    assert_eq!(
        ScalarValue::try_from_array(rows.column(0), 0).unwrap(),
        ScalarValue::Boolean(Some(true))
    );
    assert!(parameter.next().is_none());

    let sql = "SELECT value FROM Measure.Map WHERE key_0 = 'wrong'";
    let error = session.prepare(sql, ParamValues::List(Vec::new()), false).await.err().unwrap();
    assert!(format!("{error}").contains("ss58"), "{error}");
}

/// One pallet whose `Map` and `Plain` declare the value of an absent key and whose `Optional`
/// declares none.
fn defaulting() -> RuntimeMetadataPrefixed {
    let map = v14::StorageEntryType::Map {
        hashers: vec![v14::StorageHasher::Blake2_128Concat],
        key: meta_type::<u32>(),
        value: meta_type::<u32>(),
    };
    shukuzo_test_support::runtime::pallets_metadata(vec![v14::PalletMetadata {
        name: "Measure",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Physical",
            entries: vec![
                v14::StorageEntryMetadata {
                    name: "Map",
                    modifier: v14::StorageEntryModifier::Default,
                    ty: map.clone(),
                    default: 7_u32.encode(),
                    docs: Vec::new(),
                },
                v14::StorageEntryMetadata {
                    name: "Optional",
                    modifier: v14::StorageEntryModifier::Optional,
                    ty: map,
                    default: Vec::new(),
                    docs: Vec::new(),
                },
                v14::StorageEntryMetadata {
                    name: "Plain",
                    modifier: v14::StorageEntryModifier::Default,
                    ty: v14::StorageEntryType::Plain(meta_type::<u32>()),
                    default: 9_u32.encode(),
                    docs: Vec::new(),
                },
            ],
        }),
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index: 7,
    }])
}

/// Every row of `batch` as the text of its cells, a null as the empty text.
fn cells(batch: &RecordBatch) -> Vec<Vec<String>> {
    let mut rows = Vec::new();
    for row in 0..batch.num_rows() {
        let cells: Result<Vec<_>, _> =
            batch.columns().iter().map(|column| array_value_to_string(column, row)).collect();
        rows.push(cells.unwrap());
    }
    rows
}

/// A read of one key the state does not hold answers with the value its entry declares for an
/// absent key, in one row that no block wrote: a key never written, a key deleted, and an entry
/// without keys alike. A held key reads its write. An entry that declares no such value, a read
/// of every key and the entry's changes have no such row.
#[tokio::test]
async fn an_absent_key_reads_its_declared_value() {
    let initial = BTreeMap::from([
        (CODE.to_vec(), metadata_code(1, 1, defaulting())),
        (key(0), 10_u32.encode()),
        (key(1), 11_u32.encode()),
    ]);
    let mut changed = initial.clone();
    let _ = changed.insert(key(1), 21_u32.encode());
    let mut removed = changed.clone();
    let _ = removed.remove(&key(0));
    let states = [initial, changed, removed];
    let (_directory, store, headers, mut authority, _document) =
        setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    for point in 1..states.len() {
        append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
    }
    while tests::close(&store).is_some() {}
    let mut session = tests::session(&store, 64 << 20).await;
    let map = r#""Measure"."Map""#;
    let absent =
        tests::rows(&mut session, &format!("SELECT block, timestamp FROM {map} WHERE key_0 = 5"))
            .await;
    assert_eq!(cells(&absent), [["", ""]]);
    let written =
        tests::rows(&mut session, &format!("SELECT block, timestamp FROM {map} WHERE key_0 = 1"))
            .await;
    assert_eq!(written.column(0).as_primitive::<UInt32Type>().values(), &[1]);
    assert_eq!(
        written.column(1).as_primitive::<arrow::datatypes::TimestampMillisecondType>().values(),
        &[1000]
    );
    for (sql, expected) in [
        (
            format!("SELECT key_0, block, hashed, value FROM {map} WHERE key_0 = 5"),
            vec![vec!["5", "", "", "7"]],
        ),
        (
            format!("SELECT key_0, block, value FROM {map} VERSION AS OF 1 WHERE key_0 = 0"),
            vec![vec!["0", "0", "10"]],
        ),
        (
            format!("SELECT key_0, block, value FROM {map} WHERE key_0 = 0"),
            vec![vec!["0", "", "7"]],
        ),
        (format!("SELECT block, value FROM {map} WHERE key_0 = 1"), vec![vec!["1", "21"]]),
        (format!("SELECT count(*) FROM {map} WHERE key_0 = 5"), vec![vec!["1"]]),
        (format!("SELECT value FROM {map} WHERE key_0 = 5 AND value = 7"), vec![vec!["7"]]),
        (format!("SELECT value FROM {map} WHERE key_0 = 5 AND value = 8"), Vec::new()),
        (String::from(r#"SELECT block, value FROM "Measure"."Plain""#), vec![vec!["", "9"]]),
        (String::from(r#"SELECT value FROM "Measure"."Optional" WHERE key_0 = 5"#), Vec::new()),
        (format!("SELECT key_0 FROM {map}"), vec![vec!["1"]]),
        (
            String::from("SELECT value FROM table_changes('Measure.Map', 0, 2) WHERE key_0 = 5"),
            Vec::new(),
        ),
    ] {
        assert_eq!(cells(&tests::rows(&mut session, &sql).await), expected, "{sql}");
    }
}

/// `table_versions` reads one key as it stood at each block the other side of a join on
/// `version` names: whichever side the statement writes first, whichever rows the join keeps,
/// and each block once. A block at which the key is absent reads the value its entry declares,
/// or no row. A statement that names no blocks, a block after the session's and a key left
/// incomplete are refused.
#[tokio::test]
async fn a_join_names_the_blocks_a_key_is_read_at() {
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Optional");
    let optional = [&prefix[..], &blake2_128(&5_u32.encode()), &5_u32.encode()].concat();
    let initial = BTreeMap::from([
        (CODE.to_vec(), metadata_code(1, 1, defaulting())),
        (key(0), 10_u32.encode()),
        (key(1), 11_u32.encode()),
    ]);
    let mut changed = initial.clone();
    let _ = changed.insert(key(1), 21_u32.encode());
    let _ = changed.insert(optional.clone(), 50_u32.encode());
    let mut removed = changed.clone();
    let _ = removed.remove(&key(0));
    let _ = removed.remove(&optional);
    let states = [initial, changed, removed];
    let (_directory, store, headers, mut authority, _document) =
        setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    for point in 1..states.len() {
        append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
    }
    while tests::close(&store).is_some() {}
    let mut session = tests::session(&store, 64 << 20).await;
    let map = "table_versions('Measure.Map')";
    let optional =
        "(SELECT version, value FROM table_versions('Measure.Optional') WHERE key_0 = 5)";
    let twice = format!(
        "SELECT b.n, v.value FROM (VALUES (1), (1), (2)) AS b(n) JOIN {map} v ON v.version = b.n AND v.value > 20 WHERE v.key_0 = 1 ORDER BY b.n"
    );
    for (sql, expected) in [
        (
            format!(
                "SELECT v.version, v.block, v.value FROM (VALUES (0), (1), (2)) AS b(n) JOIN {map} v ON v.version = b.n WHERE v.key_0 = 1 ORDER BY v.version"
            ),
            vec![vec!["0", "0", "11"], vec!["1", "1", "21"], vec!["2", "1", "21"]],
        ),
        (
            format!(
                "SELECT b.number, v.block, v.value FROM {map} v JOIN blocks b ON b.number = v.version WHERE v.key_0 = 0 ORDER BY b.number"
            ),
            vec![vec!["0", "0", "10"], vec!["1", "0", "10"], vec!["2", "", "7"]],
        ),
        (twice.clone(), vec![vec!["1", "21"], vec!["1", "21"], vec!["2", "21"]]),
        (
            format!(
                "SELECT b.n, v.value FROM (VALUES (0), (1), (2)) AS b(n) LEFT JOIN {optional} v ON v.version = b.n ORDER BY b.n"
            ),
            vec![vec!["0", ""], vec!["1", "50"], vec!["2", ""]],
        ),
        (
            format!(
                "SELECT number FROM blocks WHERE number IN (SELECT version FROM {optional}) ORDER BY number"
            ),
            vec![vec!["1"]],
        ),
        (
            String::from(
                "SELECT b.number FROM blocks b WHERE NOT EXISTS (SELECT 1 FROM table_versions('Measure.Optional') v WHERE v.key_0 = 5 AND v.version = b.number) ORDER BY b.number",
            ),
            vec![vec!["0"], vec!["2"]],
        ),
        (
            format!(
                "SELECT v.version, v.value FROM {map} v WHERE v.key_0 = 1 AND v.version IN (SELECT n FROM (VALUES (0), (2)) AS b(n)) ORDER BY v.version"
            ),
            vec![vec!["0", "11"], vec!["2", "21"]],
        ),
        (
            String::from(
                "SELECT count(*), max(v.value) FROM blocks b JOIN table_versions('Measure.Plain') v ON v.version = b.number",
            ),
            vec![vec!["3", "9"]],
        ),
        (
            String::from(
                "SELECT count(*) FROM blocks b JOIN table_versions('Measure.Plain') v ON v.version = b.number",
            ),
            vec![vec!["3"]],
        ),
    ] {
        assert_eq!(cells(&tests::rows(&mut session, &sql).await), expected, "{sql}");
    }
    assert_eq!(metric(&mut session, &twice, "blocks_read").await, [2.0]);
    for (sql, message) in [
        (format!("SELECT value FROM {map} WHERE key_0 = 1"), "this statement names none"),
        (
            format!(
                "SELECT v.value FROM (VALUES (1)) AS b(n) FULL JOIN {map} v ON v.version = b.n WHERE v.key_0 = 1"
            ),
            "this statement names none",
        ),
        (
            format!(
                "SELECT v.value FROM (VALUES (1), (3)) AS b(n) JOIN {map} v ON v.version = b.n WHERE v.key_0 = 1"
            ),
            "Measure.Map requested block 3 above session block 2",
        ),
        (
            format!("SELECT v.value FROM (VALUES (1)) AS b(n) JOIN {map} v ON v.version = b.n"),
            "give each of the 1 key parts of Measure.Map a value",
        ),
    ] {
        let planned =
            session.prepare(&sql, ParamValues::List(Vec::new()), false).await.map(|(plan, _)| plan);
        let error = match planned {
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
async fn cross_join_retains_typed_list_fields() {
    let metadata = storage_metadata(
        ("Measure", 7),
        "Measure",
        "Samples",
        v14::StorageEntryType::Plain(meta_type::<Vec<u16>>()),
    );
    let values = [7_u16, 29];
    let state = BTreeMap::from([
        (Vec::from(CODE), metadata_code(1, 1, metadata)),
        (
            Vec::from(frame_decode::storage::encode_storage_key_prefix("Measure", "Samples")),
            Vec::from(values).encode(),
        ),
    ]);
    let (_directory, store, _, _) = tests::closed(vec![state; 3], Default::default(), None, &[]);
    let session = tests::session(&store, 64 << 20).await;
    let sql = "SELECT a.value AS first, b.value AS second
        FROM Measure.Samples a CROSS JOIN Measure.Samples b";
    let reader = Box::pin(session.execute(sql, ParamValues::List(Vec::new()))).await.unwrap();
    let batches = tokio::task::spawn_blocking(move || reader.collect::<Result<Vec<_>, _>>())
        .await
        .unwrap()
        .unwrap();
    let [batch] = <[RecordBatch; 1]>::try_from(batches).unwrap();
    assert_eq!(batch.num_rows(), 1);
    let DataType::List(item) = batch.column(0).data_type() else { panic!("typed list") };
    assert!(item.metadata().contains_key("scale_type"));
    let first = batch.column(0).as_list::<i32>();
    assert_eq!(first.value(0).as_primitive::<UInt16Type>().values(), &values);
    assert_eq!(batch.column(0), batch.column(1));
}
