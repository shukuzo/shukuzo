use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

use arrow::array::{Array as _, AsArray as _, RecordBatch};
use arrow::datatypes::{DataType, UInt16Type, UInt32Type};
use datafusion::common::ScalarValue;
use datafusion::common::metadata::ScalarAndMetadata;
use datafusion::dataframe::DataFrame;
use frame_metadata::{RuntimeMetadataPrefixed, v14};
use parity_scale_codec::Encode as _;
use scale_info::TypeInfo;
use shukuzo_core::merkle::Entry;
use shukuzo_store::Store;
use shukuzo_store::file::{self, Kind};
use sp_core::crypto::{AccountId32, Ss58AddressFormat, Ss58Codec as _};
use sp_core::hashing;
use sp_storage::well_known_keys;

use crate::history::tests::{self, Tree, runtimes};

fn declaration() -> RuntimeMetadataPrefixed {
    shukuzo_test_support::runtime::pallets_metadata(vec![tests::pallet(
        ("Measure", 7),
        "Physical",
        vec![tests::entry(
            "Map",
            v14::StorageEntryType::Map {
                hashers: vec![v14::StorageHasher::Blake2_128Concat],
                key: scale_info::meta_type::<u32>(),
                value: scale_info::meta_type::<u32>(),
            },
            None,
        )],
    )])
}

fn key(id: u32) -> Vec<u8> {
    tests::map_key("Physical", id)
}

/// The distinct kept files the executed plan of `sql` read.
async fn files(session: &mut crate::session::Session, sql: &str) -> BTreeSet<String> {
    let _ = session.control().take_files();
    let _ = tests::rows(session, sql).await;
    session.control().take_files()
}

/// A store whose snapshot at 4093 holds keys `0..count` and whose closed changes file changes
/// key 1 in every block through 4095.
pub(crate) fn stored(count: u32) -> (shukuzo_test_utils::directory::Scratch, Arc<Store>) {
    let code = shukuzo_test_support::runtime::metadata_code(1, 1, declaration());
    let first: BTreeMap<_, _> = core::iter::once((well_known_keys::CODE.to_vec(), code))
        .chain((0..count).map(|id| (key(id), id.encode())))
        .collect();
    let mut states = vec![first];
    for number in 4094..=4096_u32 {
        let mut state = states.last().unwrap().clone();
        let _ = state.insert(key(1), (number * 10).encode());
        states.push(state);
    }
    let (directory, store, headers, mut authority, _document) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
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
async fn changes_seek_orders_the_selected_key() {
    let (_directory, store) = stored(2);
    let session = tests::session(&store).await;
    let sql = "SELECT block FROM changes.Measure.Map WHERE block >= 4093 AND key_0 = 1 ORDER BY block DESC LIMIT 2";
    let (plan, stream) = tests::executed(&session, sql).await;
    let display = datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
    assert!(!display.contains("SortExec") && !display.contains("FilterExec"), "{display}");
    let batches = datafusion::physical_plan::common::collect(stream).await.unwrap();
    let rows = arrow::compute::concat_batches(&plan.schema(), &batches).unwrap();
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[4096, 4095]);
}

#[tokio::test]
async fn a_window_checks_the_write_range_before_looking_up_a_key() {
    let (_directory, store) = stored(2);
    let mut session = tests::session(&store).await;
    for sql in [
        "SELECT * FROM Measure.Map",
        "SELECT * FROM Measure.Map WHERE key_0 = 0",
        "SELECT timestamp FROM Measure.Map WHERE key_0 = 1 LIMIT 1",
        "SELECT timestamp FROM Measure.Map WHERE key_0 = 2",
        "SELECT timestamp FROM Measure.Map VERSION AS OF 4095 WHERE key_0 = 1",
    ] {
        let error = session.prepare(sql, Vec::new()).await.err().unwrap();
        let text = crate::error::wording(&error).to_string();
        assert!(
            text.contains("runtime from block 4093")
                && text.contains("4092..=4092")
                && text.contains("headers whose time it cannot state"),
            "{sql}: {text}"
        );
    }
    let rows =
        tests::rows(&mut session, "SELECT key_0, value, block FROM Measure.Map ORDER BY key_0")
            .await;
    assert_eq!(cells(&rows), [["0", "0", "4092"], ["1", "40960", "4096"]]);
    let aliased = tests::rows(
        &mut session,
        "SELECT m.k, m.v, m.b FROM Measure.Map AS m(k,b,t,v) ORDER BY m.k",
    )
    .await;
    assert_eq!(cells(&aliased), cells(&rows));
    let times = tests::rows(&mut session, "SELECT block, timestamp FROM changes.Measure.Map WHERE block >= 4093 AND timestamp >= '1970-01-01T01:08:15Z' ORDER BY block").await;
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
    let mut head = crate::session::tests::Head::new(store);
    let hook = Arc::new(crate::tables::tests::BeforeHistory(parking_lot::Mutex::new(Some(
        Box::new(|| panic!("schema discovery captured history")),
    ))));
    head.state_mut().config_mut().set_extension(Arc::clone(&hook));
    for sql in ["SELECT value FROM Measure.Map", "SELECT * FROM Measure.Map VERSION AS OF 4095"] {
        let session = head.session(None).unwrap().unwrap();
        let _ = session.schema(sql, Vec::new()).await.unwrap();
        assert!(hook.0.lock().is_some());
    }
}

#[derive(parity_scale_codec::Encode, TypeInfo)]
struct TimedItem {
    timestamp: u32,
}

#[tokio::test]
async fn a_nested_timestamp_is_a_value_field() {
    let declaration = shukuzo_test_support::runtime::storage_metadata(
        ("Measure", 7),
        "Physical",
        "Map",
        v14::StorageEntryType::Plain(scale_info::meta_type::<TimedItem>()),
    );
    let key = frame_decode::storage::encode_storage_key_prefix("Physical", "Map");
    let state = BTreeMap::from([
        (
            well_known_keys::CODE.to_vec(),
            shukuzo_test_support::runtime::metadata_code(1, 1, declaration),
        ),
        (key.to_vec(), TimedItem { timestamp: 17 }.encode()),
    ]);
    let states = [state.clone(), state];
    let (_directory, store, headers, mut authority, _) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
    runtimes::append(&store, &mut authority, &headers[1], &states[0], &states[1]);
    let mut session = tests::session(&store).await;
    let batch = tests::rows(&mut session, "SELECT m.value.timestamp FROM Measure.Map AS m").await;
    assert_eq!(batch.column(0).as_primitive::<UInt32Type>().values(), &[17]);
}

#[tokio::test]
async fn version_read_deduplicates_authenticated_overlapping_changes() {
    let declaration = shukuzo_test_support::runtime::pallets_metadata(vec![tests::pallet(
        ("Measure", 7),
        "Physical",
        vec![tests::entry(
            "Map",
            v14::StorageEntryType::Map {
                hashers: vec![v14::StorageHasher::Blake2_128Concat],
                key: scale_info::meta_type::<u32>(),
                value: scale_info::meta_type::<Tree>(),
            },
            None,
        )],
    )]);
    let code = shukuzo_test_support::runtime::metadata_code(1, 1, declaration);
    let states: Vec<_> = [4093_u32, 4094, 4095]
        .into_iter()
        .map(|block| {
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), code.clone()),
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
    let row = file::Row::try_new(&key(1), 4094, &payload, budget.limit()).unwrap();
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

    let mut session = tests::session(&store).await;
    let sql = r#"SELECT block, value FROM "Measure"."Map" VERSION AS OF 4094"#;
    let row = tests::rows(&mut session, sql).await;
    assert_eq!(row.num_rows(), 1, "{sql}");
    assert_eq!(row.column(0).as_primitive::<UInt32Type>().value(0), 4094);
    assert_eq!(tests::opaque(row.column(1)), [Tree::Next(Box::new(Tree::Leaf(40_940))).encode()]);
}

#[tokio::test]
async fn full_map_decodes_only_each_keys_latest_version() {
    let (_directory, store) = stored(256);
    let mut session = tests::session(&store).await;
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
        let missing = point_at(256, block);
        assert_eq!(tests::rows(&mut session, &missing).await.num_rows(), 0);
        assert!(files(&mut session, &missing).await.len() <= 1);
    }
    let row = tests::rows(&mut session, "SELECT value FROM Measure.Map WHERE key_0 = 1").await;
    assert_eq!(row.column(0).as_primitive::<UInt32Type>().value(0), 40960);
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
    let mut session = tests::session(&store).await;
    let id = 80_007;
    // reason: the flat row serves the head block 4095, reading no file page.
    let row = tests::rows(&mut session, &point(id)).await;
    assert_eq!(row.column(0).as_primitive::<UInt32Type>().value(0), id);
    let head = tests::measured(&session, &point(id)).await;
    assert!(tests::metric(&head, "bytes_fetched").iter().all(|bytes| *bytes == 0));
    assert!(tests::metric(&head, "payloads_read").iter().all(|payloads| *payloads == 0));
    // reason: an unchanged key's flat row answers 4094 too; key 1, written at 4095, reads its
    // version at 4094 from the located page of its range's changes file.
    let historical = point_at(1, 4094);
    let row = tests::rows(&mut session, &historical).await;
    assert_eq!(row.column(0).as_primitive::<UInt32Type>().value(0), 40_940);
    // reason: the version is inline in the located Keys page, which the store's cache holds by
    // then; the read visits that one page and decodes no other.
    let counted = tests::measured(&session, &historical).await;
    assert_eq!(tests::metric(&counted, "payloads_read"), vec![0]);
    assert_eq!(tests::metric(&counted, "payloads_cached"), vec![1]);
    let scans = tests::metric(&counted, "bytes_fetched");
    assert_ne!(scans, Vec::<usize>::new());
    for bytes in scans {
        assert!(bytes < bound as usize, "point read {bytes} bytes of {bound}");
    }
}

#[tokio::test]
async fn version_key_reads_within_its_file() {
    let count = 8192_u32;
    let first: BTreeMap<_, _> = core::iter::once((
        well_known_keys::CODE.to_vec(),
        shukuzo_test_support::runtime::metadata_code(1, 1, declaration()),
    ))
    .chain((0..count).map(|id| (key(id), id.encode())))
    .collect();
    let mut states = vec![first];
    for block in 4094..=4096_u32 {
        let mut state = states.last().unwrap().clone();
        state.extend((0..count).map(|id| (key(id), (block * 10 + id).encode())));
        states.push(state);
    }
    let (directory, mut store, headers, mut authority, _) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
    let chain = Arc::clone(store.chain());
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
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
    let mut session = tests::session(&store).await;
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
            crate::boundary::tests::drain();
            store = Store::open_existing(
                directory.path(),
                shukuzo_store::chain::Request::from(Arc::clone(&chain)),
                shukuzo_store::Resources {
                    hasher: shukuzo_store::SeedableRandomState::fixed(),
                    effects: shukuzo_store::sync::testing::observed,
                    budgets: shukuzo_store::Budgets { cache_bytes: 64 << 20 },
                },
            )
            .unwrap();
            session = tests::session(&store).await;
            let explained = tests::measured(&session, &sql).await;
            let scans = tests::metric(&explained, "bytes_fetched");
            assert!(!present || !scans.is_empty(), "{sql}: no file scan metric");
            let scanned = scans.iter().sum::<usize>();
            assert!(scanned < bound as usize, "{sql}: {scanned} >= {bound}");
            if block == 4094 && present {
                assert!(scanned > 0, "{sql}: no cold file bytes");
                let pages = tests::metric(&explained, "payloads_read");
                assert!(pages.iter().sum::<usize>() > 0, "{sql}: no cold pages");
            }
        }
    }
}

#[tokio::test]
async fn version_predicates_preserve_canonical_key_domains() {
    let cases = [
        (
            scale_info::meta_type::<Option<u32>>(),
            vec![None::<u32>.encode(), Some(0_u32).encode(), Some(1_u32).encode()],
            Some(100_u32).encode(),
            Vec::new(),
        ),
        (
            scale_info::meta_type::<Result<u32, u32>>(),
            vec![Ok::<u32, u32>(0).encode(), Err::<u32, u32>(0).encode()],
            Err::<u32, u32>(100).encode(),
            Vec::new(),
        ),
        (
            scale_info::meta_type::<Result<String, u32>>(),
            vec![Ok::<String, u32>("present".into()).encode(), Err::<String, u32>(0).encode()],
            Ok::<String, u32>("absent".into()).encode(),
            (0..10_000_u32).map(|id| Ok::<String, u32>(id.to_string()).encode()).collect(),
        ),
    ];
    for (key_type, present, absent, padding) in cases {
        let declaration = || {
            shukuzo_test_support::runtime::storage_metadata(
                ("Measure", 7),
                "Physical",
                "Map",
                v14::StorageEntryType::Map {
                    hashers: vec![v14::StorageHasher::Blake2_128Concat],
                    key: key_type,
                    value: scale_info::meta_type::<u32>(),
                },
            )
        };
        let code = shukuzo_test_support::runtime::metadata_code(1, 1, declaration());
        let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Map");
        let state: BTreeMap<_, _> = core::iter::once((well_known_keys::CODE.to_vec(), code))
            .chain(present.iter().enumerate().map(|(index, encoded)| {
                (
                    [&prefix[..], &hashing::blake2_128(encoded), encoded].concat(),
                    (index as u32 + 10).encode(),
                )
            }))
            .chain(padding.iter().map(|encoded| {
                ([&prefix[..], &hashing::blake2_128(encoded), encoded].concat(), 0_u32.encode())
            }))
            .collect();
        let states = vec![state; 3];
        let (directory, store, headers, mut authority, _) =
            runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
        runtimes::append_remaining(&store, &mut authority, &headers, &states);
        let _ = tests::close(&store);
        let bound = (!padding.is_empty()).then(|| {
            file_bytes(directory.path(), &store, Entry::Main(Entry::of(&prefix).into_owned()))
        });
        let mut charge = shukuzo_core::memory::Charge::default();
        let view = store.read_view();
        let rows = view
            .declarations(
                shukuzo_store::code::declared::Kind::Storage,
                "Measure",
                "Map",
                4095,
                &mut charge,
            )
            .unwrap();
        let shukuzo_store::code::declared::Held::Typed {
            declared: Some((definition, _)),
            retained: _,
        } = &rows.last().unwrap().1
        else {
            panic!("declared storage");
        };
        let shukuzo_store::code::declared::Definition::Storage { entry: storage, prefix: _ } =
            definition.as_ref()
        else {
            panic!("storage entry");
        };
        let (_, outers) = view
            .outers(
                4095,
                shukuzo_store::code::declared::References::required(
                    &[&storage.root.keys[0]],
                    &storage.definitions,
                ),
                &mut charge,
            )
            .unwrap();
        let binding = shukuzo_core::decode::program::declared::Binding {
            tree: &storage.root.keys[0],
            definitions: &storage.definitions,
            outer: outers.each_ref().map(Option::as_ref),
        };
        let declaration =
            shukuzo_core::schema::alignment::Declaration::bound("key_0", &binding, &mut charge)
                .unwrap();
        let domain =
            shukuzo_core::schema::alignment::Domain::new_charged(&[declaration], &mut charge)
                .unwrap();
        let program = shukuzo_core::decode::program::Program::declared(
            &binding,
            &domain.selection(),
            &mut charge,
        )
        .unwrap();
        let session = tests::session(&store).await;
        for (index, encoded) in present.iter().chain(core::iter::once(&absent)).enumerate() {
            let suffix = [&hashing::blake2_128(encoded)[..], encoded.as_slice()].concat();
            let keys = shukuzo_core::storage::KeyBatch::try_new(
                core::slice::from_ref(&program),
                &[frame_decode::storage::StorageHasher::Blake2_128Concat],
                &[&suffix],
                &mut shukuzo_core::memory::Charge::default(),
            )
            .unwrap();
            let (_, column) = keys.columns().next().unwrap();
            let argument = ScalarValue::try_from_array(column, 0).unwrap();
            let (sql, parameters) = if argument.is_null() {
                ("SELECT value FROM Measure.Map VERSION AS OF 4095 WHERE key_0 IS NULL", Vec::new())
            } else {
                (
                    "SELECT value FROM Measure.Map VERSION AS OF 4095 WHERE key_0 = $1",
                    vec![argument.clone().into()],
                )
            };
            let plan = session.prepare(sql, parameters).await.unwrap().0;
            let frame = DataFrame::new(session.state().clone(), plan);
            let (physical, stream) = tests::execution(frame).await;
            let batches = datafusion::physical_plan::common::collect(stream).await.unwrap();
            let row = arrow::compute::concat_batches(&physical.schema(), &batches).unwrap();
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
                let scanned = tests::metric(&physical, "bytes_fetched");
                assert!(!found || !scanned.is_empty(), "{sql}: no file scan metric");
                for bytes in scanned {
                    assert!(bytes < bound as usize, "{sql}: {bytes} of {bound}");
                }
            }
        }
    }
}

const SIDE: u32 = 64;

#[tokio::test]
async fn changes_key_lookup_decodes_only_located_pages() {
    let declaration = shukuzo_test_support::runtime::storage_metadata(
        ("Measure", 7),
        "Physical",
        "Map",
        v14::StorageEntryType::Map {
            hashers: vec![v14::StorageHasher::Identity; 2],
            key: scale_info::meta_type::<(u32, u32)>(),
            value: scale_info::meta_type::<u32>(),
        },
    );
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Map");
    let key = |row: u32, column: u32| [&prefix[..], &row.encode(), &column.encode()].concat();
    let initial: BTreeMap<_, _> = core::iter::once((
        well_known_keys::CODE.to_vec(),
        shukuzo_test_support::runtime::metadata_code(1, 1, declaration),
    ))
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
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
    while tests::close(&store).is_some() {}
    let mut session = tests::session(&store).await;
    let table = "(SELECT * FROM changes.Measure.Map WHERE block BETWEEN 0 AND 2)";
    let full_sql = format!("SELECT count(value) FROM {table}");
    let full = tests::metric(&tests::measured(&session, &full_sql).await, "payloads_read");
    assert!(!full.is_empty(), "history scan must expose native counters");
    let full: usize = full.iter().sum();
    assert!(full > 2, "the test data must occupy several native payload units: {full}");
    for (filter, expected, located) in [
        ("key_0 = 42", u64::from(SIDE) + 1, 2),
        ("key_0 = 42 AND key_1 = 17", 2, 1),
        ("block = 2", 1, 1),
        ("block = 2 AND key_0 = 42", 1, 1),
        ("block = 2 AND key_0 = 41", 0, 1),
        ("key_0 = 999", 0, 0),
    ] {
        let sql = format!("SELECT count(*) FROM {table} WHERE {filter}");
        let explained = tests::measured(&session, &sql).await;
        let decoded = tests::metric(&explained, "payloads_read");
        assert!(!decoded.is_empty(), "{sql}: no native payload counter");
        // reason: the full scan above left every page in the store's cache, so the selected
        // pages are taken from it, none decoded again.
        assert_eq!(decoded.iter().sum::<usize>(), 0, "{sql}: decoded pages");
        let cached = tests::metric(&explained, "payloads_cached").iter().sum::<usize>();
        if filter == "key_0 = 42 AND key_1 = 17" {
            assert_eq!(cached, located, "{sql}: key seek's native pages");
        } else {
            assert!(cached <= located, "{sql}: cached {cached} native pages");
        }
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

const ACCOUNTS: u32 = 4096;

/// A key equality narrows the read whichever way the statement spells the account: its bytes,
/// its address, or `from_ss58` of its address.
#[tokio::test]
async fn an_account_key_narrows_under_every_spelling() {
    let declaration = shukuzo_test_support::runtime::storage_metadata(
        ("Measure", 7),
        "Physical",
        "Map",
        v14::StorageEntryType::Map {
            hashers: vec![v14::StorageHasher::Blake2_128Concat],
            key: scale_info::meta_type::<AccountId32>(),
            value: scale_info::meta_type::<u32>(),
        },
    );
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Map");
    let account = |id: u32| {
        let mut account = [0; 32];
        account[..4].copy_from_slice(&id.to_le_bytes());
        account
    };
    let key = |id| [&prefix[..], &hashing::blake2_128(&account(id)), &account(id)].concat();
    let initial: BTreeMap<_, _> = core::iter::once((
        well_known_keys::CODE.to_vec(),
        shukuzo_test_support::runtime::metadata_code(1, 1, declaration),
    ))
    .chain((0..ACCOUNTS).map(|id| (key(id), id.encode())))
    .collect();
    let mut changed = initial.clone();
    let _ = changed.insert(key(42), 999_999_u32.encode());
    let states = [initial.clone(), initial, changed];
    let (_directory, store, headers, mut authority, _document) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
    while tests::close(&store).is_some() {}
    let mut session = tests::session(&store).await;
    let owner = AccountId32::new(account(42));
    let address = owner.to_ss58check_with_version(42_u16.into());
    let foreign = owner.to_ss58check_with_version(105_u16.into());
    let spellings = [
        format!("'{address}'"),
        format!("ss58(X'{}')", hex::encode(account(42))),
        format!("ss58(from_ss58('{address}'))"),
    ];
    // reason: a point read reports the rows the store returned. A history read reports its
    // pages, each decoded once and then taken from the store's cache, so the two counters
    // together are the pages a statement reads.
    for (source, values, measures) in [
        (r#""Measure"."Map" VERSION AS OF 1"#, &[42_u32][..], &["rows_read"][..]),
        (
            "(SELECT * FROM changes.Measure.Map WHERE block BETWEEN 0 AND 2)",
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
            let explained = tests::measured(&session, &sql).await;
            let read: usize =
                measures.iter().flat_map(|name| tests::metric(&explained, name)).sum();
            reads.push((files(&mut session, &sql).await, read));
        }
        let [scan, text, from_bytes, round_trip] = reads.try_into().unwrap();
        assert!(text.1 < scan.1, "{source}: the key reads {} of {}", text.1, scan.1);
        assert_eq!(from_bytes, text, "{source}: ss58(bytes)");
        assert_eq!(round_trip, text, "{source}: ss58(from_ss58)");
        let sql = format!("SELECT value FROM {source} WHERE key_0 = '{foreign}'");
        let error = session.prepare(&sql, Vec::new()).await.err().unwrap();
        assert!(shukuzo_core::error::report(&error).contains(&foreign), "{error}");
    }
}

struct PrimitiveU256;
impl TypeInfo for PrimitiveU256 {
    type Identity = Self;
    fn type_info() -> scale_info::Type {
        scale_info::Type::new(
            scale_info::Path::default(),
            Vec::new(),
            scale_info::TypeDef::Primitive(scale_info::TypeDefPrimitive::U256),
            Vec::new(),
        )
    }
}

#[tokio::test]
async fn wide_storage_keys_and_values_use_numeric_byte_order() {
    let declaration = shukuzo_test_support::runtime::storage_metadata(
        ("Measure", 7),
        "Physical",
        "Map",
        v14::StorageEntryType::Map {
            hashers: vec![v14::StorageHasher::Blake2_128Concat],
            key: scale_info::meta_type::<PrimitiveU256>(),
            value: scale_info::meta_type::<PrimitiveU256>(),
        },
    );
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Map");
    let numeric = [sp_core::U256::from(1_u32), sp_core::U256::from(256_u32)];
    let state: BTreeMap<_, _> = core::iter::once((
        Vec::from(well_known_keys::CODE),
        shukuzo_test_support::runtime::metadata_code(1, 1, declaration),
    ))
    .chain(numeric.iter().map(|value| {
        let native = value.encode();
        ([&prefix[..], &hashing::blake2_128(&native), native.as_slice()].concat(), native)
    }))
    .collect();
    let states = vec![state; 2];
    let (_directory, store, headers, mut authority, _) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
    runtimes::append(&store, &mut authority, &headers[1], &states[0], &states[1]);

    let mut session = tests::session(&store).await;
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

#[derive(TypeInfo)]
#[expect(dead_code, reason = "only the declared record shape is read")]
struct Owner {
    account: AccountId32,
}

#[tokio::test]
async fn account_text_comparisons_require_the_chain_prefix_and_refuse_bad_text() {
    let declaration = shukuzo_test_support::runtime::storage_metadata(
        ("Measure", 7),
        "Physical",
        "Map",
        v14::StorageEntryType::Map {
            hashers: vec![v14::StorageHasher::Blake2_128Concat],
            key: scale_info::meta_type::<AccountId32>(),
            value: scale_info::meta_type::<Owner>(),
        },
    );
    let account = AccountId32::new([0x4A; 32]);
    let native = account.encode();
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Map");
    let state = BTreeMap::from([
        (
            Vec::from(well_known_keys::CODE),
            shukuzo_test_support::runtime::metadata_code(1, 1, declaration),
        ),
        ([&prefix[..], &hashing::blake2_128(&native), native.as_slice()].concat(), native),
    ]);
    let states = vec![state; 2];
    let (_directory, store, headers, mut authority, _) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
    runtimes::append(&store, &mut authority, &headers[1], &states[0], &states[1]);

    let first = account.to_ss58check_with_version(Ss58AddressFormat::from(42_u16));
    let second = account.to_ss58check_with_version(Ss58AddressFormat::from(105_u16));
    let mut session = tests::session(&store).await;
    let selection = format!(
        "SELECT '{first}' = value.account AS a, value.account <> '{first}' AS b, value.account IS NOT DISTINCT FROM '{first}' AS c, value.account IN ('{first}', NULL) AS d FROM Measure.Map WHERE key_0 = '{first}'"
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

    let statement = tests::session(&store).await;
    let rows = statement
        .execute(
            "SELECT value.account = $1 FROM Measure.Map WHERE key_0 = $1",
            vec![ScalarAndMetadata::new(ScalarValue::Utf8(Some(first)), None)],
        )
        .await
        .unwrap();
    assert_eq!(
        ScalarValue::try_from_array(rows.column(0), 0).unwrap(),
        ScalarValue::Boolean(Some(true))
    );

    for sql in [
        format!("SELECT value FROM Measure.Map WHERE key_0 = '{second}'"),
        format!("SELECT from_ss58('{second}')"),
    ] {
        let statement = tests::session(&store).await;
        let error = statement.execute(&sql, Vec::new()).await.unwrap_err();
        let failure = shukuzo_core::error::report(&error);
        assert!(failure.contains(&second), "{sql}: {failure}");
    }
    for (sql, values) in [
        (format!("SELECT value.account = '{second}' FROM Measure.Map"), Vec::new()),
        (
            String::from("SELECT value.account = $1 FROM Measure.Map"),
            vec![ScalarAndMetadata::new(ScalarValue::Utf8(Some(second.clone())), None)],
        ),
    ] {
        let statement = tests::session(&store).await;
        let batch = statement.execute(&sql, values).await.unwrap();
        assert_eq!(
            ScalarValue::try_from_array(batch.column(0), 0).unwrap(),
            ScalarValue::Boolean(Some(false)),
            "{sql}"
        );
    }
    let sql = "SELECT value FROM Measure.Map WHERE key_0 = 'wrong'";
    let error = session.prepare(sql, Vec::new()).await.err().unwrap();
    assert!(format!("{error}").contains("ss58"), "{error}");
}

/// Every row of `batch` as the text of its cells, a null as the empty text.
pub(crate) fn cells(batch: &RecordBatch) -> Vec<Vec<String>> {
    let mut rows = Vec::new();
    for row in 0..batch.num_rows() {
        let cells: Result<Vec<_>, _> = batch
            .columns()
            .iter()
            .map(|column| arrow::util::display::array_value_to_string(column, row))
            .collect();
        rows.push(cells.unwrap());
    }
    rows
}

/// Point reads return only present keys, identically under equality, `IN`, and full scan;
/// absent keys and removed keys return zero rows.
#[tokio::test]
async fn absent_keys_return_zero_rows_identically_across_predicates() {
    let map = v14::StorageEntryType::Map {
        hashers: vec![v14::StorageHasher::Blake2_128Concat],
        key: scale_info::meta_type::<u32>(),
        value: scale_info::meta_type::<u32>(),
    };
    let metadata = shukuzo_test_support::runtime::pallets_metadata(vec![tests::pallet(
        ("Measure", 7),
        "Physical",
        vec![
            tests::entry("Map", map.clone(), Some(7_u32.encode())),
            tests::entry("Optional", map, None),
            tests::entry(
                "Plain",
                v14::StorageEntryType::Plain(scale_info::meta_type::<u32>()),
                Some(9_u32.encode()),
            ),
        ],
    )]);
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Optional");
    let optional = [&prefix[..], &hashing::blake2_128(&5_u32.encode()), &5_u32.encode()].concat();
    let initial = BTreeMap::from([
        (
            well_known_keys::CODE.to_vec(),
            shukuzo_test_support::runtime::metadata_code(1, 1, metadata),
        ),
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
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
    while tests::close(&store).is_some() {}
    let mut session = tests::session(&store).await;
    let map = r#""Measure"."Map""#;
    let written =
        tests::rows(&mut session, &format!("SELECT block, timestamp FROM {map} WHERE key_0 = 1"))
            .await;
    assert_eq!(written.column(0).as_primitive::<UInt32Type>().values(), &[1]);
    assert_eq!(
        written.column(1).as_primitive::<arrow::datatypes::TimestampMillisecondType>().values(),
        &[1000]
    );
    for (sql, expected) in [
        (format!("SELECT key_0, block, value FROM {map} WHERE key_0 = 5"), Vec::new()),
        (format!("SELECT key_0, block, value FROM {map} WHERE key_0 IN (5)"), Vec::new()),
        (
            format!("SELECT key_0, block, value FROM {map} VERSION AS OF 1 WHERE key_0 = 0"),
            vec![vec!["0", "0", "10"]],
        ),
        (format!("SELECT key_0, block, value FROM {map} WHERE key_0 = 0"), Vec::new()),
        (format!("SELECT block, value FROM {map} WHERE key_0 = 1"), vec![vec!["1", "21"]]),
        (format!("SELECT count(*) FROM {map} WHERE key_0 = 5"), vec![vec!["0"]]),
        (format!("SELECT value FROM {map} WHERE key_0 = 5 AND value = 7"), Vec::new()),
        (String::from(r#"SELECT block, value FROM "Measure"."Plain""#), Vec::new()),
        (String::from(r#"SELECT value FROM "Measure"."Optional" WHERE key_0 = 6"#), Vec::new()),
        (format!("SELECT key_0 FROM {map}"), vec![vec!["1"]]),
        (
            String::from(
                "SELECT value FROM changes.Measure.Map WHERE block BETWEEN 0 AND 2 AND key_0 = 5",
            ),
            Vec::new(),
        ),
    ] {
        assert_eq!(cells(&tests::rows(&mut session, &sql).await), expected, "{sql}");
    }
}

fn samples(values: [u16; 2]) -> (shukuzo_test_utils::directory::Scratch, Arc<Store>) {
    let metadata = shukuzo_test_support::runtime::storage_metadata(
        ("Measure", 7),
        "Measure",
        "Samples",
        v14::StorageEntryType::Plain(scale_info::meta_type::<Vec<u16>>()),
    );
    let state = BTreeMap::from([
        (
            Vec::from(well_known_keys::CODE),
            shukuzo_test_support::runtime::metadata_code(1, 1, metadata),
        ),
        (
            Vec::from(frame_decode::storage::encode_storage_key_prefix("Measure", "Samples")),
            Vec::from(values).encode(),
        ),
    ]);
    let (directory, store, _, _) = tests::closed(vec![state; 3], Default::default(), None, &[]);
    (directory, store)
}

#[tokio::test]
async fn subscripts_of_qualified_calls_read_the_result() {
    let (_directory, store) = samples([7, 29]);
    let mut session = tests::session(&store).await;
    for call in ["Measure.Samples()", "(Measure.Samples())"] {
        let batch = tests::rows(&mut session, &format!("SELECT {call}[2]")).await;
        assert_eq!(
            ScalarValue::try_from_array(batch.column(0), 0).unwrap(),
            ScalarValue::UInt16(Some(29))
        );
    }
}

#[tokio::test]
async fn cross_join_retains_typed_list_fields() {
    let values = [7_u16, 29];
    let (_directory, store) = samples(values);
    let session = tests::session(&store).await;
    let sql = "SELECT a.value AS first, b.value AS second
        FROM Measure.Samples a CROSS JOIN Measure.Samples b";
    let batch = session.execute(sql, Vec::new()).await.unwrap();
    assert_eq!(batch.num_rows(), 1);
    let DataType::List(item) = batch.column(0).data_type() else { panic!("typed list") };
    assert_eq!(item.data_type(), &DataType::UInt16);
    assert!(!item.metadata().contains_key("scale_type"));
    assert!(!item.metadata().contains_key("scale_path"));
    let first = batch.column(0).as_list::<i32>();
    assert_eq!(first.value(0).as_primitive::<UInt16Type>().values(), &values);
    assert_eq!(batch.column(0), batch.column(1));
}

#[tokio::test]
async fn accounts_read_as_utf8_at_every_depth_and_refuse_missing_ss58_format() {
    let declaration = shukuzo_test_support::runtime::storage_metadata(
        ("Measure", 7),
        "Physical",
        "Map",
        v14::StorageEntryType::Map {
            hashers: vec![v14::StorageHasher::Blake2_128Concat],
            key: scale_info::meta_type::<AccountId32>(),
            value: scale_info::meta_type::<Owner>(),
        },
    );
    let account = AccountId32::new([0x4A; 32]);
    let native = account.encode();
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Map");
    let state = BTreeMap::from([
        (
            Vec::from(well_known_keys::CODE),
            shukuzo_test_support::runtime::metadata_code(1, 1, declaration),
        ),
        ([&prefix[..], &hashing::blake2_128(&native), native.as_slice()].concat(), native),
    ]);
    let states = vec![state; 2];
    let (_directory, store, headers, mut authority, _) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
    runtimes::append(&store, &mut authority, &headers[1], &states[0], &states[1]);

    let first = account.to_ss58check_with_version(Ss58AddressFormat::from(42_u16));
    let second = account.to_ss58check_with_version(Ss58AddressFormat::from(105_u16));
    let mut session = tests::session(&store).await;
    let rows = tests::rows(
        &mut session,
        &format!("SELECT key_0, value.account FROM Measure.Map WHERE key_0 = '{first}'"),
    )
    .await;
    assert_eq!(rows.num_rows(), 1);
    assert_eq!(rows.schema().field(0).data_type(), &DataType::Utf8);
    assert_eq!(rows.schema().field(1).data_type(), &DataType::Utf8);
    assert!(
        rows.schema().field(0).metadata().is_empty(),
        "{:?}",
        rows.schema().field(0).metadata()
    );
    assert!(
        rows.schema().field(1).metadata().is_empty(),
        "{:?}",
        rows.schema().field(1).metadata()
    );
    assert!(!rows.schema().metadata().contains_key("shukuzo.ss58_format"));
    assert_eq!(rows.column(0).as_string::<i32>().value(0), first);
    assert_eq!(rows.column(1).as_string::<i32>().value(0), first);

    let ordinary =
        tests::rows(&mut session, &format!("SELECT value.account = '{second}' FROM Measure.Map"))
            .await;
    assert_eq!(
        ScalarValue::try_from_array(ordinary.column(0), 0).unwrap(),
        ScalarValue::Boolean(Some(false))
    );

    let (_no_fmt_dir, no_fmt_store, _, _) =
        tests::closed(vec![states[0].clone(); 3], Default::default(), None, &[]);
    let mut no_fmt = tests::session(&no_fmt_store).await;
    let blocks = tests::rows(&mut no_fmt, "SELECT block FROM blocks WHERE block = 4094").await;
    assert_eq!(blocks.num_rows(), 1);
    let error =
        no_fmt.execute("SELECT value.account FROM Measure.Map", Vec::new()).await.unwrap_err();
    let error = shukuzo_core::error::report(&error);
    assert!(
        error.contains("ss58 requires properties.ss58Format in the chain specification"),
        "{error}"
    );
}

#[tokio::test]
async fn fixed_binary_accepts_exact_0x_hex_and_refuses_malformed_text() {
    let declaration = shukuzo_test_support::runtime::storage_metadata(
        ("Measure", 7),
        "Physical",
        "Digest",
        v14::StorageEntryType::Map {
            hashers: vec![v14::StorageHasher::Blake2_128],
            key: scale_info::meta_type::<u32>(),
            value: scale_info::meta_type::<[u8; 4]>(),
        },
    );
    let digest = hashing::blake2_128(&7_u32.encode());
    let value = [0x01_u8, 0x02, 0x03, 0x04];
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Digest");
    let state = BTreeMap::from([
        (
            Vec::from(well_known_keys::CODE),
            shukuzo_test_support::runtime::metadata_code(1, 1, declaration),
        ),
        ([&prefix[..], &digest[..]].concat(), value.encode()),
    ]);
    let (_directory, store, _, _) = tests::closed(vec![state; 3], Default::default(), None, &[]);
    let mut session = tests::session(&store).await;
    for name in ["Measure.Digest", "chain.Measure.Digest"] {
        let sql = format!("SELECT value FROM {name} WHERE key_0 = 7");
        let error = session.prepare(&sql, Vec::new()).await.err().unwrap();
        assert_eq!(
            crate::error::wording(&error).to_string(),
            format!("{name}.key_0 requires the Blake2_128 digest")
        );
    }
    let digest_hex = format!("0x{}", hex::encode(digest));
    let rows = tests::rows(
        &mut session,
        &format!(
            "SELECT key_0, value FROM Measure.Digest \
             WHERE key_0 = '{digest_hex}' AND value = '0x01020304'"
        ),
    )
    .await;
    assert_eq!(rows.num_rows(), 1);
    assert!(
        rows.schema().field(0).metadata().is_empty(),
        "{:?}",
        rows.schema().field(0).metadata()
    );
    assert!(
        rows.schema().field(1).metadata().is_empty(),
        "{:?}",
        rows.schema().field(1).metadata()
    );
    assert_eq!(rows.column(0).as_fixed_size_binary().value(0), digest);
    assert_eq!(rows.column(1).as_fixed_size_binary().value(0), value);

    for list in [
        "value IN ('0x01020304', '0x00000000')",
        "'0x01020304' IN (value, '0x00000000')",
        "'0x01020304' IN ('0x00000000', value)",
    ] {
        let in_list =
            tests::rows(&mut session, &format!("SELECT {list} FROM Measure.Digest")).await;
        assert_eq!(
            ScalarValue::try_from_array(in_list.column(0), 0).unwrap(),
            ScalarValue::Boolean(Some(true)),
            "{list}"
        );
    }

    let sql = "EXPLAIN SELECT value FROM chain.Measure.Digest VERSION AS OF 4095";
    let plan = session.execute(sql, Vec::new()).await.unwrap();
    let details = plan.column(1).as_string::<i32>();
    assert!(details.iter().flatten().any(|line| line.starts_with("Measure.Digest block 4095 ")));

    let param_session = tests::session(&store).await;
    let batch = param_session
        .execute(
            "SELECT value = $1 FROM Measure.Digest",
            vec![ScalarAndMetadata::new(ScalarValue::Utf8(Some(String::from("0x01020304"))), None)],
        )
        .await
        .unwrap();
    assert_eq!(
        ScalarValue::try_from_array(batch.column(0), 0).unwrap(),
        ScalarValue::Boolean(Some(true))
    );

    for bad in [
        "SELECT value FROM Measure.Digest WHERE value = '01020304'",
        "SELECT value FROM Measure.Digest WHERE value = '0x0102'",
        "SELECT value FROM Measure.Digest WHERE value = X'0102'",
        "SELECT value FROM Measure.Digest WHERE X'0102' = value",
        "SELECT value FROM Measure.Digest WHERE X'01020304' IN (value, key_0)",
        "SELECT value FROM Measure.Digest WHERE value = '0xzzzzzzzz'",
        "SELECT value FROM Measure.Digest WHERE key_0 = 'not-hex'",
    ] {
        let statement = tests::session(&store).await;
        assert!(statement.execute(bad, Vec::new()).await.is_err(), "expected refusal for {bad}");
    }
}

#[tokio::test]
async fn value_equality_prefilters_accounts_before_decoding() {
    let declaration = || {
        shukuzo_test_support::runtime::storage_metadata(
            ("Measure", 7),
            "Physical",
            "Owner",
            v14::StorageEntryType::Map {
                hashers: vec![v14::StorageHasher::Blake2_128Concat],
                key: scale_info::meta_type::<AccountId32>(),
                value: scale_info::meta_type::<AccountId32>(),
            },
        )
    };
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Owner");
    let mut state = BTreeMap::from([(
        Vec::from(well_known_keys::CODE),
        shukuzo_test_support::runtime::metadata_code(1, 1, declaration()),
    )]);
    for byte in 0x10_u8..0x1A_u8 {
        let key_account = AccountId32::new([byte; 32]).encode();
        let value_account = AccountId32::new([byte + 0x40; 32]).encode();
        let full =
            [&prefix[..], &hashing::blake2_128(&key_account), key_account.as_slice()].concat();
        let _ = state.insert(full, value_account);
    }
    let states = vec![state; 2];
    let (_directory, store, headers, mut authority, _) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
    runtimes::append(&store, &mut authority, &headers[1], &states[0], &states[1]);

    let target =
        AccountId32::new([0x53; 32]).to_ss58check_with_version(Ss58AddressFormat::from(42_u16));
    let other =
        AccountId32::new([0x55; 32]).to_ss58check_with_version(Ss58AddressFormat::from(42_u16));
    let wrong_prefix =
        AccountId32::new([0x53; 32]).to_ss58check_with_version(Ss58AddressFormat::from(105_u16));
    let mut session = tests::session(&store).await;

    for sql in [
        format!("SELECT count(*) FROM Measure.Owner WHERE value = '{target}'"),
        format!("SELECT count(*) FROM Measure.Owner WHERE '{target}' = value"),
    ] {
        let rows = tests::rows(&mut session, &sql).await;
        assert_eq!(
            ScalarValue::try_from_array(rows.column(0), 0).unwrap(),
            ScalarValue::Int64(Some(1))
        );
    }

    for zero_sql in [
        String::from("SELECT count(*) FROM Measure.Owner WHERE value = 'not-an-ss58'"),
        format!("SELECT count(*) FROM Measure.Owner WHERE value = '{wrong_prefix}'"),
    ] {
        let rows = tests::rows(&mut session, &zero_sql).await;
        assert_eq!(
            ScalarValue::try_from_array(rows.column(0), 0).unwrap(),
            ScalarValue::Int64(Some(0))
        );
    }

    let both = tests::rows(
        &mut session,
        &format!(
            "SELECT count(*) FROM Measure.Owner WHERE value = '{target}' OR value = '{other}'"
        ),
    )
    .await;
    assert_eq!(
        ScalarValue::try_from_array(both.column(0), 0).unwrap(),
        ScalarValue::Int64(Some(2))
    );

    // Non-matching raw bytes must be skipped before SCALE decoding touches them.
    let mut truncated = BTreeMap::from([(
        Vec::from(well_known_keys::CODE),
        shukuzo_test_support::runtime::metadata_code(1, 1, declaration()),
    )]);
    let matching_key = AccountId32::new([0x13; 32]).encode();
    let _ = truncated.insert(
        [&prefix[..], &hashing::blake2_128(&matching_key), matching_key.as_slice()].concat(),
        AccountId32::new([0x53; 32]).encode(),
    );
    let skipped_key = AccountId32::new([0x14; 32]).encode();
    let _ = truncated.insert(
        [&prefix[..], &hashing::blake2_128(&skipped_key), skipped_key.as_slice()].concat(),
        vec![0xFF],
    );
    let truncated_states = vec![truncated; 2];
    let (_trunc_dir, trunc_store, t_headers, mut t_authority, _) =
        runtimes::setup(&truncated_states, serde_json::json!({}), serde_json::json!({}), 4093);
    runtimes::append(
        &trunc_store,
        &mut t_authority,
        &t_headers[1],
        &truncated_states[0],
        &truncated_states[1],
    );
    let mut trunc_session = tests::session(&trunc_store).await;
    let skipped = tests::rows(
        &mut trunc_session,
        &format!("SELECT count(*) FROM Measure.Owner WHERE value = '{target}'"),
    )
    .await;
    assert_eq!(
        ScalarValue::try_from_array(skipped.column(0), 0).unwrap(),
        ScalarValue::Int64(Some(1))
    );
}

#[tokio::test]
async fn value_equality_preserves_widened_runs_and_optional_values() {
    let narrow = shukuzo_test_support::runtime::storage_metadata(
        ("Measure", 7),
        "Physical",
        "Map",
        v14::StorageEntryType::Map {
            hashers: vec![v14::StorageHasher::Blake2_128Concat],
            key: scale_info::meta_type::<u32>(),
            value: scale_info::meta_type::<u16>(),
        },
    );
    let wide = shukuzo_test_support::runtime::storage_metadata(
        ("Measure", 7),
        "Physical",
        "Map",
        v14::StorageEntryType::Map {
            hashers: vec![v14::StorageHasher::Blake2_128Concat],
            key: scale_info::meta_type::<u32>(),
            value: scale_info::meta_type::<u32>(),
        },
    );
    let v1_code = shukuzo_test_support::runtime::metadata_code(1, 1, narrow);
    let v2_code = shukuzo_test_support::runtime::metadata_code(1, 2, wide);
    let mut s0 = BTreeMap::from([(Vec::from(well_known_keys::CODE), v1_code)]);
    let _ = s0.insert(key(1), 1_u16.encode());
    // Block 4094 executes under v1 (u16) and writes the v2 runtime upgrade for block 4095.
    let mut s1 = BTreeMap::from([(Vec::from(well_known_keys::CODE), v2_code.clone())]);
    let _ = s1.insert(key(1), 42_u16.encode());
    let _ = s1.insert(key(2), 7_u16.encode());
    // Block 4095 executes under v2 (u32).
    let mut s2 = BTreeMap::from([(Vec::from(well_known_keys::CODE), v2_code)]);
    let _ = s2.insert(key(1), 42_u32.encode());
    let _ = s2.insert(key(2), 70_000_u32.encode());
    let states = vec![s0, s1, s2];
    let (_directory, store, headers, mut authority, _) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
    runtimes::append(&store, &mut authority, &headers[1], &states[0], &states[1]);
    runtimes::append(&store, &mut authority, &headers[2], &states[1], &states[2]);

    let mut session = tests::session(&store).await;
    let forty_two = tests::rows(
        &mut session,
        "SELECT block, value FROM changes.Measure.Map WHERE block BETWEEN 4094 AND 4095 AND value = 42 ORDER BY block",
    )
    .await;
    assert_eq!(forty_two.num_rows(), 2);
    assert_eq!(forty_two.column(0).as_primitive::<UInt32Type>().values(), &[4094, 4095]);
    assert_eq!(forty_two.column(1).as_primitive::<UInt32Type>().values(), &[42, 42]);

    let big = tests::rows(
        &mut session,
        "SELECT block, value FROM changes.Measure.Map WHERE block BETWEEN 4094 AND 4095 AND value = 70000",
    )
    .await;
    assert_eq!(big.num_rows(), 1);
    assert_eq!(big.column(0).as_primitive::<UInt32Type>().value(0), 4095);
    assert_eq!(big.column(1).as_primitive::<UInt32Type>().value(0), 70_000);

    let negative = tests::rows(
        &mut session,
        "SELECT count(*) FROM changes.Measure.Map WHERE block BETWEEN 4094 AND 4095 AND value = -1",
    )
    .await;
    assert_eq!(
        ScalarValue::try_from_array(negative.column(0), 0).unwrap(),
        ScalarValue::Int64(Some(0))
    );

    let optional = shukuzo_test_support::runtime::storage_metadata(
        ("Measure", 7),
        "Physical",
        "Maybe",
        v14::StorageEntryType::Map {
            hashers: vec![v14::StorageHasher::Blake2_128Concat],
            key: scale_info::meta_type::<u32>(),
            value: scale_info::meta_type::<Option<u32>>(),
        },
    );
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Maybe");
    let maybe_key =
        |id: u32| [&prefix[..], &hashing::blake2_128(&id.encode()), &id.encode()].concat();
    let opt_state = BTreeMap::from([
        (
            Vec::from(well_known_keys::CODE),
            shukuzo_test_support::runtime::metadata_code(1, 1, optional),
        ),
        (maybe_key(1), Some(7_u32).encode()),
        (maybe_key(2), Option::<u32>::None.encode()),
        (maybe_key(3), Some(9_u32).encode()),
    ]);
    let (_opt_dir, opt_store, _, _) =
        tests::closed(vec![opt_state; 3], Default::default(), None, &[]);
    let mut opt_session = tests::session(&opt_store).await;
    let rows = tests::rows(
        &mut opt_session,
        "SELECT count(*) FROM Measure.Maybe \
         WHERE value = named_struct('tag', 'Some', 'Some', CAST(7 AS INT UNSIGNED))",
    )
    .await;
    assert_eq!(
        ScalarValue::try_from_array(rows.column(0), 0).unwrap(),
        ScalarValue::Int64(Some(1))
    );
    let none_rows = tests::rows(
        &mut opt_session,
        "SELECT count(*) FROM Measure.Maybe \
         WHERE value = named_struct('tag', 'None', 'Some', CAST(NULL AS INT UNSIGNED))",
    )
    .await;
    assert_eq!(
        ScalarValue::try_from_array(none_rows.column(0), 0).unwrap(),
        ScalarValue::Int64(Some(1))
    );
}

#[derive(parity_scale_codec::Encode, TypeInfo)]
struct AddedMemberBefore {
    amount: u32,
}

#[derive(parity_scale_codec::Encode, TypeInfo)]
struct AddedMemberAfter {
    amount: u32,
    member: Option<Option<u32>>,
}

#[tokio::test]
async fn value_equality_keeps_rows_when_added_nested_option_member_flattens_and_preserves_cast_overflow()
 {
    let before = shukuzo_test_support::runtime::storage_metadata(
        ("Measure", 7),
        "Physical",
        "Added",
        v14::StorageEntryType::Map {
            hashers: vec![v14::StorageHasher::Blake2_128Concat],
            key: scale_info::meta_type::<u32>(),
            value: scale_info::meta_type::<AddedMemberBefore>(),
        },
    );
    let after = shukuzo_test_support::runtime::storage_metadata(
        ("Measure", 7),
        "Physical",
        "Added",
        v14::StorageEntryType::Map {
            hashers: vec![v14::StorageHasher::Blake2_128Concat],
            key: scale_info::meta_type::<u32>(),
            value: scale_info::meta_type::<AddedMemberAfter>(),
        },
    );
    let prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Added");
    let added_key =
        |id: u32| [&prefix[..], &hashing::blake2_128(&id.encode()), &id.encode()].concat();
    let v1_code = shukuzo_test_support::runtime::metadata_code(1, 1, before);
    let v2_code = shukuzo_test_support::runtime::metadata_code(1, 2, after);
    let mut s0 = BTreeMap::from([(Vec::from(well_known_keys::CODE), v1_code)]);
    let _ = s0.insert(added_key(1), AddedMemberBefore { amount: 0 }.encode());
    // Block 4094 executes under v1 (no `member`) and upgrades CODE to v2 for block 4095.
    let mut s1 = BTreeMap::from([(Vec::from(well_known_keys::CODE), v2_code.clone())]);
    let _ = s1.insert(added_key(1), AddedMemberBefore { amount: 1 }.encode());
    // Block 4095 executes under v2 (`member: Option<Option<u32>>`): outer None vs Some(None) vs Some(Some(9)).
    let mut s2 = BTreeMap::from([(Vec::from(well_known_keys::CODE), v2_code)]);
    let _ = s2.insert(added_key(1), AddedMemberAfter { amount: 1, member: None }.encode());
    let _ = s2.insert(added_key(2), AddedMemberAfter { amount: 1, member: Some(None) }.encode());
    let _ = s2.insert(added_key(3), AddedMemberAfter { amount: 1, member: Some(Some(9)) }.encode());
    let states = vec![s0, s1, s2];
    let (_directory, store, headers, mut authority, _) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
    runtimes::append(&store, &mut authority, &headers[1], &states[0], &states[1]);
    runtimes::append(&store, &mut authority, &headers[2], &states[1], &states[2]);

    let mut session = tests::session(&store).await;
    let reference = tests::rows(
        &mut session,
        "SELECT value FROM changes.Measure.Added \
         WHERE block BETWEEN 4094 AND 4095 AND block = 4095 AND key_0 = 1",
    )
    .await;
    let outer_none = ScalarValue::try_from_array(reference.column(0), 0).unwrap();

    let batch = session
        .execute(
            "SELECT block, key_0 FROM changes.Measure.Added \
             WHERE block BETWEEN 4094 AND 4095 AND value = $1 ORDER BY block, key_0",
            vec![ScalarAndMetadata::new(outer_none, None)],
        )
        .await
        .unwrap();
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(batch.column(0).as_primitive::<UInt32Type>().value(0), 4095);
    assert_eq!(batch.column(1).as_primitive::<UInt32Type>().value(0), 1);

    let wide = shukuzo_test_support::runtime::storage_metadata(
        ("Measure", 7),
        "Physical",
        "Big",
        v14::StorageEntryType::Map {
            hashers: vec![v14::StorageHasher::Blake2_128Concat],
            key: scale_info::meta_type::<u32>(),
            value: scale_info::meta_type::<u128>(),
        },
    );
    let big_prefix = frame_decode::storage::encode_storage_key_prefix("Physical", "Big");
    let big_key =
        |id: u32| [&big_prefix[..], &hashing::blake2_128(&id.encode()), &id.encode()].concat();
    let big_state = BTreeMap::from([
        (
            Vec::from(well_known_keys::CODE),
            shukuzo_test_support::runtime::metadata_code(1, 1, wide),
        ),
        (big_key(1), 5_u128.encode()),
        (big_key(2), u128::MAX.encode()),
    ]);
    let (_big_dir, big_store, _, _) =
        tests::closed(vec![big_state; 3], Default::default(), None, &[]);
    let big_session = tests::session(&big_store).await;
    let error = big_session
        .execute("SELECT count(*) FROM Measure.Big WHERE CAST(value AS BIGINT) = 5", Vec::new())
        .await
        .unwrap_err();
    let error = shukuzo_core::error::report(&error);
    assert!(error.contains("out of range Int64"), "expected cast overflow error, got: {error}");
}

/// Subnets 1, 2 and 3 are owned by accounts 1, 2 and 2, and subnet 4 by an account without a
/// balance; accounts 1 to 40 have one, and every pair of a subnet and an account 1 to 4 a value.
fn owned() -> (shukuzo_test_utils::directory::Scratch, Arc<Store>) {
    let map = |name, hashers, key, value| {
        tests::entry(name, v14::StorageEntryType::Map { hashers, key, value }, None)
    };
    let subnet = scale_info::meta_type::<u16>();
    let account = scale_info::meta_type::<AccountId32>();
    let value = scale_info::meta_type::<u32>();
    let pair = scale_info::meta_type::<(u16, AccountId32)>();
    let (twox, blake) = (v14::StorageHasher::Twox64Concat, v14::StorageHasher::Blake2_128Concat);
    let metadata = shukuzo_test_support::runtime::pallets_metadata(vec![tests::pallet(
        ("Measure", 7),
        "Physical",
        vec![
            map("Owner", vec![twox.clone()], subnet, account),
            map("Account", vec![blake.clone()], account, value),
            map("Pair", vec![twox, blake], pair, value),
        ],
    )]);
    let prefix = |name| frame_decode::storage::encode_storage_key_prefix("Physical", name);
    let twox = |id: u16| [&hashing::twox_64(&id.encode())[..], &id.encode()].concat();
    let blake = |id: u8| [&hashing::blake2_128(&[id; 32])[..], &[id; 32]].concat();
    let mut state = BTreeMap::from([(
        well_known_keys::CODE.to_vec(),
        shukuzo_test_support::runtime::metadata_code(1, 1, metadata),
    )]);
    state.extend(
        (1..=40_u8).map(|id| {
            ([&prefix("Account")[..], &blake(id)].concat(), (u32::from(id) * 100).encode())
        }),
    );
    for (subnet, owner) in [(1_u16, 1_u8), (2, 2), (3, 2), (4, 99)] {
        let _ = state.insert([&prefix("Owner")[..], &twox(subnet)].concat(), vec![owner; 32]);
        state.extend((1..=4_u8).map(|id| {
            (
                [&prefix("Pair")[..], &twox(subnet), &blake(id)].concat(),
                (u32::from(subnet) * 10 + u32::from(id)).encode(),
            )
        }));
    }
    let states = vec![state; 2];
    let (directory, store, headers, mut authority, _document) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
    runtimes::append(&store, &mut authority, &headers[1], &states[0], &states[1]);
    let _ = tests::close(&store);
    (directory, store)
}

/// The address of the account whose bytes are all `id`.
fn address(id: u8, format: u16) -> String {
    AccountId32::new([id; 32]).to_ss58check_with_version(Ss58AddressFormat::from(format))
}

/// A filter that names keys reads those keys alone, whatever its form.
#[tokio::test]
async fn a_filter_reads_only_the_keys_it_admits() {
    let (_directory, store) = owned();
    let mut session = tests::session(&store).await;
    let (first, second) = (address(1, 42), address(2, 42));
    for (table, filter, expected, keys, read) in [
        ("Account", format!("key_0 IN ('{first}')"), &[100][..], Some(", key"), 1),
        (
            "Account",
            format!("key_0 IN ('{first}', '{second}', '{first}')"),
            &[100, 200],
            Some(", 2 keys"),
            2,
        ),
        (
            "Account",
            format!("key_0 = '{first}' OR key_0 = '{second}'"),
            &[100, 200],
            Some(", 2 keys"),
            2,
        ),
        ("Account", format!("key_0 IN ('{first}', NULL)"), &[100], Some(", key"), 1),
        ("Account", format!("key_0 = '{first}' OR value = 200"), &[100, 200], None, 40),
        ("Account", format!("key_0 <> '{first}' AND value < 300"), &[200], None, 40),
        ("Account", format!("key_0 = '{first}' AND key_0 = '{second}'"), &[], None, 0),
        ("Pair", String::from("key_0 = 1"), &[11, 12, 13, 14], Some(", key prefix"), 4),
        (
            "Pair",
            String::from("key_0 IN (1, -1, 100000)"),
            &[11, 12, 13, 14],
            Some(", key prefix"),
            4,
        ),
        (
            "Pair",
            String::from("key_0 IN (1, 3) AND value % 10 < 2"),
            &[11, 31],
            Some(", 2 key prefixes"),
            8,
        ),
        (
            "Pair",
            format!("key_0 IN (1, 3) AND key_1 IN ('{first}', '{second}')"),
            &[11, 12, 31, 32],
            Some(", 4 keys"),
            4,
        ),
        (
            "Pair",
            format!("(key_0 = 1 AND key_1 = '{first}') OR key_0 = 1"),
            &[11, 12, 13, 14],
            Some(", key prefix"),
            4,
        ),
        (
            "Pair",
            format!("(key_0 = 1 AND key_1 = '{first}') OR key_0 = 2"),
            &[11, 21, 22, 23, 24],
            Some(", 2 key prefixes"),
            5,
        ),
        ("Pair", format!("key_1 = '{first}'"), &[11, 21, 31, 41], None, 16),
    ] {
        let sql = format!("SELECT value FROM Measure.{table} WHERE {filter} ORDER BY value");
        let rows = tests::rows(&mut session, &sql).await;
        assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), expected, "{sql}");
        let reads = reads(&store, &sql).await;
        let given = reads.find(" given").map(|end| &reads[reads[..end].rfind(", ").unwrap()..end]);
        assert_eq!(given, keys, "{sql}: {reads}");
        assert_eq!(reads.is_empty(), read == 0, "{sql}: {reads}");
        let plan = tests::measured(&session, &sql).await;
        assert_eq!(tests::metric(&plan, "rows_read").iter().sum::<usize>(), read, "{sql}");
    }
    let limited = "SELECT value FROM Measure.Pair WHERE key_0 IN (1, 2) LIMIT 3";
    assert_eq!(tests::rows(&mut session, limited).await.num_rows(), 3);
    let plan = tests::measured(&session, limited).await;
    assert_eq!(tests::metric(&plan, "rows_read").iter().sum::<usize>(), 3);
    store.record_first_kept_test(4094).unwrap();
    let pair = format!("key_0 = 1 AND key_1 = '{first}'");
    for filter in ["key_0 = 1", &pair] {
        let session = tests::session(&store).await;
        let sql = format!("SELECT value FROM Measure.Pair VERSION AS OF 4093 WHERE {filter}");
        let stream = session.stream(&sql, Vec::new()).await.unwrap();
        let refused = datafusion::physical_plan::common::collect(stream).await.expect_err(&sql);
        assert_eq!(
            crate::error::wording(&refused).to_string(),
            "storage: no history is kept at block 4093",
            "{sql}"
        );
    }
}

/// What `EXPLAIN` says that `sql` reads.
async fn reads(store: &Arc<Store>, sql: &str) -> String {
    let session = tests::session(store).await;
    let explained = session.stream(&format!("EXPLAIN {sql}"), Vec::new()).await.unwrap();
    let batches = datafusion::physical_plan::common::collect(explained).await.unwrap();
    let lines = batches.iter().flat_map(cells).filter(|line| line[0] == "reads");
    lines.map(|mut line| line.swap_remove(1)).collect::<Vec<_>>().join("\n")
}

/// A join reads the keys its other side holds, in either order and for either side kept.
#[tokio::test]
async fn a_join_reads_only_the_keys_of_its_other_side() {
    let (_directory, store) = owned();
    let mut session = tests::session(&store).await;
    let texts = format!("(VALUES ('{}'), ('wrong'), ('{}'))", address(1, 42), address(1, 105));
    for (sql, expected, read) in [
        (
            "SELECT o.key_0, a.value FROM Measure.Owner o JOIN Measure.Account a
             ON o.value = a.key_0 WHERE o.key_0 = 1",
            &[["1", "100"]][..],
            2,
        ),
        (
            "SELECT o.key_0, a.value FROM Measure.Account a JOIN Measure.Owner o
             ON o.value = a.key_0 WHERE o.key_0 = 1",
            &[["1", "100"]],
            2,
        ),
        (
            "SELECT o.key_0, a.value FROM Measure.Owner o JOIN Measure.Account a
             ON o.value = a.key_0 ORDER BY o.key_0",
            &[["1", "100"], ["2", "200"], ["3", "200"]],
            6,
        ),
        (
            "SELECT o.key_0, a.value FROM Measure.Owner o LEFT JOIN Measure.Account a
             ON o.value = a.key_0 ORDER BY o.key_0",
            &[["1", "100"], ["2", "200"], ["3", "200"], ["4", ""]],
            6,
        ),
        (
            "SELECT o.key_0, p.value FROM Measure.Owner o JOIN Measure.Pair p
             ON o.key_0 = p.key_0 AND o.value = p.key_1 ORDER BY o.key_0",
            &[["1", "11"], ["2", "22"], ["3", "32"]],
            7,
        ),
        (
            "SELECT 1, value FROM Measure.Account
             WHERE key_0 IN (SELECT value FROM Measure.Owner WHERE key_0 = 1)",
            &[["1", "100"]],
            2,
        ),
        (
            "SELECT o.key_0, a.value FROM Measure.Owner o JOIN Measure.Account a
             ON o.value = a.key_0 WHERE o.key_0 = 9",
            &[],
            0,
        ),
        (
            &format!(
                "SELECT count(*), a.value FROM {texts} t(text) JOIN Measure.Account a
                 ON t.text = a.key_0 GROUP BY a.value"
            ),
            &[["1", "100"]],
            1,
        ),
    ] {
        assert_eq!(cells(&tests::rows(&mut session, sql).await), expected, "{sql}");
        let plan = tests::measured(&session, sql).await;
        assert_eq!(tests::metric(&plan, "rows_read").iter().sum::<usize>(), read, "{sql}");
        let reads = reads(&store, sql).await;
        assert!(reads.contains(", filter on keys computed during execution"), "{sql}: {reads}");
    }
}

/// Keys named by a list or by a join read the rows a scan reads, also where their values together
/// are larger than one call may hold.
#[tokio::test]
async fn named_keys_page_through_large_values() {
    let ids = 0..12_u8;
    let bytes = 4 << 20;
    let number = scale_info::meta_type::<u8>();
    let map = |name, key, hashers, value| {
        tests::entry(name, v14::StorageEntryType::Map { hashers, key, value }, None)
    };
    let twox = v14::StorageHasher::Twox64Concat;
    let metadata = shukuzo_test_support::runtime::pallets_metadata(vec![tests::pallet(
        ("Measure", 7),
        "Physical",
        vec![
            map("Blob", number, vec![twox.clone()], scale_info::meta_type::<Vec<u8>>()),
            map(
                "Pair",
                scale_info::meta_type::<(u8, u8)>(),
                vec![twox.clone(), twox],
                scale_info::meta_type::<Vec<u8>>(),
            ),
        ],
    )]);
    let part = |id: u8| [&hashing::twox_64(&[id])[..], &[id]].concat();
    let prefix = |name| frame_decode::storage::encode_storage_key_prefix("Physical", name);
    let mut state = BTreeMap::from([(
        well_known_keys::CODE.to_vec(),
        shukuzo_test_support::runtime::metadata_code(1, 1, metadata),
    )]);
    for id in ids.clone() {
        let blob = [&prefix("Blob")[..], &part(id)].concat();
        let _ = state.insert(blob, vec![id; bytes].encode());
        for second in [1, 2] {
            let pair = [&prefix("Pair")[..], &part(id), &part(second)].concat();
            let _ = state.insert(pair, vec![second; bytes / 2].encode());
        }
    }
    let states = [state.clone(), state];
    let (_directory, store, headers, mut authority, _) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
    runtimes::append(&store, &mut authority, &headers[1], &states[0], &states[1]);
    let mut session = tests::session(&store).await;
    let list: Vec<_> = ids.clone().map(|id| id.to_string()).collect();
    let list = list.join(", ");
    for (table, each, size) in [("Blob", 1, bytes), ("Pair", 2, bytes / 2)] {
        for sql in [
            format!("SELECT octet_length(value) FROM Measure.{table} WHERE key_0 IN ({list})"),
            format!(
                "SELECT octet_length(m.value) FROM Measure.{table} m JOIN Measure.Blob b \
                 ON m.key_0 = b.key_0 WHERE b.key_0 < {}",
                ids.end
            ),
        ] {
            let rows = tests::rows(&mut session, &sql).await;
            assert_eq!(cells(&rows), vec![[size.to_string()]; each * ids.len()], "{sql}");
        }
    }
}
