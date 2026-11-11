use crate::history::tests;
use crate::history::tests::runtimes::{append, setup};
use arrow::array::{Array as _, AsArray as _, RecordBatch, StructArray};
use arrow::datatypes::UInt32Type;
use datafusion::common::{ParamValues, ScalarValue};
use datafusion::dataframe::DataFrame;
use frame_metadata::{RuntimeMetadataPrefixed, v14};
use parity_scale_codec::Encode as _;
use scale_info::meta_type;
use shukuzo_core::merkle::Entry;
use shukuzo_store::Store;
use shukuzo_store::file::{self, Kind};
use shukuzo_test_support::runtime::{metadata_code, storage_metadata};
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
    format!(r#"SELECT value FROM entry_at('"Measure"."Map"', {block}) WHERE key_0 = {id}"#)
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

/// SQL reads of closed history mint no identity: a historical point read and a storage diff over
/// the closed changes complete while the test holds the identity registry, which minting takes,
/// and leave the registry and the footprint as they found them. A point read borrows its
/// publication's identities; the diff's read of the old values shares each file the entry's
/// selection holds once, and every share ends with the statement.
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
                    let mut shared = Vec::new();
                    for sql in [
                        point_at(1, 4094),
                        point_at(2, 4094),
                        "SELECT count(*) FROM storage_diff(4094, 4095)".to_owned(),
                    ] {
                        let (plan, _) = session
                            .prepare(&sql, ParamValues::List(Vec::new()), false)
                            .await
                            .unwrap();
                        // reason: a statement's capture outlives each call and keeps clones;
                        // executing it reads, which borrows.
                        let clones = store.identity_clones();
                        let batches =
                            DataFrame::new(session.state().clone(), plan).collect().await.unwrap();
                        shared.push(store.identity_clones() - clones);
                        assert_eq!(
                            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                            1,
                            "{sql}"
                        );
                    }
                    // reason: the point reads borrow; the diff's read of the old value shares the
                    // entry's snapshot, which its selection holds, and the file whose reader the
                    // read opens and keeps.
                    assert_eq!(shared, [0, 0, 2], "the identities each statement shares");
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
async fn entry_at_deduplicates_authenticated_overlapping_changes() {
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
        shukuzo_store::runtime::Code::new(&code, &tests::executor()).unwrap().metadata().unwrap();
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
    let (_directory, store, proven, _) =
        tests::closed(states, Default::default(), None, false, &[], &[]);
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
    let sql = r#"SELECT block, value FROM entry_at('"Measure"."Map"', 4094)"#;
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
            r#"SELECT key_0, value FROM entry_at('"Measure"."Map"', {block}) ORDER BY key_0"#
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
                r#"SELECT key_0, value FROM entry_at('"Measure"."Map"', 4094) ORDER BY key_0"#;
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
async fn entry_at_key_reads_within_its_file_in_a_small_pool() {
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
    for (block, defaults) in [(4094, false), (4094, true), (4095, false), (4095, true)] {
        for id in [1_u32, 8007, count + 1] {
            let sql = format!(
                r#"SELECT key_0, value FROM entry_at('"Measure"."Map"', {block}, named_struct('key_0', {id}), {defaults})"#
            );
            let row = tests::rows(&mut session, &sql).await;
            let present = id < count;
            assert_eq!(row.num_rows(), usize::from(present || defaults), "{sql}");
            assert_eq!(row.schema().field(0).metadata(), &metadata);
            if present || defaults {
                assert_eq!(row.column(0).as_primitive::<UInt32Type>().value(0), id);
            }
            if present {
                assert_eq!(row.column(1).as_primitive::<UInt32Type>().value(0), block * 10 + id);
            } else if defaults {
                assert!(row.column(1).is_null(0));
            }
            drop(session);
            drop(store);
            store = Store::open_existing(
                directory.path(),
                Arc::clone(&chain),
                Vec::new(),
                tests::pools(),
                shukuzo_store::Budgets { cache_bytes: 64 << 20, open_files: tests::OPEN_FILES },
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
async fn entry_at_preserves_canonical_key_domains() {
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
        let mut session = tests::session(&store, 1 << 20).await;
        for (index, encoded) in present.iter().chain(core::iter::once(&absent)).enumerate() {
            let suffix = [&blake2_128(encoded)[..], encoded.as_slice()].concat();
            let keys = KeyBatch::new(
                storage.keys(),
                storage.hashers(),
                &[&suffix],
                &mut shukuzo_core::memory::Charge::default(),
            )
            .unwrap();
            let argument = ScalarValue::Struct(Arc::new(StructArray::new(
                keys.columns().map(|(field, _)| Arc::clone(field)).collect::<Vec<_>>().into(),
                keys.columns().map(|(_, column)| Arc::clone(column)).collect(),
                None,
            )));
            for defaults in [false, true] {
                let sql = format!(
                    r#"SELECT value FROM entry_at('"Measure"."Map"', 4095, {}, {defaults})"#,
                    tests::constant(&argument)
                );
                let row = tests::rows(&mut session, &sql).await;
                let found = index < present.len();
                assert_eq!(row.num_rows(), usize::from(found || defaults), "{sql}");
                if found {
                    assert_eq!(
                        row.column(0).as_primitive::<UInt32Type>().value(0),
                        index as u32 + 10,
                        "{sql}"
                    );
                } else if defaults {
                    assert!(row.column(0).is_null(0), "{sql}");
                }
                if let Some(bound) = bound {
                    let scans = metric(&mut session, &sql, "bytes_scanned").await;
                    assert!(!found || !scans.is_empty(), "{sql}: no file scan metric");
                    for bytes in scans {
                        assert!(bytes <= bound as f64, "{sql}: {bytes} > {bound}");
                    }
                }
            }
        }
    }
}

#[tokio::test]
async fn typed_history_key_prefix_and_block_filters_decode_located_pages() {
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
        setup(&states, serde_json::json!({}), serde_json::json!({}), 4093);
    for point in 1..states.len() {
        append(&store, &mut authority, &headers[point], &states[point - 1], &states[point]);
    }
    while tests::close(&store).is_some() {}
    let mut session = tests::session(&store, 64 << 20).await;
    let table = r#""Measure"."Map_history""#;
    let full_sql = format!("SELECT count(*) FROM {table}");
    let full = metric(&mut session, &full_sql, "payloads_read").await;
    assert!(!full.is_empty(), "history scan must expose native counters");
    let full: f64 = full.iter().sum();
    assert!(full > 2.0, "the test data must occupy several native payload units: {full}");
    for (filter, expected, located) in [
        ("key_0 = 42", u64::from(SIDE) + 1, 2.0),
        ("key_0 = 42 AND key_1 = 17", 2, 2.0),
        ("block = 4095", 1, 1.0),
        ("block = 4095 AND key_0 = 42", 1, 1.0),
        // reason: key 41's runs share the page of key 42's change at 4095, so the page is
        // decoded to find no version of key 41 there.
        ("block = 4095 AND key_0 = 41", 0, 1.0),
        ("key_0 = 999", 0, 0.0),
    ] {
        let sql = format!("SELECT count(*) FROM {table} WHERE {filter}");
        let explained = tests::rows(&mut session, &format!("EXPLAIN ANALYZE {sql}")).await;
        let decoded = counters(&explained, "payloads_read");
        assert!(!decoded.is_empty(), "{sql}: no native payload counter");
        // reason: the full scan above left every page in the store's cache, so the selected
        // pages are taken from it, none decoded again.
        assert_eq!(decoded.iter().sum::<f64>(), 0.0, "{sql}: decoded pages");
        assert_eq!(
            counters(&explained, "payloads_cached").iter().sum::<f64>(),
            located,
            "{sql}: located native pages"
        );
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
    assert_eq!(values.column(0).as_primitive::<UInt32Type>().values().as_ref(), &[4093, 4095]);
    assert_eq!(
        values.column(1).as_primitive::<UInt32Type>().values().as_ref(),
        &[42 * SIDE + 17, 999_999]
    );
}

#[tokio::test]
async fn entry_at_key_is_the_source_read() {
    let (_directory, store) = stored(64);
    let mut session = tests::session(&store, 64 << 20).await;
    for block in [4094, 4095] {
        for (id, rows) in [(1_u32, 1), (2, 1), (64, 0)] {
            let sql = format!(
                r#"SELECT value FROM entry_at('"Measure"."Map"', {block}, named_struct('key_0', {id}))"#
            );
            let (plan, _statement) =
                session.prepare(&sql, ParamValues::List(Vec::new()), false).await.unwrap();
            let frame = DataFrame::new(session.state().clone(), plan);
            let physical = frame.clone().create_physical_plan().await.unwrap();
            let display =
                datafusion::physical_plan::displayable(physical.as_ref()).indent(true).to_string();
            let operators: Vec<_> = display.lines().map(str::trim).collect();
            assert_eq!(operators, ["CooperativeExec", "History latest keys"], "{sql}");
            assert_eq!(tests::rows(&mut session, &sql).await.num_rows(), rows, "{sql}");
            assert!(files(&mut session, &sql).await.len() <= 1, "{sql}");
        }
    }
}
