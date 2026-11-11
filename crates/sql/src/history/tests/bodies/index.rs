use crate::history::tests;
use crate::history::tests::bodies::{Call, EventRecord, Ledger, metadata};
use crate::history::tests::{closed, count, runtimes};
use crate::index;
use crate::session::{Head, Session};
use arrow::array::AsArray as _;
use arrow::datatypes::UInt32Type;
use core::assert_matches;
use core::iter::once;
use core::ops::RangeInclusive;
use core::time::Duration;
use datafusion::common::tree_node::{TreeNode as _, TreeNodeRecursion};
use datafusion::common::{DataFusionError, ParamValues};
use datafusion::execution::memory_pool::{
    GreedyMemoryPool, MemoryLimit, MemoryPool, MemoryReservation,
};
use frame_metadata::v15;
use parity_scale_codec::{Compact, Encode};
use parking_lot::Mutex;
use scale_info::form::PortableForm;
use scale_info::{Path, TypeInfo, meta_type};
use shukuzo_test_support::runtime::metadata_code;

use shukuzo_core::memory::Budget;
use shukuzo_core::merkle::Entry;
use shukuzo_store::file::{self, Kind};
use shukuzo_store::{ErrorKind, Store};
use shukuzo_test_utils::directory::Scratch;
use sp_core::crypto::AccountId32;
use sp_runtime::generic::Preamble;
use sp_runtime::{MultiAddress, OpaqueExtrinsic};
use sp_storage::well_known_keys::CODE;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, mpsc};
use tokio::sync::{Semaphore, oneshot};

#[derive(Encode, TypeInfo)]
struct Alias([u8; 32]);

#[derive(Encode, TypeInfo)]
struct Other([u8; 32]);

#[derive(Encode, TypeInfo)]
struct Key(u32);

#[derive(Encode, TypeInfo)]
struct Signed(i32);

#[derive(Encode, TypeInfo)]
struct Unused(u16);

fn prefix(name: &str) -> Vec<u8> {
    frame_decode::storage::encode_storage_key_prefix("Storage", name).to_vec()
}

fn path(ty: scale_info::Type) -> Path<PortableForm> {
    Path { segments: ty.path.segments.into_iter().map(str::to_owned).collect() }
}

fn store() -> (Scratch, Arc<Store>, Vec<u8>) {
    let runtime = |upgraded| {
        let entries = [
            ("First", if upgraded { meta_type::<Other>() } else { meta_type::<AccountId32>() }, 1),
            ("Second", meta_type::<AccountId32>(), 1),
            ("Third", meta_type::<AccountId32>(), 1),
            ("Alias", meta_type::<Alias>(), 1),
            ("Pair", meta_type::<(AccountId32, AccountId32)>(), 2),
        ]
        .into_iter()
        .map(|(name, key, count)| v15::StorageEntryMetadata {
            name,
            modifier: v15::StorageEntryModifier::Optional,
            ty: v15::StorageEntryType::Map {
                hashers: vec![v15::StorageHasher::Identity; count],
                key,
                value: meta_type::<u32>(),
            },
            default: Vec::new(),
            docs: Vec::new(),
        })
        .collect();
        metadata_code(1, 1, metadata(meta_type::<MultiAddress<AccountId32, u32>>(), entries).into())
    };
    let before = BTreeMap::from([
        (CODE.to_vec(), runtime(false)),
        (prefix("Events"), Vec::<EventRecord>::new().encode()),
        ([prefix("First"), vec![3; 32]].concat(), 1_u32.encode()),
        ([prefix("Second"), vec![5; 32]].concat(), 1_u32.encode()),
        ([prefix("Alias"), vec![3; 32]].concat(), 1_u32.encode()),
        ([prefix("Pair"), vec![3; 64]].concat(), 1_u32.encode()),
    ]);
    let mut middle = before.clone();
    let _ = middle.insert([prefix("First"), vec![3; 32]].concat(), 2_u32.encode());
    let _ = middle.insert([prefix("First"), vec![5; 32]].concat(), 2_u32.encode());
    let _ = middle.remove(&[prefix("Second"), vec![5; 32]].concat());
    let mut after = middle.clone();
    let _ = after.insert(CODE.to_vec(), runtime(true));
    let _ = after.insert([prefix("First"), Other([5; 32]).encode()].concat(), 2_u32.encode());
    let _ = after.remove(&[prefix("First"), vec![3; 32]].concat());
    let _ = after.insert([prefix("Second"), vec![3; 32]].concat(), 3_u32.encode());
    let body = |account| {
        let mut bytes = Preamble::<MultiAddress<AccountId32, u32>, [u8; 64], ()>::Signed(
            MultiAddress::Id(AccountId32::new([account; 32])),
            [9; 64],
            (),
        )
        .encode();
        bytes.extend(Call::Ledger(Ledger::Empty).encode());
        OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&bytes)).unwrap()
    };
    let (directory, store, _, document) = closed(
        vec![before, middle, after],
        [Vec::new(), vec![body(3)], vec![body(5)]],
        None,
        true,
        &[],
        &[vec![path(AccountId32::type_info()).segments, path(Alias::type_info()).segments]],
    );
    (directory, store, document)
}

#[tokio::test]
async fn arguments_use_indexed_key_domains() {
    let (_directory, store, _document) = store();
    let mut session = tests::session(&store, 64 << 20).await;
    for alias in [path(AccountId32::type_info()), path(Alias::type_info())] {
        let sql = format!(
            "SELECT * FROM index('{}', X'0303030303030303030303030303030303030303030303030303030303030303', 4093, 4095)",
            alias.segments.join("::")
        );
        assert_eq!(tests::rows(&mut session, &sql).await.num_rows(), 6);
    }

    let requested = path(Key::type_info());
    for case in ["decoy", "ambiguous", "upgrade"] {
        let runtime = |wide: bool| {
            let mut entries = vec![v15::StorageEntryMetadata {
                name: "Unused",
                modifier: v15::StorageEntryModifier::Optional,
                ty: v15::StorageEntryType::Plain(meta_type::<Unused>()),
                default: Vec::new(),
                docs: Vec::new(),
            }];
            for (name, wide) in [("First", wide), ("Second", wide || case == "ambiguous")] {
                entries.push(v15::StorageEntryMetadata {
                    name,
                    modifier: v15::StorageEntryModifier::Optional,
                    ty: v15::StorageEntryType::Map {
                        hashers: vec![v15::StorageHasher::Identity],
                        key: if wide { meta_type::<Signed>() } else { meta_type::<Key>() },
                        value: meta_type::<u8>(),
                    },
                    default: Vec::new(),
                    docs: Vec::new(),
                });
            }
            let mut metadata = metadata(meta_type::<MultiAddress<AccountId32, u32>>(), entries);
            for ty in &mut metadata.types.types {
                if ty.ty.path == path(Signed::type_info())
                    || (case == "decoy" && ty.ty.path == path(Unused::type_info()))
                {
                    ty.ty.path = requested.clone();
                }
            }
            metadata_code(1, 1, metadata.into())
        };
        let states = (0..3)
            .map(|block| {
                let wide = case == "upgrade" && block > 0;
                let mut state = BTreeMap::from([
                    (CODE.to_vec(), runtime(wide)),
                    (prefix("Events"), Vec::<EventRecord>::new().encode()),
                ]);
                for (name, wide) in [("First", wide), ("Second", wide || case == "ambiguous")] {
                    let key = if wide { Signed(70_000).encode() } else { Key(70_000).encode() };
                    let _ = state.insert([prefix(name), key].concat(), 1_u8.encode());
                }
                if case == "upgrade" && block == 2 {
                    let _ = state.remove(&[prefix("First"), Signed(70_000).encode()].concat());
                    let _ = state
                        .insert([prefix("First"), Signed(-7).encode()].concat(), 1_u8.encode());
                }
                state
            })
            .collect();
        let (_directory, store, _, _document) =
            closed(states, Default::default(), None, true, &[], &[]);
        let mut session = tests::session(&store, 64 << 20).await;
        let query = |value: &str, from: u32, to: u32| {
            format!(
                "SELECT * FROM index('{}', {value}, {from}, {to})",
                requested.segments.join("::")
            )
        };
        if case == "ambiguous" {
            let error = session
                .prepare(
                    &format!("{} LIMIT 0", query("70000", 4093, 4095)),
                    ParamValues::List(Vec::new()),
                    false,
                )
                .await
                .map(|(plan, _)| plan)
                .unwrap_err();
            assert!(
                shukuzo_core::error::report(&error)
                    .contains("incompatible index key domains at block 4093"),
                "{error}"
            );
            continue;
        }
        let mut cases = vec![
            ("70000", 4093, 4093, Key(70_000).encode(), vec![("First", true), ("Second", true)]),
            (
                "70000",
                4094,
                4095,
                if case == "upgrade" { Signed(70_000).encode() } else { Key(70_000).encode() },
                if case == "upgrade" { vec![("First", false)] } else { Vec::new() },
            ),
        ];
        if case == "upgrade" {
            cases.push(("-7", 4094, 4095, Signed(-7).encode(), vec![("First", true)]));
        }
        for (value, from, to, encoded, entries) in cases {
            let rows = tests::rows(&mut session, &query(value, from, to)).await;
            assert!(rows.columns().iter().all(|column| column.null_count() == 0));
            let mut actual: Vec<_> = (0..rows.num_rows())
                .map(|row| {
                    (
                        rows.column(0).as_binary::<i32>().value(row).to_vec(),
                        rows.column(1).as_binary::<i32>().value(row).to_vec(),
                        rows.column(2).as_binary::<i32>().value(row).to_vec(),
                        rows.column(3).as_primitive::<UInt32Type>().value(row),
                        rows.column(4).as_boolean().value(row),
                    )
                })
                .collect();
            let mut expected: Vec<_> = entries
                .into_iter()
                .map(|(name, present)| {
                    (
                        encoded.clone(),
                        Entry::Main(Entry::of(&prefix(name)).into_owned()).encode(),
                        encoded.clone(),
                        if from == 4093 { 4093 } else { 4095 },
                        present,
                    )
                })
                .collect();
            actual.sort();
            expected.sort();
            assert_eq!(actual, expected, "{case}: {value} in {from}..={to}");
        }
        if case == "upgrade" {
            let error = session
                .prepare(
                    &format!("{} WHERE false", query("70000", 4093, 4095)),
                    ParamValues::List(Vec::new()),
                    false,
                )
                .await
                .map(|(plan, _)| plan)
                .unwrap_err();
            assert!(
                shukuzo_core::error::report(&error)
                    .contains("incompatible index key domains at block 4094"),
                "{error}"
            );
        }
        for value in ["-1", "70000.0", "'70000'", "NULL", "4294967296"] {
            assert!(
                session
                    .prepare(&query(value, 4093, 4093), ParamValues::List(Vec::new()), false)
                    .await
                    .map(|(plan, _)| plan)
                    .is_err(),
                "{case}: {value}"
            );
        }
    }
}

#[tokio::test]
async fn prepared_unclosed_index_ranges_do_not_repeat_open_rows() {
    let key =
        [frame_decode::storage::encode_storage_key_prefix("System", "First").as_slice(), &[3; 32]]
            .concat();
    let initial = BTreeMap::from([
        (CODE.to_vec(), events_code()),
        (
            frame_decode::storage::encode_storage_key_prefix("System", "Events").to_vec(),
            Vec::<AccountRecord>::new().encode(),
        ),
        (key.clone(), 1_u32.encode()),
    ]);
    let states: Vec<_> = (0..6)
        .map(|block| {
            let mut state = initial.clone();
            if block > 1 && block % 2 == 0 {
                let _ = state.remove(&key);
            }
            state
        })
        .collect();
    let entry = Entry::Index(path(AccountId32::type_info()));
    let kind = Kind::Storage(file::Storage::Changes(entry.clone()));
    let world = || {
        let (_directory, store, headers, mut authority, _document) =
            runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
        assert_eq!(tests::close(&store), Some(0..=0));
        for at in 1..states.len() {
            runtimes::append(&store, &mut authority, &headers[at], &states[at - 1], &states[at]);
        }
        (_directory, store)
    };
    let (_reference_directory, reference) = world();
    let sql =
        "SELECT value, entry, key_suffix, block, present FROM index('sp_core::crypto::AccountId32',
            X'0303030303030303030303030303030303030303030303030303030303030303', 2, 5)
            ORDER BY block, entry, key_suffix";
    let mut session = tests::session(&reference, 64 << 20).await;
    let expected = tests::rows(&mut session, sql).await;
    assert_eq!(expected.num_rows(), 4);
    drop(session);

    // reason: the SQL statement can prepare missing ranges, so each prefix uses a fresh store.
    for (prepared, ranges) in [
        (once(3..=3).collect(), once(3..=3).collect()),
        (vec![3..=3, 2..=5], vec![2..=2, 3..=3, 4..=5]),
        (vec![3..=3, 2..=5, 3..=4], vec![2..=2, 3..=3, 4..=5]),
        (once(2..=4).collect(), once(2..=4).collect()),
        (vec![2..=4, 3..=5], vec![2..=4, 5..=5]),
    ] {
        let (_directory, store) = world();
        for blocks in prepared {
            let previous =
                if blocks == (3..=4) { Some(store.pin(&kind, 2).unwrap().file()) } else { None };
            prepare_index_range(&store, &entry, blocks);
            if let Some(previous) = previous {
                assert_eq!(
                    store.pin(&kind, 2).unwrap().file(),
                    previous,
                    "nested preparation must reuse its complete native Index role"
                );
            }
        }
        let native = native_index_ranges(&store, &entry);
        assert!(
            native.windows(2).all(|pair| pair[0].end() < pair[1].start()),
            "prepared native Index ranges must remain disjoint"
        );
        assert_eq!(native, ranges, "crossing preparation must fill only the missing native ranges");
        let mut session = tests::session(&store, 64 << 20).await;
        assert_eq!(
            tests::rows(&mut session, sql).await,
            expected,
            "prepared native Index coverage must replace exactly its raw Open span"
        );
    }
}

fn prepare_index_range(store: &Arc<Store>, entry: &Entry, blocks: RangeInclusive<u32>) {
    let head = store.finalized(None).unwrap().unwrap();
    let budget = Arc::new(Budget::new(64 << 20).unwrap());
    let history = Arc::new(
        store
            .history(
                &head,
                &[shukuzo_store::import::Requested {
                    entries: Some(BTreeSet::from([entry.clone()])),
                    blocks: blocks.clone(),
                }],
                Some(&budget),
            )
            .unwrap(),
    );
    let _ = store.prepare_index(history, entry.clone(), blocks, &budget, &|| true).unwrap();
}

fn native_index_ranges(store: &Arc<Store>, entry: &Entry) -> Vec<RangeInclusive<u32>> {
    let head = store.finalized(None).unwrap().unwrap();
    let capture = store
        .history(
            &head,
            &[shukuzo_store::import::Requested {
                entries: Some(BTreeSet::from([entry.clone()])),
                blocks: 2..=5,
            }],
            None,
        )
        .unwrap();
    let mut native = Vec::new();
    let _ = capture
        .files(entry, 2..=5, |source, blocks| {
            if matches!(source, file::Storage::Changes(_)) {
                native.push(blocks);
            }
            Ok(())
        })
        .unwrap();
    native.sort_unstable_by_key(|range| (*range.start(), *range.end()));
    native
}

#[tokio::test]
async fn needs_its_sources() {
    {
        let (_directory, store, _document) = store();
        let session = tests::session(&store, 64 << 20).await;
        let context = tests::context(&session);
        for (alias, blocks, expected) in [
            (path(AccountId32::type_info()), 4093..=4093, 3),
            (path(Alias::type_info()), 4093..=4095, 6),
            (path(AccountId32::type_info()), 4094..=4095, 3),
        ] {
            let (_, table) = index::table(
                &tests::statement(&session),
                session.tables().store.chain().extension().index_path(&alias).clone(),
                &[3; 32],
                blocks,
            )
            .unwrap();
            assert_eq!(
                table
                    .logical_plan()
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| field.name().as_str())
                    .collect::<Vec<_>>(),
                ["value", "entry", "key_suffix", "block", "present"]
            );
            let _ = context.register_table("members", Arc::new(table)).unwrap();
            assert_eq!(count(&context, "SELECT count(*) FROM members").await, expected);
            assert_eq!(
                count(
                    &context,
                    "SELECT count(*) FROM members a JOIN members b USING(entry, key_suffix, block)"
                )
                .await,
                expected
            );
            assert_eq!(count(&context, "SELECT count(*) FROM (VALUES (1)) a(id) LEFT JOIN members b ON false WHERE b.entry IS NULL").await, 1);
            let rows = context
                .sql("SELECT * FROM members ORDER BY block, entry, key_suffix")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            for batch in &rows {
                for row in 0..batch.num_rows() {
                    assert_eq!(batch.column(0).as_binary::<i32>().value(row), [3; 32]);
                    let entry = batch.column(1).as_binary::<i32>().value(row);
                    let key_suffix = batch.column(2).as_binary::<i32>().value(row);
                    let block = batch.column(3).as_primitive::<UInt32Type>().value(row);
                    let present = batch.column(4).as_boolean().value(row);
                    if entry == Entry::Extrinsics.encode() {
                        assert_eq!(
                            (key_suffix, block, present),
                            (Compact(0_u32).encode().as_slice(), 4094, true)
                        );
                    } else {
                        assert_eq!(
                            key_suffix,
                            if entry
                                == Entry::Main(Entry::of(&prefix("Pair")).into_owned()).encode()
                            {
                                &[3; 64][..]
                            } else {
                                &[3; 32][..]
                            }
                        );
                        assert_eq!(
                            present,
                            !(block == 4095
                                && entry
                                    == Entry::Main(Entry::of(&prefix("First")).into_owned())
                                        .encode())
                        );
                    }
                }
            }
            let _ = context.deregister_table("members").unwrap();
        }
        let (_, table) = index::table(
            &tests::statement(&session),
            session
                .tables()
                .store
                .chain()
                .extension()
                .index_path(&path(AccountId32::type_info()))
                .clone(),
            &[7; 32],
            4093..=4095,
        )
        .unwrap();
        let _ = context.register_table("absent", Arc::new(table)).unwrap();
        assert_eq!(count(&context, "SELECT count(*) FROM absent").await, 0);
    }
    for missing in [Entry::Main(Entry::of(&prefix("First")).into_owned()), Entry::Extrinsics] {
        let (directory, store, document) = store();
        let head = store.authority_set().head().unwrap().clone();
        drop(store);
        let kinds = [
            Kind::Storage(file::Storage::Changes(missing.clone())),
            Kind::Storage(file::Storage::Snapshot(missing.clone())),
        ];
        assert!(tests::forget(directory.path(), &kinds) > 0, "missing {missing:?}");
        let store = tests::reopen(directory.path(), &document);
        let session = Session::new(&Head::new(store), head, 64 << 20).await.unwrap();
        let Err(error) = index::table(
            &tests::statement(&session),
            session
                .tables()
                .store
                .chain()
                .extension()
                .index_path(&path(AccountId32::type_info()))
                .clone(),
            &[3; 32],
            4094..=4095,
        ) else {
            panic!("index with missing source {missing:?} must refuse");
        };
        assert!(
            matches!(error.find_root(), DataFusionError::External(error) if matches!(error.downcast_ref::<shukuzo_store::StoreError>(), Some(error @ shukuzo_store::StoreError::MissingHistory { block: 4094 }) if error.kind() == ErrorKind::Unavailable)),
            "missing {missing:?}: {error}"
        );
        if missing == Entry::Extrinsics {
            // reason: the index changes from the first history point 4093 with that block's body
            // occurrences, as `Extrinsics` does, so its snapshot alone does not answer 4093.
            let Err(error) = index::table(
                &tests::statement(&session),
                session
                    .tables()
                    .store
                    .chain()
                    .extension()
                    .index_path(&path(AccountId32::type_info()))
                    .clone(),
                &[3; 32],
                4093..=4093,
            ) else {
                panic!("index without {missing:?} at the first history point must refuse");
            };
            assert!(
                matches!(error.find_root(), DataFusionError::External(error) if matches!(error.downcast_ref::<shukuzo_store::StoreError>(), Some(error @ shukuzo_store::StoreError::MissingHistory { block: 4093 }) if error.kind() == ErrorKind::Unavailable)),
                "missing {missing:?}: {error}"
            );
        }
    }
}

#[tokio::test]
async fn accepts_a_proven_empty_source_without_its_snapshot() {
    let (directory, original, document) = store();
    let sql = "SELECT * FROM index('sp_core::crypto::AccountId32',
        X'0303030303030303030303030303030303030303030303030303030303030303', 4093, 4095)
        ORDER BY block, entry, key_suffix";
    let mut session = tests::session(&original, 64 << 20).await;
    let expected = tests::rows(&mut session, sql).await;
    assert_eq!(expected.num_rows(), 6);
    drop((session, original));
    let empty = Entry::Main(Entry::of(&prefix("Third")).into_owned());
    assert!(
        tests::forget(
            directory.path(),
            &[
                Kind::Storage(file::Storage::Changes(empty.clone())),
                Kind::Storage(file::Storage::Snapshot(empty)),
            ]
        ) > 0
    );
    let reopened = tests::reopen(directory.path(), &document);
    let mut session = tests::session(&reopened, 64 << 20).await;
    assert_eq!(tests::rows(&mut session, sql).await, expected);
}

#[expect(trivial_numeric_casts, reason = "the derived encoder casts a discriminant")]
mod accounts;

use accounts::{Phase, RuntimeEvent, Transfers};

#[derive(Encode, TypeInfo)]
struct AccountRecord {
    phase: Phase,
    event: RuntimeEvent,
    topics: Vec<[u8; 32]>,
}

/// A runtime whose `System.Events` records `Transfers` and whose `First` and `Second` maps are
/// keyed by `AccountId32`.
fn events_code() -> Vec<u8> {
    let mut entries = vec![v15::StorageEntryMetadata {
        name: "Events",
        modifier: v15::StorageEntryModifier::Default,
        ty: v15::StorageEntryType::Plain(meta_type::<Vec<AccountRecord>>()),
        default: Vec::<AccountRecord>::new().encode(),
        docs: Vec::new(),
    }];
    for name in ["First", "Second"] {
        entries.push(v15::StorageEntryMetadata {
            name,
            modifier: v15::StorageEntryModifier::Optional,
            ty: v15::StorageEntryType::Map {
                hashers: vec![v15::StorageHasher::Identity],
                key: meta_type::<AccountId32>(),
                value: meta_type::<u32>(),
            },
            default: Vec::new(),
            docs: Vec::new(),
        });
    }
    metadata_code(
        1,
        1,
        v15::RuntimeMetadataV15::new(
            vec![v15::PalletMetadata {
                name: "Balances",
                storage: Some(v15::PalletStorageMetadata { prefix: "System", entries }),
                calls: None,
                event: Some(v15::PalletEventMetadata { ty: meta_type::<Transfers>() }),
                constants: Vec::new(),
                error: None,
                index: 9,
                docs: Vec::new(),
            }],
            v15::ExtrinsicMetadata {
                version: 4,
                address_ty: meta_type::<MultiAddress<AccountId32, u32>>(),
                call_ty: meta_type::<Call>(),
                signature_ty: meta_type::<[u8; 64]>(),
                extra_ty: meta_type::<()>(),
                signed_extensions: Vec::new(),
            },
            meta_type::<()>(),
            Vec::new(),
            v15::OuterEnums {
                call_enum_ty: meta_type::<Call>(),
                event_enum_ty: meta_type::<RuntimeEvent>(),
                error_enum_ty: meta_type::<()>(),
            },
            v15::CustomMetadata { map: BTreeMap::new() },
        )
        .into(),
    )
}

async fn reads(context: &datafusion::prelude::SessionContext, sql: &str) -> ([usize; 3], usize) {
    let plan = context.sql(sql).await.unwrap().create_physical_plan().await.unwrap();
    let rows =
        datafusion::physical_plan::collect(Arc::clone(&plan), context.task_ctx()).await.unwrap();
    let count = rows.iter().map(arrow::array::RecordBatch::num_rows).sum();
    let mut totals = [0; 3];
    let _ = plan
        .apply(|node| {
            if let Some(metrics) = node.metrics() {
                // reason: a page another statement decoded is taken from the store's cache,
                // and counts as this statement's payload read.
                for (at, name) in [
                    (0, "bytes_scanned"),
                    (1, "payloads_read"),
                    (1, "payloads_cached"),
                    (2, "metadata_frames_read"),
                ] {
                    if let Some(value) = metrics.sum_by_name(name) {
                        totals[at] += value.as_usize();
                    }
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
    eprintln!("{sql}: [bytes, payloads, metadata] = {totals:?}");
    (totals, count)
}

#[tokio::test]
async fn account_events_need_no_scan() {
    let events = frame_decode::storage::encode_storage_key_prefix("System", "Events").to_vec();
    let keys = |name| frame_decode::storage::encode_storage_key_prefix("System", name).to_vec();
    let code = events_code();
    let [alice, bob, carol] = [3, 5, 7].map(|byte| AccountId32::new([byte; 32]));
    let transfer = |from: &AccountId32, to: &AccountId32| AccountRecord {
        phase: Phase::ApplyExtrinsic(0),
        event: RuntimeEvent::Balances(Transfers::Transfer {
            from: from.clone(),
            to: to.clone(),
            amount: 1,
        }),
        topics: Vec::new(),
    };
    let records = [
        vec![transfer(&carol, &alice)],
        vec![
            transfer(&alice, &bob),
            AccountRecord {
                phase: Phase::Finalization,
                event: RuntimeEvent::Balances(Transfers::Endowed(Some(alice.clone()))),
                topics: vec![[3; 32]],
            },
        ],
        vec![
            transfer(&bob, &carol),
            AccountRecord { phase: Phase::Initialization, ..transfer(&alice, &alice) },
        ],
    ];
    let states: Vec<_> = records
        .iter()
        .map(|records| {
            let mut state = BTreeMap::from([
                (CODE.to_vec(), code.clone()),
                (events.clone(), records.encode()),
                ([keys("First"), vec![5; 32]].concat(), 1_u32.encode()),
                ([keys("Second"), vec![7; 32]].concat(), 1_u32.encode()),
            ]);
            for id in 0..4096_u32 {
                let mut account = sp_core::hashing::blake2_256(&id.to_le_bytes());
                account[0] |= 128;
                for name in ["First", "Second"] {
                    let _ = state.insert([keys(name), account.to_vec()].concat(), id.encode());
                }
            }
            state
        })
        .collect();
    for closed in [false, true] {
        let (directory, store, _, document) =
            tests::imported(states.clone(), Default::default(), None, true, &[], &[], closed);
        let entry = Entry::Main(Entry::of(&events).into_owned());
        let lookup = format!(
            "SELECT key_suffix, block, present FROM index('sp_core::crypto::AccountId32', X'{}', 4093, 4095) \
             WHERE entry = X'{}' ORDER BY block, key_suffix",
            hex::encode([3; 32]),
            hex::encode(entry.encode())
        );
        let mut session = tests::session(&store, 64 << 20).await;
        // reason: an unclosed store keeps 4094 and 4095 in generations, so its only kept
        // events file at 4093 is the snapshot, and its Index is prepared from the events on
        // first lookup; the lookup after damage reads only the prepared Index.
        let kept = if closed {
            0
        } else {
            let _ = tests::rows(&mut session, &lookup).await;
            1
        };
        for kind in [
            Kind::Storage(file::Storage::Changes(entry.clone())),
            Kind::Storage(file::Storage::Snapshot(entry.clone())),
        ]
        .into_iter()
        .skip(kept)
        {
            let from = 4093;
            let pin = store.pin(&kind, from).unwrap();
            let file = pin.file();
            // The store wrote this file, so no read hashes it again. Keep the directory and
            // tree metadata readable while making every payload unit of this region fail its
            // recorded checksum.
            let units = pin.payloads_test().unwrap();
            drop(pin);
            let path = directory.path().join(file.name());
            let mut bytes = std::fs::read(&path).unwrap();
            let units = usize::try_from(units.start).unwrap()..usize::try_from(units.end).unwrap();
            assert!(!units.is_empty() && units.end <= bytes.len());
            bytes[units].fill(0);
            std::fs::write(&path, bytes).unwrap();
        }
        let head = store.authority_set().head().unwrap().clone();
        drop(session);
        drop(store);
        let store = tests::reopen(directory.path(), &document);
        let mut session =
            Session::new(&Head::new(Arc::clone(&store)), head, 64 << 20).await.unwrap();
        let plan = session
            .prepare(
                "SELECT count(*) FROM \"Balances\".\"Events_history\"",
                ParamValues::List(Vec::new()),
                false,
            )
            .await
            .map(|(plan, _)| plan)
            .unwrap();
        assert_matches!(
            datafusion::dataframe::DataFrame::new(session.state().clone(), plan).collect().await,
            Err(_)
        );
        let rows = tests::rows(&mut session, &lookup).await;
        let suffix =
            |pallet: u8, variant: u8, index: u32| (pallet, variant, Compact(index)).encode();
        let actual: Vec<_> = (0..rows.num_rows())
            .map(|row| {
                (
                    rows.column(0).as_binary::<i32>().value(row).to_vec(),
                    rows.column(1).as_primitive::<UInt32Type>().value(row),
                    rows.column(2).as_boolean().value(row),
                )
            })
            .collect();
        assert_eq!(
            actual,
            [
                (suffix(9, 4, 0), 4093, true),
                (suffix(9, 4, 0), 4094, true),
                (suffix(9, 5, 1), 4094, true),
                (suffix(9, 4, 1), 4095, true),
            ]
        );

        let context = tests::context(&session);
        let statement = tests::statement(&session);
        let (_, members) = index::table(
            &statement,
            session
                .tables()
                .store
                .chain()
                .extension()
                .index_path(&path(AccountId32::type_info()))
                .clone(),
            &[3; 32],
            4093..=4095,
        )
        .unwrap();
        let mut provider = None;
        let _ = members
            .logical_plan()
            .apply(|node| {
                if let datafusion::logical_expr::LogicalPlan::TableScan(scan) = node {
                    let source = datafusion::datasource::source_as_provider(&scan.source)?;
                    if source.is::<crate::history::HistoryTable>() {
                        provider = Some(source);
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        let provider = provider.unwrap();
        let raw = provider.downcast_ref::<crate::history::HistoryTable>().unwrap();
        let predicate = raw.index.as_ref().unwrap().clone();
        let _ = context.register_table("members", Arc::new(members)).unwrap();
        let (_, all) = crate::history::read(
            &statement,
            Entry::Index(path(AccountId32::type_info())),
            4093..=4095,
            4093,
            &crate::history::Relation::Index(predicate.clone()),
            None,
        )
        .unwrap();
        let foreign = datafusion::logical_expr::create_udf(
            "index_value",
            vec![arrow::datatypes::DataType::BinaryView; 2],
            arrow::datatypes::DataType::Boolean,
            datafusion::logical_expr::Volatility::Immutable,
            Arc::new(|_| {
                Ok(datafusion::logical_expr::ColumnarValue::Scalar(
                    datafusion::common::ScalarValue::Boolean(Some(true)),
                ))
            }),
        );
        let foreign = datafusion::logical_expr::LogicalPlanBuilder::from(all.clone())
            .filter(foreign.call(vec![
                datafusion::prelude::col("suffix"),
                datafusion::prelude::lit(datafusion::common::ScalarValue::BinaryView(Some(
                    vec![3_u8; 32].encode(),
                ))),
            ]))
            .unwrap()
            .build()
            .unwrap();
        let _ = context
            .register_table(
                "foreign_predicate",
                Arc::new(datafusion::catalog::view::ViewTable::new(foreign, None)),
            )
            .unwrap();
        let _ = context
            .register_table(
                "all_members",
                Arc::new(datafusion::catalog::view::ViewTable::new(all, None)),
            )
            .unwrap();
        let (member, selected) = reads(&context, "SELECT * FROM members").await;
        let (all, total) = reads(&context, "SELECT * FROM all_members").await;
        assert_eq!(selected, 4);
        assert!(total >= 8192);
        assert!(member[1] > 0 && member[0] * 4 < all[0], "{member:?} {all:?}");
        assert!(member[1] > 0 && member[1] * 4 < all[1], "{member:?} {all:?}");
        assert!(member[2] <= all[2], "{member:?} {all:?}");
        let (_, foreign) = reads(&context, "SELECT * FROM foreign_predicate").await;
        assert_eq!(foreign, total, "a same-name function is not the member predicate");
        let small = tests::session(&store, 1 << 20).await;
        let pool = Arc::clone(&small.state().runtime_env().memory_pool);
        let before = pool.reserved();
        let large = predicate.call(vec![
            datafusion::prelude::col("suffix"),
            datafusion::prelude::lit(datafusion::common::ScalarValue::BinaryView(Some(
                vec![9_u8; 4 << 20],
            ))),
        ]);
        let error = match provider.scan(small.state(), None, &[large], None).await {
            Err(error) => error,
            Ok(_) => panic!("oversized Index prefix was admitted"),
        };
        assert!(matches!(error, DataFusionError::ResourcesExhausted(_)), "{error}");
        assert_eq!(pool.reserved(), before);
    }
}
#[tokio::test]
async fn due_snapshot_merges_previous_and_changes() {
    let events = frame_decode::storage::encode_storage_key_prefix("System", "Events").to_vec();
    let first =
        [frame_decode::storage::encode_storage_key_prefix("System", "First").to_vec(), vec![3; 32]]
            .concat();
    let code = events_code();
    let alice = AccountId32::new([3; 32]);
    // reason: every block deposits one transfer from alice; `First` gains alice at 4095, the
    // snapshot point pruning keeps, and loses her at 4096.
    let states: Vec<_> = (4093..=4097_u32)
        .map(|block| {
            let record = AccountRecord {
                phase: Phase::ApplyExtrinsic(0),
                event: RuntimeEvent::Balances(Transfers::Transfer {
                    from: alice.clone(),
                    to: AccountId32::new([5; 32]),
                    amount: block.into(),
                }),
                topics: Vec::new(),
            };
            let mut state = BTreeMap::from([
                (CODE.to_vec(), code.clone()),
                (events.clone(), vec![record].encode()),
            ]);
            if block == 4095 {
                let _ = state.insert(first.clone(), 1_u32.encode());
            }
            state
        })
        .collect();
    let (directory, store, headers, mut authority, document) = runtimes::setup_keeping(
        &states,
        serde_json::json!({}),
        serde_json::json!({}),
        4093,
        shukuzo_store::pruning::Pruning {
            states: Some(core::num::NonZeroU32::new(3).unwrap()),
            blocks: Some(core::num::NonZeroU32::new(3).unwrap()),
        },
    );
    for block in 1..states.len() {
        runtimes::append(
            &store,
            &mut authority,
            &headers[block],
            &states[block - 1],
            &states[block],
        );
    }
    let _ = store.prune().unwrap();
    let head = store.authority_set().head().unwrap().clone();
    drop(store);
    // reason: the snapshot at 4095, the window's first block, is the index's floor, so pruning
    // removes its snapshot at the first history point.
    {
        use redb::ReadableDatabase as _;
        let database = redb::Database::open(directory.path().join("store.redb")).unwrap();
        let read = database.begin_read().unwrap();
        let kind =
            Kind::Storage(file::Storage::Snapshot(Entry::Index(path(AccountId32::type_info()))));
        let files = read.open_table(tests::FILES).unwrap();
        assert!(files.get((kind.clone(), 4093)).unwrap().is_none());
        assert!(files.get((kind, 4095)).unwrap().is_some());
    }
    let store = tests::reopen(directory.path(), &document);
    let mut session = Session::new(&Head::new(store), head, 64 << 20).await.unwrap();
    let rows = tests::rows(
        &mut session,
        &format!(
            "SELECT entry, block, present FROM index('sp_core::crypto::AccountId32', X'{}', 4095, 4097) \
             ORDER BY block, entry, present",
            hex::encode([3; 32]),
        ),
    )
    .await;
    let actual: Vec<_> = (0..rows.num_rows())
        .map(|row| {
            (
                rows.column(0).as_binary::<i32>().value(row).to_vec(),
                rows.column(1).as_primitive::<UInt32Type>().value(row),
                rows.column(2).as_boolean().value(row),
            )
        })
        .collect();
    let [events, first] = [events, first[..32].to_vec()]
        .map(|key| Entry::Main(Entry::of(&key).into_owned()).encode());
    assert_eq!(
        actual,
        [
            (events.clone(), 4095, true),
            (first.clone(), 4095, true),
            (events.clone(), 4096, true),
            (first, 4096, false),
            (events, 4097, true),
        ]
    );
}

#[tokio::test]
async fn unclosed_index_queries_publish_complete_sources_before_lookup() {
    let key =
        [frame_decode::storage::encode_storage_key_prefix("System", "First").as_slice(), &[3; 32]]
            .concat();
    let initial = BTreeMap::from([
        (CODE.to_vec(), events_code()),
        (
            frame_decode::storage::encode_storage_key_prefix("System", "Events").to_vec(),
            Vec::<AccountRecord>::new().encode(),
        ),
        (key.clone(), 1_u32.encode()),
    ]);
    let states: Vec<_> = (0..6)
        .map(|block| {
            let mut state = initial.clone();
            if block > 1 && block % 2 == 0 {
                let _ = state.remove(&key);
            }
            state
        })
        .collect();
    let entry = Entry::Index(path(AccountId32::type_info()));
    let kind = Kind::Storage(file::Storage::Changes(entry.clone()));
    let (_directory, store, headers, mut authority, _document) = runtimes::setup_keeping(
        &states,
        serde_json::json!({}),
        serde_json::json!({}),
        0,
        shukuzo_store::pruning::Pruning::default(),
    );
    assert_eq!(tests::close(&store), Some(0..=0));
    for at in 1..states.len() {
        runtimes::append(&store, &mut authority, &headers[at], &states[at - 1], &states[at]);
    }
    let sql =
        "SELECT value, entry, key_suffix, block, present FROM index('sp_core::crypto::AccountId32',
        X'0303030303030303030303030303030303030303030303030303030303030303', 2, 5)
        ORDER BY block, entry, key_suffix";
    let session = tests::session(&store, 64 << 20).await;
    let (plan, capture) = session.prepare(sql, ParamValues::List(Vec::new()), false).await.unwrap();
    let schema = Arc::new(plan.schema().as_arrow().clone());
    let batches = datafusion::dataframe::DataFrame::new(session.state().clone(), plan)
        .collect()
        .await
        .unwrap();
    let expected = arrow::compute::concat_batches(&schema, &batches).unwrap();
    drop((capture, batches));
    assert_eq!(
        expected.num_rows(),
        4,
        "Index preparation must preserve all four membership transitions"
    );
    drop(session);
    assert!(
        store.pin(&kind, 2).is_ok(),
        "Index query must materialize complete native sources before lookup"
    );
    let identity = store.pin(&kind, 2).unwrap().file();
    let repeated = tests::session(&store, 64 << 20).await;
    let (plan, capture) =
        repeated.prepare(sql, ParamValues::List(Vec::new()), false).await.unwrap();
    let later = datafusion::dataframe::DataFrame::new(repeated.state().clone(), plan)
        .collect()
        .await
        .unwrap();
    assert_eq!(arrow::compute::concat_batches(&schema, &later).unwrap(), expected);
    assert_eq!(
        store.pin(&kind, 2).unwrap().file(),
        identity,
        "complete captured coverage must be reused by the next Index query"
    );
    drop((capture, later, repeated));
}

#[tokio::test]
async fn dropped_index_preparation_releases_its_work_without_publishing() {
    #[derive(Debug)]
    struct Pool {
        inner: GreedyMemoryPool,
        gate: Mutex<Option<(oneshot::Sender<()>, mpsc::Receiver<()>)>>,
    }

    impl core::fmt::Display for Pool {
        fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
            core::fmt::Display::fmt(&self.inner, f)
        }
    }

    impl MemoryPool for Pool {
        fn name(&self) -> &str {
            self.inner.name()
        }
        fn grow(&self, reservation: &MemoryReservation, additional: usize) {
            self.inner.grow(reservation, additional);
        }
        fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
            self.inner.shrink(reservation, shrink);
        }
        fn try_grow(
            &self,
            reservation: &MemoryReservation,
            additional: usize,
        ) -> datafusion::common::Result<()> {
            self.inner.try_grow(reservation, additional)?;
            if reservation.consumer().name() == "index preparation" {
                let gate = self.gate.lock().take();
                if let Some((entered, resume)) = gate {
                    entered.send(()).expect("waiting for Index construction");
                    resume
                        .recv_timeout(Duration::from_secs(10))
                        .expect("Index construction released");
                }
            }
            Ok(())
        }
        fn reserved(&self) -> usize {
            self.inner.reserved()
        }
        fn memory_limit(&self) -> MemoryLimit {
            self.inner.memory_limit()
        }
    }

    let key =
        [frame_decode::storage::encode_storage_key_prefix("System", "First").as_slice(), &[3; 32]]
            .concat();
    let initial = BTreeMap::from([
        (CODE.to_vec(), events_code()),
        (
            frame_decode::storage::encode_storage_key_prefix("System", "Events").to_vec(),
            Vec::<AccountRecord>::new().encode(),
        ),
        (key.clone(), 1_u32.encode()),
    ]);
    let mut next = initial.clone();
    let _ = next.remove(&key);
    let states = [initial, next];
    let (_directory, store, headers, mut authority, _document) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    assert_eq!(tests::close(&store), Some(0..=0));
    runtimes::append(&store, &mut authority, &headers[1], &states[0], &states[1]);
    let kind = Kind::Storage(file::Storage::Changes(Entry::Index(path(AccountId32::type_info()))));
    assert!(matches!(
        store.pin(&kind, 1),
        Err(error) if error.kind() == ErrorKind::Unavailable
    ));
    let head = Head::new(Arc::clone(&store));
    let declared = head.declared(None, Vec::new()).await.unwrap().unwrap();
    let work = Arc::new(Semaphore::new(1));
    let permit = Arc::clone(&work).try_acquire_owned().unwrap();
    let (entered, waiting) = oneshot::channel();
    let (resume, paused) = mpsc::sync_channel(1);
    let pool = Arc::new(Pool {
        inner: GreedyMemoryPool::new(64 << 20),
        gate: Mutex::new(Some((entered, paused))),
    });
    let session = head.served(&declared, pool.clone(), vec![Arc::new(permit)]).unwrap();
    drop((declared, head));
    let tables = Arc::downgrade(session.tables());
    let sql = "SELECT block, present FROM index('sp_core::crypto::AccountId32',
        X'0303030303030303030303030303030303030303030303030303030303030303', 1, 1)";
    let mut preparing = Box::pin(session.prepare(sql, ParamValues::List(Vec::new()), false));
    assert!(futures::poll!(&mut preparing).is_pending());
    tokio::time::timeout(Duration::from_secs(10), waiting)
        .await
        .expect("Index construction entered")
        .unwrap();
    assert!(pool.reserved() > 0);
    drop(preparing);
    drop(session);
    assert_eq!(work.available_permits(), 0);
    assert!(tables.upgrade().is_some());
    resume.send(()).unwrap();
    let _finished = tokio::time::timeout(Duration::from_secs(10), work.acquire_owned())
        .await
        .expect("cancelled preparation completed")
        .unwrap();
    assert_eq!(pool.reserved(), 0);
    assert!(tables.upgrade().is_none());
    assert!(matches!(
        store.pin(&kind, 1),
        Err(error) if error.kind() == ErrorKind::Unavailable
    ));
    let mut next = tests::session(&store, 64 << 20).await;
    let rows = tokio::time::timeout(Duration::from_secs(10), tests::rows(&mut next, sql))
        .await
        .expect("subsequent Index query completed");
    assert_eq!(rows.num_rows(), 1);
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().value(0), 1);
    assert!(!rows.column(1).as_boolean().value(0));
    let _ = store.pin(&kind, 1).unwrap();
}
