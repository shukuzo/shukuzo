use crate::history::tests;
use crate::history::tests::bodies::{self, Call, EventRecord, Ledger, metadata};
use crate::history::tests::{closed, runtimes};
use crate::session::{Head, Session};
use arrow::array::AsArray as _;
use arrow::datatypes::UInt32Type;
use datafusion::common::ParamValues;
use frame_metadata::v15;
use futures::{StreamExt as _, TryStreamExt as _};
use parity_scale_codec::{Compact, Encode};
use scale_info::form::PortableForm;
use scale_info::{Path, TypeInfo, meta_type};
use shukuzo_test_support::runtime::metadata_code;

use shukuzo_core::memory::Budget;
use shukuzo_core::merkle::Entry;
use shukuzo_store::file::{self, Kind};
use shukuzo_store::import::Occurrence;
use shukuzo_store::{ErrorKind, Store};
use shukuzo_test_utils::directory::Scratch;
use sp_core::crypto::{AccountId32, Ss58Codec as _};
use sp_runtime::generic::Preamble;
use sp_runtime::{MultiAddress, OpaqueExtrinsic};
use sp_storage::well_known_keys::CODE;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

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
        ([prefix("Pair"), vec![3; 64]].concat(), 1_u32.encode()),
    ]);
    let mut middle = before.clone();
    let _ = middle.insert([prefix("First"), vec![3; 32]].concat(), 2_u32.encode());
    let _ = middle.insert([prefix("First"), vec![5; 32]].concat(), 2_u32.encode());
    let _ = middle.remove(&[prefix("Second"), vec![5; 32]].concat());
    let _ = middle.insert([prefix("Pair"), vec![7; 32], vec![8; 32]].concat(), 1_u32.encode());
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
        Some(42),
        &[],
    );
    (directory, store, document)
}

#[tokio::test]
async fn arguments_use_indexed_key_domains() {
    let (_directory, store, _document) = store();
    let mut session = tests::session(&store, 64 << 20).await;
    let account = AccountId32::new([3; 32]);
    let address = account.to_ss58check_with_version(42_u16.into());
    let sql = "SELECT * FROM index('sp_core::crypto::AccountId32', X'0303030303030303030303030303030303030303030303030303030303030303', 4094, 4095) ORDER BY block, entry, key";
    let found = tests::rows(&mut session, sql).await;
    let text = sql.replace(
        "X'0303030303030303030303030303030303030303030303030303030303030303'",
        &format!("'{address}'"),
    );
    assert_eq!(tests::rows(&mut session, &text).await, found);
    let foreign = account.to_ss58check_with_version(105_u16.into());
    let error = session
        .prepare(&text.replace(&address, &foreign), ParamValues::List(Vec::new()), false)
        .await
        .err()
        .unwrap();
    assert!(shukuzo_core::error::report(&error).contains(&foreign), "{error}");
    assert_eq!(found.num_rows(), 2);
    assert_eq!(
        found.column(3).as_string_view().iter().collect::<Vec<_>>(),
        [Some("First"), Some("Second")]
    );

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
        let states: Vec<_> = states;
        let (_directory, store, headers, mut authority, _) =
            runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
        assert_eq!(tests::close(&store), Some(0..=0));
        for at in 1..states.len() {
            runtimes::append(&store, &mut authority, &headers[at], &states[at - 1], &states[at]);
        }
        let mut session = tests::session(&store, 64 << 20).await;
        let query = |value: &str, from: u32, to: u32| {
            format!(
                "SELECT block, pallet, entry, key, present FROM index('{}', {value}, {from}, {to}) ORDER BY block, entry, present",
                requested.segments.join("::")
            )
        };
        if matches!(case, "ambiguous" | "upgrade") {
            let error = session
                .prepare(
                    &format!("{} LIMIT 0", query("70000", 0, 2)),
                    ParamValues::List(Vec::new()),
                    false,
                )
                .await
                .map(|(plan, _)| plan)
                .unwrap_err();
            let report = shukuzo_core::error::report(&error);
            assert!(report.contains("different logical types"), "{report}");
            continue;
        }
        let cases = [
            ("70000", 0, 0, Key(70_000).encode(), vec![(0, "First", true), (0, "Second", true)]),
            ("70000", 1, 2, Key(70_000).encode(), Vec::new()),
        ];
        for (value, from, to, encoded, entries) in cases {
            let rows = tests::rows(&mut session, &query(value, from, to)).await;
            assert!(rows.columns().iter().all(|column| column.null_count() == 0));
            let actual: Vec<_> = (0..rows.num_rows())
                .map(|row| {
                    (
                        rows.column(0).as_primitive::<UInt32Type>().value(row),
                        rows.column(1).as_string_view().value(row),
                        rows.column(2).as_string_view().value(row),
                        rows.column(3).as_binary_view().value(row).to_vec(),
                        rows.column(4).as_boolean().value(row),
                    )
                })
                .collect();
            let expected: Vec<_> = entries
                .into_iter()
                .map(|(block, name, present)| {
                    (block, "Ledger", name, [prefix(name), encoded.clone()].concat(), present)
                })
                .collect();
            assert_eq!(actual, expected, "{case}: {value} in {from}..={to}");
        }

        for value in ["-1", "70000.0", "'70000'", "NULL", "4294967296"] {
            assert!(
                session
                    .prepare(&query(value, 0, 0), ParamValues::List(Vec::new()), false)
                    .await
                    .map(|(plan, _)| plan)
                    .is_err(),
                "{case}: {value}"
            );
        }
    }
}

#[tokio::test]
async fn needs_its_sources() {
    const QUERY: &str = "index('sp_core::crypto::AccountId32',
        X'0303030303030303030303030303030303030303030303030303030303030303', 4094, 4095)";
    let (_directory, original, _document) = store();
    let mut session = tests::session(&original, 64 << 20).await;
    for (sql, expected) in [
        (format!("SELECT count(*) FROM {QUERY}"), 2),
        (format!("SELECT count(*) FROM {QUERY} a JOIN {QUERY} b USING(key, block)"), 2),
        (
            format!(
                "SELECT count(*) FROM (VALUES (1)) a(id) LEFT JOIN {QUERY} b ON false WHERE b.entry IS NULL"
            ),
            1,
        ),
    ] {
        let rows = tests::rows(&mut session, &sql).await;
        assert_eq!(rows.column(0).as_primitive::<arrow::datatypes::Int64Type>().value(0), expected);
    }
    let (directory, store, document) = store();
    let head = store.authority_set().head().unwrap().clone();
    drop(store);
    assert!(
        tests::forget(
            directory.path(),
            &[
                Kind::Storage(file::Storage::Changes(Entry::Extrinsics)),
                Kind::Storage(file::Storage::Snapshot(Entry::Extrinsics)),
            ]
        ) > 0
    );
    let store = tests::reopen(directory.path(), &document);
    let mut session = Session::new(&Head::new(store), head, 64 << 20).unwrap();
    let keys = tests::rows(&mut session, &format!("SELECT * FROM {QUERY}")).await;
    assert_eq!(keys.num_rows(), 2);
    let error = session.prepare(
        "SELECT index FROM extrinsics WHERE block = 4094 AND address.\"Id\" = '5C7C2Z5sWbytvHpuLTvzKunJpfgokjk1expression'",
        ParamValues::List(Vec::new()), false,
    ).await.map(|(plan, _)| plan).unwrap_err();
    assert_eq!(
        crate::error::wording(&error).to_string(),
        "extrinsics: no history is kept at block 4094; `shukuzo status` names the history this store keeps"
    );
}

/// A key lookup at the first history point, whose parent is the raw bootstrap state, is refused
/// with the block a lookup can start at, from which it answers.
#[tokio::test]
async fn keys_before_the_first_typed_parent_name_their_start() {
    let (_directory, store, _document) = store();
    let first = store.first_history_point().unwrap();
    let start = shukuzo_store::import::keys_after(first);
    let mut session = tests::session(&store, 64 << 20).await;
    let query = |from| {
        format!(
            "SELECT count(*) FROM index('sp_core::crypto::AccountId32', \
             X'0303030303030303030303030303030303030303030303030303030303030303', {from}, 4095)"
        )
    };
    let error = session
        .prepare(&query(first), ParamValues::List(Vec::new()), false)
        .await
        .map(|(plan, _)| plan)
        .unwrap_err();
    let report = shukuzo_core::error::report(&error);
    assert!(
        report.contains(&format!(
            "keys at block {first} have no typed parent state; lookup can start at block {start}"
        )),
        "{report}"
    );
    let rows = tests::rows(&mut session, &query(start)).await;
    assert!(rows.column(0).as_primitive::<arrow::datatypes::Int64Type>().value(0) > 0);
}

#[tokio::test]
async fn accepts_a_proven_empty_source_without_its_snapshot() {
    let (directory, original, document) = store();
    let sql = "SELECT * FROM index('sp_core::crypto::AccountId32',
        X'0303030303030303030303030303030303030303030303030303030303030303', 4094, 4095)
        ORDER BY block, entry, key";
    let mut session = tests::session(&original, 64 << 20).await;
    let expected = tests::rows(&mut session, sql).await;
    assert_eq!(expected.num_rows(), 2);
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

/// A key of `Pair`, the last storage entry the runtime declares, is named.
#[tokio::test]
async fn names_a_key_of_the_last_declared_entry() {
    let (_directory, store, _document) = store();
    let mut session = tests::session(&store, 64 << 20).await;
    let rows = tests::rows(
        &mut session,
        "SELECT block, pallet, entry, key, present FROM index('sp_core::crypto::AccountId32',
            X'0707070707070707070707070707070707070707070707070707070707070707', 4094, 4095)",
    )
    .await;
    assert_eq!(rows.num_rows(), 1);
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().value(0), 4094);
    assert_eq!(rows.column(1).as_string_view().value(0), "Ledger");
    assert_eq!(rows.column(2).as_string_view().value(0), "Pair");
    assert_eq!(
        rows.column(3).as_binary_view().value(0),
        [prefix("Pair"), vec![7; 32], vec![8; 32]].concat()
    );
    assert!(rows.column(4).as_boolean().value(0));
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
    events_runtime(1, "Events", Some(Vec::<AccountRecord>::new().encode()))
}

/// [`events_code`] at `version` with its events under `event_entry`, which declares `default`.
fn events_runtime(version: u32, event_entry: &'static str, default: Option<Vec<u8>>) -> Vec<u8> {
    records_runtime::<AccountRecord, RuntimeEvent, Transfers>(version, event_entry, default, 9)
}

fn records_runtime<R: TypeInfo + 'static, E: TypeInfo + 'static, T: TypeInfo + 'static>(
    version: u32,
    event_entry: &'static str,
    default: Option<Vec<u8>>,
    index: u8,
) -> Vec<u8> {
    let modifier = match default {
        Some(_) => v15::StorageEntryModifier::Default,
        None => v15::StorageEntryModifier::Optional,
    };
    let mut entries = vec![v15::StorageEntryMetadata {
        name: event_entry,
        modifier,
        ty: v15::StorageEntryType::Plain(meta_type::<Vec<R>>()),
        default: default.unwrap_or_default(),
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
        version,
        1,
        v15::RuntimeMetadataV15::new(
            vec![v15::PalletMetadata {
                name: "Balances",
                storage: Some(v15::PalletStorageMetadata { prefix: "System", entries }),
                calls: None,
                event: Some(v15::PalletEventMetadata { ty: meta_type::<T>() }),
                constants: Vec::new(),
                error: None,
                index,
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
                event_enum_ty: meta_type::<E>(),
                error_enum_ty: meta_type::<()>(),
            },
            v15::CustomMetadata { map: BTreeMap::new() },
        )
        .into(),
    )
}

fn paid() -> accounts::Outer {
    accounts::Outer::Balances(accounts::Transfer::Paid(AccountId32::new([3; 32])))
}

fn empty() -> accounts::Outer {
    accounts::Outer::Balances(accounts::Transfer::Empty)
}

#[tokio::test]
async fn a_tuple_keeps_its_declared_order() {
    let record = (empty(), false);
    assert_eq!(record.encode(), [0, 0, 0]);
    let rows = layout([record, (paid(), true)], "_0").await;
    assert_eq!(rows.schema().field(3).name(), "_0");
    assert_eq!(rows.schema().field(4).name(), "_1");
    assert_eq!(rows.column(4).as_boolean().iter().collect::<Vec<_>>(), [Some(false), Some(true)]);
}

#[derive(Encode, TypeInfo)]
struct Moved {
    phase: accounts::Nested,
    other: u8,
    event: accounts::Outer,
}

#[tokio::test]
async fn an_event_in_the_phase_is_not_the_direct_event() {
    let rows = layout(
        [
            Moved { phase: accounts::Nested::Contains(paid()), other: 73, event: empty() },
            Moved { phase: accounts::Nested::Contains(empty()), other: 29, event: paid() },
        ],
        "event",
    )
    .await;
    let phase = rows.column_by_name("phase").unwrap().as_struct();
    assert_eq!(
        phase.column_by_name("tag").unwrap().as_string_view().iter().collect::<Vec<_>>(),
        [Some("Contains"), Some("Contains")]
    );
    assert_eq!(
        rows.column_by_name("other")
            .unwrap()
            .as_primitive::<arrow::datatypes::UInt8Type>()
            .values(),
        &[73, 29]
    );
}

async fn layout<R: TypeInfo + Encode + 'static>(
    records: [R; 2],
    column: &str,
) -> arrow::array::RecordBatch {
    let code =
        records_runtime::<R, accounts::Outer, accounts::Transfer>(1, "Events", Some(vec![0]), 0);
    let key = frame_decode::storage::encode_storage_key_prefix("System", "Events").to_vec();
    let before = BTreeMap::from([(CODE.to_vec(), code)]);
    let mut after = before.clone();
    let _ = after.insert(key, records.as_slice().encode());
    let (_directory, store, _, _) =
        tests::imported(vec![before, after.clone(), after], Default::default(), None, &[], false);
    let mut session = tests::session(&store, 64 << 20).await;
    let rows =
        tests::rows(&mut session, "SELECT * FROM events WHERE block = 4094 ORDER BY index").await;
    assert_eq!(rows.num_rows(), 2);
    assert_eq!(
        rows.column_by_name("index").unwrap().as_primitive::<UInt32Type>().values(),
        &[0, 1]
    );
    let event = rows.column_by_name(column).unwrap().as_struct();
    assert_eq!(
        event.column_by_name("pallet").unwrap().as_string_view().iter().collect::<Vec<_>>(),
        [Some("Balances"), Some("Balances")]
    );
    assert_eq!(
        event.column_by_name("name").unwrap().as_string_view().iter().collect::<Vec<_>>(),
        [Some("Empty"), Some("Paid")]
    );
    assert_eq!(
        event.column_by_name("encoded").unwrap().as_binary_view().iter().collect::<Vec<_>>(),
        [Some(empty().encode().as_slice()), Some(paid().encode().as_slice())]
    );

    let entry = Entry::Index(path(AccountId32::type_info()));
    let head = store.finalized(None).unwrap().unwrap();
    let budget = Arc::new(Budget::new(64 << 20).unwrap());
    let request = shukuzo_store::import::Requested {
        entries: BTreeSet::from([entry.clone()]),
        blocks: 4094..=4094,
    };
    let history = store.history(&head, &[request], Some(&budget)).unwrap();
    let prepared = store
        .prepare_lookup(
            Arc::new(history),
            entry,
            Occurrence::Events,
            4094..=4094,
            &[&[]],
            &budget,
            &|| true,
        )
        .unwrap();
    let mut charge = shukuzo_core::memory::Charge::default();
    let posted: Vec<_> = prepared
        .rows(&[], usize::MAX, &mut charge, &|| true)
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let source = Entry::Main(
        Entry::of(&frame_decode::storage::encode_storage_key_prefix("System", "Events"))
            .into_owned(),
    );
    let expected = (vec![3_u8; 32], source, [0_u8, 1, 4].as_slice()).encode();
    assert_eq!(posted.len(), 1, "only event 1 carries the account inside its arm: {posted:?}");
    assert_eq!(posted[0].key(), expected.as_slice());
    rows
}

#[tokio::test]
async fn indexed_events_read_the_certified_pinned_source() {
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
            tests::imported(states.clone(), Default::default(), None, &[], closed);
        let entry = Entry::Main(Entry::of(&events).into_owned());
        let lookup = "SELECT block, index FROM events('sp_core::crypto::AccountId32',
            X'0303030303030303030303030303030303030303030303030303030303030303', 4094, 4095) ORDER BY block, index";
        let mut session = tests::session(&store, 64 << 20).await;
        let rows = tests::rows(&mut session, lookup).await;
        assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[4094, 4094, 4095]);
        assert_eq!(rows.column(1).as_primitive::<UInt32Type>().values(), &[0, 1, 1]);
        if !closed {
            continue;
        }
        for kind in [
            Kind::Storage(file::Storage::Changes(entry.clone())),
            Kind::Storage(file::Storage::Snapshot(entry.clone())),
        ]
        .into_iter()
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
        let session = Session::new(&Head::new(Arc::clone(&store)), head, 64 << 20).unwrap();
        let snapshot = Kind::Storage(file::Storage::Snapshot(entry.clone()));
        core::assert_matches!(
            store.changes(&snapshot, 4093).and_then(|input| {
                let mut scan = input.scan_blocks(input.range(), None, 16 << 20)?;
                scan.read(16 << 20)
            }),
            Err(_)
        );
        let (plan, _capture) =
            session.prepare(lookup, ParamValues::List(Vec::new()), false).await.unwrap();
        let error = datafusion::dataframe::DataFrame::new(session.state().clone(), plan)
            .collect()
            .await
            .unwrap_err();
        assert!(shukuzo_core::error::report(&error).contains("events at block 4094"), "{error}");
    }
}

/// An answer passes once over each block's events value, however many of its events it holds,
/// and reads the events the walk of the block reads, through the postings closing wrote too; a
/// posting whose position the value does not hold, whose event there carries other pallet and
/// variant indices or whose block keeps no value is refused as damage.
#[tokio::test]
async fn an_answer_passes_once_over_a_block_and_reads_the_events_the_walk_reads() {
    let events = frame_decode::storage::encode_storage_key_prefix("System", "Events").to_vec();
    let code = events_code();
    let [alice, bob] = [3, 5].map(|byte| AccountId32::new([byte; 32]));
    let record = |position: u32| {
        let (from, to) = if position.is_multiple_of(3) { (&alice, &bob) } else { (&bob, &alice) };
        let event = if position % 4 == 1 {
            Transfers::Endowed(Some(from.clone()))
        } else {
            Transfers::Transfer { from: from.clone(), to: to.clone(), amount: position.into() }
        };
        AccountRecord {
            phase: Phase::ApplyExtrinsic(position),
            event: RuntimeEvent::Balances(event),
            topics: vec![[7; 32]; usize::try_from(position % 3).unwrap()],
        }
    };
    // reason: records of several sizes; the second block holds more of alice's events than a
    // batch of 8,192 rows, and the third block keeps no value.
    let values = [(0..70).map(record).collect::<Vec<_>>(), (0..12_000).map(record).collect()];
    let mut states: Vec<_> = values
        .iter()
        .map(|records| {
            BTreeMap::from([(CODE.to_vec(), code.clone()), (events.clone(), records.encode())])
        })
        .collect();
    states.push(BTreeMap::from([(CODE.to_vec(), code.clone())]));
    let (_directory, store, _, _) = closed(states, Default::default(), None, &[]);
    let mut session = tests::session(&store, 256 << 20).await;

    let busiest = crate::probe::tests::Watch::new(values[1].encode());
    let keyed = tests::rows(
        &mut session,
        "SELECT * FROM events('sp_core::crypto::AccountId32',
            X'0303030303030303030303030303030303030303030303030303030303030303', 4093, 4095)
            ORDER BY block, index",
    )
    .await;
    assert_eq!(busiest.passes(), 1);
    let walked = tests::rows(
        &mut session,
        "SELECT * FROM events WHERE block BETWEEN 4093 AND 4095 ORDER BY block, index",
    )
    .await;
    let pairs = |rows: &arrow::record_batch::RecordBatch| {
        let blocks = rows.column(0).as_primitive::<UInt32Type>().values().to_vec();
        let indices = rows.column(2).as_primitive::<UInt32Type>().values().to_vec();
        blocks.into_iter().zip(indices).collect::<Vec<_>>()
    };
    let posted: BTreeSet<_> = pairs(&keyed).into_iter().collect();
    let mask: arrow::array::BooleanArray =
        pairs(&walked).iter().map(|pair| Some(posted.contains(pair))).collect();
    // reason: every transfer names alice, and an endowment names her at a position divisible by 3.
    assert_eq!(keyed.num_rows(), 58 + 10_000);
    assert_eq!(arrow::compute::filter_record_batch(&walked, &mask).unwrap(), keyed);

    let statement = events_statement(&session);
    let reader = crate::events::Reader::open(&statement, 4093..=4095, "events").unwrap();
    let budget = Arc::new(Budget::new(256 << 20).unwrap());
    let mut charge = budget.charge(0).unwrap();
    for (block, records) in (4093..).zip(&values) {
        let mut walk = Vec::new();
        records_with(&reader, block, None, &mut charge, |records, _| records.walk(read(&mut walk)))
            .unwrap();
        assert_eq!(walk.len(), records.len());
        let witness = |index: u32| {
            let walked = &walk[usize::try_from(index).unwrap()];
            (block, crate::events::Witness { index, tags: [walked.2[0], walked.2[1]] })
        };
        let last = u32::try_from(records.len()).unwrap() - 1;
        let all: Vec<_> = (0..=last).map(witness).collect();
        for witnesses in [vec![witness(0)], vec![witness(last / 2)], vec![witness(last)], all] {
            let watch = crate::probe::tests::Watch::new(records.encode());
            let mut at = Vec::new();
            records_with(&reader, block, Some(&witnesses), &mut charge, |records, _| {
                records.walk(read(&mut at))
            })
            .unwrap();
            let wanted: Vec<_> = witnesses
                .iter()
                .map(|(_, witness)| walk[usize::try_from(witness.index).unwrap()].clone())
                .collect();
            assert_eq!((at, watch.passes()), (wanted, 1));
        }
        let (_, middle) = witness(last / 2);
        let past = crate::events::Witness { index: last + 1, ..middle };
        let other = crate::events::Witness { tags: [middle.tags[0], middle.tags[1] ^ 1], ..middle };
        for witness in [past, other] {
            let refused = records_with(
                &reader,
                block,
                Some(&[(block, witness)]),
                &mut charge,
                |records, _| records.walk(|_| Ok(())),
            );
            damaged(refused, &format!("event {} at block {block}", witness.index));
        }
    }
    let witness = crate::events::Witness { index: 0, tags: [9, 4] };
    let refused =
        records_with(&reader, 4095, Some(&[(4095, witness)]), &mut charge, |records, _| {
            records.walk(|_| Ok(()))
        });
    damaged(refused, "event 0 at block 4095");
}

/// A posting needs a stored value. A block keeping none, never written or deleted, refuses the
/// event posted there as damage before decoding anything, whether the runtime declares a default
/// holding that very event or no default.
#[tokio::test]
async fn a_posted_event_needs_a_stored_value() {
    let events = frame_decode::storage::encode_storage_key_prefix("System", "Events").to_vec();
    let stored = vec![AccountRecord {
        phase: Phase::ApplyExtrinsic(0),
        event: RuntimeEvent::Balances(Transfers::Endowed(Some(AccountId32::new([3; 32])))),
        topics: Vec::new(),
    }]
    .encode();
    for default in [Some(stored.clone()), None] {
        let code = events_runtime(1, "Events", default.clone());
        // reason: 4093 never writes the value, 4094 writes it and 4095 deletes it.
        let states = [None, Some(&stored), None]
            .map(|value| {
                core::iter::once((CODE.to_vec(), code.clone()))
                    .chain(value.map(|value| (events.clone(), value.clone())))
                    .collect()
            })
            .to_vec();
        let (_directory, store, _, _) = closed(states, Default::default(), None, &[]);
        let session = tests::session(&store, 64 << 20).await;
        let statement = events_statement(&session);
        let reader = crate::events::Reader::open(&statement, 4093..=4095, "events").unwrap();
        let mut charge = Arc::new(Budget::new(64 << 20).unwrap()).charge(0).unwrap();
        let mut walk = Vec::new();
        records_with(&reader, 4094, None, &mut charge, |records, _| records.walk(read(&mut walk)))
            .unwrap();
        let witness = crate::events::Witness { index: 0, tags: [walk[0].2[0], walk[0].2[1]] };
        let decoded = crate::probe::tests::Watch::new(stored.clone());
        for block in [4093, 4095] {
            let mut delivered = Vec::new();
            let refused = records_with(
                &reader,
                block,
                Some(&[(block, witness)]),
                &mut charge,
                |records, _| records.walk(read(&mut delivered)),
            );
            damaged(refused, &format!("event 0 at block {block}"));
            assert!(delivered.is_empty(), "{default:?} at {block}");
        }
        assert_eq!(decoded.passes(), 0, "{default:?}");
    }
}

/// The value's end is checked when the last event posted is its last event: one event followed by
/// a stray byte is refused as the walk refuses it.
#[tokio::test]
async fn a_last_posted_event_checks_the_end_of_its_value() {
    let events = frame_decode::storage::encode_storage_key_prefix("System", "Events").to_vec();
    let mut value = vec![AccountRecord {
        phase: Phase::ApplyExtrinsic(0),
        event: RuntimeEvent::Balances(Transfers::Endowed(Some(AccountId32::new([3; 32])))),
        topics: Vec::new(),
    }]
    .encode();
    let code = events_code();
    let valid = BTreeMap::from([(CODE.to_vec(), code.clone()), (events.clone(), value.clone())]);
    value.push(255);
    let junk = BTreeMap::from([(CODE.to_vec(), code), (events, value)]);
    // reason: the ranges after 4093 stay open, so closing never extracts the stray byte.
    let (_directory, store, _, _) =
        tests::imported(vec![valid, junk.clone(), junk], Default::default(), None, &[], false);
    let session = tests::session(&store, 64 << 20).await;
    let statement = events_statement(&session);
    let reader = crate::events::Reader::open(&statement, 4093..=4094, "events").unwrap();
    let mut charge = Arc::new(Budget::new(64 << 20).unwrap()).charge(0).unwrap();
    let mut walk = Vec::new();
    records_with(&reader, 4093, None, &mut charge, |records, _| records.walk(read(&mut walk)))
        .unwrap();
    let witness = crate::events::Witness { index: 0, tags: [walk[0].2[0], walk[0].2[1]] };
    let walked =
        records_with(&reader, 4094, None, &mut charge, |records, _| records.walk(|_| Ok(())))
            .unwrap_err();
    let posted =
        records_with(&reader, 4094, Some(&[(4094, witness)]), &mut charge, |records, _| {
            records.walk(|_| Ok(()))
        })
        .unwrap_err();
    let report = shukuzo_core::error::report(&walked);
    assert!(report.contains("block 4094"), "{report}");
    assert_eq!(shukuzo_core::error::report(&posted), report);
}

/// The fields of one event read, owned.
type Read = (u32, Vec<u8>, Vec<u8>);

fn records_with<
    R,
    F: FnOnce(
        crate::events::Records<'_>,
        &mut shukuzo_core::memory::Charge,
    ) -> datafusion::common::Result<R>,
>(
    reader: &crate::events::Reader,
    block: u32,
    witnesses: Option<&[(u32, crate::events::Witness)]>,
    charge: &mut shukuzo_core::memory::Charge,
    body: F,
) -> datafusion::common::Result<R> {
    let run = reader.run(block).ok_or_else(|| {
        crate::error::external("events")(shukuzo_store::StoreError::MissingHistory { block })
    })?;
    let Entry::Main(prefix) = run.source() else {
        return Err(crate::error::external("events")(shukuzo_store::StoreError::MissingHistory {
            block,
        }));
    };
    let mut source = charge.split(0);
    let mut rows = crate::history::as_of_pairs(
        reader.view(),
        reader.head(),
        run.source(),
        &[(prefix.bytes(), block)],
        shukuzo_store::availability::Provenance::Applied,
        &mut source,
        None,
    )
    .map_err(|failure| failure.context(format!("events at block {block}")))?;
    let row = match rows.pop() {
        Some(row) => row,
        None => None,
    };
    crate::events::records_from_row(run, block, row.as_ref(), witnesses, charge, body)
}

/// Collects each event read into `records`.
fn read(
    records: &mut Vec<Read>,
) -> impl FnMut(crate::events::Record<'_>) -> datafusion::common::Result<()> + '_ {
    |record| {
        records.push((record.index, record.bytes.to_vec(), record.event.to_vec()));
        Ok(())
    }
}

/// Asserts `refused` is a refusal of damage in `context`.
fn damaged(refused: datafusion::common::Result<()>, context: &str) {
    let error = refused.unwrap_err();
    let report = shukuzo_core::error::report(&error);
    let kind = match error.find_root() {
        datafusion::common::DataFusionError::External(error) => {
            error.downcast_ref::<shukuzo_store::StoreError>().map(shukuzo_store::StoreError::kind)
        }
        _ => None,
    };
    assert!(kind == Some(ErrorKind::Damaged) && report.contains(context), "{report}");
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
    let store = tests::reopen(directory.path(), &document);
    let mut session = Session::new(&Head::new(store), head, 64 << 20).unwrap();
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
                rows.column(0).as_string_view().value(row),
                rows.column(1).as_primitive::<UInt32Type>().value(row),
                rows.column(2).as_boolean().value(row),
            )
        })
        .collect();
    assert_eq!(actual, [("First", 4095, true), ("First", 4096, false)]);
}

#[tokio::test]
async fn unclosed_index_queries_answer_from_the_open_blocks_without_publishing() {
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
    let world = || {
        let (_directory, store, headers, mut authority, _document) =
            runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
        assert_eq!(tests::close(&store), Some(0..=0));
        for at in 1..states.len() {
            runtimes::append(&store, &mut authority, &headers[at], &states[at - 1], &states[at]);
        }
        (_directory, store)
    };
    let (_reference_directory, store) = world();
    let sql = "SELECT block, pallet, entry, key, present FROM index('sp_core::crypto::AccountId32',
        X'0303030303030303030303030303030303030303030303030303030303030303', 2, 5)
        ORDER BY block, entry, key";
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
    let unpublished = |store: &Arc<Store>| {
        matches!(
            store.pin_lookup_changes(&entry, Occurrence::Keys, 2),
            Err(error) if error.kind() == ErrorKind::Unavailable
        )
    };
    assert!(unpublished(&store), "an Index query must publish nothing");
    let check = async |store: &Arc<Store>| {
        let repeated = tests::session(store, 64 << 20).await;
        let (plan, _capture) =
            repeated.prepare(sql, ParamValues::List(Vec::new()), false).await.unwrap();
        let later = datafusion::dataframe::DataFrame::new(repeated.state().clone(), plan)
            .collect()
            .await
            .unwrap();
        assert_eq!(arrow::compute::concat_batches(&schema, &later).unwrap(), expected);
        assert!(unpublished(store), "an Index query must publish nothing");
    };
    check(&store).await;
    for prepared in [
        core::iter::once(3..=3).collect(),
        vec![3..=3, 2..=5],
        vec![3..=3, 2..=5, 3..=4],
        core::iter::once(2..=4).collect(),
        vec![2..=4, 3..=5],
    ] {
        let (_directory, store) = world();

        let head = store.finalized(None).unwrap().unwrap();
        let budget = Arc::new(Budget::new(64 << 20).unwrap());
        let capture = |blocks| {
            store
                .history(
                    &head,
                    &[shukuzo_store::import::Requested {
                        entries: BTreeSet::from([entry.clone()]),
                        blocks,
                    }],
                    Some(&budget),
                )
                .unwrap()
        };
        for blocks in prepared {
            let history = Arc::new(capture(blocks.clone()));
            let _ = store
                .prepare_lookup(
                    history,
                    entry.clone(),
                    Occurrence::Keys,
                    blocks,
                    &[&[]],
                    &budget,
                    &|| true,
                )
                .unwrap();
        }
        let _ = capture(2..=5)
            .files(&entry, 2..=5, |source, _| {
                assert!(!matches!(source, file::Storage::Changes(_)));
                Ok(())
            })
            .unwrap();
        check(&store).await;
    }
}

#[tokio::test]
async fn public_lookups_agree_with_events_and_report_whole_keys() {
    let event_source =
        frame_decode::storage::encode_storage_key_prefix("System", "Events").to_vec();
    let next_source =
        frame_decode::storage::encode_storage_key_prefix("System", "Recorded").to_vec();
    let first =
        [frame_decode::storage::encode_storage_key_prefix("System", "First").as_slice(), &[3; 32]]
            .concat();
    let second =
        [frame_decode::storage::encode_storage_key_prefix("System", "Second").as_slice(), &[3; 32]]
            .concat();
    let account = |byte| AccountId32::new([byte; 32]);
    let event = |from, to, topics| AccountRecord {
        phase: Phase::ApplyExtrinsic(0),
        event: RuntimeEvent::Balances(Transfers::Transfer {
            from: account(from),
            to: account(to),
            amount: 1,
        }),
        topics,
    };
    let initial = BTreeMap::from([
        (CODE.to_vec(), events_code()),
        (event_source.clone(), Vec::<AccountRecord>::new().encode()),
        (first.clone(), 1_u32.encode()),
    ]);
    let mut block = initial.clone();
    let _ = block.remove(&first);
    let _ = block.insert(second.clone(), 7_u32.encode());
    let _ = block.insert(
        event_source.clone(),
        vec![event(3, 3, Vec::new()), event(4, 4, vec![[3; 32]]), event(4, 3, Vec::new())].encode(),
    );
    let _ = block.insert(
        CODE.to_vec(),
        events_runtime(2, "Recorded", Some(Vec::<AccountRecord>::new().encode())),
    );
    let mut after = block.clone();
    let _ = after.remove(&event_source);
    let _ = after.insert(next_source.clone(), vec![event(4, 3, Vec::new())].encode());
    let _ = after.insert(second.clone(), 9_u32.encode());
    let mut empty = after.clone();
    let _ = empty.insert(next_source, Vec::<AccountRecord>::new().encode());
    let states = [initial, block, after, empty];
    let (_directory, store, headers, mut authority, _) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    assert_eq!(tests::close(&store), Some(0..=0));
    for at in 1..states.len() {
        runtimes::append(&store, &mut authority, &headers[at], &states[at - 1], &states[at]);
    }
    // The closing task writes the genesis block's event and signer files once nothing else is
    // due.
    store.close_all().unwrap();

    let mut session = tests::session(&store, 64 << 20).await;
    let foreign = account(3).to_ss58check_with_version(105_u16.into());
    let account = account(3).to_ss58check_with_version(42_u16.into());
    let path = "sp_core::crypto::AccountId32";
    let indexed = tests::rows(
        &mut session,
        &format!(
            "SELECT * FROM events('{path}', '{account}', block_start => 0, block_end => 3) ORDER BY block, index"
        ),
    )
    .await;
    let ordinary = tests::rows(&mut session,
        "SELECT * FROM events WHERE block BETWEEN 0 AND 3 AND index IN (0, 2) ORDER BY block, index",
    ).await;
    assert_eq!(indexed, ordinary);
    assert_eq!(indexed.column(2).as_primitive::<UInt32Type>().values(), &[0, 2, 0]);
    let sql = format!("SELECT * FROM events('{path}', '{foreign}', 0, 3)");
    let error = session.prepare(&sql, ParamValues::List(Vec::new()), false).await.err().unwrap();
    assert!(shukuzo_core::error::report(&error).contains(&foreign), "{error}");
    let empty =
        tests::rows(&mut session, &format!("SELECT * FROM events('{path}', '{account}', 3, 3)"))
            .await;
    assert_eq!(empty.num_rows(), 0);
    let keys = tests::rows(
        &mut session,
        &format!("SELECT * FROM index('{path}', '{account}') ORDER BY block, entry"),
    )
    .await;
    assert_eq!(
        keys.schema().fields().iter().map(|field| field.name().as_str()).collect::<Vec<_>>(),
        ["block", "timestamp", "pallet", "entry", "key", "present"]
    );
    assert_eq!(keys.column(0).as_primitive::<UInt32Type>().values(), &[0, 1, 1]);
    assert_eq!(keys.column(2).as_string_view().iter().collect::<Vec<_>>(), [Some("Balances"); 3]);
    assert_eq!(
        keys.column(3).as_string_view().iter().collect::<Vec<_>>(),
        [Some("First"), Some("First"), Some("Second")]
    );
    assert_eq!(
        keys.column(4).as_binary_view().iter().collect::<Vec<_>>(),
        [Some(first.as_slice()), Some(first.as_slice()), Some(second.as_slice())]
    );
    assert_eq!(
        keys.column(5).as_boolean().iter().collect::<Vec<_>>(),
        [Some(true), Some(false), Some(true)]
    );
}

#[tokio::test]
async fn public_event_lookup_refuses_a_late_bad_record_for_an_absent_value() {
    let source = frame_decode::storage::encode_storage_key_prefix("System", "Events").to_vec();
    let initial = BTreeMap::from([
        (CODE.to_vec(), events_code()),
        (source.clone(), Vec::<AccountRecord>::new().encode()),
    ]);
    let mut after = initial.clone();
    let mut bytes = Compact(2_u32).encode();
    AccountRecord {
        phase: Phase::Finalization,
        event: RuntimeEvent::Balances(Transfers::Transfer {
            from: AccountId32::new([4; 32]),
            to: AccountId32::new([4; 32]),
            amount: 1,
        }),
        topics: Vec::new(),
    }
    .encode_to(&mut bytes);
    bytes.push(255);
    let _ = after.insert(source, bytes);
    let states = [initial, after];
    let (_directory, store, headers, mut authority, _) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    assert_eq!(tests::close(&store), Some(0..=0));
    runtimes::append(&store, &mut authority, &headers[1], &states[0], &states[1]);
    let session = tests::session(&store, 64 << 20).await;
    let error = session.prepare(
        "SELECT * FROM events('sp_core::crypto::AccountId32', X'0303030303030303030303030303030303030303030303030303030303030303', 1, 1) LIMIT 0",
        ParamValues::List(Vec::new()), false,
    ).await.map(|(plan, _)| plan).unwrap_err();
    let report = shukuzo_core::error::report(&error);
    assert!(report.contains("event 1") && report.contains("block 1"), "{report}");
}

#[test]
fn posting_suffix_borrows_and_checks_its_complete_term() {
    let entry = Entry::Main(Entry::of(&[7; 32]).into_owned());
    for size in [0, 1, 63, 64, 16_383, 16_384] {
        let key = vec![5_u8; size];
        let prefix = vec![3_u8; size].encode();
        let mut term = prefix.clone();
        (&entry, &key).encode_to(&mut term);
        let row = file::Row::new(&term, 0, &[], usize::MAX).unwrap();
        let (source, suffix) = crate::lookup::source(&row, &prefix).unwrap();
        assert_eq!(source, entry);
        assert_eq!(suffix, key);
        assert!(row.key().as_ptr_range().start <= suffix.as_ptr());
        assert!(suffix.as_ptr() <= row.key().as_ptr_range().end);
        for cut in [0, term.len() / 2, term.len() - 1] {
            let short = file::Row::new(&term[..cut], 0, &[], usize::MAX).unwrap();
            let _ = crate::lookup::source(&short, &prefix).unwrap_err();
        }
        term.push(0);
        let extra = file::Row::new(&term, 0, &[], usize::MAX).unwrap();
        let _ = crate::lookup::source(&extra, &prefix).unwrap_err();
    }
}

#[derive(Encode, TypeInfo)]
struct Wide(u64);

#[tokio::test]
async fn public_key_boundary_seeks_both_encodings_and_names_their_sides() {
    let path = path(Key::type_info());
    let code = |wide| {
        let maps = ["First", "Second"].map(|name| v15::StorageEntryMetadata {
            name,
            modifier: v15::StorageEntryModifier::Optional,
            ty: v15::StorageEntryType::Map {
                hashers: vec![v15::StorageHasher::Identity],
                key: if wide { meta_type::<Wide>() } else { meta_type::<Key>() },
                value: meta_type::<u32>(),
            },
            default: Vec::new(),
            docs: Vec::new(),
        });
        let mut declared = metadata(meta_type::<MultiAddress<AccountId32, u32>>(), Vec::from(maps));
        if wide {
            declared.pallets[0].name = String::from("Renamed");
            for ty in &mut declared.types.types {
                if ty.ty.path.segments.last().is_some_and(|name| name == "Wide") {
                    ty.ty.path = path.clone();
                }
            }
        }
        metadata_code(u32::from(wide) + 1, 1, declared.into())
    };
    let old = |entry| [prefix(entry), Key(7).encode()].concat();
    let new = |entry, value| [prefix(entry), Wide(value).encode()].concat();
    let initial = BTreeMap::from([
        (CODE.to_vec(), code(false)),
        (old("First"), 1_u32.encode()),
        (old("Second"), 1_u32.encode()),
    ]);
    let mut upgraded = initial.clone();
    let _ = upgraded.insert(CODE.to_vec(), code(true));
    let mut after = upgraded.clone();
    let _ = after.remove(&old("First"));
    let _ = after.remove(&old("Second"));
    let _ = after.insert(new("First", 7), 1_u32.encode());
    let _ = after.insert(new("Second", 5_000_000_000), 1_u32.encode());
    let states = [initial, upgraded, after];
    let (_directory, store, headers, mut authority, _) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    assert_eq!(tests::close(&store), Some(0..=0));
    for at in 1..states.len() {
        runtimes::append(&store, &mut authority, &headers[at], &states[at - 1], &states[at]);
    }
    let mut session = tests::session(&store, 64 << 20).await;
    let path = path.segments.join("::");
    let rows = tests::rows(&mut session, &format!(
        "SELECT pallet, entry, key, present FROM index('{path}', 7, 2, 2) ORDER BY pallet, entry"
    )).await;
    assert_eq!(rows.num_rows(), 3);
    assert_eq!(
        rows.column(0).as_string_view().iter().collect::<Vec<_>>(),
        [Some("Ledger"), Some("Ledger"), Some("Renamed")]
    );
    assert_eq!(
        rows.column(2).as_binary_view().iter().collect::<Vec<_>>(),
        [
            Some(old("First").as_slice()),
            Some(old("Second").as_slice()),
            Some(new("First", 7).as_slice())
        ]
    );
    assert_eq!(
        rows.column(3).as_boolean().iter().collect::<Vec<_>>(),
        [Some(false), Some(false), Some(true)]
    );
    let wide =
        tests::rows(&mut session, &format!("SELECT key FROM index('{path}', 5000000000, 2, 2)"))
            .await;
    assert_eq!(wide.num_rows(), 1);
    assert_eq!(wide.column(0).as_binary_view().value(0), new("Second", 5_000_000_000));
    let error = session
        .prepare(
            &format!("SELECT * FROM index('{path}', 5000000000, 0, 2) LIMIT 0"),
            ParamValues::List(Vec::new()),
            false,
        )
        .await
        .map(|(plan, _)| plan)
        .unwrap_err();
    assert!(shukuzo_core::error::report(&error).contains("block 0"));
}

#[tokio::test]
async fn signer_equality_reads_an_index_then_falls_back_to_a_strict_run() {
    let code = |indexed| {
        let mut maps = Vec::new();
        for &name in if indexed { &["First", "Second"][..] } else { &["First"][..] } {
            maps.push(v15::StorageEntryMetadata {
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
            1 + u32::from(!indexed),
            1,
            metadata(meta_type::<MultiAddress<AccountId32, u32>>(), maps).into(),
        )
    };
    let body = |address| {
        let mut bytes = Preamble::Signed(address, [9_u8; 64], ()).encode();
        bytes.extend(Call::Ledger(Ledger::Empty).encode());
        OpaqueExtrinsic::from_bytes(&bytes.encode()).unwrap()
    };
    let account = MultiAddress::<AccountId32, u32>::Id(AccountId32::new([3; 32]));
    let raw = MultiAddress::Raw(vec![3_u8; 33]);
    let invalid = MultiAddress::Index(7);
    let before = BTreeMap::from([(CODE.to_vec(), code(true))]);
    let after = BTreeMap::from([(CODE.to_vec(), code(false))]);
    for malformed in [false, true] {
        let (_directory, store, _, _) = tests::imported(
            vec![before.clone(), after.clone(), after.clone()],
            [
                Vec::new(),
                vec![body(account.clone())],
                vec![body(if malformed { invalid.clone() } else { raw.clone() })],
            ],
            Some(42),
            &[],
            false,
        );
        let mut session = tests::session(&store, 64 << 20).await;
        let addr = sp_core::crypto::Ss58Codec::to_ss58check_with_version(
            &AccountId32::new([3; 32]),
            42_u16.into(),
        );
        let query = format!(
            "SELECT block, index FROM extrinsics WHERE block BETWEEN 4094 AND 4095
            AND address.\"Id\" = '{addr}'
            ORDER BY block, index"
        );
        let rows = tests::rows(&mut session, &query).await;
        assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[4094]);
        assert_eq!(rows.column(1).as_primitive::<UInt32Type>().values(), &[0]);
        let positions = tests::rows(&mut session,
            "SELECT block, index, address.\"Id\" FROM extrinsics WHERE block BETWEEN 4094 AND 4095 ORDER BY block",
        ).await;
        assert_eq!(positions.num_rows(), 2);
        assert!(positions.column(2).is_null(1));
    }
}

/// A signer's extrinsics read through the index across runtimes whose signatures have other
/// members, in a statement that reads no signature.
#[tokio::test]
async fn a_signer_reads_across_runtimes_whose_signatures_differ() {
    #[derive(Encode, TypeInfo)]
    struct Narrow {
        first: [u8; 32],
        second: [u8; 32],
    }
    #[derive(Encode, TypeInfo)]
    struct Wide {
        first: [u8; 32],
        second: [u8; 16],
        third: [u8; 16],
    }
    fn body<Signature: Encode>(signature: Signature) -> OpaqueExtrinsic {
        let account = MultiAddress::<AccountId32, u32>::Id(AccountId32::new([3; 32]));
        let mut bytes = Preamble::Signed(account, signature, ()).encode();
        bytes.extend(Call::Ledger(Ledger::Empty).encode());
        OpaqueExtrinsic::from_bytes(&bytes.encode()).unwrap()
    }
    let code = |spec, signature| {
        let map = |name| v15::StorageEntryMetadata {
            name,
            modifier: v15::StorageEntryModifier::Optional,
            ty: v15::StorageEntryType::Map {
                hashers: vec![v15::StorageHasher::Identity],
                key: meta_type::<AccountId32>(),
                value: meta_type::<u32>(),
            },
            default: Vec::new(),
            docs: Vec::new(),
        };
        let address = meta_type::<MultiAddress<AccountId32, u32>>();
        let maps = vec![map("First"), map("Second")];
        metadata_code(spec, 1, bodies::signing::<Ledger, Call>(address, signature, maps).into())
    };
    // reason: block n is typed by the code of state n-1, so the narrow signature types block
    // 4094 and the wide one block 4095.
    let narrow = BTreeMap::from([(CODE.to_vec(), code(1, meta_type::<Narrow>()))]);
    let wide = BTreeMap::from([(CODE.to_vec(), code(2, meta_type::<Wide>()))]);
    let (_directory, store, _, _) = tests::imported(
        vec![narrow, wide.clone(), wide],
        [
            Vec::new(),
            vec![body(Narrow { first: [9; 32], second: [9; 32] })],
            vec![body(Wide { first: [9; 32], second: [9; 16], third: [9; 16] })],
        ],
        Some(42),
        &[],
        false,
    );
    let mut session = tests::session(&store, 64 << 20).await;
    let addr = sp_core::crypto::Ss58Codec::to_ss58check_with_version(
        &AccountId32::new([3; 32]),
        42_u16.into(),
    );
    let rows = tests::rows(
        &mut session,
        &format!(
            "SELECT block, index, call.pallet FROM extrinsics WHERE block BETWEEN 4094 AND 4095
            AND address.\"Id\" = '{addr}'
            ORDER BY block, index"
        ),
    )
    .await;
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[4094, 4095]);
    assert_eq!(rows.column(1).as_primitive::<UInt32Type>().values(), &[0, 0]);
    let pallets = rows.column(2).as_string_view();
    assert!(pallets.iter().all(|pallet| pallet == Some("Ledger")));
}

/// A signer's extrinsics over three runtimes, the middle one without an index, read in one
/// history scan that decodes only the components the statement reads.
#[tokio::test]
async fn a_signer_reads_its_runtimes_in_one_scan_of_the_read_components() {
    #[derive(Encode, TypeInfo)]
    struct Narrow {
        first: [u8; 32],
        second: [u8; 32],
    }
    #[derive(Encode, TypeInfo)]
    struct Wide {
        first: [u8; 32],
        second: [u8; 16],
        third: [u8; 16],
    }
    fn body(account: u8) -> OpaqueExtrinsic {
        let account = MultiAddress::<AccountId32, u32>::Id(AccountId32::new([account; 32]));
        let mut bytes = Preamble::Signed(account, [9_u8; 64], ()).encode();
        bytes.extend(Call::Ledger(Ledger::Empty).encode());
        OpaqueExtrinsic::from_bytes(&bytes.encode()).unwrap()
    }
    let code = |spec, signature, names: &[&'static str]| {
        let maps = names
            .iter()
            .map(|&name| v15::StorageEntryMetadata {
                name,
                modifier: v15::StorageEntryModifier::Optional,
                ty: v15::StorageEntryType::Map {
                    hashers: vec![v15::StorageHasher::Identity],
                    key: meta_type::<AccountId32>(),
                    value: meta_type::<u32>(),
                },
                default: Vec::new(),
                docs: Vec::new(),
            })
            .collect();
        let address = meta_type::<MultiAddress<AccountId32, u32>>();
        metadata_code(spec, 1, bodies::signing::<Ledger, Call>(address, signature, maps).into())
    };
    // reason: block n is typed by the code of state n-1, so blocks 4094, 4095 and 4096 each
    // decode under a runtime of their own, and the second declares no index of accounts.
    let codes = [
        code(1, meta_type::<Narrow>(), &["First", "Second"]),
        code(2, meta_type::<[u8; 64]>(), &["First"]),
        code(3, meta_type::<Wide>(), &["First", "Second"]),
    ];
    let states: Vec<_> = [0, 1, 2, 2]
        .map(|runtime| BTreeMap::from([(CODE.to_vec(), codes[runtime].clone())]))
        .into();
    let setup = tests::Setup { format: Some(42), snapshots: &[], close: false };
    let bodies = [Vec::new(), vec![body(5), body(3)], vec![body(3), body(5)], vec![body(3)]];
    let (_directory, store, _, _) = tests::bootstrapped(codes[0].clone(), states, bodies, &setup);
    let mut session = tests::session(&store, 64 << 20).await;
    let addr = sp_core::crypto::Ss58Codec::to_ss58check_with_version(
        &AccountId32::new([3; 32]),
        42_u16.into(),
    );
    let signed =
        format!("FROM extrinsics WHERE block BETWEEN 4094 AND 4096 AND address.\"Id\" = '{addr}'");
    let rows = tests::rows(
        &mut session,
        &format!("SELECT block, index, call.pallet {signed} ORDER BY block, index"),
    )
    .await;
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[4094, 4095, 4096]);
    assert_eq!(rows.column(1).as_primitive::<UInt32Type>().values(), &[1, 0, 0]);
    let pallets = rows.column(2).as_string_view();
    assert!(pallets.iter().all(|pallet| pallet == Some("Ledger")));
    let count = tests::rows(&mut session, &format!("SELECT count(*) {signed}")).await;
    assert_eq!(count.column(0).as_primitive::<arrow::datatypes::Int64Type>().values(), &[3]);
    let last = format!("SELECT block {signed} ORDER BY block DESC LIMIT 2");
    let last = tests::rows(&mut session, &last).await;
    assert_eq!(last.column(0).as_primitive::<UInt32Type>().values(), &[4096, 4095]);

    let calls = format!("SELECT call {signed}");
    let nodes = tests::documented::partitions(&session, &calls).await;
    let scans: Vec<_> = nodes.iter().filter(|(name, _)| name == "History").collect();
    assert_eq!(scans, [&(String::from("History"), 1)], "{nodes:?}");
    assert!(!nodes.iter().any(|(name, _)| name.contains("Union")), "{nodes:?}");
    let (plan, _statement) =
        session.prepare(&calls, ParamValues::List(Vec::new()), false).await.unwrap();
    let physical = session.state().create_physical_plan(&plan).await.unwrap();
    let mut components = Vec::new();
    let mut seen = Vec::new();
    let _ = datafusion::common::tree_node::TreeNode::apply(&physical, |plan| {
        if let Some(scan) = plan.downcast_ref::<crate::history::Scan>() {
            for input in &scan.source.inputs {
                let Some(typed) = &input.typed else {
                    continue;
                };
                let pointer = Arc::as_ptr(typed);
                if seen.contains(&pointer) {
                    continue;
                }
                seen.push(pointer);
                let declared: Vec<_> = if typed.runs.is_empty() {
                    vec![&typed.declared]
                } else {
                    typed.runs.iter().map(|run| &run.declared).collect()
                };
                for declared in declared {
                    let crate::history::decode::Recipe::Body(projection) =
                        declared.projection.as_ref().unwrap()
                    else {
                        panic!("an extrinsic scan compiles body projections");
                    };
                    let body = projection.body.as_ref().expect("an extrinsic decodes to a struct");
                    let arrow::datatypes::DataType::Struct(members) = body.field().data_type()
                    else {
                        panic!("an extrinsic decodes to a struct")
                    };
                    components.push(
                        members.iter().map(|member| member.name().clone()).collect::<Vec<_>>(),
                    );
                }
            }
        }
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    })
    .unwrap();
    // reason: the signer filter above the scan reads `address` too.
    let read = ["address", "call"].map(String::from);
    assert_eq!(components, vec![read; 3]);
}

#[derive(Encode, TypeInfo)]
struct Signature {
    point: [u8; 32],
    scalar: [u8; 32],
}

#[derive(Encode, TypeInfo)]
struct Recoverable {
    point: [u8; 32],
    scalar: [u8; 32],
    recovery: u8,
}

/// A signer statement over two declarations whose signatures differ in their fields: unread, the
/// signature takes no type, so no run's is cast to the last declaration's; read, it keeps the
/// aligned shape.
#[tokio::test]
async fn signer_lookup_over_declarations_whose_unread_signature_differs() {
    let code = |wide: bool| {
        let signature = if wide { meta_type::<Recoverable>() } else { meta_type::<Signature>() };
        let maps = [("First", meta_type::<AccountId32>()), ("Second", meta_type::<AccountId32>())]
            .into_iter()
            .map(|(name, key)| (name, key, meta_type::<u32>()))
            .chain(core::iter::once(("Signatures", meta_type::<AccountId32>(), signature)))
            .map(|(name, key, value)| v15::StorageEntryMetadata {
                name,
                modifier: v15::StorageEntryModifier::Optional,
                ty: v15::StorageEntryType::Map {
                    hashers: vec![v15::StorageHasher::Identity],
                    key,
                    value,
                },
                default: Vec::new(),
                docs: Vec::new(),
            })
            .collect();
        let mut declared = metadata(meta_type::<MultiAddress<AccountId32, u32>>(), maps);
        let name = if wide { "Recoverable" } else { "Signature" };
        let id = declared
            .types
            .types
            .iter()
            .find(|ty| ty.ty.path.segments.last().is_some_and(|last| last == name))
            .unwrap()
            .id;
        declared.extrinsic.signature_ty = id.into();
        metadata_code(1 + u32::from(wide), 1, declared.into())
    };
    let body = |signature: Vec<u8>| {
        let mut bytes = vec![0x84, 0];
        bytes.extend([3; 32]);
        bytes.extend(signature);
        bytes.extend(Call::Ledger(Ledger::Empty).encode());
        OpaqueExtrinsic::from_bytes(&bytes.encode()).unwrap()
    };
    let narrow = BTreeMap::from([(CODE.to_vec(), code(false))]);
    let wide = BTreeMap::from([(CODE.to_vec(), code(true))]);
    let (_directory, store, _, _) = closed(
        vec![narrow, wide.clone(), wide],
        [
            Vec::new(),
            vec![body(Signature { point: [1; 32], scalar: [2; 32] }.encode())],
            vec![body(Recoverable { point: [1; 32], scalar: [2; 32], recovery: 7 }.encode())],
        ],
        Some(42),
        &[],
    );
    let mut session = tests::session(&store, 64 << 20).await;
    let addr = sp_core::crypto::Ss58Codec::to_ss58check_with_version(
        &AccountId32::new([3; 32]),
        42_u16.into(),
    );
    let signer = format!("block BETWEEN 4094 AND 4095 AND address.\"Id\" = '{addr}'");
    let calls = tests::rows(
        &mut session,
        &format!("SELECT call.pallet, count(*) FROM extrinsics WHERE {signer} GROUP BY 1"),
    )
    .await;
    assert_eq!(calls.num_rows(), 1);
    assert_eq!(calls.column(1).as_primitive::<arrow::datatypes::Int64Type>().values(), &[2]);
    let signatures = tests::rows(
        &mut session,
        &format!("SELECT block, signature FROM extrinsics WHERE {signer} ORDER BY block"),
    )
    .await;
    assert_eq!(signatures.column(0).as_primitive::<UInt32Type>().values(), &[4094, 4095]);
    let signature = signatures.column(1).as_struct();
    let names: Vec<_> = signature.fields().iter().map(|field| field.name().as_str()).collect();
    assert_eq!(names, ["point", "scalar", "recovery"]);
    let recovery = signature.column_by_name("recovery").unwrap();
    assert!(arrow::array::Array::is_null(recovery, 0));
    assert!(arrow::array::Array::is_valid(recovery, 1));
}

#[tokio::test]
async fn events_refuse_a_missing_or_ambiguous_declared_source() {
    for duplicate in [false, true] {
        let mut declared = metadata(meta_type::<MultiAddress<AccountId32, u32>>(), Vec::new());
        let storage = declared.pallets[0].storage.as_mut().unwrap();
        let selected = storage.entries.pop().unwrap();
        if duplicate {
            let mut copy = selected.clone();
            copy.name = String::from("Different");
            storage.entries.extend([selected, copy]);
        }
        let code = metadata_code(1, 1, declared.into());
        let initial = BTreeMap::from([(CODE.to_vec(), code)]);
        let (_directory, store, _, _) = tests::imported(
            vec![initial.clone(), initial.clone(), initial],
            Default::default(),
            None,
            &[],
            false,
        );
        let session = tests::session(&store, 64 << 20).await;
        for (written, sql) in [
            ("events", "SELECT * FROM events WHERE block = 4094 LIMIT 0"),
            (
                "events('sp_core::crypto::AccountId32', X'00', 4094, 4094)",
                "SELECT * FROM events('sp_core::crypto::AccountId32', X'00', 4094, 4094) LIMIT 0",
            ),
        ] {
            let error = session
                .prepare(sql, ParamValues::List(Vec::new()), false)
                .await
                .map(|(plan, _)| plan)
                .unwrap_err();
            let detail = if duplicate {
                "2 storage entries holding its event records, Ledger.Events and Ledger.Different. Read them as the tables Ledger.Events and Ledger.Different."
            } else {
                "no storage entry whose value is a list of records holding its event type. No later runtime of this chain supplies the required declaration."
            };
            assert_eq!(
                crate::error::wording(&error).to_string(),
                format!(
                    "{written} over blocks 4093 to 4095: the runtime of these blocks (spec 1) declares {detail}"
                )
            );
        }
        let _ = session
            .prepare(
                "SELECT block, index FROM extrinsics WHERE block = 4094",
                ParamValues::List(Vec::new()),
                false,
            )
            .await
            .unwrap();
    }
}

/// A statement capturing the events entry, which an events reader reads.
fn events_statement(session: &Session) -> crate::tables::Statement {
    let key = frame_decode::storage::encode_storage_key_prefix("System", "Events");
    let events = Entry::Main(Entry::of(&key).into_owned());
    tests::statement(session, [events])
}

#[tokio::test]
async fn lookup_streams_pause_and_release_all_memory_when_dropped_early() {
    let (_directory, store, _document) = store();
    let head = Head::new(Arc::clone(&store));
    let mut session = head.session(None, 64 << 20).unwrap().unwrap();
    *session.state_mut().config_mut() = session.state().config().clone().with_batch_size(1);
    let pool = Arc::clone(&session.state().runtime_env().memory_pool);
    let mut stream = session
        .stream(
            "SELECT block, key FROM index('sp_core::crypto::AccountId32', \
             X'0303030303030303030303030303030303030303030303030303030303030303', 4094, 4095)",
            ParamValues::List(Vec::new()),
        )
        .await
        .unwrap();
    let first = stream.next().await.unwrap().unwrap();
    assert_eq!(first.num_rows(), 1);
    assert!(pool.reserved() > 0, "live batch and cursor hold memory while paused");
    drop(stream);
    assert!(pool.reserved() > 0, "owned output batch keeps its charge after stream drops");
    drop(first);
    assert_eq!(pool.reserved(), 0, "dropping the batch releases every lookup byte");
}

#[tokio::test]
async fn events_skip_absent_storage_defaults_and_surface_upstream_decode_failure() {
    let event_key = frame_decode::storage::encode_storage_key_prefix("System", "Events").to_vec();
    let default_event = vec![AccountRecord {
        phase: Phase::ApplyExtrinsic(0),
        event: RuntimeEvent::Balances(Transfers::Transfer {
            from: AccountId32::new([1; 32]),
            to: AccountId32::new([2; 32]),
            amount: 9,
        }),
        topics: Vec::new(),
    }]
    .encode();
    let code = events_runtime(1, "Events", Some(default_event));
    let absent = BTreeMap::from([(CODE.to_vec(), code.clone())]);
    let (_directory, store, _, _) = closed(
        vec![absent.clone(), absent.clone(), absent],
        [Vec::new(), Vec::new(), Vec::new()],
        None,
        &[],
    );
    let mut session = tests::session(&store, 64 << 20).await;
    let empty =
        tests::rows(&mut session, "SELECT block, index FROM events WHERE block >= 4093").await;
    assert_eq!(empty.num_rows(), 0, "absent System.Events must never fabricate metadata defaults");

    let valid = BTreeMap::from([
        (CODE.to_vec(), code.clone()),
        (event_key.clone(), Vec::<AccountRecord>::new().encode()),
    ]);
    let corrupt = BTreeMap::from([(CODE.to_vec(), code), (event_key, vec![0xFF, 0xFF])]);
    let (_corrupt_dir, corrupt_store, _, _) = closed(
        vec![valid.clone(), corrupt, valid],
        [Vec::new(), Vec::new(), Vec::new()],
        None,
        &[],
    );
    let head = Head::new(Arc::clone(&corrupt_store));
    let session = head.session(None, 64 << 20).unwrap().unwrap();
    let pool = Arc::clone(&session.state().runtime_env().memory_pool);
    let stream = session
        .stream(
            "SELECT block, index FROM events WHERE block >= 4093",
            ParamValues::List(Vec::new()),
        )
        .await
        .unwrap();
    let error = futures::TryStreamExt::try_collect::<Vec<_>>(stream).await.unwrap_err();
    let text = format!("{}", crate::error::wording(&error));
    assert!(text.contains("block 4094"), "unexpected upstream error: {text}");
    assert_eq!(pool.reserved(), 0, "upstream failure must release all pool memory");
}

fn equal_events_fixture() -> (Scratch, Arc<Store>, Vec<u8>, AccountId32) {
    let event_key = frame_decode::storage::encode_storage_key_prefix("System", "Events").to_vec();
    let code = events_code();
    let alice = AccountId32::new([7; 32]);
    let bob = AccountId32::new([9; 32]);
    let transfer = |amount| AccountRecord {
        phase: Phase::ApplyExtrinsic(0),
        event: RuntimeEvent::Balances(Transfers::Transfer {
            from: alice.clone(),
            to: bob.clone(),
            amount,
        }),
        topics: Vec::new(),
    };
    let before = vec![transfer(1)].encode();
    let repeated = vec![
        transfer(2),
        AccountRecord {
            phase: Phase::ApplyExtrinsic(1),
            event: RuntimeEvent::Balances(Transfers::Endowed(Some(alice.clone()))),
            topics: Vec::new(),
        },
    ]
    .encode();
    let after = vec![transfer(3)].encode();
    let tail = vec![transfer(4)].encode();
    let block_state = |value: Option<&Vec<u8>>| {
        let mut map = BTreeMap::from([(CODE.to_vec(), code.clone())]);
        if let Some(bytes) = value {
            let _ = map.insert(event_key.clone(), bytes.clone());
        }
        map
    };
    // Blocks 4093..=4099: 4094..=4096 carry identical events (store elides 4095 and 4096),
    // 4098 deletes the entry, and 4099 writes a fresh value.
    let states = vec![
        block_state(Some(&before)),
        block_state(Some(&repeated)),
        block_state(Some(&repeated)),
        block_state(Some(&repeated)),
        block_state(Some(&after)),
        block_state(None),
        block_state(Some(&tail)),
    ];
    let (directory, store, headers, mut authority, _) = runtimes::setup_with_blocks_per_file(
        &states,
        serde_json::json!({}),
        serde_json::json!({}),
        4093,
        32,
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
    for _ in 0..8 {
        if tests::close(&store).is_none() {
            break;
        }
    }
    (directory, store, repeated, alice)
}

fn event_block_indices(batch: &arrow::record_batch::RecordBatch) -> Vec<(u32, u32)> {
    let blocks = batch.column(0).as_primitive::<UInt32Type>().values();
    let indices = batch.column(1).as_primitive::<UInt32Type>().values();
    // reason: both columns belong to the same RecordBatch and share its row count.
    blocks.iter().copied().zip(indices.iter().copied()).collect()
}

async fn assert_events_watch(
    session: &mut Session,
    sql: &str,
    repeated: &[u8],
    expected_passes: usize,
    expected: &[(u32, u32)],
) {
    let watch = crate::probe::tests::Watch::new(repeated.to_vec());
    let rows = tests::rows(session, sql).await;
    assert_eq!(watch.passes(), expected_passes, "{sql}");
    assert_eq!(event_block_indices(&rows), expected, "{sql}");
}

#[tokio::test]
async fn events_as_of_repeats_equal_runs_once_and_matches_indexed() {
    let (_directory, store, repeated, alice) = equal_events_fixture();
    let mut session = tests::session(&store, 64 << 20).await;
    let full_expected = [
        (4093, 0),
        (4094, 0),
        (4094, 1),
        (4095, 0),
        (4095, 1),
        (4096, 0),
        (4096, 1),
        (4097, 0),
        (4099, 0),
    ];
    let desc_expected = [
        (4099, 0),
        (4097, 0),
        (4096, 0),
        (4096, 1),
        (4095, 0),
        (4095, 1),
        (4094, 0),
        (4094, 1),
        (4093, 0),
    ];
    assert_events_watch(
        &mut session,
        "SELECT block, index FROM events WHERE block BETWEEN 4093 AND 4099 ORDER BY block, index",
        &repeated,
        1,
        &full_expected,
    )
    .await;
    assert_events_watch(
        &mut session,
        "SELECT block, index FROM events WHERE block = 4095",
        &repeated,
        1,
        &[(4095, 0), (4095, 1)],
    )
    .await;
    let removed =
        tests::rows(&mut session, "SELECT block, index FROM events WHERE block = 4098").await;
    assert_eq!(removed.num_rows(), 0, "removal at 4098 ends the preceding run");
    assert_events_watch(
        &mut session,
        "SELECT block, index FROM events WHERE block BETWEEN 4095 AND 4097 ORDER BY block, index",
        &repeated,
        1,
        &[(4095, 0), (4095, 1), (4096, 0), (4096, 1), (4097, 0)],
    )
    .await;
    assert_events_watch(
        &mut session,
        "SELECT block, index FROM events WHERE block BETWEEN 4093 AND 4095 ORDER BY block, index",
        &repeated,
        1,
        &[(4093, 0), (4094, 0), (4094, 1), (4095, 0), (4095, 1)],
    )
    .await;
    assert_events_watch(
        &mut session,
        "SELECT block, index FROM events WHERE block BETWEEN 4093 AND 4099 ORDER BY block DESC, index ASC",
        &repeated,
        1,
        &desc_expected,
    )
    .await;
    let walked = tests::rows(
        &mut session,
        "SELECT * FROM events WHERE block BETWEEN 4093 AND 4099 ORDER BY block, index",
    )
    .await;
    let alice_hex = hex::encode(<[u8; 32]>::from(alice));
    let keyed = tests::rows(
        &mut session,
        &format!(
            "SELECT * FROM events('sp_core::crypto::AccountId32', X'{alice_hex}', 4093, 4099) \
             ORDER BY block, index"
        ),
    )
    .await;
    assert_eq!(walked, keyed, "ordinary events and indexed events must match row for row");
}

#[tokio::test]
async fn statement_control_counts_events_blocks_read_across_equal_runs() {
    let (_directory, store, _repeated, alice) = equal_events_fixture();
    let head = Head::new(Arc::clone(&store));
    let alice_hex = hex::encode(<[u8; 32]>::from(alice));

    for (sql, expected_rows, expected_blocks) in [
        ("SELECT block, index FROM events WHERE block BETWEEN 4093 AND 4095", 5, 2),
        (
            &format!(
                "SELECT block, index FROM events('sp_core::crypto::AccountId32', X'{alice_hex}', 4093, 4095)"
            ),
            5,
            2,
        ),
    ] {
        let session = head.session(None, 64 << 20).unwrap().unwrap();
        let control = Arc::clone(session.control());
        let batches = session
            .stream(sql, ParamValues::List(Vec::new()))
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let rows: usize = batches.iter().map(arrow::array::RecordBatch::num_rows).sum();
        assert_eq!(rows, expected_rows, "{sql}");
        assert_eq!(control.blocks_read(), expected_blocks, "{sql}");
    }
}
