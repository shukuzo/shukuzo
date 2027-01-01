use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::array::AsArray as _;
use arrow::datatypes::UInt32Type;
use frame_metadata::v15;
use futures::{StreamExt as _, TryStreamExt as _};
use parity_scale_codec::{Compact, Encode};
use scale_info::form::PortableForm;
use scale_info::{Path, TypeInfo};
use shukuzo_core::memory::Budget;
use shukuzo_core::merkle::Entry;
use shukuzo_store::file::{self, Kind};
use shukuzo_store::import::{Occurrence, Posting};
use shukuzo_store::{ErrorKind, Store};
use shukuzo_test_utils::directory::Scratch;
use sp_core::crypto::{AccountId32, Ss58Codec as _};
use sp_runtime::generic::Preamble;
use sp_runtime::{MultiAddress, OpaqueExtrinsic};
use sp_storage::well_known_keys;

use crate::block::set::BlockSet;
use crate::error::Place as _;
use crate::history::tests::bodies::{self, Call, EventRecord, Ledger};
use crate::history::tests::{self, runtimes};
use crate::session::Session;
use crate::session::tests::Head;

#[derive(Encode, TypeInfo)]
struct Other([u8; 32]);

fn prefix(name: &str) -> Vec<u8> {
    frame_decode::storage::encode_storage_key_prefix("Storage", name).to_vec()
}

fn path(ty: scale_info::Type) -> Path<PortableForm> {
    Path { segments: ty.path.segments.into_iter().map(str::to_owned).collect() }
}

fn store() -> (Scratch, Arc<Store>, Vec<u8>) {
    let runtime = |upgraded, name: &str| {
        let entries = [
            (
                "First",
                if upgraded {
                    scale_info::meta_type::<Other>()
                } else {
                    scale_info::meta_type::<AccountId32>()
                },
                1,
            ),
            ("Second", scale_info::meta_type::<AccountId32>(), 1),
            ("Third", scale_info::meta_type::<AccountId32>(), 1),
            ("Pair", scale_info::meta_type::<(AccountId32, AccountId32)>(), 2),
        ]
        .into_iter()
        .map(|(name, key, count)| v15::StorageEntryMetadata {
            name,
            modifier: v15::StorageEntryModifier::Optional,
            ty: v15::StorageEntryType::Map {
                hashers: vec![v15::StorageHasher::Identity; count],
                key,
                value: scale_info::meta_type::<u32>(),
            },
            default: Vec::new(),
            docs: Vec::new(),
        })
        .collect();
        let mut metadata =
            bodies::metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>(), entries);
        metadata.pallets[0].name = String::from(name);
        shukuzo_test_support::runtime::metadata_code(1, 1, metadata.into())
    };
    let before = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), runtime(false, "Ledger")),
        (prefix("Events"), Vec::<EventRecord>::new().encode()),
        ([prefix("First"), vec![3; 32]].concat(), 1_u32.encode()),
        ([prefix("Second"), vec![5; 32]].concat(), 1_u32.encode()),
        ([prefix("Pair"), vec![3; 64]].concat(), 1_u32.encode()),
    ]);
    let mut middle = before.clone();
    let _ = middle.insert(well_known_keys::CODE.to_vec(), runtime(false, "Renamed"));
    let _ = middle.insert([prefix("First"), vec![3; 32]].concat(), 2_u32.encode());
    let _ = middle.insert([prefix("First"), vec![5; 32]].concat(), 2_u32.encode());
    let _ = middle.remove(&[prefix("Second"), vec![5; 32]].concat());
    let _ = middle.insert([prefix("Pair"), vec![7; 32], vec![8; 32]].concat(), 1_u32.encode());
    let mut after = middle.clone();
    let _ = after.insert(well_known_keys::CODE.to_vec(), runtime(true, "Renamed"));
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
    let (directory, store, _, document) = tests::closed(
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
    let mut session = tests::session(&store).await;
    let account = AccountId32::new([3; 32]);
    let address = account.to_ss58check_with_version(42_u16.into());
    let sql = "SELECT * FROM keys(X'0303030303030303030303030303030303030303030303030303030303030303') WHERE block BETWEEN 4094 AND 4095 ORDER BY block, name, key";
    let found = tests::rows(&mut session, sql).await;
    let text = sql.replace(
        "X'0303030303030303030303030303030303030303030303030303030303030303'",
        &format!("'{address}'"),
    );
    assert_eq!(tests::rows(&mut session, &text).await, found);
    let foreign = account.to_ss58check_with_version(105_u16.into());
    let error = tests::first_error(&session, &text.replace(&address, &foreign)).await;
    assert!(shukuzo_core::error::report(&error).contains(&foreign), "{error}");
    for invalid in ["NULL", "7", "X'03'"] {
        let sql = format!("SELECT key FROM keys({invalid}) WHERE block BETWEEN 4094 AND 4095");
        let error = tests::first_error(&session, &sql).await;
        let report = shukuzo_core::error::report(&error);
        assert!(report.contains("invalid lookup value at block 4094"), "{report}");
    }
    assert_eq!(
        found.column(2).as_string::<i32>().iter().collect::<Vec<_>>(),
        [Some("Ledger"), Some("Renamed")]
    );
    assert_eq!(found.column(5).as_boolean().iter().collect::<Vec<_>>(), [Some(false), Some(true)]);
    assert_eq!(found.num_rows(), 2);
    assert_eq!(
        found.column(3).as_string::<i32>().iter().collect::<Vec<_>>(),
        [Some("First"), Some("Second")]
    );
}

const QUERY: &str = "(SELECT * FROM keys(X'0303030303030303030303030303030303030303030303030303030303030303') WHERE block BETWEEN 4094 AND 4095)";

#[tokio::test]
async fn needs_its_sources() {
    let (_directory, original, _document) = store();
    let mut session = tests::session(&original).await;
    for (sql, expected) in [
        (format!("SELECT count(*) FROM {QUERY}"), 2),
        (format!("SELECT count(*) FROM {QUERY} a JOIN {QUERY} b USING(key, block)"), 2),
        (
            format!(
                "SELECT count(*) FROM (VALUES (1)) a(id) LEFT JOIN {QUERY} b ON false WHERE b.name IS NULL"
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
    let mut session = Session::try_new(&Head::new(store), head).unwrap();
    let keys = tests::rows(&mut session, &format!("SELECT * FROM {QUERY}")).await;
    assert_eq!(keys.num_rows(), 2);
    let error = tests::first_error(&session,
        "SELECT extrinsic FROM extrinsics WHERE block = 4094 AND address.\"Id\" = '5C7C2Z5sWbytvHpuLTvzKunJpfgokjk1expression'",
    ).await;
    assert_eq!(
        crate::error::wording(&error).to_string(),
        "extrinsics: no history is kept at block 4094"
    );
}

#[tokio::test]
async fn accepts_a_proven_empty_source_without_its_snapshot() {
    let (directory, original, document) = store();
    let sql = "SELECT * FROM keys(X'0303030303030303030303030303030303030303030303030303030303030303') WHERE block BETWEEN 4094 AND 4095
        ORDER BY block, name, key";
    let mut session = tests::session(&original).await;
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
    let mut session = tests::session(&reopened).await;
    assert_eq!(tests::rows(&mut session, sql).await, expected);
}

/// A key of `Pair`, the last storage entry the runtime declares, is named.
#[tokio::test]
async fn names_a_key_of_the_last_declared_entry() {
    let (_directory, store, _document) = store();
    let mut session = tests::session(&store).await;
    let rows = tests::rows(
        &mut session,
        "SELECT block, pallet, name, key, present FROM keys(X'0707070707070707070707070707070707070707070707070707070707070707') WHERE block BETWEEN 4094 AND 4095",
    )
    .await;
    assert_eq!(rows.num_rows(), 1);
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().value(0), 4094);
    assert_eq!(rows.column(1).as_string::<i32>().value(0), "Ledger");
    assert_eq!(rows.column(2).as_string::<i32>().value(0), "Pair");
    assert_eq!(
        rows.column(3).as_binary::<i32>().value(0),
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

/// [`events_code`] at version 2, with one map keyed by an account, too few for an index of them.
fn one_account_map_code() -> Vec<u8> {
    let mut metadata = records_metadata::<AccountRecord, RuntimeEvent, Transfers>(
        "Events",
        Some(Vec::<AccountRecord>::new().encode()),
        9,
    );
    let _ = metadata.pallets[0].storage.as_mut().unwrap().entries.pop().unwrap();
    shukuzo_test_support::runtime::metadata_code(2, 1, metadata.into())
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
    let metadata = records_metadata::<R, E, T>(event_entry, default, index);
    shukuzo_test_support::runtime::metadata_code(version, 1, metadata.into())
}

fn records_metadata<R: TypeInfo + 'static, E: TypeInfo + 'static, T: TypeInfo + 'static>(
    event_entry: &'static str,
    default: Option<Vec<u8>>,
    index: u8,
) -> v15::RuntimeMetadataV15 {
    let modifier = match default {
        Some(_) => v15::StorageEntryModifier::Default,
        None => v15::StorageEntryModifier::Optional,
    };
    let mut entries = vec![v15::StorageEntryMetadata {
        name: event_entry,
        modifier,
        ty: v15::StorageEntryType::Plain(scale_info::meta_type::<Vec<R>>()),
        default: default.unwrap_or_default(),
        docs: Vec::new(),
    }];
    for name in ["First", "Second"] {
        entries.push(v15::StorageEntryMetadata {
            name,
            modifier: v15::StorageEntryModifier::Optional,
            ty: v15::StorageEntryType::Map {
                hashers: vec![v15::StorageHasher::Identity],
                key: scale_info::meta_type::<AccountId32>(),
                value: scale_info::meta_type::<u32>(),
            },
            default: Vec::new(),
            docs: Vec::new(),
        });
    }
    v15::RuntimeMetadataV15::new(
        vec![v15::PalletMetadata {
            name: "Balances",
            storage: Some(v15::PalletStorageMetadata { prefix: "System", entries }),
            calls: None,
            event: Some(v15::PalletEventMetadata { ty: scale_info::meta_type::<T>() }),
            constants: Vec::new(),
            error: None,
            index,
            docs: Vec::new(),
        }],
        v15::ExtrinsicMetadata {
            version: 4,
            address_ty: scale_info::meta_type::<MultiAddress<AccountId32, u32>>(),
            call_ty: scale_info::meta_type::<Call>(),
            signature_ty: scale_info::meta_type::<[u8; 64]>(),
            extra_ty: scale_info::meta_type::<()>(),
            signed_extensions: Vec::new(),
        },
        scale_info::meta_type::<()>(),
        Vec::new(),
        v15::OuterEnums {
            call_enum_ty: scale_info::meta_type::<Call>(),
            event_enum_ty: scale_info::meta_type::<E>(),
            error_enum_ty: scale_info::meta_type::<()>(),
        },
        v15::CustomMetadata { map: BTreeMap::new() },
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
    let rows = layout([record, (paid(), true)], &["pallet", "name", "_1"]).await;
    assert_eq!(
        rows.column_by_name("_1").unwrap().as_boolean().iter().collect::<Vec<_>>(),
        [Some(false), Some(true)]
    );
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
        &["phase", "other", "pallet", "name"],
    )
    .await;
    let phase = rows.column_by_name("phase").unwrap().as_struct();
    assert_eq!(
        phase.column_by_name("tag").unwrap().as_string::<i32>().iter().collect::<Vec<_>>(),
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
    fields: &[&str],
) -> arrow::array::RecordBatch {
    let code =
        records_runtime::<R, accounts::Outer, accounts::Transfer>(1, "Events", Some(vec![0]), 0);
    let key = frame_decode::storage::encode_storage_key_prefix("System", "Events").to_vec();
    let before = BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]);
    let mut after = before.clone();
    let _ = after.insert(key, records.as_slice().encode());
    let (_directory, store, _, _) = tests::imported(
        vec![before, after.clone(), after],
        Default::default(),
        Some(42),
        &[],
        false,
    );
    let mut session = tests::session(&store).await;
    let rows =
        tests::rows(&mut session, "SELECT * FROM events WHERE block = 4094 ORDER BY event").await;
    let names = |rows: &arrow::array::RecordBatch| {
        rows.schema().fields().iter().map(|field| field.name().clone()).collect::<Vec<_>>()
    };
    let mut expected = vec!["block", "timestamp", "event"];
    expected.extend_from_slice(fields);
    expected.push("encoded");
    assert_eq!(names(&rows), expected);
    assert_eq!(
        rows.column_by_name("event").unwrap().as_primitive::<UInt32Type>().values(),
        &[0, 1]
    );
    assert_eq!(
        rows.column_by_name("pallet").unwrap().as_string::<i32>().iter().collect::<Vec<_>>(),
        [Some("Balances"), Some("Balances")]
    );
    assert_eq!(
        rows.column_by_name("name").unwrap().as_string::<i32>().iter().collect::<Vec<_>>(),
        [Some("Empty"), Some("Paid")]
    );
    let typed =
        tests::rows(&mut session, "SELECT * FROM events.Balances.Paid WHERE block = 4094").await;
    expected.retain(|member| !matches!(*member, "pallet" | "name" | "encoded"));
    expected.push("value");
    assert_eq!(names(&typed), expected);
    assert_eq!(typed.column_by_name("event").unwrap().as_primitive::<UInt32Type>().values(), &[1]);
    let value = typed.column_by_name("value").unwrap();
    assert_eq!(
        rows.column_by_name("encoded").unwrap().as_binary::<i32>().value(1),
        paid().encode()
    );
    assert_eq!(
        value.as_struct().column(0).as_string::<i32>().value(0),
        AccountId32::new([3; 32]).to_ss58check_with_version(42_u16.into())
    );

    let entry = Entry::Index(path(AccountId32::type_info()));
    let view = store.read_view();
    let head = view.finalized(None).unwrap().unwrap();
    let budget = Arc::new(Budget::try_new(64 << 20).unwrap());
    let (prepared, refusal) = view
        .prepare_lookup(
            &head,
            entry,
            Occurrence::Events,
            4094..=4094,
            shukuzo_store::import::Direction::Forward,
            &budget,
        )
        .unwrap();
    assert!(refusal.is_none(), "{refusal:?}");
    let charge = shukuzo_core::memory::Charge::default();
    let mut cursor = prepared
        .cursor_in(4094..=4094, &[], shukuzo_store::import::Direction::Forward, usize::MAX, &charge)
        .unwrap();
    let posted: Vec<_> = core::iter::from_fn(|| cursor.advance(&prepared, &charge))
        .map(|row| row.unwrap().0)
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
                (well_known_keys::CODE.to_vec(), code.clone()),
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
        let lookup = "SELECT block, event, encoded FROM events(X'0303030303030303030303030303030303030303030303030303030303030303') WHERE block BETWEEN 4094 AND 4095 ORDER BY block, event";
        let mut session = tests::session(&store).await;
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
        let session = Session::try_new(&Head::new(Arc::clone(&store)), head).unwrap();
        let snapshot = Kind::Storage(file::Storage::Snapshot(entry.clone()));
        core::assert_matches!(
            store.changes(&snapshot, 4093).and_then(|input| {
                let mut scan = input.scan_blocks(input.range(), None, 16 << 20)?;
                scan.read(16 << 20)
            }),
            Err(_)
        );
        let (plan, _capture) = session.prepare(lookup, Vec::new()).await.unwrap();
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
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), code.clone()),
                (events.clone(), records.encode()),
            ])
        })
        .collect();
    states.push(BTreeMap::from([(well_known_keys::CODE.to_vec(), code.clone())]));
    let (_directory, store, _, _) = tests::closed(states, Default::default(), Some(42), &[]);
    let mut session = tests::session(&store).await;

    let busiest = crate::probe::tests::Watch::new(values[1].encode());
    let keyed = tests::rows(
        &mut session,
        "SELECT * FROM events(X'0303030303030303030303030303030303030303030303030303030303030303') WHERE block BETWEEN 4093 AND 4095
            ORDER BY block, event",
    )
    .await;
    assert_eq!(busiest.passes(), 1);
    let walked = tests::rows(
        &mut session,
        "SELECT * FROM events WHERE block BETWEEN 4093 AND 4095 ORDER BY block, event",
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

    let statement = tests::statement(&session);
    let reader = crate::events::Reader::open(&statement, 4093..=4095, &"events").unwrap();
    for (block, records) in (4093..).zip(&values) {
        let mut walk = Vec::new();
        records_with(&reader, block, None, read(&mut walk)).unwrap();
        assert_eq!(walk.len(), records.len());
        let witness = |index: u32| {
            let walked = &walk[usize::try_from(index).unwrap()];
            posting(block, index, [walked.2[0], walked.2[1]])
        };
        let last = u32::try_from(records.len()).unwrap() - 1;
        let all: Vec<_> = (0..=last).map(witness).collect();
        for witnesses in [vec![witness(0)], vec![witness(last / 2)], vec![witness(last)], all] {
            let watch = crate::probe::tests::Watch::new(records.encode());
            let mut at = Vec::new();
            records_with(&reader, block, Some(&witnesses), read(&mut at)).unwrap();
            let wanted: Vec<_> = witnesses
                .iter()
                .map(|witness| walk[usize::try_from(witness.index).unwrap()].clone())
                .collect();
            assert_eq!((at, watch.passes()), (wanted, 1));
        }
        let middle = witness(last / 2);
        let past = Posting { index: last + 1, ..middle };
        let other = Posting { tags: [middle.tags[0], middle.tags[1] ^ 1], ..middle };
        for witness in [past, other] {
            let refused = records_with(&reader, block, Some(&[witness]), |_| Ok(()));
            damaged(refused, &format!("event {} at block {block}", witness.index));
        }
    }
    let witness = posting(4095, 0, [9, 4]);
    let refused = records_with(&reader, 4095, Some(&[witness]), |_| Ok(()));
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
                core::iter::once((well_known_keys::CODE.to_vec(), code.clone()))
                    .chain(value.map(|value| (events.clone(), value.clone())))
                    .collect()
            })
            .to_vec();
        let (_directory, store, _, _) = tests::closed(states, Default::default(), None, &[]);
        let session = tests::session(&store).await;
        let statement = tests::statement(&session);
        let reader = crate::events::Reader::open(&statement, 4093..=4095, &"events").unwrap();
        let mut walk = Vec::new();
        records_with(&reader, 4094, None, read(&mut walk)).unwrap();
        let witness = posting(4094, 0, [walk[0].2[0], walk[0].2[1]]);
        let decoded = crate::probe::tests::Watch::new(stored.clone());
        for block in [4093, 4095] {
            let mut delivered = Vec::new();
            let refused = records_with(
                &reader,
                block,
                Some(&[Posting { block, ..witness }]),
                read(&mut delivered),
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
    let valid = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), code.clone()),
        (events.clone(), value.clone()),
    ]);
    value.push(255);
    let junk = BTreeMap::from([(well_known_keys::CODE.to_vec(), code), (events, value)]);
    // reason: the ranges after 4093 stay open, so closing never extracts the stray byte.
    let (_directory, store, _, _) =
        tests::imported(vec![valid, junk.clone(), junk], Default::default(), None, &[], false);
    let session = tests::session(&store).await;
    let statement = tests::statement(&session);
    let reader = crate::events::Reader::open(&statement, 4093..=4094, &"events").unwrap();
    let mut walk = Vec::new();
    records_with(&reader, 4093, None, read(&mut walk)).unwrap();
    let witness = posting(4094, 0, [walk[0].2[0], walk[0].2[1]]);
    let walked = records_with(&reader, 4094, None, |_| Ok(())).unwrap_err();
    let posted = records_with(&reader, 4094, Some(&[witness]), |_| Ok(())).unwrap_err();
    let report = shukuzo_core::error::report(&walked);
    assert!(report.contains("block 4094"), "{report}");
    assert_eq!(shukuzo_core::error::report(&posted), report);
}

fn posting(block: u32, index: u32, tags: [u8; 2]) -> Posting {
    Posting { block, index, tags, continues: false }
}

/// The fields of one event read, owned.
type Read = (u32, Vec<u8>, Vec<u8>);

fn records_with<
    F: for<'record> FnMut(crate::events::Record<'record>) -> datafusion::common::Result<()>,
>(
    reader: &crate::events::Reader,
    block: u32,
    witnesses: Option<&[Posting]>,
    each: F,
) -> datafusion::common::Result<()> {
    let run = reader.enter(block, crate::error::declared::Rule::Events)?;
    let mut reply = Vec::new();
    let mut rows = crate::history::as_of_blocks(
        reader.client(),
        &run.source(),
        core::iter::once(block),
        shukuzo_store::availability::Provenance::Applied,
        &mut reply,
        None,
    )
    .map_err(|failure| failure.at(format!("events at block {block}")))?;
    let payload = rows.pop().flatten().map(|row| row.payload);
    let scan = run.scan(reader)?;
    crate::events::records_from_row(&scan, block, payload, witnesses)?.walk(each)
}

/// Collects each event read into `records`.
fn read(
    records: &mut Vec<Read>,
) -> impl FnMut(crate::events::Record<'_>) -> datafusion::common::Result<()> + '_ {
    |record| {
        records.push((record.index, record.bytes.to_vec(), record.event().to_vec()));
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
                (well_known_keys::CODE.to_vec(), code.clone()),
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
    let mut session = Session::try_new(&Head::new(store), head).unwrap();
    let rows = tests::rows(
        &mut session,
        &format!(
            "SELECT name, block, present FROM keys(X'{}') WHERE block BETWEEN 4095 AND 4097 \
             ORDER BY block, name, present",
            hex::encode([3; 32]),
        ),
    )
    .await;
    let actual: Vec<_> = (0..rows.num_rows())
        .map(|row| {
            (
                rows.column(0).as_string::<i32>().value(row),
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
        (well_known_keys::CODE.to_vec(), events_code()),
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
    let sql = "SELECT block, pallet, name, key, present FROM keys(X'0303030303030303030303030303030303030303030303030303030303030303') WHERE block BETWEEN 2 AND 5
        ORDER BY block, name, key";
    let session = tests::session(&store).await;
    let (plan, capture) = session.prepare(sql, Vec::new()).await.unwrap();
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
        let repeated = tests::session(store).await;
        let (plan, _capture) = repeated.prepare(sql, Vec::new()).await.unwrap();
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
        let budget = Arc::new(Budget::try_new(64 << 20).unwrap());
        let view = store.read_view();
        for blocks in prepared {
            let (_, refusal) = view
                .prepare_lookup(
                    &head,
                    entry.clone(),
                    Occurrence::Keys,
                    blocks,
                    shukuzo_store::import::Direction::Forward,
                    &budget,
                )
                .unwrap();
            assert!(refusal.is_none(), "{refusal:?}");
        }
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
        (well_known_keys::CODE.to_vec(), events_code()),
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
        well_known_keys::CODE.to_vec(),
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

    let mut session = tests::session(&store).await;
    let foreign = account(3).to_ss58check_with_version(105_u16.into());
    let account = account(3).to_ss58check_with_version(42_u16.into());
    let indexed = tests::rows(
        &mut session,
        &format!(
            "SELECT * FROM events('{account}') WHERE block BETWEEN 0 AND 3 ORDER BY block, event"
        ),
    )
    .await;
    let ordinary = tests::rows(&mut session,
        "SELECT * FROM events WHERE block BETWEEN 0 AND 3 AND event IN (0, 2) ORDER BY block, event",
    ).await;
    assert_eq!(indexed, ordinary);
    assert_eq!(indexed.column(2).as_primitive::<UInt32Type>().values(), &[0, 2, 0]);
    let sql = format!("SELECT * FROM events('{foreign}') WHERE block BETWEEN 0 AND 3");
    let error = tests::first_error(&session, &sql).await;
    assert!(shukuzo_core::error::report(&error).contains(&foreign), "{error}");
    let empty =
        tests::rows(&mut session, &format!("SELECT * FROM events('{account}') WHERE block = 3"))
            .await;
    assert_eq!(empty.num_rows(), 0);
    let keys = tests::rows(
        &mut session,
        &format!("SELECT * FROM keys('{account}') ORDER BY block, name, key"),
    )
    .await;
    assert_eq!(
        keys.schema().fields().iter().map(|field| field.name().as_str()).collect::<Vec<_>>(),
        ["block", "timestamp", "pallet", "name", "key", "present"]
    );
    assert_eq!(keys.column(0).as_primitive::<UInt32Type>().values(), &[0, 1, 1]);
    let sql = format!("SELECT block FROM keys('{account}') ORDER BY block DESC LIMIT 3");
    let (plan, stream) = tests::executed(&session, &sql).await;
    let display = datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
    assert!(!display.contains("SortExec"), "{display}");
    let batches: Vec<_> = stream.try_collect().await.unwrap();
    let rows = arrow::compute::concat_batches(&plan.schema(), &batches).unwrap();
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[1, 1, 0]);
    assert_eq!(keys.column(2).as_string::<i32>().iter().collect::<Vec<_>>(), [Some("Balances"); 3]);
    assert_eq!(
        keys.column(3).as_string::<i32>().iter().collect::<Vec<_>>(),
        [Some("First"), Some("First"), Some("Second")]
    );
    assert_eq!(
        keys.column(4).as_binary::<i32>().iter().collect::<Vec<_>>(),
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
        (well_known_keys::CODE.to_vec(), events_code()),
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
    let mut session = tests::session(&store).await;
    let sql = "SELECT * FROM events(X'0303030303030303030303030303030303030303030303030303030303030303') WHERE block BETWEEN 1 AND 1";
    let empty = tests::rows(&mut session, &format!("{sql} LIMIT 0")).await;
    assert_eq!(empty.num_rows(), 0);
    assert_eq!(
        empty.schema(),
        tests::rows(&mut session, "SELECT * FROM events WHERE block = 1 LIMIT 0").await.schema()
    );
    let error = tests::first_error(&session, sql).await;
    assert_eq!(
        crate::error::wording(&error).to_string(),
        "The events index has no rows for block 1, which this store keeps."
    );
    let stream = session.stream("SELECT * FROM events WHERE block = 1", Vec::new()).await.unwrap();
    let error = stream.try_collect::<Vec<_>>().await.unwrap_err();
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
        let row = file::Row::try_new(&term, 0, &[], usize::MAX).unwrap();
        let (source, suffix) = crate::lookup::source(&row, &prefix).unwrap();
        assert_eq!(source, entry);
        assert_eq!(suffix, key);
        assert!(row.key().as_ptr_range().start <= suffix.as_ptr());
        assert!(suffix.as_ptr() <= row.key().as_ptr_range().end);
        for cut in [0, term.len() / 2, term.len() - 1] {
            let short = file::Row::try_new(&term[..cut], 0, &[], usize::MAX).unwrap();
            let _ = crate::lookup::source(&short, &prefix).unwrap_err();
        }
        term.push(0);
        let extra = file::Row::try_new(&term, 0, &[], usize::MAX).unwrap();
        let _ = crate::lookup::source(&extra, &prefix).unwrap_err();
    }
}

#[tokio::test]
async fn absent_names_require_their_sources() {
    let new =
        bodies::metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>(), Vec::new());
    let mut old = new.clone();
    let pallet = &old.pallets[0];
    for id in [pallet.calls.as_ref().unwrap().ty.id, pallet.event.as_ref().unwrap().ty.id] {
        let scale_info::TypeDef::Variant(arms) = &mut old.types.types[id as usize].ty.type_def
        else {
            unreachable!()
        };
        arms.variants[0].name = "Previous".into();
    }
    let state = |spec, metadata: v15::RuntimeMetadataV15| {
        BTreeMap::from([(
            well_known_keys::CODE.to_vec(),
            shukuzo_test_support::runtime::metadata_code(spec, 1, metadata.into()),
        )])
    };
    let later = state(2, new);
    let states = [state(1, old), later.clone(), later.clone(), later];
    let recent = core::num::NonZeroU32::new(2);
    for (states_kept, blocks, general, typed, context) in [
        (None, recent, "calls", "calls.Ledger.Store", "extrinsics"),
        (recent, None, "events", "events.Ledger.Stored", "events"),
    ] {
        let (_directory, store, headers, mut authority, _) = runtimes::setup_keeping(
            &states,
            serde_json::json!({}),
            serde_json::json!({}),
            4093,
            shukuzo_store::pruning::Pruning { states: states_kept, blocks },
        );
        runtimes::append_remaining(&store, &mut authority, &headers, &states);
        let _ = store.prune().unwrap();
        let session = tests::session(&store).await;
        for sql in [
            format!(
                "SELECT block FROM {general} WHERE block = 4094 AND pallet = 'NoSuch' AND name = 'NoSuch'"
            ),
            format!("SELECT block FROM {typed} WHERE block BETWEEN 4094 AND 4096"),
        ] {
            for limit in ["", " LIMIT 1"] {
                let error = tests::first_error(&session, &format!("{sql}{limit}")).await;
                assert_eq!(
                    crate::error::wording(&error).to_string(),
                    format!("{context}: no history is kept at block 4094"),
                    "{sql}{limit}"
                );
            }
        }
    }
}

#[tokio::test]
async fn hash_reads_only_named_bodies() {
    let code = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        bodies::metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>(), Vec::new())
            .into(),
    );
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]);
    let hit = body(3, [9_u8; 64]);
    let hash = hex::encode(sp_core::hashing::blake2_256(&hit.encode()));
    let (_directory, store, _, _) = tests::bootstrapped(
        state[well_known_keys::CODE].clone(),
        vec![state; 4],
        [Vec::new(), vec![hit.clone(), hit.clone()], vec![body(4, [9_u8; 64])], vec![hit]],
        &tests::Setup { format: None, snapshots: &[], close: true },
    );
    for (order, hash, expected) in [
        ("ASC", hash.clone(), vec![(4094, 0), (4094, 1), (4096, 0)]),
        ("DESC", hash, vec![(4096, 0), (4094, 0), (4094, 1)]),
        ("ASC", hex::encode([0_u8; 32]), Vec::new()),
    ] {
        let mut session = tests::session(&store).await;
        let sql = format!(
            "SELECT block, extrinsic FROM extrinsics WHERE block BETWEEN 4094 AND 4096 AND hash = X'{hash}' ORDER BY block {order}, extrinsic"
        );
        let rows = tests::rows(&mut session, &sql).await;
        assert_eq!(event_block_indices(&rows), expected, "{sql}");
        assert_eq!(
            session.control().blocks_read(),
            if expected.is_empty() { 0 } else { 2 },
            "{sql}"
        );
    }
}

#[tokio::test]
async fn rare_event_seeks_in_both_directions() {
    let (_directory, store, _, account) = equal_events_fixture(6);
    let account = format!("events(X'{}')", hex::encode(<[u8; 32]>::from(account)));
    for (table, filter) in [
        ("events", "AND pallet = 'Balances' AND name = 'Endowed'"),
        (&account, "AND pallet = 'Balances' AND name = 'Endowed'"),
        (&account, "AND (name LIKE 'Endow%' OR event > 7)"),
        ("events.Balances.Endowed", ""),
    ] {
        for (order, block) in [("DESC", 4096), ("ASC", 4094)] {
            for (columns, expected_blocks) in [("block, event", 0), ("block, event, phase", 1)] {
                let mut session = tests::session(&store).await;
                let sql = format!(
                    "SELECT {columns} FROM {table} WHERE block BETWEEN 4093 AND 4099 {filter} ORDER BY block {order}, event LIMIT 1"
                );
                let rows = tests::rows(&mut session, &sql).await;
                assert_eq!(event_block_indices(&rows), [(block, 1)], "{sql}");
                assert_eq!(session.control().blocks_read(), expected_blocks, "{sql}");
            }
        }
    }
}

const FIRST_EXTRINSIC: &[u8] = b"\x2c\x04\x07\x02\x32\xc7\x07\x58\xea\x25\x1b\x62";
const SECOND_EXTRINSIC: &[u8] = b"\x2c\x04\x07\x02\xd8\xde\x6b\xfc\x13\x03\x7e\x97";

#[tokio::test]
async fn hash_prefix_collision_keeps_both_positions() {
    let hashes = [FIRST_EXTRINSIC, SECOND_EXTRINSIC].map(sp_core::hashing::blake2_256);
    assert_ne!(hashes[0], hashes[1]);
    assert_eq!(Occurrence::hash_prefix(&hashes[0]), Occurrence::hash_prefix(&hashes[1]));
    let code = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        bodies::metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>(), Vec::new())
            .into(),
    );
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]);
    let pair = [FIRST_EXTRINSIC, SECOND_EXTRINSIC]
        .map(|bytes| OpaqueExtrinsic::from_bytes(bytes).unwrap());
    let (_directory, store, _, _) = tests::closed(
        vec![state.clone(), state.clone(), state],
        [Vec::new(), Vec::from(pair), vec![body(3, [9_u8; 64])]],
        None,
        &[],
    );
    for (ordinal, hash) in hashes.into_iter().enumerate() {
        let mut session = tests::session(&store).await;
        let filter = format!("block BETWEEN 4094 AND 4095 AND hash = X'{}'", hex::encode(hash));
        let rows = tests::rows(
            &mut session,
            &format!("SELECT block, extrinsic, hash FROM extrinsics WHERE {filter} LIMIT 1"),
        )
        .await;
        assert_eq!(event_block_indices(&rows), [(4094, u32::try_from(ordinal).unwrap())]);
        assert_eq!(rows.column(2).as_fixed_size_binary().value(0), hash);
        let count =
            tests::rows(&mut session, &format!("SELECT count(*) FROM extrinsics WHERE {filter}"))
                .await;
        assert_eq!(count.column(0).as_primitive::<arrow::datatypes::Int64Type>().value(0), 1);
        assert_eq!(session.control().blocks_read(), 1);
    }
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
                    key: scale_info::meta_type::<AccountId32>(),
                    value: scale_info::meta_type::<u32>(),
                },
                default: Vec::new(),
                docs: Vec::new(),
            });
        }
        shukuzo_test_support::runtime::metadata_code(
            1 + u32::from(!indexed),
            1,
            bodies::metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>(), maps)
                .into(),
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
    let before = BTreeMap::from([(well_known_keys::CODE.to_vec(), code(true))]);
    let after = BTreeMap::from([(well_known_keys::CODE.to_vec(), code(false))]);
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
        let mut session = tests::session(&store).await;
        let addr = sp_core::crypto::Ss58Codec::to_ss58check_with_version(
            &AccountId32::new([3; 32]),
            42_u16.into(),
        );
        let query = format!(
            "SELECT block, extrinsic FROM extrinsics WHERE block BETWEEN 4094 AND 4095
            AND address.\"Id\" = '{addr}'
            ORDER BY block, extrinsic"
        );
        let rows = tests::rows(&mut session, &query).await;
        assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[4094]);
        assert_eq!(rows.column(1).as_primitive::<UInt32Type>().values(), &[0]);
        let positions = tests::rows(&mut session,
            "SELECT block, extrinsic, address.\"Id\" FROM extrinsics WHERE block BETWEEN 4094 AND 4095 ORDER BY block",
        ).await;
        assert_eq!(positions.num_rows(), 2);
        assert_eq!(positions.column(2).as_string::<i32>().value(0), addr);
        assert!(positions.column(2).is_null(1));
    }
}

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

fn body<Signature: Encode>(account: u8, signature: Signature) -> OpaqueExtrinsic {
    let account = MultiAddress::<AccountId32, u32>::Id(AccountId32::new([account; 32]));
    let mut bytes = Preamble::Signed(account, signature, ()).encode();
    bytes.extend(Call::Ledger(Ledger::Empty).encode());
    OpaqueExtrinsic::from_bytes(&bytes.encode()).unwrap()
}

/// A signer's extrinsics read through the index across runtimes whose signatures have other
/// members, in a statement that reads no signature.
/// A signer's extrinsics over three runtimes, the middle one without an index, read in one
/// history scan that decodes only the components the statement reads.
#[tokio::test]
async fn a_signer_reads_its_runtimes_in_one_scan_of_the_read_components() {
    let code = |spec, signature, names: &[&'static str]| {
        let maps = names
            .iter()
            .map(|&name| v15::StorageEntryMetadata {
                name,
                modifier: v15::StorageEntryModifier::Optional,
                ty: v15::StorageEntryType::Map {
                    hashers: vec![v15::StorageHasher::Identity],
                    key: scale_info::meta_type::<AccountId32>(),
                    value: scale_info::meta_type::<u32>(),
                },
                default: Vec::new(),
                docs: Vec::new(),
            })
            .collect();
        let address = scale_info::meta_type::<MultiAddress<AccountId32, u32>>();
        shukuzo_test_support::runtime::metadata_code(
            spec,
            1,
            bodies::signing::<Ledger, Call>(address, signature, maps).into(),
        )
    };
    // reason: block n is typed by the code of state n-1, so blocks 4094, 4095 and 4096 each
    // decode under a runtime of their own, and the second declares no index of accounts.
    let codes = [
        code(1, scale_info::meta_type::<Narrow>(), &["First", "Second"]),
        code(2, scale_info::meta_type::<[u8; 64]>(), &["First"]),
        code(3, scale_info::meta_type::<Wide>(), &["First", "Second"]),
    ];
    let states: Vec<_> = [0, 1, 2, 2]
        .map(|runtime| BTreeMap::from([(well_known_keys::CODE.to_vec(), codes[runtime].clone())]))
        .into();
    let setup = tests::Setup { format: Some(42), snapshots: &[], close: false };
    let bodies = [
        Vec::new(),
        vec![body(5, [9_u8; 64]), body(3, [9_u8; 64])],
        vec![body(3, [9_u8; 64]), body(5, [9_u8; 64])],
        vec![body(3, [9_u8; 64])],
    ];
    let (_directory, store, _, _) = tests::bootstrapped(codes[0].clone(), states, bodies, &setup);
    let mut session = tests::session(&store).await;
    let addr = sp_core::crypto::Ss58Codec::to_ss58check_with_version(
        &AccountId32::new([3; 32]),
        42_u16.into(),
    );
    let signed =
        format!("FROM extrinsics WHERE block BETWEEN 4094 AND 4096 AND address.\"Id\" = '{addr}'");
    let rows = tests::rows(
        &mut session,
        &format!("SELECT block, extrinsic, pallet FROM calls WHERE block BETWEEN 4094 AND 4096 AND address.\"Id\" = '{addr}' AND call = 0 ORDER BY block, extrinsic"),
    )
    .await;
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[4094, 4095, 4096]);
    assert_eq!(rows.column(1).as_primitive::<UInt32Type>().values(), &[1, 0, 0]);
    assert_eq!(store.files(Some(&[Entry::Extrinsics]), 4094, 4097).unwrap(), []);
    assert_eq!(session.control().blocks_read(), 3);
    assert_eq!(session.control().bytes_fetched(), 0);
    let pallets = rows.column(2).as_string::<i32>();
    assert!(pallets.iter().all(|pallet| pallet == Some("Ledger")));
    let count = tests::rows(&mut session, &format!("SELECT count(*) {signed}")).await;
    assert_eq!(count.column(0).as_primitive::<arrow::datatypes::Int64Type>().values(), &[3]);
    let last = format!("SELECT block {signed} ORDER BY block DESC LIMIT 2");
    let last = tests::rows(&mut session, &last).await;
    assert_eq!(last.column(0).as_primitive::<UInt32Type>().values(), &[4096, 4095]);

    let calls = format!("SELECT extensions {signed}");
    let nodes = tests::documented::partitions(&session, &calls).await;
    let scans: Vec<_> = nodes.iter().filter(|(name, _)| name == "History").collect();
    assert_eq!(scans, [&(String::from("History"), 1)], "{nodes:?}");
    assert!(!nodes.iter().any(|(name, _)| name.contains("Union")), "{nodes:?}");
    let (plan, _statement) = session.prepare(&calls, Vec::new()).await.unwrap();
    let physical = session.state().create_physical_plan(&plan).await.unwrap();
    let mut components = Vec::new();
    let _ = datafusion::common::tree_node::TreeNode::apply(&physical, |plan| {
        if let Some(scan) = plan.downcast_ref::<crate::history::Scan>() {
            let mut active = None;
            for block in 4094..=4096 {
                let recipe = tests::recipe(scan, &mut active, block);
                let crate::history::decode::Recipe::Body { blocks, projection } = recipe.as_ref()
                else {
                    panic!("an extrinsic scan compiles body projections");
                };
                assert_eq!(blocks.end(), &block);
                for body in crate::history::decode::tests::programs(projection) {
                    let field = body.field();
                    let arrow::datatypes::DataType::Struct(members) = field.data_type() else {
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
    assert_eq!(components, [["address"], ["extensions"]].repeat(3));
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

/// A signer filter skips each signature according to its own runtime.
#[tokio::test]
async fn signer_lookup_over_declarations_whose_unread_signature_differs() {
    let code = |wide: bool| {
        let signature = if wide {
            scale_info::meta_type::<Recoverable>()
        } else {
            scale_info::meta_type::<Signature>()
        };
        let maps = [
            ("First", scale_info::meta_type::<AccountId32>()),
            ("Second", scale_info::meta_type::<AccountId32>()),
        ]
        .into_iter()
        .map(|(name, key)| (name, key, scale_info::meta_type::<u32>()))
        .chain(core::iter::once(("Signatures", scale_info::meta_type::<AccountId32>(), signature)))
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
        let mut declared =
            bodies::metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>(), maps);
        let name = if wide { "Recoverable" } else { "Signature" };
        let id = declared
            .types
            .types
            .iter()
            .find(|ty| ty.ty.path.segments.last().is_some_and(|last| last == name))
            .unwrap()
            .id;
        declared.extrinsic.signature_ty = id.into();
        shukuzo_test_support::runtime::metadata_code(1 + u32::from(wide), 1, declared.into())
    };
    let body = |signature: Vec<u8>| {
        let mut bytes = vec![0x84, 0];
        bytes.extend([3; 32]);
        bytes.extend(signature);
        bytes.extend(Call::Ledger(Ledger::Empty).encode());
        OpaqueExtrinsic::from_bytes(&bytes.encode()).unwrap()
    };
    let narrow = BTreeMap::from([(well_known_keys::CODE.to_vec(), code(false))]);
    let wide = BTreeMap::from([(well_known_keys::CODE.to_vec(), code(true))]);
    let (_directory, store, _, _) = tests::closed(
        vec![narrow, wide.clone(), wide],
        [
            Vec::new(),
            vec![body(Signature { point: [1; 32], scalar: [2; 32] }.encode())],
            vec![body(Recoverable { point: [1; 32], scalar: [2; 32], recovery: 7 }.encode())],
        ],
        Some(42),
        &[],
    );
    let mut session = tests::session(&store).await;
    let addr = sp_core::crypto::Ss58Codec::to_ss58check_with_version(
        &AccountId32::new([3; 32]),
        42_u16.into(),
    );
    let signer = format!("block BETWEEN 4094 AND 4095 AND address.\"Id\" = '{addr}'");
    let calls = tests::rows(
        &mut session,
        &format!("SELECT pallet, count(*) FROM calls WHERE call = 0 AND {signer} GROUP BY 1"),
    )
    .await;
    assert_eq!(calls.num_rows(), 1);
    assert_eq!(calls.column(1).as_primitive::<arrow::datatypes::Int64Type>().values(), &[2]);
    let positions = tests::rows(
        &mut session,
        &format!(
            "SELECT block, extrinsic FROM extrinsics WHERE {signer} ORDER BY block, extrinsic"
        ),
    )
    .await;
    assert_eq!(positions.column(0).as_primitive::<UInt32Type>().values(), &[4094, 4095]);

    for (first, range) in [(4095, "block 4095 (1 block)"), (4094, "blocks 4094 to 4095 (2 blocks)")]
    {
        let sql = format!(
            "EXPLAIN SELECT extensions FROM extrinsics WHERE block BETWEEN {first} AND 4095 AND address.\"Id\" = '{addr}'"
        );
        let plan = tests::session(&store)
            .await
            .stream(&sql, Vec::new())
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert!(plan[0].column(0).as_string::<i32>().iter().eq([Some("reads"), Some("holds")]));
        let details = plan[0].column(1).as_string::<i32>();
        assert_eq!(
            details.value(0),
            format!("extrinsics {range}, index key given, where address.\"Id\" = Utf8(\"{addr}\")")
        );
        assert_eq!(details.value(1), "nothing");
    }
}

#[tokio::test]
async fn events_refuse_a_missing_or_ambiguous_declared_source() {
    for duplicate in [false, true] {
        let mut declared =
            bodies::metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>(), Vec::new());
        let storage = declared.pallets[0].storage.as_mut().unwrap();
        let selected = storage.entries.pop().unwrap();
        if duplicate {
            let mut copy = selected.clone();
            copy.name = String::from("Different");
            storage.entries.extend([selected, copy]);
        }
        let code = shukuzo_test_support::runtime::metadata_code(1, 1, declared.into());
        let initial = BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]);
        let (_directory, store, _, _) = tests::imported(
            vec![initial.clone(), initial.clone(), initial],
            Default::default(),
            None,
            &[],
            false,
        );
        let mut session = tests::session(&store).await;
        for (written, sql) in [
            ("events", "SELECT * FROM events WHERE block = 4094"),
            ("public.events", "SELECT * FROM public.events WHERE block = 4094"),
            ("events(X'00')", "SELECT * FROM events(X'00') WHERE block BETWEEN 4094 AND 4094"),
        ] {
            let empty = tests::rows(&mut session, &format!("{sql} LIMIT 0")).await;
            assert_eq!(empty.num_rows(), 0);
            assert_eq!(
                empty
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| field.name().as_str())
                    .collect::<Vec<_>>(),
                ["block", "timestamp", "event"]
            );
            let error = tests::first_error(&session, sql).await;
            let detail = if duplicate {
                "2 storage entries holding its event records, Ledger.Events and Ledger.Different."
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
            .prepare("SELECT block, extrinsic FROM extrinsics WHERE block = 4094", Vec::new())
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn a_dropped_lookup_stream_closes_its_connection() {
    let (_directory, store, _document) = store();
    let head = Head::new(Arc::clone(&store));
    let mut session = head.session(None).unwrap().unwrap();
    *session.state_mut().config_mut() = session.state().config().clone().with_batch_size(1);
    let client = Arc::downgrade(session.client());
    let mut stream = session
        .stream(
            "SELECT block, key FROM keys(X'0303030303030303030303030303030303030303030303030303030303030303') WHERE block BETWEEN 4094 AND 4095",
            Vec::new(),
        )
        .await
        .unwrap();
    let first = stream.next().await.unwrap().unwrap();
    assert_eq!(first.num_rows(), 1);
    assert!(client.upgrade().is_some());
    drop(stream);
    assert!(client.upgrade().is_none());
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
    let absent = BTreeMap::from([(well_known_keys::CODE.to_vec(), code.clone())]);
    let (_directory, store, _, _) = tests::closed(
        vec![absent.clone(), absent.clone(), absent],
        [Vec::new(), Vec::new(), Vec::new()],
        None,
        &[],
    );
    let mut session = tests::session(&store).await;
    let empty =
        tests::rows(&mut session, "SELECT block, event FROM events WHERE block >= 4093").await;
    assert_eq!(empty.num_rows(), 0, "absent System.Events must never fabricate metadata defaults");

    let valid = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), code.clone()),
        (event_key.clone(), Vec::<AccountRecord>::new().encode()),
    ]);
    let corrupt = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), code),
        (event_key, vec![0xFF; 512 << 10]),
    ]);
    let (_corrupt_dir, corrupt_store, _, _) = tests::closed(
        vec![valid.clone(), corrupt, valid],
        [Vec::new(), Vec::new(), Vec::new()],
        None,
        &[],
    );
    let head = Head::new(Arc::clone(&corrupt_store));
    let session = head.session(None).unwrap().unwrap();
    for limit in ["", " LIMIT 1"] {
        let sql = format!(
            "SELECT block, event FROM events WHERE block = 4094 AND pallet = 'NoSuch' AND name = 'NoSuch'{limit}"
        );
        let error = tests::first_error(&session, &sql).await;
        assert_eq!(
            crate::error::wording(&error).to_string(),
            "The event_names index has no rows for block 4094, which this store keeps."
        );
    }
    let stream = session
        .stream("SELECT block, event FROM events WHERE block >= 4093", Vec::new())
        .await
        .unwrap();
    let error = futures::TryStreamExt::try_collect::<Vec<_>>(stream).await.unwrap_err();
    let text = format!("{}", crate::error::wording(&error));
    assert!(text.contains("block 4094"), "unexpected upstream error: {text}");
}

fn equal_events_fixture(byte: u8) -> (Scratch, Arc<Store>, Vec<u8>, AccountId32) {
    let event_key = frame_decode::storage::encode_storage_key_prefix("System", "Events").to_vec();
    let code = events_code();
    let alice = AccountId32::new([byte; 32]);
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
        let mut map = BTreeMap::from([(well_known_keys::CODE.to_vec(), code.clone())]);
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
    let (_directory, store, repeated, alice) = equal_events_fixture(7);
    let mut session = tests::session(&store).await;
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
        "SELECT block, event FROM events WHERE block BETWEEN 4093 AND 4099 ORDER BY block, event",
        &repeated,
        1,
        &full_expected,
    )
    .await;
    assert_events_watch(
        &mut session,
        "SELECT block, event FROM events WHERE block = 4095",
        &repeated,
        1,
        &[(4095, 0), (4095, 1)],
    )
    .await;
    let removed =
        tests::rows(&mut session, "SELECT block, event FROM events WHERE block = 4098").await;
    assert_eq!(removed.num_rows(), 0, "removal at 4098 ends the preceding run");
    assert_events_watch(
        &mut session,
        "SELECT block, event FROM events WHERE block BETWEEN 4095 AND 4097 ORDER BY block, event",
        &repeated,
        1,
        &[(4095, 0), (4095, 1), (4096, 0), (4096, 1), (4097, 0)],
    )
    .await;
    assert_events_watch(
        &mut session,
        "SELECT block, event FROM events WHERE block BETWEEN 4093 AND 4095 ORDER BY block, event",
        &repeated,
        1,
        &[(4093, 0), (4094, 0), (4094, 1), (4095, 0), (4095, 1)],
    )
    .await;
    assert_events_watch(
        &mut session,
        "SELECT block, event FROM events WHERE block BETWEEN 4093 AND 4099 ORDER BY block DESC, event ASC",
        &repeated,
        1,
        &desc_expected,
    )
    .await;
    let walked = tests::rows(
        &mut session,
        "SELECT * FROM events WHERE block BETWEEN 4093 AND 4099 ORDER BY block, event",
    )
    .await;
    let alice_hex = hex::encode(<[u8; 32]>::from(alice));
    let keyed = tests::rows(
        &mut session,
        &format!(
            "SELECT * FROM events(X'{alice_hex}') WHERE block BETWEEN 4093 AND 4099 \
             ORDER BY block, event"
        ),
    )
    .await;
    assert_eq!(walked, keyed, "ordinary events and indexed events must match row for row");
    for source in [String::from("events"), format!("events(X'{alice_hex}')")] {
        let sql = format!(
            "SELECT block, event FROM {source} WHERE block IN (4093, 4095, 4096, 4099) \
             AND name = 'Endowed' ORDER BY block, event LIMIT 1"
        );
        let first = tests::rows(&mut session, &sql).await;
        assert_eq!(event_block_indices(&first), [(4095, 1)], "{sql}");
    }
}

#[tokio::test]
async fn indexed_events_keep_position_order() {
    let (_directory, store, _repeated, alice) = equal_events_fixture(8);
    let session = tests::session(&store).await;
    let account = hex::encode(<[u8; 32]>::from(alice));
    let mut expected = vec![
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
    for (order, limit) in [("ASC", ""), ("DESC", ""), ("DESC", "LIMIT 4")] {
        let sql = format!(
            "SELECT block, event FROM events(X'{account}') WHERE block BETWEEN 4093 AND 4099 ORDER BY block {order}, event {limit}"
        );
        let (plan, stream) = tests::executed(&session, &sql).await;
        let display =
            datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
        assert_eq!(display.contains("SortExec"), order == "DESC", "{display}");
        let batches: Vec<_> = stream.try_collect().await.unwrap();
        let rows = arrow::compute::concat_batches(&plan.schema(), &batches).unwrap();
        if order == "DESC" {
            expected.sort_by_key(|&(block, _)| core::cmp::Reverse(block));
        }
        if !limit.is_empty() {
            expected.truncate(4);
        }
        assert_eq!(event_block_indices(&rows), expected);
    }
}

#[tokio::test]
async fn statement_control_counts_events_blocks_read_across_equal_runs() {
    let (_directory, store, _repeated, alice) = equal_events_fixture(6);
    let head = Head::new(Arc::clone(&store));
    let alice_hex = hex::encode(<[u8; 32]>::from(alice));

    for (sql, expected_rows, expected_blocks) in [
        ("SELECT block, event FROM events WHERE block BETWEEN 4093 AND 4095", 5, 2),
        (
            &format!(
                "SELECT block, event FROM events(X'{alice_hex}') WHERE block BETWEEN 4093 AND 4095"
            ),
            5,
            0,
        ),
        (
            &format!(
                "SELECT block, event, phase FROM events(X'{alice_hex}') WHERE block BETWEEN 4093 AND 4095"
            ),
            5,
            2,
        ),
    ] {
        let session = head.session(None).unwrap().unwrap();
        let control = Arc::clone(session.control());
        let batches =
            session.stream(sql, Vec::new()).await.unwrap().try_collect::<Vec<_>>().await.unwrap();
        let rows: usize = batches.iter().map(arrow::array::RecordBatch::num_rows).sum();
        assert_eq!(rows, expected_rows, "{sql}");
        assert_eq!(control.blocks_read(), expected_blocks, "{sql}");
    }
}

#[tokio::test]
async fn reversed_event_ordinals() {
    let (_directory, store, _, alice) = equal_events_fixture(8);
    let session = tests::session(&store).await;
    let account = hex::encode(<[u8; 32]>::from(alice));
    for source in [String::from("events"), format!("events(X'{account}')")] {
        let sql = format!(
            "SELECT block, event FROM {source} WHERE block BETWEEN 4093 AND 4096 ORDER BY block DESC, event DESC LIMIT 3"
        );
        let rows = tests::ordered_rows(&session, &sql).await;
        assert_eq!(event_block_indices(&rows), [(4096, 1), (4096, 0), (4095, 1)]);
    }
}

#[tokio::test]
async fn absent_arms_require_the_history_the_scan_passes() {
    let (directory, store, document) = store();
    drop(store);
    let events = Entry::Main(Entry::of(&prefix("Events")).into_owned());
    let count = tests::forget(
        directory.path(),
        &[
            Kind::Storage(file::Storage::Changes(Entry::Extrinsics)),
            Kind::Storage(file::Storage::Snapshot(Entry::Extrinsics)),
            Kind::Storage(file::Storage::Changes(events.clone())),
            Kind::Storage(file::Storage::Snapshot(events)),
        ],
    );
    assert!(count > 0);
    let store = tests::reopen(directory.path(), &document);
    let session = tests::session(&store).await;
    for sql in [
        "SELECT * FROM calls.Renamed.Empty WHERE block = 4094",
        "SELECT * FROM calls.Renamed.Empty WHERE block = 4094 ORDER BY block DESC LIMIT 5",
        "SELECT * FROM events.Renamed.Stored WHERE block = 4094 ORDER BY block DESC LIMIT 5",
    ] {
        let refused = tests::first_error(&session, sql).await;
        let text = crate::error::wording(&refused).to_string();
        assert!(text.contains("no history is kept at block 4094"), "{text}");
    }
}

#[tokio::test]
async fn lookup_refusals_name_the_first_uncovered_block() {
    let old = tests::code(Vec::new());
    let code = events_code();
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]);
    let (_directory, store, _, _document) = tests::bootstrapped(
        old,
        vec![state; 3],
        [Vec::new(), Vec::new(), Vec::new()],
        &tests::Setup { format: Some(42), snapshots: &[], close: true },
    );
    let account = "03".repeat(32);
    let session = tests::session(&store).await;
    for (sql, expected) in [
        (
            format!(
                "SELECT * FROM events(X'{account}') WHERE block BETWEEN 4093 AND 4095 ORDER BY block DESC"
            ),
            "over blocks 4093 to 4093: the runtime of these blocks (spec 1) declares no sp_core::crypto::AccountId32",
        ),
        (
            format!("SELECT block FROM keys(X'{account}') LIMIT 1"),
            "lookup: no history is kept at block 0",
        ),
        (
            format!(
                "SELECT block FROM keys(X'{account}') WHERE block BETWEEN 4093 AND 4095 LIMIT 1"
            ),
            "have no typed parent state; lookup can start at block 4094",
        ),
    ] {
        let refused = tests::first_error(&session, &sql).await;
        let text = crate::error::wording(&refused).to_string();
        assert!(text.contains(expected), "{text}");
    }
}

#[tokio::test]
async fn newest_filtered_rows_stop_at_the_matching_block() {
    let (_directory, store, _) = store();
    let address = AccountId32::new([5; 32]).to_ss58check_with_version(42_u16.into());
    let keys =
        format!("keys('{}')", AccountId32::new([3; 32]).to_ss58check_with_version(42_u16.into()));
    let signer = format!("address.\"Id\" = '{address}'");
    let (_typed, typed) = bodies::variant::upgraded_ledger();
    for (table, filter) in [
        ("calls.Ledger.Store", "value._0 = 2"),
        ("extrinsics", signer.as_str()),
        ("extrinsics", "extrinsic = 0"),
        ("calls", "pallet = 'Ledger'"),
        ("calls", "name = 'Empty'"),
        ("changes.Renamed.Second", "value = 3"),
        (keys.as_str(), "block >= 4094"),
        (
            "blocks",
            "parent_hash <> X'0000000000000000000000000000000000000000000000000000000000000000'",
        ),
    ] {
        let input = if table == "calls.Ledger.Store" { &typed } else { &store };
        let session = tests::session(input).await;
        let sql = format!(
            "SELECT block FROM {table} WHERE block BETWEEN 4094 AND 4095 AND {filter} ORDER BY block DESC LIMIT 1"
        );
        let (plan, stream) = tests::executed(&session, &sql).await;
        let display =
            datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
        let batches: Vec<_> = stream.try_collect().await.unwrap();
        let result = arrow::compute::concat_batches(&plan.schema(), &batches).unwrap();
        assert_eq!(result.column(0).as_primitive::<UInt32Type>().values(), &[4095], "{sql}");
        assert_eq!(session.control().blocks_read(), u64::from(table != keys), "{sql}: {display}");
        let mut explanation = session.stream(&format!("EXPLAIN {sql}"), Vec::new()).await.unwrap();
        let batch = explanation.try_next().await.unwrap().unwrap();
        let details = batch.column(1).as_string::<i32>();
        assert!(details.value(0).contains(", newest first, until 1 rows"), "{sql}: {details:?}");
        assert_eq!(details.value(1), "nothing", "{sql}");
        if table != keys {
            assert!(details.value(0).contains(", where "), "{sql}: {details:?}");
        }
    }
}

#[tokio::test]
async fn a_scan_explains_its_address_filter_and_leaves_random_above() {
    let (_directory, store, _) = store();
    let session = tests::session(&store).await;
    let sql = "SELECT block FROM extrinsics WHERE block BETWEEN 4094 AND 4095 AND address.\"Id\" IS NOT NULL AND random() < 0.5";
    let (logical, _) = session.prepare(&format!("EXPLAIN {sql}"), Vec::new()).await.unwrap();
    let crate::session::execution::Plan::Explain(plan) =
        crate::session::execution::physical_plan(session.state(), &logical).await.unwrap()
    else {
        panic!("expected an explanation");
    };
    let reads = plan.column(1).as_string::<i32>();
    assert!(
        reads.iter().flatten().any(|read| read.contains(", where address.\"Id\" IS NOT NULL")),
        "{reads:?}"
    );
    let (plan, _) = tests::executed(&session, sql).await;
    let display = datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
    let filter = display.lines().find(|line| line.contains("FilterExec")).unwrap();
    assert!(filter.contains("random()") && !filter.contains("address"), "{display}");
}

#[tokio::test]
async fn filtered_counts_visit_only_matching_rows() {
    let (_directory, store, _) = store();
    let scan = tests::session(&store).await;
    let (_, mut stream) =
        tests::executed(&scan, "SELECT block FROM extrinsics WHERE block = 4095 AND extrinsic > 0")
            .await;
    assert_eq!(stream.try_next().await.unwrap().unwrap().num_rows(), 0);
    assert!(stream.try_next().await.unwrap().is_none());
    for (table, filter, expected) in [
        ("blocks", "block % 2 = 0", 1),
        ("extrinsics", "extrinsic > 0", 0),
        ("changes.Renamed.Second", "value IS NULL", 0),
    ] {
        let session = tests::session(&store).await;
        let sql =
            format!("SELECT count(*) FROM {table} WHERE block BETWEEN 4094 AND 4095 AND {filter}");
        let (plan, stream) = tests::executed(&session, &sql).await;
        let display =
            datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
        let rows: Vec<_> = stream.try_collect().await.unwrap();
        assert_eq!(
            rows[0].column(0).as_primitive::<arrow::datatypes::Int64Type>().value(0),
            expected,
            "{sql}"
        );
        assert!(!display.contains("FilterExec"), "{sql}: {display}");
    }
}

#[tokio::test]
async fn below_the_floor_every_relation_refuses_missing_history() {
    let (_directory, store, _) = store();
    let signer = AccountId32::new([3; 32]).to_ss58check_with_version(42_u16.into());
    let zero_hash = "00".repeat(32);
    for (sql, expected) in [
        ("SELECT block FROM extrinsics WHERE block = 4092", "extrinsics"),
        ("SELECT block FROM calls WHERE block = 4092", "extrinsics"),
        ("SELECT block FROM events WHERE block = 4092", "events"),
        ("SELECT block FROM changes.Renamed.Second WHERE block = 4092", "changes"),
        (
            &format!(
                "SELECT block FROM extrinsics WHERE block = 4092 AND address.\"Id\" = '{signer}'"
            ),
            "extrinsics",
        ),
        (
            &format!("SELECT block FROM extrinsics WHERE block = 4092 AND hash = X'{zero_hash}'"),
            "extrinsics",
        ),
        ("SELECT block FROM calls.Renamed.Empty VERSION AS OF 4092", "declarations"),
        ("SELECT block FROM extrinsics ORDER BY block DESC", "extrinsics"),
        ("SELECT block FROM calls ORDER BY block DESC", "extrinsics"),
        ("SELECT block FROM events ORDER BY block DESC", "events"),
        (
            &format!(
                "SELECT block FROM extrinsics WHERE address.\"Id\" = '{signer}' ORDER BY block DESC"
            ),
            "extrinsics",
        ),
    ] {
        let session = tests::session(&store).await;
        let error = match session.stream(sql, Vec::new()).await {
            Ok(rows) => rows.try_collect::<Vec<_>>().await.unwrap_err(),
            Err(error) => error,
        };
        assert_eq!(
            crate::error::wording(&error).to_string(),
            format!("{expected}: no history is kept at block 4092"),
            "{sql}"
        );
    }
}

struct NarrowKey;
struct WideKey;

impl TypeInfo for NarrowKey {
    type Identity = Self;
    fn type_info() -> scale_info::Type {
        scale_info::Type::builder()
            .path(Path::new("Key", "example"))
            .composite(scale_info::build::Fields::unnamed().field(|field| field.ty::<u32>()))
    }
}

impl TypeInfo for WideKey {
    type Identity = Self;
    fn type_info() -> scale_info::Type {
        scale_info::Type::builder()
            .path(Path::new("Key", "example"))
            .composite(scale_info::build::Fields::unnamed().field(|field| field.ty::<u64>()))
    }
}

#[tokio::test]
async fn prepared_keys_splits_across_encoding_change_boundary() {
    let runtime = |key| {
        let entries = ["First", "Second"]
            .into_iter()
            .map(|name| v15::StorageEntryMetadata {
                name,
                modifier: v15::StorageEntryModifier::Optional,
                ty: v15::StorageEntryType::Map {
                    hashers: vec![v15::StorageHasher::Identity],
                    key,
                    value: scale_info::meta_type::<u32>(),
                },
                default: Vec::new(),
                docs: Vec::new(),
            })
            .collect();
        let metadata =
            bodies::metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>(), entries);
        shukuzo_test_support::runtime::metadata_code(1, 1, metadata.into())
    };
    let old_code = runtime(scale_info::meta_type::<NarrowKey>());
    let new_code = runtime(scale_info::meta_type::<WideKey>());
    let first_state = BTreeMap::from([(well_known_keys::CODE.to_vec(), old_code)]);
    let next_state = BTreeMap::from([(well_known_keys::CODE.to_vec(), new_code)]);
    let states = vec![first_state, next_state.clone(), next_state.clone(), next_state];
    let (_dir, store, headers, mut authority, _) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 4092);
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
    store.close_all().unwrap();
    let session = tests::session(&store).await;
    let (_, statement) = session.prepare("SELECT 1", Vec::new()).await.unwrap();
    let entry = Entry::Index(Path { segments: vec!["example".into(), "Key".into()] });
    let request = Arc::new(crate::lookup::Request::new(
        &statement,
        &entry,
        Occurrence::Keys,
        &datafusion::common::ScalarValue::UInt64(Some(7)),
    ));
    let mut prepared =
        request.prepare(BlockSet::from(4093..=4095), shukuzo_store::import::Direction::Forward);
    let first = prepared.keys(None).unwrap().unwrap();
    assert_eq!(first.prefix(), 7_u32.encode().encode().as_slice());
    let boundary = prepared.keys(None).unwrap().unwrap();
    let mut framed = vec![1_u8];
    framed.extend_from_slice(&7_u64.encode());
    assert_eq!(boundary.prefix(), framed.encode().as_slice());
    let after = prepared.keys(None).unwrap().unwrap();
    assert_eq!(after.prefix(), 7_u64.encode().encode().as_slice());
    assert!(prepared.keys(None).unwrap().is_none());
}

#[tokio::test]
async fn account_events_refuses_ineligible_middle_runtime_across_single_index_file() {
    let event_source =
        frame_decode::storage::encode_storage_key_prefix("System", "Events").to_vec();
    let ok_code = events_code();
    let mut bad_metadata = records_metadata::<AccountRecord, RuntimeEvent, Transfers>(
        "Events",
        Some(Vec::<AccountRecord>::new().encode()),
        9,
    );
    let mut duplicate = bad_metadata
        .types
        .types
        .iter()
        .find(|item| item.ty.path.ident().as_deref() == Some("AccountId32"))
        .unwrap()
        .clone();
    duplicate.id = u32::try_from(bad_metadata.types.types.len()).unwrap();
    bad_metadata.types.types.push(duplicate);
    let bad_code = shukuzo_test_support::runtime::metadata_code(2, 1, bad_metadata.into());
    let ok_state = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), ok_code),
        (event_source.clone(), Vec::<AccountRecord>::new().encode()),
    ]);
    let bad_state = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), bad_code),
        (event_source, Vec::<AccountRecord>::new().encode()),
    ]);
    let states = vec![ok_state.clone(), bad_state, ok_state.clone(), ok_state];
    let (_dir, store, headers, mut authority, _) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 4092);
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
    store.close_all().unwrap();
    let session = tests::session(&store).await;
    let account = AccountId32::new([3; 32]).to_ss58check_with_version(42_u16.into());
    for order in ["ASC", "DESC"] {
        let sql = format!(
            "SELECT block FROM events('{account}') WHERE block BETWEEN 4093 AND 4095 ORDER BY block {order}"
        );
        let (plan, _) = session.prepare(&sql, Vec::new()).await.unwrap();
        let error = datafusion::dataframe::DataFrame::new(session.state().clone(), plan)
            .collect()
            .await
            .unwrap_err();
        let report = shukuzo_core::error::report(&error);
        assert!(
            report.contains("4094"),
            "expected refusal naming ineligible middle runtime at block 4094 ({order}), got: {report}"
        );
    }
}

#[tokio::test]
async fn calls_prefer_signer_index_and_fall_through_to_calls_when_unindexed() {
    let code = |indexed| {
        let mut maps = Vec::new();
        for &name in if indexed { &["First", "Second"][..] } else { &["First"][..] } {
            maps.push(v15::StorageEntryMetadata {
                name,
                modifier: v15::StorageEntryModifier::Optional,
                ty: v15::StorageEntryType::Map {
                    hashers: vec![v15::StorageHasher::Identity],
                    key: scale_info::meta_type::<AccountId32>(),
                    value: scale_info::meta_type::<u32>(),
                },
                default: Vec::new(),
                docs: Vec::new(),
            });
        }
        shukuzo_test_support::runtime::metadata_code(
            1 + u32::from(!indexed),
            1,
            bodies::metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>(), maps)
                .into(),
        )
    };
    let signed_call = |account, call| {
        let address = MultiAddress::<AccountId32, u32>::Id(AccountId32::new([account; 32]));
        let mut bytes = Preamble::Signed(address, [9_u8; 64], ()).encode();
        bytes.extend(Call::Ledger(call).encode());
        OpaqueExtrinsic::from_bytes(&bytes.encode()).unwrap()
    };
    let indexed = code(true);
    let unindexed = code(false);
    let indexed_state = BTreeMap::from([(well_known_keys::CODE.to_vec(), indexed.clone())]);
    let unindexed_state = BTreeMap::from([(well_known_keys::CODE.to_vec(), unindexed)]);
    let states = vec![
        indexed_state.clone(),
        indexed_state.clone(),
        indexed_state.clone(),
        indexed_state,
        unindexed_state.clone(),
        unindexed_state.clone(),
        unindexed_state,
    ];
    let alice = 3_u8;
    let bob = 5_u8;
    let bodies = [
        Vec::new(),
        vec![signed_call(bob, Ledger::Store(1))],
        vec![signed_call(alice, Ledger::Store(2))],
        vec![signed_call(bob, Ledger::Store(3))],
        vec![signed_call(alice, Ledger::Empty), signed_call(bob, Ledger::Store(4))],
        vec![signed_call(bob, Ledger::Empty)],
        vec![signed_call(alice, Ledger::Store(5))],
    ];
    let (_directory, store, _, _) = tests::bootstrapped(
        indexed,
        states,
        bodies,
        &tests::Setup { format: Some(42), snapshots: &[], close: true },
    );
    let alice_addr = AccountId32::new([alice; 32]).to_ss58check_with_version(42_u16.into());
    for (table, name_filter) in
        [("calls.Ledger.Store", ""), ("calls", "AND pallet = 'Ledger' AND name = 'Store'")]
    {
        let mut session = tests::session(&store).await;
        let sql = format!(
            "SELECT block, extrinsic FROM {table} WHERE block BETWEEN 4094 AND 4097 {name_filter} AND address.\"Id\" = '{alice_addr}' ORDER BY block, extrinsic"
        );
        let rows = tests::rows(&mut session, &sql).await;
        assert_eq!(event_block_indices(&rows), [(4095, 0)], "{sql}");
        assert_eq!(session.control().blocks_read(), 2, "{sql}");

        let mut session = tests::session(&store).await;
        let sql = format!(
            "SELECT block, extrinsic FROM {table} WHERE block BETWEEN 4094 AND 4099 {name_filter} AND address.\"Id\" = '{alice_addr}' ORDER BY block, extrinsic"
        );
        let rows = tests::rows(&mut session, &sql).await;
        assert_eq!(event_block_indices(&rows), [(4095, 0), (4099, 0)], "{sql}");
        assert_eq!(session.control().blocks_read(), 3, "{sql}");
    }
}

const STREAMED_BLOCKS: usize = 32;
const STREAMED_PER_BLOCK: usize = 3;

#[tokio::test]
async fn indexed_bodies_stream_within_batch_bytes_in_both_directions() {
    let code = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        bodies::calling::<accounts::LargeLedger, accounts::LargeCall>(
            scale_info::meta_type::<MultiAddress<AccountId32, u32>>(),
            Vec::new(),
        )
        .into(),
    );
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), code.clone())]);
    let payload_len = crate::table::BATCH_BYTES / STREAMED_BLOCKS;
    let large = |tag: u8| {
        let address = MultiAddress::<AccountId32, u32>::Id(AccountId32::new([3; 32]));
        let mut bytes = Preamble::Signed(address, [9_u8; 64], ()).encode();
        bytes.extend(
            accounts::LargeCall::Ledger(accounts::LargeLedger::Store(vec![tag; payload_len]))
                .encode(),
        );
        OpaqueExtrinsic::from_bytes(&bytes.encode()).unwrap()
    };
    let bodies: [Vec<OpaqueExtrinsic>; STREAMED_BLOCKS + 1] = core::array::from_fn(|slot| {
        if slot == 0 {
            Vec::new()
        } else {
            let tag = u8::try_from(slot).unwrap();
            vec![large(tag), large(tag.wrapping_add(50)), large(tag.wrapping_add(100))]
        }
    });
    let (_directory, store, _, _) = tests::bootstrapped(
        code,
        vec![state; STREAMED_BLOCKS + 1],
        bodies,
        &tests::Setup { format: Some(42), snapshots: &[], close: true },
    );
    let first: u32 = 4094;
    let last = first + u32::try_from(STREAMED_BLOCKS).unwrap() - 1;
    let mut session = tests::session(&store).await;
    let (socket, server) = crate::boundary::tests::pair(store.read_view());
    let requests = crate::probe::tests::Watch::requests(&socket);
    {
        let client = Arc::new(crate::boundary::Client::connect(socket).unwrap().unwrap());
        let range = first..=first + 1;
        let mut prepared = crate::lookup::Request::member(&client, Occurrence::Calls)
            .prepare(BlockSet::from(range.clone()), shukuzo_store::import::Direction::Forward);
        let tags = accounts::LargeCall::Ledger(accounts::LargeLedger::Store(Vec::new())).encode();
        let mut groups = prepared
            .enter(range.clone(), Some(Entry::Extrinsics), Some(&tags[..2]), None)
            .unwrap()
            .grouped(None, core::num::NonZeroUsize::new(8192).unwrap());
        let before = requests.passes();
        let page = groups.page(&range).unwrap();
        let read: Vec<_> =
            crate::lookup::groups(&page).map(|group| (group.block, group.rows.len())).collect();
        assert_eq!(read, [(first, STREAMED_PER_BLOCK), (first + 1, STREAMED_PER_BLOCK)]);
        assert_eq!(requests.passes(), before + 1);
    }
    server.join().unwrap().unwrap();
    let count = tests::rows(
        &mut session,
        &format!("SELECT count(*) FROM calls.Ledger.Store WHERE block BETWEEN {first} AND {last}"),
    )
    .await;
    assert_eq!(
        count.column(0).as_primitive::<arrow::datatypes::Int64Type>().value(0),
        i64::try_from(STREAMED_BLOCKS * STREAMED_PER_BLOCK).unwrap()
    );

    let mut forward = Vec::with_capacity(STREAMED_BLOCKS * STREAMED_PER_BLOCK);
    for block in first..=last {
        for ordinal in 0..u32::try_from(STREAMED_PER_BLOCK).unwrap() {
            forward.push((block, ordinal));
        }
    }
    let mut reverse = forward.clone();
    reverse.reverse();
    for (order, expected) in [("ASC", forward), ("DESC", reverse)] {
        let session = tests::session(&store).await;
        let sql = format!(
            "SELECT block, extrinsic FROM calls.Ledger.Store WHERE block BETWEEN {first} AND {last} ORDER BY block {order}, extrinsic {order}"
        );
        let (plan, stream) = tests::executed(&session, &sql).await;
        let display =
            datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
        assert!(!display.contains("SortExec"), "{sql}: {display}");
        let batches: Vec<_> = stream.try_collect().await.unwrap();
        assert!(batches.len() >= 2, "{sql} expected multiple batches, got {}", batches.len());
        let rows = arrow::compute::concat_batches(&plan.schema(), &batches).unwrap();
        assert_eq!(event_block_indices(&rows), expected, "{sql}");
    }
}

const FOUR: [AccountId32; 4] = [
    AccountId32::new([3; 32]),
    AccountId32::new([5; 32]),
    AccountId32::new([7; 32]),
    AccountId32::new([9; 32]),
];

/// Transfers among three of four accounts in blocks 4093 to 4096, the last under `last_code`.
fn transfers_store(last_code: Vec<u8>) -> (Scratch, Arc<Store>) {
    let [alice, bob, carol, _] = FOUR;
    let transfer = |from: &AccountId32, to: &AccountId32| Transfers::Transfer {
        from: from.clone(),
        to: to.clone(),
        amount: 1,
    };
    let events = [
        vec![transfer(&carol, &alice)],
        vec![transfer(&alice, &bob), Transfers::Endowed(Some(carol.clone()))],
        vec![transfer(&bob, &carol), transfer(&alice, &alice)],
        vec![transfer(&bob, &bob)],
    ];
    let entry = frame_decode::storage::encode_storage_key_prefix("System", "Events").to_vec();
    let mut states = events.map(|events| {
        let events = events.into_iter().map(|event| AccountRecord {
            phase: Phase::ApplyExtrinsic(0),
            event: RuntimeEvent::Balances(event),
            topics: Vec::new(),
        });
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), events_code()),
            (entry.clone(), events.collect::<Vec<_>>().encode()),
        ])
    });
    let _ = states[2].insert(well_known_keys::CODE.to_vec(), last_code);
    let (directory, store, _, _) = tests::bootstrapped(
        events_code(),
        Vec::from(states),
        [const { Vec::new() }; 4],
        &tests::Setup { format: Some(42), snapshots: &[], close: true },
    );
    (directory, store)
}

/// A filter that names one account reads the blocks whose events name it, and holds on the rows it
/// holds on when every event of the arm is read.
#[tokio::test]
async fn a_filter_on_an_account_reads_the_blocks_that_name_it() {
    let (_directory, store) = transfers_store(events_code());
    let [alice, bob, carol, dave] =
        FOUR.map(|account| account.to_ss58check_with_version(42_u16.into()));
    for (table, filter, blocks, rows) in [
        ("Transfer", format!("value.\"from\" = '{alice}'"), 3, 2),
        ("Transfer", format!("'{carol}' = value.\"to\" AND value.amount = 1"), 2, 1),
        ("Transfer", format!("value.\"from\" = '{alice}' OR value.\"to\" = '{alice}'"), 3, 3),
        ("Transfer", format!("value.\"to\" IN ('{dave}')"), 0, 0),
        ("Transfer", format!("value.\"from\" = '{alice}' OR value.\"from\" = '{bob}'"), 4, 4),
        ("Transfer", format!("value.\"from\" = '{alice}' OR value.amount = 1"), 4, 5),
        ("Transfer", format!("value.\"from\" <> '{alice}'"), 4, 3),
        ("Transfer", String::from("value.\"from\" = 'alice'"), 4, 0),
        ("Endowed", format!("value._0 = '{carol}'"), 1, 1),
    ] {
        for tail in ["ORDER BY block, event", "ORDER BY block DESC, event DESC"] {
            let answer = async |filter: &str| {
                let session = tests::session(&store).await;
                let sql = format!(
                    "SELECT block, event, value FROM events.Balances.{table} WHERE block BETWEEN 4093 AND 4096 AND {filter} {tail}"
                );
                (tests::ordered_rows(&session, &sql).await, session.control().blocks_read())
            };
            let (found, read) = answer(&format!("({filter})")).await;
            assert_eq!((read, found.num_rows()), (blocks, rows), "{filter} {tail}");
            assert_eq!(found, answer(&format!("({filter}) IS TRUE")).await.0, "{filter} {tail}");
        }
    }
}

/// A runtime without an account index answers from the event's own postings, the others still from
/// the account's.
#[tokio::test]
async fn a_filter_on_an_account_reads_runtimes_that_lack_one() {
    let (_directory, store) = transfers_store(one_account_map_code());
    let [_, bob, _, dave] = FOUR.map(|account| account.to_ss58check_with_version(42_u16.into()));
    // The code in the state of 4095 is the one that executed 4096.
    for (account, blocks, read) in [(bob, [4095, 4096].as_slice(), 3), (dave, [].as_slice(), 1)] {
        for order in ["ASC", "DESC"] {
            let session = tests::session(&store).await;
            let rows = tests::ordered_rows(
                &session,
                &format!(
                    "SELECT block FROM events.Balances.Transfer WHERE block BETWEEN 4093 AND 4096 AND value.\"from\" = '{account}' ORDER BY block {order}"
                ),
            )
            .await;
            let mut found = rows.column(0).as_primitive::<UInt32Type>().values().to_vec();
            found.sort_unstable();
            assert_eq!(found, blocks, "{account} {order}");
            assert_eq!(session.control().blocks_read(), read, "{account} {order}");
        }
    }
}

/// Read newest first past the blocks kept, a filter on an account answers the rows and ends with
/// the error of the scan that reads every event of the arm.
#[tokio::test]
async fn a_filter_on_an_account_ends_where_history_does() {
    let (_directory, store) = transfers_store(events_code());
    let alice = FOUR[0].to_ss58check_with_version(42_u16.into());
    // The store starts at the state of 4092, and later keeps no block before 4094.
    for (first, kept, missing) in [(4080, 4080, 4092), (4093, 4094, 4093)] {
        if kept > first {
            store.record_first_kept_test(kept).unwrap();
        }
        for test in ["", "IS TRUE"] {
            let session = tests::session(&store).await;
            let sql = format!(
                "SELECT block FROM events.Balances.Transfer WHERE block BETWEEN {first} AND 4096 AND (value.\"from\" = '{alice}') {test} ORDER BY block DESC"
            );
            let mut stream = session.stream(&sql, Vec::new()).await.unwrap();
            let mut found = Vec::new();
            let refused = loop {
                match stream.try_next().await {
                    Ok(Some(rows)) => {
                        found.extend_from_slice(
                            rows.column(0).as_primitive::<UInt32Type>().values(),
                        );
                    }
                    Ok(None) => panic!("{sql}"),
                    Err(error) => break crate::error::wording(&error).to_string(),
                }
            };
            assert_eq!(found, [4095, 4094], "{sql}");
            assert_eq!(refused, format!("events: no history is kept at block {missing}"), "{sql}");
        }
    }
}

/// The index alone answers what the stored events answer once a column needs them.
#[tokio::test]
async fn postings_answer_as_the_stored_events_do() {
    let (_directory, store, _, alice) = equal_events_fixture(8);
    let account = hex::encode(<[u8; 32]>::from(alice));
    for (table, columns, filter) in [
        ("events.Balances.Endowed", "block, event", ""),
        ("events", "block, event, pallet, name", "AND pallet = 'Balances' AND name = 'Endowed'"),
        (&format!("events(X'{account}')"), "block, event, pallet, name", ""),
        (&format!("events(X'{account}')"), "block, event", "AND event > 0"),
    ] {
        for tail in ["ORDER BY block, event", "ORDER BY block DESC, event DESC LIMIT 3"] {
            let answer = async |columns: &str| {
                let session = tests::session(&store).await;
                let rows = tests::ordered_rows(
                    &session,
                    &format!(
                        "SELECT {columns} FROM {table} WHERE block BETWEEN 4093 AND 4098 {filter} {tail}"
                    ),
                )
                .await;
                (rows, session.control().blocks_read())
            };
            let (posted, read) = answer(columns).await;
            let (mut stored, stored_read) = answer(&format!("{columns}, phase")).await;
            let _ = stored.remove_column(stored.num_columns() - 1);
            assert_eq!(posted, stored, "{table} {filter} {tail}");
            assert!(posted.num_rows() > 0 && read == 0 && stored_read > 0, "{table} {filter}");
        }
        let count = async |counted: &str| {
            let session = tests::session(&store).await;
            let rows = tests::ordered_rows(
                &session,
                &format!(
                    "SELECT count({counted}) FROM {table} WHERE block BETWEEN 4093 AND 4098 {filter}"
                ),
            )
            .await;
            let count = rows.column(0).as_primitive::<arrow::datatypes::Int64Type>().value(0);
            (count, session.control().blocks_read())
        };
        let (posted, read) = count("*").await;
        let (stored, stored_read) = count("phase").await;
        assert_eq!(posted, stored, "{table} {filter}");
        assert!(posted > 0 && read == 0 && stored_read > 0, "{table} {filter}");
    }
}

/// Ten blocks eight hours apart, so blocks 3, 6 and 9 begin a day. An account holds a key from
/// genesis on, writes it in the blocks 2, 5 and 8 and has an event in every block but genesis.
fn timed_account() -> (Scratch, Arc<Store>, String) {
    let metadata = records_metadata::<AccountRecord, RuntimeEvent, Transfers>(
        "Events",
        Some(Vec::<AccountRecord>::new().encode()),
        9,
    );
    let code = shukuzo_test_support::runtime::timed_code(1, 1, metadata.into(), 8 * 3_600_000);
    let key = |name| frame_decode::storage::encode_storage_key_prefix("System", name).to_vec();
    let alice = AccountId32::new([7; 32]);
    let first = [key("First"), alice.encode()].concat();
    let mut state =
        BTreeMap::from([(well_known_keys::CODE.to_vec(), code), (first.clone(), 0_u32.encode())]);
    let states: Vec<_> = (0..10_u32)
        .map(|block| {
            if block % 3 == 2 {
                let _ = state.insert(first.clone(), block.encode());
            }
            if block > 0 {
                let event = AccountRecord {
                    phase: Phase::ApplyExtrinsic(0),
                    event: RuntimeEvent::Balances(Transfers::Endowed(Some(alice.clone()))),
                    topics: Vec::new(),
                };
                let _ = state.insert(key("Events"), vec![event].encode());
            }
            state.clone()
        })
        .collect();
    let (directory, store, headers, mut authority, _) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
    (directory, store, alice.to_ss58check())
}

/// A bound on the time selects blocks. `@` hides the time from it, so that the filter alone decides.
#[tokio::test]
async fn a_time_that_selects_blocks_changes_no_row() {
    let (_directory, store, alice) = timed_account();
    let mut session = tests::session(&store).await;
    let day = "date_trunc('day', timestamp@)";
    let date = "CAST(timestamp@ AS DATE)";
    let mut filters: Vec<_> = [
        "timestamp@ IS NULL",
        "timestamp@ IS NOT NULL",
        "timestamp@ IS NULL OR timestamp@ > '1970-01-03T08:00:00Z'",
        "timestamp@ > '1970-01-03' OR block < 2",
        "timestamp@ < '1970-01-02' AND block > 1",
        "timestamp@ IN ('1970-01-01T08:00:00Z', '1970-01-03T16:00:00Z')",
        "NOT (CAST(timestamp@ AS DATE) = DATE '1970-01-02')",
        "CAST(timestamp@ AS DATE) IS NOT DISTINCT FROM NULL",
        "CAST(timestamp@ AS DATE) BETWEEN DATE '1970-01-02' AND DATE '1970-01-03'",
        "CAST(timestamp@ AS DATE) IN (DATE '1970-01-01', '1970-01-03')",
        "CAST(timestamp@ AS DATE) NOT BETWEEN DATE '1970-01-02' AND DATE '1970-01-02'",
        "date_trunc('day', timestamp@) BETWEEN '1970-01-01' AND '1970-01-02T08:00:00Z'",
        "date_trunc('hour', timestamp@) = '1970-01-02T08:00:00Z'",
        "timestamp@ >= (SELECT max(timestamp) - interval '1 day' FROM blocks)",
        "timestamp@ >= (SELECT max(timestamp) FROM blocks WHERE block > 90)",
        "timestamp@ = (SELECT min(timestamp) FROM blocks)",
    ]
    .map(String::from)
    .into();
    for op in ["=", "<>", "<", "<=", ">", ">="] {
        for time in ["1970-01-02T00:00:00Z", "1970-01-02T08:00:00.0001Z", "2200-01-01T00:00:00Z"] {
            filters.push(format!("timestamp@ {op} '{time}'"));
            filters.push(format!("TIMESTAMP '{time}' {op} {day}"));
        }
        for time in ["1970-01-02", "1969-12-31", "1970-01-05"] {
            filters.push(format!("timestamp@ {op} DATE '{time}'"));
            filters.push(format!("{date} {op} DATE '{time}'"));
            filters.push(format!("DATE '{time}' {op} {date}"));
            filters.push(format!("{day} {op} DATE '{time}'"));
        }
        filters.push(format!("{date} {op} NULL"));
        filters.push(format!("{date} {op} '1970-01-02T08:00:00'"));
    }
    let tables = [
        format!("keys('{alice}')"),
        format!("events('{alice}')"),
        String::from("events"),
        String::from("changes.Balances.First"),
        String::from("blocks"),
    ];
    for table in &tables {
        let mut kept = 0;
        for filter in &filters {
            let sql = format!("SELECT * FROM {table} WHERE {filter} ORDER BY block");
            let rows = tests::rows(&mut session, &sql.replace('@', "")).await;
            let hidden = sql.replace('@', " + interval '0 days'");
            assert_eq!(rows, tests::rows(&mut session, &hidden).await, "{sql}");
            kept += rows.num_rows();
        }
        assert!(kept > 0, "{table}");
    }
    for table in &tables[..2] {
        for order in ["DESC", "DESC NULLS LAST", "ASC", "ASC NULLS FIRST"] {
            for limit in ["", "LIMIT 3", "LIMIT 2 OFFSET 2"] {
                let sql = format!(
                    "SELECT * FROM {table} WHERE block <> 7 ORDER BY timestamp@ {order} {limit}"
                );
                let rows = tests::rows(&mut session, &sql.replace('@', "")).await;
                let hidden = sql.replace('@', " + interval '0 days'");
                assert_eq!(rows, tests::rows(&mut session, &hidden).await, "{sql}");
            }
        }
    }
    for (sql, expected) in [
        (
            format!("{} ORDER BY timestamp DESC NULLS LAST LIMIT 2", tables[0]),
            "newest first, until 2 rows",
        ),
        (
            format!("{} WHERE block > 0 ORDER BY timestamp DESC LIMIT 2", tables[0]),
            "newest first, until 2 rows",
        ),
        (format!("{} WHERE timestamp >= '1970-01-03'", tables[0]), "blocks 6 to 9"),
        (
            format!("{} WHERE CAST(timestamp AS DATE) = DATE '1970-01-02'", tables[1]),
            "blocks 3 to 5",
        ),
        (
            String::from(
                "(SELECT hash, CAST(timestamp AS DATE) AS day FROM blocks) b \
                 WHERE day BETWEEN '1970-01-02' AND DATE '1970-01-02' + 1",
            ),
            "blocks 3 to 8",
        ),
        (format!("{} WHERE timestamp >= DATE '1970-01-03'", tables[1]), "blocks 6 to 9"),
        (
            format!("{} WHERE DATE '1970-01-02' >= CAST(timestamp AS DATE)", tables[2]),
            "blocks 1 to 5",
        ),
        (
            String::from(
                "(SELECT r.block, r.hash FROM blocks l LEFT JOIN blocks r ON l.block = r.block) j \
                 WHERE j.block > 7",
            ),
            "blocks 8 to 9",
        ),
    ] {
        let sql = format!("EXPLAIN SELECT * FROM {sql}");
        let explanation = tests::session(&store).await.stream(&sql, Vec::new()).await.unwrap();
        let batches: Vec<_> = explanation.try_collect().await.unwrap();
        let mut reads = batches.iter().flat_map(|batch| batch.column(1).as_string::<i32>());
        assert!(reads.any(|read| read.unwrap().contains(expected)), "{sql}: {batches:?}");
    }
}

/// Distinct scalar subqueries over materialized scans (`VERSION AS OF`, `TIMESTAMP AS OF`,
/// `events(account)`, `keys(account)`) must never be merged by common subexpression elimination.
#[tokio::test]
async fn distinct_materialized_scalar_subqueries_keep_separate_scans() {
    let metadata = records_metadata::<AccountRecord, RuntimeEvent, Transfers>(
        "Events",
        Some(Vec::<AccountRecord>::new().encode()),
        9,
    );
    let code = shukuzo_test_support::runtime::timed_code(1, 1, metadata.into(), 8 * 3_600_000);
    let key = |name| frame_decode::storage::encode_storage_key_prefix("System", name).to_vec();
    let alice = AccountId32::new([7; 32]);
    let bob = AccountId32::new([8; 32]);
    let alice_key = [key("First"), alice.encode()].concat();
    let bob_key = [key("First"), bob.encode()].concat();
    let mut state = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), code),
        (alice_key.clone(), 0_u32.encode()),
    ]);
    let states: Vec<_> = (0..10_u32)
        .map(|block| {
            if block == 3 {
                let _ = state.remove(&alice_key);
            } else if block % 3 == 2 {
                let _ = state.insert(alice_key.clone(), block.encode());
            }
            if block == 5 {
                let _ = state.insert(bob_key.clone(), 50_u32.encode());
            }
            if block > 0 {
                let mut records = vec![AccountRecord {
                    phase: Phase::ApplyExtrinsic(0),
                    event: RuntimeEvent::Balances(Transfers::Endowed(Some(alice.clone()))),
                    topics: Vec::new(),
                }];
                if block <= 3 {
                    records.push(AccountRecord {
                        phase: Phase::ApplyExtrinsic(0),
                        event: RuntimeEvent::Balances(Transfers::Endowed(Some(bob.clone()))),
                        topics: Vec::new(),
                    });
                }
                let _ = state.insert(key("Events"), records.encode());
            }
            state.clone()
        })
        .collect();
    let (_directory, store, headers, mut authority, _) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
    let (alice, bob) = (alice.to_ss58check(), bob.to_ss58check());
    let mut session = tests::session(&store).await;

    let u32_cases = [
        (
            format!(
                "SELECT (SELECT value FROM Balances.First VERSION AS OF 2 WHERE key_0 = '{alice}') AS a, \
                 (SELECT value FROM Balances.First VERSION AS OF 8 WHERE key_0 = '{alice}') AS b"
            ),
            (2, 8),
        ),
        (
            format!(
                "SELECT (SELECT value FROM Balances.First VERSION AS OF 8 WHERE key_0 = '{alice}') AS a, \
                 (SELECT value FROM Balances.First VERSION AS OF 2 WHERE key_0 = '{alice}') AS b"
            ),
            (8, 2),
        ),
        (
            format!(
                "SELECT (SELECT value FROM Balances.First TIMESTAMP AS OF '1970-01-01T16:00:00Z' WHERE key_0 = '{alice}') AS a, \
                 (SELECT value FROM Balances.First TIMESTAMP AS OF '1970-01-03T16:00:00Z' WHERE key_0 = '{alice}') AS b"
            ),
            (2, 8),
        ),
        (
            format!(
                "SELECT (SELECT value FROM Balances.First TIMESTAMP AS OF '1970-01-03T16:00:00Z' WHERE key_0 = '{alice}') AS a, \
                 (SELECT value FROM Balances.First TIMESTAMP AS OF '1970-01-01T16:00:00Z' WHERE key_0 = '{alice}') AS b"
            ),
            (8, 2),
        ),
        (
            String::from(
                "SELECT (SELECT max(block) FROM blocks VERSION AS OF 2) AS a, \
                 (SELECT max(block) FROM blocks VERSION AS OF 8) AS b",
            ),
            (2, 8),
        ),
    ];
    for (sql, expected) in u32_cases {
        let rows = tests::rows(&mut session, &sql).await;
        let actual = (
            rows.column(0).as_primitive::<UInt32Type>().value(0),
            rows.column(1).as_primitive::<UInt32Type>().value(0),
        );
        assert_eq!(actual, expected, "{sql}");
    }

    let i64_cases = [
        (
            String::from(
                "SELECT (SELECT count(*) FROM changes.Balances.First VERSION AS OF 2) AS a, \
                 (SELECT count(*) FROM changes.Balances.First VERSION AS OF 8) AS b",
            ),
            (2, 6),
        ),
        (
            String::from(
                "SELECT (SELECT count(*) FROM events VERSION AS OF 2) AS a, \
                 (SELECT count(*) FROM events VERSION AS OF 5) AS b",
            ),
            (4, 8),
        ),
        (
            String::from(
                "SELECT (SELECT count(*) FROM events.Balances.Endowed VERSION AS OF 2) AS a, \
                 (SELECT count(*) FROM events.Balances.Endowed VERSION AS OF 5) AS b",
            ),
            (4, 8),
        ),
        (
            format!(
                "SELECT (SELECT count(*) FROM events('{alice}')) AS a, \
                 (SELECT count(*) FROM events('{bob}')) AS b"
            ),
            (9, 3),
        ),
        (
            format!(
                "SELECT (SELECT count(*) FROM events('{bob}')) AS a, \
                 (SELECT count(*) FROM events('{alice}')) AS b"
            ),
            (3, 9),
        ),
        (
            format!(
                "SELECT (SELECT count(*) FROM keys('{alice}')) AS a, \
                 (SELECT count(*) FROM keys('{bob}')) AS b"
            ),
            (3, 1),
        ),
        (
            format!(
                "SELECT (SELECT count(*) FROM keys('{bob}')) AS a, \
                 (SELECT count(*) FROM keys('{alice}')) AS b"
            ),
            (1, 3),
        ),
    ];
    for (sql, expected) in i64_cases {
        let rows = tests::rows(&mut session, &sql).await;
        let actual = (
            rows.column(0).as_primitive::<arrow::datatypes::Int64Type>().value(0),
            rows.column(1).as_primitive::<arrow::datatypes::Int64Type>().value(0),
        );
        assert_eq!(actual, expected, "{sql}");
    }
}
