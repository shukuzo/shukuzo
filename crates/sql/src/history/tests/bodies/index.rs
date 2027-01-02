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

use accounts::{
    BigEvent, EthereumEvent, EvmEvent, EvmLog, MultiCall, MultiEventV1, MultiEventV2,
    MultiRecordV1, MultiRecordV2, MultisigEvent, Phase, PostFrontierEvent, PostFrontierRecord,
    PreFrontierEvent, PreFrontierRecord, ProxyCall, RuntimeEvent, Transfers, UtilityCall,
};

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
    let (_directory, store, _, holder) = equal_events_fixture(6);
    let holder = format!("events(X'{}')", hex::encode(<[u8; 32]>::from(holder)));
    for (table, filter) in [
        ("events", "AND pallet = 'Balances' AND name = 'Endowed'"),
        (&holder, "AND pallet = 'Balances' AND name = 'Endowed'"),
        (&holder, "AND (name LIKE 'Endow%' OR event > 7)"),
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
        assert_eq!(details.value(0), format!("extrinsics {range}, index key given"));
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
    let holder = hex::encode(<[u8; 32]>::from(alice));
    for source in [String::from("events"), format!("events(X'{holder}')")] {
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
        let index_only = table == keys || (table == "extrinsics" && filter == signer.as_str());
        assert_eq!(session.control().blocks_read(), u64::from(!index_only), "{sql}: {display}");
        let mut explanation = session.stream(&format!("EXPLAIN {sql}"), Vec::new()).await.unwrap();
        let batch = explanation.try_next().await.unwrap().unwrap();
        let details = batch.column(1).as_string::<i32>();
        assert!(details.value(0).contains(", newest first, until 1 rows"), "{sql}: {details:?}");
        assert_eq!(details.value(1), "nothing", "{sql}");
        let residual = !index_only;
        if residual {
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
        let member = tags[..2].encode();
        let mut groups = prepared
            .enter(range.clone(), Some(Entry::Extrinsics), &[member], None)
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
        FOUR.map(|holder| holder.to_ss58check_with_version(42_u16.into()));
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
    let [_, bob, _, dave] = FOUR.map(|holder| holder.to_ss58check_with_version(42_u16.into()));
    // The code in the state of 4095 is the one that executed 4096.
    for (holder, blocks, read) in [(bob, [4095, 4096].as_slice(), 3), (dave, [].as_slice(), 1)] {
        for order in ["ASC", "DESC"] {
            let session = tests::session(&store).await;
            let rows = tests::ordered_rows(
                &session,
                &format!(
                    "SELECT block FROM events.Balances.Transfer WHERE block BETWEEN 4093 AND 4096 AND value.\"from\" = '{holder}' ORDER BY block {order}"
                ),
            )
            .await;
            let mut found = rows.column(0).as_primitive::<UInt32Type>().values().to_vec();
            found.sort_unstable();
            assert_eq!(found, blocks, "{holder} {order}");
            assert_eq!(session.control().blocks_read(), read, "{holder} {order}");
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
    let holder = hex::encode(<[u8; 32]>::from(alice));
    for (table, columns, filter) in [
        ("events.Balances.Endowed", "block, event", ""),
        ("events", "block, event, pallet, name", "AND pallet = 'Balances' AND name = 'Endowed'"),
        (&format!("events(X'{holder}')"), "block, event, pallet, name", ""),
        (&format!("events(X'{holder}')"), "block, event", "AND event > 0"),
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

/// Ten blocks eight hours apart, so blocks 3, 6 and 9 begin a day. Alice holds a key from genesis
/// on, writes it in blocks 2, 5 and 8 and has an event in every block but genesis; Bob writes a
/// key at block 5 and has events in blocks 1..=3.
fn timed_fixture() -> (Scratch, Arc<Store>, String, String) {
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
    let (directory, store, headers, mut authority, _) =
        runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    runtimes::append_remaining(&store, &mut authority, &headers, &states);
    (directory, store, alice.to_ss58check(), bob.to_ss58check())
}

/// A bound on the time selects blocks. `@` hides the time from it, so that the filter alone decides.
#[tokio::test]
async fn a_time_that_selects_blocks_changes_no_row() {
    let (_directory, store, alice, _bob) = timed_fixture();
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
    let (_directory, store, alice, bob) = timed_fixture();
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

fn post_frontier_code() -> Vec<u8> {
    let entries = vec![
        v15::StorageEntryMetadata {
            name: "Events",
            modifier: v15::StorageEntryModifier::Default,
            ty: v15::StorageEntryType::Plain(scale_info::meta_type::<Vec<PostFrontierRecord>>()),
            default: Vec::<PostFrontierRecord>::new().encode(),
            docs: Vec::new(),
        },
        v15::StorageEntryMetadata {
            name: "AccountCodes",
            modifier: v15::StorageEntryModifier::Optional,
            ty: v15::StorageEntryType::Map {
                hashers: vec![v15::StorageHasher::Identity],
                key: scale_info::meta_type::<sp_core::H160>(),
                value: scale_info::meta_type::<u32>(),
            },
            default: Vec::new(),
            docs: Vec::new(),
        },
        v15::StorageEntryMetadata {
            name: "AccountStorages",
            modifier: v15::StorageEntryModifier::Optional,
            ty: v15::StorageEntryType::Map {
                hashers: vec![v15::StorageHasher::Identity],
                key: scale_info::meta_type::<sp_core::H160>(),
                value: scale_info::meta_type::<u32>(),
            },
            default: Vec::new(),
            docs: Vec::new(),
        },
    ];
    let metadata = v15::RuntimeMetadataV15::new(
        vec![
            v15::PalletMetadata {
                name: "Balances",
                storage: Some(v15::PalletStorageMetadata { prefix: "System", entries }),
                calls: None,
                event: Some(v15::PalletEventMetadata { ty: scale_info::meta_type::<Transfers>() }),
                constants: Vec::new(),
                error: None,
                index: 0,
                docs: Vec::new(),
            },
            v15::PalletMetadata {
                name: "Ethereum",
                storage: None,
                calls: None,
                event: Some(v15::PalletEventMetadata {
                    ty: scale_info::meta_type::<EthereumEvent>(),
                }),
                constants: Vec::new(),
                error: None,
                index: 1,
                docs: Vec::new(),
            },
            v15::PalletMetadata {
                name: "EVM",
                storage: None,
                calls: None,
                event: Some(v15::PalletEventMetadata { ty: scale_info::meta_type::<EvmEvent>() }),
                constants: Vec::new(),
                error: None,
                index: 2,
                docs: Vec::new(),
            },
        ],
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
            event_enum_ty: scale_info::meta_type::<PostFrontierEvent>(),
            error_enum_ty: scale_info::meta_type::<()>(),
        },
        v15::CustomMetadata { map: BTreeMap::new() },
    );
    shukuzo_test_support::runtime::metadata_code(2, 1, metadata.into())
}

/// `events('0x...')`, `keys('0x...')`, and typed `H160` event queries narrow cleanly past
/// pre-Frontier blocks, read only matching `H160` blocks, and refuse chains lacking `H160`.
#[tokio::test]
async fn h160_lookups_narrow_pre_frontier_and_index_typed_events() {
    let pre_code = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        records_metadata::<PreFrontierRecord, PreFrontierEvent, Transfers>(
            "Events",
            Some(Vec::<PreFrontierRecord>::new().encode()),
            0,
        )
        .into(),
    );
    let post_code = post_frontier_code();
    let key = |name| frame_decode::storage::encode_storage_key_prefix("System", name).to_vec();
    let evm_a = sp_core::H160::from([0x11; 20]);
    let evm_b = sp_core::H160::from([0x22; 20]);
    let evm_a_hex = format!("0x{}", hex::encode(evm_a.as_bytes()));
    let evm_a_upper = format!("0X{}", hex::encode(evm_a.as_bytes()));
    let evm_a_bin = hex::encode(evm_a.as_bytes());
    let alice = AccountId32::new([7; 32]);
    let mut state = BTreeMap::from([(well_known_keys::CODE.to_vec(), pre_code.clone())]);
    // Imported above bootstrap block 4092:
    // - states[0] = 4093 (pre-Frontier)
    // - states[1] = 4094 (pre-Frontier; writes `post_code` which executes 4095..=4097)
    // - states[2] = 4095 (Frontier activation, range end `31 mod 32`, closed with Keys snapshot)
    // - states[3] = 4096 (post-Frontier, open)
    // - states[4] = 4097 (post-Frontier, open; writes `pre_code` so 4098 drops H160)
    // - states[5] = 4098 (H160 gap in open tail; writes `post_code` so 4099 re-declares H160)
    // - states[6] = 4099 (post-Frontier again, open)
    let states: Vec<_> = (0..7_u32)
        .map(|index| {
            if matches!(index, 1 | 5) {
                let _ = state.insert(well_known_keys::CODE.to_vec(), post_code.clone());
            } else if index == 4 {
                let _ = state.insert(well_known_keys::CODE.to_vec(), pre_code.clone());
            }
            match index {
                0 | 1 | 5 => {
                    let _ = state.insert(
                        key("Events"),
                        vec![PreFrontierRecord {
                            phase: Phase::ApplyExtrinsic(0),
                            event: PreFrontierEvent::Balances(Transfers::Endowed(Some(
                                alice.clone(),
                            ))),
                            topics: Vec::new(),
                        }]
                        .encode(),
                    );
                }
                2 => {
                    let _ = state
                        .insert([key("AccountCodes"), evm_a.encode()].concat(), 1_u32.encode());
                    let _ = state.insert(
                        key("Events"),
                        vec![PostFrontierRecord {
                            phase: Phase::ApplyExtrinsic(0),
                            event: PostFrontierEvent::Ethereum(EthereumEvent::Executed {
                                from: evm_a,
                                to: evm_b,
                            }),
                            topics: Vec::new(),
                        }]
                        .encode(),
                    );
                }
                3 | 6 => {
                    let _ = state.insert(
                        key("Events"),
                        vec![PostFrontierRecord {
                            phase: Phase::ApplyExtrinsic(0),
                            event: PostFrontierEvent::Ethereum(EthereumEvent::Executed {
                                from: evm_b,
                                to: evm_b,
                            }),
                            topics: Vec::new(),
                        }]
                        .encode(),
                    );
                }
                4 => {
                    let _ = state.insert(
                        key("Events"),
                        vec![PostFrontierRecord {
                            phase: Phase::ApplyExtrinsic(0),
                            event: PostFrontierEvent::Evm(EvmEvent::Log {
                                log: EvmLog { address: evm_a },
                            }),
                            topics: Vec::new(),
                        }]
                        .encode(),
                    );
                }
                _ => unreachable!("states has 7 entries"),
            }
            state.clone()
        })
        .collect();
    let (_directory, store, _, _) =
        tests::imported_many(states, [const { Vec::new() }; 7], Some(42), &[], true);

    // `events('0x...')`, `events('0X...')`, and 20-byte `X'...'` cross pre-Frontier cleanly.
    for argument in
        [format!("'{evm_a_hex}'"), format!("'{evm_a_upper}'"), format!("X'{evm_a_bin}'")]
    {
        for order in ["ASC", "DESC"] {
            let session = tests::session(&store).await;
            let sql = format!(
                "SELECT block, event, pallet, name FROM events({argument}) WHERE block >= 4093 ORDER BY block {order} LIMIT 25"
            );
            let rows = tests::ordered_rows(&session, &sql).await;
            let expected: &[u32] = if order == "ASC" { &[4095, 4097] } else { &[4097, 4095] };
            assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), expected, "{sql}");
            assert_eq!(session.control().blocks_read(), 0, "{sql}");
        }
    }

    // Entirely pre-Frontier range returns 0 rows cleanly (no UnknownIndex error).
    let session = tests::session(&store).await;
    let empty = tests::ordered_rows(
        &session,
        &format!("SELECT block FROM events('{evm_a_hex}') WHERE block BETWEEN 4093 AND 4094"),
    )
    .await;
    assert_eq!(empty.num_rows(), 0);

    // An absent event name across an H160 drop/re-declare gap (`4098`) skips cleanly in both
    // directions without refusing the gap as `UnknownIndex`.
    for order in ["ASC", "DESC"] {
        let session = tests::session(&store).await;
        let sql = format!(
            "SELECT block FROM events('{evm_a_hex}') WHERE block >= 4093 AND pallet = 'NoSuch' AND name = 'X' ORDER BY block {order}"
        );
        let rows = tests::ordered_rows(&session, &sql).await;
        assert_eq!(rows.num_rows(), 0, "{sql}");
    }

    // `keys('0x...')` crosses pre-Frontier cleanly and finds block 4095's H160 storage key
    // (bounded before the unclosed `4099` re-declaration whose `Keys` snapshot is still pending).
    let session = tests::session(&store).await;
    let keys_rows = tests::ordered_rows(
        &session,
        &format!(
            "SELECT block, name, present FROM keys('{evm_a_hex}') WHERE block BETWEEN 4093 AND 4097 ORDER BY block"
        ),
    )
    .await;
    assert_eq!(keys_rows.column(0).as_primitive::<UInt32Type>().values(), &[4095]);
    assert_eq!(keys_rows.column(1).as_string::<i32>().value(0), "AccountCodes");
    assert!(keys_rows.column(2).as_boolean().value(0));

    // Typed events (`Ethereum.Executed` and nested `EVM.Log`) intersect `events/H160` and skip
    // block 4096 (which has `Ethereum.Executed` for `evm_b`, not `evm_a`).
    for literal in [format!("'{evm_a_hex}'"), format!("'{evm_a_upper}'"), format!("X'{evm_a_bin}'")]
    {
        let session = tests::session(&store).await;
        let exec_rows = tests::ordered_rows(
            &session,
            &format!(
                "SELECT block, event FROM events.\"Ethereum\".\"Executed\" WHERE block >= 4093 AND value.\"from\" = {literal} ORDER BY block DESC LIMIT 5"
            ),
        )
        .await;
        assert_eq!(exec_rows.column(0).as_primitive::<UInt32Type>().values(), &[4095], "{literal}");
        assert_eq!(session.control().blocks_read(), 1, "{literal}");
    }

    let session = tests::session(&store).await;
    let log_rows = tests::ordered_rows(
        &session,
        &format!(
            "SELECT block, event FROM events.\"EVM\".\"Log\" WHERE block >= 4093 AND value.log.address = '{evm_a_hex}' ORDER BY block DESC LIMIT 5"
        ),
    )
    .await;
    assert_eq!(log_rows.column(0).as_primitive::<UInt32Type>().values(), &[4097]);
    assert_eq!(session.control().blocks_read(), 1);

    // On a chain that never declares H160, `events('0x...')` returns the normal unindexed error.
    let (_timed_dir, timed_store, _, _) = timed_fixture();
    let timed_session = tests::session(&timed_store).await;
    let error =
        tests::first_error(&timed_session, &format!("SELECT block FROM events('{evm_a_hex}')"))
            .await;
    let report = shukuzo_core::error::report(&error);
    assert!(report.contains("is not indexed"), "{report}");
}

/// Coalesced `signer_postings` turns consecutive runtime upgrades into one span, answers
/// `{block, timestamp, extrinsic}` and `count(*)` with 0 body reads, and matches projected
/// `address` scans exactly.
#[tokio::test]
async fn signer_index_only_and_coalesced_across_runtime_upgrades() {
    let runtime = |spec| {
        let map = |name| v15::StorageEntryMetadata {
            name,
            modifier: v15::StorageEntryModifier::Default,
            ty: v15::StorageEntryType::Map {
                hashers: vec![v15::StorageHasher::Identity],
                key: scale_info::meta_type::<AccountId32>(),
                value: scale_info::meta_type::<u32>(),
            },
            default: 0_u32.encode(),
            docs: Vec::new(),
        };
        let metadata = bodies::metadata(
            scale_info::meta_type::<MultiAddress<AccountId32, u32>>(),
            vec![map("First"), map("Second")],
        );
        shukuzo_test_support::runtime::timed_code(spec, 1, metadata.into(), 12_000)
    };
    let alice = AccountId32::new([5; 32]);
    let bob = AccountId32::new([6; 32]);
    let alice_ss58 = alice.to_ss58check_with_version(42_u16.into());
    let bob_ss58 = bob.to_ss58check_with_version(42_u16.into());
    let signed = |acct: &AccountId32| {
        let mut bytes = Preamble::<MultiAddress<AccountId32, u32>, [u8; 64], ()>::Signed(
            MultiAddress::Id(acct.clone()),
            [9; 64],
            (),
        )
        .encode();
        bytes.extend(Call::Ledger(Ledger::Empty).encode());
        OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&bytes)).unwrap()
    };
    let unsigned = || {
        let mut bytes = Preamble::<MultiAddress<AccountId32, u32>, [u8; 64], ()>::Bare(4).encode();
        bytes.extend(Call::Ledger(Ledger::Empty).encode());
        OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&bytes)).unwrap()
    };
    let state = |spec| {
        BTreeMap::from([
            (well_known_keys::CODE.to_vec(), runtime(spec)),
            (prefix("Events"), Vec::<EventRecord>::new().encode()),
        ])
    };
    // 4 blocks across 3 distinct spec versions (1, 2, 3), all sharing `address.Id`.
    let states = vec![state(1), state(2), state(3), state(3)];
    let extrinsics = [
        Vec::new(),
        vec![unsigned(), signed(&alice)],
        vec![signed(&alice)],
        vec![unsigned(), signed(&alice)],
    ];
    let (_directory, store, _, _) = tests::imported_many(states, extrinsics, Some(42), &[], true);

    // Index-only `{block, extrinsic}` and `{block, timestamp, extrinsic}` read 0 blocks and match
    // the body-reading `address`-projected query.
    for order in ["ASC", "DESC"] {
        let index_session = tests::session(&store).await;
        let indexed = tests::ordered_rows(
            &index_session,
            &format!(
                "SELECT block, timestamp, extrinsic FROM extrinsics WHERE block >= 4094 AND address.\"Id\" = '{alice_ss58}' ORDER BY block {order} LIMIT 2"
            ),
        )
        .await;
        assert_eq!(index_session.control().blocks_read(), 0, "{order}");

        let full_session = tests::session(&store).await;
        let mut full = tests::ordered_rows(
            &full_session,
            &format!(
                "SELECT block, timestamp, extrinsic, address FROM extrinsics WHERE block >= 4094 AND address.\"Id\" = '{alice_ss58}' ORDER BY block {order} LIMIT 2"
            ),
        )
        .await;
        assert!(full_session.control().blocks_read() > 0, "{order}");
        let _ = full.remove_column(3);
        assert_eq!(indexed, full, "{order}");
    }

    // `count(*)` on signer reads 0 blocks.
    let s_count = tests::session(&store).await;
    let counted = tests::ordered_rows(
        &s_count,
        &format!(
            "SELECT count(*) FROM extrinsics WHERE block >= 4094 AND address.\"Id\" = '{alice_ss58}'"
        ),
    )
    .await;
    assert_eq!(counted.column(0).as_primitive::<arrow::datatypes::Int64Type>().value(0), 3);
    assert_eq!(s_count.control().blocks_read(), 0);

    // Empty signer (`bob`) reads 0 blocks both index-only and with `address` projected, and
    // coalesces all 3 runtime upgrades into one `History indexed inputs` span.
    for cols in ["block, extrinsic", "block, extrinsic, address"] {
        let session = tests::session(&store).await;
        let sql = format!(
            "SELECT {cols} FROM extrinsics WHERE block >= 4094 AND address.\"Id\" = '{bob_ss58}'"
        );
        let rows = tests::ordered_rows(&session, &sql).await;
        assert_eq!(rows.num_rows(), 0, "{sql}");
        assert_eq!(session.control().blocks_read(), 0, "{sql}");
    }
    let session = tests::session(&store).await;
    let (plan, _) = tests::executed(
        &session,
        &format!(
            "SELECT block, extrinsic FROM extrinsics WHERE block >= 4094 AND address.\"Id\" = '{bob_ss58}'"
        ),
    )
    .await;
    let display = datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
    assert!(display.contains("History indexed inputs"), "{display}");

    // Residual filter on `extrinsic` alone stays index-only for both rows and `count(*)`.
    let ext_session = tests::session(&store).await;
    let ext_rows = tests::ordered_rows(
        &ext_session,
        &format!(
            "SELECT block, extrinsic FROM extrinsics WHERE block >= 4094 AND address.\"Id\" = '{alice_ss58}' AND extrinsic = 1 ORDER BY block"
        ),
    )
    .await;
    assert_eq!(ext_rows.column(0).as_primitive::<UInt32Type>().values(), &[4094, 4096]);
    assert_eq!(ext_session.control().blocks_read(), 0);

    let ext_count_session = tests::session(&store).await;
    let ext_count = tests::ordered_rows(
        &ext_count_session,
        &format!(
            "SELECT count(*) FROM extrinsics WHERE block >= 4094 AND address.\"Id\" = '{alice_ss58}' AND extrinsic > 0"
        ),
    )
    .await;
    assert_eq!(ext_count.column(0).as_primitive::<arrow::datatypes::Int64Type>().value(0), 2);
    assert_eq!(ext_count_session.control().blocks_read(), 0);

    // Outer filter on `address` over a limited signer scan keeps `address` projected.
    for sql in [
        format!(
            "SELECT block, extrinsic FROM (SELECT block, extrinsic, address FROM extrinsics WHERE block >= 4094 AND address.\"Id\" = '{alice_ss58}' LIMIT 5) WHERE address.\"Id\" LIKE '5%' ORDER BY block"
        ),
        format!(
            "SELECT block, extrinsic FROM (SELECT block, extrinsic, address FROM extrinsics WHERE block >= 4094 AND address.\"Id\" = '{alice_ss58}' ORDER BY block DESC LIMIT 5) WHERE address IS NOT NULL ORDER BY block"
        ),
    ] {
        let mut outer_session = tests::session(&store).await;
        let outer = tests::rows(&mut outer_session, &sql).await;
        assert_eq!(
            outer.column(0).as_primitive::<UInt32Type>().values(),
            &[4094, 4095, 4096],
            "{sql}"
        );
    }

    // Residual filter on `address` still works and preserves parity.
    let s_res = tests::session(&store).await;
    let res = tests::ordered_rows(
        &s_res,
        &format!(
            "SELECT block, extrinsic FROM extrinsics WHERE block >= 4094 AND address.\"Id\" = '{alice_ss58}' AND address.\"Id\" IS NOT NULL ORDER BY block"
        ),
    )
    .await;
    assert_eq!(res.column(0).as_primitive::<UInt32Type>().values(), &[4094, 4095, 4096]);
    assert_eq!(res.column(1).as_primitive::<UInt32Type>().values(), &[1, 0, 1]);
}

fn multi_name_code(v2: bool) -> Vec<u8> {
    let event_ty = if v2 {
        scale_info::meta_type::<Vec<MultiRecordV2>>()
    } else {
        scale_info::meta_type::<Vec<MultiRecordV1>>()
    };
    let events_entry = v15::StorageEntryMetadata {
        name: "Events",
        modifier: v15::StorageEntryModifier::Default,
        ty: v15::StorageEntryType::Plain(event_ty),
        default: Vec::<u8>::new().encode(),
        docs: Vec::new(),
    };
    let account_map = |name| v15::StorageEntryMetadata {
        name,
        modifier: v15::StorageEntryModifier::Default,
        ty: v15::StorageEntryType::Map {
            hashers: vec![v15::StorageHasher::Identity],
            key: scale_info::meta_type::<AccountId32>(),
            value: scale_info::meta_type::<u32>(),
        },
        default: 0_u32.encode(),
        docs: Vec::new(),
    };
    let mut pallets = Vec::new();
    if v2 {
        pallets.push(v15::PalletMetadata {
            name: "Multisig",
            storage: None,
            calls: None,
            event: Some(v15::PalletEventMetadata { ty: scale_info::meta_type::<MultisigEvent>() }),
            constants: Vec::new(),
            error: None,
            index: 0,
            docs: Vec::new(),
        });
    }
    pallets.push(v15::PalletMetadata {
        name: "Balances",
        storage: Some(v15::PalletStorageMetadata {
            prefix: "System",
            entries: vec![events_entry, account_map("First"), account_map("Second")],
        }),
        calls: None,
        event: Some(v15::PalletEventMetadata { ty: scale_info::meta_type::<Transfers>() }),
        constants: Vec::new(),
        error: None,
        index: u8::from(v2),
        docs: Vec::new(),
    });
    if v2 {
        pallets.push(v15::PalletMetadata {
            name: "Big",
            storage: None,
            calls: None,
            event: Some(v15::PalletEventMetadata { ty: scale_info::meta_type::<BigEvent>() }),
            constants: Vec::new(),
            error: None,
            index: 2,
            docs: Vec::new(),
        });
    }
    pallets.push(v15::PalletMetadata {
        name: "Proxy",
        storage: None,
        calls: Some(v15::PalletCallMetadata { ty: scale_info::meta_type::<ProxyCall>() }),
        event: None,
        constants: Vec::new(),
        error: None,
        index: 3,
        docs: Vec::new(),
    });
    pallets.push(v15::PalletMetadata {
        name: "Utility",
        storage: None,
        calls: Some(v15::PalletCallMetadata { ty: scale_info::meta_type::<UtilityCall>() }),
        event: None,
        constants: Vec::new(),
        error: None,
        index: 4,
        docs: Vec::new(),
    });
    let outer_event = if v2 {
        scale_info::meta_type::<MultiEventV2>()
    } else {
        scale_info::meta_type::<MultiEventV1>()
    };
    let metadata = v15::RuntimeMetadataV15::new(
        pallets,
        v15::ExtrinsicMetadata {
            version: 4,
            address_ty: scale_info::meta_type::<MultiAddress<AccountId32, u32>>(),
            call_ty: scale_info::meta_type::<MultiCall>(),
            signature_ty: scale_info::meta_type::<[u8; 64]>(),
            extra_ty: scale_info::meta_type::<()>(),
            signed_extensions: Vec::new(),
        },
        scale_info::meta_type::<()>(),
        Vec::new(),
        v15::OuterEnums {
            call_enum_ty: scale_info::meta_type::<MultiCall>(),
            event_enum_ty: outer_event,
            error_enum_ty: scale_info::meta_type::<()>(),
        },
        v15::CustomMetadata { map: BTreeMap::new() },
    );
    shukuzo_test_support::runtime::metadata_code(if v2 { 2 } else { 1 }, 1, metadata.into())
}

/// Multi-name `events(account)` leapfrog (`IN`, `OR`, `pallet`-only, >64-variant `Broad` fallback,
/// `EventNames`-missing fallback), multi-prefix `events`, and deduplicated multi-prefix `calls`
/// match full-scan evaluation across runtime upgrades, closed files, and open tail.
#[tokio::test]
async fn multi_name_events_leapfrog_and_calls_merge_match_full_scan() {
    let key = |name| frame_decode::storage::encode_storage_key_prefix("System", name).to_vec();
    let alice = AccountId32::new([1; 32]);
    let bob = AccountId32::new([2; 32]);
    let empty_acct = AccountId32::new([9; 32]);
    let alice_ss58 = alice.to_ss58check_with_version(42_u16.into());
    let empty_ss58 = empty_acct.to_ss58check_with_version(42_u16.into());
    let v1 = multi_name_code(false);
    let v2 = multi_name_code(true);
    let ext = |call: MultiCall| {
        let mut bytes = Preamble::<MultiAddress<AccountId32, u32>, [u8; 64], ()>::Bare(4).encode();
        bytes.extend(call.encode());
        OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&bytes)).unwrap()
    };
    let mut state = BTreeMap::from([(well_known_keys::CODE.to_vec(), v1)]);
    let states: Vec<_> = (0..=6_u32)
        .map(|block| {
            if block == 2 {
                let _ = state.insert(well_known_keys::CODE.to_vec(), v2.clone());
            }
            match block {
                1 | 2 => {
                    let _ = state.insert(
                        key("Events"),
                        vec![MultiRecordV1 {
                            phase: Phase::ApplyExtrinsic(0),
                            event: MultiEventV1::Balances(Transfers::Transfer {
                                from: alice.clone(),
                                to: bob.clone(),
                                amount: 1,
                            }),
                            topics: Vec::new(),
                        }]
                        .encode(),
                    );
                }
                3 => {
                    let _ = state.insert(
                        key("Events"),
                        vec![
                            MultiRecordV2 {
                                phase: Phase::ApplyExtrinsic(0),
                                event: MultiEventV2::Multisig(MultisigEvent::NewMultisig(
                                    alice.clone(),
                                )),
                                topics: Vec::new(),
                            },
                            MultiRecordV2 {
                                phase: Phase::ApplyExtrinsic(0),
                                event: MultiEventV2::Multisig(MultisigEvent::MultisigApproval(
                                    bob.clone(),
                                )),
                                topics: Vec::new(),
                            },
                            MultiRecordV2 {
                                phase: Phase::ApplyExtrinsic(0),
                                event: MultiEventV2::Multisig(MultisigEvent::MultisigExecuted(
                                    alice.clone(),
                                )),
                                topics: Vec::new(),
                            },
                        ]
                        .encode(),
                    );
                }
                4 => {
                    let _ = state.insert(
                        key("Events"),
                        vec![
                            MultiRecordV2 {
                                phase: Phase::ApplyExtrinsic(0),
                                event: MultiEventV2::Big(BigEvent::V00(alice.clone())),
                                topics: Vec::new(),
                            },
                            MultiRecordV2 {
                                phase: Phase::ApplyExtrinsic(0),
                                event: MultiEventV2::Balances(Transfers::Endowed(Some(
                                    alice.clone(),
                                ))),
                                topics: Vec::new(),
                            },
                        ]
                        .encode(),
                    );
                }
                5 => {
                    let _ = state.insert(
                        key("Events"),
                        vec![MultiRecordV2 {
                            phase: Phase::ApplyExtrinsic(0),
                            event: MultiEventV2::Multisig(MultisigEvent::MultisigCancelled(
                                alice.clone(),
                            )),
                            topics: Vec::new(),
                        }]
                        .encode(),
                    );
                }
                6 => {
                    let _ = state.insert(
                        key("Events"),
                        vec![
                            MultiRecordV2 {
                                phase: Phase::ApplyExtrinsic(0),
                                event: MultiEventV2::Multisig(MultisigEvent::MultisigExecuted(
                                    alice.clone(),
                                )),
                                topics: Vec::new(),
                            },
                            MultiRecordV2 {
                                phase: Phase::ApplyExtrinsic(0),
                                event: MultiEventV2::Big(BigEvent::V64(alice.clone())),
                                topics: Vec::new(),
                            },
                        ]
                        .encode(),
                    );
                }
                _ => {}
            }
            state.clone()
        })
        .collect();
    let extrinsics = [
        Vec::new(),
        vec![ext(MultiCall::Proxy(ProxyCall::Other(1)))],
        vec![ext(MultiCall::Proxy(ProxyCall::Proxy(2)))],
        vec![ext(MultiCall::Utility(UtilityCall::Batch(vec![
            MultiCall::Proxy(ProxyCall::Proxy(3)),
            MultiCall::Proxy(ProxyCall::ProxyAnnounced(4)),
        ])))],
        vec![ext(MultiCall::Proxy(ProxyCall::Other(5)))],
        vec![ext(MultiCall::Proxy(ProxyCall::ProxyAnnounced(6)))],
        vec![ext(MultiCall::Proxy(ProxyCall::Proxy(7)))],
    ];
    let (directory, store, _, document) =
        tests::imported_many(states, extrinsics, Some(42), &[], false);

    let filters = [
        "pallet = 'Multisig' AND name IN ('NewMultisig', 'MultisigExecuted')",
        "(pallet = 'Multisig' AND name = 'NewMultisig') OR (pallet = 'Balances' AND name = 'Transfer')",
        "pallet = 'Multisig'",
        "pallet = 'Big'",
        "pallet = 'Big' OR (pallet = 'Multisig' AND name = 'NewMultisig')",
    ];
    for close in [false, true] {
        if close {
            store.close_all().unwrap();
        }
        for filter in filters {
            for table in [format!("events('{alice_ss58}')"), String::from("events")] {
                for tail in ["ORDER BY block, event", "ORDER BY block DESC, event DESC LIMIT 2"] {
                    let s_fast = tests::session(&store).await;
                    let sql = format!(
                        "SELECT block, event, pallet, name FROM {table} WHERE block >= 4094 AND ({filter}) {tail}"
                    );
                    let fast = tests::ordered_rows(&s_fast, &sql).await;
                    if table.starts_with("events(")
                        || !matches!(
                            filter,
                            "pallet = 'Multisig'"
                                | "pallet = 'Big'"
                                | "pallet = 'Big' OR (pallet = 'Multisig' AND name = 'NewMultisig')"
                        )
                    {
                        assert_eq!(s_fast.control().blocks_read(), 0, "close={close} {sql}");
                    }
                    let s_ref = tests::session(&store).await;
                    let ref_sql = format!(
                        "SELECT block, event, pallet, name FROM {table} WHERE block >= 4094 AND ({filter}) IS TRUE {tail}"
                    );
                    let reference = tests::ordered_rows(&s_ref, &ref_sql).await;
                    assert_eq!(fast, reference, "close={close} {sql}");
                }
                let count_session = tests::session(&store).await;
                let counted = tests::ordered_rows(
                    &count_session,
                    &format!("SELECT count(*) FROM {table} WHERE block >= 4094 AND ({filter})"),
                )
                .await;
                let reference_session = tests::session(&store).await;
                let reference_counted = tests::ordered_rows(
                    &reference_session,
                    &format!(
                        "SELECT count(*) FROM {table} WHERE block >= 4094 AND ({filter}) IS TRUE"
                    ),
                )
                .await;
                assert_eq!(counted, reference_counted, "close={close} count {table} {filter}");
                if table.starts_with("events(")
                    || !matches!(
                        filter,
                        "pallet = 'Multisig'"
                            | "pallet = 'Big'"
                            | "pallet = 'Big' OR (pallet = 'Multisig' AND name = 'NewMultisig')"
                    )
                {
                    assert_eq!(
                        count_session.control().blocks_read(),
                        0,
                        "close={close} count {table} {filter}"
                    );
                }
            }
        }

        // Empty account returns 0 rows with 0 blocks read.
        let s_empty = tests::session(&store).await;
        let empty_rows = tests::ordered_rows(
            &s_empty,
            &format!(
                "SELECT block, event FROM events('{empty_ss58}') WHERE block >= 4094 AND pallet = 'Multisig' AND name IN ('NewMultisig', 'MultisigExecuted')"
            ),
        )
        .await;
        assert_eq!(empty_rows.num_rows(), 0, "close={close}");
        assert_eq!(s_empty.control().blocks_read(), 0, "close={close}");

        // Multi-prefix `calls WHERE pallet = 'Proxy' AND name IN (...)` deduplicates the batch
        // extrinsic at block 4096 and matches full scan in both directions.
        for tail in [
            "ORDER BY block, extrinsic, call",
            "ORDER BY block DESC, extrinsic DESC, call DESC LIMIT 3",
        ] {
            let s_fast = tests::session(&store).await;
            let fast = tests::ordered_rows(
                &s_fast,
                &format!(
                    "SELECT block, extrinsic, call, pallet, name FROM calls WHERE block >= 4094 AND pallet = 'Proxy' AND name IN ('Proxy', 'ProxyAnnounced') {tail}"
                ),
            )
            .await;
            let s_ref = tests::session(&store).await;
            let reference = tests::ordered_rows(
                &s_ref,
                &format!(
                    "SELECT block, extrinsic, call, pallet, name FROM calls WHERE block >= 4094 AND (pallet = 'Proxy' AND name IN ('Proxy', 'ProxyAnnounced')) IS TRUE {tail}"
                ),
            )
            .await;
            assert_eq!(fast, reference, "close={close} calls {tail}");
            assert!(s_fast.control().blocks_read() <= 4, "close={close} calls {tail}");
        }
        // `EXPLAIN` on a pallet-filtered full scan reports the filter and does not claim "no column
        // decoded", and joining by block does not assume unfiltered block coverage.
        let explain_session = tests::session(&store).await;
        let mut explanation = explain_session
            .stream(
                "EXPLAIN SELECT count(*) FROM events WHERE block >= 4094 AND pallet = 'Multisig'",
                Vec::new(),
            )
            .await
            .unwrap();
        let explain_batch = explanation.try_next().await.unwrap().unwrap();
        let explain_detail = explain_batch.column(1).as_string::<i32>().value(0);
        assert!(explain_detail.contains(", where "), "{explain_detail}");
        assert!(!explain_detail.contains("no column decoded"), "{explain_detail}");
        let join_session = tests::session(&store).await;
        let (join_plan, _) = tests::executed(
            &join_session,
            "SELECT e.block FROM events e JOIN blocks b ON e.block = b.block WHERE e.block >= 4094 AND e.pallet = 'Multisig'",
        )
        .await;
        let join_display =
            datafusion::physical_plan::displayable(join_plan.as_ref()).indent(true).to_string();
        assert!(!join_display.contains("SortMergeJoinExec"), "{join_display}");

        // Disjoint block ranges with multi-name `calls` and a residual predicate + `LIMIT 1`
        // must not drop later ranges when a range fills a page.
        for order in ["ASC", "DESC"] {
            let s_fast = tests::session(&store).await;
            let sql = format!(
                "SELECT block FROM calls WHERE block IN (4095, 4096, 4098) AND pallet = 'Proxy' AND name IN ('Proxy', 'ProxyAnnounced') AND extrinsic + block > 4097 ORDER BY block {order} LIMIT 1"
            );
            let fast = tests::ordered_rows(&s_fast, &sql).await;
            assert_eq!(fast.column(0).as_primitive::<UInt32Type>().values(), &[4098], "{sql}");
        }

        // Small-page (limit = 1) stateless resume across contiguous and disjoint block ranges and
        // open-tail close for merge, leapfrog, and Broad in both directions matches full-page scan.
        if !close {
            let page_session = tests::session(&store).await;
            let client = page_session.client();
            let events_entry = Entry::Main(Entry::of(&key("Events")).into_owned());
            let account_entry = Entry::Index(shukuzo_core::schema::declaration::account_path());
            let member = alice.encode();
            let page_one = core::num::NonZeroU32::new(1).unwrap();
            let page_all = core::num::NonZeroU32::new(1024).unwrap();
            let disjoint: BlockSet = [4096..=4096, 4098..=4098, 4099..=4099].into_iter().collect();
            let modes = [
                (
                    events_entry.clone(),
                    Occurrence::EventNames,
                    vec![[0_u8, 0].as_slice().encode(), [0_u8, 2].as_slice().encode()],
                    None,
                ),
                (
                    account_entry.clone(),
                    Occurrence::Events,
                    vec![member.clone()],
                    Some(crate::boundary::EventFilter::Intersect {
                        event_entry: events_entry.clone(),
                        tags: vec![[0, 0], [0, 2]],
                    }),
                ),
                (
                    account_entry,
                    Occurrence::Events,
                    vec![member],
                    Some(crate::boundary::EventFilter::Broad {
                        pallets: vec![2],
                        arms: vec![[0, 0]],
                    }),
                ),
            ];
            for range_set in [BlockSet::from(4096..=4099), disjoint] {
                for (entry, occurrence, prefixes, filter) in &modes {
                    for direction in [
                        shukuzo_store::import::Direction::Forward,
                        shukuzo_store::import::Direction::Reverse,
                    ] {
                        let expected = {
                            let prepared = client
                                .prepare_lookup(
                                    entry.clone(),
                                    *occurrence,
                                    range_set.clone(),
                                    direction,
                                )
                                .unwrap();
                            client
                                .seek(
                                    prepared.id,
                                    prefixes.clone(),
                                    direction,
                                    filter.clone(),
                                    None,
                                )
                                .unwrap();
                            let (rows, _) = client.ordinals(prepared.id, page_all).unwrap();
                            client.release(prepared.id).unwrap();
                            rows
                        };
                        let prepared = client
                            .prepare_lookup(
                                entry.clone(),
                                *occurrence,
                                range_set.clone(),
                                direction,
                            )
                            .unwrap();
                        client
                            .seek(prepared.id, prefixes.clone(), direction, filter.clone(), None)
                            .unwrap();
                        let mut stepped = Vec::new();
                        // Bound: each page yields at least one posting until the range ends.
                        loop {
                            let (page, _) = client.ordinals(prepared.id, page_one).unwrap();
                            if page.is_empty() {
                                break;
                            }
                            stepped.extend(page);
                            if stepped.len() == 1 {
                                store.close_all().unwrap();
                            }
                        }
                        client.release(prepared.id).unwrap();
                        assert_eq!(stepped, expected, "{occurrence:?} {direction:?}");
                    }
                }
            }
        }
    }

    // Dropping `EventNames` index files falls back cleanly to N-side `posting.tags` filtering.
    let head = store.authority_set().head().unwrap().clone();
    let event_names_entry = Entry::Index(Path { segments: vec![String::from("event_names")] });
    drop(store);
    assert!(
        tests::forget(
            directory.path(),
            &[Kind::Storage(file::Storage::Changes(event_names_entry))]
        ) > 0
    );
    let reopened = tests::reopen(directory.path(), &document);
    let s_fallback = Session::try_new(&Head::new(reopened), head).unwrap();
    let fallback = tests::ordered_rows(
        &s_fallback,
        &format!(
            "SELECT block, event, name FROM events('{alice_ss58}') WHERE block >= 4094 AND pallet = 'Multisig' AND name IN ('NewMultisig', 'MultisigExecuted') ORDER BY block, event"
        ),
    )
    .await;
    assert_eq!(fallback.column(0).as_primitive::<UInt32Type>().values(), &[4096, 4096, 4099]);
    assert_eq!(s_fallback.control().blocks_read(), 0);
}

/// Coalescing `EventNames` runs stays within one closed file so `ORDER BY block LIMIT 1` does not
/// inspect runtimes belonging to later closed files.
#[tokio::test]
async fn event_name_limit_stays_within_first_file() {
    let key = frame_decode::storage::encode_storage_key_prefix("System", "Events").to_vec();
    let alice = AccountId32::new([1; 32]);
    let bob = AccountId32::new([2; 32]);
    let event = vec![MultiRecordV1 {
        phase: Phase::ApplyExtrinsic(0),
        event: MultiEventV1::Balances(Transfers::Transfer { from: alice, to: bob, amount: 1 }),
        topics: Vec::new(),
    }]
    .encode();
    let runtime = |spec| {
        shukuzo_test_support::runtime::metadata_code(
            spec,
            1,
            records_metadata::<MultiRecordV1, MultiEventV1, Transfers>(
                "Events",
                Some(Vec::<MultiRecordV1>::new().encode()),
                0,
            )
            .into(),
        )
    };
    // 36 states (blocks 4093..=4128): file 1 is 4094..=4095 (spec 1), file 2 is 4096..=4127 with
    // 16 distinct spec versions (specs 2..=17).
    let states: Vec<_> = (0..36_u32)
        .map(|index| {
            let spec = if index < 3 { 1 } else { 2 + (index - 3) / 2 };
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), runtime(spec)),
                (key.clone(), event.clone()),
            ])
        })
        .collect();
    let (_directory, store, _, _) =
        tests::imported_many(states, [const { Vec::new() }; 36], Some(42), &[], false);
    assert_eq!(tests::close(&store), Some(4096..=4127));
    let (socket, server) = crate::boundary::tests::pair(store.read_view());
    let requests = crate::probe::tests::Watch::requests(&socket);
    {
        let client = Arc::new(crate::boundary::Client::connect(socket).unwrap().unwrap());
        let session = Head::new(Arc::clone(&store)).session_with_client(client).unwrap();
        let before = requests.passes();
        let rows = tests::ordered_rows(
            &session,
            "SELECT block FROM events WHERE block >= 4094 AND pallet = 'Balances' AND name = 'Transfer' ORDER BY block LIMIT 1",
        )
        .await;
        assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[4094]);
        let used = requests.passes() - before;
        assert!(used <= 20, "expected single-file EventNames lookup, made {used} node requests");
    }
    server.join().unwrap().unwrap();
}

fn evm_topic_code() -> Vec<u8> {
    let entries = vec![
        v15::StorageEntryMetadata {
            name: "Events",
            modifier: v15::StorageEntryModifier::Default,
            ty: v15::StorageEntryType::Plain(
                scale_info::meta_type::<Vec<accounts::EvmTopicRecord>>(),
            ),
            default: Vec::<accounts::EvmTopicRecord>::new().encode(),
            docs: Vec::new(),
        },
        v15::StorageEntryMetadata {
            name: "AccountCodes",
            modifier: v15::StorageEntryModifier::Optional,
            ty: v15::StorageEntryType::Map {
                hashers: vec![v15::StorageHasher::Identity],
                key: scale_info::meta_type::<sp_core::H160>(),
                value: scale_info::meta_type::<u32>(),
            },
            default: Vec::new(),
            docs: Vec::new(),
        },
        v15::StorageEntryMetadata {
            name: "AccountStorages",
            modifier: v15::StorageEntryModifier::Optional,
            ty: v15::StorageEntryType::Map {
                hashers: vec![v15::StorageHasher::Identity, v15::StorageHasher::Identity],
                key: scale_info::meta_type::<(sp_core::H160, sp_core::H256)>(),
                value: scale_info::meta_type::<u32>(),
            },
            default: Vec::new(),
            docs: Vec::new(),
        },
        v15::StorageEntryMetadata {
            name: "EventTopics",
            modifier: v15::StorageEntryModifier::Optional,
            ty: v15::StorageEntryType::Map {
                hashers: vec![v15::StorageHasher::Identity],
                key: scale_info::meta_type::<sp_core::H256>(),
                value: scale_info::meta_type::<u32>(),
            },
            default: Vec::new(),
            docs: Vec::new(),
        },
    ];
    let metadata = v15::RuntimeMetadataV15::new(
        vec![
            v15::PalletMetadata {
                name: "Balances",
                storage: Some(v15::PalletStorageMetadata { prefix: "System", entries }),
                calls: None,
                event: Some(v15::PalletEventMetadata { ty: scale_info::meta_type::<Transfers>() }),
                constants: Vec::new(),
                error: None,
                index: 0,
                docs: Vec::new(),
            },
            v15::PalletMetadata {
                name: "Ethereum",
                storage: None,
                calls: None,
                event: Some(v15::PalletEventMetadata {
                    ty: scale_info::meta_type::<accounts::EthereumTopicEvent>(),
                }),
                constants: Vec::new(),
                error: None,
                index: 1,
                docs: Vec::new(),
            },
            v15::PalletMetadata {
                name: "EVM",
                storage: None,
                calls: None,
                event: Some(v15::PalletEventMetadata {
                    ty: scale_info::meta_type::<accounts::EvmTopicEvent>(),
                }),
                constants: Vec::new(),
                error: None,
                index: 2,
                docs: Vec::new(),
            },
        ],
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
            event_enum_ty: scale_info::meta_type::<accounts::EvmOuterEvent>(),
            error_enum_ty: scale_info::meta_type::<()>(),
        },
        v15::CustomMetadata { map: BTreeMap::new() },
    );
    shukuzo_test_support::runtime::metadata_code(1, 1, metadata.into())
}

fn topic_of(address: sp_core::H160) -> sp_core::H256 {
    let mut bytes = [0_u8; 32];
    bytes[12..].copy_from_slice(address.as_bytes());
    sp_core::H256(bytes)
}

fn pairs(rows: &arrow::array::RecordBatch) -> Vec<(u32, u32)> {
    rows.column(0)
        .as_primitive::<UInt32Type>()
        .values()
        .iter()
        .copied()
        .zip(rows.column(1).as_primitive::<UInt32Type>().values().iter().copied())
        .collect()
}

/// `events('0x...')` merges `events/H160` with 12-zero-padded `EVM.Log` topics from `events/H256`,
/// deduplicates overlaps, excludes non-`EVM.Log` zero `H256` events, skips `H256` when `EVM.Log`
/// is excluded, and typed `H256` / topic filters push down with `H160` preferred over `H256`.
#[tokio::test]
async fn events_h160_topic_companion_and_h256_pushdown() {
    let code = evm_topic_code();
    let events_key = frame_decode::storage::encode_storage_key_prefix("System", "Events").to_vec();
    let evm_a = sp_core::H160::from([0x11; 20]);
    let evm_b = sp_core::H160::from([0x22; 20]);
    let evm_c = sp_core::H160::from([0x33; 20]);
    let evm_zero = sp_core::H160::zero();
    let transfer_sig = sp_core::H256::from([0xDD; 32]);
    let tx_hash_a = sp_core::H256::from([0xAA; 32]);
    let tx_hash_b = sp_core::H256::from([0xBB; 32]);
    let topic_a = topic_of(evm_a);
    let topic_c = topic_of(evm_c);
    let rec = |event| accounts::EvmTopicRecord {
        phase: Phase::ApplyExtrinsic(0),
        event,
        topics: Vec::new(),
    };
    let blocks_events = [
        // Block 4093 (bootstrap kept state): empty events.
        Vec::new(),
        // Block 4094 (closed): zero H256 on non-EVM.Log + topic-only match for evm_a.
        vec![
            rec(accounts::EvmOuterEvent::Ethereum(accounts::EthereumTopicEvent::Executed {
                from: evm_b,
                to: evm_b,
                transaction_hash: sp_core::H256::zero(),
            })),
            rec(accounts::EvmOuterEvent::EVM(accounts::EvmTopicEvent::Log {
                log: accounts::EvmTopicLog { address: evm_b, topics: vec![transfer_sig, topic_a] },
            })),
        ],
        // Block 4095 (closed): address-only Executed + both address & topic (dedup) + topic-only.
        vec![
            rec(accounts::EvmOuterEvent::Ethereum(accounts::EthereumTopicEvent::Executed {
                from: evm_a,
                to: evm_b,
                transaction_hash: tx_hash_a,
            })),
            rec(accounts::EvmOuterEvent::EVM(accounts::EvmTopicEvent::Log {
                log: accounts::EvmTopicLog { address: evm_a, topics: vec![transfer_sig, topic_a] },
            })),
            rec(accounts::EvmOuterEvent::EVM(accounts::EvmTopicEvent::Log {
                log: accounts::EvmTopicLog { address: evm_b, topics: vec![transfer_sig, topic_a] },
            })),
        ],
        // Block 4096 (open): other Executed + EVM.Log with zero H256 topic.
        vec![
            rec(accounts::EvmOuterEvent::Ethereum(accounts::EthereumTopicEvent::Executed {
                from: evm_b,
                to: evm_c,
                transaction_hash: tx_hash_b,
            })),
            rec(accounts::EvmOuterEvent::EVM(accounts::EvmTopicEvent::Log {
                log: accounts::EvmTopicLog {
                    address: evm_c,
                    topics: vec![transfer_sig, sp_core::H256::zero()],
                },
            })),
        ],
        // Block 4097 (open): topic-only before address-only in the same block.
        vec![
            rec(accounts::EvmOuterEvent::EVM(accounts::EvmTopicEvent::Log {
                log: accounts::EvmTopicLog { address: evm_b, topics: vec![transfer_sig, topic_a] },
            })),
            rec(accounts::EvmOuterEvent::EVM(accounts::EvmTopicEvent::Log {
                log: accounts::EvmTopicLog { address: evm_a, topics: vec![tx_hash_b] },
            })),
        ],
        // Block 4098 (open): transfer_sig only (neither evm_a address nor topic_a).
        vec![rec(accounts::EvmOuterEvent::EVM(accounts::EvmTopicEvent::Log {
            log: accounts::EvmTopicLog { address: evm_c, topics: vec![transfer_sig, topic_c] },
        }))],
    ];
    let states: Vec<_> = blocks_events
        .into_iter()
        .map(|records| {
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), code.clone()),
                (events_key.clone(), records.encode()),
            ])
        })
        .collect();
    let (directory, store, _, document) =
        tests::imported_many(states, [const { Vec::new() }; 6], Some(42), &[], true);

    let evm_a_hex = format!("0x{}", hex::encode(evm_a.as_bytes()));
    let evm_zero_hex = format!("0x{}", hex::encode(evm_zero.as_bytes()));
    let tx_hash_a_hex = format!("0x{}", hex::encode(tx_hash_a.as_bytes()));
    let tx_hash_a_upper = format!("0X{}", hex::encode(tx_hash_a.as_bytes()));
    let tx_hash_a_bin = hex::encode(tx_hash_a.as_bytes());
    let transfer_sig_hex = format!("0x{}", hex::encode(transfer_sig.as_bytes()));
    let topic_a_hex = format!("0x{}", hex::encode(topic_a.as_bytes()));
    let topic_a_upper = format!("0X{}", hex::encode(topic_a.as_bytes()));
    let topic_a_bin = hex::encode(topic_a.as_bytes());

    let cases = [
        (
            format!(
                "SELECT block, event FROM events('{evm_a_hex}') WHERE block >= 4094 ORDER BY block ASC, event ASC"
            ),
            [(4094, 1), (4095, 0), (4095, 1), (4095, 2), (4097, 0), (4097, 1)].as_slice(),
            0_u64,
        ),
        (
            format!(
                "SELECT block, event FROM events('{evm_a_hex}') WHERE block >= 4094 ORDER BY block DESC, event DESC"
            ),
            [(4097, 1), (4097, 0), (4095, 2), (4095, 1), (4095, 0), (4094, 1)].as_slice(),
            0,
        ),
        (
            format!(
                "SELECT block, event FROM events('{evm_a_hex}') WHERE block >= 4094 ORDER BY block DESC, event DESC LIMIT 4"
            ),
            [(4097, 1), (4097, 0), (4095, 2), (4095, 1)].as_slice(),
            0,
        ),
        (
            format!(
                "SELECT block, event FROM events('{evm_zero_hex}') WHERE block >= 4094 ORDER BY block, event"
            ),
            [(4096, 1)].as_slice(),
            0,
        ),
        (
            format!(
                "SELECT block, event FROM events('{evm_a_hex}') WHERE block >= 4094 AND pallet = 'Ethereum' ORDER BY block, event"
            ),
            [(4095, 0)].as_slice(),
            0,
        ),
        (
            format!(
                "SELECT block, event FROM events('{evm_a_hex}') WHERE block >= 4094 AND pallet = 'EVM' ORDER BY block, event"
            ),
            [(4094, 1), (4095, 1), (4095, 2), (4097, 0), (4097, 1)].as_slice(),
            0,
        ),
        (
            format!(
                "SELECT block, event FROM events('{evm_a_hex}') WHERE block >= 4094 AND pallet = 'EVM' AND name = 'Log' ORDER BY block, event"
            ),
            [(4094, 1), (4095, 1), (4095, 2), (4097, 0), (4097, 1)].as_slice(),
            0,
        ),
        // Typed H256 pushdown on Ethereum.Executed.transaction_hash (3 spellings).
        (
            format!(
                "SELECT block, event FROM events.\"Ethereum\".\"Executed\" WHERE block >= 4094 AND value.transaction_hash = '{tx_hash_a_hex}' ORDER BY block"
            ),
            [(4095, 0)].as_slice(),
            1,
        ),
        (
            format!(
                "SELECT block, event FROM events.\"Ethereum\".\"Executed\" WHERE block >= 4094 AND value.transaction_hash = '{tx_hash_a_upper}' ORDER BY block"
            ),
            [(4095, 0)].as_slice(),
            1,
        ),
        (
            format!(
                "SELECT block, event FROM events.\"Ethereum\".\"Executed\" WHERE block >= 4094 AND value.transaction_hash = X'{tx_hash_a_bin}' ORDER BY block"
            ),
            [(4095, 0)].as_slice(),
            1,
        ),
        // Typed H256 list pushdown via subscript and array_has (3 spellings).
        (
            format!(
                "SELECT block, event FROM events.\"EVM\".\"Log\" WHERE block >= 4094 AND value.log.topics[2] = '{topic_a_hex}' ORDER BY block, event"
            ),
            [(4094, 1), (4095, 1), (4095, 2), (4097, 0)].as_slice(),
            3,
        ),
        (
            format!(
                "SELECT block, event FROM events.\"EVM\".\"Log\" WHERE block >= 4094 AND array_has(value.log.topics, '{topic_a_hex}') ORDER BY block, event"
            ),
            [(4094, 1), (4095, 1), (4095, 2), (4097, 0)].as_slice(),
            3,
        ),
        (
            format!(
                "SELECT block, event FROM events.\"EVM\".\"Log\" WHERE block >= 4094 AND array_has(value.log.topics, '{topic_a_upper}') ORDER BY block, event"
            ),
            [(4094, 1), (4095, 1), (4095, 2), (4097, 0)].as_slice(),
            3,
        ),
        (
            format!(
                "SELECT block, event FROM events.\"EVM\".\"Log\" WHERE block >= 4094 AND array_has(value.log.topics, X'{topic_a_bin}') ORDER BY block, event"
            ),
            [(4094, 1), (4095, 1), (4095, 2), (4097, 0)].as_slice(),
            3,
        ),
        // H160 preferred over H256 regardless of conjunct order: transfer_sig hits all 5 blocks,
        // while evm_a only hits blocks 4095 and 4097 -> blocks_read == 2.
        (
            format!(
                "SELECT block, event FROM events.\"EVM\".\"Log\" WHERE block >= 4094 AND value.log.topics[1] = '{transfer_sig_hex}' AND value.log.address = '{evm_a_hex}' ORDER BY block, event"
            ),
            [(4095, 1)].as_slice(),
            2,
        ),
        (
            format!(
                "SELECT block, event FROM events.\"EVM\".\"Log\" WHERE block >= 4094 AND value.log.address = '{evm_a_hex}' AND value.log.topics[1] = '{transfer_sig_hex}' ORDER BY block, event"
            ),
            [(4095, 1)].as_slice(),
            2,
        ),
        (
            format!(
                "SELECT block, event FROM events.\"EVM\".\"Log\" WHERE block >= 4094 AND array_has(value.log.topics, '{transfer_sig_hex}') AND value.log.address = '{evm_a_hex}' ORDER BY block, event"
            ),
            [(4095, 1)].as_slice(),
            2,
        ),
    ];
    for (sql, expected, expected_blocks) in &cases {
        let session = tests::session(&store).await;
        let rows = tests::ordered_rows(&session, sql).await;
        assert_eq!(pairs(&rows), *expected, "{sql}");
        assert_eq!(session.control().blocks_read(), *expected_blocks, "{sql}");
    }

    // Deduplicated COUNT(*) stays index-only for both regular and zero EVM addresses.
    for (address, expected_count) in [(&evm_a_hex, 6_i64), (&evm_zero_hex, 1_i64)] {
        let session = tests::session(&store).await;
        let sql = format!("SELECT COUNT(*) FROM events('{address}') WHERE block >= 4094");
        let rows = tests::ordered_rows(&session, &sql).await;
        assert_eq!(
            rows.column(0).as_primitive::<arrow::datatypes::Int64Type>().value(0),
            expected_count,
            "{sql}"
        );
        assert_eq!(session.control().blocks_read(), 0, "{sql}");
    }

    // Boundary-level page-size-1 resume with TopicCompanion across disjoint ranges in both
    // directions, closing the open tail mid-iteration.
    {
        let head = store.authority_set().head().unwrap().clone();
        let client = crate::boundary::tests::connect(store.read_view(), &head).unwrap();
        let h160_entry = Entry::Index(shukuzo_core::schema::declaration::h160_path());
        let h256_entry = Entry::Index(shukuzo_core::schema::declaration::h256_path());
        let event_entry = Entry::Main(shukuzo_core::merkle::Key::Prefix(
            frame_decode::storage::encode_storage_key_prefix("System", "Events"),
        ));
        let encode_prefix = |entry: Entry, bytes: &[u8]| {
            let prepared = client
                .prepare_lookup(
                    entry,
                    Occurrence::Events,
                    BlockSet::from(4094..=4095),
                    shukuzo_store::import::Direction::Forward,
                )
                .unwrap();
            let encoding = client.encoding(prepared.id, 4094).unwrap().encoding().unwrap();
            client.release(prepared.id).unwrap();
            let values =
                arrow::array::FixedSizeBinaryArray::try_from_iter([bytes].into_iter()).unwrap();
            encoding.prefixes(&values, 0, None).unwrap()[1].clone().unwrap()
        };
        let h160_prefix = encode_prefix(h160_entry.clone(), evm_a.as_bytes());
        let h256_prefix = encode_prefix(h256_entry.clone(), topic_a.as_bytes());
        let range_set: BlockSet = [4094..=4095, 4097..=4097].into_iter().collect();
        let companion = crate::boundary::TopicCompanion {
            entry: h256_entry,
            prefix: h256_prefix,
            event_entry,
            tag: [2, 0],
        };
        let page_one = core::num::NonZeroU32::new(1).unwrap();
        let page_all = core::num::NonZeroU32::new(64).unwrap();
        let filters = [
            (None, 6_usize),
            (
                Some(crate::boundary::EventFilter::Intersect {
                    event_entry: companion.event_entry.clone(),
                    tags: vec![[2, 0]],
                }),
                5_usize,
            ),
        ];
        for (filter, expected_len) in &filters {
            for direction in [
                shukuzo_store::import::Direction::Forward,
                shukuzo_store::import::Direction::Reverse,
            ] {
                let expected = {
                    let prepared = client
                        .prepare_lookup(
                            h160_entry.clone(),
                            Occurrence::Events,
                            range_set.clone(),
                            direction,
                        )
                        .unwrap();
                    client
                        .seek(
                            prepared.id,
                            vec![h160_prefix.clone()],
                            direction,
                            filter.clone(),
                            Some(Box::new(companion.clone())),
                        )
                        .unwrap();
                    let (rows, _) = client.ordinals(prepared.id, page_all).unwrap();
                    client.release(prepared.id).unwrap();
                    rows
                };
                let prepared = client
                    .prepare_lookup(
                        h160_entry.clone(),
                        Occurrence::Events,
                        range_set.clone(),
                        direction,
                    )
                    .unwrap();
                client
                    .seek(
                        prepared.id,
                        vec![h160_prefix.clone()],
                        direction,
                        filter.clone(),
                        Some(Box::new(companion.clone())),
                    )
                    .unwrap();
                let mut stepped = Vec::new();
                // Bound: each page yields at least one posting until the range ends.
                loop {
                    let (page, _) = client.ordinals(prepared.id, page_one).unwrap();
                    if page.is_empty() {
                        break;
                    }
                    stepped.extend(page);
                    if stepped.len() == 2 {
                        store.close_all().unwrap();
                    }
                }
                client.release(prepared.id).unwrap();
                assert_eq!(stepped, expected, "companion resume {direction:?}");
                assert_eq!(stepped.len(), *expected_len, "companion resume count {direction:?}");
            }
        }
    }

    // Dropping closed `events/H256` proves `MissingIndexRows` is propagated when `EVM.Log` is
    // eligible, while `WHERE pallet = 'Ethereum'` skips `events/H256` with zero I/O.
    let head = store.authority_set().head().unwrap().clone();
    let h256_events = Entry::Index(Path {
        segments: vec![
            String::from("events"),
            String::from("primitive_types"),
            String::from("H256"),
        ],
    });
    drop(store);
    assert!(
        tests::forget(directory.path(), &[Kind::Storage(file::Storage::Changes(h256_events))]) > 0
    );
    let reopened = tests::reopen(directory.path(), &document);
    let s_missing = Session::try_new(&Head::new(Arc::clone(&reopened)), head.clone()).unwrap();
    let missing_err = tests::first_error(
        &s_missing,
        &format!(
            "SELECT block, event FROM events('{evm_a_hex}') WHERE block BETWEEN 4094 AND 4095"
        ),
    )
    .await;
    let missing_report = shukuzo_core::error::report(&missing_err);
    assert!(
        missing_report.contains("The events index has no rows for block 4094"),
        "{missing_report}"
    );
    let s_eth = Session::try_new(&Head::new(reopened), head).unwrap();
    let eth_rows = tests::ordered_rows(
        &s_eth,
        &format!(
            "SELECT block, event FROM events('{evm_a_hex}') WHERE block BETWEEN 4094 AND 4095 AND pallet = 'Ethereum' ORDER BY block, event"
        ),
    )
    .await;
    assert_eq!(pairs(&eth_rows), &[(4095, 0)]);
    assert_eq!(s_eth.control().blocks_read(), 0);
}
