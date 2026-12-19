use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array as _, AsArray as _, RecordBatch};
use arrow::datatypes::{DataType, Decimal256Type, Schema, UInt32Type, i256};
use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::flight_service_server::FlightService as _;
use arrow_flight::sql::{CommandGetTables, CommandStatementQuery, ProstMessageExt as _};
use arrow_flight::{FlightDescriptor, SchemaResult};
use datafusion::dataframe::DataFrame;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool, PeakRecordingPool};
use frame_metadata::{RuntimeMetadataPrefixed, v15};
use futures::TryStreamExt as _;
use parity_scale_codec::{Compact, Encode};
use scale_info::{MetaType, TypeDef, TypeDefPrimitive, TypeInfo};
use shukuzo_core::merkle::Entry;
use shukuzo_store::file::{Kind, Storage};
use shukuzo_store::pruning::Pruning;
use sp_core::crypto::{AccountId32, Ss58Codec as _};
use sp_runtime::generic::Preamble;
use sp_runtime::{MultiAddress, OpaqueExtrinsic};
use sp_storage::well_known_keys;

use crate::history::tests;
use crate::history::tests::bodies::{Call, Ledger, Phase};
use crate::session::{Head, Session};

#[derive(Encode, TypeInfo)]
struct Record<E: TypeInfo + 'static> {
    phase: Phase,
    event: E,
    topics: Vec<[u8; 32]>,
}

#[derive(Encode, TypeInfo)]
enum Event {
    #[codec(index = 3)]
    System(System),
    #[codec(index = 9)]
    TransactionPayment(Payment),
}

#[derive(Encode, TypeInfo)]
enum WithoutFees {
    #[codec(index = 3)]
    System(System),
}

#[derive(Encode, TypeInfo)]
enum System {
    #[codec(index = 5)]
    ExtrinsicSuccess,
    #[codec(index = 1)]
    ExtrinsicFailed { dispatch_error: Dispatch },
}

#[derive(Encode, TypeInfo)]
enum Dispatch {
    #[codec(index = 7)]
    BadOrigin,
    #[codec(index = 12)]
    Module(ModuleError),
}

#[derive(Encode, TypeInfo)]
struct ModuleError {
    index: u8,
    error: [u8; 4],
}

#[derive(Encode, TypeInfo)]
enum LedgerError {
    #[codec(index = 9)]
    Denied,
}

#[derive(Encode, TypeInfo)]
struct Balance(u128);

#[derive(Encode, TypeInfo)]
enum Payment {
    #[codec(index = 6)]
    TransactionFeePaid { actual_fee: Balance, tip: Compact<u128> },
}

fn records<E: Encode + TypeInfo + 'static>(events: Vec<(Phase, E)>) -> Vec<u8> {
    events
        .into_iter()
        .map(|(phase, event)| Record { phase, event, topics: Vec::new() })
        .collect::<Vec<_>>()
        .encode()
}

fn pallet(name: &'static str, index: u8) -> v15::PalletMetadata {
    v15::PalletMetadata {
        name,
        storage: None,
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index,
        docs: Vec::new(),
    }
}

fn declaration<E: TypeInfo + 'static>(payment: Option<MetaType>, record: bool) -> Vec<u8> {
    shukuzo_test_support::runtime::metadata_code(1, 1, metadata::<E>(payment, record).into())
}

fn metadata<E: TypeInfo + 'static>(
    payment: Option<MetaType>,
    record: bool,
) -> v15::RuntimeMetadataV15 {
    declaration_with::<E>(payment, record, scale_info::meta_type::<AccountId32>(), Vec::new())
}

fn declaration_with<E: TypeInfo + 'static>(
    payment: Option<MetaType>,
    record: bool,
    address_ty: MetaType,
    mut entries: Vec<v15::StorageEntryMetadata>,
) -> v15::RuntimeMetadataV15 {
    let mut ledger = pallet("Ledger", 7);
    ledger.calls = Some(v15::PalletCallMetadata { ty: scale_info::meta_type::<Ledger>() });
    ledger.error = Some(v15::PalletErrorMetadata { ty: scale_info::meta_type::<LedgerError>() });
    if record {
        entries.push(v15::StorageEntryMetadata {
            name: "Journal",
            modifier: v15::StorageEntryModifier::Default,
            ty: v15::StorageEntryType::Plain(scale_info::meta_type::<Vec<Record<E>>>()),
            default: Vec::<u8>::new().encode(),
            docs: Vec::new(),
        });
    }
    if !entries.is_empty() {
        ledger.storage = Some(v15::PalletStorageMetadata { prefix: "Records", entries });
    }
    let mut system = pallet("System", 3);
    system.event = Some(v15::PalletEventMetadata { ty: scale_info::meta_type::<System>() });
    let mut pallets = vec![ledger, system];
    if let Some(payment) = payment {
        let mut fees = pallet("TransactionPayment", 9);
        fees.event = Some(v15::PalletEventMetadata { ty: payment });
        pallets.push(fees);
    }
    v15::RuntimeMetadataV15::new(
        pallets,
        v15::ExtrinsicMetadata {
            version: 4,
            address_ty,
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

fn body() -> OpaqueExtrinsic {
    let mut bytes = vec![4];
    bytes.extend(Call::Ledger(Ledger::Empty).encode());
    OpaqueExtrinsic::from_bytes(&bytes.encode()).unwrap()
}

async fn open(
    runtime: Vec<u8>,
    events: Option<Vec<u8>>,
    count: usize,
) -> (shukuzo_test_utils::directory::Scratch, Session) {
    let key = frame_decode::storage::encode_storage_key_prefix("Records", "Journal").to_vec();
    let parent = BTreeMap::from([(well_known_keys::CODE.to_vec(), runtime)]);
    let mut written = parent.clone();
    if let Some(events) = events {
        let _ = written.insert(key, events);
    }
    let states = vec![parent, written.clone(), written];
    let (_directory, store, _, _) = tests::imported(
        states,
        [Vec::new(), vec![body(); count], Vec::new()],
        Some(42),
        &[],
        false,
    );
    let session = tests::session(&store, 64 << 20).await;
    (_directory, session)
}

fn passed(index: u32) -> (Phase, Event) {
    (Phase::ApplyExtrinsic(index), Event::System(System::ExtrinsicSuccess))
}

fn failed(index: u32, dispatch_error: Dispatch) -> (Phase, Event) {
    (Phase::ApplyExtrinsic(index), Event::System(System::ExtrinsicFailed { dispatch_error }))
}

fn fee(index: u32, actual_fee: u128, tip: u128) -> (Phase, Event) {
    (
        Phase::ApplyExtrinsic(index),
        Event::TransactionPayment(Payment::TransactionFeePaid {
            actual_fee: Balance(actual_fee),
            tip: Compact(tip),
        }),
    )
}

async fn refusal(session: &Session, sql: &str, fragments: &[&str]) {
    let error = match session.prepare(sql, Vec::new(), false).await {
        Ok((plan, _statement)) => {
            DataFrame::new(session.state().clone(), plan).collect().await.unwrap_err()
        }
        Err(error) => error,
    };
    let message = shukuzo_core::error::report(&error);
    for fragment in fragments {
        assert!(message.contains(fragment), "{sql}: {message}");
    }
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "only the address declaration is read")]
enum Address {
    Id(AccountId32),
    Raw(AccountId32),
}

#[tokio::test]
async fn a_list_of_accounts_does_not_declare_one_signer() {
    for address in
        [scale_info::meta_type::<[AccountId32; 2]>(), scale_info::meta_type::<Vec<AccountId32>>()]
    {
        let declared = declaration_with::<Event>(None, true, address, Vec::new());
        let original = RuntimeMetadataPrefixed::from(declared);
        let metadata = shukuzo_store::runtime::Metadata::try_new(&original.encode()).unwrap();
        let outcomes = metadata.resolution().as_ref().unwrap();
        assert_eq!(
            outcomes.address,
            Ok(shukuzo_core::schema::declaration::Address::Several(vec!["address[]".into()]))
        );
        assert_eq!(outcomes.signer(), None);
        let (_directory, mut session) =
            open(shukuzo_test_support::runtime::metadata_code(1, 1, original), None, 1).await;
        let rows =
            tests::rows(&mut session, "SELECT address FROM extrinsics WHERE block = 4094").await;
        assert_eq!(rows.num_rows(), 1);
        assert!(rows.column(0).is_null(0));
    }
}

#[tokio::test]
async fn only_signed_account_requires_one_declared_account_in_the_address() {
    let none =
        declaration_with::<Event>(None, true, scale_info::meta_type::<[u8; 20]>(), Vec::new());
    let several =
        declaration_with::<Event>(None, true, scale_info::meta_type::<Address>(), Vec::new());
    let mut twin = several.clone();
    let types = &mut twin.types.types;
    let mut account = types
        .iter()
        .find(|ty| ty.ty.path == shukuzo_core::schema::declaration::account_path())
        .unwrap()
        .clone();
    account.id = u32::try_from(types.len()).unwrap();
    types.push(account);
    for (declared, expected) in [
        (none, shukuzo_core::schema::declaration::Address::None),
        (
            several,
            shukuzo_core::schema::declaration::Address::Several(vec![
                "address.Id".into(),
                "address.Raw".into(),
            ]),
        ),
        (
            twin,
            shukuzo_core::schema::declaration::Address::Several(vec![
                "address.Id".into(),
                "address.Raw".into(),
            ]),
        ),
    ] {
        let original = RuntimeMetadataPrefixed::from(declared);
        let meta = shukuzo_store::runtime::Metadata::try_new(&original.encode()).unwrap();
        let outcomes = meta.resolution().as_ref().unwrap();
        assert_eq!(outcomes.address, Ok(expected.clone()));
        assert_eq!(outcomes.signer(), None);
        let (_directory, mut session) =
            open(shukuzo_test_support::runtime::metadata_code(1, 1, original), None, 1).await;
        let sql = if matches!(expected, shukuzo_core::schema::declaration::Address::Several(_)) {
            "SELECT address.\"Id\", address.\"Raw\" FROM extrinsics WHERE block = 4094"
        } else {
            "SELECT address FROM extrinsics WHERE block = 4094"
        };
        let rows = tests::rows(&mut session, sql).await;
        assert_eq!(rows.num_rows(), 1);
        assert!(rows.column(0).is_null(0));
    }
}

#[tokio::test]
async fn the_call_rule_precedes_the_body_table_at_the_head_and_in_history() {
    for count in [0, 2] {
        let mut metadata = shukuzo_test_support::runtime::empty_metadata();
        let frame_metadata::RuntimeMetadata::V14(native) = &mut metadata.1 else { unreachable!() };
        let params = &mut native.types.types[native.extrinsic.ty.id as usize].ty.type_params;
        let call = params.iter().find(|param| param.name == "Call").unwrap().clone();
        params.retain(|param| param.name != "Call");
        params.extend(core::iter::repeat_n(call, count));
        let bad = BTreeMap::from([(
            well_known_keys::CODE.to_vec(),
            shukuzo_test_support::runtime::metadata_code(7, 1, metadata),
        )]);
        let good = BTreeMap::from([(well_known_keys::CODE.to_vec(), tests::code(Vec::new()))]);
        for (head, last) in [(&bad, 4095), (&good, 4094)] {
            let (_directory, store, _, _) = tests::imported(
                vec![bad.clone(), head.clone(), head.clone()],
                [Vec::new(), vec![body()], Vec::new()],
                None,
                &[],
                false,
            );
            let mut session = tests::session(&store, 64 << 20).await;
            for (query, expected) in [
                ("SELECT extrinsic FROM extrinsics WHERE block = 4094", 0),
                ("SELECT block FROM blocks WHERE block = 4094", 4094),
            ] {
                let rows = tests::rows(&mut session, query).await;
                assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[expected]);
            }
            let reason = match count {
                0 => "no type wrapping every pallet's calls.",
                2 => "2 types wrapping every pallet's calls.",
                _ => unreachable!(),
            };
            let message = format!(
                "calls over blocks 4093 to {last}: the runtime of these blocks (spec 7) declares {reason}"
            );
            refusal(&session, "SELECT call FROM calls WHERE block = 4094", &[&message]).await;
            refusal(
                &session,
                "SELECT address FROM extrinsics WHERE block = 4094",
                &["address", &format!("4093..={last}"), "have no readable extrinsic envelope"],
            )
            .await;
        }
    }
}

#[tokio::test]
async fn only_the_selected_family_requires_its_declaration() {
    for call in [false, true] {
        let mut native = metadata::<Event>(None, true);
        if call {
            native.pallets[0].calls.as_mut().unwrap().ty = u32::MAX.into();
        } else {
            native.pallets[0].event = Some(v15::PalletEventMetadata { ty: u32::MAX.into() });
        }
        let runtime = shukuzo_test_support::runtime::metadata_code(1, 1, native.into());
        let (_directory, mut session) = open(runtime, Some(records(vec![passed(0)])), 1).await;
        let sql = "SELECT value FROM calls.Ledger.Empty WHERE block = 4094";
        if call {
            refusal(&session,sql,&["calls.Ledger.Empty over blocks 4093 to 4095: the runtime of these blocks (spec 1) declares a variant this node does not read (Ledger: metadata type 4294967295 does not exist)."]).await;
        } else {
            assert_eq!(tests::rows(&mut session, sql).await.num_rows(), 1);
        }
    }
}

#[tokio::test]
async fn outer_names_follow_the_declared_tags() {
    let (_directory, mut session) = open(
        declaration::<Event>(Some(scale_info::meta_type::<Payment>()), true),
        Some(records(vec![passed(0)])),
        1,
    )
    .await;
    for (table, pallet, name) in
        [("events", "System", "ExtrinsicSuccess"), ("calls", "Ledger", "Empty")]
    {
        let sql = format!("SELECT pallet, name, encoded FROM {table} WHERE block = 4094");
        let rows = tests::rows(&mut session, &sql).await;
        assert_eq!(rows.column(0).as_string::<i32>().value(0), pallet);
        assert_eq!(rows.column(1).as_string::<i32>().value(0), name);
        assert_eq!(rows.column(2).data_type(), &DataType::Binary);
        assert!(!rows.schema().field(2).metadata().contains_key("scale_outer"));
    }
}

#[tokio::test]
async fn point_schema_and_rows_refuse_the_same_unread_declaration() {
    let mut native = metadata::<Event>(None, true);
    let storage = native.pallets[0].storage.as_mut().unwrap();
    let mut invalid = storage.entries[0].clone();
    invalid.name = "Invalid".into();
    invalid.ty = v15::StorageEntryType::Map {
        hashers: vec![v15::StorageHasher::Identity],
        key: native.ty,
        value: native.ty,
    };
    storage.entries.push(invalid);
    let first = shukuzo_test_support::runtime::metadata_code(7, 1, native.clone().into());
    let entry = &mut native.pallets[0].storage.as_mut().unwrap().entries[1];
    let v15::StorageEntryType::Map { key, hashers: _, value: _ } = &mut entry.ty else {
        unreachable!()
    };
    *key = u32::MAX.into();
    let last = shukuzo_test_support::runtime::metadata_code(8, 1, native.into());
    let states = [first, last.clone(), last]
        .map(|code| BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]));
    let (_directory, store, _, _) =
        tests::imported(Vec::from(states), Default::default(), None, &[], false);
    let session = tests::session(&store, 64 << 20).await;
    let sql = r#"SELECT * FROM "Ledger"."Invalid""#;
    let rows = session.prepare(sql, Vec::new(), false).await.expect_err("unread point");
    let filtered = session
        .prepare("SELECT value FROM changes.Ledger.Invalid WHERE block = 4095", Vec::new(), false)
        .await
        .expect_err("filtered unread range");
    refusal(
        &session,
        "SELECT name FROM public.metadata",
        &["public.metadata Ledger.Invalid over blocks 4095 to 4095"],
    )
    .await;
    let fields = session.schema(sql, Vec::new()).await.err().expect("unread point schema");
    let expected = "Ledger.Invalid over blocks 4095 to 4095: the runtime of these blocks (spec 8) declares a storage entry this node does not read (runtime metadata does not describe its storage: Cannot find type ID 4294967295 for Ledger.Invalid).";
    for error in [rows, fields] {
        assert_eq!(crate::error::wording(&error).to_string(), expected);
    }
    assert_eq!(crate::error::wording(&filtered).to_string(), format!("changes.{expected}"));
}

#[tokio::test]
async fn an_unreadable_envelope_allows_session_opening_and_positions_and_names_its_cause() {
    let mut bad =
        declaration_with::<Event>(None, true, scale_info::meta_type::<[u8; 20]>(), Vec::new());
    bad.extrinsic.signature_ty = u32::MAX.into();
    let bad_code = shukuzo_test_support::runtime::metadata_code(7, 1, bad.into());
    let good_code = declaration::<Event>(None, true);
    let states = [bad_code.clone(), bad_code.clone(), bad_code]
        .map(|code| BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]));
    let (_directory, store, _, _) = tests::imported(
        Vec::from(states),
        [Vec::new(), vec![body()], vec![body()]],
        None,
        &[],
        false,
    );
    let mut session = tests::session(&store, 64 << 20).await;
    assert_eq!(
        tests::rows(
            &mut session,
            "SELECT block FROM blocks WHERE block BETWEEN 4093 AND 4095 ORDER BY block"
        )
        .await
        .num_rows(),
        3
    );
    assert_eq!(
        tests::rows(
            &mut session,
            "SELECT block, extrinsic FROM extrinsics WHERE block BETWEEN 4094 AND 4095 ORDER BY block, extrinsic",
        )
            .await
            .num_rows(),
        2
    );
    for sql in [
        "SELECT address FROM extrinsics WHERE block = 4094",
        "SELECT * FROM extrinsics WHERE block = 4094",
    ] {
        let error = tests::first_error(&session, sql).await;
        let text = crate::error::wording(&error).to_string();
        assert!(
            text.contains("4294967295") && !text.contains("holds no sp_core::crypto::AccountId32"),
            "{sql}: {text}"
        );
    }
    let history_states = [
        shukuzo_test_support::runtime::metadata_code(7, 1, {
            let mut metadata = declaration_with::<Event>(
                None,
                true,
                scale_info::meta_type::<[u8; 20]>(),
                Vec::new(),
            );
            metadata.extrinsic.signature_ty = u32::MAX.into();
            metadata.into()
        }),
        good_code.clone(),
        good_code,
    ]
    .map(|code| BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]));
    let (_dir2, store2, _, _) = tests::imported(
        Vec::from(history_states),
        [Vec::new(), vec![body()], vec![body()]],
        None,
        &[],
        false,
    );
    let session2 = tests::session(&store2, 64 << 20).await;
    let error =
        tests::first_error(&session2, "SELECT value FROM calls.Ledger.Empty WHERE block = 4094")
            .await;
    assert_eq!(
        crate::error::wording(&error).to_string(),
        "calls.Ledger.Empty over blocks 4093 to 4094: the runtime of these blocks (spec 7) declares an envelope this node does not read (portable schema is invalid: portable type 4294967295 is absent)."
    );
    let error = tests::first_error(
        &session2,
        "SELECT address FROM extrinsics WHERE block BETWEEN 4094 AND 4095",
    )
    .await;
    let text = crate::error::wording(&error).to_string();
    assert!(
        text.contains("4294967295")
            && text.contains("The next readable envelope starts at block 4095."),
        "{text}"
    );
}

#[tokio::test]
async fn table_changes_reports_the_unread_declaration_of_the_filtered_block() {
    let mut native = metadata::<Event>(None, true);
    let storage = native.pallets[0].storage.as_mut().unwrap();
    let mut invalid = storage.entries[0].clone();
    invalid.name = "Invalid".into();
    invalid.ty = v15::StorageEntryType::Map {
        hashers: vec![v15::StorageHasher::Identity],
        key: (u32::MAX - 1).into(),
        value: native.ty,
    };
    storage.entries.push(invalid);
    let first = shukuzo_test_support::runtime::metadata_code(7, 1, native.clone().into());
    let entry = &mut native.pallets[0].storage.as_mut().unwrap().entries[1];
    let v15::StorageEntryType::Map { key, hashers: _, value: _ } = &mut entry.ty else {
        unreachable!()
    };
    *key = u32::MAX.into();
    let last = shukuzo_test_support::runtime::metadata_code(8, 1, native.into());
    let states = [first, last.clone(), last]
        .map(|code| BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]));
    let (_directory, store, _, _) =
        tests::imported(Vec::from(states), Default::default(), None, &[], false);
    let session = tests::session(&store, 64 << 20).await;
    let error = session
        .prepare("SELECT value FROM changes.Ledger.Invalid WHERE block = 4095", Vec::new(), false)
        .await
        .expect_err("filtered unread range");
    let expected = "changes.Ledger.Invalid over blocks 4095 to 4095: the runtime of these blocks (spec 8) declares a storage entry this node does not read (runtime metadata does not describe its storage: Cannot find type ID 4294967295 for Ledger.Invalid).";
    assert_eq!(crate::error::wording(&error).to_string(), expected);
}

fn add_event_pallets(native: &mut v15::RuntimeMetadataV15, last: u8) {
    let id = native.outer_enums.event_enum_ty.id;
    let TypeDef::Variant(events) = &mut native.types.types[id as usize].ty.type_def else {
        unreachable!()
    };
    for index in 10..=last {
        let mut added = events.variants[0].clone();
        added.name = format!("Added{index}");
        added.index = index;
        events.variants.push(added);
    }
}

#[tokio::test]
async fn an_event_scan_crosses_many_runtime_changes_in_the_default_pool() {
    let [first, second] = [199, 200].map(|last| {
        let mut native = metadata::<Event>(None, true);
        add_event_pallets(&mut native, last);
        shukuzo_test_support::runtime::metadata_code(u32::from(last), 1, native.into())
    });
    let key = frame_decode::storage::encode_storage_key_prefix("Records", "Journal").to_vec();
    let states: Vec<_> = (0..=128)
        .map(|block| {
            let code = if block % 2 == 0 { &first } else { &second };
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), code.clone()),
                (key.clone(), records(vec![passed(block)])),
            ])
        })
        .collect();
    let (_directory, store, headers, mut authority, _) =
        tests::runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    tests::runtimes::append_remaining(&store, &mut authority, &headers, &states);
    let session = tests::session(&store, 64 << 20).await;
    let pool = Arc::clone(&session.state().runtime_env().memory_pool);
    let mut stream = session
        .stream("SELECT block FROM events WHERE block BETWEEN 1 AND 128", Vec::new())
        .await
        .unwrap();
    let mut boundary = None;
    for _ in 1..=128 {
        assert_eq!(stream.try_next().await.unwrap().unwrap().num_rows(), 1);
        let reserved = pool.reserved();
        assert_eq!(reserved, *boundary.get_or_insert(reserved));
    }
    assert!(stream.try_next().await.unwrap().is_none());
}

#[tokio::test]
async fn point_schema_charges_only_the_history_through_its_block() {
    let mut native = metadata::<Event>(None, true);
    native.pallets[0].name = "Generated".into();
    native.pallets[0].storage.as_mut().unwrap().entries[0].name = "Records".into();
    let before = shukuzo_test_support::runtime::metadata_code(1, 1, native.clone().into());
    native.pallets[0].storage.as_mut().unwrap().entries[0].docs = vec!["x".repeat(70 << 10)];
    let after = shukuzo_test_support::runtime::metadata_code(2, 1, native.into());
    let states: Vec<_> = (0..=16)
        .map(|state| {
            let code = if state < 10 { &before } else { &after };
            BTreeMap::from([(well_known_keys::CODE.to_vec(), code.clone())])
        })
        .collect();
    let (_directory, store, headers, mut authority, _) =
        tests::runtimes::setup(&states, serde_json::json!({}), serde_json::json!({}), 0);
    tests::runtimes::append_remaining(&store, &mut authority, &headers, &states);
    let limit = 64 << 10;
    let budget = Arc::new(shukuzo_core::memory::Budget::try_new(limit).unwrap());
    let mut charge = budget.charge(0).unwrap();
    let read = |through, charge: &mut shukuzo_core::memory::Charge| {
        store.read_view().declarations(
            shukuzo_store::code::declared::Kind::Storage,
            "Generated",
            "Records",
            through,
            charge,
        )
    };
    assert_eq!(read(10, &mut charge).unwrap_err().kind(), shukuzo_store::ErrorKind::Exhausted);
    assert_eq!(read(0, &mut charge).unwrap().len(), 1);
    let session = tests::session(&store, limit).await;
    let fields = session
        .schema("SELECT value FROM Generated.Records VERSION AS OF 1", Vec::new())
        .await
        .unwrap();
    assert_eq!(fields.fields().field(0).name(), "value");
}

#[tokio::test]
async fn an_equal_failure_names_the_runtime_of_the_requested_block() {
    let mut native = metadata::<Event>(None, true);
    let storage = native.pallets[0].storage.as_mut().unwrap();
    let mut invalid = storage.entries[0].clone();
    invalid.name = "Invalid".into();
    invalid.ty = v15::StorageEntryType::Map {
        hashers: vec![v15::StorageHasher::Identity],
        key: u32::MAX.into(),
        value: native.ty,
    };
    storage.entries.push(invalid);
    let states = [7, 8, 8].map(|spec| {
        BTreeMap::from([(
            well_known_keys::CODE.to_vec(),
            shukuzo_test_support::runtime::metadata_code(spec, 1, native.clone().into()),
        )])
    });
    let (_directory, store, _, _) =
        tests::imported(Vec::from(states), Default::default(), None, &[], false);
    let session = tests::session(&store, 64 << 20).await;
    let error = session
        .prepare(r#"SELECT * FROM "Ledger"."Invalid" WHERE block = 4095"#, Vec::new(), false)
        .await
        .map(|(plan, _)| plan)
        .unwrap_err();
    assert_eq!(
        crate::error::wording(&error).to_string(),
        "Ledger.Invalid over blocks 4095 to 4095: the runtime of these blocks (spec 8) declares a storage entry this node does not read (runtime metadata does not describe its storage: Cannot find type ID 4294967295 for Ledger.Invalid)."
    );
}

#[tokio::test]
async fn one_invalid_entry_does_not_hide_other_declarations() {
    let mut declared = metadata::<Event>(None, true);
    let storage = declared.pallets[0].storage.as_mut().unwrap();
    let mut invalid = storage.entries[0].clone();
    invalid.name = String::from("Invalid");
    invalid.ty = v15::StorageEntryType::Map {
        hashers: vec![v15::StorageHasher::Identity],
        key: u32::MAX.into(),
        value: declared.ty,
    };
    storage.entries.push(invalid);
    let runtime = shukuzo_test_support::runtime::metadata_code(1, 1, declared.into());
    let (_directory, mut session) = open(runtime, Some(records(vec![passed(0)])), 1).await;
    let rows =
        tests::rows(&mut session, r#"SELECT block FROM "Ledger"."Journal" WHERE block = 4094"#)
            .await;
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[4094]);
    let error = session
        .prepare(r#"SELECT * FROM "Ledger"."Invalid" WHERE block = 4094"#, Vec::new(), false)
        .await
        .map(|(plan, _)| plan)
        .unwrap_err();
    assert_eq!(
        crate::error::wording(&error).to_string(),
        "Ledger.Invalid over blocks 4093 to 4095: the runtime of these blocks (spec 1) declares a storage entry this node does not read (runtime metadata does not describe its storage: Cannot find type ID 4294967295 for Ledger.Invalid)."
    );
    refusal(
        &session,
        "SELECT * FROM keys(X'00') WHERE block = 4094",
        &[
            "cannot determine index sources over blocks 4093 to 4094",
            "Cannot find type ID 4294967295 for Ledger.Invalid",
        ],
    )
    .await;
}

#[tokio::test]
async fn application_events_preserve_the_declared_error_and_amounts() {
    let denied = LedgerError::Denied.encode()[0];
    let data = records(vec![
        failed(2, Dispatch::BadOrigin),
        fee(1, u128::MAX, u128::MAX),
        (Phase::Initialization, Event::System(System::ExtrinsicSuccess)),
        passed(0),
        failed(1, Dispatch::Module(ModuleError { index: 7, error: [denied, 1, 2, 3] })),
    ]);
    let (_directory, mut session) =
        open(declaration::<Event>(Some(scale_info::meta_type::<Payment>()), true), Some(data), 3)
            .await;
    let wildcard =
        tests::rows(&mut session, "SELECT * FROM extrinsics WHERE block = 4094 ORDER BY extrinsic")
            .await;
    assert_eq!(wildcard.num_rows(), 3);
    for column in ["call", "pallet", "name", "success", "error", "fee", "tip"] {
        assert!(wildcard.column_by_name(column).is_none());
        let sql = format!("SELECT {column} FROM extrinsics WHERE block = 4094");
        refusal(&session, &sql, &[&format!("No field named {column}")]).await;
    }
    let rows = tests::rows(
        &mut session,
        r#"SELECT ordinal, name, failed.dispatch_error.tag AS tag,
                  failed.dispatch_error."Module".index AS pallet,
                  failed.dispatch_error."Module".error AS encoded,
                  paid.actual_fee AS amount, paid.tip AS gratuity
           FROM (SELECT e.event, e.phase."ApplyExtrinsic" AS ordinal, e.name,
                        f.value AS failed, p.value AS paid
                 FROM events e
                 LEFT JOIN events.System.ExtrinsicFailed f ON f.block = e.block AND f.event = e.event AND f.block = 4094
                 LEFT JOIN events.TransactionPayment.TransactionFeePaid p
                    ON p.block = e.block AND p.event = e.event AND p.block = 4094
                 WHERE e.block = 4094) ORDER BY event"#,
    )
    .await;
    assert_eq!(
        rows.column(0).as_primitive::<UInt32Type>().iter().collect::<Vec<_>>(),
        [Some(2), Some(1), None, Some(0), Some(1)]
    );
    assert_eq!(
        rows.column(1).as_string::<i32>().iter().collect::<Vec<_>>(),
        [
            "ExtrinsicFailed",
            "TransactionFeePaid",
            "ExtrinsicSuccess",
            "ExtrinsicSuccess",
            "ExtrinsicFailed"
        ]
        .map(Some)
    );
    assert_eq!(
        rows.column(2).as_string::<i32>().iter().collect::<Vec<_>>(),
        [Some("BadOrigin"), None, None, None, Some("Module")]
    );
    assert_eq!(
        rows.column(3).as_primitive::<arrow::datatypes::UInt8Type>().iter().collect::<Vec<_>>(),
        [None, None, None, None, Some(7)]
    );
    assert_eq!(rows.column(4).as_fixed_size_binary().value(4), [9, 1, 2, 3]);
    let member = r#"value.dispatch_error."Module".index"#;
    for (predicate, count) in [
        (format!("{member} = 7"), 1),
        (format!("{member} <> 7"), 0),
        (format!("{member} IS NULL"), 1),
        (format!("NOT ({member} = 8)"), 1),
    ] {
        let sql = format!(
            "SELECT count(*) FROM events.System.ExtrinsicFailed WHERE block = 4094 AND {predicate}"
        );
        let failed = tests::rows(&mut session, &sql).await;
        assert_eq!(
            failed.column(0).as_primitive::<arrow::datatypes::Int64Type>().value(0),
            count,
            "{sql}"
        );
    }
    let limited = tests::rows(
        &mut session,
        r#"SELECT value.dispatch_error.tag FROM events.System.ExtrinsicFailed
           WHERE block = 4094 AND value.dispatch_error."Module".index = 7 ORDER BY block, event LIMIT 1"#,
    ).await;
    assert_eq!(limited.column(0).as_string::<i32>().value(0), "Module");
    let absent = tests::rows(
        &mut session,
        r#"SELECT value.dispatch_error.tag FROM events.System.ExtrinsicFailed
           WHERE block = 4094 AND value.dispatch_error."Module".index IS NULL"#,
    )
    .await;
    assert_eq!(absent.column(0).as_string::<i32>().iter().collect::<Vec<_>>(), [Some("BadOrigin")]);
    for (sql, predicate, withheld) in [
        (
            "EXPLAIN SELECT event FROM events.System.ExtrinsicFailed
             WHERE block = 4094 AND value.dispatch_error.tag = 'Module' AND random() < 0.5",
            "value.dispatch_error.tag",
            true,
        ),
        (
            r#"EXPLAIN SELECT event FROM events.System.ExtrinsicFailed
               WHERE block = 4094 AND value.dispatch_error."Module".error = X'09010203'"#,
            r#"value.dispatch_error."Module".error"#,
            false,
        ),
        (
            "EXPLAIN SELECT block, count(*) AS c FROM events
             WHERE block = 4094 GROUP BY block HAVING count(*) > 1",
            "events block 4094",
            false,
        ),
    ] {
        let (logical, _) = session.prepare(sql, Vec::new(), false).await.unwrap();
        let crate::session::execution::Plan::Explain(plan) =
            crate::session::execution::physical_plan(session.state(), &logical).await.unwrap()
        else {
            panic!("expected an explanation");
        };
        let reads = plan.column(1).as_string::<i32>();
        assert!(reads.iter().flatten().any(|read| read.contains(predicate)), "{reads:?}");
        assert!(!reads.iter().flatten().any(|read| read.contains("random()")), "{reads:?}");
        if withheld {
            let (plan, _) = tests::executed(&session, sql.trim_start_matches("EXPLAIN ")).await;
            let display =
                datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
            assert!(
                display
                    .lines()
                    .any(|line| line.contains("FilterExec") && line.contains("random()")),
                "{display}"
            );
        }
    }

    let max = i256::from_parts(u128::MAX, 0);
    for column in ["amount", "gratuity"] {
        let value = rows.column_by_name(column).unwrap().as_primitive::<Decimal256Type>();
        assert_eq!(value.data_type(), &DataType::Decimal256(39, 0));
        assert_eq!(value.iter().collect::<Vec<_>>(), [None, Some(max), None, None, None]);
    }
}

#[tokio::test]
async fn dispatch_error_uses_the_executing_declaration() {
    let old = metadata::<WithoutFees>(None, true);
    let mut new = old.clone();
    let module = new
        .types
        .types
        .iter_mut()
        .find(|entry| entry.ty.path.ident().as_deref() == Some("ModuleError"))
        .unwrap();
    let TypeDef::Composite(def) = &mut module.ty.type_def else {
        panic!("the module error has named fields");
    };
    def.fields[1].ty = def.fields[0].ty;
    let key = frame_decode::storage::encode_storage_key_prefix("Records", "Journal").to_vec();
    let event = || {
        records(vec![(
            Phase::ApplyExtrinsic(0),
            WithoutFees::System(System::ExtrinsicFailed {
                dispatch_error: Dispatch::Module(ModuleError { index: 7, error: [9, 1, 2, 3] }),
            }),
        )])
    };
    let wide = event();
    let mut narrow = wide.clone();
    let length = narrow.len();
    drop(narrow.drain(length - 4..length - 1));
    let parent = BTreeMap::from([(
        well_known_keys::CODE.to_vec(),
        shukuzo_test_support::runtime::metadata_code(1, 1, old.into()),
    )]);
    let replacement = shukuzo_test_support::runtime::metadata_code(2, 1, new.into());
    let changed = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), replacement.clone()),
        (key.clone(), wide),
    ]);
    let later = BTreeMap::from([(well_known_keys::CODE.to_vec(), replacement), (key, narrow)]);
    let (_directory, store, _, _) = tests::imported(
        vec![parent, changed, later],
        [Vec::new(), vec![body()], vec![body()]],
        None,
        &[],
        false,
    );
    let mut session = tests::session(&store, 64 << 20).await;
    let sql = |bounds: &str| {
        format!(
            "SELECT value['dispatch_error']['Module']['error']
             FROM events.System.ExtrinsicFailed WHERE block {bounds}"
        )
    };
    let wide =
        tests::rows(&mut session, &sql("= 4094").replace(" WHERE", " VERSION AS OF 4094 WHERE"))
            .await;
    assert_eq!(wide.column(0).as_fixed_size_binary().value(0), [9, 1, 2, 3]);
    let narrow = tests::rows(&mut session, &sql("= 4095")).await;
    assert_eq!(narrow.column(0).as_primitive::<arrow::datatypes::UInt8Type>().values(), &[9]);
    refusal(
        &session,
        &sql("BETWEEN 4094 AND 4095"),
        &["System.ExtrinsicFailed.dispatch_error", "error", "4095", "spec 1", "spec 2"],
    )
    .await;
}

#[tokio::test]
async fn repeated_events_keep_each_payload_and_missing_events_leave_bodies_intact() {
    for (events, names, fees, tips) in [
        (
            vec![passed(0), passed(0), fee(0, 7, 0)],
            ["ExtrinsicSuccess", "ExtrinsicSuccess", "TransactionFeePaid"],
            [None, None, Some(7)],
            [None, None, Some(0)],
        ),
        (
            vec![passed(0), fee(0, 7, 0), fee(0, 8, 1)],
            ["ExtrinsicSuccess", "TransactionFeePaid", "TransactionFeePaid"],
            [None, Some(7), Some(8)],
            [None, Some(0), Some(1)],
        ),
    ] {
        let (_directory, mut session) = open(
            declaration::<Event>(Some(scale_info::meta_type::<Payment>()), true),
            Some(records(events)),
            1,
        )
        .await;
        let rows = tests::rows(
            &mut session,
            "SELECT e.phase.\"ApplyExtrinsic\", e.name, p.value AS paid
             FROM events e LEFT JOIN events.TransactionPayment.TransactionFeePaid p USING (block, event) WHERE e.block = 4094 ORDER BY e.event",
        ).await;
        assert_eq!(
            rows.column(0).as_primitive::<UInt32Type>().iter().collect::<Vec<_>>(),
            [Some(0); 3]
        );
        assert_eq!(rows.column(1).as_string::<i32>().iter().collect::<Vec<_>>(), names.map(Some));
        let paid = rows.column(2).as_struct();
        for (name, expected) in [("actual_fee", fees), ("tip", tips)] {
            let amounts = paid.column_by_name(name).unwrap().as_primitive::<Decimal256Type>();
            assert_eq!(
                amounts.iter().collect::<Vec<_>>(),
                expected.map(|value| value.map(i256::from_i128))
            );
        }
    }
    let data =
        records(vec![(Phase::ApplyExtrinsic(0), WithoutFees::System(System::ExtrinsicSuccess))]);
    let (_directory, mut session) =
        open(declaration::<WithoutFees>(None, true), Some(data), 2).await;
    let events = tests::rows(
        &mut session,
        "SELECT phase.\"ApplyExtrinsic\", name FROM events WHERE block = 4094",
    )
    .await;
    assert_eq!(events.column(0).as_primitive::<UInt32Type>().values(), &[0]);
    assert_eq!(events.column(1).as_string::<i32>().value(0), "ExtrinsicSuccess");
    let rows = tests::rows(
        &mut session,
        "SELECT extrinsic FROM extrinsics WHERE block = 4094 ORDER BY extrinsic",
    )
    .await;
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[0, 1]);
}

#[tokio::test]
async fn bodies_need_no_event_record() {
    let (_directory, mut session) =
        open(declaration::<Event>(Some(scale_info::meta_type::<Payment>()), false), None, 1).await;
    for sql in [
        "SELECT block, extrinsic FROM extrinsics WHERE block = 4094",
        "SELECT name FROM calls WHERE block = 4094",
        "SELECT fee.extrinsic FROM extrinsics AS fee WHERE fee.block = 4094",
        "SELECT e.extrinsic FROM (extrinsics AS e CROSS JOIN (SELECT 1 AS fee) f) WHERE e.block = 4094 ORDER BY e.extrinsic",
        "SELECT e.fee FROM extrinsics AS e(height, instant, fee, addr, ext, hash, size, encoded) WHERE e.height = 4094",
    ] {
        assert_eq!(tests::rows(&mut session, sql).await.num_rows(), 1);
    }
    let rows = tests::rows(
        &mut session,
        "SELECT e.instant, e.fee, e.kind FROM calls AS e(height, instant, fee, position, addr, module, kind, args) WHERE e.height = 4094",
    ).await;
    let original = tests::rows(
        &mut session,
        "SELECT timestamp, extrinsic, name FROM calls WHERE block = 4094",
    )
    .await;
    assert_eq!(rows.columns(), original.columns());
    assert_eq!(rows.column(1).as_primitive::<UInt32Type>().values(), &[0]);
    assert_eq!(rows.column(2).as_string::<i32>().value(0), "Empty");
    refusal(&session,
        "SELECT e.ordinal FROM extrinsics AS e(height, instant, ordinal, pre, addr, sig, c, ext, signer, passed, fault, amount, gratuity) WHERE e.height = 4094",
        &["8 columns", "13 names"]
    ).await;
}

#[derive(Encode, TypeInfo)]
enum IncompleteFee {
    #[codec(index = 6)]
    TransactionFeePaid { actual_fee: u64 },
}

#[derive(Encode, TypeInfo)]
enum PaidBy {
    #[codec(index = 6)]
    TransactionFeePaid { who: AccountId32, actual_fee: u64 },
}

#[derive(Encode, TypeInfo)]
enum IncompletePayment<Fee = IncompleteFee> {
    #[codec(index = 3)]
    System(System),
    #[codec(index = 9)]
    TransactionPayment(Fee),
}

#[tokio::test]
async fn an_empty_event_scan_keeps_the_versioned_schema_under_an_unread_head() {
    let first =
        BTreeMap::from([(well_known_keys::CODE.to_vec(), declaration::<WithoutFees>(None, true))]);
    let last = BTreeMap::from([(well_known_keys::CODE.to_vec(), tests::runtimes::legacy_code(2))]);
    let (_directory, store, _, _) =
        tests::imported(vec![first, last.clone(), last], Default::default(), None, &[], false);
    let mut session = tests::session(&store, 64 << 20).await;
    refusal(
        &session,
        "SELECT * FROM public.metadata",
        &["public.metadata over blocks 4095 to 4095"],
    )
    .await;
    let rows = tests::rows(
        &mut session,
        "SELECT value FROM events.System.ExtrinsicSuccess VERSION AS OF 4094
         WHERE block = 4093 AND block = 4094",
    )
    .await;
    assert_eq!(rows.num_rows(), 0);
    assert_eq!(rows.column(0).data_type(), &DataType::Boolean);

    let rows = tests::rows(&mut session, "SELECT hash FROM blocks WHERE false").await;
    assert_eq!(rows.num_rows(), 0);
    assert_eq!(rows.column(0).data_type(), &DataType::FixedSizeBinary(32));
    assert_eq!(session.control().blocks_read(), 0);
}

#[tokio::test]
async fn an_earlier_event_cannot_add_a_removed_field_to_the_selected_type() {
    let key = frame_decode::storage::encode_storage_key_prefix("Records", "Journal").to_vec();
    let old = declaration::<Event>(Some(scale_info::meta_type::<Payment>()), true);
    let paid =
        declaration::<IncompletePayment<PaidBy>>(Some(scale_info::meta_type::<PaidBy>()), true);
    let payment = IncompletePayment::TransactionPayment(PaidBy::TransactionFeePaid {
        who: AccountId32::new([7; 32]),
        actual_fee: 5,
    });
    let new = shukuzo_test_support::runtime::metadata_code(
        2,
        1,
        metadata::<IncompletePayment>(Some(scale_info::meta_type::<IncompleteFee>()), true).into(),
    );
    let sql = "SELECT value FROM events.TransactionPayment.TransactionFeePaid WHERE block = 4094";
    let earlier = sql.replace(" WHERE", " VERSION AS OF 4094 WHERE");
    let check = async |code, events, selected: &str| {
        let states = vec![
            BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]),
            BTreeMap::from([(well_known_keys::CODE.to_vec(), new.clone()), (key.clone(), events)]),
            BTreeMap::from([(well_known_keys::CODE.to_vec(), new.clone())]),
        ];
        let (directory, store, _, _) =
            tests::imported(states, [Vec::new(), vec![body()], Vec::new()], None, &[], false);
        let session = tests::session(&store, 64 << 20).await;
        refusal(&session, sql, &["blocks 4095 to 4095", "declaration at block 4094"]).await;
        let _ = session.prepare(&format!("EXPLAIN {selected}"), Vec::new(), false).await.unwrap();
        let error = tests::first_error(&session, selected).await;
        assert_eq!(
            crate::error::wording(error.find_root()).to_string(),
            "ss58 requires properties.ss58Format in the chain specification"
        );
        (directory, session)
    };
    let (_directory, mut session) = check(
        old,
        records(vec![fee(0, 5, 2)]),
        "SELECT address FROM extrinsics WHERE block = 4094",
    )
    .await;
    let filtered = format!("{earlier} AND value.tip = 2");
    assert_eq!(tests::rows(&mut session, &filtered).await.num_rows(), 1);
    let rows = tests::rows(&mut session, &earlier).await;
    assert!(rows.column(0).as_struct().column_by_name("tip").is_some());
    let _ = check(paid, records(vec![(Phase::ApplyExtrinsic(0), payment)]), &earlier).await;
}

#[tokio::test]
async fn a_fee_event_exposes_only_its_declared_amount() {
    let data = records(vec![
        (Phase::ApplyExtrinsic(0), IncompletePayment::System(System::ExtrinsicSuccess)),
        (
            Phase::ApplyExtrinsic(0),
            IncompletePayment::TransactionPayment(IncompleteFee::TransactionFeePaid {
                actual_fee: 5,
            }),
        ),
    ]);
    let (_directory, mut session) = open(
        declaration::<IncompletePayment>(Some(scale_info::meta_type::<IncompleteFee>()), true),
        Some(data),
        1,
    )
    .await;
    let rows = tests::rows(
        &mut session,
        "SELECT e.name, p.value['actual_fee'] AS amount
         FROM events e LEFT JOIN events.TransactionPayment.TransactionFeePaid p USING (block, event) WHERE e.block = 4094 ORDER BY e.event",
    ).await;
    assert_eq!(
        rows.column(0).as_string::<i32>().iter().collect::<Vec<_>>(),
        [Some("ExtrinsicSuccess"), Some("TransactionFeePaid")]
    );
    assert_eq!(
        rows.column(1).as_primitive::<arrow::datatypes::UInt64Type>().iter().collect::<Vec<_>>(),
        [None, Some(5)]
    );
    refusal(
        &session,
        "SELECT value['tip'] FROM events.TransactionPayment.TransactionFeePaid WHERE block = 4094",
        &["Field tip not found in struct"],
    )
    .await;
    refusal(
        &session,
        "SELECT count(*) FROM events.TransactionPayment.TransactionFeePaid WHERE block = 4094 AND value.tip = 2",
        &["Field tip not found in struct"],
    ).await;
}

#[tokio::test]
async fn only_event_reads_refuse_unwrapped_and_truncated_records() {
    let mut metadata = metadata::<Event>(Some(scale_info::meta_type::<Payment>()), true);
    let primitive = metadata
        .types
        .types
        .iter()
        .find(|ty| matches!(ty.ty.type_def, TypeDef::Primitive(TypeDefPrimitive::U32)))
        .unwrap()
        .id;
    let outer = metadata
        .types
        .types
        .iter_mut()
        .find(|ty| ty.id == metadata.outer_enums.event_enum_ty.id)
        .unwrap();
    let TypeDef::Variant(pallets) = &mut outer.ty.type_def else {
        panic!("the fixture outer event is an enum");
    };
    let flat =
        pallets.variants.iter_mut().find(|pallet| pallet.name == "TransactionPayment").unwrap();
    flat.fields.first_mut().unwrap().ty.id = primitive;

    let mut data = Compact(2_u32).encode();
    Record {
        phase: Phase::ApplyExtrinsic(0),
        event: Event::System(System::ExtrinsicSuccess),
        topics: Vec::new(),
    }
    .encode_to(&mut data);
    (Phase::Finalization, flat.index, 8191_u32, Vec::<[u8; 32]>::new()).encode_to(&mut data);
    let mut truncated = records(vec![passed(0), fee(0, u128::MAX, 5)]);
    truncated.truncate(truncated.len() - 8);
    for (runtime, events) in [
        (
            shukuzo_test_support::runtime::metadata_code(
                1,
                1,
                RuntimeMetadataPrefixed::from(metadata),
            ),
            data,
        ),
        (declaration::<Event>(Some(scale_info::meta_type::<Payment>()), true), truncated),
    ] {
        let (_directory, mut session) = open(runtime, Some(events), 1).await;
        let rows = tests::rows(&mut session, "SELECT * FROM extrinsics WHERE block = 4094").await;
        assert_eq!(
            rows.column_by_name("block").unwrap().as_primitive::<UInt32Type>().values(),
            &[4094]
        );
        assert_eq!(
            rows.column_by_name("extrinsic").unwrap().as_primitive::<UInt32Type>().values(),
            &[0]
        );
        refusal(
            &session,
            "SELECT event FROM events WHERE block = 4094",
            &["event 1 at block 4094"],
        )
        .await;
    }

    let (_directory, session) = open(declaration::<()>(None, true), None, 0).await;
    let sql = "SELECT event FROM events WHERE block = 4094";
    let _ = session.prepare(&format!("EXPLAIN {sql}"), Vec::new(), false).await.unwrap();
    let error = session.stream(sql, Vec::new()).await.unwrap().try_next().await.unwrap_err();
    assert_eq!(
        crate::error::wording(&error).to_string(),
        "events at block 4094: runtime supplies no supported metadata version"
    );
}

#[tokio::test]
async fn a_body_batch_spans_blocks_without_reading_events() {
    let key = Vec::from(frame_decode::storage::encode_storage_key_prefix("Records", "Journal"));
    let parent =
        BTreeMap::from([(Vec::from(well_known_keys::CODE), signer_runtime(1, &["First"]))]);
    let mut first = parent.clone();
    let _ = first.insert(key.clone(), vec![4]);
    let mut second = parent.clone();
    let _ = second.insert(key, vec![8]);
    for close in [false, true] {
        let (_directory, store, _, _) = tests::imported(
            vec![parent.clone(), first.clone(), second.clone()],
            [
                Vec::new(),
                vec![signed_body(3), signed_body(4), signed_body(5)],
                vec![signed_body(6), signed_body(7)],
            ],
            Some(42),
            &[],
            close,
        );
        let mut single = tests::session(&store, 64 << 20).await;
        let config = single.state().config().clone().with_batch_size(1);
        *single.state_mut() =
            datafusion::execution::SessionStateBuilder::new_from_existing(single.state().clone())
                .with_config(config)
                .build();
        for columns in [
            "extrinsic, extensions",
            "extrinsic, address.\"Id\", extensions",
            "extrinsic, address.\"Id\"",
            "extrinsic",
        ] {
            let sql = format!(
                "SELECT block, {columns} FROM extrinsics WHERE block BETWEEN 4094 AND 4095"
            );
            let batches = tests::session(&store, 64 << 20)
                .await
                .stream(&sql, Vec::new())
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let [batch] = batches.as_slice() else {
                panic!("{close} {sql}: {} batches", batches.len());
            };
            let blocks = batch.column(0).as_primitive::<UInt32Type>();
            assert_eq!(blocks.values(), &[4094, 4094, 4094, 4095, 4095], "{close} {sql}");
            let indexes = batch.column(1).as_primitive::<UInt32Type>();
            assert_eq!(indexes.values(), &[0, 1, 2, 0, 1], "{close} {sql}");
            let expected = tests::rows(&mut single, &sql).await;
            assert_eq!(batch.columns(), expected.columns(), "{close} {sql}");
        }
        for block in [4094, 4095] {
            refusal(
                &single,
                &format!("SELECT event FROM events WHERE block = {block}"),
                &[&format!("event 0 at block {block}")],
            )
            .await;
        }
        let pool = Arc::clone(&single.state().runtime_env().memory_pool);
        let mut stream = single
            .stream(
                "SELECT block, extrinsic, extensions, address.\"Id\" FROM extrinsics WHERE block = 4094",
                Vec::new(),
            )
            .await
            .unwrap();
        let first = stream.try_next().await.unwrap().unwrap();
        drop(stream);
        assert!(first.num_rows() > 0);
        assert!(pool.reserved() > 0);
        drop(first);
        assert_eq!(pool.reserved(), 0);
    }
}

#[tokio::test]
async fn a_read_drops_the_markers_of_empty_bodies() {
    let (_directory, mut session) =
        open(declaration::<Event>(Some(scale_info::meta_type::<Payment>()), true), None, 2).await;
    let rows = tests::rows(&mut session, "SELECT block, extrinsic FROM extrinsics WHERE block BETWEEN 4093 AND 4095 ORDER BY block, extrinsic").await;
    let blocks = rows.column_by_name("block").unwrap().as_primitive::<UInt32Type>();
    assert_eq!(blocks.values(), &[4094, 4094]);
    let indexes = rows.column_by_name("extrinsic").unwrap().as_primitive::<UInt32Type>();
    assert_eq!(indexes.iter().collect::<Vec<_>>(), [Some(0), Some(1)]);
}

const BODY_COLUMNS: [&str; 8] =
    ["block", "timestamp", "extrinsic", "address", "extensions", "hash", "size", "encoded"];

#[tokio::test]
async fn discovery_uses_the_same_body_schema_as_the_session_block() {
    let (_directory, mut session) = open(
        declaration::<Event>(Some(scale_info::meta_type::<Payment>()), true),
        Some(vec![4]),
        1,
    )
    .await;
    let store = Arc::clone(&session.tables().store);
    let names = tests::rows(
        &mut session,
        "SELECT column_name, is_nullable, data_type FROM information_schema.columns
         WHERE table_schema = 'public' AND table_name LIKE 'extrin_ics' ORDER BY ordinal_position",
    )
    .await;
    let server = crate::flight::Server::new(
        Arc::new(Head::new(store)),
        64 << 20,
        1 << 30,
        None,
        tokio::runtime::Handle::current(),
    );
    let request = CommandStatementQuery {
        query: String::from("SELECT * FROM extrinsics WHERE block = 4095"),
        transaction_id: None,
    };
    let descriptor = tonic::Request::new(FlightDescriptor::new_cmd(prost::Message::encode_to_vec(
        &request.as_any(),
    )));
    let described =
        Schema::try_from(server.get_schema(descriptor).await.unwrap().into_inner()).unwrap();
    let request = CommandGetTables {
        db_schema_filter_pattern: Some(String::from("public")),
        table_name_filter_pattern: Some(String::from("extrin_ics")),
        include_schema: true,
        ..Default::default()
    };
    let descriptor = tonic::Request::new(FlightDescriptor::new_cmd(prost::Message::encode_to_vec(
        &request.as_any(),
    )));
    let mut reply = server.get_flight_info(descriptor).await.unwrap().into_inner();
    let ticket = tonic::Request::new(reply.endpoint.remove(0).ticket.unwrap());
    let response = server.do_get(ticket).await.unwrap().into_inner();
    let batches: Vec<_> = FlightRecordBatchStream::new_from_flight_data(
        response.map_err(arrow_flight::error::FlightError::from),
    )
    .try_collect()
    .await
    .unwrap();
    assert_eq!(batches[0].num_rows(), 1);
    let schema = batches[0].column(4).as_binary::<i32>().value(0);
    let discovered =
        Schema::try_from(SchemaResult { schema: prost::bytes::Bytes::copy_from_slice(schema) })
            .unwrap();
    assert_eq!(discovered.fields(), described.fields());
    assert_eq!(described.fields().len(), BODY_COLUMNS.len());
    assert_eq!(names.num_rows(), BODY_COLUMNS.len());
    for (at, field) in described.fields().iter().enumerate() {
        assert_eq!(field.name(), BODY_COLUMNS[at]);
        assert_eq!(names.column(0).as_string::<i32>().value(at), BODY_COLUMNS[at]);
        assert_eq!(
            names.column(1).as_string::<i32>().value(at),
            if field.is_nullable() { "YES" } else { "NO" }
        );
        assert_eq!(names.column(2).as_string::<i32>().value(at), field.data_type().to_string());
    }
}

#[tokio::test]
async fn a_malformed_dispatch_declaration_does_not_affect_body_discovery() {
    let mut runtime = metadata::<Event>(Some(scale_info::meta_type::<Payment>()), true);
    let dispatch = runtime
        .types
        .types
        .iter_mut()
        .find(|entry| entry.ty.path.ident().as_deref() == Some("Dispatch"))
        .unwrap();
    dispatch.ty.type_def = TypeDef::Primitive(TypeDefPrimitive::U8);
    let (_directory, mut session) =
        open(shukuzo_test_support::runtime::metadata_code(1, 1, runtime.into()), Some(vec![4]), 1)
            .await;
    for (sql, expected) in [
        (
            "SELECT table_name FROM information_schema.tables WHERE table_name = 'extrinsics' AND table_type = 'VIEW'",
            1,
        ),
        (
            "SELECT column_name FROM information_schema.columns
             WHERE table_schema = 'public' AND table_name = 'blocks' AND column_name = 'block'",
            1,
        ),
        ("SELECT extrinsic FROM extrinsics WHERE block = 4094", 1),
    ] {
        let rows = tests::rows(&mut session, sql).await;
        assert_eq!(rows.num_rows(), expected, "{sql}");
    }
    let rows = tests::rows(
        &mut session,
        "SELECT column_name FROM information_schema.columns
         WHERE table_schema = 'public' AND table_name = 'extrinsics' ORDER BY ordinal_position",
    )
    .await;
    assert_eq!(
        rows.column(0).as_string::<i32>().iter().collect::<Vec<_>>(),
        BODY_COLUMNS.map(Some)
    );
}

fn signer_runtime(spec: u32, names: &[&'static str]) -> Vec<u8> {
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
    let metadata = declaration_with::<Event>(
        Some(scale_info::meta_type::<Payment>()),
        true,
        scale_info::meta_type::<MultiAddress<AccountId32, u32>>(),
        maps,
    );
    shukuzo_test_support::runtime::metadata_code(spec, 1, RuntimeMetadataPrefixed::from(metadata))
}

fn signed_body(byte: u8) -> OpaqueExtrinsic {
    let address = MultiAddress::<AccountId32, u32>::Id(AccountId32::new([byte; 32]));
    let mut bytes = Preamble::Signed(address, [9_u8; 64], ()).encode();
    bytes.extend(Call::Ledger(Ledger::Empty).encode());
    OpaqueExtrinsic::from_bytes(&bytes.encode()).unwrap()
}

#[tokio::test]
async fn signer_reads_use_indexed_body_positions_and_the_unindexed_run() {
    let key = Vec::from(frame_decode::storage::encode_storage_key_prefix("Records", "Journal"));
    let prior = BTreeMap::from([(
        Vec::from(well_known_keys::CODE),
        signer_runtime(1, &["First", "Second"]),
    )]);
    let upgrade = signer_runtime(2, &["First"]);
    let indexed = BTreeMap::from([
        (Vec::from(well_known_keys::CODE), upgrade.clone()),
        (key.clone(), records(vec![passed(1), fee(1, 7, 0)])),
    ]);
    let plain = BTreeMap::from([
        (Vec::from(well_known_keys::CODE), upgrade),
        (key, records(vec![passed(0), fee(0, 9, 0)])),
    ]);
    let (_directory, store, _, _) = tests::imported(
        vec![prior, indexed, plain],
        [Vec::new(), vec![signed_body(4), signed_body(3)], vec![signed_body(3)]],
        Some(42),
        &[],
        false,
    );
    let mut session = tests::session(&store, 64 << 20).await;
    let signed = |signer: &str| {
        format!(
            "SELECT block, extrinsic FROM extrinsics WHERE block BETWEEN 4094 AND 4095 \
             AND address.\"Id\" {signer} ORDER BY block, extrinsic"
        )
    };
    let owner = AccountId32::new([3; 32]);
    let other = AccountId32::new([4; 32]);
    let owner_ss58 = owner.to_ss58check_with_version(42_u16.into());
    let other_ss58 = other.to_ss58check_with_version(42_u16.into());
    let literal = signed(&format!("= '{owner_ss58}'"));
    let via_ss58 = signed(&format!("= ss58(X'{}')", "03".repeat(32)));
    let unbound = signed(&format!("IN ('{owner_ss58}', '{other_ss58}')"));
    let rows = tests::rows(&mut session, &literal).await;
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[4094, 4095]);
    assert_eq!(rows.column(1).as_primitive::<UInt32Type>().values(), &[1, 0]);
    assert_eq!(tests::rows(&mut session, &via_ss58).await, rows);
    let narrowed = tests::point_read::operators(&mut session, &literal).await;
    assert_eq!(tests::point_read::operators(&mut session, &via_ss58).await, narrowed);
    assert_ne!(tests::point_read::operators(&mut session, &unbound).await, narrowed);
    let foreign = owner.to_ss58check_with_version(105_u16.into());
    let foreign_rows = tests::rows(&mut session, &signed(&format!("= '{foreign}'"))).await;
    assert_eq!(foreign_rows.num_rows(), 0);

    let events = tests::rows(
        &mut session,
        "SELECT e.block, e.phase.\"ApplyExtrinsic\", e.name, p.value['actual_fee'] AS amount
         FROM events e LEFT JOIN events.TransactionPayment.TransactionFeePaid p USING (block, event) WHERE e.block BETWEEN 4094 AND 4095 ORDER BY e.block, e.event",
    )
    .await;
    assert_eq!(events.column(0).as_primitive::<UInt32Type>().values(), &[4094, 4094, 4095, 4095]);
    assert_eq!(
        events.column(1).as_primitive::<UInt32Type>().iter().collect::<Vec<_>>(),
        [1, 1, 0, 0].map(Some)
    );
    assert_eq!(
        events.column(2).as_string::<i32>().iter().collect::<Vec<_>>(),
        ["ExtrinsicSuccess", "TransactionFeePaid", "ExtrinsicSuccess", "TransactionFeePaid"]
            .map(Some)
    );
    assert_eq!(
        events.column(3).as_primitive::<Decimal256Type>().iter().collect::<Vec<_>>(),
        [None, Some(i256::from_i128(7)), None, Some(i256::from_i128(9))]
    );
}

#[tokio::test]
async fn signer_and_event_reads_keep_the_statement_publication_during_backfill() {
    let key = Vec::from(frame_decode::storage::encode_storage_key_prefix("Records", "Journal"));
    let unwritten = BTreeMap::from([(
        Vec::from(well_known_keys::CODE),
        signer_runtime(1, &["First", "Second"]),
    )]);
    let mut written = unwritten.clone();
    let _ = written.insert(key, records(vec![passed(1), fee(1, 7, 0)]));
    let states = [unwritten.clone(), unwritten, written.clone(), written];
    let indexed = vec![signed_body(4), signed_body(3)];
    let bodies = [Vec::new(), Vec::new(), indexed.clone(), Vec::new()];
    let (_source, sender, proven, document) =
        tests::closed(Vec::from(&states[1..]), [Vec::new(), indexed, Vec::new()], Some(42), &[]);
    let headers = proven.blocks().iter().map(|block| block.header().clone()).collect::<Vec<_>>();
    let (_target, receiver) =
        tests::peer(&document, &headers, &states, &bodies, 1, |_| Pruning::default());
    let head = Head::new(Arc::clone(&receiver));
    let addr = AccountId32::new([3; 32]).to_ss58check_with_version(42_u16.into());
    let sql = format!(
        "SELECT b.bodies, e.extrinsic, s.name,
                f.value['actual_fee'] AS amount
         FROM extrinsics e
         JOIN events s ON s.block = e.block AND s.phase.\"ApplyExtrinsic\" = e.extrinsic
         JOIN events.TransactionPayment.TransactionFeePaid f ON f.block = e.block AND f.phase.\"ApplyExtrinsic\" = e.extrinsic
         CROSS JOIN (SELECT count(*) AS bodies FROM extrinsics WHERE block = 4093) b LEFT JOIN Ledger.First VERSION AS OF 4095 p ON true
         WHERE e.block = 4094 AND s.block = 4094 AND f.block = 4094
           AND s.pallet = 'System'
           AND e.address.\"Id\" = '{addr}'"
    );
    let sql = sql.as_str();
    let before = head.session(None, 64 << 20).unwrap().unwrap();
    let missing_before =
        before.stream(sql, Vec::new()).await.unwrap().try_next().await.unwrap_err();
    assert!(
        shukuzo_core::error::report(&missing_before).contains("block 4093"),
        "{missing_before}"
    );

    let initial = receiver.head();
    let revision = receiver.revision();
    let during = head.session(None, 64 << 20).unwrap().unwrap();
    let mut stream = during.stream(sql, Vec::new()).await.unwrap();
    assert_eq!(receiver.revision(), revision);
    let _ = shukuzo_store::close::testing::copy_test(
        &sender,
        &receiver,
        &Kind::Storage(Storage::Changes(Entry::Extrinsics)),
        4093,
        proven.budget().unwrap(),
    )
    .unwrap();
    assert_eq!(receiver.head(), initial);
    assert!(receiver.revision() > revision);
    let missing_during = stream.try_next().await.unwrap_err();
    assert!(
        shukuzo_core::error::report(&missing_during).contains("block 4093"),
        "{missing_during}"
    );

    let after = head.session(None, 64 << 20).unwrap().unwrap();
    let batches: Vec<_> = after.stream(sql, Vec::new()).await.unwrap().try_collect().await.unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    let batch = batches.iter().find(|batch| batch.num_rows() != 0).unwrap();
    assert_eq!(batch.column(0).as_primitive::<arrow::datatypes::Int64Type>().value(0), 0);
    assert_eq!(batch.column(1).as_primitive::<UInt32Type>().values(), &[1]);
    assert_eq!(batch.column(2).as_string::<i32>().iter().next(), Some(Some("ExtrinsicSuccess")));
    assert_eq!(batch.column(3).as_primitive::<Decimal256Type>().values(), &[i256::from_i128(7)]);
}

#[tokio::test]
async fn schema_only_body_reads_hold_the_field_reservation_until_export_drops() {
    for column in ["address", "extensions"] {
        let (_directory, session) = open(
            declaration::<Event>(Some(scale_info::meta_type::<Payment>()), true),
            Some(vec![4]),
            1,
        )
        .await;
        let pool = Arc::clone(&session.state().runtime_env().memory_pool);
        assert_eq!(pool.reserved(), 0);
        let sql = format!("SELECT {column} FROM extrinsics WHERE block = 4094");
        let exported = session.schema(&sql, Vec::new()).await.unwrap();
        let field = exported.fields().field(0);
        assert_eq!(field.name(), column);
        if column == "extensions" {
            assert!(matches!(field.data_type(), DataType::Struct(_)));
        } else {
            assert_eq!(field.data_type(), &DataType::Utf8);
        }
        assert!(pool.reserved() > 0, "schema-only {column} retains its field reservation");
        drop(exported);
        assert_eq!(pool.reserved(), 0);
    }
}

#[tokio::test]
async fn unselected_signed_account_does_not_panic_on_mixed_address_runtimes() {
    let no_signer = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        declaration_with::<Event>(None, true, scale_info::meta_type::<[u8; 20]>(), Vec::new())
            .into(),
    );
    let with_signer = shukuzo_test_support::runtime::metadata_code(
        2,
        1,
        declaration_with::<Event>(
            None,
            true,
            scale_info::meta_type::<MultiAddress<AccountId32, u32>>(),
            Vec::new(),
        )
        .into(),
    );
    let states = vec![
        BTreeMap::from([(well_known_keys::CODE.to_vec(), no_signer)]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), with_signer.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), with_signer)]),
    ];
    let (_directory, store, _, _) =
        tests::imported(states, [Vec::new(), vec![body()], vec![body()]], Some(42), &[], false);
    let mut session = tests::session(&store, 64 << 20).await;
    let rows = tests::rows(
        &mut session,
        "SELECT block, extrinsic FROM extrinsics WHERE block BETWEEN 4094 AND 4095 AND extrinsic = 0 ORDER BY block",
    )
    .await;
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[4094, 4095]);
    assert_eq!(rows.column(1).as_primitive::<UInt32Type>().values(), &[0, 0]);
    refusal(
        &session,
        "SELECT block, address FROM extrinsics WHERE block BETWEEN 4094 AND 4095",
        &["address"],
    )
    .await;
}

#[tokio::test]
async fn empty_extrinsics_events_and_point_schema_charge_statement_pool() {
    let runtime = declaration::<Event>(Some(scale_info::meta_type::<Payment>()), true);
    let key = frame_decode::storage::encode_storage_key_prefix("Records", "Journal").to_vec();
    let parent = BTreeMap::from([(well_known_keys::CODE.to_vec(), runtime)]);
    let mut written = parent.clone();
    let _ = written.insert(key, records(vec![passed(0)]));
    let states = vec![parent, written.clone(), written];
    let (_directory, store, _, _) =
        tests::imported(states, [Vec::new(), vec![body()], Vec::new()], None, &[], false);

    for (label, sql, schema_only) in [
        ("empty extrinsics", "SELECT * FROM extrinsics WHERE block < 0", false),
        ("empty events", "SELECT * FROM events WHERE block < 0", false),
        ("point schema", r#"SELECT * FROM "Ledger"."Journal""#, true),
    ] {
        let head = Head::new(Arc::clone(&store));
        let declared = head.declared(None).unwrap().unwrap();
        let peak = Arc::new(PeakRecordingPool::new(Arc::new(GreedyMemoryPool::new(64 << 20))));
        let pool: Arc<dyn MemoryPool> = Arc::<PeakRecordingPool>::clone(&peak);
        let session = head.served(&declared, pool).unwrap();
        if schema_only {
            let exported = session.schema(sql, Vec::new()).await.unwrap();
            assert!(!exported.fields().fields().is_empty(), "{label}");
        } else {
            let _ = session.prepare(sql, Vec::new(), false).await.unwrap();
        }
        assert!(peak.peak_reserved() > 0, "{label} did not charge the statement pool");
    }
}

#[tokio::test]
async fn extrinsics_drops_signed_account_and_accelerates_address_id_equality() {
    let key = Vec::from(frame_decode::storage::encode_storage_key_prefix("Records", "Journal"));
    let first = signer_runtime(1, &["First"]);
    let upgrade = signer_runtime(2, &["First", "Second"]);
    let prior = BTreeMap::from([(Vec::from(well_known_keys::CODE), first)]);
    let indexed = BTreeMap::from([
        (Vec::from(well_known_keys::CODE), upgrade.clone()),
        (key.clone(), records(vec![passed(1), fee(1, 7, 0)])),
    ]);
    let plain = BTreeMap::from([
        (Vec::from(well_known_keys::CODE), upgrade),
        (key, records(vec![passed(0), fee(0, 9, 0)])),
    ]);
    let (_directory, store, _, _) = tests::imported(
        vec![prior, indexed, plain],
        [Vec::new(), vec![signed_body(4), signed_body(3)], vec![signed_body(3)]],
        Some(42),
        &[],
        false,
    );
    let mut session = tests::session(&store, 64 << 20).await;
    let error = session
        .prepare("SELECT signed_account FROM extrinsics WHERE block = 4094", Vec::new(), false)
        .await
        .expect_err("signed_account is removed");
    assert!(error.to_string().contains("signed_account"), "{error}");

    let owner = AccountId32::new([3; 32]);
    let addr = owner.to_ss58check_with_version(42_u16.into());
    let foreign = owner.to_ss58check_with_version(105_u16.into());
    let narrowed_sql = format!(
        "SELECT block, extrinsic, address.\"Id\" FROM extrinsics \
         WHERE block BETWEEN 4094 AND 4095 AND address.\"Id\" = '{addr}' ORDER BY block, extrinsic"
    );
    let unbound_sql = format!(
        "SELECT block, extrinsic, address.\"Id\" FROM extrinsics \
         WHERE block BETWEEN 4094 AND 4095 AND address.\"Id\" IN ('{addr}', '{foreign}') ORDER BY block, extrinsic"
    );
    let rows = tests::rows(&mut session, &narrowed_sql).await;
    assert_eq!(rows.schema().field(2).data_type(), &DataType::Utf8);
    assert!(rows.schema().field(2).metadata().is_empty());
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[4094, 4095]);
    assert_eq!(rows.column(1).as_primitive::<UInt32Type>().values(), &[1, 0]);
    assert_eq!(rows.column(2).as_string::<i32>().value(0), addr);
    assert_ne!(
        tests::point_read::operators(&mut session, &narrowed_sql).await,
        tests::point_read::operators(&mut session, &unbound_sql).await,
    );
    let foreign_rows = tests::rows(
        &mut session,
        &format!(
            "SELECT block, extrinsic FROM extrinsics \
             WHERE block BETWEEN 4094 AND 4095 AND address.\"Id\" = '{foreign}'"
        ),
    )
    .await;
    assert_eq!(foreign_rows.num_rows(), 0);
}

#[derive(Encode, TypeInfo)]
enum SdkEvent {
    #[codec(index = 3)]
    System(SdkSystem),
    #[codec(index = 9)]
    TransactionPayment(Fee),
    #[codec(index = 10)]
    SubtensorModule(Alpha),
}

#[derive(Encode, TypeInfo)]
enum Fee {
    TransactionFeePaid { who: AccountId32, actual_fee: u64, tip: u64 },
}

#[derive(Encode, TypeInfo)]
enum Alpha {
    TransactionFeePaidWithAlpha { tao_amount: u64 },
}

#[derive(Encode, TypeInfo)]
enum SdkSystem {
    #[codec(index = 1)]
    ExtrinsicFailed { dispatch_error: SdkDispatch, dispatch_info: DispatchCost },
    #[codec(index = 0)]
    ExtrinsicSuccess { dispatch_info: DispatchCost },
}

#[derive(Encode, TypeInfo)]
struct DispatchCost {
    weight: Weight,
    pays_fee: Pays,
}

#[derive(Encode, TypeInfo)]
struct Weight {
    ref_time: u32,
    proof_size: u32,
}

#[derive(Encode, TypeInfo)]
enum Pays {
    Yes,
    No,
}

#[derive(Encode, TypeInfo)]
enum SdkDispatch {
    #[codec(index = 12)]
    Module(sp_runtime::ModuleError),
}

#[derive(Encode, TypeInfo)]
#[expect(dead_code, reason = "only the declared error enum shape is read")]
enum LedgerErrorV1 {
    #[codec(index = 9)]
    Denied,
    #[codec(index = 10)]
    Exceeded(u8),
    #[codec(index = 11)]
    Limit { code: u8, tag: [u8; 2] },
}

#[derive(Encode, TypeInfo)]
#[expect(dead_code, reason = "only the declared error enum shape is read")]
enum LedgerErrorV2 {
    #[codec(index = 9)]
    Frozen,
    #[codec(index = 12)]
    Denied,
}

struct AmbiguousLedgerError;

impl TypeInfo for AmbiguousLedgerError {
    type Identity = Self;

    fn type_info() -> scale_info::Type {
        scale_info::Type::builder()
            .path(scale_info::Path::new("AmbiguousLedgerError", "outcome"))
            .variant(
                scale_info::build::Variants::new()
                    .variant("First", |variant| variant.index(9))
                    .variant("Second", |variant| variant.index(9)),
            )
    }
}

fn sdk_error_metadata(error_ty: MetaType) -> v15::RuntimeMetadataV15 {
    sdk_error_metadata_with(error_ty, scale_info::meta_type::<()>(), Vec::new())
}

fn sdk_error_metadata_with(
    error_ty: MetaType,
    extra_ty: MetaType,
    signed_extensions: Vec<v15::SignedExtensionMetadata<scale_info::form::MetaForm>>,
) -> v15::RuntimeMetadataV15 {
    let mut ledger = pallet("Ledger", 7);
    ledger.calls = Some(v15::PalletCallMetadata { ty: scale_info::meta_type::<Ledger>() });
    ledger.error = Some(v15::PalletErrorMetadata { ty: error_ty });
    ledger.storage = Some(v15::PalletStorageMetadata {
        prefix: "Records",
        entries: vec![
            v15::StorageEntryMetadata {
                name: "Journal",
                modifier: v15::StorageEntryModifier::Default,
                ty: v15::StorageEntryType::Plain(scale_info::meta_type::<Vec<Record<SdkEvent>>>()),
                default: Vec::<u8>::new().encode(),
                docs: Vec::new(),
            },
            v15::StorageEntryMetadata {
                name: "LastError",
                modifier: v15::StorageEntryModifier::Optional,
                ty: v15::StorageEntryType::Plain(scale_info::meta_type::<sp_runtime::ModuleError>()),
                default: Vec::new(),
                docs: Vec::new(),
            },
        ],
    });
    let mut system = pallet("System", 3);
    system.event = Some(v15::PalletEventMetadata { ty: scale_info::meta_type::<SdkSystem>() });
    let mut fees = pallet("TransactionPayment", 9);
    fees.event = Some(v15::PalletEventMetadata { ty: scale_info::meta_type::<Fee>() });
    let mut alpha = pallet("SubtensorModule", 10);
    alpha.event = Some(v15::PalletEventMetadata { ty: scale_info::meta_type::<Alpha>() });
    v15::RuntimeMetadataV15::new(
        vec![ledger, system, fees, alpha],
        v15::ExtrinsicMetadata {
            version: 4,
            address_ty: scale_info::meta_type::<MultiAddress<AccountId32, u32>>(),
            call_ty: scale_info::meta_type::<Call>(),
            signature_ty: scale_info::meta_type::<[u8; 64]>(),
            extra_ty,
            signed_extensions,
        },
        scale_info::meta_type::<()>(),
        Vec::new(),
        v15::OuterEnums {
            call_enum_ty: scale_info::meta_type::<Call>(),
            event_enum_ty: scale_info::meta_type::<SdkEvent>(),
            error_enum_ty: scale_info::meta_type::<()>(),
        },
        v15::CustomMetadata { map: BTreeMap::new() },
    )
}

fn sdk_failed(index: u32, pallet: u8, error: [u8; 4]) -> (Phase, SdkEvent) {
    (
        Phase::ApplyExtrinsic(index),
        SdkEvent::System(SdkSystem::ExtrinsicFailed {
            dispatch_info: DispatchCost {
                weight: Weight { ref_time: 3, proof_size: 4 },
                pays_fee: Pays::No,
            },
            dispatch_error: SdkDispatch::Module(sp_runtime::ModuleError {
                index: pallet,
                error,
                message: None,
            }),
        }),
    )
}

fn census(blocks: u32) -> String {
    let range = format!("block BETWEEN 4094 AND {}", 4093 + blocks);
    format!("WITH outcomes AS (
    SELECT block, phase.ApplyExtrinsic AS extrinsic, true as ok, value.dispatch_info.weight.ref_time as ref, value.dispatch_info.weight.proof_size as proof, value.dispatch_info.pays_fee.tag as pays, cast(null as varchar) as err
    FROM events.System.ExtrinsicSuccess WHERE {range}
    UNION ALL
    SELECT block, phase.ApplyExtrinsic, false, value.dispatch_info.weight.ref_time, value.dispatch_info.weight.proof_size, value.dispatch_info.pays_fee.tag, coalesce(value.dispatch_error.Module.name,value.dispatch_error.tag)
    FROM events.System.ExtrinsicFailed WHERE {range}
), payments AS (
    SELECT block, phase.ApplyExtrinsic AS extrinsic, value.actual_fee AS fee, value.tip AS tip,value.who as payer
    FROM events.TransactionPayment.TransactionFeePaid WHERE {range}
), alpha as (
    SELECT block, phase.ApplyExtrinsic AS extrinsic, value.tao_amount as alpha_rao
    FROM events.SubtensorModule.TransactionFeePaidWithAlpha WHERE {range}
)
SELECT c.block,c.extrinsic,c.pallet,c.name,c.address is not null as signed, x.size as bytes,o.ok,o.ref,o.proof,o.pays,o.err,p.fee,p.tip,p.payer<>c.address.Id as other_payer,a.alpha_rao
FROM calls c join extrinsics x on c.block=x.block and c.extrinsic=x.extrinsic
left join outcomes o on c.block=o.block and c.extrinsic=o.extrinsic
left join payments p on c.block=p.block and c.extrinsic=p.extrinsic
left join alpha a on c.block=a.block and c.extrinsic=a.extrinsic
where c.{range} and x.{range} and c.call=0")
}

fn census_store<const N: usize>(
    calls: u32,
) -> (shukuzo_test_utils::directory::Scratch, Arc<shukuzo_store::Store>) {
    let code = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        sdk_error_metadata(scale_info::meta_type::<LedgerErrorV1>()).into(),
    );
    let journal = frame_decode::storage::encode_storage_key_prefix("Records", "Journal").to_vec();
    let mut states = vec![BTreeMap::from([(well_known_keys::CODE.to_vec(), code.clone())]); N];
    for (block, state) in states.iter_mut().enumerate().skip(1) {
        let mut events = vec![sdk_failed(1, 7, [9, 0, 0, 0])];
        for index in 0..calls {
            if index != 1 {
                let dispatch_info = DispatchCost {
                    weight: Weight { ref_time: 1, proof_size: 2 },
                    pays_fee: Pays::Yes,
                };
                events.push((
                    Phase::ApplyExtrinsic(index),
                    SdkEvent::System(SdkSystem::ExtrinsicSuccess { dispatch_info }),
                ));
            }
            let fee =
                Fee::TransactionFeePaid { who: AccountId32::new([3; 32]), actual_fee: 7, tip: 0 };
            events.push((Phase::ApplyExtrinsic(index), SdkEvent::TransactionPayment(fee)));
        }
        let alpha = Alpha::TransactionFeePaidWithAlpha { tao_amount: block as u64 };
        events.push((Phase::ApplyExtrinsic(0), SdkEvent::SubtensorModule(alpha)));
        let _ = state.insert(journal.clone(), records(events));
    }
    let bodies: [_; N] = core::array::from_fn(|block| {
        if block == 0 { Vec::new() } else { vec![signed_body(3); calls as usize] }
    });
    let (directory, store, _, _) = tests::bootstrapped(
        code,
        states,
        bodies,
        &tests::Setup { format: Some(42), snapshots: &[], close: false },
    );
    (directory, store)
}

#[tokio::test]
async fn projecting_union_outcomes_preserves_the_error_type() {
    let (_directory, store) = census_store::<3>(2);
    let mut session = tests::session(&store, 64 << 20).await.with_flight_options(None);
    let sql = census(1).replace("o.ref,o.proof,", "");
    let rows = tests::rows(&mut session, &format!("{sql} ORDER BY c.extrinsic")).await;
    let text =
        |name| rows.column_by_name(name).unwrap().as_string::<i32>().iter().collect::<Vec<_>>();
    assert_eq!(text("pays"), [Some("Yes"), Some("No")]);
    assert_eq!(text("err"), [None, Some("Denied")]);
}

#[tokio::test]
async fn census_joins_hold_memory_in_proportion_to_the_block_range() {
    let calls = 25;
    let (_directory, store) = census_store::<301>(calls);
    let head = Head::new(store);
    let held = async |blocks| {
        let session = head.session(None, 64 << 20).unwrap().unwrap();
        let mut batches = session.stream(&census(blocks), Vec::new()).await.unwrap();
        let peak = shukuzo_test_utils::allocations::peak(0);
        let mut rows = 0;
        while let Some(batch) = batches.try_next().await.unwrap() {
            rows += batch.num_rows();
        }
        assert_eq!(rows, (blocks * calls) as usize);
        peak.bytes()
    };
    // Compare the same warm pages across all three reads.
    let _ = held(300).await;
    let peaks = [held(100).await, held(200).await, held(300).await];
    let [first, middle, last] = peaks;
    assert!(
        first < middle && middle < last && (27 * first..=33 * first).contains(&(10 * last)),
        "{peaks:?}"
    );
}

#[tokio::test]
async fn module_error_resolves_unit_payload_and_index_move_at_each_block() {
    let journal = frame_decode::storage::encode_storage_key_prefix("Records", "Journal").to_vec();
    let last_error =
        frame_decode::storage::encode_storage_key_prefix("Records", "LastError").to_vec();
    let v1 = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        sdk_error_metadata(scale_info::meta_type::<LedgerErrorV1>()).into(),
    );
    let v2 = shukuzo_test_support::runtime::metadata_code(
        2,
        1,
        sdk_error_metadata(scale_info::meta_type::<LedgerErrorV2>()).into(),
    );
    let denied = sp_runtime::ModuleError { index: 7, error: [9, 0, 0, 0], message: None }.encode();
    let events_v1 = records(vec![
        sdk_failed(0, 7, [9, 0, 0, 0]),
        sdk_failed(1, 7, [10, 42, 0, 0]),
        sdk_failed(2, 7, [11, 5, 0x0A, 0xBC]),
    ]);
    let events_v2 = records(vec![sdk_failed(0, 7, [9, 0, 0, 0])]);
    let s0 = BTreeMap::from([(well_known_keys::CODE.to_vec(), v1.clone())]);
    let s1 = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), v2.clone()),
        (journal.clone(), events_v1),
        (last_error.clone(), denied.clone()),
    ]);
    let s2 = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), v2),
        (journal, events_v2),
        (last_error, denied),
    ]);
    let (_directory, store, _, _) = tests::imported(
        vec![s0, s1, s2],
        [Vec::new(), vec![body(), body(), body()], vec![body()]],
        Some(42),
        &[],
        false,
    );
    let mut session = tests::session(&store, 64 << 20).await;
    let rows = tests::rows(
        &mut session,
        r#"SELECT block, event,
                  failed.dispatch_error."Module".pallet AS err_pallet,
                  failed.dispatch_error."Module".name AS err_name,
                  failed.dispatch_error."Module".value AS err_value
           FROM (SELECT block, event,
                        value AS failed
                 FROM events.System.ExtrinsicFailed WHERE block BETWEEN 4094 AND 4095)
           ORDER BY block, event"#,
    )
    .await;
    assert_eq!(rows.num_rows(), 4);
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[4094, 4094, 4094, 4095]);
    assert_eq!(
        rows.column(2).as_string::<i32>().iter().collect::<Vec<_>>(),
        [Some("Ledger"), Some("Ledger"), Some("Ledger"), Some("Ledger")]
    );
    assert_eq!(
        rows.column(3).as_string::<i32>().iter().collect::<Vec<_>>(),
        [Some("Denied"), Some("Exceeded"), Some("Limit"), Some("Frozen")]
    );
    assert_eq!(
        rows.column(4).as_string::<i32>().iter().collect::<Vec<_>>(),
        [None, Some("42"), Some("{code: 5, tag: 0x0abc}"), None]
    );
    for col in 2..=4 {
        assert_eq!(rows.schema().field(col).data_type(), &DataType::Utf8);
        assert!(rows.schema().field(col).metadata().is_empty());
    }

    let names_only = tests::rows(
        &mut session,
        "SELECT block, event,
                  value['dispatch_error']['Module']['name'] AS err_name
           FROM events.System.ExtrinsicFailed WHERE block BETWEEN 4094 AND 4095 ORDER BY block, event",
    )
    .await;
    assert_eq!(
        names_only.column(2).as_string::<i32>().iter().collect::<Vec<_>>(),
        [Some("Denied"), Some("Exceeded"), Some("Limit"), Some("Frozen")]
    );

    let storage_changes = tests::rows(
        &mut session,
        "SELECT block, value.pallet, value.name, value.value \
         FROM changes.Ledger.LastError WHERE block BETWEEN 4094 AND 4095 ORDER BY block",
    )
    .await;
    assert_eq!(storage_changes.num_rows(), 1);
    assert_eq!(storage_changes.column(0).as_primitive::<UInt32Type>().values(), &[4094]);
    assert_eq!(storage_changes.column(1).as_string::<i32>().value(0), "Ledger");
    assert_eq!(storage_changes.column(2).as_string::<i32>().value(0), "Denied");
    assert!(storage_changes.column(3).is_null(0));

    for (block, expected) in [(4094, "Denied"), (4095, "Frozen")] {
        let point = tests::rows(
            &mut session,
            &format!(
                "SELECT value.pallet, value.name, value.value \
                 FROM \"Ledger\".\"LastError\" VERSION AS OF {block}"
            ),
        )
        .await;
        assert_eq!(point.num_rows(), 1, "block {block}");
        assert_eq!(point.column(0).as_string::<i32>().value(0), "Ledger");
        assert_eq!(point.column(1).as_string::<i32>().value(0), expected);
        assert!(point.column(2).is_null(0));
    }
}

async fn module_error_query_error(session: Session) -> String {
    tokio::task::spawn_blocking(move || {
        match session.execute(
            "SELECT value['dispatch_error']['Module']
               FROM events.System.ExtrinsicFailed WHERE block = 4094",
            Vec::new(),
        ) {
            Ok(mut rows) => rows.next().unwrap().unwrap_err().to_string(),
            Err(error) => shukuzo_core::error::report(&error),
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn module_error_refuses_unknown_ambiguous_unread_and_nonzero_padding_with_block() {
    let journal = frame_decode::storage::encode_storage_key_prefix("Records", "Journal").to_vec();

    // 1. Unknown pair [7, 99] at block 4094.
    let v1 = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        sdk_error_metadata(scale_info::meta_type::<LedgerErrorV1>()).into(),
    );
    let s0 = BTreeMap::from([(well_known_keys::CODE.to_vec(), v1.clone())]);
    let s1 = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), v1.clone()),
        (journal.clone(), records(vec![sdk_failed(0, 7, [99, 0, 0, 0])])),
    ]);
    let (_d1, store1, _, _) = tests::imported(
        vec![s0.clone(), s1, s0.clone()],
        [Vec::new(), vec![body()], Vec::new()],
        Some(42),
        &[],
        false,
    );
    let session1 = tests::session(&store1, 64 << 20).await;
    let err1 = module_error_query_error(session1).await;
    assert!(err1.contains("4094") && err1.contains("7") && err1.contains("99"), "{err1}");

    // 2. Non-zero trailing padding on unit arm [7, 9, 1, 0, 0] at block 4094.
    let s_pad = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), v1.clone()),
        (journal.clone(), records(vec![sdk_failed(0, 7, [9, 1, 0, 0])])),
    ]);
    let (_d2, store2, _, _) = tests::imported(
        vec![s0.clone(), s_pad, s0],
        [Vec::new(), vec![body()], Vec::new()],
        Some(42),
        &[],
        false,
    );
    let session2 = tests::session(&store2, 64 << 20).await;
    let err2 = module_error_query_error(session2).await;
    assert!(err2.contains("4094"), "{err2}");

    // 3. Ambiguous pair [7, 9] declared twice at block 4094.
    let ambig = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        sdk_error_metadata(scale_info::meta_type::<AmbiguousLedgerError>()).into(),
    );
    let sa0 = BTreeMap::from([(well_known_keys::CODE.to_vec(), ambig.clone())]);
    let sa1 = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), ambig),
        (journal.clone(), records(vec![sdk_failed(0, 7, [9, 0, 0, 0])])),
    ]);
    let (_d3, store3, _, _) = tests::imported(
        vec![sa0.clone(), sa1, sa0],
        [Vec::new(), vec![body()], Vec::new()],
        Some(42),
        &[],
        false,
    );
    let session3 = tests::session(&store3, 64 << 20).await;
    let err3 = module_error_query_error(session3).await;
    assert!(err3.contains("4094"), "{err3}");

    // 4. Unread error declaration (missing registry id 9999) at block 4094.
    let mut bad_meta = sdk_error_metadata(scale_info::meta_type::<LedgerErrorV1>());
    bad_meta.pallets[0].error = Some(v15::PalletErrorMetadata { ty: 9999.into() });
    let unread = shukuzo_test_support::runtime::metadata_code(1, 1, bad_meta.into());
    let su0 = BTreeMap::from([(well_known_keys::CODE.to_vec(), unread.clone())]);
    let su1 = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), unread),
        (journal, records(vec![sdk_failed(0, 7, [9, 0, 0, 0])])),
    ]);
    let (_d4, store4, _, _) = tests::imported(
        vec![su0.clone(), su1, su0],
        [Vec::new(), vec![body()], Vec::new()],
        Some(42),
        &[],
        false,
    );
    let session4 = tests::session(&store4, 64 << 20).await;
    let err4 = module_error_query_error(session4).await;
    assert!(err4.contains("4094"), "{err4}");
}

#[tokio::test]
async fn extrinsic_extension_module_error_resolves_at_row_block() {
    let metadata = sdk_error_metadata_with(
        scale_info::meta_type::<LedgerErrorV1>(),
        scale_info::meta_type::<sp_runtime::ModuleError>(),
        vec![v15::SignedExtensionMetadata {
            identifier: "CheckError",
            ty: scale_info::meta_type::<sp_runtime::ModuleError>(),
            additional_signed: scale_info::meta_type::<()>(),
        }],
    );
    let v1 = shukuzo_test_support::runtime::metadata_code(1, 1, metadata.into());
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), v1)]);
    let mut inner = vec![0x84_u8];
    inner.extend(MultiAddress::<AccountId32, u32>::Id(AccountId32::new([7; 32])).encode());
    inner.extend_from_slice(&[9_u8; 64]);
    inner.extend_from_slice(
        &sp_runtime::ModuleError { index: 7, error: [9, 0, 0, 0], message: None }.encode(),
    );
    inner.extend_from_slice(&Call::Ledger(Ledger::Empty).encode());
    let signed = OpaqueExtrinsic::from_bytes(&inner.encode()).unwrap();
    let (_directory, store, _, _) = tests::imported(
        vec![state.clone(), state.clone(), state],
        [Vec::new(), vec![signed], Vec::new()],
        Some(42),
        &[],
        false,
    );
    let mut session = tests::session(&store, 64 << 20).await;
    let rows = tests::rows(
        &mut session,
        "SELECT extensions.\"0\".\"CheckError\".pallet, extensions.\"0\".\"CheckError\".name \
         FROM extrinsics WHERE block = 4094",
    )
    .await;
    assert_eq!(rows.num_rows(), 1);
    assert_eq!(rows.column(0).as_string::<i32>().value(0), "Ledger");
    assert_eq!(rows.column(1).as_string::<i32>().value(0), "Denied");
    let whole =
        tests::rows(&mut session, "SELECT extensions FROM extrinsics WHERE block = 4094").await;
    assert_eq!(whole.num_rows(), 1);
}
