use super::{Call, Ledger, Phase};
use crate::history::tests;
use crate::session::{Head, Session};
use arrow::array::{Array as _, AsArray as _, RecordBatch};
use arrow::datatypes::{DataType, Decimal256Type, Schema, UInt32Type, i256};
use datafusion::common::ParamValues;
use datafusion::dataframe::DataFrame;
use frame_metadata::{RuntimeMetadataPrefixed, v15};
use futures::TryStreamExt as _;
use parity_scale_codec::{Compact, Encode};
use scale_info::{MetaType, TypeDef, TypeDefPrimitive, TypeInfo, meta_type};
use shukuzo_core::merkle::Entry;
use shukuzo_store::file::{Kind, Storage};
use shukuzo_store::pruning::Pruning;
use shukuzo_test_support::runtime::metadata_code;
use sp_core::crypto::{AccountId32, Ss58Codec as _};
use sp_runtime::generic::Preamble;
use sp_runtime::{MultiAddress, OpaqueExtrinsic};
use sp_storage::well_known_keys::CODE;
use std::collections::BTreeMap;
use std::sync::Arc;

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
    metadata_code(1, 1, metadata::<E>(payment, record).into())
}

fn metadata<E: TypeInfo + 'static>(
    payment: Option<MetaType>,
    record: bool,
) -> v15::RuntimeMetadataV15 {
    declaration_with::<E>(payment, record, meta_type::<AccountId32>(), Vec::new())
}

fn declaration_with<E: TypeInfo + 'static>(
    payment: Option<MetaType>,
    record: bool,
    address_ty: MetaType,
    mut entries: Vec<v15::StorageEntryMetadata>,
) -> v15::RuntimeMetadataV15 {
    let mut ledger = pallet("Ledger", 7);
    ledger.calls = Some(v15::PalletCallMetadata { ty: meta_type::<Ledger>() });
    ledger.error = Some(v15::PalletErrorMetadata { ty: meta_type::<LedgerError>() });
    if record {
        entries.push(v15::StorageEntryMetadata {
            name: "Journal",
            modifier: v15::StorageEntryModifier::Default,
            ty: v15::StorageEntryType::Plain(meta_type::<Vec<Record<E>>>()),
            default: Vec::<u8>::new().encode(),
            docs: Vec::new(),
        });
    }
    if !entries.is_empty() {
        ledger.storage = Some(v15::PalletStorageMetadata { prefix: "Records", entries });
    }
    let mut system = pallet("System", 3);
    system.event = Some(v15::PalletEventMetadata { ty: meta_type::<System>() });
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
    let parent = BTreeMap::from([(CODE.to_vec(), runtime)]);
    let mut written = parent.clone();
    if let Some(events) = events {
        let _ = written.insert(key, events);
    }
    let states = vec![parent, written.clone(), written];
    let (_directory, store, _, _) =
        tests::imported(states, [Vec::new(), vec![body(); count], Vec::new()], None, &[], false);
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
    let parameters = ParamValues::List(Vec::new());
    let error = match session.prepare(sql, parameters, false).await {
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
    for address in [meta_type::<[AccountId32; 2]>(), meta_type::<Vec<AccountId32>>()] {
        let declared = declaration_with::<Event>(None, true, address, Vec::new());
        let original = RuntimeMetadataPrefixed::from(declared);
        let metadata = shukuzo_store::runtime::Metadata::try_new(&original.encode()).unwrap();
        let outcomes = metadata.resolution().as_ref().unwrap();
        assert_eq!(
            outcomes.address,
            Ok(shukuzo_core::schema::declaration::Address::Several(vec!["address[]".into()]))
        );
        assert_eq!(outcomes.signer(), None);
        let (_directory, session) = open(metadata_code(1, 1, original), None, 1).await;
        refusal(
            &session,
            "SELECT signed_account FROM extrinsics WHERE block = 4094",
            &["signed_account over blocks 4093 to 4095: the address the runtime of these blocks (spec 1) declares holds a list of sp_core::crypto::AccountId32 values at address[]. Select address instead."],
        )
        .await;
    }
}

#[tokio::test]
async fn only_signed_account_requires_one_declared_account_in_the_address() {
    let none = declaration_with::<Event>(None, true, meta_type::<[u8; 20]>(), Vec::new());
    let several = declaration_with::<Event>(None, true, meta_type::<Address>(), Vec::new());
    let mut twin = several.clone();
    let types = &mut twin.types.types;
    let mut account = types
        .iter()
        .find(|ty| ty.ty.path == shukuzo_core::schema::declaration::account_path())
        .unwrap()
        .clone();
    account.id = u32::try_from(types.len()).unwrap();
    types.push(account);
    let ambiguous = "sp_core::crypto::AccountId32 at 2 places, address.Id and address.Raw. Select address.Id or address.Raw.";
    for (declared, detail) in [
        (none, "no sp_core::crypto::AccountId32. Select address instead."),
        (several, ambiguous),
        (twin, ambiguous),
    ] {
        let (_directory, mut session) = open(metadata_code(1, 1, declared.into()), None, 1).await;
        let error = session
            .prepare(
                "SELECT signed_account FROM extrinsics WHERE block = 4094",
                ParamValues::List(Vec::new()),
                false,
            )
            .await
            .map(|(plan, _)| plan)
            .unwrap_err();
        assert_eq!(
            crate::error::wording(&error).to_string(),
            format!(
                "signed_account over blocks 4093 to 4095: the address the runtime of these blocks (spec 1) declares holds {detail}"
            )
        );
        let rows =
            tests::rows(&mut session, "SELECT address FROM extrinsics WHERE block = 4094").await;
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
        let bad = BTreeMap::from([(CODE.to_vec(), metadata_code(7, 1, metadata))]);
        let good = BTreeMap::from([(CODE.to_vec(), tests::code(Vec::new()))]);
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
                ("SELECT index FROM extrinsics WHERE block = 4094", 0),
                ("SELECT number FROM blocks WHERE number = 4094", 4094),
            ] {
                let rows = tests::rows(&mut session, query).await;
                assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[expected]);
            }
            let reason = match count {
                0 => "no type wrapping every pallet's calls.",
                2 => "2 types wrapping every pallet's calls.",
                _ => unreachable!(),
            };
            for query in [
                "SELECT call FROM extrinsics WHERE block = 4094",
                "SELECT signed_account FROM extrinsics WHERE block = 4094",
            ] {
                let message = format!(
                    "extrinsics over blocks 4093 to {last}: the runtime of these blocks (spec 7) declares {reason}"
                );
                refusal(&session, query, &[&message]).await;
            }
        }
    }
}

#[tokio::test]
async fn variant_refuses_only_the_selected_family() {
    for call in [false, true] {
        let mut native = metadata::<Event>(None, true);
        if call {
            native.pallets[0].calls.as_mut().unwrap().ty = u32::MAX.into();
        } else {
            native.pallets[0].event = Some(v15::PalletEventMetadata { ty: u32::MAX.into() });
        }
        let runtime = metadata_code(1, 1, native.into());
        let (_directory, mut session) = open(runtime, Some(records(vec![passed(0)])), 1).await;
        let sql = "SELECT variant(call, 'Ledger', 'Empty') FROM extrinsics WHERE block = 4094";
        if call {
            refusal(&session,sql,&["variant(call, 'Ledger', 'Empty') over blocks 4093 to 4095: the runtime of these blocks (spec 1) declares a variant this node does not read (Ledger: metadata type 4294967295 does not exist)."]).await;
        } else {
            assert_eq!(tests::rows(&mut session, sql).await.num_rows(), 1);
        }
    }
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
        BTreeMap::from([(CODE.to_vec(), metadata_code(spec, 1, native.clone().into()))])
    });
    let (_directory, store, _, _) =
        tests::imported(Vec::from(states), Default::default(), None, &[], false);
    let session = tests::session(&store, 64 << 20).await;
    let error = session
        .prepare(
            r#"SELECT * FROM "Ledger"."Invalid" WHERE block = 4095"#,
            ParamValues::List(Vec::new()),
            false,
        )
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
    let runtime = metadata_code(1, 1, declared.into());
    let (_directory, mut session) = open(runtime, Some(records(vec![passed(0)])), 1).await;
    let rows =
        tests::rows(&mut session, r#"SELECT block FROM "Ledger"."Journal" WHERE block = 4094"#)
            .await;
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[4094]);
    let error = session
        .prepare(
            r#"SELECT * FROM "Ledger"."Invalid" WHERE block = 4094"#,
            ParamValues::List(Vec::new()),
            false,
        )
        .await
        .map(|(plan, _)| plan)
        .unwrap_err();
    assert_eq!(
        crate::error::wording(&error).to_string(),
        "Ledger.Invalid over blocks 4093 to 4095: the runtime of these blocks (spec 1) declares a storage entry this node does not read (runtime metadata does not describe its storage: Cannot find type ID 4294967295 for Ledger.Invalid)."
    );
    refusal(
        &session,
        "SELECT * FROM index('sp_core::crypto::AccountId32', X'00', 4094, 4094)",
        &[
            "cannot determine index sources over blocks 4093 to 4094",
            "Cannot find type ID 4294967295 for Ledger.Invalid",
        ],
    )
    .await;
}

#[tokio::test]
async fn columns_match_application_phase_and_preserve_the_typed_error() {
    let denied = LedgerError::Denied.encode()[0];
    let data = records(vec![
        failed(2, Dispatch::BadOrigin),
        fee(1, u128::MAX, u128::MAX),
        (Phase::Initialization, Event::System(System::ExtrinsicSuccess)),
        passed(0),
        failed(1, Dispatch::Module(ModuleError { index: 7, error: [denied, 1, 2, 3] })),
        failed(3, Dispatch::Module(ModuleError { index: 44, error: [9, 0, 0, 0] })),
        failed(4, Dispatch::Module(ModuleError { index: 7, error: [42, 0, 0, 0] })),
    ]);
    let (_directory, mut session) =
        open(declaration::<Event>(Some(meta_type::<Payment>()), true), Some(data), 5).await;
    let wildcard =
        tests::rows(&mut session, "SELECT * FROM extrinsics WHERE block = 4094 ORDER BY index")
            .await;
    let success = wildcard.column_by_name("success").unwrap().as_boolean();
    assert_eq!(
        success.iter().collect::<Vec<_>>(),
        [Some(true), Some(false), Some(false), Some(false), Some(false)]
    );
    let error = wildcard.column_by_name("error").unwrap().as_struct();
    assert!(error.is_null(0));
    let rows = tests::rows(&mut session, "SELECT error.pallet AS pallet, error.name AS name, error.value.tag AS tag, error.value.variants.\"Module\"._0.error AS encoded, fee, tip FROM extrinsics WHERE block = 4094 ORDER BY index").await;
    let pallet = rows.column(0).as_string_view();
    let name = rows.column(1).as_string_view();
    assert_eq!(
        pallet.iter().collect::<Vec<_>>(),
        [None, Some("Ledger"), None, None, Some("Ledger")]
    );
    assert_eq!(
        name.iter().collect::<Vec<_>>(),
        [None, Some("Denied"), Some("BadOrigin"), None, None]
    );
    assert_eq!(
        rows.column(2).as_string_view().iter().collect::<Vec<_>>(),
        [None, Some("Module"), Some("BadOrigin"), Some("Module"), Some("Module")]
    );
    assert_eq!(rows.column(3).as_fixed_size_binary().value(1), [9, 1, 2, 3]);
    let aliased = tests::rows(
        &mut session,
        "SELECT e.amount FROM extrinsics AS e(height, instant, ordinal, pre, addr, sig, c, ext, signer, passed, fault, amount, gratuity) WHERE e.height = 4094 ORDER BY e.ordinal",
    ).await;
    let max = i256::from_parts(u128::MAX, 0);
    assert_eq!(aliased.column(0).as_primitive::<Decimal256Type>().value(1), max);
    for column in [4, 5] {
        let value = rows.column(column).as_primitive::<Decimal256Type>();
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
    let parent = BTreeMap::from([(CODE.to_vec(), metadata_code(1, 1, old.into()))]);
    let replacement = metadata_code(2, 1, new.into());
    let changed = BTreeMap::from([(CODE.to_vec(), replacement.clone()), (key.clone(), wide)]);
    let later = BTreeMap::from([(CODE.to_vec(), replacement), (key, narrow)]);
    let (_directory, store, _, _) = tests::imported(
        vec![parent, changed, later],
        [Vec::new(), vec![body()], vec![body()]],
        None,
        &[],
        false,
    );
    let mut session = tests::session(&store, 64 << 20).await;
    let labels = tests::rows(
        &mut session,
        "SELECT error.name FROM extrinsics WHERE block BETWEEN 4094 AND 4095 ORDER BY block",
    )
    .await;
    assert_eq!(
        labels.column(0).as_string_view().iter().collect::<Vec<_>>(),
        [Some("Denied"), Some("Denied"),]
    );
    let exact = tests::rows(
        &mut session,
        r#"SELECT error.value.variants."Module"._0.error FROM extrinsics WHERE block = 4095"#,
    )
    .await;
    assert_eq!(exact.column(0).as_primitive::<arrow::datatypes::UInt8Type>().value(0), 9);
    refusal(
        &session,
        r#"SELECT error.value.variants."Module"._0.error FROM extrinsics WHERE block BETWEEN 4094 AND 4095"#,
        &["error.value", "4095", "spec 1", "spec 2"],
    ).await;
}

#[tokio::test]
async fn status_and_fee_each_validate_their_own_events() {
    let data = records(vec![passed(0), passed(0), fee(0, 7, 0)]);
    let (_directory, mut session) =
        open(declaration::<Event>(Some(meta_type::<Payment>()), true), Some(data), 1).await;
    let row = tests::rows(&mut session, "SELECT fee FROM extrinsics WHERE block = 4094").await;
    assert_eq!(row.column(0).as_primitive::<Decimal256Type>().value(0), i256::from(7_i32));
    refusal(
        &session,
        "SELECT success FROM extrinsics WHERE block = 4094",
        &["4094", "index 0", "outcome"],
    )
    .await;
    let data = records(vec![passed(0), fee(0, 7, 0), fee(0, 8, 1)]);
    let (_directory, mut session) =
        open(declaration::<Event>(Some(meta_type::<Payment>()), true), Some(data), 1).await;
    let row = tests::rows(&mut session, "SELECT success FROM extrinsics WHERE block = 4094").await;
    assert!(row.column(0).as_boolean().value(0));
    refusal(
        &session,
        "SELECT tip FROM extrinsics WHERE block = 4094",
        &["4094", "index 0", "TransactionFeePaid"],
    )
    .await;
    let data =
        records(vec![(Phase::ApplyExtrinsic(0), WithoutFees::System(System::ExtrinsicSuccess))]);
    let (_directory, mut session) =
        open(declaration::<WithoutFees>(None, true), Some(data), 2).await;
    let rows =
        tests::rows(&mut session, "SELECT fee, tip FROM extrinsics WHERE block = 4094").await;
    assert_eq!(rows.num_rows(), 2);
    assert!(rows.columns().iter().all(|column| column.null_count() == 2));
    refusal(
        &session,
        "SELECT error FROM extrinsics WHERE block = 4094",
        &["4094", "index 1", "outcome"],
    )
    .await;
}

#[tokio::test]
async fn bodies_need_no_event_record() {
    let (_directory, mut session) =
        open(declaration::<Event>(Some(meta_type::<Payment>()), false), None, 1).await;
    for sql in [
        "SELECT block, index FROM extrinsics WHERE block = 4094",
        "SELECT call.name FROM extrinsics WHERE block = 4094",
        "SELECT fee.index FROM extrinsics AS fee WHERE fee.block = 4094",
        "SELECT e.index FROM (extrinsics AS e CROSS JOIN (SELECT 1 AS fee) f) WHERE e.block = 4094 ORDER BY e.index",
        "SELECT e.fee FROM extrinsics AS e(height, instant, fee, pre, addr, sig, c, ext, signer) WHERE e.height = 4094",
        "SELECT e.ordinal FROM extrinsics AS e(height, instant, ordinal, pre, addr, sig, c, ext, signer, passed, fault, amount, gratuity) WHERE e.height = 4094",
    ] {
        assert_eq!(tests::rows(&mut session, sql).await.num_rows(), 1);
    }
}

#[derive(Encode, TypeInfo)]
enum IncompleteFee {
    #[codec(index = 6)]
    TransactionFeePaid { actual_fee: u64 },
}

#[derive(Encode, TypeInfo)]
enum IncompletePayment {
    #[codec(index = 3)]
    System(System),
    #[codec(index = 9)]
    TransactionPayment(IncompleteFee),
}

#[tokio::test]
async fn declared_fee_without_tip_refuses_only_fee_projection() {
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
        declaration::<IncompletePayment>(Some(meta_type::<IncompleteFee>()), true),
        Some(data),
        1,
    )
    .await;
    let rows = tests::rows(&mut session, "SELECT success FROM extrinsics WHERE block = 4094").await;
    assert!(rows.column(0).as_boolean().value(0));
    refusal(
        &session,
        "SELECT fee FROM extrinsics WHERE block = 4094",
        &["4094", "TransactionFeePaid", "tip"],
    )
    .await;
}

#[tokio::test]
async fn outcomes_and_events_refuse_an_unwrapped_event() {
    let mut metadata = metadata::<Event>(Some(meta_type::<Payment>()), true);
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
    let (_directory, session) =
        open(metadata_code(1, 1, RuntimeMetadataPrefixed::from(metadata)), Some(data), 1).await;
    for sql in [
        "SELECT success FROM extrinsics WHERE block = 4094",
        "SELECT event FROM events WHERE block = 4094",
    ] {
        refusal(&session, sql, &["event 1 at block 4094"]).await;
    }
    let mut data = records(vec![passed(0), fee(0, u128::MAX, 5)]);
    data.truncate(data.len() - 8);
    let (_directory, mut session) =
        open(declaration::<Event>(Some(meta_type::<Payment>()), true), Some(data), 1).await;
    let rows =
        tests::rows(&mut session, "SELECT block, index FROM extrinsics WHERE block = 4094").await;
    assert_eq!(rows.num_rows(), 1);
    refusal(&session, "SELECT fee FROM extrinsics WHERE block = 4094", &["4094", "event"]).await;
}

#[test]
fn reservations_share_the_stream_ledger() {
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};

    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64));
    let output = Arc::new(MemoryConsumer::new("extrinsic outcomes").register(&pool));
    let (mut body, mut outcomes) = crate::history::outcome_output(&output).unwrap();
    body.grow(16).unwrap();
    outcomes.grow(24).unwrap();
    assert_eq!(output.size(), 40);
    body.grow(8).unwrap();
    outcomes.shrink(4);
    assert_eq!(output.size(), 44);
    assert!(outcomes.grow(50).is_err());
    assert_eq!(output.size(), 44);

    let held = body.split(24);
    drop(body);
    drop(outcomes);
    assert_eq!(pool.reserved(), 24);
    drop(held);
    assert_eq!(pool.reserved(), 0);
}

/// Rows and bytes bound a batch: two blocks' extrinsics share one, whether their bodies are open
/// or closed and whatever is selected of them. Each block's events are read once, and the rows are
/// those of one-row batches.
#[tokio::test]
async fn a_batch_joins_the_outcomes_of_its_blocks() {
    let key = Vec::from(frame_decode::storage::encode_storage_key_prefix("Records", "Journal"));
    let parent = BTreeMap::from([(Vec::from(CODE), signer_runtime(1, &["First"]))]);
    let mut first = parent.clone();
    let events = vec![passed(0), fee(0, 5, 1), failed(1, Dispatch::BadOrigin), passed(2)];
    let _ = first.insert(key.clone(), records(events));
    let mut second = parent.clone();
    let _ = second.insert(key, records(vec![passed(0), passed(1), fee(1, 9, 0)]));
    for close in [false, true] {
        let (_directory, store, _, _) = tests::imported(
            vec![parent.clone(), first.clone(), second.clone()],
            [
                Vec::new(),
                vec![signed_body(3), signed_body(4), signed_body(5)],
                vec![signed_body(6), signed_body(7)],
            ],
            None,
            &[],
            close,
        );
        let mut session = tests::session(&store, 64 << 20).await;
        let mut single = tests::session(&store, 64 << 20).await;
        let config = single.state().config().clone().with_batch_size(1);
        *single.state_mut() =
            datafusion::execution::SessionStateBuilder::new_from_existing(single.state().clone())
                .with_config(config)
                .build();
        for columns in [
            "index, success, fee",
            "index, signed_account, success, fee, tip",
            "index, signed_account",
            "index",
        ] {
            let sql = format!(
                "SELECT block, {columns} FROM extrinsics WHERE block BETWEEN 4094 AND 4095"
            );
            let batches = tests::session(&store, 64 << 20)
                .await
                .stream(&sql, ParamValues::List(Vec::new()))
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
        for (sql, expected) in [
            ("EXPLAIN ANALYZE SELECT block, index FROM extrinsics WHERE block = 4094", 0.0),
            ("EXPLAIN ANALYZE SELECT fee FROM extrinsics WHERE block = 4094", 1.0),
        ] {
            let rows = tests::rows(&mut single, sql).await;
            let reads = tests::point_read::counters(&rows, "event_blocks_read");
            assert_eq!(reads.into_iter().sum::<f64>(), expected, "{sql}");
        }
        let pool = Arc::clone(&single.state().runtime_env().memory_pool);
        let mut stream = single
            .stream(
                "SELECT block, index, success, fee FROM extrinsics WHERE block = 4094",
                ParamValues::List(Vec::new()),
            )
            .await
            .unwrap();
        let first = stream.try_next().await.unwrap().unwrap();
        drop(stream);
        assert!(first.num_rows() > 0);
        assert!(pool.reserved() > 0);
        drop(first);

        assert_eq!(pool.reserved(), 0);
        let plan = tests::rows(
            &mut session,
            "EXPLAIN ANALYZE SELECT success FROM extrinsics WHERE block BETWEEN 4094 AND 4095",
        )
        .await;
        let reads = tests::point_read::counters(&plan, "event_blocks_read");
        assert_eq!(reads.into_iter().sum::<f64>(), 2.0_f64, "{close}");
    }
}

/// The bodies of blocks 4093 and 4095 are empty. A read of outcomes drops their markers itself,
/// without the filter the `extrinsics` view adds above it.
#[tokio::test]
async fn a_read_drops_the_markers_of_empty_bodies() {
    let data = records(vec![passed(0), passed(1)]);
    let (_directory, session) =
        open(declaration::<Event>(Some(meta_type::<Payment>()), true), Some(data), 2).await;
    let events = session.tables().code.as_ref().unwrap().facts.outcomes().event().unwrap();
    let statement = tests::statement(&session, [Entry::Extrinsics, events]);
    let request = crate::outcome::Requested::read(&crate::arguments::Columns::default()).unwrap();
    let outcomes = crate::outcome::Plan::new(&statement, 4093..=4095, &request).unwrap();
    let relation = crate::history::Relation::Outcomes { aligned: None, plan: Arc::new(outcomes) };
    let (_, plan) = crate::history::read(
        &statement,
        &Entry::Extrinsics,
        4093..=4095,
        4093,
        &relation,
        None,
        Vec::new(),
    )
    .unwrap();
    let batches = DataFrame::new(session.state().clone(), plan).collect().await.unwrap();
    let rows = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
    let blocks = rows.column_by_name("block").unwrap().as_primitive::<UInt32Type>();
    assert_eq!(blocks.values(), &[4094, 4094]);
    let indexes = rows.column_by_name("index").unwrap().as_primitive::<UInt32Type>();
    assert_eq!(indexes.iter().collect::<Vec<_>>(), [Some(0), Some(1)]);
}

#[tokio::test]
async fn discovery_uses_the_same_outcome_schema_as_the_session_block() {
    use arrow_flight::decode::FlightRecordBatchStream;
    use arrow_flight::flight_service_server::FlightService as _;
    use arrow_flight::sql::{CommandGetTables, CommandStatementQuery, ProstMessageExt as _};
    use arrow_flight::{FlightDescriptor, SchemaResult};
    use prost::Message as _;

    let (_directory, mut session) =
        open(declaration::<Event>(Some(meta_type::<Payment>()), true), Some(vec![4]), 1).await;
    let store = Arc::clone(&session.tables().store);
    let names = tests::rows(
        &mut session,
        "SELECT column_name, is_nullable, data_type FROM information_schema.columns          WHERE table_schema = 'public' AND table_name LIKE 'extrin_ics' AND ordinal_position >= 9          ORDER BY ordinal_position",
    ).await;
    let connection = Arc::new(crate::flight::Connection::new(16 << 20));
    let server = crate::flight::Server::new(Arc::new(Head::new(store)), 64 << 20, None);
    let request = CommandStatementQuery {
        query: String::from("SELECT * FROM extrinsics WHERE block = 4095"),
        transaction_id: None,
    };
    let mut descriptor =
        tonic::Request::new(FlightDescriptor::new_cmd(request.as_any().encode_to_vec()));
    let _ = descriptor.extensions_mut().insert(Arc::clone(&connection));
    let described =
        Schema::try_from(server.get_schema(descriptor).await.unwrap().into_inner()).unwrap();
    let request = CommandGetTables {
        db_schema_filter_pattern: Some(String::from("public")),
        table_name_filter_pattern: Some(String::from("extrin_ics")),
        include_schema: true,
        ..Default::default()
    };
    let mut descriptor =
        tonic::Request::new(FlightDescriptor::new_cmd(request.as_any().encode_to_vec()));
    let _ = descriptor.extensions_mut().insert(Arc::clone(&connection));
    let mut reply = server.get_flight_info(descriptor).await.unwrap().into_inner();
    let mut ticket = tonic::Request::new(reply.endpoint.remove(0).ticket.unwrap());
    let _ = ticket.extensions_mut().insert(connection);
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
    let expected = &described.fields()[9..];
    assert_eq!(
        (
            names.column(0).as_string::<i32>().iter().flatten().collect::<Vec<_>>(),
            discovered.fields().len()
        ),
        (vec!["success", "error", "fee", "tip"], described.fields().len())
    );
    assert_eq!(&discovered.fields()[9..], expected);
    assert_eq!(
        names.column(1).as_string::<i32>().iter().flatten().collect::<Vec<_>>(),
        ["NO", "YES", "YES", "YES"]
    );
    let types = names.column(2).as_string::<i32>();
    for (at, field) in expected.iter().enumerate() {
        assert_eq!(types.value(at), field.data_type().to_string());
    }
    assert_eq!(expected[0].data_type(), &DataType::Boolean);
    let DataType::Struct(error) = expected[1].data_type() else {
        panic!("error is a struct");
    };
    assert_eq!(
        error.iter().map(|field| field.name().as_str()).collect::<Vec<_>>(),
        ["pallet", "name", "value"]
    );
    assert!(error.iter().all(|field| field.is_nullable()));
    let DataType::Struct(value) = error[2].data_type() else {
        panic!("error.value is the dispatch error enum");
    };
    assert_eq!(value[0].name(), "tag");
    assert_eq!(value[0].data_type(), &DataType::Utf8View);
    assert_eq!(expected[2].data_type(), &DataType::Decimal256(39, 0));
    assert_eq!(expected[3].data_type(), &DataType::Decimal256(39, 0));
}

#[tokio::test]
async fn extrinsic_discovery_does_not_build_the_error_for_other_names_or_body_reads() {
    let mut runtime = metadata::<Event>(Some(meta_type::<Payment>()), true);
    let dispatch = runtime
        .types
        .types
        .iter_mut()
        .find(|entry| entry.ty.path.ident().as_deref() == Some("Dispatch"))
        .unwrap();
    dispatch.ty.type_def = TypeDef::Primitive(TypeDefPrimitive::U8);
    let (_directory, mut session) =
        open(metadata_code(1, 1, runtime.into()), Some(vec![4]), 1).await;
    for (sql, expected) in [
        ("SELECT table_name FROM information_schema.tables WHERE table_name = 'extrinsics'", 1),
        (
            "SELECT column_name FROM information_schema.columns              WHERE table_schema = 'public' AND table_name = 'blocks' AND column_name = 'number'",
            1,
        ),
        ("SELECT index FROM extrinsics WHERE block = 4094", 1),
    ] {
        let rows = tests::rows(&mut session, sql).await;
        assert_eq!(rows.num_rows(), expected, "{sql}");
    }
    refusal(
        &session,
        "SELECT column_name FROM information_schema.columns          WHERE table_schema = 'public' AND table_name = 'extrinsics'",
        &["dispatch_error is not an enum"],
    ).await;
}

fn signer_runtime(spec: u32, names: &[&'static str]) -> Vec<u8> {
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
    let metadata = declaration_with::<Event>(
        Some(meta_type::<Payment>()),
        true,
        meta_type::<MultiAddress<AccountId32, u32>>(),
        maps,
    );
    metadata_code(spec, 1, RuntimeMetadataPrefixed::from(metadata))
}

fn signed_body(byte: u8) -> OpaqueExtrinsic {
    let address = MultiAddress::<AccountId32, u32>::Id(AccountId32::new([byte; 32]));
    let mut bytes = Preamble::Signed(address, [9_u8; 64], ()).encode();
    bytes.extend(Call::Ledger(Ledger::Empty).encode());
    OpaqueExtrinsic::from_bytes(&bytes.encode()).unwrap()
}

#[tokio::test]
async fn signer_outcomes_use_indexed_body_positions_and_the_unindexed_run() {
    let key = Vec::from(frame_decode::storage::encode_storage_key_prefix("Records", "Journal"));
    let prior = BTreeMap::from([(Vec::from(CODE), signer_runtime(1, &["First", "Second"]))]);
    let upgrade = signer_runtime(2, &["First"]);
    let indexed = BTreeMap::from([
        (Vec::from(CODE), upgrade.clone()),
        (key.clone(), records(vec![passed(1), fee(1, 7, 0)])),
    ]);
    let plain =
        BTreeMap::from([(Vec::from(CODE), upgrade), (key, records(vec![passed(0), fee(0, 9, 0)]))]);
    let (_directory, store, _, _) = tests::imported(
        vec![prior, indexed, plain],
        [Vec::new(), vec![signed_body(4), signed_body(3)], vec![signed_body(3)]],
        None,
        &[],
        false,
    );
    let mut session = tests::session(&store, 64 << 20).await;
    let rows = tests::rows(
        &mut session,
        "SELECT block, index, success, fee FROM extrinsics WHERE block BETWEEN 4094 AND 4095          AND signed_account = X'0303030303030303030303030303030303030303030303030303030303030303'          ORDER BY block, index",
    ).await;
    assert_eq!(rows.column(1).as_primitive::<UInt32Type>().values(), &[1, 0]);
    assert_eq!(rows.column(2).as_boolean().iter().collect::<Vec<_>>(), [Some(true), Some(true)]);
    let fees = rows.column(3).as_primitive::<Decimal256Type>();
    assert_eq!(fees.iter().collect::<Vec<_>>(), [7, 9].map(|fee| Some(i256::from_i128(fee))));

    let signed = |signer: &str| {
        format!(
            "SELECT block, index, success, fee FROM extrinsics WHERE block BETWEEN 4094 AND 4095 \
             AND signed_account {signer} ORDER BY block, index"
        )
    };
    let bytes = signed(&format!("= X'{}'", "03".repeat(32)));
    let address = signed(&format!("= from_ss58('{}')", AccountId32::new([3; 32]).to_ss58check()));
    let unbound = signed(&format!("IN (X'{}', X'{}')", "03".repeat(32), "04".repeat(32)));
    assert_eq!(tests::rows(&mut session, &address).await, rows);
    let narrowed = tests::point_read::operators(&mut session, &bytes).await;
    assert_eq!(tests::point_read::operators(&mut session, &address).await, narrowed);
    assert_ne!(tests::point_read::operators(&mut session, &unbound).await, narrowed);
}

#[tokio::test]
async fn signer_outcomes_keep_the_statement_publication_during_backfill() {
    let key = Vec::from(frame_decode::storage::encode_storage_key_prefix("Records", "Journal"));
    let unwritten = BTreeMap::from([(Vec::from(CODE), signer_runtime(1, &["First", "Second"]))]);
    let mut written = unwritten.clone();
    let _ = written.insert(key, records(vec![passed(1), fee(1, 7, 0)]));
    let states = [unwritten.clone(), unwritten, written.clone(), written];
    let indexed = vec![signed_body(4), signed_body(3)];
    let bodies = [Vec::new(), Vec::new(), indexed.clone(), Vec::new()];
    let (_source, sender, proven, document) =
        tests::closed(Vec::from(&states[1..]), [Vec::new(), indexed, Vec::new()], None, &[]);
    let headers = proven.blocks().iter().map(|block| block.header().clone()).collect::<Vec<_>>();
    let (_target, receiver) =
        tests::peer(&document, &headers, &states, &bodies, 1, |_| Pruning::default());
    let mut head = Head::new(Arc::clone(&receiver));
    let sql = "SELECT b.body, e.index, e.success, e.fee FROM extrinsics e
        CROSS JOIN blocks b LEFT JOIN Ledger.First VERSION AS OF 4095 p ON true
        WHERE b.number = 4093 AND e.block = 4094
          AND e.signed_account = X'0303030303030303030303030303030303030303030303030303030303030303'";
    let params = || ParamValues::List(Vec::new());
    let before = head.session(None, 64 << 20).unwrap().unwrap();
    let missing_before = before.stream(sql, params()).await.err().unwrap();
    assert!(
        shukuzo_core::error::report(&missing_before).contains("block 4093"),
        "{missing_before}"
    );

    let initial = receiver.head();
    let revision = receiver.revision();
    let receiver = Arc::clone(&receiver);
    let hook = Arc::new(crate::tables::tests::BeforeHistory(parking_lot::Mutex::new(Some(
        Box::new(move || {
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
        }),
    ))));
    let config = head.template_mut().config().take().unwrap();
    *head.template_mut().config() = Some(config.with_extension(Arc::clone(&hook)));

    let during = head.session(None, 64 << 20).unwrap().unwrap();
    let missing_during = during.stream(sql, params()).await.err().unwrap();
    assert!(hook.0.lock().is_none());
    assert!(
        shukuzo_core::error::report(&missing_during).contains("block 4093"),
        "{missing_during}"
    );

    let after = head.session(None, 64 << 20).unwrap().unwrap();
    let batches: Vec<_> = after.stream(sql, params()).await.unwrap().try_collect().await.unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    let batch = batches.iter().find(|batch| batch.num_rows() != 0).unwrap();
    assert_eq!(batch.column(0).as_list::<i32>().value_length(0), 0_i32);
    assert_eq!(batch.column(1).as_primitive::<UInt32Type>().values(), &[1]);
    assert_eq!(batch.column(2).as_boolean().iter().next(), Some(Some(true)));
    assert_eq!(batch.column(3).as_primitive::<Decimal256Type>().values(), &[i256::from_i128(7)]);
}

#[tokio::test]
async fn schema_only_outcomes_hold_the_field_reservation_until_export_drops() {
    for column in ["fee", "error"] {
        let (_directory, session) =
            open(declaration::<Event>(Some(meta_type::<Payment>()), true), Some(vec![4]), 1).await;
        let pool = Arc::clone(&session.state().runtime_env().memory_pool);
        assert_eq!(pool.reserved(), 0);
        let sql = format!("SELECT {column} FROM extrinsics WHERE block = 4094");
        let exported = session.schema(&sql, ParamValues::List(Vec::new())).await.unwrap();
        assert_eq!(exported.fields().field(0).name(), column);
        if column == "error" {
            assert!(matches!(exported.fields().field(0).data_type(), DataType::Struct(_)));
        }
        assert!(pool.reserved() > 0, "schema-only {column} retains its field reservation");
        drop(exported);
        assert_eq!(pool.reserved(), 0);
    }
}
