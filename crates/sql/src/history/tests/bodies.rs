use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{
    Array as _, ArrayRef, AsArray as _, FixedSizeBinaryBuilder, RecordBatch, StructArray,
    UInt32Array,
};
use arrow::compute;
use arrow::datatypes::{DataType, Field, Fields, Int64Type, UInt32Type};
use datafusion::common::ScalarValue;
use frame_metadata::v15;
use parity_scale_codec::{Compact, Decode as _, Encode};
use scale_info::TypeInfo;
use shukuzo_core::extrinsic::Envelope;
use shukuzo_core::extrinsic::table::{DeclaredBody, Payload, Signer};
use shukuzo_core::merkle::Entry;
use shukuzo_core::schema::alignment::{Declaration, Domain};
use shukuzo_core::schema::declaration::{Compiler, Runtime, Tree};
use shukuzo_store::code::declared;
use shukuzo_test_support::{raw_signer, runtime};
use sp_core::crypto::AccountId32;
use sp_runtime::generic::Preamble;
use sp_runtime::{MultiAddress, OpaqueExtrinsic};
use sp_storage::well_known_keys;

use crate::calls;
use crate::history::{self, tests};
use crate::session::Session;

mod admission;
mod arguments;
mod extensions;
mod index;
#[expect(trivial_numeric_casts, reason = "the derived encoder casts a discriminant")]
mod outcome;
mod selection;
mod variant;
mod vectors;

#[expect(trivial_numeric_casts, reason = "the derived encoder casts a discriminant")]
pub(crate) mod wire;

use wire::{Call, Event, Ledger, LedgerEvent, Phase};

#[derive(Encode, TypeInfo)]
struct EventRecord {
    phase: Phase,
    event: Event,
    topics: Vec<[u8; 32]>,
}

pub(crate) fn metadata(
    address: scale_info::MetaType,
    storage: Vec<v15::StorageEntryMetadata>,
) -> v15::RuntimeMetadataV15 {
    calling::<Ledger, Call>(address, storage)
}

/// [`metadata`] whose call enum is `C`, wrapping the pallet call enum `L` at index 7.
pub(crate) fn calling<L: TypeInfo + 'static, C: TypeInfo + 'static>(
    address: scale_info::MetaType,
    storage: Vec<v15::StorageEntryMetadata>,
) -> v15::RuntimeMetadataV15 {
    signing::<L, C>(address, scale_info::meta_type::<[u8; 64]>(), storage)
}

/// [`calling`] whose extrinsics are signed by `signature`.
pub(crate) fn signing<L: TypeInfo + 'static, C: TypeInfo + 'static>(
    address: scale_info::MetaType,
    signature: scale_info::MetaType,
    storage: Vec<v15::StorageEntryMetadata>,
) -> v15::RuntimeMetadataV15 {
    let mut entries = vec![v15::StorageEntryMetadata {
        name: "Events",
        modifier: v15::StorageEntryModifier::Default,
        ty: v15::StorageEntryType::Plain(scale_info::meta_type::<Vec<EventRecord>>()),
        default: Vec::<EventRecord>::new().encode(),
        docs: Vec::new(),
    }];
    entries.extend(storage);
    v15::RuntimeMetadataV15::new(
        vec![
            v15::PalletMetadata {
                name: "Ledger",
                storage: Some(v15::PalletStorageMetadata { prefix: "Storage", entries }),
                calls: Some(v15::PalletCallMetadata { ty: scale_info::meta_type::<L>() }),
                event: Some(v15::PalletEventMetadata {
                    ty: scale_info::meta_type::<LedgerEvent>(),
                }),
                constants: Vec::new(),
                error: None,
                index: 7,
                docs: Vec::new(),
            },
            v15::PalletMetadata {
                name: "Other",
                storage: None,
                calls: None,
                event: Some(v15::PalletEventMetadata {
                    ty: scale_info::meta_type::<LedgerEvent>(),
                }),
                constants: Vec::new(),
                error: None,
                index: 11,
                docs: Vec::new(),
            },
        ],
        v15::ExtrinsicMetadata {
            version: 4,
            address_ty: address,
            call_ty: scale_info::meta_type::<C>(),
            signature_ty: signature,
            extra_ty: scale_info::meta_type::<()>(),
            signed_extensions: Vec::new(),
        },
        scale_info::meta_type::<()>(),
        Vec::new(),
        v15::OuterEnums {
            call_enum_ty: scale_info::meta_type::<C>(),
            event_enum_ty: scale_info::meta_type::<Event>(),
            error_enum_ty: scale_info::meta_type::<()>(),
        },
        v15::CustomMetadata { map: BTreeMap::new() },
    )
}

#[tokio::test]
async fn call_scan_preserves_positions_before_selecting_the_payload() {
    let code = runtime::metadata_code(
        1,
        1,
        calling::<wire::InnerV1, wire::OuterV1>(
            scale_info::meta_type::<MultiAddress<AccountId32, u32>>(),
            Vec::new(),
        )
        .into(),
    );
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]);
    let batch = |items| wire::OuterV1::Ledger(wire::InnerV1::Batch(items));
    let leaf = |value| wire::OuterV1::Ledger(wire::InnerV1::Store(value));
    let count = 16_384_u32;
    let bytes =
        batch(vec![batch((0..count).map(|index| leaf(u64::from(index))).collect())]).encode();
    let mut extrinsic = Preamble::<(), (), ()>::Bare(4).encode();
    extrinsic.extend(&bytes);
    let body = OpaqueExtrinsic::from_bytes(&extrinsic.encode()).unwrap();
    let (_directory, store, _, _) = tests::closed(
        vec![state.clone(), state.clone(), state],
        [Vec::new(), vec![body], Vec::new()],
        None,
        &[],
    );
    let mut session = tests::session(&store, 64 << 20).await;
    let answer = tests::rows(
        &mut session,
        "SELECT call, value._0 FROM calls.Ledger.Store WHERE block = 4094",
    )
    .await;
    let positions = answer.column(0).as_primitive::<UInt32Type>();
    let values = answer.column(1).as_primitive::<arrow::datatypes::UInt64Type>();
    let mut pairs: Vec<_> = positions.iter().zip(values.iter()).collect();
    pairs.sort_unstable();
    assert_eq!(pairs.len(), usize::try_from(count).unwrap());
    assert!(
        pairs.into_iter().eq((0..count).map(|index| (Some(index + 2), Some(u64::from(index)))))
    );
    let calls = tests::rows(
        &mut session,
        "SELECT call, encoded FROM calls WHERE block = 4094 AND call <= 2",
    )
    .await;
    let encoded = calls.column(1).as_binary::<i32>();
    let positions = calls.column(0).as_primitive::<UInt32Type>();
    assert_eq!(calls.num_rows(), 3);
    for (position, expected) in [
        bytes,
        batch((0..count).map(|index| leaf(u64::from(index))).collect()).encode(),
        leaf(0).encode(),
    ]
    .iter()
    .enumerate()
    {
        let row = positions
            .iter()
            .position(|value| value == Some(u32::try_from(position).unwrap()))
            .unwrap();
        assert_eq!(encoded.value(row), expected);
    }
}

#[tokio::test]
async fn equal_signatures_use_their_own_outer() {
    let first = metadata(scale_info::meta_type::<AccountId32>(), Vec::new());
    let mut second = first.clone();
    let id = second.outer_enums.call_enum_ty.id;
    let scale_info::TypeDef::Variant(outer) = &mut second.types.types[id as usize].ty.type_def
    else {
        unreachable!()
    };
    outer.variants[0].name = String::from("Renamed");
    let state = |version, meta: v15::RuntimeMetadataV15| {
        BTreeMap::from([(
            well_known_keys::CODE.to_vec(),
            runtime::metadata_code(version, 1, meta.into()),
        )])
    };
    let second = state(2, second);
    let bytes = (Preamble::<(), (), ()>::Bare(4), Call::Ledger(Ledger::Empty)).encode();
    let body = OpaqueExtrinsic::from_bytes(&bytes.encode()).unwrap();
    let (_directory, store, _, _) = tests::closed(
        vec![state(1, first), second.clone(), second],
        [Vec::new(), vec![body.clone()], vec![body]],
        None,
        &[],
    );
    let mut session = tests::session(&store, 64 << 20).await;
    let rows = tests::rows(
        &mut session,
        "SELECT block, pallet FROM calls WHERE block BETWEEN 4094 AND 4095 ORDER BY block",
    )
    .await;
    assert_eq!(
        rows.column(1).as_string::<i32>().iter().collect::<Vec<_>>(),
        [Some("Ledger"), Some("Renamed")]
    );
}

#[tokio::test]
async fn calls_limit_stops_inside_a_body() {
    let code = runtime::metadata_code(
        1,
        1,
        calling::<wire::InnerV1, wire::OuterV1>(
            scale_info::meta_type::<MultiAddress<AccountId32, u32>>(),
            Vec::new(),
        )
        .into(),
    );
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]);
    let mut first = Preamble::<(), (), ()>::Bare(4).encode();
    let second = first.clone();
    let leaves = [7, 13].map(|value| wire::OuterV1::Ledger(wire::InnerV1::Store(value)));
    wire::OuterV1::Ledger(wire::InnerV1::Batch(Vec::from(leaves))).encode_to(&mut first);
    let body = [first, second].map(|bytes| OpaqueExtrinsic::from_bytes(&bytes.encode()).unwrap());
    let (_directory, store, _, _) = tests::closed(
        vec![state.clone(), state.clone(), state],
        [Vec::new(), Vec::from(body), Vec::new()],
        None,
        &[],
    );
    let mut session = tests::session(&store, 64 << 20).await;
    let sql = "SELECT call FROM calls WHERE block = 4094";
    let rows = tests::rows(&mut session, &format!("{sql} LIMIT 1")).await;
    assert_eq!(rows.num_rows(), 1);
    let rows = tests::rows(&mut session, &format!("{sql} LIMIT 2")).await;
    assert_eq!(rows.num_rows(), 2);
    let (plan, _) = session.prepare(sql, Vec::new(), false).await.unwrap();
    let frame = datafusion::dataframe::DataFrame::new(session.state().clone(), plan);
    let failure = shukuzo_core::error::report(&frame.collect().await.unwrap_err());
    assert!(failure.contains("input ends inside a value"), "{failure}");
    for (table, filter) in
        [("calls.Ledger.Store", ""), ("calls", " AND pallet = 'NoSuch' AND name = 'NoSuch'")]
    {
        for limit in ["", " LIMIT 1", " LIMIT 2"] {
            let sql = format!("SELECT call FROM {table} WHERE block = 4094{filter}{limit}");
            let error = tests::first_error(&session, &sql).await;
            let wording = crate::error::wording(&error);
            assert_eq!(
                wording.to_string(),
                "The calls index has no rows for block 4094, which this store keeps."
            );
            assert_eq!(tonic::Status::from(wording).code(), tonic::Code::NotFound);
        }
    }
}

#[tokio::test]
async fn calls_and_events_keep_their_declared_payload_fields() {
    let code = runtime::metadata_code(
        1,
        1,
        metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>(), Vec::new()).into(),
    );
    let records = [7, 13].map(|value| EventRecord {
        phase: Phase::Initialization,
        event: Event::Ledger(LedgerEvent::Stored(value)),
        topics: Vec::new(),
    });
    let state = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), code),
        (
            frame_decode::storage::encode_storage_key_prefix("Storage", "Events").to_vec(),
            records.as_slice().encode(),
        ),
    ]);
    let body = [7, 13].map(|value| {
        let mut bytes = Preamble::<(), (), ()>::Bare(4).encode();
        Call::Ledger(Ledger::Store(value)).encode_to(&mut bytes);
        OpaqueExtrinsic::from_bytes(&bytes.encode()).unwrap()
    });
    let (_directory, store, _, _) = tests::closed(
        vec![state.clone(), state.clone(), state],
        [Vec::new(), Vec::from(body), Vec::new()],
        None,
        &[],
    );
    let mut session = tests::session(&store, 64 << 20).await;
    let view = store.read_view();
    let format = crate::ss58::format(store.chain().ss58_format());
    let mut charge = shukuzo_core::memory::Charge::default();
    let mut errors = crate::errors::Errors::new(
        view.clone(),
        format,
        crate::errors::ResolutionPoint::Execution,
        charge.split(0),
    );
    for (kind, name, sql) in [
        (declared::Kind::Call, "Store", "SELECT extrinsic, encoded FROM calls WHERE block = 4094"),
        (declared::Kind::Event, "Stored", "SELECT event, encoded FROM events WHERE block = 4094"),
    ] {
        let rows = tests::rows(&mut session, sql).await;
        assert_eq!(rows.num_rows(), 2);
        let positions = rows.column(0).as_primitive::<UInt32Type>();
        let bytes = rows.column(1).as_binary::<i32>();
        let [first, second] = [0, 1].map(|index| {
            bytes.value(positions.iter().position(|value| value == Some(index)).unwrap())
        });
        let arm = calls::Arm {
            name: datafusion::common::TableReference::partial("Ledger", name),
            at: 4094,
        };
        let runs = calls::Runs::try_new(&view, kind, &arm, &(4094..=4094), &mut charge).unwrap();
        let payload = runs.payload(4094, runs.aligned(), &mut charge).unwrap().unwrap();
        let values = payload
            .values([(4094, first), (4094, second)], None, &mut errors, &mut charge)
            .unwrap();
        let field = arm.field(&view, kind, &mut charge).unwrap();
        assert_eq!(field.data_type(), values.data_type());
        let column = values.as_struct().column_by_name("_0").unwrap();
        assert_eq!(column.as_primitive::<arrow::datatypes::UInt64Type>().values(), &[7, 13]);
        assert_eq!(crate::export::value_text(values.as_ref(), 0).unwrap(), "{_0: 7}");
        for bad in [vec![11, 0], first[..3].to_vec(), [first, &[1]].concat()] {
            let error =
                payload.values([(0, bad.as_slice())], None, &mut errors, &mut charge).unwrap_err();
            assert!(error.to_string().contains("block 0"), "{error}");
        }
    }
}

#[tokio::test]
async fn positions_need_no_envelope_and_the_store_keeps_each_body() {
    let raw = tests::runtimes::legacy_code(1);
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), raw)]);
    let head = metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>(), Vec::new());
    let code = runtime::metadata_code(
        2,
        2,
        frame_metadata::RuntimeMetadataPrefixed(
            frame_metadata::META_RESERVED,
            frame_metadata::RuntimeMetadata::V15(head),
        ),
    );
    let head = BTreeMap::from([(well_known_keys::CODE.to_vec(), code)]);
    let bodies = vec![
        OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&vec![0x04, 0, 1])).unwrap(),
        OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&vec![0x84, 2, 3])).unwrap(),
    ];
    let expected: Vec<_> = bodies.iter().map(Encode::encode).collect();
    let (_directory, store, _, _document) =
        tests::closed(vec![state, head.clone(), head], [Vec::new(), bodies, Vec::new()], None, &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    let found = tests::rows(
        &mut session,
        "SELECT block, extrinsic FROM extrinsics WHERE block BETWEEN 4093 AND 4095 ORDER BY block, extrinsic",
    ).await;
    assert_eq!(found.column(0).as_primitive::<UInt32Type>().values(), &[4094, 4094]);
    assert_eq!(found.column(1).as_primitive::<UInt32Type>().values(), &[0, 1]);
    let count = tests::rows(
        &mut session,
        "SELECT count(*) FROM extrinsics WHERE block BETWEEN 4093 AND 4094",
    )
    .await;
    assert_eq!(count.column(0).as_primitive::<Int64Type>().value(0), 2);
    for name in ["calls.Ledger.Store", "events.Ledger.Stored"] {
        let sql = format!("SELECT value FROM {name} WHERE block = 4094");
        let error = tests::first_error(&session, &sql).await;
        assert_eq!(
            crate::error::wording(&error).to_string(),
            format!(
                "{name} over blocks 4093 to 4094: the runtime of these blocks (spec 1) declares metadata this node does not read (metadata version 13). The next readable runtime starts at block 4095."
            )
        );
    }
    let failure = tests::first_error(
        &session,
        "SELECT extensions FROM extrinsics WHERE block BETWEEN 4093 AND 4095",
    )
    .await;
    let words = crate::error::wording(&failure).to_string();
    for expected in [
        "extensions",
        "4093..=4094",
        "metadata version 13",
        "The next readable envelope starts at block 4095.",
    ] {
        assert!(words.contains(expected), "{words}");
    }
    let (_, source) = tests::table(
        &tests::statement(&session),
        Entry::Extrinsics,
        4093..=4094,
        shukuzo_store::schema::extrinsics(&Field::new("value", DataType::Binary, true)),
    )
    .unwrap();
    let plan = history::read(
        &tests::statement(&session),
        4093..=4094,
        &history::Relation::BodyPositions,
        Vec::new(),
    )
    .unwrap();
    let view = datafusion::catalog::view::ViewTable::new(plan, None);
    let context = tests::context(&session);
    let _ = context.register_table("items", Arc::new(view)).unwrap();
    let _ = context.register_table("stored", Arc::new(source)).unwrap();
    let rows = context
        .sql("SELECT value FROM stored WHERE index IS NOT NULL ORDER BY block, index")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let actual: Vec<_> = rows
        .iter()
        .flat_map(|batch| {
            batch.column(0).as_binary::<i32>().iter().map(|value| value.unwrap().to_vec())
        })
        .collect();
    assert_eq!(actual, expected);
    let rows = tests::rows(
        &mut session,
        "SELECT hash, size, encoded, extrinsic FROM extrinsics WHERE block = 4094",
    )
    .await;
    assert_eq!(rows.num_rows(), expected.len());
    let positions = rows.column(3).as_primitive::<UInt32Type>();
    for (position, bytes) in expected.iter().enumerate() {
        let row = positions
            .iter()
            .position(|index| index == Some(u32::try_from(position).unwrap()))
            .unwrap();
        let hash = sp_core::hashing::blake2_256(bytes);
        assert_eq!(rows.column(0).as_fixed_size_binary().value(row), hash);
        assert_eq!(
            rows.column(1).as_primitive::<UInt32Type>().value(row),
            u32::try_from(bytes.len()).unwrap()
        );
        assert_eq!(rows.column(2).as_binary::<i32>().value(row), bytes);
        let sql = format!(
            "SELECT encoded FROM extrinsics WHERE block = 4094 AND hash = X'{}'",
            hex::encode(hash)
        );
        let hit = tests::rows(&mut session, &sql).await;
        assert_eq!(hit.num_rows(), 1);
        assert_eq!(hit.column(0).as_binary::<i32>().value(0), bytes);
    }
    let total =
        tests::rows(&mut session, "SELECT sum(size) FROM extrinsics WHERE block = 4094").await;
    assert_eq!(
        total.column(0).as_primitive::<arrow::datatypes::Decimal128Type>().value(0),
        i128::try_from(expected.iter().map(Vec::len).sum::<usize>()).unwrap()
    );
    assert_eq!(tests::count(&context, "SELECT count(*) FROM items WHERE block = 4093").await, 0);
    let query = context.sql("SELECT block, extrinsic FROM items WHERE block BETWEEN 4093 AND 4094 ORDER BY block LIMIT 1").await.unwrap();
    let plan = query.clone().create_physical_plan().await.unwrap();
    let display = datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
    assert!(!display.contains("FilterExec"), "{display}");
    assert!(!display.contains("SortExec"), "{display}");
    let limited = query.collect().await.unwrap();
    let limited = compute::concat_batches(&limited[0].schema(), &limited).unwrap();
    assert_eq!(limited.num_rows(), 1);
    assert_eq!(limited.column(0).as_primitive::<UInt32Type>().value(0), 4094);
    assert_eq!(limited.column(1).as_primitive::<UInt32Type>().value(0), 0);
}

#[tokio::test]
async fn events_and_extrinsics_preserve_values() {
    let key = frame_decode::storage::encode_storage_key_prefix("Storage", "Events").to_vec();
    let metadata = metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>(), Vec::new());
    let metadata = frame_metadata::RuntimeMetadata::V15(metadata);
    let blob = runtime::metadata_code(
        1,
        1,
        frame_metadata::RuntimeMetadataPrefixed(frame_metadata::META_RESERVED, metadata),
    );
    let records = [
        EventRecord {
            phase: Phase::ApplyExtrinsic(0),
            event: Event::Ledger(LedgerEvent::Stored(u64::MAX)),
            topics: vec![[5; 32]],
        },
        EventRecord {
            phase: Phase::Finalization,
            event: Event::Other(LedgerEvent::Empty),
            topics: Vec::new(),
        },
        EventRecord {
            phase: Phase::Initialization,
            event: Event::Ledger(LedgerEvent::Nested(vec![LedgerEvent::Stored(19)])),
            topics: Vec::new(),
        },
    ];
    let states = [
        Vec::<EventRecord>::new().encode(),
        records.as_slice().encode(),
        Vec::<EventRecord>::new().encode(),
    ]
    .into_iter()
    .map(|records| {
        BTreeMap::from([(well_known_keys::CODE.to_vec(), blob.clone()), (key.clone(), records)])
    })
    .collect();
    let mut bodies: Vec<_> = [
        Preamble::<MultiAddress<AccountId32, u32>, [u8; 64], ()>::Bare(4),
        Preamble::Signed(MultiAddress::Id(AccountId32::new([3; 32])), [9_u8; 64], ()),
        Preamble::Signed(MultiAddress::Raw(vec![5; 33]), [9_u8; 64], ()),
    ]
    .into_iter()
    .map(|preamble| {
        let mut payload = preamble.encode();
        payload.extend(Call::Ledger(Ledger::Store(u64::MAX)).encode());
        OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&payload)).unwrap()
    })
    .collect();
    let mut payload = Preamble::<(), (), ()>::Bare(4).encode();
    payload.extend(Call::Ledger(Ledger::Empty).encode());
    bodies.push(OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&payload)).unwrap());
    let (_directory, store, _, _document) =
        tests::imported(states, [Vec::new(), bodies, Vec::new()], Some(42), &[], false);
    let mut opened = tests::session(&store, 64 << 20).await;
    let events = tests::rows(
        &mut opened,
        "SELECT block, event, phase.\"ApplyExtrinsic\", pallet, name, encoded FROM events WHERE block BETWEEN 4094 AND 4095 ORDER BY block, event",
    )
    .await;
    assert_eq!(events.schema().field(5).data_type(), &DataType::Binary);
    for (row, record) in records.iter().enumerate() {
        assert_eq!(events.column(5).as_binary::<i32>().value(row), record.event.encode());
    }
    assert_eq!(events.column(0).as_primitive::<UInt32Type>().values(), &[4094, 4094, 4094]);
    assert_eq!(events.column(1).as_primitive::<UInt32Type>().values(), &[0, 1, 2]);
    assert_eq!(
        events.column(2).as_primitive::<UInt32Type>().iter().collect::<Vec<_>>(),
        [Some(0), None, None]
    );
    assert_eq!(
        events.column(3).as_string::<i32>().iter().collect::<Vec<_>>(),
        [Some("Ledger"), Some("Other"), Some("Ledger")]
    );
    assert_eq!(
        events.column(4).as_string::<i32>().iter().collect::<Vec<_>>(),
        [Some("Stored"), Some("Empty"), Some("Nested")]
    );
    let shadowed = tests::rows(
        &mut opened,
        "WITH extrinsics AS (SELECT 42 AS answer) SELECT answer FROM extrinsics",
    )
    .await;
    assert_eq!(shadowed.num_rows(), 1);
    let bounded = tests::rows(
        &mut opened,
        "SELECT extrinsic FROM extrinsics WHERE 4094 = block ORDER BY address.tag, extrinsic",
    )
    .await;
    assert_eq!(bounded.num_rows(), 4);
    let through_projection = tests::rows(
        &mut opened,
        "SELECT x.extrinsic FROM (SELECT block, extrinsic FROM extrinsics) x WHERE x.block = 4094 ORDER BY x.extrinsic",
    )
    .await;
    assert_eq!(through_projection.num_rows(), 4);
    let error = tests::first_error(&opened, "SELECT count(*) FROM extrinsics").await;
    assert_eq!(
        crate::error::wording(&error).to_string(),
        "extrinsics: no history is kept at block 1"
    );
    // reason: the body's four extrinsics cross a batch of two. The whole-value scan emits
    // one row for the events list, including when a literal projects no columns.
    for (sql, crosses) in [
        ("SELECT * FROM changes.Ledger.Events WHERE block BETWEEN 4094 AND 4095", false),
        (
            "SELECT block, extrinsic, address, extensions FROM extrinsics WHERE block BETWEEN 4094 AND 4095",
            true,
        ),
        ("SELECT 1 FROM changes.Ledger.Events WHERE block BETWEEN 4094 AND 4095", false),
    ] {
        let plan = opened.prepare(sql, Vec::new(), false).await.map(|(plan, _)| plan).unwrap();
        let collect = |batch_size| {
            let state =
                datafusion::execution::session_state::SessionStateBuilder::new_from_existing(
                    opened.state().clone(),
                )
                .with_config(opened.state().config().clone().with_batch_size(batch_size))
                .build();
            datafusion::dataframe::DataFrame::new(state, plan.clone()).collect()
        };
        let unbounded = collect(8192).await.unwrap();
        assert_eq!(unbounded.iter().any(|batch| batch.num_rows() > 2), crosses, "{sql}");
        let bounded = collect(2).await.unwrap();
        assert!(bounded.iter().all(|batch| batch.num_rows() <= 2), "{sql}");
        let schema = Arc::new(plan.schema().as_arrow().clone());
        let bounded = compute::concat_batches(&schema, &bounded).unwrap();
        let unbounded = compute::concat_batches(&schema, &unbounded).unwrap();
        assert_eq!(bounded, unbounded, "{sql}");
    }
    let mut queries = vec![
        ("SELECT block, extrinsic, address, extensions FROM extrinsics WHERE block BETWEEN 4094 AND 4095 ORDER BY block, extrinsic".into(), None),
        ("SELECT * FROM (SELECT block, CAST(row_number() OVER (PARTITION BY block ORDER BY block) - 1 AS INT UNSIGNED) AS index, value FROM (SELECT block, unnest(value) AS value FROM changes.Ledger.Events WHERE block BETWEEN 4094 AND 4095)) ORDER BY block, index".into(), None),
    ];
    for (table, rows) in [
        ("(SELECT block, extrinsic AS index FROM extrinsics WHERE block BETWEEN 4093 AND 4095)", 4),
        (
            "(SELECT block, CAST(row_number() OVER (PARTITION BY block ORDER BY block) - 1 AS INT UNSIGNED) AS index, value FROM (SELECT block, unnest(value) AS value FROM changes.Ledger.Events WHERE block BETWEEN 4094 AND 4095))",
            3,
        ),
    ] {
        for (filter, expected) in [
            ("", rows),
            (" WHERE block = 4094", rows),
            (" WHERE block BETWEEN 4094 AND 4095", rows),
            (" WHERE CAST(block AS BIGINT) = 4094", rows),
            (" WHERE CAST(block AS REAL) = CAST(4094 AS REAL)", rows),
            (" WHERE block = CAST(4094 AS REAL)", rows),
            (" WHERE block = 4093 OR block = 4094", rows),
            (" WHERE block = 4095", 0),
            (" WHERE block = 4094 AND block = 4095", 0),
        ] {
            queries.push((format!("SELECT count(index) FROM {table}{filter}"), Some(expected)));
        }
    }
    let mut plans = Vec::new();
    for (sql, _) in &queries {
        plans.push(opened.prepare(sql, Vec::new(), false).await.map(|(plan, _)| plan).unwrap());
    }
    assert_eq!(tests::close(&store), Some(4094..=4095));
    let closed_session = tests::session(&store, 64 << 20).await;
    for ((sql, expected), plan) in queries.into_iter().zip(plans) {
        let schema = Arc::new(plan.schema().as_arrow().clone());
        let before = datafusion::dataframe::DataFrame::new(opened.state().clone(), plan)
            .collect()
            .await
            .unwrap();
        let before = compute::concat_batches(&schema, &before).unwrap();
        let plan =
            closed_session.prepare(&sql, Vec::new(), false).await.map(|(plan, _)| plan).unwrap();
        let after = datafusion::dataframe::DataFrame::new(closed_session.state().clone(), plan)
            .collect()
            .await
            .unwrap();
        let after = compute::concat_batches(&schema, &after).unwrap();
        if let Some(expected) = expected {
            assert_eq!(
                ScalarValue::try_from_array(before.column(0), 0).unwrap(),
                ScalarValue::Int64(Some(expected)),
                "{sql}"
            );
        } else {
            assert!(before.num_rows() > 0, "{sql}");
        }
        assert_eq!(before.columns(), after.columns(), "{sql}");
    }
    let mut session = tests::session(&store, 64 << 20).await;
    let context = tests::context(&session);
    let captured = session
        .tables()
        .store
        .history(
            &session.tables().head,
            &[shukuzo_store::import::Requested {
                entries: std::collections::BTreeSet::from([Entry::Main(
                    Entry::of(&key).into_owned(),
                )]),
                blocks: 4094..=4095,
            }],
            None,
        )
        .unwrap();
    let mut files = Vec::new();
    let _ = captured
        .files(&Entry::Main(Entry::of(&key).into_owned()), 4094..=4095, |kind, blocks| {
            files.push((kind.clone(), blocks));
            Ok(())
        })
        .unwrap();
    assert_eq!(files.len(), 2);
    // reason: both raw files are decoded under the bootstrap execution metadata.
    assert_eq!(
        tests::fields(session.tables(), Entry::Main(Entry::of(&key).into_owned()), 4094..=4094)
            .fields()
            .len(),
        2
    );
    assert_eq!(
        tests::fields(session.tables(), Entry::Main(Entry::of(&key).into_owned()), 4095..=4095)
            .fields()
            .len(),
        2
    );
    drop(files);
    let events = Entry::Main(Entry::of(&key).into_owned());
    let (_, source) = tests::table(
        &tests::statement(&session),
        events.clone(),
        4094..=4095,
        tests::fields(session.tables(), events, 4094..=4095),
    )
    .unwrap();
    let _ = context.register_table("event_history", Arc::new(source)).unwrap();
    let view = context.sql("SELECT block, CAST(row_number() OVER (PARTITION BY block ORDER BY block) - 1 AS INT UNSIGNED) AS index, record.phase AS phase, record.event AS event, record.topics AS topics FROM (SELECT block, unnest(value) AS record FROM event_history) WHERE record.event.pallet = 'Ledger'").await.unwrap();
    let _ = context
        .register_table(
            "ledger_events",
            Arc::new(datafusion::catalog::view::ViewTable::new(view.logical_plan().clone(), None)),
        )
        .unwrap();
    assert_eq!(
        tests::count(&context, "SELECT count(*) FROM ledger_events WHERE block = 4095").await,
        0
    );
    let rows = context
        .sql("SELECT index, phase.tag FROM ledger_events ORDER BY index")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let rows = compute::concat_batches(&rows[0].schema(), &rows).unwrap();
    assert_eq!(
        rows.column(1).as_string::<i32>().iter().collect::<Vec<_>>(),
        [Some("ApplyExtrinsic"), Some("Initialization")]
    );
    let rows = context
        .sql("SELECT event.name, event.encoded FROM ledger_events ORDER BY index")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let rows = compute::concat_batches(&rows[0].schema(), &rows).unwrap();
    let names: Vec<_> = rows.column(0).as_string::<i32>().iter().collect();
    assert_eq!(names, [Some("Stored"), Some("Nested")]);
    let encoded: Vec<_> = rows.column(1).as_binary::<i32>().iter().collect();
    assert_eq!(
        encoded,
        [
            Some(Event::Ledger(LedgerEvent::Stored(u64::MAX)).encode().as_slice()),
            Some(
                Event::Ledger(LedgerEvent::Nested(vec![LedgerEvent::Stored(19)]))
                    .encode()
                    .as_slice()
            ),
        ]
    );
    let (plan, _) = session
        .prepare("SELECT * FROM extrinsics WHERE block BETWEEN 4094 AND 4095", Vec::new(), false)
        .await
        .unwrap();
    let view = datafusion::catalog::view::ViewTable::new(plan, None);
    let _ = context.register_table("items", Arc::new(view)).unwrap();
    let addr_03 = sp_core::crypto::Ss58Codec::to_ss58check_with_version(
        &AccountId32::new([3; 32]),
        42_u16.into(),
    );
    let rows = context
        .sql("SELECT block, extrinsic, address.\"Id\" FROM items ORDER BY block, extrinsic")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let rows = compute::concat_batches(&rows[0].schema(), &rows).unwrap();
    assert_eq!(rows.num_rows(), 4);
    assert_eq!(rows.schema().field(2).data_type(), &DataType::Utf8);
    assert!(rows.schema().field(2).metadata().is_empty());
    // Only the Id arm carries the declared account.
    for row in 0..4 {
        for (column, expected) in [
            ScalarValue::UInt32(Some(4094)),
            ScalarValue::UInt32(Some(row as u32)),
            ScalarValue::Utf8(match row {
                1 => Some(addr_03.clone()),
                _ => None,
            }),
        ]
        .into_iter()
        .enumerate()
        {
            assert_eq!(ScalarValue::try_from_array(rows.column(column), row).unwrap(), expected);
        }
    }
    for direction in ["ASC", "DESC"] {
        let sql = format!(
            "SELECT block, extrinsic, address.\"Id\" AS signer FROM extrinsics WHERE block BETWEEN 4093 AND 4095 ORDER BY block {direction} LIMIT 200"
        );
        let (plan, _statement) = session.prepare(&sql, Vec::new(), false).await.unwrap();
        let frame = datafusion::dataframe::DataFrame::new(session.state().clone(), plan);
        let physical = frame.clone().create_physical_plan().await.unwrap();
        let display =
            datafusion::physical_plan::displayable(physical.as_ref()).indent(true).to_string();
        assert!(
            !display.contains("SortExec") && !display.contains("FilterExec"),
            "{sql}: {display}"
        );
        let limited = frame.collect().await.unwrap();
        let limited = compute::concat_batches(&limited[0].schema(), &limited).unwrap();
        assert_eq!(limited.num_rows(), rows.num_rows());
        for row in 0..limited.num_rows() {
            let index = limited.column(1).as_primitive::<UInt32Type>().value(row);
            assert_eq!(limited.column(0).as_primitive::<UInt32Type>().value(row), 4094);
            assert_eq!(
                ScalarValue::try_from_array(limited.column(2), row).unwrap(),
                ScalarValue::Utf8(match index {
                    1 => Some(addr_03.clone()),
                    _ => None,
                })
            );
        }
    }
    assert_body_ordering(&blob, &key).await;
    // The events source drops the absent vectors of 4094's neighbours and serves the order and
    // fetch; each statement equals itself over the collected relation, rows tied within a block
    // compared by their per-block counts.
    let events = "(SELECT block, CAST(row_number() OVER (PARTITION BY block ORDER BY block) - 1 AS INT UNSIGNED) AS index, value FROM (SELECT block, unnest(value) AS value FROM changes.Ledger.Events WHERE block BETWEEN 4094 AND 4095))";
    let collected = tests::rows(&mut session, &format!("SELECT * FROM {events}")).await;
    assert_eq!(collected.column_by_name("index").unwrap().null_count(), 0);
    let reference = datafusion::prelude::SessionContext::new();
    let _ = reference.register_batch("events", collected).unwrap();
    let differential = async |session: &mut Session, sql: &str, rows_only: bool| {
        let actual = tests::rows(session, sql).await;
        let expected =
            reference.sql(&sql.replace(events, "events")).await.unwrap().collect().await.unwrap();
        let expected = compute::concat_batches(&actual.schema(), &expected).unwrap();
        if rows_only {
            assert_eq!(actual.num_rows(), expected.num_rows(), "{sql}");
        } else {
            assert_eq!(actual.columns(), expected.columns(), "{sql}");
        }
    };
    let other = |direction| match direction {
        "ASC" => "DESC",
        _ => "ASC",
    };
    for direction in ["ASC", "DESC"] {
        for (limit, offset) in [(0, 0), (1, 0), (2, 0), (2, 1), (3, 0), (5, 2)] {
            for (select, order, rows_only) in [
                (
                    "block, index, value.event.pallet AS pallet",
                    format!("block {direction}, index {direction}"),
                    false,
                ),
                (
                    "block, index, value.event.pallet AS pallet",
                    format!("block {direction}, index {}", other(direction)),
                    false,
                ),
                ("block, value.event.pallet AS pallet", format!("block {direction}"), true),
            ] {
                let sql = format!(
                    "SELECT {select} FROM {events} WHERE index IS NOT NULL ORDER BY {order} LIMIT {limit} OFFSET {offset}"
                );
                differential(&mut session, &sql, rows_only).await;
                let counted = format!(
                    "SELECT block, count(*) AS rows FROM ({sql}) GROUP BY block ORDER BY block"
                );
                differential(&mut session, &counted, false).await;
                if !rows_only {
                    let reordered = format!(
                        "SELECT block, index, pallet FROM ({sql}) ORDER BY block {}, index",
                        other(direction)
                    );
                    differential(&mut session, &reordered, false).await;
                }
            }
        }
        let sql = format!(
            "SELECT block, value FROM changes.Ledger.Events WHERE block BETWEEN 4094 AND 4095 ORDER BY block {direction} LIMIT 2"
        );
        let (plan, _statement) = session.prepare(&sql, Vec::new(), false).await.unwrap();
        let physical = datafusion::dataframe::DataFrame::new(session.state().clone(), plan)
            .create_physical_plan()
            .await
            .unwrap();
        let display =
            datafusion::physical_plan::displayable(physical.as_ref()).indent(true).to_string();
        assert!(
            !display.contains("SortExec") && !display.contains("FilterExec"),
            "{sql}: {display}"
        );
    }
    for sql in [
        format!("SELECT count(*) FROM {events} WHERE index IS NOT NULL"),
        format!("SELECT count(*) FROM {events} WHERE index IS NULL"),
        format!(
            "SELECT block, count(value) AS present FROM {events} WHERE index IS NOT NULL GROUP BY block ORDER BY block"
        ),
    ] {
        differential(&mut session, &sql, false).await;
    }
    // User statements over both relations answer as over their collected rows; a scan's value
    // is narrowed only where a projection directly above the scan reads it by path, never where
    // it is read whole or read by an operator between them, and each side of a join apart.
    let extrinsics =
        tests::rows(&mut session, "SELECT block, extrinsic, address, extensions FROM extrinsics WHERE block BETWEEN 4094 AND 4095")
            .await;
    let _ = reference.register_batch("extrinsics", extrinsics).unwrap();
    let amount = "address.tag";
    let mut narrowings = Vec::new();
    for (sql, narrowed) in [
        (
            format!(
                "SELECT block, index, value FROM {events} WHERE index IS NOT NULL ORDER BY block, index"
            ),
            vec![false],
        ),
        (
            format!(
                "SELECT block, index FROM {events} WHERE index IS NOT NULL AND value.phase.tag IS NOT NULL ORDER BY block, index"
            ),
            // reason: unnesting reads the complete value before filtering individual records.
            vec![false],
        ),
        (
            format!(
                "SELECT block, index, value FROM {events} WHERE index IS NOT NULL AND value.event.pallet IS NOT NULL ORDER BY block, index"
            ),
            vec![false],
        ),
        (
            "SELECT block, extrinsic, address, extensions FROM extrinsics WHERE block BETWEEN 4094 AND 4095 ORDER BY block, extrinsic"
                .into(),
            // reason: selecting every column reads the whole value struct without narrowing.
            vec![false],
        ),
        (
            format!(
                "SELECT a.block, a.index, a.value.event.pallet AS pallet, b.value.phase.tag AS phase FROM {events} a JOIN {events} b ON a.block = b.block AND a.index = b.index WHERE a.index IS NOT NULL ORDER BY a.block, a.index"
            ),
            // reason: each side unnests a whole list before the join consumes member paths.
            vec![false, false],
        ),
        (
            format!(
                "SELECT x.block, x.extrinsic, x.{amount} AS amount, e.index AS event, e.value FROM extrinsics x JOIN {events} e ON x.block = e.block WHERE e.index IS NOT NULL AND x.block BETWEEN 4094 AND 4095 ORDER BY x.block, x.extrinsic, e.index"
            ),
            vec![true, false],
        ),
        (
            format!(
                "SELECT value.event.pallet AS pallet, count(*) AS events FROM {events} WHERE index IS NOT NULL GROUP BY value.event.pallet ORDER BY pallet"
            ),
            vec![false],
        ),
        (
            format!(
                "SELECT address.\"Id\" AS signer, count(*) AS calls, max({amount}) AS amount FROM extrinsics WHERE block BETWEEN 4094 AND 4095 GROUP BY address.\"Id\" ORDER BY signer"
            ),
            vec![true],
        ),
    ] {
        differential(&mut session, &sql, false).await;
        let (plan, _statement) = session
            .prepare(&sql, Vec::new(), false)
            .await
            .unwrap();
        let physical = session.state().create_physical_plan(&plan).await.unwrap();
        let mut scans = Vec::new();
        let _ = datafusion::common::tree_node::TreeNode::apply(&physical, |plan| {
            if let Some(scan) = plan.downcast_ref::<history::Scan>() {
                scans.push(scan.source.selection.is_some());
            }
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        })
        .unwrap();
        scans.sort_unstable();
        let mut expected = narrowed;
        expected.sort_unstable();
        narrowings.push((sql, scans == expected, scans));
    }
    assert!(narrowings.iter().all(|(_, matches, _)| *matches), "{narrowings:#?}");
    let plan = session
        .prepare("SELECT block, extrinsic, address.\"Id\" AS signer, encode(from_ss58(address.\"Id\"), 'hex') AS signer_hex, address.\"Id\" AS address, value._0 AS amount FROM calls.Ledger.Store WHERE block BETWEEN 4094 AND 4095 AND address.\"Id\" IS NOT NULL ORDER BY amount DESC, block, extrinsic, call LIMIT 10", Vec::new(), false)
        .await.map(|(plan, _)| plan)
        .unwrap();
    let selected = datafusion::dataframe::DataFrame::new(session.state().clone(), plan)
        .collect()
        .await
        .unwrap();
    let selected = compute::concat_batches(&selected[0].schema(), &selected).unwrap();
    assert_eq!(selected.num_rows(), 1);
    assert!(selected.schema().field(2).metadata().is_empty());
    assert!(selected.schema().field(2).is_nullable());
    assert_eq!(
        ScalarValue::try_from_array(selected.column(2), 0).unwrap(),
        ScalarValue::Utf8(Some(addr_03.clone()))
    );
    assert_eq!(
        ScalarValue::try_from_array(selected.column(3), 0).unwrap(),
        ScalarValue::Utf8(Some("03".repeat(32)))
    );
    assert_eq!(
        ScalarValue::try_from_array(selected.column(5), 0).unwrap(),
        ScalarValue::UInt64(Some(u64::MAX))
    );
    let rows = tests::rows(
        &mut session,
        "SELECT call, pallet, name, encoded FROM calls WHERE block = 4094 AND name = 'Store' ORDER BY extrinsic, call",
    ).await;
    assert_eq!(rows.num_rows(), 3);
    assert_eq!(rows.schema().field(3).data_type(), &DataType::Binary);
    for row in 0..3 {
        assert_eq!(rows.column(0).as_primitive::<UInt32Type>().value(row), 0);
        assert_eq!(rows.column(1).as_string::<i32>().value(row), "Ledger");
        assert_eq!(rows.column(2).as_string::<i32>().value(row), "Store");
        assert_eq!(
            rows.column(3).as_binary::<i32>().value(row),
            Call::Ledger(Ledger::Store(u64::MAX)).encode()
        );
    }
    for (sql, expected) in [
        ("SELECT count(*) FROM items", 4),
        ("SELECT count(*) FROM items WHERE block = 4095", 0),
        ("SELECT count(address.\"Id\") FROM items", 1),
        ("SELECT count(*) FROM items a JOIN items b ON a.address.\"Id\" = b.address.\"Id\"", 1),
        ("SELECT count(*) FROM items WHERE address.\"Id\" IS NULL", 3),
        ("SELECT count(extensions) FROM items", 2),
        ("SELECT count(address) FROM items", 2),
    ] {
        assert_eq!(tests::count(&context, sql).await, expected, "{sql}");
    }
    for (sql, expected) in [
        (
            "SELECT count(*) FROM (SELECT unnest(value) AS value FROM changes.Ledger.Events WHERE block BETWEEN 4094 AND 4095) WHERE value.event.pallet = 'Ledger'",
            2,
        ),
        (
            "SELECT count(*) FROM (SELECT unnest(value) AS value FROM changes.Ledger.Events WHERE block BETWEEN 4094 AND 4095) WHERE value.event.pallet = 'Other'",
            1,
        ),
        ("SELECT count(*) FROM calls WHERE block = 4094 AND name = 'Empty'", 1),
        ("SELECT count(*) FROM extrinsics WHERE block BETWEEN 4094 AND 4095", 4),
        ("SELECT count(*) FROM \"Ledger\".\"Events\" WHERE array_length(value) = 0", 1),
        ("SELECT count(*) FROM \"Ledger\".\"Events\" VERSION AS OF 4094", 1),
        (
            "SELECT CAST(array_length(value) AS BIGINT) FROM \"Ledger\".\"Events\" VERSION AS OF 4094",
            3,
        ),
    ] {
        let rows = tests::rows(&mut session, sql).await;
        assert_eq!(rows.column(0).as_primitive::<Int64Type>().value(0), expected, "{sql}");
    }
}

/// The runtime declaring `declaration`, and its upgrade that narrows every `u64` to `u32`.
fn narrowed(declaration: v15::RuntimeMetadataV15) -> [Vec<u8>; 2] {
    let old = runtime::metadata_code(1, 1, declaration.clone().into());
    let mut updated = declaration;
    for ty in &mut updated.types.types {
        if ty.ty.type_def == scale_info::TypeDef::Primitive(scale_info::TypeDefPrimitive::U64) {
            ty.ty.type_def = scale_info::TypeDef::Primitive(scale_info::TypeDefPrimitive::U32);
        }
    }
    [old, runtime::metadata_code(1, 1, updated.into())]
}

/// A session at the closed genesis of a chain whose genesis state is `state`.
async fn genesis(
    state: BTreeMap<Vec<u8>, Vec<u8>>,
) -> (shukuzo_test_utils::directory::Scratch, Session) {
    let (directory, store, _, _, _) =
        tests::runtimes::setup(&[state], serde_json::json!({}), serde_json::json!({}), 0);
    assert_eq!(tests::close(&store), Some(0..=0));
    (directory, tests::session(&store, 64 << 20).await)
}

#[tokio::test]
async fn events_use_parent_runtime_at_genesis_and_upgrade() {
    let key = frame_decode::storage::encode_storage_key_prefix("Storage", "Events").to_vec();
    let declaration =
        metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>(), Vec::new());
    let [old, new] = narrowed(declaration);
    {
        let mut states: Vec<_> = [0, 17, 19]
            .into_iter()
            .map(|value| {
                let records = if value == 0 {
                    Vec::new()
                } else {
                    vec![EventRecord {
                        phase: Phase::ApplyExtrinsic(0),
                        event: Event::Ledger(LedgerEvent::Stored(value)),
                        topics: Vec::new(),
                    }]
                };
                BTreeMap::from([
                    (well_known_keys::CODE.to_vec(), old.clone()),
                    (key.clone(), records.encode()),
                ])
            })
            .collect();
        let _ = states[2].insert(well_known_keys::CODE.to_vec(), new.clone());
        let body = |value| {
            let mut bytes = Preamble::<(), (), ()>::Bare(4).encode();
            bytes.extend(Call::Ledger(Ledger::Store(value)).encode());
            vec![OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&bytes)).unwrap()]
        };
        let (_directory, store, _, _document) =
            tests::closed(states, [Vec::new(), body(17), body(19)], None, &[]);
        let mut session = tests::session(&store, 64 << 20).await;
        // reason: the upgrade is written at the head, so the head still executes the old code.
        let expected = 2;
        for from in [4094, 4095] {
            let sql = format!(
                "SELECT block, event.event.encoded AS value FROM (SELECT block, unnest(value) AS event FROM changes.Ledger.Events WHERE block BETWEEN {from} AND 4095) ORDER BY block"
            );
            let rows = tests::rows(&mut session, &sql).await;
            assert_eq!(rows.schema().field(1).data_type(), &DataType::Binary);
            let values: Vec<_> = rows
                .column(1)
                .as_binary::<i32>()
                .iter()
                .map(|value| value.unwrap().to_vec())
                .collect();
            let stored = if from == 4094 { vec![17, 19] } else { vec![19] };
            assert_eq!(
                values,
                stored
                    .into_iter()
                    .map(|value| Event::Ledger(LedgerEvent::Stored(value)).encode())
                    .collect::<Vec<_>>()
            );
        }
        for sql in [
            "SELECT block, value._0 FROM events.Ledger.Stored WHERE block BETWEEN 4094 AND 4095 ORDER BY block, event",
            "SELECT block, value._0 FROM calls.Ledger.Store WHERE block BETWEEN 4094 AND 4095 ORDER BY block, extrinsic, call",
        ] {
            let rows = tests::rows(&mut session, sql).await;
            assert_eq!(
                rows.column(1).as_primitive::<arrow::datatypes::UInt64Type>().values(),
                &[17, 19]
            );
            assert_eq!(rows.num_rows(), expected, "{sql}");
        }
        for sql in [
            "SELECT block, unnest(value) AS value FROM Ledger.Events",
            "SELECT block, unnest(value) AS value FROM Ledger.Events VERSION AS OF 4095",
        ] {
            let rows = tests::rows(&mut session, sql).await;
            assert_eq!(rows.num_rows(), 1, "{sql}");
            let block = rows.column_by_name("block").unwrap().as_primitive::<UInt32Type>();
            assert_eq!(block.value(0), 4095, "{sql}");
            assert!(block.is_valid(0), "{sql}");
            let record = rows.column_by_name("value").unwrap().as_struct();
            assert!(record.is_valid(0), "{sql}");
            let phase = record.column_by_name("phase").unwrap().as_struct();
            assert!(phase.is_valid(0), "{sql}");
            assert_eq!(
                phase.column_by_name("tag").unwrap().as_string::<i32>().value(0),
                "ApplyExtrinsic"
            );
            let applied = phase.column_by_name("ApplyExtrinsic").unwrap();
            assert!(applied.is_valid(0), "{sql}");
            assert_eq!(applied.as_primitive::<UInt32Type>().value(0), 0);
            for name in ["Finalization", "Initialization"] {
                assert!(phase.column_by_name(name).is_none(), "{sql}: {name}");
            }
            let event = record.column_by_name("event").unwrap().as_struct();
            assert!(event.is_valid(0), "{sql}");
            assert_eq!(
                event.column_by_name("pallet").unwrap().as_string::<i32>().value(0),
                "Ledger"
            );
            assert_eq!(event.column_by_name("name").unwrap().as_string::<i32>().value(0), "Stored");
            assert_eq!(
                event.column_by_name("encoded").unwrap().as_binary::<i32>().value(0),
                Event::Ledger(LedgerEvent::Stored(19)).encode()
            );
            let topics = record.column_by_name("topics").unwrap().as_list::<i32>();
            assert!(topics.is_valid(0), "{sql}");
            assert_eq!(topics.value_length(0), 0, "{sql}");
        }
        let rows = tests::rows(
            &mut session,
            "SELECT value._0 FROM events.Ledger.Stored VERSION AS OF 4095 WHERE block = 4095",
        )
        .await;
        assert_eq!(rows.column(0).as_primitive::<arrow::datatypes::UInt64Type>().values(), &[19]);
    }
    let state = BTreeMap::from([
        (well_known_keys::CODE.to_vec(), old),
        (key, Vec::<EventRecord>::new().encode()),
    ]);
    let (_directory, mut session) = genesis(state).await;
    for (sql, expected) in [
        (
            "SELECT count(*) FROM (SELECT unnest(value) AS value FROM changes.Ledger.Events WHERE block = 0) WHERE value.event.pallet = 'Ledger'",
            0,
        ),
        ("SELECT count(*) FROM extrinsics", 0),
        (
            "SELECT count(*) FROM changes.Ledger.Events WHERE block = 0 AND array_length(value) = 0",
            1,
        ),
        ("SELECT count(*) FROM \"Ledger\".\"Events\" WHERE array_length(value) = 0", 1),
        (
            "SELECT count(*) FROM \"Ledger\".\"Events\" VERSION AS OF 0 WHERE array_length(value) = 0",
            1,
        ),
    ] {
        let rows = tests::rows(&mut session, sql).await;
        assert_eq!(rows.column(0).as_primitive::<Int64Type>().value(0), expected, "{sql}");
    }
}

#[tokio::test]
async fn historical_events_follow_the_selected_prefix() {
    let old_key = frame_decode::storage::encode_storage_key_prefix("Storage", "Events").to_vec();
    let new_key = frame_decode::storage::encode_storage_key_prefix("Moved", "Events").to_vec();
    let old = metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>(), Vec::new());
    let mut new = old.clone();
    new.pallets[0].storage.as_mut().unwrap().prefix = "Moved".into();
    let old = runtime::metadata_code(1, 1, old.into());
    let new = runtime::metadata_code(1, 1, new.into());
    let records = |value| {
        vec![EventRecord {
            phase: Phase::ApplyExtrinsic(0),
            event: Event::Ledger(LedgerEvent::Stored(value)),
            topics: Vec::new(),
        }]
        .encode()
    };
    let states = vec![
        BTreeMap::from([(well_known_keys::CODE.to_vec(), old), (old_key.clone(), records(1))]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), new.clone()), (old_key, records(2))]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), new), (new_key, records(3))]),
    ];
    let (_directory, store, _, _) = tests::closed(states, Default::default(), None, &[]);
    let mut session = tests::session(&store, 64 << 20).await;
    for (block, expected) in [(4094, 2), (4095, 3)] {
        let sql = format!(
            "SELECT event.event.encoded AS value FROM (SELECT unnest(value) AS event FROM changes.Ledger.Events WHERE block = {block})"
        );
        let rows = tests::rows(&mut session, &sql).await;
        assert_eq!(
            rows.column(0).as_binary::<i32>().value(0),
            Event::Ledger(LedgerEvent::Stored(expected)).encode()
        );
    }
    let rows = tests::rows(
        &mut session,
        "SELECT count(*) FROM (SELECT unnest(value) AS value FROM changes.Ledger.Events WHERE block = 4095)",
    )
    .await;
    assert_eq!(rows.column(0).as_primitive::<Int64Type>().value(0), 1);
}

#[tokio::test]
async fn extrinsics_block_filter_decodes_only_the_located_units() {
    let body = |value| {
        let mut encoded = Preamble::<(), (), ()>::Bare(4).encode();
        encoded.extend(Call::Ledger(Ledger::Store(value)).encode());
        OpaqueExtrinsic::from_bytes(&encoded.encode()).unwrap()
    };
    let runtime = runtime::metadata_code(
        1,
        1,
        metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>(), Vec::new()).into(),
    );
    let states = vec![BTreeMap::from([(well_known_keys::CODE.to_vec(), runtime.clone())]); 4];
    let (_directory, store, proven, _document) = tests::bootstrapped(
        runtime,
        states,
        [Vec::new(), (0..4096).map(body).collect(), vec![body(999_999)], vec![body(999_999)]],
        &tests::Setup { format: None, snapshots: &[], close: true },
    );
    let entry = Entry::Extrinsics;
    let changes =
        shukuzo_store::file::Kind::Storage(shukuzo_store::file::Storage::Changes(entry.clone()));
    let (rows, _source_charge) = store
        .files(Some(core::slice::from_ref(&entry)), 4093, 4096)
        .unwrap()
        .into_iter()
        .filter(|shukuzo_store::testing::KeptFile { kind, from: _, file: _ }| *kind == changes)
        .find_map(|shukuzo_store::testing::KeptFile { kind, from, file: _ }| {
            let mut input = store.pin(&kind, from).unwrap().reader().unwrap();
            let shukuzo_store::file::ReadFile { kind: _, range, rows, charge } =
                shukuzo_store::file::read_selected_test(
                    &mut input,
                    store.chain(),
                    proven.budget().unwrap(),
                    (&kind, from),
                )
                .unwrap();
            let shukuzo_store::file::Range::Changes(range) = range else {
                panic!("body changes range");
            };
            if range.contains(&4095) { Some((rows, charge)) } else { None }
        })
        .unwrap();
    // The fourth authenticated body equals the third, so reuse its canonical native rows.
    let rows = rows
        .iter()
        .filter(|row| row.block == 4095)
        .map(|row| {
            let mut key = row.key().to_vec();
            key[..4].copy_from_slice(&4096_u32.to_be_bytes());
            shukuzo_store::file::Row::try_new(&key, 4096, row.payload(), 8 << 20).unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(rows.len(), 1);
    for (storage, range) in [
        (
            shukuzo_store::file::Storage::Snapshot(entry.clone()),
            shukuzo_store::file::Range::Snapshot(4096),
        ),
        (
            shukuzo_store::file::Storage::Changes(entry.clone()),
            shukuzo_store::file::Range::Changes(4096..=4096),
        ),
    ] {
        let kind = shukuzo_store::file::Kind::Storage(storage);
        let _ = shukuzo_store::close::testing::record_rows(
            &store,
            &kind,
            &range,
            &rows,
            proven.budget().unwrap(),
        )
        .unwrap();
        let _ = store.pin(&kind, 4096).unwrap();
        let mut session = tests::session(&store, 64 << 20).await;
        let full = tests::rows(
            &mut session,
            "EXPLAIN ANALYZE SELECT count(*) FROM extrinsics WHERE block BETWEEN 4094 AND 4096",
        )
        .await;
        // reason: pages are shared through the store's cache, so a page another read decoded
        // counts as cached.
        let full = ["payloads_read", "payloads_cached"]
            .map(|name| tests::point_read::counters(&full, name));
        assert!(
            full.iter().all(|counts| !counts.is_empty()),
            "extrinsics must expose native read counters"
        );
        let full = full.iter().flatten().sum::<f64>();
        assert!(full > 1.0, "the test data must occupy several native payload units: {full}");
        let selected = tests::rows(
            &mut session,
            "EXPLAIN ANALYZE SELECT count(*) FROM extrinsics WHERE block = 4095",
        )
        .await;
        let selected = ["payloads_read", "payloads_cached"]
            .map(|name| tests::point_read::counters(&selected, name));
        assert!(
            selected.iter().all(|counts| !counts.is_empty()),
            "selected block must expose native read counters"
        );
        let selected = selected.iter().flatten().sum::<f64>();
        // reason: block 4095's one body is one entry on one Keys page, decoded or taken from the
        // store's cache, where the full scan reads every page of block 4094's 4096 bodies.
        assert_eq!(selected, 1.0, "the located block reads only its own page");
        assert!(selected < full);
        for (filter, expected) in [
            (" WHERE block BETWEEN 4094 AND 4096", 4098),
            (" WHERE block = 4094", 4096),
            (" WHERE block = 4095", 1),
            (" WHERE block = 4096", 1),
        ] {
            let row =
                tests::rows(&mut session, &format!("SELECT count(*) FROM extrinsics{filter}"))
                    .await;
            assert_eq!(row.column(0).as_primitive::<Int64Type>().value(0), expected);
        }
        let row = tests::rows(
            &mut session,
            "SELECT extrinsic, value._0 FROM calls.Ledger.Store WHERE block = 4095",
        )
        .await;
        assert_eq!(row.num_rows(), 1);
        assert_eq!(row.column(0).as_primitive::<UInt32Type>().value(0), 0);
        assert_eq!(row.column(1).as_primitive::<arrow::datatypes::UInt64Type>().value(0), 999_999);
    }
}

struct TestBody {
    body: DeclaredBody,
    signer: Signer,
}

impl TestBody {
    fn new(metadata: &frame_metadata::RuntimeMetadata) -> Self {
        let runtime = Runtime::read(metadata).unwrap();
        let raw = shukuzo_core::extrinsic::table::envelope(&runtime).unwrap();
        let mut compiler = Compiler::new(&runtime);
        let (address_tree, address_info) = compiler.address(raw.components[0]).unwrap();
        let sig_tree = compiler.tree(raw.components[1]).unwrap();
        let call_tree = compiler.tree(raw.components[2]).unwrap();
        let mut versions = Vec::with_capacity(raw.versions.len());
        for (version, members) in &raw.versions {
            let mut trees = Vec::with_capacity(members.len());
            for (name, id) in members {
                trees.push((name.clone(), compiler.tree(*id).unwrap()));
            }
            versions.push((*version, trees));
        }
        let wire = compiler
            .finish(Envelope {
                general: raw.general,
                components: [address_tree, sig_tree, call_tree],
                versions,
            })
            .unwrap();
        let store_outer = |kind, id| {
            let bytes = shukuzo_core::decode::program::walk::encode(
                kind,
                &runtime.outer_tree(id).unwrap(),
                |_| Ok(Vec::new()),
            )
            .unwrap();
            shukuzo_core::decode::program::walk::Stored::read(
                &bytes,
                &mut shukuzo_core::memory::Charge::default(),
            )
            .unwrap()
        };
        let outer = [
            runtime.outer()[0].map(|id| store_outer(shukuzo_core::schema::OuterEnum::Call, id)),
            runtime.outer()[1].map(|id| store_outer(shukuzo_core::schema::OuterEnum::Event, id)),
        ];
        let outer_refs = [outer[0].as_ref(), outer[1].as_ref()];
        let mut charge = shukuzo_core::memory::Charge::default();
        let align = |name: &str, tree: &Tree, charge: &mut shukuzo_core::memory::Charge| {
            let binding = shukuzo_core::decode::program::declared::Binding {
                tree,
                definitions: &wire.definitions,
                outer: outer_refs,
            };
            let decl = Declaration::bound(name, &binding, charge).unwrap();
            Domain::new_charged(&[decl], charge).unwrap().field().as_ref().clone()
        };
        let address = align("address", &wire.root.components[0], &mut charge).with_nullable(true);
        let extensions = if wire.root.versions.is_empty() {
            Field::new("extensions", DataType::Null, true)
        } else {
            let mut fields = vec![Field::new("tag", DataType::Utf8, false)];
            for (version, declared) in &wire.root.versions {
                let record = Tree::Record(
                    declared.iter().map(|(name, ty)| (Some(name.clone()), ty.clone())).collect(),
                );
                fields.push(align(&version.to_string(), &record, &mut charge).with_nullable(true));
            }
            Field::new("extensions", DataType::Struct(Fields::from(fields)), true)
        };
        let selected = Fields::from(vec![address, extensions]);
        let body = DeclaredBody::compile(
            &wire,
            outer_refs,
            selected,
            shukuzo_core::ss58::Format::bind(42),
            &mut charge,
        )
        .unwrap();
        let address_binding = shukuzo_core::decode::program::declared::Binding {
            tree: &wire.root.components[0],
            definitions: &wire.definitions,
            outer: outer_refs,
        };
        let signer = Signer::try_new(
            &wire.root,
            address_info.signer().map(|_| &address_binding),
            &mut charge,
        )
        .unwrap();
        Self { body, signer }
    }

    fn signed_account<'a>(
        &self,
        encoded: &'a [u8],
        charge: &mut shukuzo_core::memory::Charge,
    ) -> Result<Option<&'a [u8]>, shukuzo_core::extrinsic::ExtrinsicError> {
        self.signer.account(&mut Payload::encoded(encoded)?, charge)
    }

    fn rows(
        &self,
        encoded: &[Option<&[u8]>],
        charge: &mut shukuzo_core::memory::Charge,
    ) -> ArrayRef {
        let decoded = self.body.decode(encoded, charge).unwrap();
        let base = decoded.as_struct();
        let mut accounts = FixedSizeBinaryBuilder::with_capacity(encoded.len(), 32);
        for item in encoded {
            match item.and_then(|bytes| self.signed_account(bytes, charge).unwrap()) {
                Some(bytes) => accounts.append_value(bytes).unwrap(),
                None => accounts.append_null(),
            }
        }
        let mut fields: Vec<_> = base.fields().iter().cloned().collect();
        fields.push(Arc::new(Field::new("signed_account", DataType::FixedSizeBinary(32), true)));
        let mut columns = base.columns().to_vec();
        columns.push(Arc::new(accounts.finish()));
        Arc::new(
            StructArray::try_new(Fields::from(fields), columns, base.nulls().cloned()).unwrap(),
        )
    }
}

async fn address_query(
    types: &TestBody,
    block: u32,
    extrinsics: &[Vec<u8>],
    sql: &str,
) -> RecordBatch {
    let encoded: Vec<Option<&[u8]>> =
        extrinsics.iter().map(|extrinsic| Some(extrinsic.as_slice())).collect();
    let count = u32::try_from(extrinsics.len()).unwrap();
    let blocks: ArrayRef = Arc::new(UInt32Array::from(vec![block; extrinsics.len()]));
    let values = types.rows(&encoded, &mut shukuzo_core::memory::Charge::default());
    let mut columns: Vec<(&str, ArrayRef)> =
        vec![("block", blocks), ("extrinsic", Arc::new(UInt32Array::from_iter_values(0..count)))];
    columns.extend(
        values
            .as_struct()
            .fields()
            .iter()
            .zip(values.as_struct().columns())
            .map(|(field, column)| (field.name().as_str(), Arc::clone(column))),
    );
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    let context = datafusion::prelude::SessionContext::new();
    let _ = context.register_batch("items", batch).unwrap();
    tests::runtimes::collect(&context, sql).await
}

async fn signed_accounts(
    types: &TestBody,
    block: u32,
    extrinsics: &[Vec<u8>],
    sql: &str,
) -> Vec<(u32, Option<Vec<u8>>)> {
    let batch = address_query(types, block, extrinsics, sql).await;
    assert_eq!(batch.column(1).data_type(), &DataType::FixedSizeBinary(32));
    let accounts = batch.column(1).as_fixed_size_binary();
    (0..batch.num_rows())
        .map(|row| {
            let index = batch.column(0).as_primitive::<UInt32Type>().value(row);
            let bytes = accounts.is_valid(row).then(|| accounts.value(row).to_vec());
            (index, bytes)
        })
        .collect()
}

async fn address_filter(
    types: &TestBody,
    block: u32,
    extrinsics: &[Vec<u8>],
    arm: &str,
    at: u32,
    bytes: &[u8],
) {
    let field = format!(r#"address."{arm}""#);
    let sql =
        format!("SELECT extrinsic, {field} FROM items WHERE {field} = X'{}'", hex::encode(bytes));
    let batch = address_query(types, block, extrinsics, &sql).await;
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(batch.column(0).as_primitive::<UInt32Type>().value(0), at);
    match (arm, ScalarValue::try_from_array(batch.column(1), 0).unwrap()) {
        ("Raw", ScalarValue::Binary(Some(value)))
        | ("Address32", ScalarValue::FixedSizeBinary(32, Some(value))) => assert_eq!(value, bytes),
        other => panic!("expected address bytes, got {other:?}"),
    }
}

/// Finney's extrinsic 9 carries a Raw address. The complete payload is queryable.
#[tokio::test]
async fn finalized_raw_address_is_not_a_signed_account() {
    let (_, extrinsics, metadata) = raw_signer::block();
    let types = TestBody::new(&metadata.1);
    let actual = signed_accounts(
        &types,
        raw_signer::NUMBER,
        &extrinsics,
        "SELECT extrinsic, signed_account FROM items ORDER BY extrinsic",
    )
    .await;
    let expected: Vec<_> = (0..)
        .zip(&extrinsics)
        .map(|(index, encoded)| {
            let account = types
                .signed_account(encoded, &mut shukuzo_core::memory::Charge::default())
                .unwrap();
            (index, account.map(<[u8]>::to_vec))
        })
        .collect();
    assert_eq!(actual, expected);
    assert_eq!(
        actual.iter().map(|(_, account)| account.is_some()).collect::<Vec<_>>(),
        [[false; 3].as_slice(), &[true; 6], &[false, true, true]].concat()
    );
    assert_eq!(actual[raw_signer::RAW].1, None);
    let selected = signed_accounts(
        &types,
        raw_signer::NUMBER,
        &extrinsics,
        &format!(
            "SELECT extrinsic, signed_account FROM items WHERE signed_account = X'{}'",
            hex::encode(raw_signer::ACCOUNT)
        ),
    )
    .await;
    assert_eq!(selected, []);
    let mut bytes = &extrinsics[raw_signer::RAW][..];
    let _ = Compact::<u32>::decode(&mut bytes).unwrap();
    assert_eq!(bytes[..2], [0x84, 2]);
    let raw = Vec::<u8>::decode(&mut &bytes[2..]).unwrap();
    assert_eq!(raw.len(), 3179);
    assert_eq!(raw[..32], raw_signer::ACCOUNT);
    address_filter(&types, raw_signer::NUMBER, &extrinsics, "Raw", raw_signer::RAW as u32, &raw)
        .await;
}

/// Only an active Id carries the account. Other address payloads retain their exact bytes.
#[tokio::test]
async fn signed_account_reads_each_address_form() {
    let declared: frame_metadata::RuntimeMetadataPrefixed =
        metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>(), Vec::new()).into();
    let types = TestBody::new(&declared.1);
    let account = [[5; 16], [6; 16]].concat();
    let encode = |preamble: Preamble<MultiAddress<AccountId32, u32>, [u8; 64], ()>| {
        let mut payload = preamble.encode();
        payload.extend(Call::Ledger(Ledger::Empty).encode());
        payload.encode()
    };
    let extrinsics: Vec<Vec<u8>> = [
        Preamble::Signed(MultiAddress::Id(AccountId32::new([5; 32])), [9; 64], ()),
        Preamble::Signed(MultiAddress::Raw(account.clone()), [9; 64], ()),
        Preamble::Signed(MultiAddress::Raw([&account[..], &[7; 9]].concat()), [9; 64], ()),
        Preamble::Signed(MultiAddress::Address32([6; 32]), [9; 64], ()),
        Preamble::Bare(4),
    ]
    .into_iter()
    .map(encode)
    .collect();
    let actual = signed_accounts(
        &types,
        4094,
        &extrinsics,
        "SELECT extrinsic, signed_account FROM items ORDER BY extrinsic",
    )
    .await;
    let expected: Vec<_> = (0..).zip([Some(vec![5; 32]), None, None, None, None]).collect();
    for (position, arm, payload) in [
        (1, "Raw", account.clone()),
        (2, "Raw", [&account[..], &[7; 9]].concat()),
        (3, "Address32", vec![6; 32]),
    ] {
        address_filter(&types, 4094, &extrinsics, arm, position, &payload).await;
        let sql = format!(
            "SELECT extrinsic, signed_account FROM items WHERE signed_account = X'{}'",
            hex::encode(&payload[..32])
        );
        assert_eq!(signed_accounts(&types, 4094, &extrinsics, &sql).await, []);
    }
    assert_eq!(actual, expected);
    for (encoded, (_, account)) in extrinsics.iter().zip(&expected) {
        assert_eq!(
            types.signed_account(encoded, &mut shukuzo_core::memory::Charge::default()).unwrap(),
            account.as_deref()
        );
    }
    for preamble in [
        Preamble::Signed(MultiAddress::Raw(account[..31].to_vec()), [9; 64], ()),
        Preamble::Signed(MultiAddress::Raw(Vec::new()), [9; 64], ()),
        Preamble::Signed(MultiAddress::Address20([6; 20]), [9; 64], ()),
        Preamble::Signed(MultiAddress::Index(5), [9; 64], ()),
    ] {
        let encoded = encode(preamble);
        let rows = types.rows(&[Some(&encoded)], &mut shukuzo_core::memory::Charge::default());
        assert!(rows.as_struct().column_by_name("signed_account").unwrap().is_null(0));
        assert_eq!(
            types.signed_account(&encoded, &mut shukuzo_core::memory::Charge::default()).unwrap(),
            None
        );
    }
}

#[tokio::test]
async fn selected_signed_account_is_null_for_an_index_address() {
    let metadata = metadata(scale_info::meta_type::<MultiAddress<AccountId32, u32>>(), Vec::new());
    let blob = runtime::metadata_code(
        1,
        1,
        frame_metadata::RuntimeMetadataPrefixed(
            frame_metadata::META_RESERVED,
            frame_metadata::RuntimeMetadata::V15(metadata),
        ),
    );
    let states =
        (0..3).map(|_| BTreeMap::from([(well_known_keys::CODE.to_vec(), blob.clone())])).collect();
    let bodies = [
        Preamble::<MultiAddress<AccountId32, u32>, [u8; 64], ()>::Signed(
            MultiAddress::Id(AccountId32::new([3; 32])),
            [9; 64],
            (),
        ),
        Preamble::Signed(MultiAddress::Index(5), [9; 64], ()),
    ]
    .into_iter()
    .map(|preamble| {
        let mut payload = preamble.encode();
        payload.extend(Call::Ledger(Ledger::Empty).encode());
        OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&payload)).unwrap()
    })
    .collect();
    let (_directory, store, _, _document) =
        tests::imported(states, [Vec::new(), bodies, Vec::new()], Some(42), &[], false);
    let mut session = tests::session(&store, 64 << 20).await;
    let answered = tests::rows(
        &mut session,
        "SELECT extrinsic FROM extrinsics WHERE block BETWEEN 4094 AND 4095 ORDER BY extrinsic",
    )
    .await;
    assert_eq!(answered.column(0).as_primitive::<UInt32Type>().values(), &[0, 1]);
    let rows = tests::rows(
        &mut session,
        "SELECT address.\"Id\" FROM extrinsics WHERE block BETWEEN 4094 AND 4095 ORDER BY extrinsic",
    )
    .await;
    let accounts = rows.column(0).as_string::<i32>();
    assert_eq!(accounts.len(), 2);
    assert_eq!(
        accounts.value(0),
        sp_core::crypto::Ss58Codec::to_ss58check_with_version(
            &AccountId32::new([3; 32]),
            42_u16.into(),
        )
    );
    assert!(accounts.is_null(1));
}

#[tokio::test]
async fn filter_preserves_block_order() {
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), tests::code(Vec::new()))]);
    let extrinsic = OpaqueExtrinsic::from_bytes(&vec![4_u8, 0, 1].encode()).unwrap();
    let (_directory, store, _, _) = tests::closed(
        vec![state.clone(), state.clone(), state],
        [Vec::new(), vec![extrinsic.clone(), extrinsic.clone()], vec![extrinsic]],
        None,
        &[],
    );
    let session = tests::session(&store, 64 << 20).await;
    let sql = "SELECT block FROM extrinsics WHERE block BETWEEN 4094 AND 4095 AND extrinsic = 1 ORDER BY block DESC LIMIT 1";
    let (plan, stream) = tests::executed(&session, sql).await;
    let display = datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
    assert!(!display.contains("SortExec"), "{display}");
    let batches = datafusion::physical_plan::common::collect(stream).await.unwrap();
    let rows = compute::concat_batches(&plan.schema(), &batches).unwrap();
    assert_eq!(rows.column(0).as_primitive::<UInt32Type>().values(), &[4094]);
}

async fn assert_body_ordering(runtime: &[u8], key: &[u8]) {
    let mut values = [None; 35];
    values[3] = Some(17_u64);
    values[5] = Some(19);
    let states = values
        .iter()
        .map(|value| {
            let records: Vec<_> = value
                .iter()
                .map(|&value| EventRecord {
                    phase: Phase::ApplyExtrinsic(0),
                    event: Event::Ledger(LedgerEvent::Stored(value)),
                    topics: Vec::new(),
                })
                .collect();
            BTreeMap::from([
                (well_known_keys::CODE.to_vec(), runtime.to_vec()),
                (key.to_vec(), records.encode()),
            ])
        })
        .collect();
    let bodies = values.map(|value| {
        value
            .into_iter()
            .map(|value| {
                let mut payload = Preamble::<(), (), ()>::Bare(4).encode();
                payload.extend(Call::Ledger(Ledger::Store(value)).encode());
                OpaqueExtrinsic::from_bytes(&payload.encode()).unwrap()
            })
            .collect()
    });
    let (_directory, store, _, _) = tests::bootstrapped(
        runtime.to_vec(),
        states,
        bodies,
        &tests::Setup { format: None, snapshots: &[], close: false },
    );
    assert_eq!(tests::close(&store), Some(4096..=4127));
    let mut session = tests::session(&store, 64 << 20).await;
    session
        .state_mut()
        .config_mut()
        .options_mut()
        .set("datafusion.execution.batch_size", "3")
        .unwrap();
    for (relation, position) in [
        ("calls.Ledger.Store", "extrinsic"),
        ("events.Ledger.Stored", "event"),
        ("extrinsics", "extrinsic"),
    ] {
        let value = if relation == "extrinsics" {
            "CAST(block - 4079 AS BIGINT UNSIGNED)"
        } else {
            "value._0"
        };
        let base = format!(
            "SELECT block, {position}, {value} AS value FROM {relation} WHERE block BETWEEN 4096 AND 4098"
        );
        let (plan, _statement) =
            session.prepare(&format!("{base} ORDER BY block"), Vec::new(), false).await.unwrap();
        let schema = Arc::new(plan.schema().as_arrow().clone());
        let batches = datafusion::dataframe::DataFrame::new(session.state().clone(), plan)
            .collect()
            .await
            .unwrap();
        assert!(batches.iter().all(|batch| batch.num_rows() <= 3));
        // reason: source batches may end at a block, while downstream batches can combine blocks.
        let mut coalescer = compute::BatchCoalescer::new(Arc::clone(&schema), 3);
        for batch in batches {
            coalescer.push_batch(batch).unwrap();
        }
        coalescer.finish_buffered_batch().unwrap();
        let batches: Vec<_> = core::iter::from_fn(|| coalescer.next_completed_batch()).collect();
        assert!(
            batches.iter().any(|batch| {
                let blocks = batch.column(0).as_primitive::<UInt32Type>();
                blocks.len() > 1 && blocks.value(0) != blocks.value(blocks.len() - 1)
            }),
            "{relation}: no batch crossed the empty block"
        );
        let all = compute::concat_batches(&schema, &batches).unwrap();
        assert_eq!(all.num_rows(), 2);
        assert_eq!(all.column(0).as_primitive::<UInt32Type>().values().as_ref(), &[4096, 4098]);
        assert_eq!(all.column(1).as_primitive::<UInt32Type>().values().as_ref(), &[0, 0]);
        assert_eq!(
            all.column(2).as_primitive::<arrow::datatypes::UInt64Type>().values(),
            &[17, 19]
        );
        for direction in ["ASC", "DESC"] {
            let ordered = if direction == "ASC" {
                all.clone()
            } else {
                compute::take_record_batch(&all, &UInt32Array::from(vec![1, 0])).unwrap()
            };
            for (limit, offset) in [(0, 0_usize), (1, 0), (1, 1), (2, 0), (2, 1), (3, 0), (1, 2)] {
                let sql =
                    format!("{base} ORDER BY block {direction} LIMIT {limit} OFFSET {offset}");
                let (plan, _statement) = session.prepare(&sql, Vec::new(), false).await.unwrap();
                let physical = session.state().create_physical_plan(&plan).await.unwrap();
                let display = datafusion::physical_plan::displayable(physical.as_ref())
                    .indent(true)
                    .to_string();
                assert!(!display.contains("FilterExec"), "{sql}: {display}");
                if relation == "extrinsics" {
                    assert!(!display.contains("SortExec"), "{sql}: {display}");
                }
                let batches =
                    datafusion::physical_plan::collect(physical, session.state().task_ctx())
                        .await
                        .unwrap();
                let actual = compute::concat_batches(&schema, &batches).unwrap();
                let start = offset.min(ordered.num_rows());
                let length = limit.min(ordered.num_rows() - start);
                assert_eq!(actual.columns(), ordered.slice(start, length).columns(), "{sql}");
            }
        }
    }
}

#[tokio::test]
async fn reversed_body_ordinals() {
    let runtime = runtime::metadata_code(
        1,
        1,
        calling::<wire::InnerV1, wire::OuterV1>(
            scale_info::meta_type::<MultiAddress<AccountId32, u32>>(),
            Vec::new(),
        )
        .into(),
    );
    let state = BTreeMap::from([(well_known_keys::CODE.to_vec(), runtime)]);
    let leaves = [7, 13].map(|value| wire::OuterV1::Ledger(wire::InnerV1::Store(value)));
    let mut bytes = Preamble::<(), (), ()>::Bare(4).encode();
    wire::OuterV1::Ledger(wire::InnerV1::Batch(Vec::from(leaves))).encode_to(&mut bytes);
    let body = OpaqueExtrinsic::from_bytes(&bytes.encode()).unwrap();
    let hash = hex::encode(sp_core::hashing::blake2_256(&body.encode()));
    let (_directory, store, _, _) = tests::closed(
        vec![state; 3],
        [Vec::new(), vec![body.clone(); 3], vec![body; 3]],
        None,
        &[],
    );
    let session = tests::session(&store, 64 << 20).await;
    for filter in [String::new(), format!("AND hash = X'{hash}'")] {
        let sql = format!(
            "SELECT block, extrinsic FROM extrinsics WHERE block BETWEEN 4093 AND 4095 {filter} ORDER BY block DESC, extrinsic DESC LIMIT 2"
        );
        let rows = tests::ordered_rows(&session, &sql).await;
        assert_eq!(rows.column(1).as_primitive::<UInt32Type>().values(), &[2, 1]);
    }
    for (source, extrinsics, calls) in [
        ("calls", [2, 2, 2, 1, 1], [2, 1, 0, 2, 1]),
        ("calls.Ledger.Store", [2, 2, 1, 1, 0], [2, 1, 2, 1, 2]),
    ] {
        let session = tests::session(&store, 64 << 20).await;
        let sql = format!(
            "SELECT block, extrinsic, call FROM {source} WHERE block BETWEEN 4094 AND 4095 ORDER BY block DESC, extrinsic DESC, call DESC LIMIT 5"
        );
        let rows = tests::ordered_rows(&session, &sql).await;
        assert_eq!(rows.column(1).as_primitive::<UInt32Type>().values(), &extrinsics);
        assert_eq!(rows.column(2).as_primitive::<UInt32Type>().values(), &calls);
        assert_eq!(session.control().blocks_read(), 1, "{sql}");
    }
}
