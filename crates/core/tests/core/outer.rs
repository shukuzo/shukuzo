//! The runtime's call and event enums are opaque values wherever they occur: the pallet and
//! variant their index bytes select, the bytes as the chain holds them and the identity of the
//! metadata they decode under.
use crate::extrinsic::table::runtimes;
use crate::support::decode::column;
use arrow::array::{
    Array as _, ArrayRef, AsArray as _, BinaryArray, FixedSizeBinaryArray, StringViewArray,
    StructArray, make_array,
};
use arrow::datatypes::DataType;
use core::ops::ControlFlow;
use frame_decode::extrinsics::decode_extrinsic;
use frame_decode::storage::StorageTypeInfo as _;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed, v14, v15, v16};
use parity_scale_codec::{Compact, Decode as _, DecodeAll as _, Encode};
use scale_info::form::PortableForm;
use scale_info::{MetaType, TypeDef, TypeInfo, meta_type};
use shukuzo_core::decode::DecodeError;
use shukuzo_core::decode::program::Program;
use shukuzo_core::encode;
use shukuzo_core::encode::EncodeError;
use shukuzo_core::extrinsic::table::Table;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::{Schema, SchemaError};
use shukuzo_test_utils::vectors::protected;
use std::collections::BTreeMap;
use std::sync::Arc;

/// The pallet, name, encoded bytes and metadata identity of the outer enum value at `row`.
pub fn members(value: &ArrayRef, row: usize) -> (String, String, Vec<u8>, [u8; 32]) {
    let value = value.as_struct();
    let member = |name| value.column_by_name(name).unwrap();
    (
        member("pallet").as_string_view().value(row).to_owned(),
        member("name").as_string_view().value(row).to_owned(),
        member("encoded").as_binary::<i32>().value(row).to_vec(),
        member("metadata_identity").as_fixed_size_binary().value(row).try_into().unwrap(),
    )
}

/// The protected Finney V16 metadata and the identity a store gives it.
fn finney() -> (Arc<RuntimeMetadataPrefixed>, [u8; 32]) {
    let bytes = protected("shapes/finney/metadata.scale");
    (
        Arc::new(RuntimeMetadataPrefixed::decode_all(&mut bytes.as_slice()).unwrap()),
        sp_crypto_hashing::blake2_256(&bytes),
    )
}

/// The call bytes of every protected Finney body, with the pallet and call frame-decode names.
fn finney_calls(metadata: &RuntimeMetadata) -> Vec<(String, String, Vec<u8>)> {
    let RuntimeMetadata::V16(metadata) = metadata else { panic!("Finney V16") };
    let mut calls = Vec::new();
    for number in [8_870_129, 8_870_204, 8_874_603] {
        let vector: serde_json::Value =
            serde_json::from_slice(&protected(format!("shapes/finney/{number}.json"))).unwrap();
        for body in vector["body"].as_array().unwrap() {
            let bytes = hex::decode(body.as_str().unwrap()).unwrap();
            let decoded =
                decode_extrinsic(&mut bytes.as_slice(), metadata, &metadata.types).unwrap();
            calls.push((
                decoded.pallet_name().to_owned(),
                decoded.call_name().to_owned(),
                bytes[decoded.call_data_range()].to_vec(),
            ));
        }
    }
    calls
}

#[test]
fn v14_calls_are_their_pallet_name_and_bytes() {
    for (spec, metadata, identity, blocks) in runtimes() {
        let RuntimeMetadata::V14(declared) = &metadata.1 else { panic!("V14 metadata") };
        let table = Table::new(Arc::clone(&metadata), &identity).unwrap().unwrap();
        for (number, extrinsics) in blocks {
            let encoded: Vec<_> = extrinsics.iter().map(|bytes| Some(&bytes[..])).collect();
            let rows = table.rows(&encoded, &mut Charge::default()).unwrap();
            let calls = rows.as_struct().column_by_name("call").unwrap();
            let encode = crate::support::extrinsic::encode(&table, rows.as_ref()).unwrap();
            for (index, bytes) in extrinsics.iter().enumerate() {
                let at = format!("spec {spec} block {number} extrinsic {index}");
                let decoded =
                    decode_extrinsic(&mut bytes.as_slice(), declared, &declared.types).unwrap();
                assert_eq!(
                    members(calls, index),
                    (
                        decoded.pallet_name().to_owned(),
                        decoded.call_name().to_owned(),
                        bytes[decoded.call_data_range()].to_vec(),
                        identity
                    ),
                    "{at}"
                );
                assert_eq!(encode(index).unwrap(), *bytes, "{at}");
            }
        }
    }
}

#[test]
fn outer_values_take_no_part_in_compatibility() {
    // Each row decodes under its own block's metadata, so runtimes declaring other pallets or
    // calls do not split a range.
    let declared = |table: &Table| {
        let types = table.types();
        let TypeDef::Variant(outer) =
            &types.registry().resolve(types.outer()[0].unwrap()).unwrap().type_def
        else {
            panic!("call enum")
        };
        outer
            .variants
            .iter()
            .map(|pallet| {
                let TypeDef::Variant(calls) =
                    &types.registry().resolve(pallet.fields[0].ty.id).unwrap().type_def
                else {
                    panic!("pallet call enum")
                };
                let calls: Vec<_> =
                    calls.variants.iter().map(|call| (call.index, call.name.clone())).collect();
                (pallet.index, pallet.name.clone(), calls)
            })
            .collect::<Vec<_>>()
    };
    let runtimes: Vec<_> = runtimes()
        .into_iter()
        .map(|(spec, metadata, identity, _)| {
            let renamed = Table::new(Arc::clone(&metadata), &[0; 32]).unwrap().unwrap();
            (spec, Table::new(metadata, &identity).unwrap().unwrap(), renamed)
        })
        .collect();
    let mut changed = 0;
    for pair in runtimes.windows(2) {
        let [(_, left, renamed), (spec, right, _)] = pair else { unreachable!("pairs") };
        assert!(left.compatible(renamed), "spec {spec}: one metadata under two identities");
        if declared(left) != declared(right) && left.compatible(right) {
            changed += 1;
        }
    }
    assert!(changed > 0, "no adjacent runtimes with other calls are alike");
}

/// Every tracked Finney metadata: the V14 bodies' runtimes, the V16 shape, the raw-signer
/// runtime and the two recorded runtime codes.
fn finney_metadatas() -> Vec<(String, Arc<RuntimeMetadataPrefixed>, [u8; 32])> {
    let mut metadatas: Vec<_> = runtimes()
        .into_iter()
        .map(|(spec, metadata, identity, _)| (format!("spec {spec}"), metadata, identity))
        .collect();
    let (metadata, identity) = finney();
    metadatas.push(("shapes/finney".into(), metadata, identity));
    let mut raw_signer = Vec::new();
    let _ = std::io::Read::read_to_end(
        &mut flate2::read::GzDecoder::new(&protected("finney-raw-signer/metadata.scale.gz")[..]),
        &mut raw_signer,
    )
    .unwrap();
    let recorded = [
        "runtime/47f71ceaefa492ccd4aa4f795a4b6f612c37377ba9abd064d74602035ef1229f.metadata",
        "runtime/739c4e2fd73553e1f28e3eb3559111ffc78b19067d371af24a28d036460c8c77.metadata",
    ];
    for (name, bytes) in core::iter::once(("finney-raw-signer", raw_signer))
        .chain(recorded.map(|path| (path, protected(path))))
    {
        metadatas.push((
            name.into(),
            Arc::new(RuntimeMetadataPrefixed::decode_all(&mut bytes.as_slice()).unwrap()),
            sp_crypto_hashing::blake2_256(&bytes),
        ));
    }
    assert_eq!(metadatas.len(), 47);
    metadatas
}

/// The opaque values `field` holds, as `(path, kind)`: `call` or `event` for the outer enums and
/// `None` for any other opaque value.
fn opaque_values(
    field: &arrow::datatypes::Field,
    path: &str,
    found: &mut Vec<(String, Option<String>)>,
) {
    let path = format!("{path}.{}", field.name());
    // reason: every other data type is a leaf that holds no opaque value.
    if let DataType::Struct(members) = field.data_type() {
        let named = |name: &str| members.iter().find(|member| member.name() == name);
        if let (Some(encoded), Some(_)) = (named("encoded"), named("metadata_identity")) {
            found.push((path, encoded.metadata().get("scale_outer").cloned()));
            return;
        }
        for member in members {
            opaque_values(member, &path, found);
        }
    } else if let DataType::List(item) | DataType::FixedSizeList(item, _) = field.data_type() {
        opaque_values(item, &path, found);
    }
}

#[test]
fn finney_values_hold_no_opaque_type_but_call_and_event() {
    let mut outer = 0;
    for (name, metadata, identity) in finney_metadatas() {
        let runtime = Schema::new(Arc::clone(&metadata), &identity, &[]).unwrap();
        let mut found = Vec::new();
        let mut entries = |info: frame_decode::storage::StorageInfo<'_, u32>, entry: String| {
            let schema = runtime.clone().storage(&info).unwrap().schema;
            for (_, field) in schema.columns() {
                opaque_values(field, &entry, &mut found);
            }
        };
        macro_rules! storage {
            ($declared:expr) => {{
                let declared = $declared;
                for (pallet, entry) in
                    frame_decode::storage::StorageEntryInfo::storage_tuples(declared)
                {
                    let info = declared.storage_info(&pallet, &entry).unwrap();
                    entries(info, format!("{pallet}.{entry}"));
                }
            }};
        }
        #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
        match &metadata.1 {
            RuntimeMetadata::V14(declared) => storage!(declared),
            RuntimeMetadata::V15(declared) => storage!(declared),
            RuntimeMetadata::V16(declared) => storage!(declared),
            _ => panic!("{name}: portable metadata"),
        }
        let table = Table::new(Arc::clone(&metadata), &identity).unwrap().unwrap();
        for (_, field) in table.types().columns() {
            opaque_values(field, "extrinsic", &mut found);
        }
        for (path, kind) in &found {
            assert!(
                matches!(kind.as_deref(), Some("call" | "event")),
                "{name}: {path} is an opaque value other than a call or an event"
            );
        }
        outer += found.len();
    }
    assert!(outer > 0, "no call or event value found");
}

#[test]
fn finney_events_are_their_pallet_name_and_bytes() {
    let (metadata, identity) = finney();
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("Finney V16") };
    let records = declared.storage_info("System", "Events").unwrap().value_id;
    let schema = Schema::new(Arc::clone(&metadata), &identity, &[("value", records)]).unwrap();
    let DataType::List(record) = schema.columns()[0].1.data_type() else { panic!("event records") };
    let DataType::Struct(record) = record.data_type() else { panic!("event record") };
    assert_eq!(
        record.iter().map(|field| field.name()).collect::<Vec<_>>(),
        ["phase", "event", "topics"]
    );
    let DataType::Struct(event) = record[1].data_type() else { panic!("event value") };
    assert_eq!(
        event.iter().map(|field| field.name()).collect::<Vec<_>>(),
        ["pallet", "name", "encoded", "metadata_identity"]
    );
    assert_eq!(
        event[2].metadata().get("scale_type"),
        Some(&declared.outer_enums.event_enum_ty.id.to_string())
    );
    // Names by index, read from the pallets' own event declarations.
    let named = |encoded: &[u8]| {
        let pallet = declared.pallets.iter().find(|pallet| pallet.index == encoded[0]).unwrap();
        let TypeDef::Variant(events) =
            &declared.types.resolve(pallet.event.as_ref().unwrap().ty.id).unwrap().type_def
        else {
            panic!("{} events", pallet.name)
        };
        let event = events.variants.iter().find(|event| event.index == encoded[1]).unwrap();
        (pallet.name.clone(), event.name.clone())
    };
    let mut succeeded = 0;
    for number in [8_870_129, 8_870_204, 8_874_603] {
        let vector: serde_json::Value =
            serde_json::from_slice(&protected(format!("shapes/finney/{number}.json"))).unwrap();
        let bytes = hex::decode(vector["events"].as_str().unwrap()).unwrap();
        let mut input = bytes.as_slice();
        let value = column(&schema, 0, &mut input).unwrap();
        assert_eq!(input, b"");
        let items = value.value().as_list::<i32>().values();
        let events = items.as_struct().column_by_name("event").unwrap();
        for row in 0..events.len() {
            let (pallet, name, encoded, actual) = members(events, row);
            assert_eq!((pallet.clone(), name.clone()), named(&encoded));
            assert_eq!(actual, identity);
            succeeded += usize::from(pallet == "System" && name == "ExtrinsicSuccess");
        }
        assert_eq!(
            encode::rows(&schema, 0, value.value().as_ref()).unwrap().row(0).unwrap(),
            bytes
        );
    }
    assert!(succeeded > 0);
}

#[test]
fn nested_calls_are_their_pallet_name_and_bytes() {
    let (metadata, identity) = finney();
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("Finney V16") };
    let call = declared.outer_enums.call_enum_ty.id;
    // The sequence Utility's batch declares.
    let sequence = declared
        .types
        .types
        .iter()
        .find(|ty| matches!(&ty.ty.type_def, TypeDef::Sequence(item) if item.type_param.id == call))
        .unwrap()
        .id;
    let schema = Schema::new(Arc::clone(&metadata), &identity, &[("calls", sequence)]).unwrap();
    let calls = finney_calls(&metadata.1);
    let mut bytes = Compact(calls.len() as u32).encode();
    for (_, _, call) in &calls {
        bytes.extend_from_slice(call);
    }
    let mut input = bytes.as_slice();
    let value = column(&schema, 0, &mut input).unwrap();
    assert_eq!(input, [0u8; 0]);
    let items = value.value().as_list::<i32>().values();
    assert_eq!(items.len(), calls.len());
    // A batch holds a name longer than a view's twelve inline bytes once however many of its
    // rows name it.
    let program = Program::new(&schema, 0).unwrap();
    let mut charge = Charge::default();
    let (decoder, rest) =
        program.decoder(1, 0, &mut charge).unwrap().append(&bytes, &mut charge).unwrap();
    assert_eq!(rest, [0u8; 0]);
    let batch = decoder.finish(&mut charge).unwrap();
    let batch = batch.value().as_list::<i32>().values();
    assert_eq!(batch, items);
    for (member, names) in [
        ("pallet", calls.iter().map(|(pallet, _, _)| pallet).collect::<Vec<_>>()),
        ("name", calls.iter().map(|(_, name, _)| name).collect()),
    ] {
        let column = batch.as_struct().column_by_name(member).unwrap();
        let held: usize =
            column.as_string_view().data_buffers().iter().map(|buffer| buffer.len()).sum();
        let long: Vec<_> = names.into_iter().filter(|name| name.len() > 12).collect();
        let distinct: std::collections::BTreeSet<_> = long.iter().collect();
        assert!(long.len() > distinct.len(), "{member}: a long name repeats");
        assert_eq!(held, distinct.iter().map(|name| name.len()).sum::<usize>(), "{member}");
    }
    for (row, (pallet, name, call)) in calls.into_iter().enumerate() {
        assert_eq!(members(items, row), (pallet, name, call, identity));
    }
    assert_eq!(encode::rows(&schema, 0, value.value().as_ref()).unwrap().row(0).unwrap(), bytes);
}

/// `value` with its member `name` replaced.
fn replace(value: &ArrayRef, name: &str, replacement: ArrayRef) -> ArrayRef {
    let value = value.as_struct();
    let mut columns = value.columns().to_vec();
    columns[value.fields().find(name).unwrap().0] = replacement;
    Arc::new(StructArray::try_new(value.fields().clone(), columns, value.nulls().cloned()).unwrap())
}

#[test]
fn encoding_refuses_what_an_outer_value_does_not_state() {
    let (metadata, identity) = finney();
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("Finney V16") };
    let schema = Schema::new(
        Arc::clone(&metadata),
        &identity,
        &[("call", declared.outer_enums.call_enum_ty.id)],
    )
    .unwrap();
    let (pallet, name, call) = finney_calls(&metadata.1).swap_remove(0);
    let value = column(&schema, 0, &mut call.as_slice()).unwrap();
    let value = value.value();
    let encode = |value: &ArrayRef| {
        encode::rows(&schema, 0, value.as_ref()).and_then(|encode| encode.row(0))
    };
    assert_eq!(encode(value).unwrap(), call);
    let refusal = |value: &ArrayRef| encode(value).unwrap_err();
    let other = [7_u8; 32];
    assert_ne!(other, identity);
    let identities =
        Arc::new(FixedSizeBinaryArray::try_from_iter(core::iter::once(other)).unwrap());
    assert!(matches!(
        refusal(&replace(value, "metadata_identity", identities)),
        EncodeError::IdentityMismatch { .. }
    ));
    let longer = [&call[..], &[0]].concat();
    assert!(matches!(
        refusal(&replace(value, "encoded", Arc::new(BinaryArray::from(vec![&longer[..]])))),
        EncodeError::UnexpectedBytes { count: 1, .. }
    ));
    let shorter = &call[..call.len() - 1];
    assert!(matches!(
        refusal(&replace(value, "encoded", Arc::new(BinaryArray::from(vec![shorter])))),
        EncodeError::InvalidOpaque { .. }
    ));
    assert_ne!(pallet, "Other");
    assert!(matches!(
        refusal(&replace(value, "pallet", Arc::new(StringViewArray::from(vec!["Other"])))),
        EncodeError::NameMismatch { .. }
    ));
    assert_ne!(name, "other");
    assert!(matches!(
        refusal(&replace(value, "name", Arc::new(StringViewArray::from(vec!["other"])))),
        EncodeError::NameMismatch { .. }
    ));
    // The bytes state the value; absent names state nothing to compare.
    let unnamed = replace(
        &replace(value, "pallet", Arc::new(StringViewArray::from(vec![None::<&str>]))),
        "name",
        Arc::new(StringViewArray::from(vec![None::<&str>])),
    );
    assert_eq!(encode(&unnamed).unwrap(), call);
}

/// A pallet declaring `event` at `index`.
fn pallet(name: &'static str, index: u8, event: MetaType) -> v14::PalletMetadata {
    v14::PalletMetadata {
        name,
        storage: None,
        calls: None,
        event: Some(v14::PalletEventMetadata { ty: event }),
        constants: Vec::new(),
        error: None,
        index,
    }
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "only the declarations are recognised")]
enum Balances {
    Transfer(u64),
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "only the declarations are recognised")]
enum System {
    Remarked,
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "only the declarations are recognised")]
enum RuntimeEvent {
    #[codec(index = 0)]
    System(System),
    #[codec(index = 5)]
    Balances(Balances),
}

/// The same declaration under another path.
#[derive(TypeInfo)]
#[expect(dead_code, reason = "only the declarations are recognised")]
enum Twin {
    #[codec(index = 0)]
    System(System),
    #[codec(index = 5)]
    Balances(Balances),
}

fn v14_events(ty: MetaType) -> Arc<RuntimeMetadataPrefixed> {
    Arc::new(
        v14::RuntimeMetadataV14::new(
            vec![
                pallet("System", 0, meta_type::<System>()),
                pallet("Balances", 5, meta_type::<Balances>()),
            ],
            v14::ExtrinsicMetadata {
                ty: meta_type::<()>(),
                version: 4,
                signed_extensions: Vec::new(),
            },
            ty,
        )
        .into(),
    )
}

fn id(metadata: &RuntimeMetadataPrefixed, name: &str) -> u32 {
    let RuntimeMetadata::V14(metadata) = &metadata.1 else { panic!("V14 metadata") };
    metadata
        .types
        .types
        .iter()
        .find(|ty| ty.ty.path.segments.last().is_some_and(|last| last == name))
        .unwrap()
        .id
}

#[test]
fn v14_event_enum_wraps_every_pallets_event() {
    let metadata = v14_events(meta_type::<RuntimeEvent>());
    let event = id(&metadata, "RuntimeEvent");
    let identity = [3; 32];
    let schema = Schema::new(Arc::clone(&metadata), &identity, &[("event", event)]).unwrap();
    let field = &schema.columns()[0].1;
    assert_eq!(field.metadata().get("scale_type"), Some(&event.to_string()));
    let DataType::Struct(fields) = field.data_type() else { panic!("outer value") };
    assert_eq!(
        fields.iter().map(|field| field.name()).collect::<Vec<_>>(),
        ["pallet", "name", "encoded", "metadata_identity"]
    );
    let encoded = [5, 0, 9, 0, 0, 0, 0, 0, 0, 0];
    let value = column(&schema, 0, &mut &encoded[..]).unwrap();
    assert_eq!(
        members(value.value(), 0),
        ("Balances".into(), "Transfer".into(), encoded.to_vec(), identity)
    );

    // Two candidates leave the event enum undeclared: its values map like any other enum.
    let twins = v14_events(meta_type::<(RuntimeEvent, Twin)>());
    let event = id(&twins, "RuntimeEvent");
    let schema = Schema::new(twins, &identity, &[("event", event)]).unwrap();
    let DataType::Struct(fields) = schema.columns()[0].1.data_type() else { panic!("enum value") };
    assert!(fields.find("encoded").is_none());
}

/// V16 metadata declaring `call` as its extrinsics' call and its call enum, `event` as its event
/// enum, and registering each of up to two `also` as a custom value's type.
fn declaring(call: MetaType, event: MetaType, also: &[MetaType]) -> Arc<RuntimeMetadataPrefixed> {
    let unit = meta_type::<()>();
    Arc::new(RuntimeMetadataPrefixed(
        frame_metadata::META_RESERVED,
        RuntimeMetadata::V16(v16::RuntimeMetadataV16::new(
            Vec::new(),
            v16::ExtrinsicMetadata {
                versions: vec![4],
                address_ty: meta_type::<[u8; 32]>(),
                signature_ty: meta_type::<[u8; 64]>(),
                call_ty: call,
                transaction_extensions_by_version: BTreeMap::new(),
                transaction_extensions: Vec::new(),
            },
            Vec::new(),
            v15::OuterEnums { call_enum_ty: call, event_enum_ty: event, error_enum_ty: unit },
            v15::CustomMetadata {
                map: also
                    .iter()
                    .enumerate()
                    .map(|(index, &ty)| {
                        let value = v15::CustomValueMetadata { ty, value: Vec::new() };
                        (["first", "second"][index], value)
                    })
                    .collect(),
            },
        )),
    ))
}

/// The members of the one outer value `encoded` decodes to under `metadata`'s call enum, with
/// the pallet and name absent where NULL.
fn opaque(
    metadata: Arc<RuntimeMetadataPrefixed>,
    encoded: &[u8],
) -> (Option<String>, Option<String>, Vec<u8>, [u8; 32]) {
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
    let call = declared.outer_enums.call_enum_ty.id;
    let identity = [9; 32];
    assert!(Table::new(Arc::clone(&metadata), &identity).unwrap().is_some());
    let schema = Schema::new(metadata, &identity, &[("call", call)]).unwrap();
    let mut cursor = encoded;
    let value = column(&schema, 0, &mut cursor).unwrap();
    assert_eq!(cursor, [0u8; 0]);
    let value = value.value().as_struct();
    let text = |name| {
        let text = value.column_by_name(name).unwrap().as_string_view();
        if text.is_valid(0) { Some(text.value(0).to_owned()) } else { None }
    };
    let array: ArrayRef = Arc::new(value.clone());
    let decoded = members(&array, 0);
    // The compiled program walks the value to the same extent and writes the same members.
    let program = Program::new(&schema, 0).unwrap();
    let mut charge = Charge::default();
    let (decoder, rest) =
        program.decoder(1, 0, &mut charge).unwrap().append(encoded, &mut charge).unwrap();
    assert_eq!(rest, [0u8; 0]);
    let walked = decoder.finish(&mut charge).unwrap();
    let walked: ArrayRef = Arc::new(walked.value().as_struct().clone());
    assert_eq!(members(&walked, 0), decoded);
    let (_, _, encoded, identity) = decoded;
    (text("pallet"), text("name"), encoded, identity)
}

#[test]
#[expect(trivial_numeric_casts, reason = "the derive checks each variant index as a usize")]
fn outer_values_carry_what_the_metadata_declares() {
    // A call enum whose variant wraps no pallet enum names the pallet and no call.
    #[derive(Encode, TypeInfo)]
    enum Call {
        Remark(Vec<u8>),
    }
    let remark = Call::Remark(vec![1, 2]).encode();
    assert_eq!(
        opaque(declaring(meta_type::<Call>(), meta_type::<()>(), &[]), &remark),
        (Some("Remark".into()), None, remark, [9; 32])
    );
    // A call type that is not an enum names neither.
    assert_eq!(
        opaque(declaring(meta_type::<()>(), meta_type::<()>(), &[]), &[]),
        (None, None, Vec::new(), [9; 32])
    );
}

#[test]
#[expect(trivial_numeric_casts, reason = "the derive checks each variant index as a usize")]
fn outer_values_walk_the_recursive_types_their_calls_hide() {
    // A call's recursive argument has no child field, the call being opaque: its walk is
    // compiled once and bounded by depth.
    #[derive(Encode, TypeInfo)]
    enum Tree {
        Leaf(u8),
        Branch(Vec<Self>),
    }
    #[derive(Encode, TypeInfo)]
    enum Ledger {
        Put(Tree),
    }
    #[derive(Encode, TypeInfo)]
    enum Call {
        Ledger(Ledger),
    }
    let put = Call::Ledger(Ledger::Put(Tree::Branch(vec![
        Tree::Leaf(1),
        Tree::Branch(vec![Tree::Leaf(2)]),
    ])))
    .encode();
    assert_eq!(
        opaque(declaring(meta_type::<Call>(), meta_type::<()>(), &[]), &put),
        (Some("Ledger".into()), Some("Put".into()), put, [9; 32])
    );
}

#[test]
#[expect(trivial_numeric_casts, reason = "the derive checks each variant index as a usize")]
fn a_recursive_type_inside_and_outside_a_call_decodes_alike() {
    // `Hidden` is passed over both outside the call and inside it, and the selected tree is the
    // bytes of its value.
    #[derive(Encode, TypeInfo)]
    enum Tree {
        Leaf(u8),
        Branch(Vec<Self>),
    }
    #[derive(Encode, TypeInfo)]
    enum Call {
        Stop,
        Wrap(Box<Hidden>),
    }
    #[derive(Encode, TypeInfo)]
    struct Hidden {
        call: Call,
        tree: Tree,
    }
    #[derive(Encode, TypeInfo)]
    struct Root {
        skipped: Hidden,
        visible: Tree,
    }
    let metadata = declaring(meta_type::<Call>(), meta_type::<()>(), &[meta_type::<Root>()]);
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
    let root = declared.custom.map["first"].ty.id;
    let encoded = Root {
        skipped: Hidden {
            call: Call::Wrap(Box::new(Hidden {
                call: Call::Stop,
                tree: Tree::Branch(vec![Tree::Branch(vec![Tree::Leaf(1)])]),
            })),
            tree: Tree::Branch(vec![Tree::Leaf(2)]),
        },
        visible: Tree::Branch(vec![Tree::Branch(vec![Tree::Leaf(3)]), Tree::Leaf(4)]),
    }
    .encode();
    let schema = Schema::new(Arc::clone(&metadata), &[9; 32], &[("value", root)]).unwrap();
    let paths = [vec![1]];
    let mut charge = Charge::default();
    let program = Program::selected(&schema, 0, &paths).unwrap();
    let (decoder, rest) =
        program.decoder(1, 0, &mut charge).unwrap().append(&encoded, &mut charge).unwrap();
    assert_eq!(rest, [0u8; 0]);
    let programmed = decoder.finish(&mut charge).unwrap();
    let tree = programmed.value().as_struct().column(0).as_struct();
    assert_eq!(
        tree.column_by_name("encoded").unwrap().as_binary::<i32>().value(0),
        Tree::Branch(vec![Tree::Branch(vec![Tree::Leaf(3)]), Tree::Leaf(4)]).encode()
    );
}

/// V16 metadata whose call enum has one variant `Deep` over a chain of `depth` distinct
/// single-field types ending in `u8`.
#[expect(trivial_numeric_casts, reason = "the derive checks each variant index as a usize")]
fn nested(depth: usize) -> Arc<RuntimeMetadataPrefixed> {
    #[expect(dead_code, reason = "only the declaration is decoded")]
    #[derive(Encode, TypeInfo)]
    enum Call {
        Deep(u8),
    }
    let mut metadata = declaring(meta_type::<Call>(), meta_type::<()>(), &[]);
    let RuntimeMetadata::V16(declared) = &mut Arc::get_mut(&mut metadata).unwrap().1 else {
        panic!("V16 metadata")
    };
    let call = declared.outer_enums.call_enum_ty.id as usize;
    let types = &mut declared.types.types;
    let TypeDef::Variant(variants) = &types[call].ty.type_def else { panic!("call enum") };
    let mut inner = variants.variants[0].fields[0].ty.id;
    for _ in 0..depth {
        inner = add(types, unnamed([inner]));
    }
    let TypeDef::Variant(variants) = &mut types[call].ty.type_def else { panic!("call enum") };
    variants.variants[0].fields[0].ty = inner.into();
    metadata
}

#[test]
fn types_nested_too_deep_inside_an_opaque_value_are_refused() {
    // No Arrow field bounds the types an opaque value hides; the compiled walk bounds them.
    assert_eq!(opaque(nested(200), &[0, 7]), (Some("Deep".into()), None, vec![0, 7], [9; 32]));
    let metadata = nested(300);
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
    let call = declared.outer_enums.call_enum_ty.id;
    let schema = Schema::new(Arc::clone(&metadata), &[9; 32], &[("call", call)]).unwrap();
    let refused = Program::new(&schema, 0).unwrap_err();
    assert!(matches!(refused, DecodeError::NestingTooDeep { .. }), "{refused:?}");
    // Encoding compiles the same walk and refuses it the same way.
    let value = arrow::array::new_null_array(schema.columns()[0].1.data_type(), 1);
    let encoded = encode::rows(&schema, 0, value.as_ref()).map(drop);
    assert!(
        matches!(encoded, Err(EncodeError::InvalidProgram(DecodeError::NestingTooDeep { .. }))),
        "{encoded:?}"
    );
    // A recursive group's own types are bounded per value; a chain it reaches still counts.
    for (depth, compiles) in [(200, true), (300, false)] {
        let metadata = grouped(depth);
        let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
        let call = declared.outer_enums.call_enum_ty.id;
        let schema = Schema::new(Arc::clone(&metadata), &[9; 32], &[("call", call)]).unwrap();
        match Program::new(&schema, 0) {
            Ok(_) => assert!(compiles, "{depth}"),
            Err(refused) => {
                assert!(!compiles, "{depth}: {refused:?}");
                assert!(matches!(refused, DecodeError::NestingTooDeep { .. }), "{refused:?}");
            }
        }
    }
}

/// `nested(depth)` with the chain reached through a recursive group: `Group(Vec<Group>, chain)`.
fn grouped(depth: usize) -> Arc<RuntimeMetadataPrefixed> {
    let mut metadata = nested(depth);
    let RuntimeMetadata::V16(declared) = &mut Arc::get_mut(&mut metadata).unwrap().1 else {
        panic!("V16 metadata")
    };
    let call = declared.outer_enums.call_enum_ty.id as usize;
    let types = &mut declared.types.types;
    let group = types.len() as u32;
    let sequence = group + 1;
    let TypeDef::Variant(variants) = &mut types[call].ty.type_def else { panic!("call enum") };
    let chain = core::mem::replace(&mut variants.variants[0].fields[0].ty, group.into());
    let _ = add(types, unnamed([sequence, chain.id]));
    let _ = add(types, TypeDef::Sequence(scale_info::TypeDefSequence { type_param: group.into() }));
    metadata
}

#[test]
fn a_layout_reused_below_another_chain_counts_its_depth_there() {
    // A layout compiles once and is reused wherever its type recurs: `Deep((chain, wrapped))`
    // compiles `chain` first, then reaches it again at the bottom of `wrapped`, the chain's
    // types nesting below the wrapping ones. Its depth counts at both places.
    for (wrapping, compiles) in [(40, true), (100, false)] {
        let metadata = reused(wrapping);
        let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
        let call = declared.outer_enums.call_enum_ty.id;
        let schema = Schema::new(Arc::clone(&metadata), &[9; 32], &[("call", call)]).unwrap();
        match Program::new(&schema, 0) {
            Ok(_) => {
                assert!(compiles, "{wrapping}");
                assert_eq!(
                    opaque(reused(wrapping), &[0, 7, 8]),
                    (Some("Deep".into()), None, vec![0, 7, 8], [9; 32])
                );
            }
            Err(refused) => {
                assert!(!compiles, "{wrapping}: {refused:?}");
                assert!(matches!(refused, DecodeError::NestingTooDeep { .. }), "{refused:?}");
            }
        }
    }
}

/// `nested(200)` with the chain beside `wrapping` more single-field types over it:
/// `Deep((chain, wrapped))`.
fn reused(wrapping: usize) -> Arc<RuntimeMetadataPrefixed> {
    let mut metadata = nested(200);
    let RuntimeMetadata::V16(declared) = &mut Arc::get_mut(&mut metadata).unwrap().1 else {
        panic!("V16 metadata")
    };
    let call = declared.outer_enums.call_enum_ty.id as usize;
    let types = &mut declared.types.types;
    let TypeDef::Variant(variants) = &types[call].ty.type_def else { panic!("call enum") };
    let chain = variants.variants[0].fields[0].ty.id;
    let mut wrapped = chain;
    for _ in 0..wrapping {
        wrapped = add(types, unnamed([wrapped]));
    }
    let pair = add(types, unnamed([chain, wrapped]));
    let TypeDef::Variant(variants) = &mut types[call].ty.type_def else { panic!("call enum") };
    variants.variants[0].fields[0].ty = pair.into();
    metadata
}

#[test]
fn a_cycle_through_many_recursive_types_is_refused_past_the_walk_budget() {
    // `C0 = Vec<C1>`, ..., `Cn = Vec<C0>`: a value passing once through each of them nests
    // as deep as the group is large, every type at a depth of one, so no type's own bound
    // refuses it.
    let types = 20_000;
    let mut metadata = nested(0);
    let RuntimeMetadata::V16(declared) = &mut Arc::get_mut(&mut metadata).unwrap().1 else {
        panic!("V16 metadata")
    };
    let call = declared.outer_enums.call_enum_ty.id as usize;
    let registry = &mut declared.types.types;
    let first = registry.len() as u32;
    for index in 0..types {
        let _ = add(
            registry,
            TypeDef::Sequence(scale_info::TypeDefSequence {
                type_param: (first + (index + 1) % types).into(),
            }),
        );
    }
    let TypeDef::Variant(variants) = &mut registry[call].ty.type_def else { panic!("call enum") };
    variants.variants[0].fields[0].ty = first.into();
    let mut encoded = vec![0];
    encoded.extend(core::iter::repeat_n(4, types as usize - 1));
    encoded.push(0);
    let schema = Schema::new(metadata, &[9; 32], &[("call", call as u32)]).unwrap();
    let refused = column(&schema, 0, &mut encoded.as_slice()).map(drop);
    assert!(matches!(refused, Err(DecodeError::ValueTooDeep)));
    assert_eq!(
        DecodeError::ValueTooDeep.to_string(),
        "a value nests more than 1028 values of recursive types"
    );
}

/// V16 metadata whose call enum has one variant `Deep` over the type `build` adds to the
/// registry and returns.
fn deep_call(
    build: impl FnOnce(&mut Vec<scale_info::PortableType>) -> u32,
) -> Arc<RuntimeMetadataPrefixed> {
    let mut metadata = nested(0);
    let RuntimeMetadata::V16(declared) = &mut Arc::get_mut(&mut metadata).unwrap().1 else {
        panic!("V16 metadata")
    };
    let call = declared.outer_enums.call_enum_ty.id as usize;
    let registry = &mut declared.types.types;
    let deep = build(registry);
    let TypeDef::Variant(variants) = &mut registry[call].ty.type_def else { panic!("call enum") };
    variants.variants[0].fields[0].ty = deep.into();
    metadata
}

/// An outer type that is not an enum is walked as it is declared, but no runtime declares a bit
/// sequence there, so its decode is refused rather than compiled.
#[test]
fn an_outer_type_declared_as_a_bit_sequence_is_refused() {
    let mut metadata = nested(0);
    let RuntimeMetadata::V16(declared) = &mut Arc::get_mut(&mut metadata).unwrap().1 else {
        panic!("V16 metadata")
    };
    let call = declared.outer_enums.call_enum_ty.id;
    let registry = &mut declared.types.types;
    let store = add(registry, TypeDef::Primitive(scale_info::TypeDefPrimitive::U8));
    let order = add(registry, TypeDef::Composite(scale_info::TypeDefComposite::new([])));
    registry[order as usize].ty.path =
        scale_info::Path::from_segments_unchecked(["bitvec", "order", "Lsb0"].map(String::from));
    registry[call as usize].ty.type_def = TypeDef::BitSequence(
        scale_info::TypeDefBitSequence::new_portable(store.into(), order.into()),
    );
    let schema = Schema::new(Arc::clone(&metadata), &[9; 32], &[("call", call)]).unwrap();
    let refused = Program::new(&schema, 0).map(drop);
    assert!(matches!(refused, Err(DecodeError::UnsupportedBitSequence { ty }) if ty == call));
}

/// Adds a type of no path to `registry` and returns its id.
fn add(registry: &mut Vec<scale_info::PortableType>, type_def: TypeDef<PortableForm>) -> u32 {
    let id = registry.len() as u32;
    registry.push(scale_info::PortableType {
        id,
        ty: scale_info::Type {
            path: scale_info::Path::default(),
            type_params: Vec::new(),
            type_def,
            docs: Vec::new(),
        },
    });
    id
}

fn unnamed(types: impl IntoIterator<Item = u32>) -> TypeDef<PortableForm> {
    TypeDef::Composite(scale_info::TypeDefComposite {
        fields: types
            .into_iter()
            .map(|ty| scale_info::Field {
                name: None,
                ty: ty.into(),
                type_name: None,
                docs: Vec::new(),
            })
            .collect(),
    })
}

#[test]
fn a_short_value_of_many_fixed_fields_is_refused_without_nesting_per_field() {
    // The fields of a tuple of bytes are passed as one region; on a short input the region's
    // fields are walked in turn to fail as the first missing one does.
    let metadata = deep_call(|registry| {
        let byte = add(registry, TypeDef::Primitive(scale_info::TypeDefPrimitive::U8));
        add(registry, unnamed(core::iter::repeat_n(byte, 200_000)))
    });
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
    let call = declared.outer_enums.call_enum_ty.id;
    let schema = Schema::new(Arc::clone(&metadata), &[9; 32], &[("call", call)]).unwrap();
    let program = Program::new(&schema, 0).unwrap();
    let mut charge = Charge::default();
    let short = program
        .decoder(1, 0, &mut charge)
        .unwrap()
        .append(&[0, 1, 2], &mut charge)
        .map(drop)
        .unwrap_err();
    assert!(
        matches!(short, DecodeError::Decode(source) if source == u8::decode(&mut &[][..]).unwrap_err())
    );

    let mut encoded = vec![0];
    encoded.extend((0..200_000).map(|index| (index % 256) as u8));
    let mut charge = Charge::default();
    let (decoder, rest) = program
        .decoder(1, encoded.len(), &mut charge)
        .unwrap()
        .append(&encoded, &mut charge)
        .unwrap();
    assert_eq!(rest, [0u8; 0]);
    let column = decoder.finish(&mut charge).unwrap();
    assert_eq!(
        column.value().as_struct().column_by_name("encoded").unwrap().as_binary::<i32>().value(0),
        encoded
    );
}

#[test]
fn a_compact_reports_no_more_types_than_a_walk_nests() {
    // A compact of a chain of single-field types reports each of them at its range, one inside
    // another; a chain longer than the limit is refused like any other.
    for (depth, compiles) in [(20, true), (300, false)] {
        let mut chain = Vec::new();
        let metadata = deep_call(|registry| {
            let mut inner = add(registry, TypeDef::Primitive(scale_info::TypeDefPrimitive::U32));
            chain.push(inner);
            for _ in 0..depth {
                inner = add(registry, unnamed([inner]));
                chain.push(inner);
            }
            add(registry, TypeDef::Compact(scale_info::TypeDefCompact { type_param: inner.into() }))
        });
        let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
        let call = declared.outer_enums.call_enum_ty.id;
        let schema = Schema::new(Arc::clone(&metadata), &[9; 32], &[("call", call)]).unwrap();
        let reported = chain.iter().copied().collect();
        match Program::scanner(&schema, 0, &reported, &mut Charge::default()) {
            Ok(scanner) => {
                assert!(compiles, "{depth}");
                let mut input = &[0, 4][..];
                let mut found = Vec::new();
                let _ = scanner
                    .scan::<(), _>(&mut input, 1, &mut Charge::default(), |_, _, values| {
                        found.extend_from_slice(values);
                        ControlFlow::Continue(())
                    })
                    .unwrap();
                let outermost_first = chain.iter().rev().map(|&ty| (ty, 1..2));
                assert_eq!(found, outermost_first.collect::<Vec<_>>());
            }
            Err(refused) => {
                assert!(!compiles, "{depth}: {refused:?}");
                assert!(matches!(refused, DecodeError::NestingTooDeep { .. }), "{refused:?}");
            }
        }
    }
}

#[test]
fn an_outer_compact_over_another_outer_type_is_refused() {
    // The call type is a compact whose target is the event type: no unsigned integer is
    // declared through single fields, so the decode is refused rather than compiled.
    let metadata = declaring(meta_type::<Compact<u32>>(), meta_type::<u32>(), &[]);
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
    let call = declared.outer_enums.call_enum_ty.id;
    let refused = Schema::new(Arc::clone(&metadata), &[9; 32], &[("call", call)])
        .map_err(DecodeError::from)
        .and_then(|schema| Program::new(&schema, 0).map(drop));
    assert!(matches!(refused, Err(DecodeError::InvalidCompact { .. })), "{refused:?}");
}

#[test]
#[expect(trivial_numeric_casts, reason = "the derive checks each variant index as a usize")]
fn outer_values_state_their_kind() {
    // A reader under other metadata tells a call from an event by the encoded member alone.
    #[expect(dead_code, reason = "only the declaration is mapped")]
    #[derive(Encode, TypeInfo)]
    enum Call {
        Remark(Vec<u8>),
    }
    #[expect(dead_code, reason = "only the declaration is mapped")]
    #[derive(Encode, TypeInfo)]
    enum Event {
        Remarked(u32),
    }
    let metadata = declaring(meta_type::<Call>(), meta_type::<Event>(), &[]);
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
    for (id, expected) in [
        (declared.outer_enums.call_enum_ty.id, "call"),
        (declared.outer_enums.event_enum_ty.id, "event"),
    ] {
        let schema = Schema::new(Arc::clone(&metadata), &[9; 32], &[("value", id)]).unwrap();
        let DataType::Struct(members) = schema.columns()[0].1.data_type() else {
            panic!("opaque value")
        };
        assert_eq!(members[2].metadata()["scale_outer"], expected);
    }
}

/// A list item's opaque field is cut where it lies, even where another field of the item has the
/// same layout before it and fixed fields after it.
#[test]
fn a_list_item_cuts_its_opaque_field_where_it_lies() {
    type Item = (u32, Vec<u8>, u32, u8);
    let metadata = declaring(meta_type::<u32>(), meta_type::<()>(), &[meta_type::<Vec<Item>>()]);
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
    let list = declared.custom.map["first"].ty.id;
    let schema = Schema::new(Arc::clone(&metadata), &[9; 32], &[("value", list)]).unwrap();
    let encoded = vec![(1_u32, Vec::<u8>::new(), 2_u32, 3_u8), (4, vec![5], 6, 7)].encode();
    for program in
        [Program::new(&schema, 0).unwrap(), Program::selected(&schema, 0, &[vec![0, 2]]).unwrap()]
    {
        let mut inputs = [&encoded[..], &encoded[..]];
        let mut charge = Charge::default();
        let column = program
            .decoder(2, 0, &mut charge)
            .unwrap()
            .extend(&mut inputs, &mut charge)
            .unwrap()
            .finish(&mut charge)
            .unwrap();
        assert!(inputs.iter().all(|rest| rest.is_empty()));
        let items = column.value().as_list::<i32>().values().as_struct().clone();
        let opaque = items.column(if items.num_columns() == 4 { 2 } else { 0 }).as_struct();
        let bytes = opaque.column_by_name("encoded").unwrap().as_binary::<i32>();
        let values: Vec<&[u8]> = bytes.iter().map(Option::unwrap).collect();
        assert_eq!(
            values,
            [&2_u32.encode()[..], &6_u32.encode(), &2_u32.encode(), &6_u32.encode()]
        );
    }
}

/// A newtype of itself, `struct Endless(Box<Endless>)`, has no finite value.
#[derive(TypeInfo)]
#[expect(dead_code, reason = "only the declaration is decoded")]
struct Endless(Box<Self>);

/// A list of a type that is a newtype of itself compiles and decodes its empty value.
#[test]
fn a_list_of_a_newtype_of_itself_compiles() {
    let metadata = declaring(meta_type::<u32>(), meta_type::<()>(), &[meta_type::<Vec<Endless>>()]);
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
    let list = declared.custom.map["first"].ty.id;
    let schema = Schema::new(Arc::clone(&metadata), &[9; 32], &[("value", list)]).unwrap();
    let program = Program::new(&schema, 0).unwrap();
    let mut inputs = [&[0_u8][..]];
    let mut charge = Charge::default();
    let column = program
        .decoder(1, 0, &mut charge)
        .unwrap()
        .extend(&mut inputs, &mut charge)
        .unwrap()
        .finish(&mut charge)
        .unwrap();
    assert_eq!(inputs[0], [0u8; 0]);
    assert_eq!(column.value().as_list::<i32>().value_length(0), 0);
}

/// A compact of a newtype of itself, as the call type, is refused rather than compiled forever.
#[test]
fn a_compact_of_a_newtype_of_itself_is_refused() {
    let metadata = declaring(
        meta_type::<Compact<Endless>>(),
        meta_type::<()>(),
        &[meta_type::<Vec<Compact<Endless>>>()],
    );
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
    let list = declared.custom.map["first"].ty.id;
    let refused = Schema::new(Arc::clone(&metadata), &[9; 32], &[("value", list)])
        .map_err(DecodeError::from)
        .and_then(|schema| Program::new(&schema, 0).map(drop));
    assert!(matches!(refused, Err(DecodeError::InvalidCompact { .. })), "{refused:?}");
}

/// A name the encoded call does not have is refused, as a name it differs from is.
#[test]
fn an_opaque_name_its_call_lacks_is_refused() {
    let metadata = nested(0);
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
    let call = declared.outer_enums.call_enum_ty.id;
    let schema = Schema::new(Arc::clone(&metadata), &[9; 32], &[("call", call)]).unwrap();
    let value = column(&schema, 0, &mut [0_u8, 7].as_slice()).unwrap();
    let value = value.value().as_struct();
    assert!(value.column_by_name("name").unwrap().is_null(0));
    let (fields, mut columns, nulls) = value.clone().into_parts();
    let name = fields.iter().position(|field| field.name() == "name").unwrap();
    columns[name] = Arc::new(StringViewArray::from(vec!["Other"]));
    let named = StructArray::new(fields, columns, nulls);
    let encoded = encode::rows(&schema, 0, &named).and_then(|encode| encode.row(0));
    assert!(matches!(encoded, Err(EncodeError::UnknownName { .. })), "{encoded:?}");
}

/// A list's items of varying layout are cut item by item through nested lists, options and
/// compacts, and a non-canonical compact inside one refuses as the codec does.
#[test]
fn a_list_cuts_items_of_varying_layout_and_refuses_a_non_canonical_compact() {
    type Item = (Vec<Compact<u32>>, Option<u16>, Vec<Vec<u8>>);
    let metadata = declaring(meta_type::<bool>(), meta_type::<()>(), &[meta_type::<Vec<Item>>()]);
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
    let list = declared.custom.map["first"].ty.id;
    let schema = Schema::new(Arc::clone(&metadata), &[9; 32], &[("value", list)]).unwrap();
    let program = Program::new(&schema, 0).unwrap();
    let items: Vec<Item> = vec![
        (
            vec![Compact(1), Compact(300), Compact(70_000), Compact(u32::MAX)],
            Some(7),
            vec![vec![1, 2], vec![]],
        ),
        (Vec::new(), None, Vec::new()),
        (vec![Compact(64)], Some(0), vec![vec![9; 40]]),
    ];
    let encoded = items.encode();
    let mut inputs = [&encoded[..], &encoded[..]];
    let mut charge = Charge::default();
    let column = program
        .decoder(2, 0, &mut charge)
        .unwrap()
        .extend(&mut inputs, &mut charge)
        .unwrap()
        .finish(&mut charge)
        .unwrap();
    assert!(inputs.iter().all(|rest| rest.is_empty()));
    let values = column.value().as_list::<i32>();
    assert_eq!(values.value_length(0), 3);
    assert_eq!(values.value_length(1), 3);
    let compacts = values.values().as_struct().column(0).as_list::<i32>();
    assert_eq!(
        (0..compacts.len()).map(|row| compacts.value_length(row)).collect::<Vec<_>>(),
        [4, 0, 1, 4, 0, 1]
    );

    // The first compact, 1, rewritten in the two-byte form, which is not canonical for it.
    let mut refused = encoded.clone();
    let at = refused.windows(2).position(|pair| pair == [0x04, 0xB1]).unwrap();
    refused[at] = 0x05;
    refused[at + 1] = 0x00;
    let expected = parity_scale_codec::Decode::decode(&mut &[0x05_u8, 0x00][..])
        .map(|Compact::<u32>(value)| value)
        .unwrap_err();
    let mut charge = Charge::default();
    let error = program
        .decoder(1, 0, &mut charge)
        .unwrap()
        .extend(&mut [&refused[..]], &mut charge)
        .unwrap_err();
    assert!(matches!(error, DecodeError::Decode(source) if source == expected));
}

/// A call enum `Flat(u8) | Deep(chain)` and a list of it: the chain is `depth` composites, each
/// `(inner, u8)`, around a `Vec<u8>`, so a cut of a `Deep` value enters a level per composite
/// with a byte left after it. Returns the metadata and the list's type.
#[expect(trivial_numeric_casts, reason = "the derive checks each variant index as a usize")]
fn chained(depth: usize) -> (Arc<RuntimeMetadataPrefixed>, u32) {
    #[expect(dead_code, reason = "only the declaration is decoded")]
    #[derive(Encode, TypeInfo)]
    enum Call {
        Flat(u8),
        Deep(Vec<u8>),
    }
    let mut metadata =
        declaring(meta_type::<Call>(), meta_type::<()>(), &[meta_type::<Vec<Call>>()]);
    let RuntimeMetadata::V16(declared) = &mut Arc::get_mut(&mut metadata).unwrap().1 else {
        panic!("V16 metadata")
    };
    let call = declared.outer_enums.call_enum_ty.id;
    let list = declared.custom.map["first"].ty.id;
    let types = &mut declared.types.types;
    let TypeDef::Variant(variants) = &types[call as usize].ty.type_def else { panic!("call enum") };
    let byte = variants.variants[0].fields[0].ty.id;
    let mut inner = variants.variants[1].fields[0].ty.id;
    for _ in 0..depth {
        inner = add(types, unnamed([inner, byte]));
    }
    let TypeDef::Variant(variants) = &mut types[call as usize].ty.type_def else {
        panic!("call enum")
    };
    variants.variants[1].fields[0].ty = inner.into();
    (metadata, list)
}

/// Appending a list asks for the same allocations whether its items' layouts nest one level or
/// many: the levels a cut enters are held from the decoder's creation, sized for its deepest
/// cut, so no value is refused for them.
#[test]
fn a_list_cut_asks_for_nothing_for_how_deep_its_items_nest() {
    let (metadata, list) = chained(3);
    let schema = Schema::new(Arc::clone(&metadata), &[9; 32], &[("value", list)]).unwrap();
    let program = Program::new(&schema, 0).unwrap();
    let appended = |item: &[u8]| {
        let (mut charge, requests) = crate::support::decode::reservations(1_000_000);
        let encoded = [&[4][..], item].concat();
        let decoder = program.decoder(1, encoded.len(), &mut charge).unwrap();
        let start = requests.lock().unwrap().len() - 1;
        let mut inputs = [&encoded[..]];
        let column = decoder.extend(&mut inputs, &mut charge).unwrap().finish(&mut charge).unwrap();
        assert_eq!(inputs[0], [0u8; 0]);
        let items = column.value().as_list::<i32>().values().clone();
        assert_eq!(members(&items, 0).2, item);
        requests.lock().unwrap()[start..]
            .windows(2)
            .map(|pair| pair[1] - pair[0])
            .collect::<Vec<_>>()
    };
    assert_eq!(appended(&[0, 7]), appended(&[1, 0, 7, 7, 7]));
}

/// A cut entering as many levels as compiled types may nest decodes its value: the levels are
/// bounded where the program compiles, one type deeper is refused there.
#[test]
fn a_list_cut_nested_as_deep_as_types_may_nest_decodes() {
    let compile = |depth: usize| {
        let (metadata, list) = chained(depth);
        let schema = Schema::new(Arc::clone(&metadata), &[9; 32], &[("value", list)]).unwrap();
        Program::new(&schema, 0)
    };
    let depth = (0..300).rev().find(|&depth| compile(depth).is_ok()).unwrap();
    assert!(depth > 250, "{depth}");
    let refused = compile(depth + 1).unwrap_err();
    assert!(matches!(refused, DecodeError::NestingTooDeep { .. }), "{refused:?}");
    let program = compile(depth).unwrap();
    let deep = [vec![1, 0], vec![7; depth]].concat();
    let encoded = [vec![8], deep.clone(), vec![0, 7]].concat();
    let mut inputs = [&encoded[..]];
    let mut charge = Charge::default();
    let column = program
        .decoder(1, 0, &mut charge)
        .unwrap()
        .extend(&mut inputs, &mut charge)
        .unwrap()
        .finish(&mut charge)
        .unwrap();
    assert_eq!(inputs[0], [0u8; 0]);
    let items = column.value().as_list::<i32>().values().clone();
    assert_eq!(members(&items, 0).2, deep);
    assert_eq!(members(&items, 1).2, [0, 7]);
}

/// A list's items whose variant arm is itself a variant, through a newtype, are cut in one
/// choice per value and decode as each does alone; an unknown inner index refuses as the value
/// refuses alone.
#[test]
#[expect(trivial_numeric_casts, reason = "the derive checks each variant index as a usize")]
fn a_list_cuts_variants_inside_variant_arms_and_refuses_an_unknown_inner_index() {
    #[derive(Encode, TypeInfo)]
    enum Inner {
        Fixed(u32),
        Bytes(Vec<u8>),
    }
    #[derive(Encode, TypeInfo)]
    struct Wrapped(Inner);
    #[derive(Encode, TypeInfo)]
    enum Item {
        Inner(Wrapped),
        Pair(u8, Vec<u8>),
    }
    let metadata = declaring(
        meta_type::<bool>(),
        meta_type::<()>(),
        &[meta_type::<Vec<(Item, Compact<u32>)>>()],
    );
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
    let list = declared.custom.map["first"].ty.id;
    let schema = Schema::new(Arc::clone(&metadata), &[9; 32], &[("value", list)]).unwrap();
    let program = Program::new(&schema, 0).unwrap();
    let items = vec![
        (Item::Inner(Wrapped(Inner::Fixed(7))), Compact(1_u32)),
        (Item::Inner(Wrapped(Inner::Bytes(vec![1, 2, 3]))), Compact(300)),
        (Item::Pair(9, vec![4]), Compact(70_000)),
    ];
    let encoded = items.encode();
    let decode = |inputs: &mut [&[u8]]| {
        let mut charge = Charge::default();
        program
            .decoder(inputs.len(), 0, &mut charge)
            .unwrap()
            .extend(inputs, &mut charge)
            .map(|decoder| decoder.finish(&mut charge).unwrap())
    };
    let mut inputs = [&encoded[..], &encoded[..]];
    let column = decode(&mut inputs).unwrap();
    assert!(inputs.iter().all(|rest| rest.is_empty()));
    let together = column.value().as_list::<i32>();
    assert_eq!(together.value_length(1), 3);
    for (index, item) in items.iter().enumerate() {
        let alone = vec![item].encode();
        let column = decode(&mut [&alone[..]]).unwrap();
        assert_eq!(
            together.value(1).slice(index, 1).to_data(),
            column.value().as_list::<i32>().value(0).to_data()
        );
    }

    // The second item's inner index, 1, made one the inner enum does not declare.
    let mut refused = encoded.clone();
    let at = Item::Inner(Wrapped(Inner::Fixed(7))).encode().len() + 1 + 1 + 1;
    assert_eq!(refused[at], 1);
    refused[at] = 5;
    let alone = [&[4][..], &refused[at - 1..]].concat();
    let together = decode(&mut [&encoded[..], &refused[..]]).unwrap_err();
    // The inner enum's own refusal of the index it does not declare.
    assert!(matches!(together, DecodeError::UnknownVariant { index: 5 }));
    let alone = decode(&mut [&alone[..]]).unwrap_err();
    assert!(matches!(alone, DecodeError::UnknownVariant { index: 5 }));
}

/// A list's items whose variant has an arm of an uninhabited variant beside an arm of a variant
/// with steps decode as each does alone: the uninhabited variant's empty arm list starts where
/// the next variant's does, and the cut still holds room for the steps that next variant enters.
#[test]
#[expect(trivial_numeric_casts, reason = "the derive checks each variant index as a usize")]
fn a_list_cuts_a_variant_beside_an_uninhabited_variant_arm() {
    #[derive(Encode, TypeInfo)]
    enum Void {}
    #[derive(Encode, TypeInfo)]
    enum Inner {
        Value(Vec<u8>),
    }
    #[derive(Encode, TypeInfo)]
    enum Item {
        Inner(Inner),
        #[expect(dead_code, reason = "an arm of an uninhabited payload has no value")]
        Void(Void),
    }
    let metadata = declaring(
        meta_type::<bool>(),
        meta_type::<()>(),
        &[meta_type::<Vec<(Item, Compact<u32>)>>()],
    );
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
    let list = declared.custom.map["first"].ty.id;
    let schema = Schema::new(Arc::clone(&metadata), &[9; 32], &[("value", list)]).unwrap();
    let program = Program::new(&schema, 0).unwrap();
    let items = vec![
        (Item::Inner(Inner::Value(Vec::new())), Compact(1_u32)),
        (Item::Inner(Inner::Value(vec![1, 2])), Compact(300)),
    ];
    let encoded = items.encode();
    let decode = |inputs: &mut [&[u8]]| {
        let mut charge = Charge::default();
        program
            .decoder(inputs.len(), 0, &mut charge)
            .unwrap()
            .extend(inputs, &mut charge)
            .map(|decoder| decoder.finish(&mut charge).unwrap())
    };
    let column = decode(&mut [&encoded[..]]).unwrap();
    let together = column.value().as_list::<i32>();
    for (index, item) in items.iter().enumerate() {
        let alone = vec![item].encode();
        let column = decode(&mut [&alone[..]]).unwrap();
        assert_eq!(
            together.value(0).slice(index, 1).to_data(),
            column.value().as_list::<i32>().value(0).to_data()
        );
    }
}

/// A list cuts an item whose composite of two one-step parts is spelled in place: a weight of two
/// compacts inside a dispatch info costs its two compacts, not a call and return around them,
/// while a fee of three compacts, longer than the call it would replace, is still entered. The
/// items decode as each does alone.
#[test]
#[expect(trivial_numeric_casts, reason = "the derive checks each variant index as a usize")]
fn a_list_cuts_a_composite_of_single_steps() {
    #[derive(Encode, TypeInfo)]
    struct Weight {
        time: Compact<u64>,
        size: Compact<u64>,
    }
    #[derive(Encode, TypeInfo)]
    enum Class {
        Normal,
        Operational,
    }
    #[derive(Encode, TypeInfo)]
    struct Fee {
        base: Compact<u64>,
        length: Compact<u64>,
        tip: Compact<u64>,
    }
    #[derive(Encode, TypeInfo)]
    struct Charge {
        weight: Weight,
        class: Class,
        fee: Fee,
    }
    let metadata = declaring(
        meta_type::<bool>(),
        meta_type::<()>(),
        &[meta_type::<Vec<(Charge, Compact<u32>)>>()],
    );
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
    let list = declared.custom.map["first"].ty.id;
    let schema = Schema::new(Arc::clone(&metadata), &[9; 32], &[("value", list)]).unwrap();
    let program = Program::new(&schema, 0).unwrap();
    let info = |time, size, class| Charge {
        weight: Weight { time: Compact(time), size: Compact(size) },
        class,
        fee: Fee { base: Compact(time), length: Compact(5), tip: Compact(size) },
    };
    let items = vec![
        (info(1, 2, Class::Normal), Compact(3_u32)),
        (info(u64::MAX, 70_000, Class::Operational), Compact(300)),
        (info(0, 0, Class::Normal), Compact(u32::MAX)),
    ];
    let encoded = items.encode();
    let decode = |inputs: &mut [&[u8]]| {
        let mut charge = shukuzo_core::memory::Charge::default();
        program
            .decoder(inputs.len(), 0, &mut charge)
            .unwrap()
            .extend(inputs, &mut charge)
            .map(|decoder| decoder.finish(&mut charge).unwrap())
    };
    let column = decode(&mut [&encoded[..]]).unwrap();
    let together = column.value().as_list::<i32>();
    for (index, item) in items.iter().enumerate() {
        let alone = vec![item].encode();
        let column = decode(&mut [&alone[..]]).unwrap();
        assert_eq!(
            together.value(0).slice(index, 1).to_data(),
            column.value().as_list::<i32>().value(0).to_data()
        );
    }
}

#[test]
fn present_opaque_values_refuse_null_identity_or_encoded_bytes() {
    use arrow::buffer::NullBuffer;

    let identity = [9; 32];
    for (call, encoded) in [(meta_type::<u8>(), vec![7]), (meta_type::<()>(), vec![])] {
        let metadata = declaring(call, meta_type::<()>(), &[]);
        let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
        let call = declared.outer_enums.call_enum_ty.id;
        let schema = Schema::new(metadata, &identity, &[("call", call)]).unwrap();
        let value = column(&schema, 0, &mut encoded.as_slice()).unwrap();
        let value = value.value();
        assert_eq!(encode::rows(&schema, 0, value.as_ref()).unwrap().row(0).unwrap(), encoded);

        for member in ["metadata_identity", "encoded"] {
            let child = value.as_struct().column_by_name(member).unwrap();
            let null_child = make_array(
                child
                    .to_data()
                    .into_builder()
                    .nulls(Some(NullBuffer::new_null(1)))
                    .build()
                    .unwrap(),
            );
            assert!(null_child.is_null(0));
            if member == "metadata_identity" {
                assert_eq!(null_child.as_fixed_size_binary().value(0), identity);
            } else {
                assert_eq!(null_child.as_binary::<i32>().value(0), encoded);
            }
            let damaged = replace(value, member, null_child);
            assert!(damaged.is_valid(0));
            let error = encode::rows(&schema, 0, damaged.as_ref())
                .and_then(|encode| encode.row(0))
                .unwrap_err();
            assert!(matches!(error, EncodeError::UnexpectedNull { ty } if ty == call));
        }
    }
}

#[test]
#[expect(trivial_numeric_casts, reason = "the derive checks each variant index as a usize")]
fn call_and_event_values_are_incompatible_even_with_identical_bytes() {
    #[derive(Encode, TypeInfo)]
    enum Call {
        Remark(u32),
    }
    #[derive(Encode, TypeInfo)]
    enum Event {
        Remark(u32),
    }
    assert_eq!(Call::Remark(7).encode(), Event::Remark(7).encode());
    let metadata = declaring(meta_type::<Call>(), meta_type::<Event>(), &[]);
    let RuntimeMetadata::V16(declared) = &metadata.1 else {
        panic!("V16 metadata");
    };
    let call = declared.outer_enums.call_enum_ty.id;
    let event = declared.outer_enums.event_enum_ty.id;
    for (left, right, expected) in
        [(call, call, true), (event, event, true), (call, event, false), (event, call, false)]
    {
        let before = Schema::new(Arc::clone(&metadata), &[1; 32], &[("value", left)]).unwrap();
        let after = Schema::new(Arc::clone(&metadata), &[2; 32], &[("value", right)]).unwrap();
        assert_eq!(before.compatible(&after), expected);
        assert_eq!(before.compatible_type(left, &after, right), expected);
    }
}

#[test]
#[expect(trivial_numeric_casts, reason = "the derive checks each variant index as a usize")]
fn outer_enums_refuse_duplicate_names_and_indices() {
    #[derive(Encode, TypeInfo)]
    enum Outer {
        #[codec(index = 7)]
        First,
        #[codec(index = 9)]
        Second,
    }
    for event in [false, true] {
        let metadata = if event {
            declaring(meta_type::<()>(), meta_type::<Outer>(), &[])
        } else {
            declaring(meta_type::<Outer>(), meta_type::<()>(), &[])
        };
        let RuntimeMetadata::V16(declared) = &metadata.1 else {
            panic!("V16 metadata");
        };
        let id = if event {
            declared.outer_enums.event_enum_ty.id
        } else {
            declared.outer_enums.call_enum_ty.id
        };
        let schema = Schema::new(Arc::clone(&metadata), &[9; 32], &[("value", id)]).unwrap();
        for encoded in [Outer::First.encode(), Outer::Second.encode()] {
            let value = column(&schema, 0, &mut encoded.as_slice()).unwrap();
            assert_eq!(members(value.value(), 0).2, encoded);
        }
        for (duplicate_name, index) in [(true, 9), (false, 7)] {
            let mut damaged = declared.clone();
            let TypeDef::Variant(outer) = &mut damaged.types.types[id as usize].ty.type_def else {
                panic!("outer enum declaration");
            };
            if duplicate_name {
                outer.variants[1].name = outer.variants[0].name.clone();
            } else {
                outer.variants[1].index = outer.variants[0].index;
            }
            let metadata = Arc::new(RuntimeMetadataPrefixed(
                frame_metadata::META_RESERVED,
                RuntimeMetadata::V16(damaged),
            ));
            let error = Schema::new(metadata, &[9; 32], &[("value", id)]).unwrap_err();
            assert_eq!(error, SchemaError::DuplicateVariant { ty: id, index });
        }
    }
}
