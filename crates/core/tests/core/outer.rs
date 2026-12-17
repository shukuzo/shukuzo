//! The runtime's call and event enums are opaque values wherever they occur: the pallet and
//! variant their index bytes select and the bytes as the chain holds them.

mod derived;

use core::ops::ControlFlow;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array as _, ArrayRef, AsArray as _, StringViewArray, StructArray};
use arrow::datatypes::DataType;
use frame_decode::storage::{StorageEntryInfo, StorageTypeInfo};
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed, v14, v15, v16};
use parity_scale_codec::{Compact, Decode as _, DecodeAll as _, Encode};
use scale_info::form::PortableForm;
use scale_info::{MetaType, TypeDef, TypeDefPrimitive, TypeInfo};
use shukuzo_core::decode::DecodeError;
use shukuzo_core::decode::program::Program;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::declaration::{self, Runtime};
use shukuzo_core::schema::{OuterEnum, SchemaError};
use shukuzo_test_utils::vectors;

use crate::extrinsic::table;
use crate::outer::derived::{
    Call, Class, DeepCall, Hidden, IdenticalCall, IdenticalEvent, Inner, Item, Ledger, ListCall,
    Outer, RecursiveCall, RemarkCall, RemarkEvent, Tree, Wrapped,
};
use crate::support::decode;
use crate::support::extrinsic::Body;
use crate::support::schema::Declared;

/// The pallet, name, and encoded bytes of the outer enum value at `row`.
pub fn members(value: &ArrayRef, row: usize) -> (String, String, Vec<u8>) {
    let value = value.as_struct();
    let member = |name| value.column_by_name(name).unwrap();
    (
        member("pallet").as_string_view().value(row).to_owned(),
        member("name").as_string_view().value(row).to_owned(),
        member("encoded").as_binary_view().value(row).to_vec(),
    )
}

/// The protected Finney V16 metadata.
fn finney() -> Arc<RuntimeMetadataPrefixed> {
    let bytes = vectors::protected("shapes/finney/metadata.scale");
    Arc::new(RuntimeMetadataPrefixed::decode_all(&mut bytes.as_slice()).unwrap())
}

/// The call bytes of every protected Finney body, with the pallet and call frame-decode names.
fn finney_calls(metadata: &RuntimeMetadata) -> Vec<(String, String, Vec<u8>)> {
    let RuntimeMetadata::V16(metadata) = metadata else { panic!("Finney V16") };
    let mut calls = Vec::new();
    for number in [8_870_129, 8_870_204, 8_874_603] {
        let vector: serde_json::Value =
            serde_json::from_slice(&vectors::protected(format!("shapes/finney/{number}.json")))
                .unwrap();
        for body in vector["body"].as_array().unwrap() {
            let bytes = hex::decode(body.as_str().unwrap()).unwrap();
            let decoded = frame_decode::extrinsics::decode_extrinsic(
                &mut bytes.as_slice(),
                metadata,
                &metadata.types,
            )
            .unwrap();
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
    for (spec, metadata, _identity, blocks) in table::runtimes() {
        let RuntimeMetadata::V14(declared) = &metadata.1 else { panic!("V14 metadata") };
        let body = Body::try_new(&metadata.1).unwrap().unwrap();
        for (number, extrinsics) in blocks {
            let encoded: Vec<_> = extrinsics.iter().map(|bytes| Some(&bytes[..])).collect();
            let rows = body.decode(&encoded, &mut Charge::default()).unwrap();
            let calls = rows.as_struct().column_by_name("call").unwrap().as_struct();
            let pallets = calls.column_by_name("pallet").unwrap().as_string_view();
            let names = calls.column_by_name("name").unwrap().as_string_view();
            let call_bytes = calls.column_by_name("encoded").unwrap().as_binary_view();
            for (index, bytes) in extrinsics.iter().enumerate() {
                let at = format!("spec {spec} block {number} extrinsic {index}");
                let decoded = frame_decode::extrinsics::decode_extrinsic(
                    &mut bytes.as_slice(),
                    declared,
                    &declared.types,
                )
                .unwrap();
                assert_eq!(
                    (
                        pallets.value(index).to_owned(),
                        names.value(index).to_owned(),
                        call_bytes.value(index).to_vec(),
                    ),
                    (
                        decoded.pallet_name().to_owned(),
                        decoded.call_name().to_owned(),
                        bytes[decoded.call_data_range()].to_vec(),
                    ),
                    "{at}"
                );
                assert_eq!(body.encode(rows.as_ref(), index).unwrap(), *bytes, "{at}");
            }
        }
    }
}

/// Every tracked Finney metadata: the V14 bodies' runtimes, the V16 shape, the raw-signer
/// runtime and the two recorded runtime codes.
fn finney_metadatas() -> Vec<(String, Arc<RuntimeMetadataPrefixed>)> {
    let mut metadatas: Vec<_> = table::runtimes()
        .into_iter()
        .map(|(spec, metadata, _, _)| (format!("spec {spec}"), metadata))
        .collect();
    metadatas.push(("shapes/finney".into(), finney()));
    let mut raw_signer = Vec::new();
    let _ = std::io::Read::read_to_end(
        &mut flate2::read::GzDecoder::new(
            &vectors::protected("finney-raw-signer/metadata.scale.gz")[..],
        ),
        &mut raw_signer,
    )
    .unwrap();
    let recorded = [
        "runtime/47f71ceaefa492ccd4aa4f795a4b6f612c37377ba9abd064d74602035ef1229f.metadata",
        "runtime/739c4e2fd73553e1f28e3eb3559111ffc78b19067d371af24a28d036460c8c77.metadata",
    ];
    for (name, bytes) in core::iter::once(("finney-raw-signer", raw_signer))
        .chain(recorded.map(|path| (path, vectors::protected(path))))
    {
        metadatas.push((
            name.into(),
            Arc::new(RuntimeMetadataPrefixed::decode_all(&mut bytes.as_slice()).unwrap()),
        ));
    }
    assert_eq!(metadatas.len(), 47);
    metadatas
}

fn tree_opaques(tree: &declaration::Tree, path: &str, found: &mut Vec<(String, bool)>) {
    match tree {
        declaration::Tree::OuterCall | declaration::Tree::OuterEvent => {
            found.push((path.to_owned(), true))
        }
        declaration::Tree::Recursive(_) => found.push((path.to_owned(), false)),
        declaration::Tree::Option(inner)
        | declaration::Tree::List { element: inner, length: _ }
        | declaration::Tree::Compact(inner)
        | declaration::Tree::Wrapper { inner, path: _ }
        | declaration::Tree::Named { inner, path: _ } => tree_opaques(inner, path, found),
        declaration::Tree::Record(members) => {
            for (name, member) in members {
                let child = match name {
                    Some(name) => format!("{path}.{name}"),
                    None => path.to_owned(),
                };
                tree_opaques(member, &child, found);
            }
        }
        declaration::Tree::Enum(arms) => {
            for arm in arms {
                let child = format!("{path}.{}", arm.name);
                for (_, member) in &arm.fields {
                    tree_opaques(member, &child, found);
                }
            }
        }
        declaration::Tree::Primitive(_)
        | declaration::Tree::Bytes(_)
        | declaration::Tree::Bits(_)
        | declaration::Tree::Account
        | declaration::Tree::ModuleError => {}
    }
}

fn storage_values<M: StorageEntryInfo + StorageTypeInfo<TypeId = u32>>(
    declared: &M,
    runtime: &Runtime<'_>,
    found: &mut Vec<(String, bool)>,
) {
    for (pallet, entry) in declared.storage_tuples() {
        let info = declared.storage_info(&pallet, &entry).unwrap();
        let path = format!("{pallet}.{entry}");
        for key in info.keys.iter() {
            let wire = runtime.tree(key.key_id).unwrap();
            assert!(wire.definitions.is_empty(), "{path} key recursive");
            tree_opaques(&wire.root, &path, found);
        }
        let wire = runtime.tree(info.value_id).unwrap();
        assert!(wire.definitions.is_empty(), "{path} value recursive");
        tree_opaques(&wire.root, &path, found);
    }
}

#[test]
fn finney_values_hold_no_opaque_type_but_call_and_event() {
    let mut outer = 0;
    for (name, metadata) in finney_metadatas() {
        let runtime = Runtime::read(&metadata.1).unwrap();
        let mut found = Vec::new();
        #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
        match &metadata.1 {
            RuntimeMetadata::V14(declared) => storage_values(declared, &runtime, &mut found),
            RuntimeMetadata::V15(declared) => storage_values(declared, &runtime, &mut found),
            RuntimeMetadata::V16(declared) => storage_values(declared, &runtime, &mut found),
            _ => panic!("{name}: portable metadata"),
        }
        let body = Body::try_new(&metadata.1).unwrap().unwrap();
        assert!(body.wire.definitions.is_empty(), "{name}: recursive extrinsic");
        for (path, is_outer) in &found {
            assert!(*is_outer, "{name}: {path} is an opaque value other than a call or an event");
        }
        outer += found.len();
    }
    assert!(outer > 0, "no call or event value found");
}

#[test]
fn finney_events_are_their_pallet_name_and_bytes() {
    let metadata = finney();
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("Finney V16") };
    let records = declared.storage_info("System", "Events").unwrap().value_id;
    let runtime = Runtime::read(&metadata.1).unwrap();
    let events_declared = Declared::try_new(Arc::clone(&metadata), records).unwrap();
    let DataType::List(record) = events_declared.field.data_type() else { panic!("event records") };
    let DataType::Struct(record) = record.data_type() else { panic!("event record") };
    assert_eq!(
        record.iter().map(|field| field.name()).collect::<Vec<_>>(),
        ["phase", "event", "topics"]
    );
    let DataType::Struct(event) = record[1].data_type() else { panic!("event value") };
    assert_eq!(
        event.iter().map(|field| field.name()).collect::<Vec<_>>(),
        ["pallet", "name", "encoded"]
    );
    assert_eq!(runtime.outer()[1], Some(declared.outer_enums.event_enum_ty.id));
    assert!(event.iter().all(|field| field.metadata().is_empty()));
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
            serde_json::from_slice(&vectors::protected(format!("shapes/finney/{number}.json")))
                .unwrap();
        let bytes = hex::decode(vector["events"].as_str().unwrap()).unwrap();
        let mut input = bytes.as_slice();
        let value = decode::column(&events_declared, &mut input).unwrap();
        assert_eq!(input, b"");
        let items = value.value().as_list::<i32>().values();
        let events = items.as_struct().column_by_name("event").unwrap();
        for row in 0..events.len() {
            let (pallet, name, encoded) = members(events, row);
            assert_eq!((pallet.clone(), name.clone()), named(&encoded));
            succeeded += usize::from(pallet == "System" && name == "ExtrinsicSuccess");
        }
        assert_eq!(events_declared.encode(value.value().as_ref(), 0).unwrap(), Some(bytes));
    }
    assert!(succeeded > 0);
}

#[test]
fn nested_calls_are_their_pallet_name_and_bytes() {
    let metadata = finney();
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("Finney V16") };
    let call = declared.outer_enums.call_enum_ty.id;
    let sequence = declared
        .types
        .types
        .iter()
        .find(|ty| matches!(&ty.ty.type_def, TypeDef::Sequence(item) if item.type_param.id == call))
        .unwrap()
        .id;
    let seq_declared = Declared::try_new(Arc::clone(&metadata), sequence).unwrap();
    let calls = finney_calls(&metadata.1);
    let mut bytes = Compact(calls.len() as u32).encode();
    for (_, _, call) in &calls {
        bytes.extend_from_slice(call);
    }
    let mut input = bytes.as_slice();
    let value = decode::column(&seq_declared, &mut input).unwrap();
    assert_eq!(input, [0_u8; 0]);
    let items = value.value().as_list::<i32>().values();
    assert_eq!(items.len(), calls.len());
    let program = seq_declared.program();
    let mut charge = Charge::default();
    let (decoder, rest) =
        program.decoder(1, &mut charge).unwrap().append(&bytes, &mut charge).unwrap();
    assert_eq!(rest, [0_u8; 0]);
    let batch = decoder.finish(&mut charge).unwrap();
    let batch = batch.value().as_list::<i32>().values();
    assert_eq!(batch, items);
    let mut doubled = Compact(u32::try_from(calls.len() * 2).unwrap()).encode();
    for _ in 0..2 {
        for (_, _, call) in &calls {
            doubled.extend_from_slice(call);
        }
    }
    let twice = program
        .decoder(1, &mut charge)
        .unwrap()
        .append(&doubled, &mut charge)
        .unwrap()
        .0
        .finish(&mut charge)
        .unwrap();
    let twice = twice.value().as_list::<i32>().values();
    for (member, names) in [
        ("pallet", calls.iter().map(|(pallet, _, _)| pallet).collect::<Vec<_>>()),
        ("name", calls.iter().map(|(_, name, _)| name).collect()),
    ] {
        let held = |values: &ArrayRef| -> usize {
            values
                .as_struct()
                .column_by_name(member)
                .unwrap()
                .as_string_view()
                .data_buffers()
                .iter()
                .map(arrow::buffer::Buffer::len)
                .sum()
        };
        let long: Vec<_> = names.into_iter().filter(|name| name.len() > 12).collect();
        let distinct: std::collections::BTreeSet<_> = long.iter().collect();
        assert!(long.len() > distinct.len(), "{member}: a long name repeats");
        assert_eq!(held(batch), held(twice), "{member}: shared name buffers do not grow with rows");
    }
    for (row, (pallet, name, call)) in calls.into_iter().enumerate() {
        assert_eq!(members(items, row), (pallet, name, call));
    }
    assert_eq!(seq_declared.encode(value.value().as_ref(), 0).unwrap(), Some(bytes));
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
    let metadata = finney();
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("Finney V16") };
    let call_declared =
        Declared::try_new(Arc::clone(&metadata), declared.outer_enums.call_enum_ty.id).unwrap();
    let (_, _, call) = finney_calls(&metadata.1).swap_remove(0);
    let value = decode::column(&call_declared, &mut call.as_slice()).unwrap();
    let value = value.value();
    assert_eq!(call_declared.encode(value.as_ref(), 0).unwrap(), Some(call.clone()));
    let unnamed = replace(
        &replace(value, "pallet", Arc::new(StringViewArray::from(vec![None::<&str>]))),
        "name",
        Arc::new(StringViewArray::from(vec![None::<&str>])),
    );
    assert_eq!(call_declared.encode(unnamed.as_ref(), 0).unwrap(), Some(call));

    for (call, encoded) in
        [(scale_info::meta_type::<u8>(), vec![7]), (scale_info::meta_type::<()>(), vec![])]
    {
        let metadata = declaring(call, scale_info::meta_type::<()>(), &[]);
        let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
        let call_declared =
            Declared::try_new(Arc::clone(&metadata), declared.outer_enums.call_enum_ty.id).unwrap();
        let value = decode::column(&call_declared, &mut encoded.as_slice()).unwrap();
        let value = value.value();
        assert_eq!(call_declared.encode(value.as_ref(), 0).unwrap(), Some(encoded.clone()));

        let child = value.as_struct().column_by_name("encoded").unwrap();
        let null_child = arrow::array::make_array(
            child
                .to_data()
                .into_builder()
                .nulls(Some(arrow::buffer::NullBuffer::new_null(1)))
                .build()
                .unwrap(),
        );
        assert!(null_child.is_null(0));
        let damaged = replace(value, "encoded", null_child);
        assert!(damaged.is_valid(0));
        assert_eq!(call_declared.encode(damaged.as_ref(), 0).unwrap(), None);
    }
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
                pallet("System", 0, scale_info::meta_type::<System>()),
                pallet("Balances", 5, scale_info::meta_type::<Balances>()),
            ],
            v14::ExtrinsicMetadata {
                ty: scale_info::meta_type::<()>(),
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
    let metadata = v14_events(scale_info::meta_type::<RuntimeEvent>());
    let event = id(&metadata, "RuntimeEvent");
    let runtime = Runtime::read(&metadata.1).unwrap();
    let declared = Declared::try_new(Arc::clone(&metadata), event).unwrap();
    assert_eq!(runtime.outer()[1], Some(event));
    assert!(declared.field.metadata().is_empty());
    let DataType::Struct(fields) = declared.field.data_type() else { panic!("outer value") };
    assert_eq!(
        fields.iter().map(|field| field.name()).collect::<Vec<_>>(),
        ["pallet", "name", "encoded"]
    );
    let encoded = [5, 0, 9, 0, 0, 0, 0, 0, 0, 0];
    let value = decode::column(&declared, &mut &encoded[..]).unwrap();
    assert_eq!(members(value.value(), 0), ("Balances".into(), "Transfer".into(), encoded.to_vec()));

    // Two candidates leave the event enum undeclared: its values map like any other enum.
    let twins = v14_events(scale_info::meta_type::<(RuntimeEvent, Twin)>());
    let event = id(&twins, "RuntimeEvent");
    let declared = Declared::try_new(twins, event).unwrap();
    let DataType::Struct(fields) = declared.field.data_type() else { panic!("enum value") };
    assert!(fields.find("encoded").is_none());
}

/// V16 metadata declaring `call` as its extrinsics' call and its call enum, `event` as its event
/// enum, and registering each of up to two `also` as a custom value's type.
fn declaring(call: MetaType, event: MetaType, also: &[MetaType]) -> Arc<RuntimeMetadataPrefixed> {
    let unit = scale_info::meta_type::<()>();
    Arc::new(RuntimeMetadataPrefixed(
        frame_metadata::META_RESERVED,
        RuntimeMetadata::V16(v16::RuntimeMetadataV16::new(
            Vec::new(),
            v16::ExtrinsicMetadata {
                versions: vec![4],
                address_ty: scale_info::meta_type::<[u8; 32]>(),
                signature_ty: scale_info::meta_type::<[u8; 64]>(),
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
) -> (Option<String>, Option<String>, Vec<u8>) {
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
    let call = declared.outer_enums.call_enum_ty.id;
    assert!(Body::try_new(&metadata.1).unwrap().is_some());
    let call_declared = Declared::try_new(metadata, call).unwrap();
    let mut cursor = encoded;
    let value = decode::column(&call_declared, &mut cursor).unwrap();
    assert_eq!(cursor, [0_u8; 0]);
    let value = value.value().as_struct();
    let text = |name| {
        let text = value.column_by_name(name).unwrap().as_string_view();
        if text.is_valid(0) { Some(text.value(0).to_owned()) } else { None }
    };
    let encoded_bytes = value.column_by_name("encoded").unwrap().as_binary_view().value(0).to_vec();
    (text("pallet"), text("name"), encoded_bytes)
}

#[test]
fn outer_values_carry_what_the_metadata_declares() {
    let put = Call::Ledger(Ledger::Put(Tree::Branch(vec![
        Tree::Leaf(1),
        Tree::Branch(vec![Tree::Leaf(2)]),
    ])))
    .encode();
    assert_eq!(
        opaque(
            declaring(scale_info::meta_type::<Call>(), scale_info::meta_type::<()>(), &[]),
            &put
        ),
        (Some("Ledger".into()), Some("Put".into()), put)
    );
    let remark = Call::Remark(vec![1, 2]).encode();
    assert_eq!(
        opaque(
            declaring(scale_info::meta_type::<Call>(), scale_info::meta_type::<()>(), &[]),
            &remark
        ),
        (Some("Remark".into()), None, remark)
    );
    // A call type that is not an enum names neither.
    assert_eq!(
        opaque(declaring(scale_info::meta_type::<()>(), scale_info::meta_type::<()>(), &[]), &[]),
        (None, None, Vec::new())
    );
}

#[derive(Encode, TypeInfo)]
struct Root {
    skipped: Hidden,
    visible: Tree,
}

#[test]
fn a_recursive_type_inside_and_outside_a_call_decodes_alike() {
    let metadata = declaring(
        scale_info::meta_type::<RecursiveCall>(),
        scale_info::meta_type::<()>(),
        &[scale_info::meta_type::<Root>()],
    );
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
    let root = declared.custom.map["first"].ty.id;
    let encoded = Root {
        skipped: Hidden {
            call: RecursiveCall::Wrap(Box::new(Hidden {
                call: RecursiveCall::Stop,
                tree: Tree::Branch(vec![Tree::Branch(vec![Tree::Leaf(1)])]),
            })),
            tree: Tree::Branch(vec![Tree::Leaf(2)]),
        },
        visible: Tree::Branch(vec![Tree::Branch(vec![Tree::Leaf(3)]), Tree::Leaf(4)]),
    }
    .encode();
    let root_declared = Declared::try_new(Arc::clone(&metadata), root).unwrap();
    let mut charge = Charge::default();
    let program = root_declared.selected(&[&[1]]);
    let (decoder, rest) =
        program.decoder(1, &mut charge).unwrap().append(&encoded, &mut charge).unwrap();
    assert_eq!(rest, [0_u8; 0]);
    let programmed = decoder.finish(&mut charge).unwrap();
    let whole = decode::rows(&root_declared.program(), &[&encoded]).unwrap();
    assert_eq!(
        programmed.value().as_struct().column(0).to_data(),
        whole.value().as_struct().column(1).to_data()
    );
    assert_eq!(
        programmed.value().as_struct().column(0).as_binary_view().value(0),
        Tree::Branch(vec![Tree::Branch(vec![Tree::Leaf(3)]), Tree::Leaf(4)]).encode()
    );
}

/// V16 metadata whose call enum has one variant `Deep` over a chain of `depth` distinct
/// single-field types ending in `u8`.
fn nested(depth: usize) -> Arc<RuntimeMetadataPrefixed> {
    let mut metadata =
        declaring(scale_info::meta_type::<DeepCall>(), scale_info::meta_type::<()>(), &[]);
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
    assert_eq!(opaque(nested(40), &[0, 7]), (Some("Deep".into()), None, vec![0, 7]));
    assert_eq!(opaque(reused(40, 10), &[0, 7, 8]), (Some("Deep".into()), None, vec![0, 7, 8]));
    for (metadata, compiles) in
        [(nested(70), false), (reused(40, 30), false), (grouped(40), true), (grouped(70), false)]
    {
        let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
        let call = declared.outer_enums.call_enum_ty.id;
        let result = Declared::try_new(metadata, call);
        if compiles {
            let _ = result.unwrap().program();
            continue;
        }
        let refused = result.err().unwrap();
        assert!(matches!(refused, SchemaError::NestingTooDeep { ty: _ }), "{refused:?}");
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

/// `nested(base)` with the chain beside `wrapping` more single-field types over it:
/// `Deep((chain, wrapped))`.
fn reused(base: usize, wrapping: usize) -> Arc<RuntimeMetadataPrefixed> {
    let mut metadata = nested(base);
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
    let call_declared = Declared::try_new(metadata, call as u32).unwrap();
    let refused = decode::column(&call_declared, &mut encoded.as_slice()).map(drop).unwrap_err();
    assert!(matches!(decode::cause(&refused), DecodeError::ValueTooDeep));
    assert_eq!(
        DecodeError::ValueTooDeep.to_string(),
        "a value nests more than 1028 values of recursive types"
    );
}

/// V16 metadata whose call enum has one variant `Deep` over the type `build` adds to the
/// registry and returns.
fn deep_call<F: FnOnce(&mut Vec<scale_info::PortableType>) -> u32>(
    build: F,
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

fn unnamed<Types: IntoIterator<Item = u32>>(types: Types) -> TypeDef<PortableForm> {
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
    let metadata = deep_call(|registry| {
        let byte = add(registry, TypeDef::Primitive(TypeDefPrimitive::U8));
        add(registry, unnamed(core::iter::repeat_n(byte, 200_000)))
    });
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
    let call = declared.outer_enums.call_enum_ty.id;
    let call_declared = Declared::try_new(Arc::clone(&metadata), call).unwrap();
    let program = call_declared.program();
    let mut charge = Charge::default();
    let short = program
        .decoder(1, &mut charge)
        .unwrap()
        .append(&[0, 1, 2], &mut charge)
        .map(drop)
        .unwrap_err();
    assert!(
        matches!(decode::cause(&short), DecodeError::Decode(source) if *source == u8::decode(&mut &[][..]).unwrap_err())
    );

    let mut encoded = vec![0];
    encoded.extend((0..200_000).map(|index| (index % 256) as u8));
    let mut charge = Charge::default();
    let (decoder, rest) =
        program.decoder(1, &mut charge).unwrap().append(&encoded, &mut charge).unwrap();
    assert_eq!(rest, [0_u8; 0]);
    let column = decoder.finish(&mut charge).unwrap();
    assert_eq!(
        column.value().as_struct().column_by_name("encoded").unwrap().as_binary_view().value(0),
        encoded
    );
}

#[test]
fn a_compact_reports_no_more_types_than_a_walk_nests() {
    for (depth, compiles) in [(20, true), (70, false)] {
        let metadata = deep_call(|registry| {
            let mut inner = add(registry, TypeDef::Primitive(TypeDefPrimitive::U32));
            for _ in 0..depth {
                inner = add(registry, unnamed([inner]));
            }
            add(registry, TypeDef::Compact(scale_info::TypeDefCompact { type_param: inner.into() }))
        });
        let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
        let call = declared.outer_enums.call_enum_ty.id;
        match Declared::try_new(Arc::clone(&metadata), call) {
            Ok(call_declared) => {
                assert!(compiles, "{depth}");
                let runtime = Runtime::read(&metadata.1).unwrap();
                let outer_call = crate::support::schema::store_outer(
                    OuterEnum::Call,
                    &runtime.outer_tree(call).unwrap(),
                    |site| {
                        Ok(if matches!(site.tree, declaration::Tree::Compact(_)) {
                            vec![(String::from("compact"), 0)]
                        } else {
                            Vec::new()
                        })
                    },
                );
                let binding = shukuzo_core::decode::program::declared::Binding {
                    tree: &call_declared.wire.root,
                    definitions: &call_declared.wire.definitions,
                    outer: [Some(&outer_call), None],
                };
                let scanner = Program::reporting(
                    &binding,
                    &crate::support::schema::scan_selection(),
                    shukuzo_core::decode::program::declared::Report::Members(
                        &mut |site| match site {
                            shukuzo_core::decode::program::declared::Site::Local(site) => {
                                Ok(matches!(site.tree, declaration::Tree::Compact(_)).then_some(0))
                            }
                            shukuzo_core::decode::program::declared::Site::Stored(aliases) => {
                                Ok(aliases.iter().any(|(path, _)| path == "compact").then_some(0))
                            }
                        },
                    ),
                    &mut Charge::default(),
                )
                .unwrap();
                let mut input = &[0, 4][..];
                let mut found = Vec::new();
                let _ = scanner
                    .scan::<(), _>(&mut input, 1, &mut Charge::default(), |_, _, values| {
                        found.extend_from_slice(values);
                        ControlFlow::Continue(())
                    })
                    .unwrap();
                assert_eq!(found, [(0, 1..2)]);
            }
            Err(refused) => {
                assert!(!compiles, "{depth}: {refused:?}");
                assert!(matches!(refused, SchemaError::NestingTooDeep { ty: _ }), "{refused:?}");
            }
        }
    }
}

#[test]
fn an_outer_compact_over_another_outer_type_is_refused() {
    for (call, event, root) in [
        (
            scale_info::meta_type::<Compact<u32>>(),
            scale_info::meta_type::<u32>(),
            scale_info::meta_type::<Compact<u32>>(),
        ),
        (
            scale_info::meta_type::<Compact<Endless>>(),
            scale_info::meta_type::<()>(),
            scale_info::meta_type::<Vec<Compact<Endless>>>(),
        ),
    ] {
        let metadata = declaring(call, event, &[root]);
        let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
        let root_id = declared.custom.map["first"].ty.id;
        let runtime = Runtime::read(&metadata.1).unwrap();
        let [outer_call, outer_event] = runtime.outer();
        let build = || -> Result<_, shukuzo_core::schema::alignment::AlignmentError> {
            let outer = [
                outer_call
                    .map(|id| {
                        let bytes = shukuzo_core::decode::program::walk::encode(
                            OuterEnum::Call,
                            &runtime.outer_tree(id).unwrap(),
                            |_| Ok(Vec::new()),
                        )?;
                        Ok::<_, shukuzo_core::schema::alignment::AlignmentError>(
                            shukuzo_core::decode::program::walk::Stored::read(
                                &bytes,
                                &mut Charge::default(),
                            )
                            .unwrap(),
                        )
                    })
                    .transpose()?,
                outer_event
                    .map(|id| {
                        let bytes = shukuzo_core::decode::program::walk::encode(
                            OuterEnum::Event,
                            &runtime.outer_tree(id).unwrap(),
                            |_| Ok(Vec::new()),
                        )?;
                        Ok::<_, shukuzo_core::schema::alignment::AlignmentError>(
                            shukuzo_core::decode::program::walk::Stored::read(
                                &bytes,
                                &mut Charge::default(),
                            )
                            .unwrap(),
                        )
                    })
                    .transpose()?,
            ];
            let wire = runtime.tree(root_id).unwrap();
            let binding = shukuzo_core::decode::program::declared::Binding {
                tree: &wire.root,
                definitions: &wire.definitions,
                outer: [outer[0].as_ref(), outer[1].as_ref()],
            };
            shukuzo_core::schema::alignment::Declaration::bound(
                "value",
                &binding,
                &mut Charge::default(),
            )
        };
        let refused = build().err().unwrap();
        assert!(refused.is_incompatible(), "{refused:?}");
    }
}

#[test]
fn outer_values_state_their_kind() {
    let metadata = declaring(
        scale_info::meta_type::<RemarkCall>(),
        scale_info::meta_type::<RemarkEvent>(),
        &[],
    );
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
    let runtime = Runtime::read(&metadata.1).unwrap();
    for (id, expected, root) in [
        (declared.outer_enums.call_enum_ty.id, OuterEnum::Call, declaration::Tree::OuterCall),
        (declared.outer_enums.event_enum_ty.id, OuterEnum::Event, declaration::Tree::OuterEvent),
    ] {
        let wire = runtime.tree(id).unwrap();
        assert_eq!(wire.root, root);
        assert_eq!(runtime.outer()[usize::from(expected == OuterEnum::Event)], Some(id));
    }
}

type OpaqueItem = (u32, Vec<u8>, u32, u8);

/// A list item's opaque field is cut where it lies, even where another field of the item has the
/// same layout before it and fixed fields after it.
#[test]
fn a_list_item_cuts_its_opaque_field_where_it_lies() {
    let metadata = declaring(
        scale_info::meta_type::<u32>(),
        scale_info::meta_type::<()>(),
        &[scale_info::meta_type::<Vec<OpaqueItem>>()],
    );
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
    let list = declared.custom.map["first"].ty.id;
    let list_declared = Declared::try_new(Arc::clone(&metadata), list).unwrap();
    let encoded = vec![(1_u32, Vec::<u8>::new(), 2_u32, 3_u8), (4, vec![5], 6, 7)].encode();
    for program in [list_declared.program(), list_declared.selected(&[&[0, 2]])] {
        let mut inputs = [&encoded[..], &encoded[..]];
        let mut charge = Charge::default();
        let column = program
            .decoder(2, &mut charge)
            .unwrap()
            .extend(&mut inputs, &mut charge)
            .unwrap()
            .finish(&mut charge)
            .unwrap();
        assert!(inputs.iter().all(|rest| rest.is_empty()));
        let items = column.value().as_list::<i32>().values().as_struct().clone();
        let opaque = items.column(if items.num_columns() == 4 { 2 } else { 0 }).as_struct();
        let bytes = opaque.column_by_name("encoded").unwrap().as_binary_view();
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
    let metadata = declaring(
        scale_info::meta_type::<u32>(),
        scale_info::meta_type::<()>(),
        &[scale_info::meta_type::<Vec<Endless>>()],
    );
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
    let list = declared.custom.map["first"].ty.id;
    let list_declared = Declared::try_new(Arc::clone(&metadata), list).unwrap();
    let program = list_declared.program();
    let mut inputs = [&[0_u8][..]];
    let mut charge = Charge::default();
    let column = program
        .decoder(1, &mut charge)
        .unwrap()
        .extend(&mut inputs, &mut charge)
        .unwrap()
        .finish(&mut charge)
        .unwrap();
    assert_eq!(inputs[0], [0_u8; 0]);
    assert_eq!(column.value().as_list::<i32>().value_length(0), 0);
}

type VariableItem = (Vec<Compact<u32>>, Option<u16>, Vec<Vec<u8>>);

/// A list's items of varying layout are cut item by item through nested lists, options and
/// compacts, and a non-canonical compact inside one refuses as the codec does.
#[test]
fn a_list_cuts_items_of_varying_layout_and_refuses_a_non_canonical_compact() {
    let metadata = declaring(
        scale_info::meta_type::<bool>(),
        scale_info::meta_type::<()>(),
        &[scale_info::meta_type::<Vec<VariableItem>>()],
    );
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
    let list = declared.custom.map["first"].ty.id;
    let list_declared = Declared::try_new(Arc::clone(&metadata), list).unwrap();
    let program = list_declared.program();
    let items: Vec<VariableItem> = vec![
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
        .decoder(2, &mut charge)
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

    let mut refused = encoded.clone();
    let at = refused.windows(2).position(|pair| pair == [0x04, 0xB1]).unwrap();
    refused[at] = 0x05;
    refused[at + 1] = 0x00;
    let expected = parity_scale_codec::Decode::decode(&mut &[0x05_u8, 0x00][..])
        .map(|Compact::<u32>(value)| value)
        .unwrap_err();
    let mut charge = Charge::default();
    let error = program
        .decoder(1, &mut charge)
        .unwrap()
        .extend(&mut [&refused[..]], &mut charge)
        .unwrap_err();
    assert!(matches!(decode::cause(&error), DecodeError::Decode(source) if *source == expected));
}

/// A cut entering as many levels as compiled types may nest decodes its value: the levels are
/// bounded where the declaration compiles, one type deeper is refused there.
#[test]
fn a_list_cut_nested_as_deep_as_types_may_nest_decodes() {
    let compile = |depth: usize| {
        let mut metadata = declaring(
            scale_info::meta_type::<ListCall>(),
            scale_info::meta_type::<()>(),
            &[scale_info::meta_type::<Vec<ListCall>>()],
        );
        let RuntimeMetadata::V16(declared) = &mut Arc::get_mut(&mut metadata).unwrap().1 else {
            panic!("V16 metadata")
        };
        let call = declared.outer_enums.call_enum_ty.id;
        let list = declared.custom.map["first"].ty.id;
        let types = &mut declared.types.types;
        let TypeDef::Variant(variants) = &types[call as usize].ty.type_def else {
            panic!("call enum")
        };
        let byte = variants.variants[0].fields[0].ty.id;
        let mut inner = variants.variants[1].fields[0].ty.id;
        for _ in 0..depth {
            inner = add(types, unnamed([inner, byte]));
        }
        let TypeDef::Variant(variants) = &mut types[call as usize].ty.type_def else {
            panic!("call enum")
        };
        variants.variants[1].fields[0].ty = inner.into();
        Declared::try_new(metadata, list).map(|declared| declared.program())
    };
    let depth = (0..70).rev().find(|&depth| compile(depth).is_ok()).unwrap();
    assert!(depth > 55, "{depth}");
    let refused = compile(depth + 1).unwrap_err();
    assert!(matches!(refused, SchemaError::NestingTooDeep { ty: _ }), "{refused:?}");
    let program = compile(depth).unwrap();
    let deep = [vec![1, 0], vec![7; depth]].concat();
    let encoded = [vec![8], deep.clone(), vec![0, 7]].concat();
    let mut inputs = [&encoded[..]];
    let mut charge = Charge::default();
    let column = program
        .decoder(1, &mut charge)
        .unwrap()
        .extend(&mut inputs, &mut charge)
        .unwrap()
        .finish(&mut charge)
        .unwrap();
    assert_eq!(inputs[0], [0_u8; 0]);
    let items = column.value().as_list::<i32>().values().clone();
    assert_eq!(members(&items, 0).2, deep);
    assert_eq!(members(&items, 1).2, [0, 7]);
}

#[derive(Encode, TypeInfo)]
struct Weight {
    time: Compact<u64>,
    size: Compact<u64>,
}

#[derive(Encode, TypeInfo)]
struct Fee {
    base: Compact<u64>,
    length: Compact<u64>,
    tip: Compact<u64>,
}

#[derive(Encode, TypeInfo)]
struct DispatchCharge {
    weight: Weight,
    class: Class,
    fee: Fee,
}

#[test]
fn a_list_cuts_variants_inside_variant_arms_and_refuses_an_unknown_inner_index() {
    let metadata = declaring(
        scale_info::meta_type::<bool>(),
        scale_info::meta_type::<()>(),
        &[scale_info::meta_type::<Vec<(Item, DispatchCharge, Compact<u32>)>>()],
    );
    let RuntimeMetadata::V16(declared) = &metadata.1 else { panic!("V16 metadata") };
    let list = declared.custom.map["first"].ty.id;
    let list_declared = Declared::try_new(Arc::clone(&metadata), list).unwrap();
    let program = list_declared.program();
    let info = |time, size, class| DispatchCharge {
        weight: Weight { time: Compact(time), size: Compact(size) },
        class,
        fee: Fee { base: Compact(time), length: Compact(5), tip: Compact(size) },
    };
    let items = vec![
        (Item::Inner(Wrapped(Inner::Fixed(7))), info(1, 2, Class::Normal), Compact(1_u32)),
        (
            Item::Inner(Wrapped(Inner::Bytes(vec![1, 2, 3]))),
            info(u64::MAX, 70_000, Class::Operational),
            Compact(300),
        ),
        (Item::Inner(Wrapped(Inner::Bytes(Vec::new()))), info(1, 2, Class::Normal), Compact(1)),
        (Item::Pair(9, vec![4]), info(0, 0, Class::Normal), Compact(u32::MAX)),
    ];
    let encoded = items.encode();
    let decode = |inputs: &mut [&[u8]]| {
        let mut charge = Charge::default();
        program
            .decoder(inputs.len(), &mut charge)
            .unwrap()
            .extend(inputs, &mut charge)
            .map(|decoder| decoder.finish(&mut charge).unwrap())
    };
    let mut inputs = [&encoded[..], &encoded[..]];
    let column = decode(&mut inputs).unwrap();
    assert!(inputs.iter().all(|rest| rest.is_empty()));
    let together = column.value().as_list::<i32>();
    assert_eq!(together.value_length(1), 4);
    for (index, item) in items.iter().enumerate() {
        let alone = vec![item].encode();
        let column = decode(&mut [&alone[..]]).unwrap();
        assert_eq!(
            together.value(1).slice(index, 1).to_data(),
            column.value().as_list::<i32>().value(0).to_data()
        );
    }

    let mut refused = encoded.clone();
    let at = 1 + items[0].encode().len() + 1;
    assert_eq!(refused[at], 1);
    refused[at] = 5;
    let alone = [&[4][..], &refused[at - 1..]].concat();
    let together = decode(&mut [&encoded[..], &refused[..]]).unwrap_err();
    assert!(matches!(decode::cause(&together), DecodeError::UnknownVariant { index: 5 }));
    let alone = decode(&mut [&alone[..]]).unwrap_err();
    assert!(matches!(decode::cause(&alone), DecodeError::UnknownVariant { index: 5 }));
}

#[test]
fn call_and_event_values_are_incompatible_even_with_identical_bytes() {
    assert_eq!(IdenticalCall::Remark(7).encode(), IdenticalEvent::Remark(7).encode());
    let metadata = declaring(
        scale_info::meta_type::<IdenticalCall>(),
        scale_info::meta_type::<IdenticalEvent>(),
        &[],
    );
    let RuntimeMetadata::V16(declared) = &metadata.1 else {
        panic!("V16 metadata");
    };
    let call = declared.outer_enums.call_enum_ty.id;
    let event = declared.outer_enums.event_enum_ty.id;
    for (left, right, expected) in
        [(call, call, true), (event, event, true), (call, event, false), (event, call, false)]
    {
        let before = Declared::try_new(Arc::clone(&metadata), left).unwrap();
        let after = Declared::try_new(Arc::clone(&metadata), right).unwrap();
        assert_eq!(before.wire == after.wire, expected);
    }

    let declared = |metadata: &RuntimeMetadata| {
        let runtime = Runtime::read(metadata).unwrap();
        let TypeDef::Variant(outer) =
            &runtime.registry().resolve(runtime.outer()[0].unwrap()).unwrap().type_def
        else {
            panic!("call enum")
        };
        outer
            .variants
            .iter()
            .map(|pallet| {
                let TypeDef::Variant(calls) =
                    &runtime.registry().resolve(pallet.fields[0].ty.id).unwrap().type_def
                else {
                    panic!("pallet call enum")
                };
                let calls: Vec<_> =
                    calls.variants.iter().map(|call| (call.index, call.name.clone())).collect();
                (pallet.index, pallet.name.clone(), calls)
            })
            .collect::<Vec<_>>()
    };
    let tables: Vec<_> = table::runtimes()
        .into_iter()
        .map(|(_, metadata, _, _)| {
            let body = Body::try_new(&metadata.1).unwrap().unwrap();
            (metadata, body)
        })
        .collect();
    let pair = tables
        .windows(2)
        .find(|pair| {
            let left = &pair[0];
            let right = &pair[1];
            declared(&left.0.1) != declared(&right.0.1) && left.1.wire == right.1.wire
        })
        .expect("adjacent compatible runtimes with different calls");
    let (metadata, left) = &pair[0];
    let again = Body::try_new(&metadata.1).unwrap().unwrap();
    assert_eq!(left.wire, again.wire);
}

#[test]
fn outer_enums_refuse_duplicate_names_and_indices() {
    for event in [false, true] {
        let metadata = if event {
            declaring(scale_info::meta_type::<()>(), scale_info::meta_type::<Outer>(), &[])
        } else {
            declaring(scale_info::meta_type::<Outer>(), scale_info::meta_type::<()>(), &[])
        };
        let RuntimeMetadata::V16(declared) = &metadata.1 else {
            panic!("V16 metadata");
        };
        let id = if event {
            declared.outer_enums.event_enum_ty.id
        } else {
            declared.outer_enums.call_enum_ty.id
        };
        let outer_declared = Declared::try_new(Arc::clone(&metadata), id).unwrap();
        for encoded in [Outer::First.encode(), Outer::Second.encode()] {
            let value = decode::column(&outer_declared, &mut encoded.as_slice()).unwrap();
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
            let error = Declared::try_new(metadata, id).err().unwrap();
            assert_eq!(error, SchemaError::DuplicateVariant { ty: id, index });
        }
    }
}
