use core::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray as _, BinaryArray, StructArray};
use arrow::compute;
use arrow::datatypes::{DataType, Field, FieldRef, Fields};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::config::ConfigOptions;
use datafusion::execution::memory_pool::{
    GreedyMemoryPool, MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
    UnboundedMemoryPool,
};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl as _,
};
use frame_decode::extrinsics::decode_extrinsic;
use frame_decode::helpers::decode_with_visitor;
use frame_decode::helpers::scale_decode::visitor::IgnoreVisitor;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::{Compact, Decode as _, DecodeAll as _, Encode};
use scale_info::TypeDef;
use shukuzo_core::decode::DecodeError;
use shukuzo_core::decode::program::{Binding, Program};
use shukuzo_core::error::ErrorKind;
use shukuzo_core::extrinsic::Envelope;
use shukuzo_core::extrinsic::table::{self, DeclaredBody};
use shukuzo_core::schema::OuterEnum;
use shukuzo_core::schema::alignment::{Declaration, Domain};
use shukuzo_core::schema::declaration::{self, Compiler};

use crate::variant::Variant;

impl Variant {
    pub(crate) fn decodes(&self) -> usize {
        self.decodes.load(Ordering::Relaxed)
    }
}

#[expect(trivial_numeric_casts, reason = "the derives cast variant indices to usize")]
mod new;
#[expect(trivial_numeric_casts, reason = "the derives cast variant indices to usize")]
mod old;

/// One recorded runtime: its metadata, identity, and bodies.
struct Runtime {
    spec: u64,
    metadata: Arc<RuntimeMetadataPrefixed>,
    identity: [u8; 32],
    extrinsics: Vec<Vec<u8>>,
}

fn runtime(spec: u64, bytes: &[u8], extrinsics: Vec<Vec<u8>>) -> Runtime {
    let metadata = Arc::new(RuntimeMetadataPrefixed::decode_all(&mut &bytes[..]).unwrap());
    let identity = sp_crypto_hashing::blake2_256(bytes);
    Runtime { spec, metadata, identity, extrinsics }
}

fn outer_variant(
    runtime: &declaration::Runtime<'_>,
    which: OuterEnum,
    pallet: &str,
    name: &str,
) -> Option<([u8; 2], u32)> {
    let outer_id = match which {
        OuterEnum::Call => runtime.outer()[0]?,
        OuterEnum::Event => runtime.outer()[1]?,
    };
    let TypeDef::Variant(pallets) = &runtime.registry().resolve(outer_id)?.type_def else {
        return None;
    };
    let outer = pallets.variants.iter().find(|variant| variant.name == pallet)?;
    let wrapped = outer.fields.first()?.ty.id;
    let TypeDef::Variant(inner) = &runtime.registry().resolve(wrapped)?.type_def else {
        return None;
    };
    let member = inner.variants.iter().find(|variant| variant.name == name)?;
    Some(([outer.index, member.index], wrapped))
}

fn v14() -> Vec<Runtime> {
    shukuzo_test_support::recorded::v14_bodies()
        .into_iter()
        .map(|(spec, bytes, extrinsics)| runtime(spec, &bytes, extrinsics))
        .collect()
}

fn resolved_arm(
    metadata: &RuntimeMetadata,
    spec: u32,
    which: OuterEnum,
    pallet: &str,
    name: &str,
) -> Option<crate::variant::Arm> {
    let runtime = declaration::Runtime::read(metadata).unwrap();
    let (indices, wrapped) = outer_variant(&runtime, which, pallet, name)?;
    let TypeDef::Variant(inner) = &runtime.registry().resolve(wrapped)?.type_def else {
        return None;
    };
    let declared = inner.variants.iter().find(|variant| variant.name == name)?;
    let mut builder = Compiler::new(&runtime);
    let mut fields = Vec::with_capacity(declared.fields.len());
    for field in &declared.fields {
        fields.push((field.name.clone(), builder.tree(field.ty.id).unwrap()));
    }
    let wire = builder.finish(fields).unwrap();
    let mut outer = [None, None];
    for (slot, id) in runtime.outer().into_iter().enumerate() {
        if let Some(id) = id {
            outer[slot] = Some(Arc::new(runtime.outer_tree(id).unwrap()));
        }
    }
    Some(crate::variant::Arm {
        spec,
        indices,
        fields: wire.root,
        definitions: wire.definitions,
        outer,
    })
}

/// `variant` reading the named `which` declaration across `runtimes`.
fn variant_for(runtimes: &[&Runtime], which: OuterEnum, pallet: &str, name: &str) -> Variant {
    variant_for_view(runtimes, which, pallet, name, None, 0)
}

fn variant_for_view(
    runtimes: &[&Runtime],
    which: OuterEnum,
    pallet: &str,
    name: &str,
    view: Option<shukuzo_store::ReadView>,
    first_block: u32,
) -> Variant {
    let mut variant = Variant::new(
        Arc::new(UnboundedMemoryPool::default()),
        shukuzo_store::SeedableRandomState::fixed(),
        shukuzo_core::ss58::Format::bind(42),
    );
    let runs = runtimes
        .iter()
        .enumerate()
        .map(|(position, runtime)| {
            let block = first_block + u32::try_from(position).unwrap();
            crate::variant::Run {
                blocks: block..=block,
                arm: resolved_arm(&runtime.metadata.1, block, which, pallet, name),
            }
        })
        .collect();
    variant.scope(
        vec![crate::variant::Input { runs: Ok(runs), path: None }],
        crate::tables::FieldOwners::default(),
        view,
    );
    variant
}

fn scope(variant: &mut Variant, runs: Vec<crate::variant::Run>) {
    variant.scope(
        vec![crate::variant::Input { runs: Ok(runs), path: None }],
        crate::tables::FieldOwners::default(),
        None,
    );
}

fn invoke(
    variant: &Variant,
    field: &FieldRef,
    values: ArrayRef,
    pallet: &str,
    name: &str,
) -> Result<ArrayRef> {
    invoke_at(
        variant,
        field,
        values,
        ColumnarValue::Scalar(ScalarValue::UInt32(Some(0))),
        pallet,
        name,
    )
}

fn invoke_at(
    variant: &Variant,
    field: &FieldRef,
    values: ArrayRef,
    block: ColumnarValue,
    pallet: &str,
    name: &str,
) -> Result<ArrayRef> {
    let pallet = ScalarValue::Utf8(Some(pallet.into()));
    let name = ScalarValue::Utf8(Some(name.into()));
    let position = ScalarValue::Int64(Some(0));
    let block_scalar = match &block {
        ColumnarValue::Scalar(value) => Some(value),
        ColumnarValue::Array(_) => None,
    };
    let arg_fields = vec![
        Arc::clone(field),
        Arc::new(Field::new("pallet", DataType::Utf8, false)),
        Arc::new(Field::new("name", DataType::Utf8, false)),
        Arc::new(Field::new("input", DataType::Int64, false)),
        Arc::new(Field::new("block", DataType::UInt32, true)),
    ];
    let return_field = variant.return_field_from_args(ReturnFieldArgs {
        arg_fields: &arg_fields,
        scalar_arguments: &[None, Some(&pallet), Some(&name), Some(&position), block_scalar],
    })?;
    let number_rows = values.len();
    match variant.invoke_with_args(ScalarFunctionArgs {
        args: vec![
            ColumnarValue::Array(values),
            ColumnarValue::Scalar(pallet),
            ColumnarValue::Scalar(name),
            ColumnarValue::Scalar(position),
            block,
        ],
        arg_fields,
        number_rows,
        return_field,
        config_options: Arc::new(ConfigOptions::default()),
    })? {
        ColumnarValue::Array(array) => Ok(array),
        ColumnarValue::Scalar(_) => panic!("variant returns an array"),
    }
}

fn text(values: &StructArray, column: usize, row: usize) -> String {
    let column = compute::cast(values.column(column), &DataType::Utf8).unwrap();
    column.as_string::<i32>().value(row).to_owned()
}

fn bytes(values: &StructArray, row: usize) -> Vec<u8> {
    let column = compute::cast(values.column(2), &DataType::Binary).unwrap();
    column.as_binary::<i32>().value(row).to_vec()
}

/// The bytes the encoding of `column`'s row `row` as portable type `id` of `metadata` writes.
fn encoded(metadata: &RuntimeMetadata, id: u32, column: &dyn Array, row: usize) -> Vec<u8> {
    let runtime = declaration::Runtime::read(metadata).unwrap();
    let mut builder = Compiler::new(&runtime);
    let root = builder.tree(id).unwrap();
    let wire = builder.finish(root).unwrap();
    let mut outer = [None, None];
    for (slot, outer_id) in runtime.outer().into_iter().enumerate() {
        if let Some(outer_id) = outer_id {
            outer[slot] = Some(Arc::new(runtime.outer_tree(outer_id).unwrap()));
        }
    }
    let binding = Binding {
        tree: &wire.root,
        definitions: &wire.definitions,
        outer: outer.each_ref().map(Option::as_ref),
    };
    let mut charge = shukuzo_core::memory::Charge::default();
    let declaration = Declaration::bound("value", binding, &mut charge).unwrap();
    declaration
        .native_literal(column, row, shukuzo_core::ss58::Format::bind(42), &mut charge)
        .unwrap()
        .unwrap_or_else(|| panic!("failed to encode {:?} for type {id}", column.data_type()))
}

/// Holds the opaque value at `row` of `values` to the registry of `schema`: its pallet and name
/// are what its index bytes select, and each field `variant` gives re-encodes to exactly the
/// bytes the registry delimits for that field. Nested opaque values are held alike. Returns the
/// values checked.
struct ConformSite<'a> {
    view: Option<&'a shukuzo_store::ReadView>,
    block: u32,
    at: &'a str,
}

fn conform(
    runtime: &Runtime,
    which: OuterEnum,
    field: &FieldRef,
    values: &StructArray,
    row: usize,
    site: &ConformSite<'_>,
) -> usize {
    let ConformSite { view, block, at } = *site;
    let declared_runtime = declaration::Runtime::read(&runtime.metadata.1).unwrap();
    let DataType::Struct(members) = field.data_type() else { panic!("{at}: opaque value") };
    assert!(!members[2].metadata().contains_key("scale_type"));
    assert!(!members[2].metadata().contains_key("scale_outer"));
    let (pallet, name, value) = (text(values, 0, row), text(values, 1, row), bytes(values, row));
    let (index, wrapped) = outer_variant(&declared_runtime, which, &pallet, &name).unwrap();
    assert_eq!(index, value[..2], "{at}: {pallet}.{name} index bytes");
    let TypeDef::Variant(inner) = &declared_runtime.registry().resolve(wrapped).unwrap().type_def
    else {
        panic!("{at}: pallet enum")
    };
    let declared = inner.variants.iter().find(|variant| variant.name == name).unwrap();
    let variant = variant_for_view(&[runtime], which, &pallet, &name, view.cloned(), block);
    let payload = invoke_at(
        &variant,
        field,
        Arc::new(values.slice(row, 1)),
        ColumnarValue::Scalar(ScalarValue::UInt32(Some(block))),
        &pallet,
        &name,
    )
    .unwrap();
    assert!(!payload.is_null(0), "{at}: {pallet}.{name}");
    let mut cursor = &value[2..];
    let mut checked = 1;
    for (position, member) in declared.fields.iter().enumerate() {
        let start = value.len() - cursor.len();
        decode_with_visitor(
            &mut cursor,
            member.ty.id,
            declared_runtime.registry(),
            IgnoreVisitor::new(),
        )
        .unwrap();
        let delimited = &value[start..value.len() - cursor.len()];
        let label = match &member.name {
            Some(name) => name.clone(),
            None => format!("_{position}"),
        };
        let column = payload.as_struct().column_by_name(&label).unwrap();
        if has_active_module_error(column.as_ref(), 0) {
            verify_module_errors(runtime, column.as_ref(), 0, delimited, at);
        } else {
            assert_eq!(
                encoded(&runtime.metadata.1, member.ty.id, column.as_ref(), 0),
                delimited,
                "{at}: {pallet}.{name}.{label}"
            );
        }
        checked +=
            nested(runtime, &payload.as_struct().fields()[position], column, view, block, at);
    }
    assert!(cursor.is_empty(), "{at}: {pallet}.{name} has bytes after its fields");
    checked
}

fn is_module_error_type(data: &DataType) -> bool {
    matches!(
        data,
        DataType::Struct(fields)
            if fields.iter().map(|field| field.name().as_str()).eq(["pallet", "name", "value"])
                && fields.iter().all(|field| field.data_type() == &DataType::Utf8View)
    )
}

fn has_active_module_error(array: &dyn Array, row: usize) -> bool {
    if array.is_null(row) {
        return false;
    }
    if is_module_error_type(array.data_type()) {
        return true;
    }
    if let Some(struct_array) = array.as_struct_opt() {
        return struct_array
            .columns()
            .iter()
            .any(|column| has_active_module_error(column.as_ref(), row));
    }
    if let Some(list) = array.as_list_opt::<i32>() {
        let values = list.value(row);
        return (0..values.len()).any(|index| has_active_module_error(values.as_ref(), index));
    }
    false
}

fn verify_module_errors(
    runtime: &Runtime,
    array: &dyn Array,
    row: usize,
    delimited: &[u8],
    at: &str,
) {
    if array.is_null(row) {
        return;
    }
    if is_module_error_type(array.data_type()) {
        let module = array.as_struct();
        let err_pallet = module.column_by_name("pallet").unwrap().as_string_view().value(row);
        let err_name = module.column_by_name("name").unwrap().as_string_view().value(row);
        let RuntimeMetadata::V16(meta) = &runtime.metadata.1 else {
            panic!("{at}: V16 metadata for module error")
        };
        let pallet = meta.pallets.iter().find(|pallet| pallet.name == err_pallet).unwrap();
        let TypeDef::Variant(errors) =
            &meta.types.resolve(pallet.error.as_ref().unwrap().ty.id).unwrap().type_def
        else {
            panic!("{at}: pallet error enum")
        };
        let variant = errors.variants.iter().find(|variant| variant.name == err_name).unwrap();
        assert!(
            delimited.windows(2).any(|pair| pair == [pallet.index, variant.index]),
            "{at}: expected [{}, {}] ({err_pallet}.{err_name}) in {delimited:02x?}",
            pallet.index,
            variant.index
        );
        return;
    }
    if let Some(struct_array) = array.as_struct_opt() {
        for column in struct_array.columns() {
            verify_module_errors(runtime, column.as_ref(), row, delimited, at);
        }
    } else if let Some(list) = array.as_list_opt::<i32>() {
        let values = list.value(row);
        for index in 0..values.len() {
            verify_module_errors(runtime, values.as_ref(), index, delimited, at);
        }
    }
}

/// Holds every present opaque value inside `array` to the registry, as [`conform`] does.
fn nested(
    runtime: &Runtime,
    field: &FieldRef,
    array: &ArrayRef,
    view: Option<&shukuzo_store::ReadView>,
    block: u32,
    at: &str,
) -> usize {
    #[expect(clippy::wildcard_enum_match_arm, reason = "only containers hold nested values")]
    match field.data_type() {
        DataType::Struct(members)
            if members
                .iter()
                .map(|member| member.name().as_str())
                .eq(["pallet", "name", "encoded"]) =>
        {
            let values = array.as_struct();
            (0..values.len())
                .filter(|&row| values.is_valid(row) && values.column(1).is_valid(row))
                .map(|row| {
                    conform(
                        runtime,
                        OuterEnum::Call,
                        field,
                        values,
                        row,
                        &ConformSite { view, block, at },
                    )
                })
                .sum()
        }
        DataType::Struct(members) => members
            .iter()
            .zip(array.as_struct().columns())
            .map(|(member, column)| nested(runtime, member, column, view, block, at))
            .sum(),
        DataType::List(item) => {
            nested(runtime, item, array.as_list::<i32>().values(), view, block, at)
        }
        DataType::FixedSizeList(item, _) => {
            nested(runtime, item, array.as_fixed_size_list().values(), view, block, at)
        }
        _ => 0,
    }
}

/// The recorded calls in body order, decoded together under their own metadata.
fn call_column(runtime: &Runtime) -> (FieldRef, ArrayRef) {
    let declared = declaration::Runtime::read(&runtime.metadata.1).unwrap();
    let raw = table::envelope(&declared).unwrap();
    let mut compiler = Compiler::new(&declared);
    let address_tree = compiler.tree(raw.components[0]).unwrap();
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
    let outer = [
        declared.outer()[0].map(|id| Arc::new(declared.outer_tree(id).unwrap())),
        declared.outer()[1].map(|id| Arc::new(declared.outer_tree(id).unwrap())),
    ];
    let outer_refs = [outer[0].as_ref(), outer[1].as_ref()];
    let mut charge = shukuzo_core::memory::Charge::default();
    let call_binding = Binding {
        tree: &wire.root.components[2],
        definitions: &wire.definitions,
        outer: outer_refs,
    };
    let call_decl = Declaration::bound("call", call_binding, &mut charge).unwrap();
    let call_field = Arc::clone(Domain::new_charged(&[call_decl], &mut charge).unwrap().field());
    let selected = Fields::from(vec![Arc::clone(&call_field)]);
    let body = DeclaredBody::compile(&wire, outer_refs, selected, None, &mut charge).unwrap();
    let encoded: Vec<_> = runtime.extrinsics.iter().map(|bytes| Some(bytes.as_slice())).collect();
    let rows = body.decode(&encoded, &mut charge).unwrap();
    (call_field, Arc::clone(rows.as_struct().column(0)))
}

#[test]
fn conformance_finney_calls_and_events_match_their_registry() {
    let calls = |runtime: &Runtime| {
        let (field, values) = call_column(runtime);
        let mut checked = 0;
        for (index, extrinsic) in runtime.extrinsics.iter().enumerate() {
            let at = format!("spec {} extrinsic {index}", runtime.spec);
            #[expect(clippy::wildcard_enum_match_arm, reason = "the vectors hold V14 and V16")]
            let decoded = match &runtime.metadata.1 {
                RuntimeMetadata::V14(metadata) => {
                    decode_extrinsic(&mut &extrinsic[..], metadata, &metadata.types)
                }
                RuntimeMetadata::V16(metadata) => {
                    decode_extrinsic(&mut &extrinsic[..], metadata, &metadata.types)
                }
                _ => panic!("{at}: metadata version"),
            }
            .unwrap();
            let value = values.slice(index, 1);
            let call = value.as_struct();
            assert_eq!(text(call, 0, 0), decoded.pallet_name(), "{at}");
            assert_eq!(text(call, 1, 0), decoded.call_name(), "{at}");
            assert_eq!(bytes(call, 0), extrinsic[decoded.call_data_range()], "{at}");
            let variant = variant_for(
                &[runtime],
                OuterEnum::Call,
                decoded.pallet_name(),
                decoded.call_name(),
            );
            let payload =
                invoke(&variant, &field, value, decoded.pallet_name(), decoded.call_name())
                    .unwrap();
            if decoded.call_data().len() == 0 {
                assert!(payload.as_boolean().value(0), "{at}: unit call");
            }
            for (argument, member) in decoded.call_data().zip(
                payload
                    .as_struct_opt()
                    .map(|payload| payload.fields().iter())
                    .into_iter()
                    .flatten(),
            ) {
                assert_eq!(argument.name(), member.name(), "{at}");
                let column = payload.as_struct().column_by_name(argument.name()).unwrap();
                assert_eq!(
                    encoded(&runtime.metadata.1, *argument.ty(), column.as_ref(), 0),
                    extrinsic[argument.range()],
                    "{at}: {}.{}.{}",
                    decoded.pallet_name(),
                    decoded.call_name(),
                    argument.name()
                );
                checked += nested(runtime, member, column, None, 0, &at);
            }
            checked += 1;
        }
        checked
    };
    assert!(v14().iter().map(calls).sum::<usize>() > 0);
    let blob = shukuzo_test_utils::vectors::protected("shapes/finney/runtime.code");
    let metadata =
        shukuzo_store::runtime::Code::new(&blob, &shukuzo_test_support::runtime::executor())
            .unwrap()
            .metadata()
            .unwrap();
    let RuntimeMetadata::V16(portable) = &metadata.original().1 else {
        panic!("kept metadata version")
    };
    let mut runtime = Runtime {
        spec: 0,
        metadata: Arc::clone(metadata.original()),
        identity: metadata.identity(),
        extrinsics: Vec::new(),
    };
    let events = portable
        .pallets
        .iter()
        .find(|pallet| pallet.name == "System")
        .and_then(|pallet| pallet.storage.as_ref())
        .and_then(|storage| storage.entries.iter().find(|entry| entry.name == "Events"))
        .unwrap();
    let frame_metadata::v14::StorageEntryType::Plain(ty) = events.ty else {
        panic!("event vector declaration")
    };
    let declared_runtime = declaration::Runtime::read(&runtime.metadata.1).unwrap();
    let TypeDef::Sequence(sequence) = &declared_runtime.registry().resolve(ty.id).unwrap().type_def
    else {
        panic!("event vector declaration")
    };
    let record_wire = declared_runtime.tree(sequence.type_param.id).unwrap();
    let outer_event =
        Arc::new(declared_runtime.outer_tree(declared_runtime.outer()[1].unwrap()).unwrap());
    let record_binding = Binding {
        tree: &record_wire.root,
        definitions: &record_wire.definitions,
        outer: [None, Some(&outer_event)],
    };
    let mut charge = shukuzo_core::memory::Charge::default();
    let record_decl = Declaration::bound("record", record_binding, &mut charge).unwrap();
    let record_domain = Domain::new_charged(&[record_decl], &mut charge).unwrap();
    let program =
        Program::declared(&record_binding, &record_domain.selection(), &mut charge).unwrap();
    let state = std::collections::BTreeMap::from([(
        sp_storage::well_known_keys::CODE.to_vec(),
        blob.clone(),
    )]);
    let (_finney_dir, finney_store, _, _) = crate::history::tests::closed(
        vec![state.clone(), state.clone(), state],
        Default::default(),
        Some(42),
        &[],
    );
    let finney_view = finney_store.read_view();
    let mut events = 0;
    for number in [8_870_129, 8_870_204, 8_874_603] {
        let at = format!("block {number}");
        let recorded: serde_json::Value = serde_json::from_slice(
            &shukuzo_test_utils::vectors::protected(format!("shapes/finney/{number}.json")),
        )
        .unwrap();
        let decode_hex = |value: &serde_json::Value| {
            hex::decode(value.as_str().unwrap().trim_start_matches("0x")).unwrap()
        };
        runtime.extrinsics.extend(recorded["body"].as_array().unwrap().iter().map(decode_hex));
        let vector = decode_hex(&recorded["events"]);
        let mut cursor = &vector[..];
        let count = Compact::<u32>::decode(&mut cursor).unwrap().0;
        let mut builder =
            program.decoder(count as usize, &mut shukuzo_core::memory::Charge::default()).unwrap();
        for _ in 0..count {
            (builder, cursor) =
                builder.append(cursor, &mut shukuzo_core::memory::Charge::default()).unwrap();
        }
        assert!(cursor.is_empty(), "{at}: event vector");
        let column = builder.finish(&mut shukuzo_core::memory::Charge::default()).unwrap();
        let DataType::Struct(members) = column.field().data_type() else { panic!("event record") };
        let (position, field) = members.find("event").unwrap();
        let values = column.value().as_struct().column(position).as_struct();
        for row in 0..values.len() {
            events += conform(
                &runtime,
                OuterEnum::Event,
                field,
                values,
                row,
                &ConformSite {
                    view: Some(&finney_view),
                    block: 4094,
                    at: &format!("{at} event {row}"),
                },
            );
        }
    }
    assert!(calls(&runtime) > 0);
    assert!(events > 0);
}

#[test]
fn variant_is_null_for_null_values_other_variants_and_undeclared_pairs() {
    let runtimes = v14();
    let (oldest, newest) = (&runtimes[0], &runtimes[runtimes.len() - 1]);
    let (field, column) = call_column(newest);
    let calls = column.as_struct();
    let (pallet, name) = (text(calls, 0, 0), text(calls, 1, 0));
    let (fields, columns, _) = calls.clone().into_parts();
    // Row 0 is the pair; every other row is another variant or null.
    let validity: Vec<bool> = (0..calls.len()).map(|row| row % 2 == 0).collect();
    let values = StructArray::new(fields.clone(), columns.clone(), Some(validity.clone().into()));
    let variant = variant_for(&[oldest, newest], OuterEnum::Call, &pallet, &name);
    let payload = invoke(&variant, &field, Arc::new(values), &pallet, &name).unwrap();
    for (row, &valid) in validity.iter().enumerate() {
        let expected =
            valid && (text(calls, 0, row), text(calls, 1, row)) == (pallet.clone(), name.clone());
        assert_eq!(payload.is_valid(row), expected, "row {row}");
    }
    assert!(payload.is_valid(0) && payload.null_count() > 0);
    // A pair the head declares and the oldest metadata does not: rows naming the oldest metadata
    // are null without a decode.
    let newest_runtime = declaration::Runtime::read(&newest.metadata.1).unwrap();
    let oldest_runtime = declaration::Runtime::read(&oldest.metadata.1).unwrap();
    let TypeDef::Variant(pallets) =
        &newest_runtime.registry().resolve(newest_runtime.outer()[0].unwrap()).unwrap().type_def
    else {
        panic!("call enum")
    };
    let (pallet, name) = pallets
        .variants
        .iter()
        .find_map(|pallet| {
            let TypeDef::Variant(calls) =
                &newest_runtime.registry().resolve(pallet.fields[0].ty.id)?.type_def
            else {
                return None;
            };
            calls
                .variants
                .iter()
                .find(|call| {
                    outer_variant(&oldest_runtime, OuterEnum::Call, &pallet.name, &call.name)
                        .is_none()
                })
                .map(|call| (pallet.name.clone(), call.name.clone()))
        })
        .unwrap();
    let values = StructArray::new(fields, columns, None);
    let variant = variant_for(&[oldest, newest], OuterEnum::Call, &pallet, &name);
    let decodes = variant.decodes.load(Ordering::Relaxed);
    let payload = invoke_at(
        &variant,
        &field,
        Arc::new(values),
        ColumnarValue::Scalar(ScalarValue::UInt32(Some(0))),
        &pallet,
        &name,
    )
    .unwrap();
    assert_eq!(payload.null_count(), calls.len());
    assert_eq!(variant.decodes.load(Ordering::Relaxed), decodes);
}

#[test]
fn variant_decodes_a_batch_of_many_metadata_row_by_row() {
    let runtimes = v14();
    let columns: Vec<_> = runtimes.iter().map(call_column).collect();
    let (head, newest) = columns.last().unwrap();
    let calls = newest.as_struct();
    let (pallet, name) = (text(calls, 0, 0), text(calls, 1, 0));
    // Every recorded call of that pair, each followed by a null value, in one batch; each row
    // must equal what its own metadata, as the head, gives it.
    let (mut parts, mut expected, mut identities, mut blocks) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for (position, (runtime, (field, values))) in runtimes.iter().zip(&columns).enumerate() {
        let block = u32::try_from(position).unwrap();
        let own = variant_for(&[runtime], OuterEnum::Call, &pallet, &name);
        for row in 0..values.len() {
            let value = values.slice(row, 1);
            let call = value.as_struct();
            if text(call, 0, 0) != pallet || text(call, 1, 0) != name {
                continue;
            }
            let payload = invoke(&own, field, Arc::clone(&value), &pallet, &name).unwrap();
            expected.push(Some(arrow::util::display::array_value_to_string(&payload, 0).unwrap()));
            parts.push(compute::cast(&value, head.data_type()).unwrap());
            blocks.push(Some(block));
            expected.push(None);
            parts.push(arrow::array::new_null_array(head.data_type(), 1));
            blocks.push(None);
            if !identities.contains(&runtime.identity) {
                identities.push(runtime.identity);
            }
        }
    }
    assert!(identities.len() > 1);
    let batch = compute::concat(&parts.iter().map(AsRef::as_ref).collect::<Vec<_>>()).unwrap();
    let all: Vec<_> = runtimes.iter().collect();
    let variant = variant_for(&all, OuterEnum::Call, &pallet, &name);
    let blocks: ArrayRef = Arc::new(arrow::array::UInt32Array::from(blocks));
    let payload =
        invoke_at(&variant, head, batch, ColumnarValue::Array(blocks), &pallet, &name).unwrap();
    for (row, expected) in expected.iter().enumerate() {
        match expected {
            Some(expected) => {
                assert_eq!(
                    &arrow::util::display::array_value_to_string(&payload, row).unwrap(),
                    expected,
                    "row {row}"
                )
            }
            None => assert!(payload.is_null(row), "row {row}"),
        }
    }
    assert_eq!(variant.decodes.load(Ordering::Relaxed), 1);
}

/// A unit and a boolean cannot align even though they share an Arrow datatype.
#[test]
fn variant_refuses_a_changed_payload_member_type() {
    let declaring = |event: scale_info::MetaType| -> Arc<RuntimeMetadataPrefixed> {
        let unit = scale_info::meta_type::<()>();
        Arc::new(RuntimeMetadataPrefixed(
            frame_metadata::META_RESERVED,
            RuntimeMetadata::V16(frame_metadata::v16::RuntimeMetadataV16::new(
                Vec::new(),
                frame_metadata::v16::ExtrinsicMetadata {
                    versions: vec![4],
                    address_ty: scale_info::meta_type::<[u8; 32]>(),
                    signature_ty: scale_info::meta_type::<[u8; 64]>(),
                    call_ty: unit,
                    transaction_extensions_by_version: std::collections::BTreeMap::new(),
                    transaction_extensions: Vec::new(),
                },
                Vec::new(),
                frame_metadata::v15::OuterEnums {
                    call_enum_ty: unit,
                    event_enum_ty: event,
                    error_enum_ty: unit,
                },
                frame_metadata::v15::CustomMetadata { map: std::collections::BTreeMap::new() },
            )),
        ))
    };
    let before = declaring(scale_info::meta_type::<old::RuntimeEvent>());
    let head = declaring(scale_info::meta_type::<new::RuntimeEvent>());
    let head_runtime = declaration::Runtime::read(&head.1).unwrap();
    let event_wire = head_runtime.tree(head_runtime.outer()[1].unwrap()).unwrap();
    let outer_event = Arc::new(head_runtime.outer_tree(head_runtime.outer()[1].unwrap()).unwrap());
    let mut charge = shukuzo_core::memory::Charge::default();
    let event_decl = Declaration::bound(
        "event",
        Binding {
            tree: &event_wire.root,
            definitions: &event_wire.definitions,
            outer: [None, Some(&outer_event)],
        },
        &mut charge,
    )
    .unwrap();
    let field = Arc::clone(Domain::new_charged(&[event_decl], &mut charge).unwrap().field());
    let DataType::Struct(members) = field.data_type() else { panic!("an opaque event value") };
    let encoded = [
        old::RuntimeEvent::Pallet(old::Event::Changed { flag: (), reason: old::Reason::A })
            .encode(),
        new::RuntimeEvent::Pallet(new::Event::Changed { flag: false, reason: new::Reason::A })
            .encode(),
    ];
    let values: ArrayRef = Arc::new(StructArray::new(
        members.clone(),
        vec![
            compute::cast(
                &arrow::array::StringArray::from(vec!["Pallet", "Pallet"]),
                members[0].data_type(),
            )
            .unwrap(),
            compute::cast(
                &arrow::array::StringArray::from(vec!["Changed", "Changed"]),
                members[1].data_type(),
            )
            .unwrap(),
            compute::cast(
                &BinaryArray::from(vec![encoded[0].as_slice(), encoded[1].as_slice()]),
                members[2].data_type(),
            )
            .unwrap(),
        ],
        None,
    ));
    let mut variant = Variant::new(
        Arc::new(UnboundedMemoryPool::default()),
        shukuzo_store::SeedableRandomState::fixed(),
        shukuzo_core::ss58::Format::bind(42),
    );
    scope(
        &mut variant,
        vec![
            crate::variant::Run {
                blocks: 1..=1,
                arm: resolved_arm(&before.1, 1, OuterEnum::Event, "Pallet", "Changed"),
            },
            crate::variant::Run {
                blocks: 2..=2,
                arm: resolved_arm(&head.1, 2, OuterEnum::Event, "Pallet", "Changed"),
            },
        ],
    );
    let report = invoke_at(
        &variant,
        &field,
        values,
        ColumnarValue::Array(Arc::new(arrow::array::UInt32Array::from(vec![1, 2]))),
        "Pallet",
        "Changed",
    )
    .unwrap_err()
    .to_string();
    for expected in ["Pallet.Changed.flag", "block 2", "spec 1", "spec 2"] {
        assert!(report.contains(expected), "{report}");
    }
}

#[test]
fn variant_decoder_refuses_and_refunds_a_finite_pool_then_retries() {
    #[derive(Debug)]
    struct Pool {
        inner: GreedyMemoryPool,
        calls: AtomicUsize,
        refused: AtomicUsize,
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
        fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
            if reservation.consumer().name() == "variant" {
                let _ = self.calls.fetch_add(1, Ordering::Relaxed);
            }
            self.inner.try_grow(reservation, additional).inspect_err(|_| {
                let _ = self.refused.fetch_add(1, Ordering::Relaxed);
            })
        }
        fn reserved(&self) -> usize {
            self.inner.reserved()
        }
        fn memory_limit(&self) -> MemoryLimit {
            self.inner.memory_limit()
        }
    }

    let (metadata, field, values) = ledger_call();
    let pool = Arc::new(Pool {
        inner: GreedyMemoryPool::new(64 << 10),
        calls: AtomicUsize::new(0),
        refused: AtomicUsize::new(0),
    });
    let query_pool: Arc<dyn MemoryPool> = pool.clone();
    let competing = MemoryConsumer::new("other query").register(&query_pool);
    let mut variant = Variant::new(query_pool, shukuzo_store::SeedableRandomState::fixed(), None);
    scope(
        &mut variant,
        vec![crate::variant::Run {
            blocks: 1..=1,
            arm: resolved_arm(&metadata.1, 1, OuterEnum::Call, "Ledger", "Store"),
        }],
    );
    let planned = variant.compiled(0, "Ledger", "Store").unwrap();
    let fields = pool.reserved();
    competing.try_grow((64 << 10) - fields - size_of::<&[u8]>()).unwrap();
    let error = invoke_at(
        &variant,
        &field,
        Arc::clone(&values),
        ColumnarValue::Scalar(ScalarValue::UInt32(Some(1))),
        "Ledger",
        "Store",
    )
    .unwrap_err();
    let DataFusionError::Context(operation, error) = error else {
        panic!("variant decoder error lacks its operation");
    };
    assert_eq!(operation, "variant");
    let DataFusionError::External(error) = *error else {
        panic!("variant decoder error lost its pool refusal");
    };
    let Some(DataFusionError::ResourcesExhausted(message)) = error.downcast_ref() else {
        panic!("variant decoder error lost its pool refusal");
    };
    assert!(message.contains("variant"), "{message}");
    assert_eq!(pool.refused.load(Ordering::Relaxed), 1);
    assert_eq!(pool.reserved(), fields + competing.size());
    drop(competing);
    assert_eq!(pool.reserved(), fields);
    let calls = pool.calls.load(Ordering::Relaxed);
    let output = invoke_at(
        &variant,
        &field,
        values,
        ColumnarValue::Scalar(ScalarValue::UInt32(Some(1))),
        "Ledger",
        "Store",
    )
    .unwrap();
    assert_eq!(output.len(), 1);
    assert!(output.is_valid(0));
    assert_eq!(
        output.as_struct().column(0).as_primitive::<arrow::datatypes::UInt64Type>().value(0),
        7
    );
    assert!(pool.calls.load(Ordering::Relaxed) > calls);
    assert_eq!(pool.refused.load(Ordering::Relaxed), 1);
    let child = Arc::clone(output.as_struct().column(0));
    drop((output, planned, variant));
    assert!(pool.reserved() > 0);
    drop(child);
    assert_eq!(pool.reserved(), 0);
}

#[expect(trivial_numeric_casts, reason = "the derives cast variant indices to usize")]
fn ledger_call() -> (Arc<RuntimeMetadataPrefixed>, FieldRef, ArrayRef) {
    #[derive(Encode, scale_info::TypeInfo)]
    enum Ledger {
        Store(u64),
    }
    #[derive(Encode, scale_info::TypeInfo)]
    enum Call {
        Ledger(Ledger),
    }
    let unit = scale_info::meta_type::<()>();
    let declared = frame_metadata::v16::RuntimeMetadataV16::new(
        Vec::new(),
        frame_metadata::v16::ExtrinsicMetadata {
            versions: vec![4],
            address_ty: unit,
            signature_ty: unit,
            call_ty: scale_info::meta_type::<Call>(),
            transaction_extensions_by_version: std::collections::BTreeMap::new(),
            transaction_extensions: Vec::new(),
        },
        Vec::new(),
        frame_metadata::v15::OuterEnums {
            call_enum_ty: scale_info::meta_type::<Call>(),
            event_enum_ty: unit,
            error_enum_ty: unit,
        },
        frame_metadata::v15::CustomMetadata { map: std::collections::BTreeMap::new() },
    );
    let metadata = Arc::new(RuntimeMetadataPrefixed(
        frame_metadata::META_RESERVED,
        RuntimeMetadata::V16(declared),
    ));
    let runtime = declaration::Runtime::read(&metadata.1).unwrap();
    let call_id = runtime.outer()[0].unwrap();
    let wire = runtime.tree(call_id).unwrap();
    let outer_call = Arc::new(runtime.outer_tree(call_id).unwrap());
    let binding = Binding {
        tree: &wire.root,
        definitions: &wire.definitions,
        outer: [Some(&outer_call), None],
    };
    let mut charge = shukuzo_core::memory::Charge::default();
    let decl = Declaration::bound("call", binding, &mut charge).unwrap();
    let domain = Domain::new_charged(&[decl], &mut charge).unwrap();
    let program = Program::declared(&binding, &domain.selection(), &mut charge).unwrap();
    let encoded = Call::Ledger(Ledger::Store(7)).encode();
    let (decoder, rest) =
        program.decoder(1, &mut charge).unwrap().append(&encoded, &mut charge).unwrap();
    assert_eq!(rest, [0_u8; 0]);
    let values = Arc::clone(decoder.finish(&mut charge).unwrap().value());
    (metadata, Arc::clone(domain.field()), values)
}

#[test]
fn variant_refuses_trailing_bytes_truncated_fields_and_failed_metadata_lookup() {
    let (metadata, field, valid) = ledger_call();
    let encoded = bytes(valid.as_struct(), 0);
    let pool = Arc::new(GreedyMemoryPool::new(64 << 10));
    let mut variant = Variant::new(pool.clone(), shukuzo_store::SeedableRandomState::fixed(), None);
    scope(
        &mut variant,
        vec![crate::variant::Run {
            blocks: 1..=1,
            arm: resolved_arm(&metadata.1, 1, OuterEnum::Call, "Ledger", "Store"),
        }],
    );
    let _planned = variant.compiled(0, "Ledger", "Store").unwrap();
    let retained = pool.reserved();
    for (bytes, block, message) in [
        (
            [encoded.as_slice(), &[0xAA]].concat(),
            1_u32,
            Some(String::from(
                "variant: a Ledger.Store value under spec 1 at block 1 has 1 bytes after its fields",
            )),
        ),
        (encoded[..encoded.len() - 1].to_vec(), 1_u32, None),
        (
            encoded.clone(),
            9_u32,
            Some(String::from("variant: block 9 is not declared for these blocks")),
        ),
    ] {
        let value = valid.as_struct();
        let mut columns = value.columns().to_vec();
        columns[2] = compute::cast(
            &BinaryArray::from(vec![bytes.as_slice()]),
            value.fields()[2].data_type(),
        )
        .unwrap();
        let damaged = Arc::new(StructArray::new(value.fields().clone(), columns, None));
        let error = invoke_at(
            &variant,
            &field,
            damaged,
            ColumnarValue::Scalar(ScalarValue::UInt32(Some(block))),
            "Ledger",
            "Store",
        )
        .unwrap_err();
        match message {
            Some(expected) => {
                let DataFusionError::Execution(actual) = error else {
                    panic!("expected {expected}, got {error}");
                };
                assert_eq!(actual, expected);
            }
            None => {
                let DataFusionError::External(error) = error.find_root() else {
                    panic!("truncated payload lost its core cause: {error}");
                };
                let error = error.downcast_ref::<DecodeError>().unwrap();
                assert_eq!(error.kind(), ErrorKind::Source);
                let inner = match error {
                    DecodeError::Column { source, .. } => source.as_ref(),
                    other => other,
                };
                assert!(
                    matches!(inner, DecodeError::Decode(cause) if cause.to_string() == "Not enough data to fill buffer"),
                    "{error:?}"
                );
            }
        }
        assert_eq!(pool.reserved(), retained);
        let output = invoke_at(
            &variant,
            &field,
            Arc::clone(&valid),
            ColumnarValue::Scalar(ScalarValue::UInt32(Some(1))),
            "Ledger",
            "Store",
        )
        .unwrap();
        assert_eq!(output.len(), 1);
        assert!(output.is_valid(0));
        drop(output);
        assert_eq!(pool.reserved(), retained);
    }
}
