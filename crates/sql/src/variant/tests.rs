use crate::variant::Variant;
use arrow::array::{Array, ArrayRef, AsArray as _, BinaryArray, FixedSizeBinaryArray, StructArray};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, FieldRef};
use arrow::util::display::array_value_to_string;
use core::sync::atomic::{AtomicUsize, Ordering};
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
use shukuzo_core::decode::program::Program;
use shukuzo_core::error::ErrorKind;
use shukuzo_core::extrinsic::table::Table;
use shukuzo_core::schema::{OuterEnum, Schema};
use std::collections::HashMap;
use std::sync::Arc;

impl Variant {
    pub(crate) fn decodes(&self) -> usize {
        self.decodes.load(Ordering::Relaxed)
    }
}

#[expect(trivial_numeric_casts, reason = "the derives cast variant indices to usize")]
mod new;
#[expect(trivial_numeric_casts, reason = "the derives cast variant indices to usize")]
mod old;

/// One recorded runtime: its schema, under the identity of its metadata bytes, and its bodies.
struct Runtime {
    spec: u64,
    metadata: Arc<RuntimeMetadataPrefixed>,
    schema: Schema,
    extrinsics: Vec<Vec<u8>>,
}

fn runtime(spec: u64, bytes: &[u8], extrinsics: Vec<Vec<u8>>) -> Runtime {
    let metadata = Arc::new(RuntimeMetadataPrefixed::decode_all(&mut &bytes[..]).unwrap());
    let identity = sp_crypto_hashing::blake2_256(bytes);
    Runtime {
        spec,
        schema: Schema::new(Arc::clone(&metadata), &identity, &[]).unwrap(),
        metadata,
        extrinsics,
    }
}

fn v14() -> Vec<Runtime> {
    shukuzo_test_support::recorded::v14_bodies()
        .into_iter()
        .map(|(spec, bytes, extrinsics)| runtime(spec, &bytes, extrinsics))
        .collect()
}

/// `variant` reading every declaration in `runtimes`.
fn variant(runtimes: &[&Runtime]) -> Variant {
    let schemas: HashMap<_, _> = runtimes
        .iter()
        .map(|runtime| (runtime.schema.identity(), runtime.schema.clone()))
        .collect();
    let mut variant = Variant::new(
        Arc::new(move |identity| {
            schemas
                .get(&identity)
                .cloned()
                .ok_or_else(|| DataFusionError::Plan("unrecorded metadata".into()))
        }),
        Arc::new(UnboundedMemoryPool::default()),
        shukuzo_store::SeedableRandomState::fixed(),
    );
    let runs = runtimes
        .iter()
        .enumerate()
        .map(|(position, runtime)| super::Run {
            start: u32::try_from(position).unwrap(),
            spec: u32::try_from(position).unwrap(),
            schema: runtime.schema.clone(),
        })
        .collect();
    scope(&mut variant, runs);
    variant
}

fn scope(variant: &mut Variant, runs: Vec<super::Run>) {
    let runs: Arc<[super::Run]> = Arc::from(runs);
    variant.scope(
        vec![super::Input { runs: [Arc::clone(&runs), runs], path: None }],
        crate::tables::FieldOwners::default(),
    );
}

fn invoke(
    variant: &Variant,
    field: &FieldRef,
    values: ArrayRef,
    pallet: &str,
    name: &str,
) -> Result<ArrayRef> {
    let pallet = ScalarValue::Utf8(Some(pallet.into()));
    let name = ScalarValue::Utf8(Some(name.into()));
    let arg_fields = vec![
        Arc::clone(field),
        Arc::new(Field::new("pallet", DataType::Utf8, false)),
        Arc::new(Field::new("name", DataType::Utf8, false)),
    ];
    let return_field = variant.return_field_from_args(ReturnFieldArgs {
        arg_fields: &arg_fields,
        scalar_arguments: &[None, Some(&pallet), Some(&name)],
    })?;
    let number_rows = values.len();
    match variant.invoke_with_args(ScalarFunctionArgs {
        args: vec![
            ColumnarValue::Array(values),
            ColumnarValue::Scalar(pallet),
            ColumnarValue::Scalar(name),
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
    let column = cast(values.column(column), &DataType::Utf8).unwrap();
    column.as_string::<i32>().value(row).to_owned()
}

fn bytes(values: &StructArray, row: usize) -> Vec<u8> {
    let column = cast(values.column(2), &DataType::Binary).unwrap();
    column.as_binary::<i32>().value(row).to_vec()
}

/// The bytes the encoding of `column`'s row `row` as portable type `id` of `schema` writes.
fn encoded(schema: &Schema, id: u32, column: &dyn Array, row: usize) -> Vec<u8> {
    // A root option is its payload made nullable; a member option keeps its tag.
    let ty = schema.registry().resolve(id).unwrap();
    if ty.path.segments == ["Option"] {
        let TypeDef::Variant(option) = &ty.type_def else { panic!("prelude option") };
        let value = column.as_struct();
        let tag = value.column_by_name("tag").unwrap();
        if tag.as_string::<i32>().value(row) == "None" {
            return vec![0];
        }
        let some = option.variants.iter().find(|variant| variant.name == "Some").unwrap();
        let payload =
            value.column_by_name("variants").unwrap().as_struct().column_by_name("Some").unwrap();
        return [
            vec![1],
            encoded(schema, some.fields[0].ty.id, payload.as_struct().column(0).as_ref(), row),
        ]
        .concat();
    }
    let schema = schema.select(&[("value", id)]).unwrap();
    let bytes = shukuzo_core::encode::rows(&schema, 0, column).unwrap_or_else(|error| {
        panic!(
            "{error}: expected {:?}, got {:?}",
            schema.columns()[0].1.data_type(),
            column.data_type()
        )
    });
    bytes.row(row).unwrap()
}

/// Holds the opaque value at `row` of `values` to the registry of `schema`: its pallet and name
/// are what its index bytes select, and each field `variant` gives re-encodes to exactly the
/// bytes the registry delimits for that field. Nested opaque values are held alike. Returns the
/// values checked.
fn conform(
    schema: &Schema,
    variant: &Variant,
    field: &FieldRef,
    values: &StructArray,
    row: usize,
    at: &str,
) -> usize {
    let DataType::Struct(members) = field.data_type() else { panic!("{at}: opaque value") };
    let id: u32 = members[2].metadata()["scale_type"].parse().unwrap();
    let event = schema.outer()[1] == Some(id);
    assert!(event || schema.outer()[0] == Some(id), "{at}: outer enum");
    let (pallet, name, value) = (text(values, 0, row), text(values, 1, row), bytes(values, row));
    let which = if event { OuterEnum::Event } else { OuterEnum::Call };
    let (index, wrapped) = schema.outer_variant(which, &pallet, &name).unwrap();
    assert_eq!(index, value[..2], "{at}: {pallet}.{name} index bytes");
    let TypeDef::Variant(inner) = &schema.registry().resolve(wrapped).unwrap().type_def else {
        panic!("{at}: pallet enum")
    };
    let declared = inner.variants.iter().find(|variant| variant.name == name).unwrap();
    let payload = invoke(variant, field, Arc::new(values.slice(row, 1)), &pallet, &name).unwrap();
    assert!(!payload.is_null(0), "{at}: {pallet}.{name}");
    let mut cursor = &value[2..];
    let mut checked = 1;
    for (position, member) in declared.fields.iter().enumerate() {
        let start = value.len() - cursor.len();
        decode_with_visitor(&mut cursor, member.ty.id, schema.registry(), IgnoreVisitor::new())
            .unwrap();
        let delimited = &value[start..value.len() - cursor.len()];
        let label = match &member.name {
            Some(name) => name.clone(),
            None => format!("_{position}"),
        };
        let column = payload.as_struct().column_by_name(&label).unwrap();
        assert_eq!(
            encoded(schema, member.ty.id, column.as_ref(), 0),
            delimited,
            "{at}: {pallet}.{name}.{label}"
        );
        checked += nested(schema, variant, &payload.as_struct().fields()[position], column, at);
    }
    assert!(cursor.is_empty(), "{at}: {pallet}.{name} has bytes after its fields");
    checked
}

/// Holds every present opaque value inside `array` to the registry, as [`conform`] does.
fn nested(
    schema: &Schema,
    variant: &Variant,
    field: &FieldRef,
    array: &ArrayRef,
    at: &str,
) -> usize {
    #[expect(clippy::wildcard_enum_match_arm, reason = "only containers hold nested values")]
    match field.data_type() {
        DataType::Struct(members)
            if members.iter().map(|member| member.name().as_str()).eq([
                "pallet",
                "name",
                "encoded",
                "metadata_identity",
            ]) =>
        {
            let values = array.as_struct();
            (0..values.len())
                .filter(|&row| values.is_valid(row) && values.column(1).is_valid(row))
                .map(|row| conform(schema, variant, field, values, row, at))
                .sum()
        }
        DataType::Struct(members) => members
            .iter()
            .zip(array.as_struct().columns())
            .map(|(member, column)| nested(schema, variant, member, column, at))
            .sum(),
        DataType::List(item) => nested(schema, variant, item, array.as_list::<i32>().values(), at),
        DataType::FixedSizeList(item, _) => {
            nested(schema, variant, item, array.as_fixed_size_list().values(), at)
        }
        _ => 0,
    }
}

/// Holds every call of `runtime`'s bodies to frame-decode: pallet, name and call bytes, and each
/// argument `variant` gives re-encodes to the bytes frame-decode delimits for it. Returns the
/// calls checked, nested ones included.
fn calls(runtime: &Runtime) -> usize {
    let table =
        Table::new(Arc::clone(&runtime.metadata), &runtime.schema.identity()).unwrap().unwrap();
    let DataType::Struct(members) = table.field().data_type() else { panic!("extrinsic fields") };
    let (position, field) = members.find("call").unwrap();
    let variant = variant(&[runtime]);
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
        let row =
            table.rows(&[Some(extrinsic)], &mut shukuzo_core::memory::Charge::default()).unwrap();
        let call = row.as_struct().column(position).as_struct();
        assert_eq!(text(call, 0, 0), decoded.pallet_name(), "{at}");
        assert_eq!(text(call, 1, 0), decoded.call_name(), "{at}");
        assert_eq!(bytes(call, 0), extrinsic[decoded.call_data_range()], "{at}");
        let payload = invoke(
            &variant,
            field,
            Arc::new(call.clone()),
            decoded.pallet_name(),
            decoded.call_name(),
        )
        .unwrap();
        if decoded.call_data().len() == 0 {
            assert!(payload.as_boolean().value(0), "{at}: unit call");
        }
        for (argument, member) in decoded.call_data().zip(
            payload.as_struct_opt().map(|payload| payload.fields().iter()).into_iter().flatten(),
        ) {
            assert_eq!(argument.name(), member.name(), "{at}");
            let column = payload.as_struct().column_by_name(argument.name()).unwrap();
            assert_eq!(
                encoded(&runtime.schema, *argument.ty(), column.as_ref(), 0),
                extrinsic[argument.range()],
                "{at}: {}.{}.{}",
                decoded.pallet_name(),
                decoded.call_name(),
                argument.name()
            );
            checked += nested(&runtime.schema, &variant, member, column, &at);
        }
        checked += 1;
    }
    checked
}

#[test]
fn conformance_v14_calls_match_frame_decode() {
    let checked: usize = v14().iter().map(calls).sum();
    println!("calls checked: {checked}");
    assert!(checked > 0);
}

#[test]
fn conformance_finney_calls_and_events_match_their_registry() {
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
        schema: Schema::new(Arc::clone(metadata.original()), &metadata.identity(), &[]).unwrap(),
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
    let TypeDef::Sequence(sequence) = &runtime.schema.registry().resolve(ty.id).unwrap().type_def
    else {
        panic!("event vector declaration")
    };
    let records = runtime.schema.select(&[("record", sequence.type_param.id)]).unwrap();
    let variant = variant(&[&runtime]);
    let (mut events, mut calls_checked) = (0, 0);
    for number in [8_870_129, 8_870_204, 8_874_603] {
        let at = format!("block {number}");
        let recorded: serde_json::Value = serde_json::from_slice(
            &shukuzo_test_utils::vectors::protected(format!("shapes/finney/{number}.json")),
        )
        .unwrap();
        let decode_hex = |value: &serde_json::Value| {
            hex::decode(value.as_str().unwrap().trim_start_matches("0x")).unwrap()
        };
        runtime.extrinsics = recorded["body"].as_array().unwrap().iter().map(decode_hex).collect();
        calls_checked += calls(&runtime);
        let vector = decode_hex(&recorded["events"]);
        let mut cursor = &vector[..];
        let count = Compact::<u32>::decode(&mut cursor).unwrap().0;
        let program = Program::new(&records, 0).unwrap();
        let mut builder = program
            .decoder(count as usize, vector.len(), &mut shukuzo_core::memory::Charge::default())
            .unwrap();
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
                &runtime.schema,
                &variant,
                field,
                values,
                row,
                &format!("{at} event {row}"),
            );
        }
    }
    println!("calls checked: {calls_checked}, events checked: {events}");
    assert!(calls_checked > 0 && events > 0);
}

#[test]
fn variant_is_null_for_null_values_other_variants_and_undeclared_pairs() {
    let runtimes = v14();
    let (oldest, newest) = (&runtimes[0], &runtimes[runtimes.len() - 1]);
    let head =
        Table::new(Arc::clone(&newest.metadata), &newest.schema.identity()).unwrap().unwrap();
    let DataType::Struct(members) = head.field().data_type() else { panic!("extrinsic fields") };
    let (position, field) = members.find("call").unwrap();
    let encoded: Vec<_> = newest.extrinsics.iter().map(|bytes| Some(bytes.as_slice())).collect();
    let rows = head.rows(&encoded, &mut shukuzo_core::memory::Charge::default()).unwrap();
    let calls = rows.as_struct().column(position).as_struct();
    let (pallet, name) = (text(calls, 0, 0), text(calls, 1, 0));
    let (fields, columns, _) = calls.clone().into_parts();
    // Row 0 is the pair; every other row is another variant or null.
    let validity: Vec<bool> = (0..calls.len()).map(|row| row % 2 == 0).collect();
    let values = StructArray::new(fields.clone(), columns.clone(), Some(validity.clone().into()));
    let variant = variant(&[oldest, newest]);
    let payload = invoke(&variant, field, Arc::new(values), &pallet, &name).unwrap();
    for (row, &valid) in validity.iter().enumerate() {
        let expected =
            valid && (text(calls, 0, row), text(calls, 1, row)) == (pallet.clone(), name.clone());
        assert_eq!(payload.is_valid(row), expected, "row {row}");
    }
    assert!(payload.is_valid(0) && payload.null_count() > 0);
    // A pair the head declares and the oldest metadata does not: rows naming the oldest metadata
    // are null without a decode.
    let TypeDef::Variant(pallets) =
        &newest.schema.registry().resolve(newest.schema.outer()[0].unwrap()).unwrap().type_def
    else {
        panic!("call enum")
    };
    let (pallet, name) = pallets
        .variants
        .iter()
        .find_map(|pallet| {
            let TypeDef::Variant(calls) =
                &newest.schema.registry().resolve(pallet.fields[0].ty.id)?.type_def
            else {
                return None;
            };
            calls
                .variants
                .iter()
                .find(|call| {
                    oldest.schema.outer_variant(OuterEnum::Call, &pallet.name, &call.name).is_none()
                })
                .map(|call| (pallet.name.clone(), call.name.clone()))
        })
        .unwrap();
    let mut columns = columns;
    columns[3] = Arc::new(
        FixedSizeBinaryArray::try_from_iter((0..calls.len()).map(|_| oldest.schema.identity()))
            .unwrap(),
    );
    let values = StructArray::new(fields, columns, None);
    let decodes = variant.decodes.load(Ordering::Relaxed);
    let payload = invoke(&variant, field, Arc::new(values), &pallet, &name).unwrap();
    assert_eq!(payload.null_count(), calls.len());
    assert_eq!(variant.decodes.load(Ordering::Relaxed), decodes);
}

/// The call field of `runtime`'s extrinsic table and `extrinsic`'s call value.
fn call_value(runtime: &Runtime, extrinsic: &[u8]) -> (FieldRef, StructArray) {
    let table =
        Table::new(Arc::clone(&runtime.metadata), &runtime.schema.identity()).unwrap().unwrap();
    let DataType::Struct(members) = table.field().data_type() else { panic!("extrinsic fields") };
    let (position, field) = members.find("call").unwrap();
    let row = table.rows(&[Some(extrinsic)], &mut shukuzo_core::memory::Charge::default()).unwrap();
    (Arc::clone(field), row.as_struct().column(position).as_struct().clone())
}

#[test]
fn variant_decodes_a_batch_of_many_metadata_row_by_row() {
    let runtimes = v14();
    let newest = &runtimes[runtimes.len() - 1];
    let (head, value) = call_value(newest, &newest.extrinsics[0]);
    let (pallet, name) = (text(&value, 0, 0), text(&value, 1, 0));
    // Every recorded call of that pair, each followed by a null value, in one batch; each row
    // must equal what its own metadata, as the head, gives it.
    let (mut parts, mut expected, mut identities) = (Vec::new(), Vec::new(), Vec::new());
    for runtime in &runtimes {
        for extrinsic in &runtime.extrinsics {
            let (field, value) = call_value(runtime, extrinsic);
            if (text(&value, 0, 0), text(&value, 1, 0)) != (pallet.clone(), name.clone()) {
                continue;
            }
            let value: ArrayRef = Arc::new(value);
            let own =
                invoke(&variant(&[runtime]), &field, Arc::clone(&value), &pallet, &name).unwrap();
            expected.push(Some(array_value_to_string(&own, 0).unwrap()));
            parts.push(cast(&value, head.data_type()).unwrap());
            expected.push(None);
            parts.push(arrow::array::new_null_array(head.data_type(), 1));
            if !identities.contains(&runtime.schema.identity()) {
                identities.push(runtime.schema.identity());
            }
        }
    }
    assert!(identities.len() > 1);
    let batch =
        arrow::compute::concat(&parts.iter().map(AsRef::as_ref).collect::<Vec<_>>()).unwrap();
    let all: Vec<_> = runtimes.iter().collect();
    let variant = variant(&all);
    let payload = invoke(&variant, &head, batch, &pallet, &name).unwrap();
    for (row, expected) in expected.iter().enumerate() {
        match expected {
            Some(expected) => {
                assert_eq!(&array_value_to_string(&payload, row).unwrap(), expected, "row {row}")
            }
            None => assert!(payload.is_null(row), "row {row}"),
        }
    }
    assert_eq!(variant.decodes.load(Ordering::Relaxed), identities.len());
}

/// A unit and a boolean cannot align even though they share an Arrow datatype.
#[test]
fn variant_refuses_a_changed_payload_member_type() {
    let declaring = |event: scale_info::MetaType, identity: [u8; 32]| {
        let unit = scale_info::meta_type::<()>();
        let metadata = Arc::new(RuntimeMetadataPrefixed(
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
        ));
        let RuntimeMetadata::V16(declared) = &metadata.1 else { unreachable!("V16 metadata") };
        let event = declared.outer_enums.event_enum_ty.id;
        Schema::new(Arc::clone(&metadata), &identity, &[("event", event)]).unwrap()
    };
    let before = declaring(scale_info::meta_type::<old::RuntimeEvent>(), [1; 32]);
    let head = declaring(scale_info::meta_type::<new::RuntimeEvent>(), [2; 32]);
    let field = Arc::clone(&head.columns()[0].1);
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
            cast(
                &arrow::array::StringArray::from(vec!["Pallet", "Pallet"]),
                members[0].data_type(),
            )
            .unwrap(),
            cast(
                &arrow::array::StringArray::from(vec!["Changed", "Changed"]),
                members[1].data_type(),
            )
            .unwrap(),
            cast(
                &BinaryArray::from(vec![encoded[0].as_slice(), encoded[1].as_slice()]),
                members[2].data_type(),
            )
            .unwrap(),
            Arc::new(FixedSizeBinaryArray::try_from_iter([[1; 32], [2; 32]].into_iter()).unwrap()),
        ],
        None,
    ));
    let mut variant = Variant::new(
        Arc::new(|_| panic!("the declaration is refused before reading a row")),
        Arc::new(UnboundedMemoryPool::default()),
        shukuzo_store::SeedableRandomState::fixed(),
    );
    scope(
        &mut variant,
        vec![
            super::Run { start: 1, spec: 1, schema: before },
            super::Run { start: 2, spec: 2, schema: head },
        ],
    );
    let report = invoke(&variant, &field, values, "Pallet", "Changed").unwrap_err().to_string();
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

    let (schema, encoded) = ledger_call();
    let field = Arc::clone(&schema.columns()[0].1);
    let program = Program::new(&schema, 0).unwrap();
    let (decoder, rest) = program
        .decoder(1, encoded.len(), &mut shukuzo_core::memory::Charge::default())
        .unwrap()
        .append(&encoded, &mut shukuzo_core::memory::Charge::default())
        .unwrap();
    assert_eq!(rest, [0_u8; 0]);
    let values =
        Arc::clone(decoder.finish(&mut shukuzo_core::memory::Charge::default()).unwrap().value());
    let pool = Arc::new(Pool {
        inner: GreedyMemoryPool::new(64 << 10),
        calls: AtomicUsize::new(0),
        refused: AtomicUsize::new(0),
    });
    let query_pool: Arc<dyn MemoryPool> = pool.clone();
    let competing = MemoryConsumer::new("other query").register(&query_pool);
    let head = schema.clone();
    let mut variant = Variant::new(
        Arc::new(move |identity| {
            assert_eq!(identity, schema.identity());
            Ok(schema.clone())
        }),
        query_pool,
        shukuzo_store::SeedableRandomState::fixed(),
    );
    scope(&mut variant, vec![super::Run { start: 1, spec: 1, schema: head }]);
    let named = super::Named { event: false, pallet: "Ledger", name: "Store" };
    let planned = variant.aligned(0, &named).unwrap();
    let fields = pool.reserved();
    competing.try_grow((64 << 10) - fields - size_of::<&[u8]>()).unwrap();
    let error = invoke(&variant, &field, Arc::clone(&values), "Ledger", "Store").unwrap_err();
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
    let output = invoke(&variant, &field, values, "Ledger", "Store").unwrap();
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
fn ledger_call() -> (Schema, Vec<u8>) {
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
    let call = declared.outer_enums.call_enum_ty.id;
    let schema = Schema::new(
        Arc::new(RuntimeMetadataPrefixed(
            frame_metadata::META_RESERVED,
            RuntimeMetadata::V16(declared),
        )),
        &[9; 32],
        &[("call", call)],
    )
    .unwrap();
    (schema, Call::Ledger(Ledger::Store(7)).encode())
}

#[test]
fn variant_refuses_trailing_bytes_truncated_fields_and_failed_metadata_lookup() {
    let (schema, encoded) = ledger_call();
    let identity = schema.identity();
    let field = Arc::clone(&schema.columns()[0].1);
    let program = Program::new(&schema, 0).unwrap();
    let (decoder, rest) = program
        .decoder(1, encoded.len(), &mut shukuzo_core::memory::Charge::default())
        .unwrap()
        .append(&encoded, &mut shukuzo_core::memory::Charge::default())
        .unwrap();
    assert_eq!(rest, [0_u8; 0]);
    let valid =
        Arc::clone(decoder.finish(&mut shukuzo_core::memory::Charge::default()).unwrap().value());
    let pool = Arc::new(GreedyMemoryPool::new(64 << 10));
    let declared = schema.clone();
    let mut variant = Variant::new(
        Arc::new(move |identity| {
            if identity == schema.identity() {
                Ok(schema.clone())
            } else {
                Err(DataFusionError::Execution("metadata lookup failed".into()))
            }
        }),
        pool.clone(),
        shukuzo_store::SeedableRandomState::fixed(),
    );
    scope(&mut variant, vec![super::Run { start: 1, spec: 1, schema: declared }]);
    let named = super::Named { event: false, pallet: "Ledger", name: "Store" };
    let _planned = variant.aligned(0, &named).unwrap();
    let retained = pool.reserved();
    for (bytes, identity, message) in [
        (
            [encoded.as_slice(), &[0xAA]].concat(),
            identity,
            Some(format!(
                "variant: a Ledger.Store value under metadata 0x{} has 1 bytes after its fields",
                hex::encode(identity)
            )),
        ),
        (encoded[..encoded.len() - 1].to_vec(), identity, None),
        (encoded.clone(), [8; 32], Some("metadata lookup failed".into())),
    ] {
        let value = valid.as_struct();
        let mut columns = value.columns().to_vec();
        columns[2] =
            cast(&BinaryArray::from(vec![bytes.as_slice()]), value.fields()[2].data_type())
                .unwrap();
        columns[3] = Arc::new(FixedSizeBinaryArray::try_from_iter([identity].into_iter()).unwrap());
        let damaged = Arc::new(StructArray::new(value.fields().clone(), columns, None));
        let error = invoke(&variant, &field, damaged, "Ledger", "Store").unwrap_err();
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
                assert!(
                    matches!(error, DecodeError::Decode(cause) if cause.to_string() == "Not enough data to fill buffer"),
                    "{error:?}"
                );
            }
        }
        assert_eq!(pool.reserved(), retained);
        let output = invoke(&variant, &field, Arc::clone(&valid), "Ledger", "Store").unwrap();
        assert_eq!(output.len(), 1);
        assert!(output.is_valid(0));
        drop(output);
        assert_eq!(pool.reserved(), retained);
    }
}
