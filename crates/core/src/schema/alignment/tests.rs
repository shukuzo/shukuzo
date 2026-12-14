use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BooleanArray, FixedSizeBinaryArray, StringArray, StructArray, UInt8Array,
    UInt16Array, UInt32Array,
};
use arrow::datatypes::DataType;
use parity_scale_codec::{Compact, Encode as _};
use scale_info::build::Variants;
use scale_info::{Path, PortableRegistry, PortableType, Registry, Type, TypeInfo};

use crate::decode::program::Program;
use crate::memory::{Budget, Charge, MemoryError};
use crate::schema::alignment::{AlignmentError, Declaration, Domain};
use crate::schema::{Schema, tests};

/// Memory budget for compiling and aligning declarations.
const MAX_BYTES: usize = 1 << 20;

fn shape<T: TypeInfo + 'static>(identity: u8, offset: bool) -> Schema {
    let mut registry = Registry::new();
    if offset {
        let _ = registry.register_type(&scale_info::meta_type::<[i8; 4]>());
    }
    let id = registry.register_type(&scale_info::meta_type::<T>()).id;
    Schema::try_new(tests::metadata(registry.into()), &[identity; 32], &[("value", id)]).unwrap()
}

fn declare<T: TypeInfo + 'static>(identity: u8, offset: bool) -> Declaration {
    Declaration::try_new(&shape::<T>(identity, offset), 0).unwrap()
}

#[test]
fn compact_and_plain_occurrences_share_the_plain_literal_key() {
    let domains = [declare::<u16>(1, false), declare::<Compact<u16>>(2, true)];
    let domain = Domain::try_new(&domains).unwrap();
    assert_eq!(domain.field().data_type(), &DataType::UInt16);
    let mut charge = Charge::default();
    let compact = Compact(7_u16).encode();
    assert_eq!(domain.occurrence(0, &[7, 0], &mut charge).unwrap().as_ref(), &[7, 0]);
    assert_eq!(domain.occurrence(1, &compact, &mut charge).unwrap().as_ref(), &[7, 0]);
    let literal = UInt16Array::from(vec![7]);
    assert_eq!(domain.literal(&literal, 0, &mut charge).unwrap(), Some(vec![7, 0]));
    assert!(matches!(
        domain.occurrence(0, &[7, 0, 0], &mut charge),
        Err(AlignmentError::UnexpectedTrailingBytes)
    ));
    assert!(matches!(domain.occurrence(1, &[], &mut charge), Err(AlignmentError::Decode(_))));
}

#[test]
fn widening_preserves_values_and_detects_values_outside_the_narrow_domain() {
    let old = Domain::try_new(&[declare::<u16>(1, false)]).unwrap();
    let same = Domain::try_new(&[declare::<u16>(2, true)]).unwrap();
    let newer = Domain::try_new(&[declare::<u32>(3, true)]).unwrap();
    let common = Domain::try_new(&[declare::<u16>(1, false), declare::<u32>(3, true)]).unwrap();
    let mut charge = Charge::default();
    assert!(old.same_encoding(&same));
    assert!(!old.same_encoding(&newer));
    assert_eq!(common.field().data_type(), &DataType::UInt32);
    assert_eq!(common.occurrence(0, &[7, 0], &mut charge).unwrap().as_ref(), &[7, 0, 0, 0]);
    assert_eq!(common.occurrence(1, &[7, 0, 0, 0], &mut charge).unwrap().as_ref(), &[7, 0, 0, 0]);
    let address = UInt32Array::from(vec![65535, 65536]);
    assert_eq!(old.literal(&address, 0, &mut charge).unwrap(), Some(vec![255, 255]));
    assert_eq!(old.literal(&address, 1, &mut charge).unwrap(), None);
    assert_eq!(newer.literal(&address, 1, &mut charge).unwrap(), Some(vec![0, 0, 1, 0]));
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "the fixture compares enum declarations")]
enum Old {
    First,
    Second,
    Unchanged,
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "the fixture exchanges the first two indices")]
enum New {
    Second,
    First,
    Unchanged,
}

#[test]
fn enum_indices_change_the_key_encoding_even_for_an_unaffected_arm() {
    let old = Domain::try_new(&[declare::<Old>(1, false)]).unwrap();
    let same = Domain::try_new(&[declare::<Old>(2, true)]).unwrap();
    let newer = Domain::try_new(&[declare::<New>(3, true)]).unwrap();
    let common = Domain::try_new(&[declare::<Old>(1, false), declare::<New>(3, true)]).unwrap();
    let mut charge = Charge::default();
    assert!(old.same_encoding(&same));
    assert!(!old.same_encoding(&newer));
    assert_eq!(
        old.occurrence(0, &[2], &mut charge).unwrap(),
        newer.occurrence(0, &[2], &mut charge).unwrap()
    );
    assert_eq!(common.occurrence(0, &[0], &mut charge).unwrap().as_ref(), &[1]);
    assert_eq!(common.occurrence(1, &[1], &mut charge).unwrap().as_ref(), &[1]);
    assert_eq!(common.occurrence(0, &[1], &mut charge).unwrap().as_ref(), &[0]);
    let DataType::Struct(fields) = common.field().data_type() else { panic!("enum shape") };
    assert_eq!(fields[0].data_type(), &DataType::Utf8);
    let DataType::Struct(arms) = fields[1].data_type() else { panic!("enum payload shape") };
    let payload: Vec<ArrayRef> = arms
        .iter()
        .map(|field| {
            let value: ArrayRef =
                Arc::new(BooleanArray::from(vec![(field.name() == "First").then_some(true)]));
            value
        })
        .collect();
    let values = StructArray::new(arms.clone(), payload, None);
    let literal = StructArray::new(
        fields.clone(),
        vec![Arc::new(StringArray::from(vec!["First"])), Arc::new(values)],
        None,
    );
    assert_eq!(common.literal(&literal, 0, &mut charge).unwrap(), Some(vec![1]));
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "the fixture selects the original record")]
struct First {
    amount: u16,
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "the fixture selects an added named field")]
struct Second {
    flag: u8,
    amount: u32,
}

#[test]
fn missing_named_members_do_not_encode_as_zero() {
    let common =
        Domain::try_new(&[declare::<First>(1, false), declare::<Second>(2, true)]).unwrap();
    let mut charge = Charge::default();
    let missing = common.occurrence(0, &[7, 0], &mut charge).unwrap();
    let zero = common.occurrence(1, &[0, 7, 0, 0, 0], &mut charge).unwrap();
    let DataType::Struct(fields) = common.field().data_type() else { panic!("record shape") };
    assert_eq!(fields[0].name(), "flag");
    assert!(fields[0].is_nullable());
    assert_eq!(fields[1].data_type(), &DataType::UInt32);
    assert_eq!(missing.as_ref(), &[0, 7, 0, 0, 0]);
    assert_eq!(zero.as_ref(), &[1, 0, 7, 0, 0, 0]);
    let literal = StructArray::new(
        fields.clone(),
        vec![
            Arc::new(UInt8Array::from(vec![None, Some(0)])),
            Arc::new(UInt32Array::from(vec![7, 7])),
        ],
        None,
    );
    assert_eq!(common.literal(&literal, 0, &mut charge).unwrap().unwrap(), missing.as_ref());
    assert_eq!(common.literal(&literal, 1, &mut charge).unwrap().unwrap(), zero.as_ref());
    let old = Domain::try_new(&[declare::<First>(1, false)]).unwrap();
    assert_eq!(old.literal(&literal, 0, &mut charge).unwrap(), Some(vec![7, 0]));
    assert_eq!(old.literal(&literal, 1, &mut charge).unwrap(), None);
}

#[test]
fn aligned_lists_preserve_option_depth_and_widen_present_values() {
    let common = Domain::try_new(&[
        declare::<Vec<Option<u16>>>(1, false),
        declare::<Vec<Option<u32>>>(2, true),
    ])
    .unwrap();
    let mut charge = Charge::default();
    let left = vec![None, Some(7_u16)].encode();
    let right = vec![None, Some(7_u32)].encode();
    assert_eq!(common.occurrence(0, &left, &mut charge).unwrap().as_ref(), right);
    assert_eq!(common.occurrence(1, &right, &mut charge).unwrap().as_ref(), right);
    assert!(matches!(
        Domain::try_new(&[declare::<Option<u16>>(1, false), declare::<u16>(2, false)]),
        Err(AlignmentError::Incompatible)
    ));
}

#[test]
fn account_types_do_not_align_with_undistinguished_bytes() {
    let account = declare::<sp_core::crypto::AccountId32>(1, false);
    let bytes = declare::<[u8; 32]>(2, true);
    assert!(matches!(Domain::try_new(&[account, bytes]), Err(AlignmentError::Incompatible)));
}

#[test]
fn wide_literals_use_external_order_and_keys_keep_native_order() {
    let domain = Domain::try_new(&[declare::<sp_core::U256>(1, false)]).unwrap();
    let mut charge = Charge::default();
    let native = sp_core::U256::from(0x0102_u32).encode();
    let mut external = native.clone();
    external.reverse();
    let literal = FixedSizeBinaryArray::try_from_iter([external.as_slice()].into_iter()).unwrap();
    assert_eq!(domain.field().data_type(), &DataType::FixedSizeBinary(32));
    assert_eq!(domain.literal(&literal, 0, &mut charge).unwrap(), Some(native.clone()));
    assert_eq!(domain.occurrence(0, &native, &mut charge).unwrap().as_ref(), native);
}

#[test]
fn declaration_admits_cold_compilation_and_shares_warm_programs() {
    let base = shape::<Vec<Option<First>>>(1, false);
    let id = base.columns()[0].0;
    let largest = Arc::new(AtomicUsize::new(0));
    let changes = Arc::clone(&largest);
    let cache = Arc::new(
        Budget::with_reservation(MAX_BYTES, move |bytes| {
            let _ = changes.fetch_max(bytes, Ordering::Relaxed);
            Ok(())
        })
        .unwrap(),
    );
    let pool = Arc::new(Budget::new(MAX_BYTES).unwrap());
    let mut cache_charge = cache.charge(0).unwrap();
    let mut caller = pool.charge(7).unwrap();

    let guarded = base.select_charged("member", id, &mut cache_charge).unwrap();
    let before = cache.remaining();
    let declaration = Declaration::new_charged(&guarded, 0, &mut caller).unwrap();
    let layout = before - cache.remaining();
    assert!(layout > 0);
    let compile_peak = largest.load(Ordering::Relaxed);
    assert!(compile_peak > MAX_BYTES - cache.remaining());
    let recipe = MAX_BYTES - 7 - pool.remaining();
    assert!(recipe > 0);
    drop(declaration);
    assert_eq!(pool.remaining(), MAX_BYTES - 7);

    let tight = Arc::new(Budget::new(compile_peak - 1).unwrap());
    let mut tight_owner = tight.charge(0).unwrap();
    let cold = base.select_charged("member", id, &mut tight_owner).unwrap();
    let before = tight.remaining();
    assert!(matches!(
        Declaration::new_charged(&cold, 0, &mut caller),
        Err(AlignmentError::Memory(MemoryError::Exhausted))
    ));
    assert_eq!(tight.remaining(), before);
    assert_eq!(pool.remaining(), MAX_BYTES - 7);

    let same = base.select_charged("member", id, &mut cache_charge).unwrap();
    let before = cache.remaining();
    // Either public constructor uses this schema's memo budget for its first fill.
    let another = Declaration::try_new(&same.clone(), 0).unwrap();
    assert_eq!(before - cache.remaining(), layout);
    let before = cache.remaining();
    let warm = Declaration::new_charged(&same, 0, &mut caller).unwrap();
    assert_eq!(cache.remaining(), before);
    assert_eq!(MAX_BYTES - 7 - pool.remaining(), recipe);
    let witnesses = [Domain::try_new(&[another]).unwrap(), Domain::try_new(&[warm]).unwrap()];
    assert!(witnesses[0].same_encoding(&witnesses[1]));
    drop((same, witnesses));
    assert_eq!(pool.remaining(), MAX_BYTES - 7);

    let codec = Program::try_new(&guarded, 0).unwrap();
    drop(guarded);
    assert!(cache.remaining() < MAX_BYTES);
    drop(codec);
    assert_eq!(cache.remaining(), MAX_BYTES);
    assert_eq!(caller.bytes(), 7);
}

#[test]
fn portable_type_projection_keeps_cold_mappings_local() {
    let mut registry = Registry::new();
    let id = registry.register_type(&scale_info::meta_type::<Vec<Option<Second>>>()).id;
    let base = Schema::try_new(tests::metadata(registry.into()), &[7; 32], &[]).unwrap();
    let memory = Arc::new(Budget::new(MAX_BYTES).unwrap());
    let mut caller = memory.charge(0).unwrap();
    assert!(base.mapped(id).is_none());
    let local = Declaration::try_from_type_charged(&base, "member", id, &mut caller).unwrap();
    assert!(base.mapped(id).is_none());
    assert!(memory.remaining() < MAX_BYTES);
    let legacy = base.select(&[("member", id)]).unwrap();
    let legacy = Declaration::try_new(&legacy, 0).unwrap();
    assert!(base.mapped(id).is_some());
    let domains = [Domain::try_new(&[local]).unwrap(), Domain::try_new(&[legacy]).unwrap()];
    assert_eq!(domains[0].field(), domains[1].field());
    assert!(domains[0].same_encoding(&domains[1]));
    drop(domains);
    assert_eq!(memory.remaining(), MAX_BYTES);
}

#[test]
fn domain_admits_clone_merge_and_fields_and_releases_workspace() {
    let first = Arc::new(AtomicUsize::new(0));
    let record = Arc::clone(&first);
    let last = AtomicUsize::new(0);
    let released = Arc::new(AtomicBool::new(false));
    let saw_release = Arc::clone(&released);
    let budget = Arc::new(
        Budget::with_reservation(MAX_BYTES, move |bytes| {
            let _ = record.fetch_max(bytes, Ordering::Relaxed);
            if bytes < last.swap(bytes, Ordering::Relaxed) {
                saw_release.store(true, Ordering::Relaxed);
            }
            Ok(())
        })
        .unwrap(),
    );
    let declarations = [declare::<First>(1, false), declare::<Second>(2, true)];
    let mut caller = budget.charge(0).unwrap();
    let domain = Domain::new_charged(&declarations, &mut caller).unwrap();
    let peak = first.load(Ordering::Relaxed);
    let retained = MAX_BYTES - budget.remaining();
    assert!(released.load(Ordering::Relaxed));
    assert!(retained > 0);

    let small = Arc::new(Budget::new(peak - 1).unwrap());
    let mut refusal = small.charge(0).unwrap();
    assert!(matches!(
        Domain::new_charged(&declarations, &mut refusal),
        Err(AlignmentError::Memory(MemoryError::Exhausted))
    ));
    assert_eq!(small.remaining(), peak - 1);

    let ordinary = Domain::try_new(&declarations).unwrap();
    assert!(domain.same_encoding(&ordinary));
    assert_eq!(domain.field(), ordinary.field());
    let wire = 7_u16.encode();
    let mut output = Charge::default();
    assert_eq!(
        domain.occurrence(0, &wire, &mut output).unwrap(),
        ordinary.occurrence(0, &wire, &mut output).unwrap(),
    );
    let (field, field_owner) = domain.field_with_owner();
    drop(domain);
    assert_eq!(field, *ordinary.field());
    assert_eq!(budget.remaining(), MAX_BYTES - field_owner.allocation.bytes());
    drop((field, field_owner));
    assert_eq!(budget.remaining(), MAX_BYTES);
    assert_eq!(caller.bytes(), 0);
}

fn enum_declaration(prefix: &str, count: u8, identity: u8) -> Declaration {
    let mut variants = Variants::new();
    for tag in 0..count {
        variants = variants.variant_unit(format!("{prefix}{tag}"), tag);
    }
    let ty = Type::builder_portable().path(Path::default()).variant(variants);
    let registry = PortableRegistry { types: vec![PortableType { id: 0, ty }] };
    let schema =
        Schema::try_new(tests::metadata(registry), &[identity; 32], &[("value", 0)]).unwrap();
    Declaration::new_charged(&schema, 0, &mut Charge::default()).unwrap()
}

#[test]
fn a_literal_text_names_a_variant_that_carries_no_value() {
    let declaration = enum_declaration("A", 3, 1);
    let mut charge = Charge::default();
    let names = StringArray::from(vec![Some("A2"), Some("B0"), None]);
    assert_eq!(declaration.native_literal(&names, 0, &mut charge).unwrap(), Some(vec![2]));
    assert_eq!(declaration.native_literal(&names, 1, &mut charge).unwrap(), None);
    assert_eq!(declaration.native_literal(&names, 2, &mut charge).unwrap(), None);
    let valued = declare::<Result<u8, bool>>(1, false);
    let ok = StringArray::from(vec!["Ok"]);
    assert_eq!(valued.native_literal(&ok, 0, &mut charge).unwrap(), None);
}

#[test]
fn a_literal_gives_an_option_its_value_or_null() {
    let declaration = declare::<Option<u8>>(1, false);
    let mut charge = Charge::default();
    let values = UInt8Array::from(vec![Some(7), None]);
    assert_eq!(declaration.native_literal(&values, 0, &mut charge).unwrap(), Some(vec![1, 7]));
    assert_eq!(declaration.native_literal(&values, 1, &mut charge).unwrap(), Some(vec![0]));
}

#[test]
fn range_positional_projection_aligns_one_position_and_checks_arity() {
    let declarations = [declare::<(u16, u8)>(1, false), declare::<(u32, bool)>(2, false)];
    let mut charge = Charge::default();
    let paths = [vec![String::from("_0")]];
    let aligned = Domain::new_projected_charged(&declarations, &paths, &mut charge).unwrap();
    let DataType::Struct(fields) = aligned.field().data_type() else { panic!("tuple shape") };
    assert_eq!(fields.len(), 1);
    assert_eq!(fields[0].name(), "_0");
    assert_eq!(fields[0].data_type(), &DataType::UInt32);
    assert!(matches!(Domain::try_new(&declarations), Err(AlignmentError::Incompatible)));
    let longer = declare::<(u32, bool, u8)>(3, false);
    assert!(matches!(
        Domain::compare_projected(&declarations[0], &longer, &paths, &mut charge),
        Err(AlignmentError::Incompatible)
    ));
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "the declaration supplies the second member")]
struct FlagOnly {
    flag: u8,
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "the declaration supplies the last member")]
struct IndexOnly {
    index: u8,
}

#[test]
fn range_record_places_earlier_members_in_first_appearance_order() {
    let aligned = Domain::try_new(&[
        declare::<First>(1, false),
        declare::<FlagOnly>(2, false),
        declare::<IndexOnly>(3, false),
    ])
    .unwrap();
    let DataType::Struct(fields) = aligned.field().data_type() else { panic!("record shape") };
    assert!(fields.iter().map(|field| field.name().as_str()).eq(["index", "amount", "flag"]));
    let mut charge = Charge::default();
    let key = aligned.occurrence(1, &[7], &mut charge).unwrap();
    assert_eq!(key.as_ref(), &[0, 1, 7, 0]);

    let aligned = Domain::try_new(&[
        enum_declaration("A", 1, 1),
        enum_declaration("B", 1, 2),
        enum_declaration("C", 1, 3),
    ])
    .unwrap();
    let (_, arms) = enum_fields(&aligned);
    assert!(arms.iter().map(|field| field.name().as_str()).eq(["C0", "A0", "B0"]));
    assert_eq!(aligned.occurrence(0, &[0], &mut charge).unwrap().as_ref(), &[2]);
    assert_eq!(aligned.occurrence(1, &[0], &mut charge).unwrap().as_ref(), &[1]);
}

fn enum_fields(domain: &Domain) -> (&arrow::datatypes::Fields, &arrow::datatypes::Fields) {
    let DataType::Struct(fields) = domain.field().data_type() else { panic!("enum shape") };
    let DataType::Struct(arms) = fields[1].data_type() else { panic!("enum payload shape") };
    (fields, arms)
}

#[test]
fn range_enum_admits_more_names_than_a_wire_tag_and_preserves_key_equality() {
    let declarations = [enum_declaration("A", 129, 1), enum_declaration("B", 129, 2)];
    let aligned = Domain::try_new(&declarations).unwrap();
    let (fields, arms) = enum_fields(&aligned);
    assert_eq!(arms.len(), 258);
    let mut charge = Charge::default();
    let mut keys = std::collections::BTreeSet::new();
    for (run, prefix) in ["A", "B"].into_iter().enumerate() {
        for tag in 0..129_u8 {
            let wire = [tag];
            let mut decoder =
                declarations[run].program.decoder(1, wire.len(), &mut charge).unwrap();
            (decoder, _) = decoder.append(&wire, &mut charge).unwrap();
            let native = decoder.finish(&mut charge).unwrap();
            let value = aligned.project(native.value()).unwrap();
            let named = value.as_any().downcast_ref::<StructArray>().unwrap();
            let names = named.column_by_name("tag").unwrap();
            let names = names.as_any().downcast_ref::<StringArray>().unwrap();
            assert_eq!(names.value(0), format!("{prefix}{tag}"));
            assert_eq!(value.data_type(), &DataType::Struct(fields.clone()));
            let key = aligned.occurrence(run, &wire, &mut charge).unwrap();
            assert_eq!(
                aligned.literal(value.as_ref(), 0, &mut charge).unwrap().as_deref(),
                Some(key.as_ref())
            );
            assert_eq!(
                declarations[run].native_literal(value.as_ref(), 0, &mut charge).unwrap(),
                Some(wire.to_vec())
            );
            assert!(keys.insert(key.into_owned()));
        }
    }
    let same =
        Domain::try_new(&[enum_declaration("A", 129, 3), enum_declaration("B", 129, 4)]).unwrap();
    let reversed =
        Domain::try_new(&[enum_declaration("B", 129, 4), enum_declaration("A", 129, 3)]).unwrap();
    assert!(aligned.same_encoding(&same));
    assert!(!aligned.same_encoding(&reversed));
}

#[test]
fn range_fields_have_no_registry_numbers_or_paths() {
    let first = shape::<First>(1, false);
    let mut registry = Registry::new();
    let id = registry.register_type(&scale_info::meta_type::<First>()).id;
    let _ = registry.register_type(&scale_info::meta_type::<bool>());
    let second =
        Schema::try_new(tests::metadata(registry.into()), &[2; 32], &[("value", id)]).unwrap();
    assert_ne!(first.registry().types.len(), second.registry().types.len());
    assert_eq!(first.columns()[0].0, second.columns()[0].0);
    let declarations = [
        Declaration::new_charged(&first, 0, &mut Charge::default()).unwrap(),
        Declaration::new_charged(&second, 0, &mut Charge::default()).unwrap(),
    ];
    let domains = [
        Domain::try_new(&[declare::<First>(1, false)]).unwrap(),
        Domain::try_new(&[declare::<First>(1, false), declare::<First>(1, false)]).unwrap(),
        Domain::try_new(&declarations).unwrap(),
    ];
    for domain in &domains {
        let root = domain.field();
        let DataType::Struct(fields) = root.data_type() else { panic!("record shape") };
        assert_eq!(fields[0].name(), "amount");
        assert_eq!(fields[0].data_type(), &DataType::UInt16);
        for field in [root, &fields[0]] {
            assert!(!field.metadata().contains_key("scale_type"));
            assert!(!field.metadata().contains_key("scale_path"));
        }
        assert!(domain.same_encoding(&domains[0]));
    }
}

#[test]
fn range_wide_values_share_their_bytes_without_registry_numbers() {
    let declarations = [declare::<sp_core::U256>(1, false), declare::<sp_core::U256>(2, true)];
    let mut charge = Charge::default();
    let aligned = Domain::new_projected_charged(&declarations, &[], &mut charge).unwrap();
    let wire = sp_core::U256::from(9_u32).encode();
    let decoder = declarations[0].program.decoder(1, wire.len(), &mut charge).unwrap();
    let (decoder, rest) = decoder.append(&wire, &mut charge).unwrap();
    assert_eq!(rest, Vec::<u8>::new());
    let native = decoder.finish(&mut charge).unwrap();

    assert!(!declarations[0].root.field.metadata().contains_key("scale_type"));
    assert!(!aligned.field().metadata().contains_key("scale_type"));
    assert_eq!(aligned.field().data_type(), &DataType::FixedSizeBinary(32));

    let projected = aligned.project(native.value()).unwrap();
    assert!(Arc::ptr_eq(native.value(), &projected));
    let value = projected.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap();
    let mut expected = wire;
    expected.reverse();
    assert_eq!(value.value(0), expected);
}

#[test]
fn missing_option_member_encodes_from_bound_domain_literal() {
    let s1 = crate::schema::declaration::Wire {
        root: crate::schema::declaration::Tree::Record(vec![(
            Some(String::from("b")),
            crate::schema::declaration::Tree::Primitive(scale_info::TypeDefPrimitive::U32),
        )]),
        definitions: Vec::new(),
    };
    let s2 = crate::schema::declaration::Wire {
        root: crate::schema::declaration::Tree::Record(vec![
            (
                Some(String::from("a")),
                crate::schema::declaration::Tree::Option(Box::new(
                    crate::schema::declaration::Tree::Primitive(scale_info::TypeDefPrimitive::U32),
                )),
            ),
            (
                Some(String::from("b")),
                crate::schema::declaration::Tree::Primitive(scale_info::TypeDefPrimitive::U32),
            ),
        ]),
        definitions: Vec::new(),
    };
    let mut charge = Charge::default();
    let d1 = Declaration::bound("value", (&s1).into(), &mut charge).unwrap();
    let d2 = Declaration::bound("value", (&s2).into(), &mut charge).unwrap();
    let domain = Domain::new_charged(&[d1, d2], &mut charge).unwrap();
    let DataType::Struct(fields) = domain.field().data_type() else { panic!("record") };
    let DataType::Struct(option_fields) = fields[0].data_type() else {
        panic!("missing option member uses flat option struct")
    };
    let tag_col: ArrayRef =
        Arc::new(arrow::array::StringViewArray::from(vec![Some("Some"), Some("None"), None]));
    let some_col: ArrayRef = Arc::new(UInt32Array::from(vec![Some(7), None, None]));
    let option_col: ArrayRef = Arc::new(
        StructArray::try_new(
            option_fields.clone(),
            vec![tag_col, some_col],
            Some(arrow::buffer::NullBuffer::from(vec![true, true, false])),
        )
        .unwrap(),
    );
    let b_col: ArrayRef = Arc::new(UInt32Array::from(vec![1, 1, 1]));
    let literal = StructArray::try_new(fields.clone(), vec![option_col, b_col], None).unwrap();
    assert_eq!(
        domain.literal(&literal, 0, &mut charge).unwrap(),
        Some(vec![1, 1, 7, 0, 0, 0, 1, 0, 0, 0])
    );
    assert_eq!(domain.literal(&literal, 1, &mut charge).unwrap(), Some(vec![1, 0, 1, 0, 0, 0]));
    assert_eq!(domain.literal(&literal, 2, &mut charge).unwrap(), Some(vec![0, 1, 0, 0, 0]));
}

#[test]
fn describe_pair_does_not_print_null_for_an_overflowed_bound_node() {
    use super::{BoundLeaf, Kind, Leaf, Node};
    use crate::scale::MAX_DEPTH;
    use crate::schema::Place;
    use arrow::datatypes::Field;

    let mut deep = Node {
        field: Arc::new(Field::new("value", DataType::Null, false)),
        owned_field: false,
        flat: true,
        wrappers: Vec::new(),
        kind: Kind::Leaf(Leaf::Bound(BoundLeaf::Primitive(scale_info::TypeDefPrimitive::U32))),
        compact: false,
        place: Place::Root,
        identity: None,
    };
    for _ in 0..=MAX_DEPTH + 16 {
        deep = Node {
            field: Arc::new(Field::new("value", DataType::Null, false)),
            owned_field: false,
            flat: true,
            wrappers: Vec::new(),
            kind: Kind::List { item: Box::new(deep), length: None },
            compact: false,
            place: Place::Root,
            identity: None,
        };
    }
    let wire = crate::schema::declaration::Wire {
        root: crate::schema::declaration::Tree::Primitive(scale_info::TypeDefPrimitive::U32),
        definitions: Vec::new(),
    };
    let mut charge = Charge::default();
    let plain = Declaration::bound("value", (&wire).into(), &mut charge).unwrap();
    let mut overflowed = Declaration::bound("value", (&wire).into(), &mut charge).unwrap();
    overflowed.root = deep;
    let error = Declaration::describe_pair(&overflowed, &plain, &[], &mut charge).unwrap_err();
    assert!(matches!(error, AlignmentError::Nesting), "{error:?}");
    let tiny = Arc::new(Budget::new(1).unwrap());
    let mut tight = tiny.charge(0).unwrap();
    let list_wire = crate::schema::declaration::Wire {
        root: crate::schema::declaration::Tree::List {
            length: None,
            element: Box::new(crate::schema::declaration::Tree::Primitive(
                scale_info::TypeDefPrimitive::U32,
            )),
        },
        definitions: Vec::new(),
    };
    let listed = Declaration::bound("value", (&list_wire).into(), &mut charge).unwrap();
    let mem_error = Declaration::describe_pair(&listed, &plain, &[], &mut tight).unwrap_err();
    assert!(matches!(mem_error, AlignmentError::Memory(_)), "{mem_error:?}");
}
