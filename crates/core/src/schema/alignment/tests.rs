use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use arrow::array::{
    ArrayRef, AsArray as _, BinaryViewArray, FixedSizeBinaryArray, ListBuilder, StringArray,
    StringViewArray, StringViewBuilder, StructArray, UInt8Array, UInt16Array, UInt32Array,
};
use arrow::datatypes::{DataType, Field};
use parity_scale_codec::{Compact, Encode as _};
use scale_info::build::Variants;
use scale_info::{
    Path, PortableRegistry, PortableType, Registry, Type, TypeDefPrimitive, TypeInfo,
};

use crate::decode::program::Program;
use crate::memory::{Budget, Charge, MemoryError};
use crate::scale;
use crate::schema::alignment::{
    AlignmentError, Declaration, Domain, FieldMode, Kind, Leaf, Node, Shape,
};
use crate::schema::declaration::{Arm, Runtime, Tree, Wire};
use crate::schema::{Place, tests};

/// Memory budget for compiling and aligning declarations.
const MAX_BYTES: usize = 1 << 20;

fn aligned_domain(declarations: &[Declaration]) -> Result<Domain, AlignmentError> {
    Domain::new_charged(declarations, &mut Charge::default())
}

fn wire<T: TypeInfo + 'static>(offset: bool) -> Wire<Tree> {
    let mut registry = Registry::new();
    if offset {
        let _ = registry.register_type(&scale_info::meta_type::<[i8; 4]>());
    }
    let id = registry.register_type(&scale_info::meta_type::<T>()).id;
    let meta = tests::metadata(registry.into());
    Runtime::read(&meta.1).unwrap().tree(id).unwrap()
}

fn declare<T: TypeInfo + 'static>(_identity: u8, offset: bool) -> Declaration {
    Declaration::bound("value", &(&wire::<T>(offset)).into(), &mut Charge::default()).unwrap()
}

#[test]
fn compact_and_plain_occurrences_share_the_plain_literal_key() {
    let domains = [declare::<u16>(1, false), declare::<Compact<u16>>(2, true)];
    let domain = aligned_domain(&domains).unwrap();
    assert_eq!(domain.field().data_type(), &DataType::UInt16);
    let mut charge = Charge::default();
    let compact = Compact(7_u16).encode();
    assert_eq!(domain.occurrence(0, &[7, 0], &mut charge).unwrap().as_ref(), &[7, 0]);
    assert_eq!(domain.occurrence(1, &compact, &mut charge).unwrap().as_ref(), &[7, 0]);
    let literal = UInt16Array::from(vec![7]);
    assert_eq!(domain.literal(&literal, 0, None, &mut charge).unwrap(), Some(vec![7, 0]));
    assert!(matches!(
        domain.occurrence(0, &[7, 0, 0], &mut charge),
        Err(AlignmentError::UnexpectedTrailingBytes)
    ));
    assert!(matches!(domain.occurrence(1, &[], &mut charge), Err(AlignmentError::Decode(_))));
}

#[test]
fn widening_preserves_values_and_detects_values_outside_the_narrow_domain() {
    let old = aligned_domain(&[declare::<u16>(1, false)]).unwrap();
    let same = aligned_domain(&[declare::<u16>(2, true)]).unwrap();
    let newer = aligned_domain(&[declare::<u32>(3, true)]).unwrap();
    let common = aligned_domain(&[declare::<u16>(1, false), declare::<u32>(3, true)]).unwrap();
    let mut charge = Charge::default();
    assert!(old.same_encoding(&same));
    assert!(!old.same_encoding(&newer));
    assert_eq!(common.field().data_type(), &DataType::UInt32);
    assert_eq!(common.occurrence(0, &[7, 0], &mut charge).unwrap().as_ref(), &[7, 0, 0, 0]);
    assert_eq!(common.occurrence(1, &[7, 0, 0, 0], &mut charge).unwrap().as_ref(), &[7, 0, 0, 0]);
    let address = UInt32Array::from(vec![65535, 65536]);
    assert_eq!(old.literal(&address, 0, None, &mut charge).unwrap(), Some(vec![255, 255]));
    assert_eq!(old.literal(&address, 1, None, &mut charge).unwrap(), None);
    assert_eq!(newer.literal(&address, 1, None, &mut charge).unwrap(), Some(vec![0, 0, 1, 0]));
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
    let old = aligned_domain(&[declare::<Old>(1, false)]).unwrap();
    let same = aligned_domain(&[declare::<Old>(2, true)]).unwrap();
    let newer = aligned_domain(&[declare::<New>(3, true)]).unwrap();
    let common = aligned_domain(&[declare::<Old>(1, false), declare::<New>(3, true)]).unwrap();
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
    assert_eq!(fields.len(), 1);
    assert_eq!(fields[0].data_type(), &DataType::Utf8);
    let literal =
        StructArray::new(fields.clone(), vec![Arc::new(StringArray::from(vec!["First"]))], None);
    assert_eq!(common.literal(&literal, 0, None, &mut charge).unwrap(), Some(vec![1]));
    let text = StringArray::from(vec!["First"]);
    assert_eq!(common.literal(&text, 0, None, &mut charge).unwrap(), Some(vec![1]));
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
    let common = aligned_domain(&[declare::<First>(1, false), declare::<Second>(2, true)]).unwrap();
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
    assert_eq!(common.literal(&literal, 0, None, &mut charge).unwrap().unwrap(), missing.as_ref());
    assert_eq!(common.literal(&literal, 1, None, &mut charge).unwrap().unwrap(), zero.as_ref());
    let old = aligned_domain(&[declare::<First>(1, false)]).unwrap();
    assert_eq!(old.literal(&literal, 0, None, &mut charge).unwrap(), Some(vec![7, 0]));
    assert_eq!(old.literal(&literal, 1, None, &mut charge).unwrap(), None);
}

#[test]
fn aligned_lists_preserve_option_depth_and_widen_present_values() {
    let common = aligned_domain(&[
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
        aligned_domain(&[declare::<Option<u16>>(1, false), declare::<u16>(2, false)]),
        Err(AlignmentError::Incompatible)
    ));
}

#[test]
fn account_types_do_not_align_with_undistinguished_bytes() {
    let mut charge = Charge::default();
    let source = wire::<sp_core::crypto::AccountId32>(false);
    let account = Declaration::bound("value", &(&source).into(), &mut charge).unwrap();
    let shape = account.shape(&[], &mut charge).unwrap();
    let (selection, _owner) = shape.finish(FieldMode::Public).unwrap();
    assert!(matches!(
        Program::declared(&(&source).into(), &selection, &mut charge),
        Err(AlignmentError::MissingSs58Format)
    ));
    let bytes = declare::<[u8; 32]>(2, true);
    assert!(matches!(aligned_domain(&[account, bytes]), Err(AlignmentError::Incompatible)));
}

struct PrimitiveU256;

impl TypeInfo for PrimitiveU256 {
    type Identity = Self;
    fn type_info() -> Type {
        Type::new(
            Path::default(),
            Vec::new(),
            scale_info::TypeDef::Primitive(TypeDefPrimitive::U256),
            Vec::new(),
        )
    }
}

#[test]
fn wide_literals_use_external_order_and_keys_keep_native_order() {
    let domain = aligned_domain(&[declare::<PrimitiveU256>(1, false)]).unwrap();
    let mut charge = Charge::default();
    let native = sp_core::U256::from(0x0102_u32).encode();
    let mut external = native.clone();
    external.reverse();
    let literal = FixedSizeBinaryArray::try_from_iter([external.as_slice()].into_iter()).unwrap();
    assert_eq!(domain.field().data_type(), &DataType::FixedSizeBinary(32));
    assert_eq!(domain.literal(&literal, 0, None, &mut charge).unwrap(), Some(native.clone()));
    assert_eq!(domain.occurrence(0, &native, &mut charge).unwrap().as_ref(), native);

    let limbs = aligned_domain(&[declare::<sp_core::U256>(1, false)]).unwrap();
    let DataType::FixedSizeList(item, 4) = limbs.field().data_type() else {
        panic!("sp_core::U256 must expose 4 low-first u64 limbs: {:?}", limbs.field().data_type());
    };
    assert_eq!(item.data_type(), &DataType::UInt64);
    assert_eq!(limbs.occurrence(0, &native, &mut charge).unwrap().as_ref(), native);
}

#[test]
fn declaration_admits_bound_compilation_and_releases_on_drop() {
    let source = wire::<Vec<Option<First>>>(false);
    let largest = Arc::new(AtomicUsize::new(0));
    let changes = Arc::clone(&largest);
    let pool = Arc::new(
        Budget::with_reservation(MAX_BYTES, move |bytes| {
            let _ = changes.fetch_max(bytes, Ordering::Relaxed);
            Ok(())
        })
        .unwrap(),
    );
    let mut caller = pool.charge(7).unwrap();
    let declaration = Declaration::bound("member", &(&source).into(), &mut caller).unwrap();
    let peak = largest.load(Ordering::Relaxed);
    let retained = MAX_BYTES - 7 - pool.remaining();
    assert!(retained > 0);
    assert!(peak >= retained + 7);
    drop(declaration);
    assert_eq!(pool.remaining(), MAX_BYTES - 7);

    let tight = Arc::new(Budget::try_new(peak - 1).unwrap());
    let mut tight_caller = tight.charge(7).unwrap();
    let Err(AlignmentError::Decode(crate::decode::DecodeError::InsufficientMemory { requested })) =
        Declaration::bound("member", &(&source).into(), &mut tight_caller)
    else {
        panic!("expected insufficient memory");
    };
    assert!(requested > 0);
    assert_eq!(tight.remaining(), peak - 1 - 7);
    assert_eq!(caller.bytes(), 7);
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

    let small = Arc::new(Budget::try_new(peak - 1).unwrap());
    let mut refusal = small.charge(0).unwrap();
    assert!(matches!(
        Domain::new_charged(&declarations, &mut refusal),
        Err(AlignmentError::Memory(MemoryError::Exhausted))
    ));
    assert_eq!(small.remaining(), peak - 1);

    let ordinary = aligned_domain(&declarations).unwrap();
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

fn enum_wire(prefix: &str, count: u8) -> Wire<Tree> {
    let mut variants = Variants::new();
    for tag in 0..count {
        variants = variants.variant_unit(format!("{prefix}{tag}"), tag);
    }
    let ty = Type::builder_portable().path(Path::default()).variant(variants);
    let registry = PortableRegistry { types: vec![PortableType { id: 0, ty }] };
    let meta = tests::metadata(registry);
    Runtime::read(&meta.1).unwrap().tree(0).unwrap()
}

fn enum_declaration(prefix: &str, count: u8, _identity: u8) -> Declaration {
    Declaration::bound("value", &(&enum_wire(prefix, count)).into(), &mut Charge::default())
        .unwrap()
}

fn valued_enum_declaration(prefix: &str, count: u8) -> Declaration {
    let arms = (0..count)
        .map(|tag| Arm {
            index: tag,
            name: format!("{prefix}{tag}"),
            fields: vec![(None, Tree::Primitive(TypeDefPrimitive::U8))],
        })
        .collect();
    let wire = Wire { root: Tree::Enum(arms), definitions: Vec::new() };
    Declaration::bound("value", &(&wire).into(), &mut Charge::default()).unwrap()
}

#[test]
fn a_literal_text_names_a_variant_that_carries_no_value() {
    let declaration = enum_declaration("A", 3, 1);
    let mut charge = Charge::default();
    let names = StringArray::from(vec![Some("A2"), Some("B0"), None]);
    assert_eq!(
        declaration.native().native_literal(&names, 0, None, &mut charge).unwrap(),
        Some(vec![2])
    );
    assert_eq!(declaration.native().native_literal(&names, 1, None, &mut charge).unwrap(), None);
    assert_eq!(declaration.native().native_literal(&names, 2, None, &mut charge).unwrap(), None);
    let views = StringViewArray::from(&names);
    assert_eq!(
        declaration.native().native_literal(&views, 0, None, &mut charge).unwrap(),
        Some(vec![2])
    );
    let valued = declare::<Result<u8, bool>>(1, false);
    let ok = StringArray::from(vec!["Ok"]);
    assert_eq!(valued.native().native_literal(&ok, 0, None, &mut charge).unwrap(), None);
}

#[test]
fn nested_views_encode_in_declaration_order() {
    let declaration = declare::<(Vec<String>, Vec<u8>, [u8; 3])>(1, false);
    let words = ["one", "a longer string"];
    let mut list = ListBuilder::new(StringViewBuilder::new());
    list.append_value(words.map(Some));
    let bytes = b"a longer binary value".as_slice();
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("_2", Arc::new(BinaryViewArray::from(vec![b"abc".as_slice()]))),
        ("_1", Arc::new(BinaryViewArray::from(vec![bytes]))),
        ("_0", Arc::new(list.finish())),
    ];
    let value = StructArray::try_from(columns).unwrap();
    let encoded =
        declaration.native().native_literal(&value, 0, None, &mut Charge::default()).unwrap();
    assert_eq!(encoded, Some((words.as_slice(), bytes, *b"abc").encode()));
}

#[test]
fn a_literal_gives_an_option_its_value_or_null() {
    let declaration = declare::<Option<u8>>(1, false);
    let mut charge = Charge::default();
    let values = UInt8Array::from(vec![Some(7), None]);
    assert_eq!(
        declaration.native().native_literal(&values, 0, None, &mut charge).unwrap(),
        Some(vec![1, 7])
    );
    assert_eq!(
        declaration.native().native_literal(&values, 1, None, &mut charge).unwrap(),
        Some(vec![0])
    );
}

#[test]
fn range_positional_projection_aligns_one_position_and_checks_arity() {
    let declarations = [declare::<(u16, u8)>(1, false), declare::<(u32, bool)>(2, false)];
    let mut charge = Charge::default();
    let paths = [vec![String::from("_0")]];
    let aligned =
        Domain::build(declarations.iter(), &paths, FieldMode::Public, &mut charge).unwrap();
    let budget = Arc::new(Budget::try_new(MAX_BYTES).unwrap());
    let mut caller = budget.charge(0).unwrap();
    let [first, next] = [wire::<(u16, u8)>(false), wire::<(u32, bool)>(false)].map(|wire| {
        Shape::bound("value", &wire.root, &mut caller).unwrap().project(&paths).unwrap()
    });
    let (selection, owner) = first.merge(next).unwrap().finish(FieldMode::Public).unwrap();
    assert_eq!(selection.field(), aligned.field());
    assert_eq!(budget.remaining(), MAX_BYTES - owner.allocation.bytes());
    drop((selection, owner));
    assert_eq!(budget.remaining(), MAX_BYTES);
    let DataType::Struct(fields) = aligned.field().data_type() else { panic!("tuple shape") };
    assert_eq!(fields.len(), 1);
    assert_eq!(fields[0].name(), "_0");
    assert_eq!(fields[0].data_type(), &DataType::UInt32);
    assert!(matches!(aligned_domain(&declarations), Err(AlignmentError::Incompatible)));
    let longer = declare::<(u32, bool, u8)>(3, false);
    assert!(matches!(
        Domain::build(
            [&declarations[0], &longer].into_iter(),
            &paths,
            FieldMode::Public,
            &mut charge
        ),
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
    let aligned = aligned_domain(&[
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

    let variants = aligned_domain(&[
        valued_enum_declaration("A", 1),
        valued_enum_declaration("B", 1),
        valued_enum_declaration("C", 1),
    ])
    .unwrap();
    let DataType::Struct(fields) = variants.field().data_type() else { panic!("enum shape") };
    assert!(fields.iter().map(|field| field.name().as_str()).eq(["tag", "C0", "A0", "B0"]));
    assert_eq!(variants.occurrence(0, &[0, 9], &mut charge).unwrap().as_ref(), &[2, 9]);
    assert_eq!(variants.occurrence(1, &[0, 9], &mut charge).unwrap().as_ref(), &[1, 9]);
}

#[test]
fn range_enum_admits_more_names_than_a_wire_tag_and_preserves_key_equality() {
    let wires = [enum_wire("A", 129), enum_wire("B", 129)];
    let mut charge = Charge::default();
    let declarations = [
        Declaration::bound("value", &(&wires[0]).into(), &mut charge).unwrap(),
        Declaration::bound("value", &(&wires[1]).into(), &mut charge).unwrap(),
    ];
    let aligned = aligned_domain(&declarations).unwrap();
    let DataType::Struct(fields) = aligned.field().data_type() else { panic!("enum shape") };
    assert_eq!(fields.len(), 1);
    let selection = aligned.selection();
    let programs = [
        Program::declared(&(&wires[0]).into(), &selection, &mut charge).unwrap(),
        Program::declared(&(&wires[1]).into(), &selection, &mut charge).unwrap(),
    ];
    let mut keys = std::collections::BTreeSet::new();
    for (run, prefix) in ["A", "B"].into_iter().enumerate() {
        for tag in 0..129_u8 {
            let wire = [tag];
            let mut decoder = programs[run].decoder(1, &mut charge).unwrap();
            (decoder, _) = decoder.append(&wire, &mut charge).unwrap();
            let value = decoder.finish(&mut charge).unwrap();
            let named = value.value().as_struct();
            let names = named.column_by_name("tag").unwrap().as_string::<i32>();
            assert_eq!(names.value(0), format!("{prefix}{tag}"));
            assert_eq!(value.value().data_type(), &DataType::Struct(fields.clone()));
            let key = aligned.occurrence(run, &wire, &mut charge).unwrap();
            assert_eq!(
                aligned.literal(value.value().as_ref(), 0, None, &mut charge).unwrap().as_deref(),
                Some(key.as_ref())
            );
            assert_eq!(
                declarations[run]
                    .native()
                    .native_literal(value.value().as_ref(), 0, None, &mut charge)
                    .unwrap(),
                Some(wire.to_vec())
            );
            assert!(keys.insert(key.into_owned()));
        }
    }
    let same =
        aligned_domain(&[enum_declaration("A", 129, 3), enum_declaration("B", 129, 4)]).unwrap();
    let reversed =
        aligned_domain(&[enum_declaration("B", 129, 4), enum_declaration("A", 129, 3)]).unwrap();
    assert!(aligned.same_encoding(&same));
    assert!(!aligned.same_encoding(&reversed));
}

#[test]
fn range_fields_have_no_registry_numbers_or_paths() {
    let first = wire::<First>(false);
    let mut registry = Registry::new();
    let id = registry.register_type(&scale_info::meta_type::<First>()).id;
    let _ = registry.register_type(&scale_info::meta_type::<bool>());
    let second_meta = tests::metadata(registry.into());
    let second = Runtime::read(&second_meta.1).unwrap().tree(id).unwrap();
    let mut charge = Charge::default();
    let declarations = [
        Declaration::bound("value", &(&first).into(), &mut charge).unwrap(),
        Declaration::bound("value", &(&second).into(), &mut charge).unwrap(),
    ];
    let domains = [
        aligned_domain(&[declare::<First>(1, false)]).unwrap(),
        aligned_domain(&[declare::<First>(1, false), declare::<First>(1, false)]).unwrap(),
        aligned_domain(&declarations).unwrap(),
    ];
    for domain in &domains {
        let root = domain.field();
        let DataType::Struct(fields) = root.data_type() else { panic!("record shape") };
        assert_eq!(fields[0].name(), "amount");
        assert_eq!(fields[0].data_type(), &DataType::UInt16);
        for field in [root, &fields[0]] {
            assert!(field.metadata().is_empty());
        }
        assert!(domain.same_encoding(&domains[0]));
    }
}

#[test]
fn range_wide_values_share_their_bytes_without_registry_numbers() {
    let source = wire::<sp_core::U256>(false);
    let declarations = [declare::<sp_core::U256>(1, false), declare::<sp_core::U256>(2, true)];
    let mut charge = Charge::default();
    let aligned = Domain::build(declarations.iter(), &[], FieldMode::Public, &mut charge).unwrap();
    let encoded = sp_core::U256::from(9_u32).encode();
    let program = Program::declared(&(&source).into(), &aligned.selection(), &mut charge).unwrap();
    let decoder = program.decoder(1, &mut charge).unwrap();
    let (decoder, rest) = decoder.append(&encoded, &mut charge).unwrap();
    assert_eq!(rest, Vec::<u8>::new());
    let native = decoder.finish(&mut charge).unwrap();

    assert!(declarations[0].shape.root.field.metadata().is_empty());
    assert!(aligned.field().metadata().is_empty());
    let DataType::FixedSizeList(item, 4) = aligned.field().data_type() else {
        panic!("expected FixedSizeList(UInt64, 4), got {:?}", aligned.field().data_type());
    };
    assert_eq!(item.data_type(), &DataType::UInt64);

    let list = native.value().as_fixed_size_list().value(0);
    assert_eq!(list.as_primitive::<arrow::datatypes::UInt64Type>().values(), &[9, 0, 0, 0]);
}

#[test]
fn missing_option_member_encodes_from_bound_domain_literal() {
    let s1 = Wire {
        root: Tree::Record(vec![(Some(String::from("b")), Tree::Primitive(TypeDefPrimitive::U32))]),
        definitions: Vec::new(),
    };
    let s2 = Wire {
        root: Tree::Record(vec![
            (
                Some(String::from("a")),
                Tree::Option(Box::new(Tree::Primitive(TypeDefPrimitive::U32))),
            ),
            (Some(String::from("b")), Tree::Primitive(TypeDefPrimitive::U32)),
        ]),
        definitions: Vec::new(),
    };
    let mut charge = Charge::default();
    let d1 = Declaration::bound("value", &(&s1).into(), &mut charge).unwrap();
    let d2 = Declaration::bound("value", &(&s2).into(), &mut charge).unwrap();
    let domain = Domain::new_charged(&[d1, d2], &mut charge).unwrap();
    let DataType::Struct(fields) = domain.field().data_type() else { panic!("record") };
    let DataType::Struct(option_fields) = fields[0].data_type() else {
        panic!("missing option member uses flat option struct")
    };
    let tag_col: ArrayRef = Arc::new(StringArray::from(vec![Some("Some"), Some("None"), None]));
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
        domain.literal(&literal, 0, None, &mut charge).unwrap(),
        Some(vec![1, 1, 7, 0, 0, 0, 1, 0, 0, 0])
    );
    assert_eq!(
        domain.literal(&literal, 1, None, &mut charge).unwrap(),
        Some(vec![1, 0, 1, 0, 0, 0])
    );
    assert_eq!(domain.literal(&literal, 2, None, &mut charge).unwrap(), Some(vec![0, 1, 0, 0, 0]));
}

#[test]
fn describe_pair_does_not_print_null_for_an_overflowed_bound_node() {
    let mut deep = Node {
        field: Arc::new(Field::new("value", DataType::Null, false)),
        wrappers: Vec::new(),
        kind: Kind::Leaf(Leaf::Primitive(TypeDefPrimitive::U32)),
        compact: false,
        place: Place::Root,
        identity: None,
    };
    for _ in 0..=scale::MAX_DEPTH + 16 {
        deep = Node {
            field: Arc::new(Field::new("value", DataType::Null, false)),
            wrappers: Vec::new(),
            kind: Kind::List { item: Box::new(deep), length: None },
            compact: false,
            place: Place::Root,
            identity: None,
        };
    }
    let wire = Wire { root: Tree::Primitive(TypeDefPrimitive::U32), definitions: Vec::new() };
    let mut charge = Charge::default();
    let plain = Declaration::bound("value", &(&wire).into(), &mut charge).unwrap();
    let mut overflowed = Declaration::bound("value", &(&wire).into(), &mut charge).unwrap();
    overflowed.shape.root = deep;
    let error =
        Shape::describe_pair(overflowed.native(), plain.native(), &[], &mut charge).unwrap_err();
    assert!(matches!(error, AlignmentError::Nesting), "{error:?}");
    let tiny = Arc::new(Budget::try_new(1).unwrap());
    let mut tight = tiny.charge(0).unwrap();
    let list_wire = Wire {
        root: Tree::List {
            length: None,
            element: Box::new(Tree::Primitive(TypeDefPrimitive::U32)),
        },
        definitions: Vec::new(),
    };
    let listed = Declaration::bound("value", &(&list_wire).into(), &mut charge).unwrap();
    let mem_error =
        Shape::describe_pair(listed.native(), plain.native(), &[], &mut tight).unwrap_err();
    assert!(matches!(mem_error, AlignmentError::Memory(_)), "{mem_error:?}");
}

#[test]
fn single_named_field_enum_arm_unites_with_multi_field_arm() {
    let before = Wire {
        root: Tree::Enum(vec![
            Arm {
                index: 0,
                name: String::from("A"),
                fields: vec![(Some(String::from("x")), Tree::Primitive(TypeDefPrimitive::U32))],
            },
            Arm {
                index: 1,
                name: String::from("B"),
                fields: vec![(None, Tree::Primitive(TypeDefPrimitive::U32))],
            },
        ]),
        definitions: Vec::new(),
    };
    let after = Wire {
        root: Tree::Enum(vec![
            Arm {
                index: 0,
                name: String::from("A"),
                fields: vec![
                    (Some(String::from("x")), Tree::Primitive(TypeDefPrimitive::U32)),
                    (Some(String::from("y")), Tree::Primitive(TypeDefPrimitive::U32)),
                ],
            },
            Arm {
                index: 1,
                name: String::from("B"),
                fields: vec![(None, Tree::Primitive(TypeDefPrimitive::U32))],
            },
        ]),
        definitions: Vec::new(),
    };
    let mut charge = Charge::default();
    let first = Declaration::bound("value", &(&before).into(), &mut charge).unwrap();
    let second = Declaration::bound("value", &(&after).into(), &mut charge).unwrap();
    let domain = Domain::new_charged(&[first, second], &mut charge).unwrap();
    let DataType::Struct(fields) = domain.field().data_type() else { panic!("enum struct") };
    let DataType::Struct(arm_fields) = fields.find("A").unwrap().1.data_type() else {
        panic!("named single-field arm must be a Struct: {fields:?}");
    };
    assert_eq!(arm_fields.len(), 2);
    assert_eq!(arm_fields[0].name(), "x");
    assert_eq!(arm_fields[1].name(), "y");
    assert!(arm_fields[1].is_nullable());
    assert_eq!(fields.find("B").unwrap().1.data_type(), &DataType::UInt32);

    let selection = domain.selection();
    let p1 = Program::declared(&(&before).into(), &selection, &mut charge).unwrap();
    let p2 = Program::declared(&(&after).into(), &selection, &mut charge).unwrap();
    let b1 = (0_u8, 7_u32).encode();
    let b2 = (0_u8, 7_u32, 9_u32).encode();
    let decoder = p1.decoder(2, &mut charge).unwrap();
    let (decoder, rest) = decoder.append(&b1, &mut charge).unwrap();
    assert_eq!(rest, [0_u8; 0]);
    let decoder = decoder.bind(&p2, &mut charge).unwrap();
    let (decoder, rest) = decoder.append(&b2, &mut charge).unwrap();
    assert_eq!(rest, [0_u8; 0]);
    let output = decoder.finish(&mut charge).unwrap();
    let arm_a = output.value().as_struct().column_by_name("A").unwrap().as_struct();
    assert_eq!(
        arm_a.column_by_name("x").unwrap().as_primitive::<arrow::datatypes::UInt32Type>().values(),
        &[7, 7]
    );
    assert_eq!(
        arm_a
            .column_by_name("y")
            .unwrap()
            .as_primitive::<arrow::datatypes::UInt32Type>()
            .iter()
            .collect::<Vec<_>>(),
        vec![None, Some(9)]
    );
}
