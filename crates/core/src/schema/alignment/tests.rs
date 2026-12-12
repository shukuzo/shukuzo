use super::{AlignmentError, Declaration, Domain, IndexAlias};
use crate::decode::program::Program;
use crate::memory::{Budget, Charge, MemoryError};
use crate::schema::Schema;
use crate::schema::tests::metadata;
use arrow::array::{
    ArrayRef, BooleanArray, FixedSizeBinaryArray, StringArray, StructArray, UInt8Array,
    UInt16Array, UInt32Array,
};
use arrow::datatypes::DataType;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use parity_scale_codec::{Compact, Encode as _};
use scale_info::build::Variants;
use scale_info::{Path, PortableRegistry, PortableType, Registry, Type, TypeInfo, meta_type};
use std::sync::Arc;

fn shape<T: TypeInfo + 'static>(identity: u8, offset: bool) -> Schema {
    let mut registry = Registry::new();
    if offset {
        let _ = registry.register_type(&meta_type::<[i8; 4]>());
    }
    let id = registry.register_type(&meta_type::<T>()).id;
    Schema::new(metadata(registry.into()), &[identity; 32], &[("value", id)]).unwrap()
}

fn declare<T: TypeInfo + 'static>(identity: u8, offset: bool) -> Declaration {
    Declaration::new(Arc::new(shape::<T>(identity, offset)), 0).unwrap()
}

#[test]
fn compact_and_plain_occurrences_share_the_plain_literal_key() {
    let domains = [declare::<u16>(1, false), declare::<Compact<u16>>(2, true)];
    let domain = Domain::new(&domains).unwrap();
    assert_eq!(domain.field().data_type(), &DataType::UInt16);
    let mut charge = Charge::default();
    let compact = Compact(7_u16).encode();
    assert_eq!(domain.occurrence(0, &[7, 0], &mut charge).unwrap().as_ref(), &[7, 0]);
    assert_eq!(domain.occurrence(1, &compact, &mut charge).unwrap().as_ref(), &[7, 0]);
    let literal = UInt16Array::from(vec![7]);
    assert_eq!(domain.literal(&literal, 0, &mut charge).unwrap(), Some(vec![7, 0]));
    assert!(matches!(
        domain.occurrence(0, &[7, 0, 0], &mut charge),
        Err(AlignmentError::TrailingBytes)
    ));
    assert!(matches!(domain.occurrence(1, &[], &mut charge), Err(AlignmentError::Decode(_))));
}

#[test]
fn widening_preserves_values_and_detects_values_outside_the_narrow_domain() {
    let old = Domain::new(&[declare::<u16>(1, false)]).unwrap();
    let same = Domain::new(&[declare::<u16>(2, true)]).unwrap();
    let newer = Domain::new(&[declare::<u32>(3, true)]).unwrap();
    let common = Domain::new(&[declare::<u16>(1, false), declare::<u32>(3, true)]).unwrap();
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
    let old = Domain::new(&[declare::<Old>(1, false)]).unwrap();
    let same = Domain::new(&[declare::<Old>(2, true)]).unwrap();
    let newer = Domain::new(&[declare::<New>(3, true)]).unwrap();
    let common = Domain::new(&[declare::<Old>(1, false), declare::<New>(3, true)]).unwrap();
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
    let common = Domain::new(&[declare::<First>(1, false), declare::<Second>(2, true)]).unwrap();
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
    let old = Domain::new(&[declare::<First>(1, false)]).unwrap();
    assert_eq!(old.literal(&literal, 0, &mut charge).unwrap(), Some(vec![7, 0]));
    assert_eq!(old.literal(&literal, 1, &mut charge).unwrap(), None);
}

#[test]
fn aligned_lists_preserve_option_depth_and_widen_present_values() {
    let common =
        Domain::new(&[declare::<Vec<Option<u16>>>(1, false), declare::<Vec<Option<u32>>>(2, true)])
            .unwrap();
    let mut charge = Charge::default();
    let left = vec![None, Some(7_u16)].encode();
    let right = vec![None, Some(7_u32)].encode();
    assert_eq!(common.occurrence(0, &left, &mut charge).unwrap().as_ref(), right);
    assert_eq!(common.occurrence(1, &right, &mut charge).unwrap().as_ref(), right);
    assert!(matches!(
        Domain::new(&[declare::<Option<u16>>(1, false), declare::<u16>(2, false)]),
        Err(AlignmentError::Incompatible)
    ));
}

#[test]
fn account_types_do_not_align_with_undistinguished_bytes() {
    let account = declare::<sp_core::crypto::AccountId32>(1, false);
    let bytes = declare::<[u8; 32]>(2, true);
    assert!(matches!(Domain::new(&[account, bytes]), Err(AlignmentError::Incompatible)));
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "the native bytes and root path are the declaration fixture")]
struct Alias([u8; 32]);

#[derive(TypeInfo)]
#[expect(dead_code, reason = "the named nested members are the declaration fixture")]
struct NativeNested {
    signer: sp_core::crypto::AccountId32,
    enabled: bool,
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "the named nested members are the declaration fixture")]
struct AliasNested {
    signer: Alias,
    enabled: bool,
}

#[test]
fn configured_account_roots_keep_native_keys_and_the_lookup_marker() {
    type Account = sp_core::crypto::AccountId32;
    for alias_first in [false, true] {
        let (native, alias) = if alias_first { (1, 0) } else { (0, 1) };
        let mut roots = [
            declare::<Account>(1, false).index_alias(IndexAlias::Account).unwrap(),
            declare::<Alias>(2, true).index_alias(IndexAlias::Account).unwrap(),
        ];
        if alias_first {
            roots.swap(0, 1);
        }
        let domain = Domain::new(&roots).unwrap();
        let before = Domain::new(&[declare::<Account>(3, false)]).unwrap();
        let alias_only =
            Domain::new(&[declare::<Alias>(4, true).index_alias(IndexAlias::Account).unwrap()])
                .unwrap();
        assert!(domain.same_encoding(&before) && domain.same_encoding(&alias_only));
        assert!(alias_only.field().metadata().contains_key(crate::schema::ACCOUNT));
        assert!(domain.field().metadata().contains_key(crate::schema::ACCOUNT));
        let mut charge = Charge::default();
        let key = [7; 32];
        let array = FixedSizeBinaryArray::try_from_iter([key.as_slice()].into_iter()).unwrap();
        assert_eq!(domain.occurrence(alias, &key, &mut charge).unwrap().as_ref(), key);
        assert_eq!(domain.occurrence(native, &key, &mut charge).unwrap().as_ref(), key);
        assert_eq!(
            domain.literal(&array, 0, &mut charge).unwrap().as_deref(),
            Some(key.as_slice())
        );
        assert!(matches!(
            domain.occurrence(alias, &[7; 33], &mut charge),
            Err(AlignmentError::TrailingBytes)
        ));
    }
    assert!(matches!(
        Domain::new(&[declare::<Account>(1, false), declare::<Alias>(2, true)]),
        Err(AlignmentError::Incompatible)
    ));
    assert!(matches!(
        declare::<[u8; 31]>(1, true).index_alias(IndexAlias::Account),
        Err(AlignmentError::Incompatible)
    ));
    let nested = [
        declare::<NativeNested>(1, false).index_alias(IndexAlias::Transparent).unwrap(),
        declare::<AliasNested>(2, true).index_alias(IndexAlias::Transparent).unwrap(),
    ];
    assert!(matches!(Domain::new(&nested), Err(AlignmentError::Incompatible)));
}

#[test]
fn refused_alias_marker_releases_its_native_declaration() {
    const MAX_BYTES: usize = 1 << 20;
    let deny = Arc::new(AtomicBool::new(false));
    let controller = Arc::clone(&deny);
    let reserved = AtomicUsize::new(0);
    let budget = Arc::new(
        Budget::with_reservation(MAX_BYTES, move |bytes| {
            if controller.load(Ordering::Relaxed) && bytes > reserved.load(Ordering::Relaxed) {
                return Err(MemoryError::Exhausted);
            }
            reserved.store(bytes, Ordering::Relaxed);
            Ok(())
        })
        .unwrap(),
    );
    let mut charge = budget.charge(0).unwrap();
    let schema = shape::<Alias>(1, false);
    let declaration = Declaration::new_charged(&schema, 0, &mut charge).unwrap();
    assert!(budget.remaining() < MAX_BYTES);
    deny.store(true, Ordering::Relaxed);
    assert!(matches!(declaration.index_alias(IndexAlias::Account), Err(AlignmentError::Memory(_))));
    deny.store(false, Ordering::Relaxed);
    assert_eq!(budget.remaining(), MAX_BYTES);
}

#[test]
fn wide_literals_use_external_order_and_keys_keep_native_order() {
    let domain = Domain::new(&[declare::<sp_core::U256>(1, false)]).unwrap();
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
    const MAX_BYTES: usize = 1 << 20;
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
    let another = Declaration::new(Arc::new(same.clone()), 0).unwrap();
    assert_eq!(before - cache.remaining(), layout);
    let before = cache.remaining();
    let warm = Declaration::new_charged(&same, 0, &mut caller).unwrap();
    assert_eq!(cache.remaining(), before);
    assert_eq!(MAX_BYTES - 7 - pool.remaining(), recipe);
    let witnesses = [Domain::new(&[another]).unwrap(), Domain::new(&[warm]).unwrap()];
    assert!(witnesses[0].same_encoding(&witnesses[1]));
    drop((same, witnesses));
    assert_eq!(pool.remaining(), MAX_BYTES - 7);

    let codec = Program::new(&guarded, 0).unwrap();
    drop(guarded);
    assert!(cache.remaining() < MAX_BYTES);
    drop(codec);
    assert_eq!(cache.remaining(), MAX_BYTES);
    assert_eq!(caller.bytes(), 7);
}

#[test]
fn portable_type_projection_keeps_cold_mappings_local() {
    const MAX_BYTES: usize = 1 << 20;
    let mut registry = Registry::new();
    let id = registry.register_type(&meta_type::<Vec<Option<Second>>>()).id;
    let base = Schema::new(metadata(registry.into()), &[7; 32], &[]).unwrap();
    let memory = Arc::new(Budget::new(MAX_BYTES).unwrap());
    let mut caller = memory.charge(0).unwrap();
    assert!(base.mapped(id).is_none());
    let local = Declaration::from_type_charged(&base, "member", id, &mut caller).unwrap();
    assert!(base.mapped(id).is_none());
    assert!(memory.remaining() < MAX_BYTES);
    let legacy = base.select(&[("member", id)]).unwrap();
    let legacy = Declaration::new(Arc::new(legacy), 0).unwrap();
    assert!(base.mapped(id).is_some());
    let domains = [Domain::new(&[local]).unwrap(), Domain::new(&[legacy]).unwrap()];
    assert_eq!(domains[0].field(), domains[1].field());
    assert!(domains[0].same_encoding(&domains[1]));
    drop(domains);
    assert_eq!(memory.remaining(), MAX_BYTES);
}

#[test]
fn domain_admits_clone_merge_and_fields_and_releases_workspace() {
    const MAX_BYTES: usize = 1 << 20;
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

    let ordinary = Domain::new(&declarations).unwrap();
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
    let schema = Schema::new(metadata(registry), &[identity; 32], &[("value", 0)]).unwrap();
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
    assert!(matches!(Domain::new(&declarations), Err(AlignmentError::Incompatible)));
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
    let aligned = Domain::new(&[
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
}

fn enum_fields(domain: &Domain) -> (&arrow::datatypes::Fields, &arrow::datatypes::Fields) {
    let DataType::Struct(fields) = domain.field().data_type() else { panic!("enum shape") };
    let DataType::Struct(arms) = fields[1].data_type() else { panic!("enum payload shape") };
    (fields, arms)
}

#[test]
fn range_enum_places_earlier_arms_in_first_appearance_order() {
    let aligned = Domain::new(&[
        enum_declaration("A", 1, 1),
        enum_declaration("B", 1, 2),
        enum_declaration("C", 1, 3),
    ])
    .unwrap();
    let (_, arms) = enum_fields(&aligned);
    assert!(arms.iter().map(|field| field.name().as_str()).eq(["C0", "A0", "B0"]));
    let mut charge = Charge::default();
    assert_eq!(aligned.occurrence(0, &[0], &mut charge).unwrap().as_ref(), &[2]);
    assert_eq!(aligned.occurrence(1, &[0], &mut charge).unwrap().as_ref(), &[1]);
}

#[test]
fn range_enum_admits_more_names_than_a_wire_tag_and_preserves_key_equality() {
    let declarations = [enum_declaration("A", 129, 1), enum_declaration("B", 129, 2)];
    let aligned = Domain::new(&declarations).unwrap();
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
        Domain::new(&[enum_declaration("A", 129, 3), enum_declaration("B", 129, 4)]).unwrap();
    let reversed =
        Domain::new(&[enum_declaration("B", 129, 4), enum_declaration("A", 129, 3)]).unwrap();
    assert!(aligned.same_encoding(&same));
    assert!(!aligned.same_encoding(&reversed));
}

#[test]
fn range_registry_local_metadata_requires_a_common_identity() {
    let first = shape::<First>(1, false);
    let mut registry = Registry::new();
    let id = registry.register_type(&meta_type::<First>()).id;
    let _ = registry.register_type(&meta_type::<bool>());
    let second = Schema::new(metadata(registry.into()), &[2; 32], &[("value", id)]).unwrap();
    assert_ne!(first.registry().types.len(), second.registry().types.len());
    assert_eq!(first.columns()[0].0, second.columns()[0].0);
    let declarations = [
        Declaration::new_charged(&first, 0, &mut Charge::default()).unwrap(),
        Declaration::new_charged(&second, 0, &mut Charge::default()).unwrap(),
    ];
    let domains = [
        Domain::new(&[declare::<First>(1, false)]).unwrap(),
        Domain::new(&[declare::<First>(1, false), declare::<First>(1, false)]).unwrap(),
        Domain::new(&declarations).unwrap(),
    ];
    for (index, domain) in domains.iter().enumerate() {
        let root = domain.field();
        let DataType::Struct(fields) = root.data_type() else { panic!("record shape") };
        assert_eq!(root.metadata().contains_key("scale_type"), index < 2);
        assert_eq!(fields[0].metadata().contains_key("scale_type"), index < 2);
        assert!(fields[0].metadata().contains_key("scale_path"));
        assert!(domain.same_encoding(&domains[0]));
    }
}

#[test]
fn range_wide_values_drop_registry_local_metadata_without_copying_values() {
    let declarations = [declare::<sp_core::U256>(1, false), declare::<sp_core::U256>(2, true)];
    let mut charge = Charge::default();
    let aligned = Domain::new_projected_charged(&declarations, &[], &mut charge).unwrap();
    let wire = sp_core::U256::from(9_u32).encode();
    let decoder = declarations[0].program.decoder(1, wire.len(), &mut charge).unwrap();
    let (decoder, rest) = decoder.append(&wire, &mut charge).unwrap();
    assert_eq!(rest, Vec::<u8>::new());
    let native = decoder.finish(&mut charge).unwrap();

    assert!(declarations[0].root.field.metadata().contains_key("scale_type"));
    assert!(!aligned.field().metadata().contains_key("scale_type"));
    assert_eq!(aligned.field().data_type(), &DataType::FixedSizeBinary(32));

    let projected = aligned.project(native.value()).unwrap();
    assert!(Arc::ptr_eq(native.value(), &projected));
    let value = projected.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap();
    let mut expected = wire;
    expected.reverse();
    assert_eq!(value.value(0), expected);
}
