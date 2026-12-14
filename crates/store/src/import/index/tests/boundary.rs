use std::sync::Arc;

use arrow::array::{ArrayRef, BooleanArray, StringArray, StructArray, UInt8Array, UInt32Array};
use arrow::datatypes::DataType;
use frame_decode::storage::StorageHasher;
use frame_metadata::RuntimeMetadata;
use parity_scale_codec::Encode as _;
use scale_info::TypeInfo;
use shukuzo_core::decode::program::Program;
use shukuzo_core::memory::{Budget, MemoryError};
use shukuzo_core::schema::Schema;
use shukuzo_core::schema::alignment::{AlignmentError, Declaration};

use super::super::boundary::{Boundary, Member};
use super::super::domain::TypeDomain;
use super::{admission, prefixed};

fn domain(declaration: Declaration) -> Arc<TypeDomain> {
    TypeDomain::compile(vec![declaration], admission()).unwrap()
}

fn declaration<T: TypeInfo + 'static>() -> (Program, Declaration) {
    declaration_with_registry::<T>(false)
}

fn declaration_with_registry<T: TypeInfo + 'static>(extra: bool) -> (Program, Declaration) {
    let metadata = prefixed::<(), T>(false, false, extra);
    let RuntimeMetadata::V15(version) = &metadata.1 else { unreachable!() };
    let id = version.extrinsic.address_ty.id;
    let identity = sp_crypto_hashing::blake2_256(&metadata.encode());
    let schema = Schema::try_new(Arc::new(metadata), &identity, &[("key", id)]).unwrap();
    (Program::try_new(&schema, 0).unwrap(), Declaration::try_new(&schema, 0).unwrap())
}

fn members<'key>(key: &'key [u8], parts: &[Program], selected: &[usize]) -> Vec<Member<'key>> {
    let mut input = Vec::new();
    shukuzo_core::storage::key_parts(
        parts,
        core::iter::repeat_n(StorageHasher::Identity, parts.len()),
        key,
        &mut admission(),
        |part, bytes| {
            if let Some(declaration) = selected.iter().position(|&position| position == part) {
                input.push(Member { declaration, bytes });
            }
        },
    )
    .unwrap();
    input
}

#[test]
fn a_key_keeps_its_membership_when_the_declared_integer_widens() {
    let (narrow, old) = declaration::<u16>();
    let (wide, new) = declaration::<u32>();
    let boundary = Boundary::new(&domain(old), &domain(new), &mut admission()).unwrap();
    let key = [7, 0, 0, 0];
    let old_members = members(&key, &[narrow.clone(), narrow], &[0]);
    let new_members = members(&key, &[wide], &[0]);
    let mut charge = admission();
    assert_eq!(boundary.changes(&old_members, &new_members, &mut charge).unwrap(), []);
    assert_eq!(
        boundary.seeks(&UInt32Array::from(vec![65_536]), 0, &mut charge).unwrap(),
        [None, Some(vec![20, 1, 0, 0, 1, 0])]
    );
}

#[test]
fn a_refused_second_prefix_refunds_the_first_prefix() {
    let (_, older) = declaration::<u16>();
    let (_, newer) = declaration::<u32>();
    let boundary = Boundary::new(&domain(older), &domain(newer), &mut admission()).unwrap();
    let literal = UInt32Array::from(vec![7]);
    let observe = |refuse_at: Option<usize>| {
        let state = Arc::new(parking_lot::Mutex::new((0_usize, 0_usize)));
        let reservation = Arc::clone(&state);
        let budget = Arc::new(
            Budget::with_reservation(1 << 20, move |bytes| {
                let mut observed = reservation.lock();
                if bytes > observed.0 {
                    observed.1 += 1;
                    if refuse_at == Some(observed.1) {
                        return Err(MemoryError::Exhausted);
                    }
                }
                observed.0 = bytes;
                Ok(())
            })
            .unwrap(),
        );
        let mut charge = budget.charge(0).unwrap();
        let result = boundary.seeks(&literal, 0, &mut charge);
        let admissions = state.lock().1;
        (result, admissions, charge.bytes(), budget.remaining(), budget.limit())
    };
    let (prefixes, admits, charged, _, _) = observe(None);
    assert_eq!(prefixes.unwrap(), [Some(vec![12, 0, 7, 0]), Some(vec![20, 1, 7, 0, 0, 0])]);
    assert!(charged > 0);
    let (result, tried, charged, remaining, limit) = observe(Some(admits));
    assert!(matches!(result, Err(AlignmentError::Memory(MemoryError::Exhausted))));
    assert_eq!(tried, admits);
    assert_eq!(charged, 0);
    assert_eq!(remaining, limit);
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "the fixture declares old enum tags")]
enum Old {
    First,
    Second,
    Stable,
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "the fixture exchanges the first two tags")]
enum New {
    Second,
    First,
    Stable,
}

#[test]
fn an_untouched_key_uses_distinct_prefixes_for_retagged_members() {
    let (old_key, old) = declaration::<Old>();
    let (new_key, new) = declaration::<New>();
    let boundary = Boundary::new(&domain(old), &domain(new), &mut admission()).unwrap();
    let mut charge = admission();
    let key = [0];
    let before = members(&key, core::slice::from_ref(&old_key), &[0]);
    let after = members(&key, core::slice::from_ref(&new_key), &[0]);
    assert_eq!(
        boundary.changes(&before, &after, &mut charge).unwrap(),
        [(vec![8, 0, 0], false), (vec![8, 1, 0], true)]
    );

    let stable = [2];
    let before = members(&stable, &[old_key], &[0]);
    let after = members(&stable, &[new_key], &[0]);
    assert_eq!(boundary.changes(&before, &after, &mut charge).unwrap(), []);
    let DataType::Struct(fields) = boundary.field().data_type() else { unreachable!() };
    let DataType::Struct(arms) = fields[1].data_type() else { unreachable!() };
    let arms_array = StructArray::new(
        arms.clone(),
        arms.iter()
            .map(|arm| -> ArrayRef {
                Arc::new(BooleanArray::from(vec![(arm.name() == "First").then_some(true)]))
            })
            .collect(),
        None,
    );
    let literal = StructArray::new(
        fields.clone(),
        vec![Arc::new(StringArray::from(vec!["First"])), Arc::new(arms_array)],
        None,
    );
    assert_eq!(
        boundary.seeks(&literal, 0, &mut charge).unwrap(),
        [Some(vec![8, 0, 0]), Some(vec![8, 1, 1])]
    );
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "the fixture declares the earlier record")]
struct Before {
    amount: u16,
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "the fixture declares the added member")]
struct After {
    flag: u8,
    amount: u32,
}

#[test]
fn a_missing_named_field_and_zero_are_different_key_members() {
    let (old_key, old) = declaration::<Before>();
    let (new_key, new) = declaration::<After>();
    let (pad_byte, _) = declaration::<u8>();
    let (pad_word, _) = declaration::<u16>();
    let boundary = Boundary::new(&domain(old), &domain(new), &mut admission()).unwrap();
    let key = [0, 7, 0, 0, 0];
    let before = members(&key, &[pad_byte, old_key, pad_word], &[1]);
    let after = members(&key, &[new_key], &[0]);
    let mut charge = admission();
    let changes = boundary.changes(&before, &after, &mut charge).unwrap();
    assert_eq!(changes, [(vec![12, 0, 7, 0], false), (vec![24, 1, 0, 7, 0, 0, 0], true)]);
    let DataType::Struct(fields) = boundary.field().data_type() else { unreachable!() };
    let literals = StructArray::new(
        fields.clone(),
        vec![
            Arc::new(UInt8Array::from(vec![None, Some(0)])),
            Arc::new(UInt32Array::from(vec![7, 7])),
        ],
        None,
    );
    assert_eq!(boundary.seeks(&literals, 0, &mut charge).unwrap(), [Some(vec![12, 0, 7, 0]), None]);
    assert_eq!(
        boundary.seeks(&literals, 1, &mut charge).unwrap(),
        [None, Some(vec![24, 1, 0, 7, 0, 0, 0])]
    );
}

#[test]
fn equivalent_declarations_share_one_unframed_seek() {
    let (old_key, old) = declaration::<u16>();
    let (_, new) = declaration_with_registry::<u16>(true);
    let boundary = Boundary::new(&domain(old), &domain(new), &mut admission()).unwrap();
    let key = [7, 0];
    let before = members(&key, &[old_key], &[0]);
    let mut charge = admission();
    assert_eq!(boundary.changes(&before, &[], &mut charge).unwrap(), [(vec![8, 7, 0], false)]);
    assert_eq!(
        boundary.seeks(&UInt32Array::from(vec![7]), 0, &mut charge).unwrap(),
        [None, Some(vec![8, 7, 0])]
    );
}
